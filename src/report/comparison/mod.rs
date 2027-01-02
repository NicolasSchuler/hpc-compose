//! Multi-run comparison engine: which runs count by default and why, the
//! diff-only run matrix with a role per row (primary factor, expected
//! variation, measurement quality within tolerance, uncontrolled confounder,
//! outcome metric), factor-level contrasts (Welch 95 % CI from three runs per
//! level, the observed range below that, Hedges' g), a one-sentence verdict,
//! and phase-aligned `t = 0` resampling with per-level mean traces.
//!
//! Everything that depends on which runs are counted is one function of the
//! selection ([`analyze_selection`]). The report page carries the same
//! function as script and calls it when the reader changes the selection, so
//! both state the same numbers and the same sentence.

mod experiments;
mod factors;
mod model;
mod overlay;
mod stats;
mod verdict;

use std::collections::BTreeSet;
use std::path::Path;

use anyhow::{Result, bail};

use crate::job::{
    AllocationEvidence, SchedulerOptions, SubmissionRecord, build_job_matrix_and_project,
    load_submission_records_from_archive_root,
};

use self::experiments::{
    assemble_model, attach_experiment_groups, relabel_matrix_archive_root_paths,
};
use self::factors::{InclusionFacts, default_exclusion_reasons, factor_rejection_reason};
#[cfg(test)]
pub(super) use self::model::COMPARISON_MODELS;
#[cfg(test)]
pub(crate) use self::model::OverlapNote;
pub(crate) use self::model::{
    AggregateSummaryKind, CROWDED_RUN_COUNT, ComparisonReportModel, GroupMeanSeries,
    MIN_RUNS_PER_LEVEL_FOR_CI, MetricAggregate, OverlayMetricKind, RunInclusionStatus,
    VerdictStatus, fixed,
};
use self::model::{
    CollectorMeasurementEvidence, ObservedComparison, RejectedFactor, RunMeasurementEvidence,
};
#[cfg(test)]
pub(super) use self::overlay::resolve_anchor_unix;
use self::stats::metric_specs;
#[cfg(test)]
pub(crate) use self::stats::student_t_975;
use super::series::{
    ARCHIVE_ROOT_PLACEHOLDER, ReportDataset, ReportSource, SingleRunDetail,
    single_run_from_measurement,
};

/// Rejects duplicate job IDs in a comparison request so repeated runs cannot
/// artificially inflate sample size `n` or shrink confidence intervals.
pub(crate) fn reject_duplicate_job_ids(job_ids: &[String]) -> Result<()> {
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    let mut dupes: Vec<&str> = Vec::new();
    for id in job_ids {
        if !seen.insert(id.as_str()) && !dupes.contains(&id.as_str()) {
            dupes.push(id.as_str());
        }
    }
    if !dupes.is_empty() {
        bail!(
            "multi-run comparison does not allow duplicate job IDs: {}",
            dupes.join(", ")
        );
    }
    Ok(())
}

/// Loads a [`ComparisonReportModel`] strictly read-only from `archive_root`.
/// `source` says how the report's commands reach the runs again.
pub(crate) fn load_comparison_model_from_archive(
    archive_root: &Path,
    job_ids: &[String],
    requested_factor: Option<&str>,
    source: ReportSource<'_>,
) -> Result<ComparisonReportModel> {
    if job_ids.len() < 2 {
        bail!(
            "multi-run comparison report requires at least 2 jobs; got {}",
            job_ids.len()
        );
    }
    reject_duplicate_job_ids(job_ids)?;
    let records = load_submission_records_from_archive_root(archive_root, job_ids)?;
    comparison_from_records(archive_root, &records, requested_factor, source)
}

pub(super) fn comparison_from_records(
    archive_root: &Path,
    records: &[SubmissionRecord],
    requested_factor: Option<&str>,
    source: ReportSource<'_>,
) -> Result<ComparisonReportModel> {
    #[cfg(test)]
    COMPARISON_MODELS.set(COMPARISON_MODELS.get() + 1);
    let (live, archive_label) = match source {
        ReportSource::Live => (true, ARCHIVE_ROOT_PLACEHOLDER),
        ReportSource::Archive(label) => (false, label),
    };
    let dataset = ReportDataset::load(archive_root, source)?;
    let (mut matrix, reports) = build_job_matrix_and_project(
        records,
        &SchedulerOptions::default(),
        true,
        true,
        |record, measurement| {
            single_run_from_measurement(&dataset, record, measurement, SingleRunDetail::Comparison)
        },
    );
    let runs = reports.into_iter().collect::<Result<Vec<_>>>()?;
    relabel_matrix_archive_root_paths(&mut matrix, &dataset.read_roots());
    let mut notes = matrix.notes.clone();
    let non_comparable_warning = notes
        .iter()
        .find(|n| n.starts_with("these runs come from different projects/specs"))
        .cloned();
    let has_redacted_snapshots = records.iter().any(|r| {
        r.config_snapshot_yaml.as_deref().is_some_and(|raw| {
            raw.contains("redacted_fingerprints:")
                || raw.contains(crate::redaction::REDACTED_CACHE_DIR_PLACEHOLDER)
                || raw.contains("<redacted-image:")
                || raw.contains("<redacted-wrap:")
                || raw.contains("<redacted:")
        })
    }) || notes
        .iter()
        .any(|n| n.contains("redacted during export") || n.contains("redacted in archive"));
    let script_sha256_differs = matrix
        .rows
        .iter()
        .any(|r| r.section == "provenance" && r.path == "script_sha256");

    // Candidate independent factors are differing rows in `config` or `resources`
    // (including `redacted_fingerprints.*` preserved across publish export).
    let candidate_factors: Vec<String> = matrix
        .rows
        .iter()
        .filter(|r| matches!(r.section.as_str(), "config" | "resources"))
        .map(|r| r.path.clone())
        .collect();

    let mut rejected_factor = None;
    let selected_factor = if let Some(req) = requested_factor {
        if candidate_factors.iter().any(|path| path == req) {
            Some(req.to_string())
        } else if req == "script_sha256" {
            if script_sha256_differs {
                Some("script_sha256".to_string())
            } else {
                let any_set = records.iter().any(|r| {
                    r.script_sha256
                        .as_deref()
                        .is_some_and(|s| !s.trim().is_empty())
                });
                let reason = if any_set {
                    "has the same value in every run".to_string()
                } else {
                    "is not set in any of the runs".to_string()
                };
                notes.push(format!("requested --factor '{req}' {reason}"));
                rejected_factor = Some(RejectedFactor {
                    path: req.to_string(),
                    reason,
                });
                None
            }
        } else if let Some(fp_path) = candidate_factors
            .iter()
            .find(|path| path.strip_prefix("redacted_fingerprints.") == Some(req))
        {
            Some(fp_path.clone())
        } else if let Some(row) = matrix.rows.iter().find(|r| r.path == req) {
            bail!(
                "requested --factor '{req}' is in section '{}', not an eligible config or \
                 resource setting",
                row.section
            );
        } else if metric_specs().iter().any(|m| m.spec.metric == req) {
            bail!(
                "requested --factor '{req}' is a measured outcome metric, not an eligible config \
                 or resource setting"
            );
        } else {
            let reason = factor_rejection_reason(records, req, &candidate_factors);
            notes.push(format!("requested --factor '{req}' {reason}"));
            rejected_factor = Some(RejectedFactor {
                path: req.to_string(),
                reason,
            });
            None
        }
    } else if candidate_factors.len() == 1 {
        Some(candidate_factors[0].clone())
    } else {
        if candidate_factors.len() > 1 {
            notes.push(format!(
                "{} config/resource fields differ; pass --factor <path> or select a primary factor in the report",
                candidate_factors.len()
            ));
        }
        None
    };

    let factor_values_by_idx: Vec<Option<String>> = selected_factor
        .as_deref()
        .and_then(|sel| matrix.rows.iter().find(|r| r.path == sel))
        .map(|r| r.values.clone())
        .unwrap_or_else(|| vec![None; runs.len()]);

    let mut run_inclusions = Vec::with_capacity(runs.len());
    for (idx, run) in runs.iter().enumerate() {
        let snap = &run.stats_output.inner;
        let summary = snap.summary.as_ref();
        let coverage_ratio = summary.and_then(|s| s.coverage_ratio);
        let scheduler_state = snap.scheduler.state.clone();
        let failed =
            snap.scheduler.failed || !scheduler_state.trim().eq_ignore_ascii_case("COMPLETED");
        let totals = run.totals_evidence;
        let fallback_sample_count = (run.sampling.sample_count > 0
            || summary.is_some_and(|s| {
                s.gpu_energy_wh.is_some()
                    || s.gpu_util_pct.is_some()
                    || s.idle_gpu_seconds.is_some()
                    || s.cpu_util_pct.is_some()
            }))
        .then_some(run.sampling.sample_count);
        let evidence = matrix
            .evidence
            .get(idx)
            .map(|e| RunMeasurementEvidence {
                telemetry_uptime_ratio: e.telemetry_uptime_ratio,
                wall_seconds: e.wall_seconds,
                sampler_interval_seconds: e.sampler_interval_seconds,
                sample_count: e.sample_count.or(fallback_sample_count),
                unobserved_tail_seconds: e.unobserved_tail_seconds,
                parsed_jsonl_lines: e.parsed_jsonl_lines,
                skipped_jsonl_lines: e.skipped_jsonl_lines,
                collectors: e
                    .collectors
                    .iter()
                    .map(|c| CollectorMeasurementEvidence {
                        collector: c.collector.clone(),
                        scope: c.scope.clone(),
                        expected_nodes: c.expected_nodes,
                        observed_nodes: c.observed_nodes,
                        degraded: c.degraded,
                        degraded_ticks: c.degraded_ticks,
                    })
                    .collect(),
            })
            .unwrap_or_else(|| RunMeasurementEvidence {
                sample_count: fallback_sample_count,
                ..Default::default()
            });
        // The allocation is as large as the record says or as a collector
        // was told to cover, whichever is larger.
        let expected_nodes = evidence
            .collectors
            .iter()
            .map(|c| c.expected_nodes as usize)
            .fold(run.expected_nodes, usize::max);
        let reasons = default_exclusion_reasons(&InclusionFacts {
            telemetry_uptime_ratio: coverage_ratio,
            gpu_energy_evidence: totals.gpu_energy,
            idle_gpu_evidence: totals.idle_gpu,
            observed_nodes: run.sampling.observed_nodes,
            expected_nodes,
            completed: !failed,
            scheduler_state: &scheduler_state,
        });
        let stated = |evidence: AllocationEvidence, value: Option<f64>| {
            value.filter(|_| evidence != AllocationEvidence::PartialNodeScope)
        };
        run_inclusions.push(RunInclusionStatus {
            job_id: run.job_id.clone(),
            factor_value: factor_values_by_idx.get(idx).cloned().flatten(),
            included_by_default: reasons.is_empty(),
            exclusion_reasons: reasons,
            coverage_ratio,
            supports_allocation_conclusions: run.supports_allocation_conclusions,
            expected_nodes,
            observed_nodes: run.sampling.observed_nodes,
            scheduler_state: Some(scheduler_state),
            gpu_energy_evidence: totals.gpu_energy,
            idle_gpu_evidence: totals.idle_gpu,
            gpu_energy_wh: stated(totals.gpu_energy, summary.and_then(|s| s.gpu_energy_wh)),
            gpu_util_mean_pct: summary
                .and_then(|s| s.gpu_util_pct.as_ref())
                .and_then(|u| u.mean),
            idle_gpu_seconds: stated(totals.idle_gpu, summary.and_then(|s| s.idle_gpu_seconds)),
            wall_seconds: run.wall_seconds,
            time_to_ready_s: summary
                .and_then(|s| s.time_to_ready_seconds)
                .map(|s| s as f64),
            peak_vram_gib: stated(totals.gpu_energy, run.percentiles.vram_used_peak_gib),
            evidence,
        });
    }

    let mut model = assemble_model(ObservedComparison {
        archive_label: archive_label.to_string(),
        live,
        dataset_sha256: dataset.dataset_sha256,
        matrix,
        candidate_factors,
        selected_factor,
        rejected_factor,
        has_redacted_snapshots,
        script_sha256_differs,
        non_comparable_warning,
        notes,
        run_inclusions,
        runs,
    });
    if requested_factor.is_none() && model.selected_factor.is_none() {
        attach_experiment_groups(&mut model);
    }
    Ok(model)
}

#[cfg(test)]
mod tests;
