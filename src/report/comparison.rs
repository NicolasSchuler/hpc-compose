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

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use anyhow::{Result, bail};
use serde::Serialize;

use crate::insight::run_telemetry::{round2, round4};
use crate::job::{
    AllocationEvidence, JobMatrixReport, JobMatrixRow, SchedulerOptions,
    build_job_matrix_report_with_options, load_submission_records_from_archive_root,
};
use crate::output::contract::DiffMatrixOutput;

use super::series::{
    ARCHIVE_ROOT_PLACEHOLDER, ReportSource, SingleRunReportModel, compute_dataset_sha256,
    load_single_run_model_for_record, utc_date_and_clock,
};

/// Smallest telemetry uptime (share of the run the sampler observed) a run
/// needs to be counted by default.
pub(crate) const DEFAULT_INCLUSION_MIN_COVERAGE: f64 = 0.95;

/// Runs each factor level needs before the difference between two levels is
/// stated with a Welch 95 % confidence interval. Below that the report states
/// the observed range and never a significance.
pub(crate) const MIN_RUNS_PER_LEVEL_FOR_CI: usize = 3;

/// An unobserved tail (time between the last telemetry sample and the end of
/// the job) of at most this many sampling intervals is measurement noise: the
/// sampler stops a little before the job does.
pub(crate) const UNOBSERVED_TAIL_TOLERANCE_INTERVALS: u64 = 2;

/// An unobserved tail of at most this many percent of the wall time is
/// measurement noise too; the larger of the two bounds applies.
pub(crate) const UNOBSERVED_TAIL_TOLERANCE_WALL_PERCENT: u64 = 1;

/// Runs whose telemetry uptime ratios lie within this spread are measured
/// alike. The spread is compared at a resolution of 0.01 percentage points.
pub(crate) const TELEMETRY_UPTIME_SPREAD_TOLERANCE: f64 = 0.05;

/// Skipped (malformed) telemetry lines of at most this many per thousand
/// parsed lines are measurement noise.
pub(crate) const SKIPPED_LINES_TOLERANCE_PER_MILLE: u64 = 1;

/// A collector that missed part of the allocation for at most this many
/// percent of the wall time is measurement noise.
pub(crate) const DEGRADED_TIME_TOLERANCE_WALL_PERCENT: u64 = 5;

/// The limits below which a difference in measurement quality between runs is
/// noise, as the report page reads them (one source for both
/// implementations).
#[derive(Debug, Clone, Copy, Serialize, PartialEq)]
pub(crate) struct MeasurementTolerances {
    pub(crate) min_telemetry_uptime_ratio: f64,
    pub(crate) min_runs_per_level_for_ci: usize,
    pub(crate) unobserved_tail_intervals: u64,
    pub(crate) unobserved_tail_wall_percent: u64,
    pub(crate) telemetry_uptime_spread: f64,
    pub(crate) skipped_lines_per_mille: u64,
    pub(crate) degraded_time_wall_percent: u64,
}

impl MeasurementTolerances {
    /// The limits this build applies.
    pub(crate) const CURRENT: Self = Self {
        min_telemetry_uptime_ratio: DEFAULT_INCLUSION_MIN_COVERAGE,
        min_runs_per_level_for_ci: MIN_RUNS_PER_LEVEL_FOR_CI,
        unobserved_tail_intervals: UNOBSERVED_TAIL_TOLERANCE_INTERVALS,
        unobserved_tail_wall_percent: UNOBSERVED_TAIL_TOLERANCE_WALL_PERCENT,
        telemetry_uptime_spread: TELEMETRY_UPTIME_SPREAD_TOLERANCE,
        skipped_lines_per_mille: SKIPPED_LINES_TOLERANCE_PER_MILLE,
        degraded_time_wall_percent: DEGRADED_TIME_TOLERANCE_WALL_PERCENT,
    };
}

/// Role of one row of the run matrix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FactorRole {
    PrimaryFactor,
    ExpectedVariation,
    /// A measurement-quality fact (telemetry uptime, unobserved tail, skipped
    /// lines, collector degradation) that differs between the counted runs
    /// only within the tolerances of [`MeasurementTolerances`]: noise, not a
    /// reason to doubt a difference.
    MeasurementQuality,
    UncontrolledConfounder,
    MetricOutcome,
}

/// One annotated row of the diff-only run matrix.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct FactorMatrixRow {
    pub(crate) section: String,
    pub(crate) path: String,
    /// Plain-English name of the field; the path itself when it has none.
    pub(crate) label: String,
    pub(crate) values: Vec<Option<String>>,
    pub(crate) role: FactorRole,
    pub(crate) note: Option<String>,
    /// True when at least two counted runs disagree on the value.
    pub(crate) differs_among_included: bool,
    /// True when counted runs agree and only runs left out differ.
    pub(crate) differs_only_via_excluded: bool,
}

/// A setting other than the primary factor that differs among counted runs.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct ConfounderSummary {
    pub(crate) path: String,
    pub(crate) plain_label: String,
    /// Values among counted runs, such as `88003 = H100 · others = A100`.
    pub(crate) values_summary: String,
    /// True when the value mix differs between factor levels, so the factor's
    /// effect cannot be separated from this setting.
    pub(crate) differs_between_groups: bool,
}

/// Treatment-versus-baseline difference of one metric between two levels of
/// the primary factor, over counted runs only.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct MetricContrast {
    pub(crate) metric: String,
    pub(crate) label: String,
    /// The metric's name inside a sentence, such as `wall time`.
    pub(crate) prose_label: String,
    pub(crate) unit: String,
    pub(crate) baseline_level: String,
    pub(crate) treatment_level: String,
    pub(crate) n_base: usize,
    pub(crate) n_treat: usize,
    pub(crate) mean_base: f64,
    pub(crate) mean_treat: f64,
    /// `(treatment − baseline) / |baseline|` in percent.
    pub(crate) delta_pct: Option<f64>,
    /// Baseline mean over treatment mean for durations (above 1 means the
    /// treatment is faster).
    pub(crate) speedup_x: Option<f64>,
    /// `welch_ci95` (both levels have at least
    /// [`MIN_RUNS_PER_LEVEL_FOR_CI`] runs), `pairwise_range`, or
    /// `single_pair` (one run per level, no interval).
    pub(crate) interval_kind: String,
    /// Bounds on `treatment − baseline` in metric units.
    pub(crate) interval_low: Option<f64>,
    pub(crate) interval_high: Option<f64>,
    /// The same bounds in percent of the baseline mean.
    pub(crate) interval_low_pct: Option<f64>,
    pub(crate) interval_high_pct: Option<f64>,
    /// Runs the baseline level lacks for a Welch 95 % interval.
    pub(crate) runs_to_add_base: usize,
    /// Runs the treatment level lacks for a Welch 95 % interval.
    pub(crate) runs_to_add_treat: usize,
    /// Bias-corrected standardized mean difference (both levels need at
    /// least 2 runs).
    pub(crate) hedges_g: Option<f64>,
    /// True when a counted run's value of this total is a lower bound, so
    /// the means are lower bounds too.
    pub(crate) lower_bound: bool,
    /// True when any counted baseline contributor states this total as a lower
    /// bound.
    pub(crate) base_lower_bound: bool,
    /// True when any counted treatment contributor states this total as a lower
    /// bound.
    pub(crate) treat_lower_bound: bool,
    /// True when another setting's value mix differs between the two levels.
    pub(crate) confounded: bool,
}

/// One-sentence answer to "did the factor change anything?".
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct ComparisonVerdict {
    /// Which sentence this is: `significant`, `no_difference`, `range_only`,
    /// `single_pair`, `confounded`, `too_few_runs`, `no_factor`,
    /// `single_level`, or `no_metrics`.
    pub(crate) id: String,
    /// `significant`, `confounded`, `inconclusive`, or `no_difference`.
    pub(crate) status: String,
    /// The verdict as one sentence that reads on its own.
    pub(crate) headline: String,
    /// What is missing for a firmer statement; empty when nothing is.
    pub(crate) detail: String,
    /// The evidence behind the sentence, one line each.
    pub(crate) reasons: Vec<String>,
}

/// Mean trace of the counted runs of one factor level on the overlay grid.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct GroupMeanSeries {
    pub(crate) factor_level: String,
    /// Position of the level in `PhaseAlignedOverlay::factor_levels`, which
    /// selects its color and dash pattern.
    pub(crate) series_index: usize,
    pub(crate) gpu_util_pct: Vec<Option<f64>>,
    pub(crate) gpu_power_w: Vec<Option<f64>>,
    pub(crate) vram_used_gib: Vec<Option<f64>>,
}

/// Measurement-quality facts of one run as numbers; the tolerance rules of
/// [`measurement_within_tolerance`] read them.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub(crate) struct RunMeasurementEvidence {
    pub(crate) telemetry_uptime_ratio: Option<f64>,
    pub(crate) wall_seconds: Option<u64>,
    pub(crate) sampler_interval_seconds: Option<u64>,
    pub(crate) unobserved_tail_seconds: Option<u64>,
    pub(crate) parsed_jsonl_lines: Option<u64>,
    pub(crate) skipped_jsonl_lines: Option<u64>,
    pub(crate) collectors: Vec<CollectorMeasurementEvidence>,
}

/// Node coverage of one collector of one run as numbers.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub(crate) struct CollectorMeasurementEvidence {
    pub(crate) collector: String,
    pub(crate) scope: String,
    pub(crate) expected_nodes: u32,
    pub(crate) observed_nodes: u32,
    pub(crate) degraded: bool,
    pub(crate) degraded_ticks: Option<u64>,
}

/// Default inclusion evaluation and outcome metrics of one run.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct RunInclusionStatus {
    pub(crate) job_id: String,
    pub(crate) factor_value: Option<String>,
    pub(crate) included_by_default: bool,
    /// Why the run is left out by default, in plain words.
    pub(crate) exclusion_reasons: Vec<String>,
    pub(crate) coverage_ratio: Option<f64>,
    pub(crate) supports_allocation_conclusions: bool,
    pub(crate) expected_nodes: usize,
    pub(crate) observed_nodes: usize,
    pub(crate) scheduler_state: Option<String>,
    /// How the GPU energy total may be stated: a `lower_bound` total is
    /// counted and marked `≥`.
    pub(crate) gpu_energy_evidence: AllocationEvidence,
    /// How the idle GPU time total may be stated.
    pub(crate) idle_gpu_evidence: AllocationEvidence,
    /// GPU energy total; absent when the allocation was never observed as a
    /// whole.
    pub(crate) gpu_energy_wh: Option<f64>,
    pub(crate) gpu_util_mean_pct: Option<f64>,
    /// Idle GPU time total; absent when the allocation was never observed as
    /// a whole.
    pub(crate) idle_gpu_seconds: Option<f64>,
    pub(crate) wall_seconds: Option<f64>,
    pub(crate) time_to_ready_s: Option<f64>,
    /// Peak fleet VRAM in use (sum over GPUs) in GiB.
    pub(crate) peak_vram_gib: Option<f64>,
    pub(crate) evidence: RunMeasurementEvidence,
}

/// Statistical summary for one metric across `included_count` of
/// `total_count` runs (three runs or more: 95 % Student's-t CI; two: range
/// only).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct MetricAggregate {
    pub(crate) metric: String,
    pub(crate) unit: String,
    pub(crate) group_label: String,
    pub(crate) included_count: usize,
    pub(crate) total_count: usize,
    pub(crate) comparable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) not_comparable_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) mean: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) std_dev: Option<f64>,
    /// Populated ONLY when `included_count >= 3`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) ci95_half_width: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) min: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) max: Option<f64>,
    /// `"ci95"`, `"range_only"`, `"individual_only"`, or `"not_comparable"`.
    pub(crate) summary_kind: String,
    /// True when a counted run's value of this total is a lower bound.
    pub(crate) lower_bound: bool,
}

/// One run's phase-aligned (`t = 0`) resampled series for overlay plotting.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct AlignedOverlayRun {
    pub(crate) job_id: String,
    pub(crate) included_by_default: bool,
    pub(crate) factor_value: Option<String>,
    pub(crate) anchor_unix: u64,
    pub(crate) gpu_util_pct: Vec<Option<f64>>,
    pub(crate) gpu_power_w: Vec<Option<f64>>,
    pub(crate) vram_used_gib: Vec<Option<f64>>,
}

/// Phase-aligned overlay grid resampled to the coarsest interval among counted
/// runs.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct PhaseAlignedOverlay {
    pub(crate) anchor_label: String,
    /// `job_start`, `all_services_ready`, then shared phases in declared order.
    pub(crate) available_anchors: Vec<String>,
    pub(crate) resample_interval_seconds: u64,
    pub(crate) grid_rel_s: Vec<f64>,
    /// Primary-factor levels in first-appearance order.
    pub(crate) factor_levels: Vec<String>,
    pub(crate) runs: Vec<AlignedOverlayRun>,
    pub(crate) group_means: Vec<GroupMeanSeries>,
    /// Notices such as `Runs 1 and 2 have identical GPU % traces`, so hidden
    /// overlapping lines are never mistaken for missing runs.
    pub(crate) overlap_notes: Vec<String>,
    /// Job IDs omitted from this overlay because they lack the selected anchor
    /// (for example a phase or service-readiness marker), never silently
    /// aligned to job start.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) missing_anchor_job_ids: Vec<String>,
}

/// One metric the report compares, as the report page reads it.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub(crate) struct MetricSpec {
    /// Metric id, which is also the name of the value on a
    /// [`RunInclusionStatus`].
    pub(crate) metric: &'static str,
    pub(crate) label: &'static str,
    /// The metric's name inside a sentence.
    pub(crate) prose_label: &'static str,
    pub(crate) unit: &'static str,
    /// Durations also report a speedup.
    pub(crate) duration: bool,
    /// Integrated totals are only comparable between runs observed for
    /// about the same share of their time.
    pub(crate) uptime_sensitive: bool,
    /// Name of the [`RunInclusionStatus`] field holding the evidence class of
    /// this total, for totals summed over the whole allocation.
    pub(crate) evidence_field: Option<&'static str>,
}

/// Complete deterministic multi-run comparison model for `diff --html`,
/// `diff --svg`, and multi-job `jobs export --report`.
#[derive(Debug, Serialize)]
pub(crate) struct ComparisonReportModel {
    pub(crate) tool_version: String,
    pub(crate) archive_label: String,
    /// The report was rendered from tracked jobs, not from an archive: its
    /// commands omit `--archive-root`.
    pub(crate) live: bool,
    pub(crate) dataset_sha256: String,
    pub(crate) job_ids: Vec<String>,
    /// What was run: the display name the runs share, the names joined when
    /// they are few, else the number of runs.
    pub(crate) workload_name: String,
    /// UTC dates the runs span, such as `2026-12-08 – 2026-12-10 UTC`.
    pub(crate) run_date_range: String,
    pub(crate) selected_factor: Option<String>,
    /// Last segment of the selected factor's path, such as `TP_SIZE`.
    pub(crate) factor_name: Option<String>,
    pub(crate) candidate_factors: Vec<String>,
    /// Uncontrolled confounder rows that differ among counted runs.
    pub(crate) confounder_count: usize,
    /// Matrix rows on which every run agrees.
    pub(crate) identical_field_count: usize,
    /// Matrix rows that differ only through runs left out by default.
    pub(crate) excluded_only_field_count: usize,
    /// Measurement-quality rows that differ among counted runs within
    /// tolerance.
    pub(crate) measurement_tolerance_count: usize,
    pub(crate) tolerances: MeasurementTolerances,
    pub(crate) metric_specs: Vec<MetricSpec>,
    pub(crate) verdict_metrics: Vec<&'static str>,
    pub(crate) confounders: Vec<ConfounderSummary>,
    pub(crate) notes: Vec<String>,
    pub(crate) diff_matrix_output: DiffMatrixOutput,
    pub(crate) factor_rows: Vec<FactorMatrixRow>,
    pub(crate) run_inclusions: Vec<RunInclusionStatus>,
    pub(crate) aggregates: Vec<MetricAggregate>,
    pub(crate) contrasts: Vec<MetricContrast>,
    pub(crate) verdict: ComparisonVerdict,
    pub(crate) overlay: PhaseAlignedOverlay,
    pub(crate) runs: Vec<SingleRunReportModel>,
}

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
    let (live, archive_label) = match source {
        ReportSource::Live => (true, ARCHIVE_ROOT_PLACEHOLDER),
        ReportSource::Archive(label) => (false, label),
    };
    let records = load_submission_records_from_archive_root(archive_root, job_ids)?;
    let options = SchedulerOptions {
        squeue_bin: "squeue".to_string(),
        sacct_bin: "sacct".to_string(),
    };
    let mut matrix = build_job_matrix_report_with_options(&records, &options, true, true);
    // The matrix names nothing of the machine the report was rendered on: not
    // the staging directory of a live report, not the place an archive sits.
    let canonical_root =
        fs::canonicalize(archive_root).unwrap_or_else(|_| archive_root.to_path_buf());
    let mut read_roots = vec![canonical_root.as_path()];
    if archive_root.is_absolute() {
        read_roots.push(archive_root);
    }
    relabel_matrix_archive_root_paths(&mut matrix, &read_roots);

    let mut runs = Vec::with_capacity(records.len());
    for record in records {
        runs.push(load_single_run_model_for_record(
            archive_root,
            record,
            source,
        )?);
    }

    let mut notes = matrix.notes.clone();

    // Candidate independent factors are differing rows in `config` or `resources`.
    let candidate_factors: Vec<String> = matrix
        .rows
        .iter()
        .filter(|r| matches!(r.section.as_str(), "config" | "resources"))
        .map(|r| r.path.clone())
        .collect();

    let selected_factor = if let Some(req) = requested_factor {
        if candidate_factors.iter().any(|path| path == req) {
            Some(req.to_string())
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
            notes.push(format!(
                "requested --factor '{req}' does not differ across the selected runs"
            ));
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
        let evidence = matrix
            .evidence
            .get(idx)
            .map(|e| RunMeasurementEvidence {
                telemetry_uptime_ratio: e.telemetry_uptime_ratio,
                wall_seconds: e.wall_seconds,
                sampler_interval_seconds: e.sampler_interval_seconds,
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
            .unwrap_or_default();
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
            peak_vram_gib: run.percentiles.vram_used_peak_gib,
            evidence,
        });
    }

    let selection: Vec<bool> = run_inclusions
        .iter()
        .map(|r| r.included_by_default)
        .collect();
    let analysis = analyze_selection(
        &matrix.rows,
        selected_factor.as_deref(),
        candidate_factors.len(),
        &run_inclusions,
        &selection,
    );
    let levels = FactorGroups::new(&run_inclusions, &selection).levels;
    let overlay = build_phase_aligned_overlay(&runs, &run_inclusions, &levels);
    let dataset_sha256 = compute_dataset_sha256(archive_root);
    let workload_name = workload_name(&runs);
    let run_date_range = run_date_range(&runs);
    let factor_name = selected_factor.as_deref().map(factor_short_name);
    let diff_matrix_output = DiffMatrixOutput::new(matrix);

    Ok(ComparisonReportModel {
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        archive_label: archive_label.to_string(),
        live,
        dataset_sha256,
        job_ids: runs.iter().map(|r| r.job_id.clone()).collect(),
        workload_name,
        run_date_range,
        selected_factor,
        factor_name,
        candidate_factors,
        confounder_count: analysis.confounder_count,
        identical_field_count: analysis.identical_field_count,
        excluded_only_field_count: analysis.excluded_only_field_count,
        measurement_tolerance_count: analysis.measurement_tolerance_count,
        tolerances: MeasurementTolerances::CURRENT,
        metric_specs: metric_specs().iter().map(|m| m.spec).collect(),
        verdict_metrics: VERDICT_METRICS.to_vec(),
        confounders: analysis.confounders,
        notes,
        diff_matrix_output,
        factor_rows: analysis.factor_rows,
        run_inclusions,
        aggregates: analysis.aggregates,
        contrasts: analysis.contrasts,
        verdict: analysis.verdict,
        overlay,
        runs,
    })
}

/// States every path of the matrix under the directory the runs were read
/// from (the thrown-away export of a live report, or an archive) relative to
/// the [`ARCHIVE_ROOT_PLACEHOLDER`], as the embedded single-run models do for
/// their own records: the report names neither a temporary directory nor the
/// place an archive sits, and two renderings of the same runs are the same
/// bytes. `read_roots` are the absolute spellings of that directory.
fn relabel_matrix_archive_root_paths(matrix: &mut JobMatrixReport, read_roots: &[&Path]) {
    let label = Path::new(ARCHIVE_ROOT_PLACEHOLDER);
    let relabel_text = |text: &mut String| {
        for root in read_roots {
            let root = root.to_string_lossy();
            if !root.is_empty() && text.contains(root.as_ref()) {
                *text = text.replace(root.as_ref(), ARCHIVE_ROOT_PLACEHOLDER);
            }
        }
    };
    for run in &mut matrix.runs {
        if let Some(rest) = read_roots
            .iter()
            .find_map(|root| run.compose_file.strip_prefix(root).ok())
        {
            run.compose_file = if rest.as_os_str().is_empty() {
                label.to_path_buf()
            } else {
                label.join(rest)
            };
        }
    }
    for row in &mut matrix.rows {
        row.values.iter_mut().flatten().for_each(&relabel_text);
    }
    matrix.notes.iter_mut().for_each(&relabel_text);
}

/// What was run, for the report header: the display name the runs share, the
/// names joined when there are at most three, else the number of runs (as
/// when no run has a name).
fn workload_name(runs: &[SingleRunReportModel]) -> String {
    let mut names: Vec<&str> = Vec::new();
    for run in runs {
        // A run without a name is displayed as its job, which names no workload.
        let unnamed = run.display_name == format!("Job {}", run.job_id);
        if !unnamed && !names.contains(&run.display_name.as_str()) {
            names.push(run.display_name.as_str());
        }
    }
    match names.as_slice() {
        [one] => (*one).to_string(),
        few if (2..=3).contains(&few.len()) => few.join(" / "),
        _ => format!("{} runs", runs.len()),
    }
}

/// UTC dates the runs span: `2026-12-08 UTC` or `2026-12-08 – 2026-12-10 UTC`.
fn run_date_range(runs: &[SingleRunReportModel]) -> String {
    let first = runs.iter().map(|r| r.t0_unix).min();
    let last = runs.iter().map(|r| r.t_end_unix.max(r.t0_unix)).max();
    let (Some(first), Some(last)) = (first, last) else {
        return String::new();
    };
    let (from, to) = (utc_date_and_clock(first).0, utc_date_and_clock(last).0);
    if from == to {
        format!("{from} UTC")
    } else {
        format!("{from} – {to} UTC")
    }
}

/// Last segment of a factor path: `TP_SIZE` of
/// `services.app.environment.TP_SIZE`.
pub(crate) fn factor_short_name(path: &str) -> String {
    path.rsplit('.').next().unwrap_or(path).to_string()
}

/// `value` with `decimals` places, halves rounded away from zero. The report
/// page rounds the same way, so both state the same digits.
pub(crate) fn fixed(value: f64, decimals: usize) -> String {
    let scale = 10_f64.powi(decimals as i32);
    let rounded = (value * scale).round() / scale;
    let rounded = if rounded == 0.0 { 0.0 } else { rounded };
    format!("{rounded:.decimals$}")
}

/// [`fixed`] with a typographic sign: `−4.2`, `+4.2`, and `0.0` for a value
/// that rounds to zero.
pub(crate) fn signed(value: f64, decimals: usize) -> String {
    let text = fixed(value.abs(), decimals);
    if text.chars().all(|c| c == '0' || c == '.') {
        text
    } else if value < 0.0 {
        format!("−{text}")
    } else {
        format!("+{text}")
    }
}

/// What decides whether a run is counted by default.
struct InclusionFacts<'a> {
    telemetry_uptime_ratio: Option<f64>,
    gpu_energy_evidence: AllocationEvidence,
    idle_gpu_evidence: AllocationEvidence,
    observed_nodes: usize,
    expected_nodes: usize,
    completed: bool,
    scheduler_state: &'a str,
}

/// Why a run is left out by default, in plain words; empty when it counts.
///
/// A run is left out when its telemetry uptime is below
/// [`DEFAULT_INCLUSION_MIN_COVERAGE`] or unknown, when its telemetry never
/// covered the whole allocation (evidence class
/// [`AllocationEvidence::PartialNodeScope`]), or when the job did not
/// complete. A run whose nodes were all observed but with gaps
/// ([`AllocationEvidence::LowerBound`]) counts: its totals are lower bounds
/// and are marked as such.
fn default_exclusion_reasons(facts: &InclusionFacts<'_>) -> Vec<String> {
    let mut reasons = Vec::new();
    match facts.telemetry_uptime_ratio {
        Some(ratio) if ratio < DEFAULT_INCLUSION_MIN_COVERAGE => reasons.push(format!(
            "telemetry uptime {} % is below the {} % needed",
            fixed(ratio * 100.0, 1),
            fixed(DEFAULT_INCLUSION_MIN_COVERAGE * 100.0, 0)
        )),
        Some(_) => {}
        None => reasons.push("telemetry uptime unknown".to_string()),
    }
    if facts.gpu_energy_evidence == AllocationEvidence::PartialNodeScope
        || facts.idle_gpu_evidence == AllocationEvidence::PartialNodeScope
    {
        let (observed, expected) = (facts.observed_nodes, facts.expected_nodes.max(1));
        reasons.push(if observed < expected {
            format!(
                "only {observed} of {expected} nodes {} observed",
                if observed == 1 { "was" } else { "were" }
            )
        } else {
            "telemetry did not observe the whole allocation".to_string()
        });
    }
    if !facts.completed {
        reasons.push(format!("job did not complete ({})", facts.scheduler_state));
    }
    reasons
}

/// `(differs among counted runs, differs only through runs left out)`; a
/// missing value counts as its own value.
fn row_difference(values: &[Option<String>], included: &[bool]) -> (bool, bool) {
    let distinct = |include: &dyn Fn(usize) -> bool| -> usize {
        values
            .iter()
            .enumerate()
            .filter(|(idx, _)| include(*idx))
            .map(|(_, value)| value.as_deref())
            .collect::<BTreeSet<_>>()
            .len()
    };
    let among_included = distinct(&|idx| included.get(idx).copied().unwrap_or(false)) >= 2;
    let among_all = distinct(&|_| true) >= 2;
    (among_included, !among_included && among_all)
}

/// Plain-English name of a matrix field; unknown fields keep their path.
fn plain_field_label(section: &str, path: &str) -> String {
    let known = match path {
        "host.gpu_model" => "GPU model",
        "host.gpu_count" => "GPU count",
        "host.gpu_vendor" => "GPU vendor",
        "host.gpu_driver" => "GPU driver",
        "host.gpu_memory_mib" => "GPU memory",
        "host.gpu_mig_mode" => "MIG mode",
        "host.gpu_mig_profile" => "MIG profile",
        "host.node_count" => "node count",
        "host.nodelist" => "node list",
        "host.arch" => "CPU architecture",
        "host.kernel" => "kernel",
        "host.slurm_version" => "Slurm version",
        "host.runtime_backend" => "container runtime",
        "host.runtime_version" => "container runtime version",
        "scheduler.state" => "scheduler state",
        "scheduler.failed" => "job failure",
        "first_failure.service" => "first failing service",
        "first_failure.exit_code" => "first failure exit code",
        _ => "",
    };
    if !known.is_empty() {
        return known.to_string();
    }
    let outcome_field = |field: &str| -> Option<&'static str> {
        Some(match field {
            "queue_wait_s" => "queue wait (s)",
            "time_to_ready_s" => "time to ready (s)",
            "wall_s" => "wall time (s)",
            "duration_seconds" => "duration (s)",
            "cpu_util_mean_pct" => "CPU utilization (mean %)",
            "gpu_util_mean_pct" => "GPU utilization (mean %)",
            "gpu_mem_peak_mib" => "peak GPU memory (MiB)",
            "idle_gpu_s" => "idle GPU time (GPU-s)",
            "declared_idle_gpu_seconds" => "declared idle GPU time (GPU-s)",
            "undeclared_idle_gpu_seconds" => "undeclared idle GPU time (GPU-s)",
            "observed_s" => "observed time (s)",
            "uncovered_s" => "unobserved time (s)",
            "coverage_ratio" => "telemetry uptime (ratio)",
            "gpu_energy_j" => "GPU energy (J)",
            "gpu_energy_wh" => "GPU energy (Wh)",
            "gpu_power_mean_w" => "mean GPU power (W)",
            _ => return None,
        })
    };
    match section {
        "evidence" => {
            let label = match path {
                "coverage_ratio" => Some("telemetry uptime".to_string()),
                "attempt_scope" => Some("requeue attempt scope".to_string()),
                "unobserved_tail_s" => Some("unobserved tail".to_string()),
                "skipped_jsonl_lines" => Some("skipped telemetry lines".to_string()),
                _ => path.split_once('.').map(|(collector, field)| {
                    let field = match field {
                        "nodes" => "nodes observed",
                        "degraded_ticks" => "degraded samples",
                        "supports_allocation_conclusions" => "allocation-wide evidence",
                        other => other,
                    };
                    format!("{} collector {field}", collector.to_ascii_uppercase())
                }),
            };
            if let Some(label) = label {
                return label;
            }
        }
        "metrics" => {
            if let Some(label) = outcome_field(path) {
                return label.to_string();
            }
        }
        "phases" => {
            // `phases.<phase>.<field>`; a phase name may itself contain dots.
            if let Some((phase, field)) = path
                .strip_prefix("phases.")
                .and_then(|rest| rest.rsplit_once('.'))
                && let Some(label) = outcome_field(field)
            {
                return format!("{phase} · {label}");
            }
        }
        "config" | "resources" => {
            // An environment variable is named by itself; the service it is
            // set on stays in the path shown next to it.
            if let Some((_, variable)) = path.rsplit_once(".environment.")
                && !variable.is_empty()
            {
                return variable.to_string();
            }
        }
        _ => {}
    }
    path.to_string()
}

/// Shortens a displayed setting value.
fn short_value(value: Option<&str>) -> String {
    match value {
        None => "—".to_string(),
        Some(text) if text.chars().count() > 40 => {
            format!("{}…", text.chars().take(39).collect::<String>())
        }
        Some(text) => text.to_string(),
    }
}

/// `88003 = H100 · others = A100` when one value is shared by most counted
/// runs, else `88001 = a · 88002 = b · …`.
fn summarize_included_values(
    values: &[Option<String>],
    inclusions: &[RunInclusionStatus],
    selection: &[bool],
) -> String {
    let mut by_value: BTreeMap<Option<&str>, Vec<&str>> = BTreeMap::new();
    let mut first_seen: Vec<Option<&str>> = Vec::new();
    for (idx, (inc, value)) in inclusions.iter().zip(values).enumerate() {
        if !selection.get(idx).copied().unwrap_or(false) {
            continue;
        }
        let key = value.as_deref();
        if !by_value.contains_key(&key) {
            first_seen.push(key);
        }
        by_value.entry(key).or_default().push(inc.job_id.as_str());
    }
    let majority = first_seen
        .iter()
        .copied()
        .max_by(|a, b| {
            by_value[a]
                .len()
                .cmp(&by_value[b].len())
                // Prefer the earliest value on ties.
                .then_with(|| {
                    let pos = |v: &Option<&str>| first_seen.iter().position(|x| x == v);
                    pos(b).cmp(&pos(a))
                })
        })
        .filter(|value| by_value[value].len() >= 2);
    let mut parts: Vec<String> = Vec::new();
    for value in &first_seen {
        if Some(*value) == majority {
            continue;
        }
        parts.push(format!(
            "{} = {}",
            by_value[value].join(", "),
            short_value(*value)
        ));
    }
    if let Some(value) = majority {
        parts.push(format!("others = {}", short_value(value)));
    }
    parts.join(" · ")
}

/// Counted runs grouped by primary-factor level.
struct FactorGroups<'a> {
    /// Levels in first-appearance order across all runs (counted or not).
    levels: Vec<String>,
    /// Counted runs of each level, aligned with `levels`.
    included: Vec<Vec<&'a RunInclusionStatus>>,
    /// Run index of every counted run of each level, aligned with `levels`.
    included_idx: Vec<Vec<usize>>,
}

impl<'a> FactorGroups<'a> {
    fn new(inclusions: &'a [RunInclusionStatus], selection: &[bool]) -> Self {
        let mut levels: Vec<String> = Vec::new();
        for inc in inclusions {
            if let Some(level) = &inc.factor_value
                && !levels.contains(level)
            {
                levels.push(level.clone());
            }
        }
        let mut included = vec![Vec::new(); levels.len()];
        let mut included_idx = vec![Vec::new(); levels.len()];
        for (idx, inc) in inclusions.iter().enumerate() {
            let Some(level) = inc.factor_value.as_ref() else {
                continue;
            };
            if selection.get(idx).copied().unwrap_or(false)
                && let Some(pos) = levels.iter().position(|l| l == level)
            {
                included[pos].push(inc);
                included_idx[pos].push(idx);
            }
        }
        Self {
            levels,
            included,
            included_idx,
        }
    }

    /// Level with the most counted runs, if any has one; on a tie the level
    /// whose first counted run comes first. Only counted runs decide, so
    /// leaving a run out of the selection and rendering the report without
    /// that run pick the same baseline.
    fn baseline(&self) -> Option<usize> {
        (0..self.levels.len())
            .filter(|&pos| !self.included[pos].is_empty())
            .max_by(|&a, &b| {
                self.included[a]
                    .len()
                    .cmp(&self.included[b].len())
                    .then_with(|| self.included_idx[b][0].cmp(&self.included_idx[a][0]))
            })
    }

    /// Levels with counted runs other than the baseline, ordered by their
    /// first counted run.
    fn treatments(&self) -> Vec<usize> {
        let baseline = self.baseline();
        let mut treatments: Vec<usize> = (0..self.levels.len())
            .filter(|&pos| Some(pos) != baseline && !self.included[pos].is_empty())
            .collect();
        treatments.sort_by_key(|&pos| self.included_idx[pos][0]);
        treatments
    }

    fn populated_level_count(&self) -> usize {
        self.included.iter().filter(|runs| !runs.is_empty()).count()
    }

    /// Whether the value mix of a row differs between the counted runs of two
    /// levels.
    fn row_mix_differs(&self, values: &[Option<String>], a: usize, b: usize) -> bool {
        row_mix_differs_for_indices(values, &self.included_idx[a], &self.included_idx[b])
    }

    fn row_mix_differs_between_any_levels(&self, values: &[Option<String>]) -> bool {
        let populated: Vec<usize> = (0..self.levels.len())
            .filter(|&pos| !self.included[pos].is_empty())
            .collect();
        populated.iter().enumerate().any(|(i, &a)| {
            populated[i + 1..]
                .iter()
                .any(|&b| self.row_mix_differs(values, a, b))
        })
    }

    /// Indices of counted runs in `level_pos` that contribute a finite value
    /// for `metric`.
    fn metric_contributor_indices(
        &self,
        inclusions: &[RunInclusionStatus],
        level_pos: usize,
        metric: &ContrastMetric,
    ) -> Vec<usize> {
        self.included_idx[level_pos]
            .iter()
            .copied()
            .filter(|&idx| {
                inclusions
                    .get(idx)
                    .and_then(|r| (metric.extract)(r))
                    .is_some_and(f64::is_finite)
            })
            .collect()
    }
}

/// Whether the value mix of `values` differs between two contributor index sets.
fn row_mix_differs_for_indices(
    values: &[Option<String>],
    indices_a: &[usize],
    indices_b: &[usize],
) -> bool {
    let (n_a, n_b) = (indices_a.len(), indices_b.len());
    if n_a == 0 || n_b == 0 {
        return false;
    }
    let mix = |indices: &[usize]| -> BTreeMap<Option<&str>, usize> {
        let mut counts = BTreeMap::new();
        for &idx in indices {
            let value = values.get(idx).and_then(|v| v.as_deref());
            *counts.entry(value).or_insert(0) += 1;
        }
        counts
    };
    let (mix_a, mix_b) = (mix(indices_a), mix(indices_b));
    let keys: BTreeSet<&Option<&str>> = mix_a.keys().chain(mix_b.keys()).collect();
    keys.into_iter().any(|key| {
        let count_a = mix_a.get(key).copied().unwrap_or(0);
        let count_b = mix_b.get(key).copied().unwrap_or(0);
        count_a * n_b != count_b * n_a
    })
}

/// Whether a confounder row confounds the contrast between two finite
/// contributor index sets. Evidence rows are re-evaluated on the pair's own
/// contributors so an outlier in a third level does not contaminate clean
/// pairwise contrasts.
fn row_confounds_pair(
    row: &FactorMatrixRow,
    base_idx: &[usize],
    treat_idx: &[usize],
    inclusions: &[RunInclusionStatus],
) -> bool {
    if !row_mix_differs_for_indices(&row.values, base_idx, treat_idx) {
        return false;
    }
    if row.section == "evidence" {
        let pair_evidence: Vec<&RunMeasurementEvidence> = base_idx
            .iter()
            .chain(treat_idx.iter())
            .filter_map(|&idx| inclusions.get(idx).map(|r| &r.evidence))
            .collect();
        return !measurement_within_tolerance(&row.path, &pair_evidence);
    }
    true
}

/// Whether an uptime-sensitive metric is comparable across `runs`. Fails closed
/// whenever two or more runs contribute and any run lacks a known telemetry
/// uptime ratio or the uptime spread exceeds tolerance.
fn uptime_comparable(runs: &[&RunInclusionStatus]) -> std::result::Result<(), String> {
    if runs.len() < 2 {
        return Ok(());
    }
    let ratios: Vec<f64> = runs.iter().filter_map(|r| r.coverage_ratio).collect();
    if ratios.len() < runs.len() {
        return Err("not comparable (telemetry uptime unknown for at least one run)".to_string());
    }
    let (low, high) = min_max(&ratios);
    if !uptime_spread_within_tolerance(low, high) {
        return Err(format!(
            "not comparable (telemetry uptime differs: {} … {} %)",
            fixed(low * 100.0, 1),
            fixed(high * 100.0, 1)
        ));
    }
    Ok(())
}

/// One compared metric with the way its value is read from a run.
struct ContrastMetric {
    spec: MetricSpec,
    extract: fn(&RunInclusionStatus) -> Option<f64>,
    /// Evidence class of the total, for totals summed over the allocation.
    evidence: Option<fn(&RunInclusionStatus) -> AllocationEvidence>,
}

/// The compared metrics, in the order the report lists them.
fn metric_specs() -> [ContrastMetric; 6] {
    [
        ContrastMetric {
            spec: MetricSpec {
                metric: "wall_seconds",
                label: "Wall time",
                prose_label: "wall time",
                unit: "s",
                duration: true,
                uptime_sensitive: false,
                evidence_field: None,
            },
            extract: |r| r.wall_seconds,
            evidence: None,
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "gpu_energy_wh",
                label: "GPU energy",
                prose_label: "GPU energy",
                unit: "Wh",
                duration: false,
                uptime_sensitive: true,
                evidence_field: Some("gpu_energy_evidence"),
            },
            extract: |r| r.gpu_energy_wh,
            evidence: Some(|r| r.gpu_energy_evidence),
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "gpu_util_mean_pct",
                label: "GPU utilization",
                prose_label: "GPU utilization",
                unit: "%",
                duration: false,
                uptime_sensitive: false,
                evidence_field: None,
            },
            extract: |r| r.gpu_util_mean_pct,
            evidence: None,
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "idle_gpu_seconds",
                label: "Idle GPU time",
                prose_label: "idle GPU time",
                unit: "GPU-s",
                duration: false,
                uptime_sensitive: true,
                evidence_field: Some("idle_gpu_evidence"),
            },
            extract: |r| r.idle_gpu_seconds,
            evidence: Some(|r| r.idle_gpu_evidence),
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "time_to_ready_s",
                label: "Time to ready",
                prose_label: "time to ready",
                unit: "s",
                duration: true,
                uptime_sensitive: false,
                evidence_field: None,
            },
            extract: |r| r.time_to_ready_s,
            evidence: None,
        },
        ContrastMetric {
            spec: MetricSpec {
                metric: "peak_vram_gib",
                label: "Peak VRAM",
                prose_label: "peak VRAM",
                unit: "GiB",
                duration: false,
                uptime_sensitive: false,
                evidence_field: None,
            },
            extract: |r| r.peak_vram_gib,
            evidence: None,
        },
    ]
}

/// Metrics whose contrasts decide the verdict.
const VERDICT_METRICS: [&str; 3] = ["wall_seconds", "gpu_energy_wh", "gpu_util_mean_pct"];

/// Whether any of `runs` states this metric as a lower bound.
fn any_lower_bound(metric: &ContrastMetric, runs: &[&RunInclusionStatus]) -> bool {
    metric.evidence.is_some_and(|evidence| {
        runs.iter()
            .any(|r| (metric.extract)(r).is_some() && evidence(r) == AllocationEvidence::LowerBound)
    })
}

/// Contrasts of every treatment level against the baseline level.
fn build_contrasts(
    inclusions: &[RunInclusionStatus],
    groups: &FactorGroups<'_>,
    confounder_rows: &[&FactorMatrixRow],
) -> Vec<MetricContrast> {
    let Some(baseline) = groups.baseline() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for treatment in groups.treatments() {
        for metric in metric_specs() {
            let base_idx = groups.metric_contributor_indices(inclusions, baseline, &metric);
            let treat_idx = groups.metric_contributor_indices(inclusions, treatment, &metric);
            if base_idx.is_empty() || treat_idx.is_empty() {
                continue;
            }
            let base_runs: Vec<&RunInclusionStatus> =
                base_idx.iter().map(|&idx| &inclusions[idx]).collect();
            let treat_runs: Vec<&RunInclusionStatus> =
                treat_idx.iter().map(|&idx| &inclusions[idx]).collect();
            if metric.spec.uptime_sensitive {
                let combined: Vec<&RunInclusionStatus> =
                    base_runs.iter().chain(treat_runs.iter()).copied().collect();
                if uptime_comparable(&base_runs).is_err()
                    || uptime_comparable(&treat_runs).is_err()
                    || uptime_comparable(&combined).is_err()
                {
                    continue;
                }
            }
            let base_vals: Vec<f64> = base_runs
                .iter()
                .filter_map(|r| (metric.extract)(r))
                .collect();
            let treat_vals: Vec<f64> = treat_runs
                .iter()
                .filter_map(|r| (metric.extract)(r))
                .collect();
            let confounded = confounder_rows
                .iter()
                .any(|row| row_confounds_pair(row, &base_idx, &treat_idx, inclusions));
            let base_lower_bound = any_lower_bound(&metric, &base_runs);
            let treat_lower_bound = any_lower_bound(&metric, &treat_runs);
            if let Some(mut contrast) = metric_contrast(
                &metric.spec,
                (&groups.levels[baseline], &base_vals),
                (&groups.levels[treatment], &treat_vals),
                confounded,
            ) {
                contrast.base_lower_bound = base_lower_bound;
                contrast.treat_lower_bound = treat_lower_bound;
                contrast.lower_bound = base_lower_bound || treat_lower_bound;
                out.push(contrast);
            }
        }
    }
    out
}

/// Mean and sample variance (`n − 1`; zero for a single value).
fn mean_and_variance(values: &[f64]) -> (f64, f64) {
    let n = values.len() as f64;
    let mean = values.iter().sum::<f64>() / n;
    let variance = if values.len() < 2 {
        0.0
    } else {
        values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (n - 1.0)
    };
    (mean, variance)
}

fn min_max(values: &[f64]) -> (f64, f64) {
    values
        .iter()
        .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), &v| {
            (lo.min(v), hi.max(v))
        })
}

fn metric_contrast(
    spec: &MetricSpec,
    (base_level, base): (&str, &[f64]),
    (treat_level, treat): (&str, &[f64]),
    confounded: bool,
) -> Option<MetricContrast> {
    if base.is_empty() || treat.is_empty() {
        return None;
    }
    let (n_base, n_treat) = (base.len(), treat.len());
    let (mean_base, var_base) = mean_and_variance(base);
    let (mean_treat, var_treat) = mean_and_variance(treat);
    let diff = mean_treat - mean_base;
    let (interval_kind, interval_low, interval_high) = if n_base >= MIN_RUNS_PER_LEVEL_FOR_CI
        && n_treat >= MIN_RUNS_PER_LEVEL_FOR_CI
    {
        let se_base = var_base / n_base as f64;
        let se_treat = var_treat / n_treat as f64;
        let se2 = se_base + se_treat;
        if se2 > 0.0 {
            // Welch–Satterthwaite degrees of freedom, floored for the t table.
            let df = se2.powi(2)
                / (se_treat.powi(2) / (n_treat - 1) as f64 + se_base.powi(2) / (n_base - 1) as f64);
            let half = student_t_975((df.floor() as usize).max(1)) * se2.sqrt();
            ("welch_ci95", Some(diff - half), Some(diff + half))
        } else {
            ("welch_ci95", Some(diff), Some(diff))
        }
    } else if n_base == 1 && n_treat == 1 {
        ("single_pair", None, None)
    } else {
        let (base_min, base_max) = min_max(base);
        let (treat_min, treat_max) = min_max(treat);
        (
            "pairwise_range",
            Some(treat_min - base_max),
            Some(treat_max - base_min),
        )
    };
    let hedges_g = if n_base >= 2 && n_treat >= 2 {
        let df = (n_base + n_treat - 2) as f64;
        let pooled = ((n_base - 1) as f64 * var_base + (n_treat - 1) as f64 * var_treat) / df;
        (pooled > 0.0).then(|| (1.0 - 3.0 / (4.0 * df - 1.0)) * diff / pooled.sqrt())
    } else {
        None
    };
    let as_pct = |bound: Option<f64>| {
        bound
            .filter(|_| mean_base != 0.0)
            .map(|b| round4(b / mean_base.abs() * 100.0))
    };
    Some(MetricContrast {
        metric: spec.metric.to_string(),
        label: spec.label.to_string(),
        prose_label: spec.prose_label.to_string(),
        unit: spec.unit.to_string(),
        baseline_level: base_level.to_string(),
        treatment_level: treat_level.to_string(),
        n_base,
        n_treat,
        mean_base: round4(mean_base),
        mean_treat: round4(mean_treat),
        delta_pct: (mean_base != 0.0).then(|| round4(diff / mean_base.abs() * 100.0)),
        speedup_x: (spec.duration && mean_base > 0.0 && mean_treat > 0.0)
            .then(|| round4(mean_base / mean_treat)),
        interval_kind: interval_kind.to_string(),
        interval_low: interval_low.map(round4),
        interval_high: interval_high.map(round4),
        interval_low_pct: as_pct(interval_low),
        interval_high_pct: as_pct(interval_high),
        runs_to_add_base: MIN_RUNS_PER_LEVEL_FOR_CI.saturating_sub(n_base),
        runs_to_add_treat: MIN_RUNS_PER_LEVEL_FOR_CI.saturating_sub(n_treat),
        hedges_g: hedges_g.map(round4),
        lower_bound: false,
        base_lower_bound: false,
        treat_lower_bound: false,
        confounded,
    })
}

/// `wall time, GPU energy and GPU utilization`.
fn join_and(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

/// `3 runs per level`, or `2 vs 3 runs` (treatment first) when the levels
/// have different numbers of runs.
fn runs_phrase(c: &MetricContrast) -> String {
    if c.n_treat == c.n_base {
        format!(
            "{} run{} per level",
            c.n_base,
            if c.n_base == 1 { "" } else { "s" }
        )
    } else {
        format!("{} vs {} runs", c.n_treat, c.n_base)
    }
}

/// The interval of a contrast as a reader states it: `95 % CI −28.1 … −23.7 %`
/// or `range −31.2 … −24.4 %`, in percent of the baseline mean (percentage
/// points for a metric that is itself a percentage, metric units when the
/// baseline mean is zero). `None` for a single pair, which has no interval.
pub(crate) fn interval_phrase(c: &MetricContrast) -> Option<String> {
    let lead = match c.interval_kind.as_str() {
        "welch_ci95" => "95 % CI",
        "pairwise_range" => "range",
        _ => return None,
    };
    let (low, high) = (c.interval_low?, c.interval_high?);
    let bounds = if c.unit == "%" {
        format!("{} … {} pp", signed(low, 1), signed(high, 1))
    } else if let (Some(low), Some(high)) = (c.interval_low_pct, c.interval_high_pct) {
        format!("{} … {} %", signed(low, 1), signed(high, 1))
    } else {
        format!("{} … {} {}", signed(low, 2), signed(high, 2), c.unit)
    };
    Some(format!("{lead} {bounds}"))
}

/// The runs a contrast lacks for a Welch 95 % interval, such as
/// `1 TP_SIZE=2 run` or `2 TP_SIZE=1 runs and 1 TP_SIZE=2 run`; `None` when
/// both levels have enough.
fn runs_to_add(c: &MetricContrast, factor: &str) -> Option<String> {
    let need = |count: usize, level: &str| {
        (count > 0).then(|| {
            format!(
                "{count} {factor}={level} run{}",
                if count == 1 { "" } else { "s" }
            )
        })
    };
    let parts: Vec<String> = [
        need(c.runs_to_add_base, &c.baseline_level),
        need(c.runs_to_add_treat, &c.treatment_level),
    ]
    .into_iter()
    .flatten()
    .collect();
    (!parts.is_empty()).then(|| join_and(&parts))
}

/// Size and direction of a contrast for a sentence: the size (`25.9 %`,
/// `22.9 percentage points`, or metric units when the baseline mean is zero)
/// and `-1`, `0` or `1` for lower, the same, or higher. The direction follows
/// the digits shown, so a difference that rounds to zero is "the same".
fn difference_size(c: &MetricContrast) -> (String, i8) {
    let diff = c.mean_treat - c.mean_base;
    let (value, decimals, unit) = if c.unit == "%" {
        (diff, 1, "percentage points")
    } else if let Some(pct) = c.delta_pct {
        (pct, 1, "%")
    } else {
        (diff, 2, c.unit.as_str())
    };
    let shown = fixed(value.abs(), decimals);
    let direction = if shown.chars().all(|ch| ch == '0' || ch == '.') {
        0
    } else if value < 0.0 {
        -1
    } else {
        1
    };
    (format!("{shown} {unit}"), direction)
}

/// `Wall time is 27.2 % lower with TP_SIZE=2 than with TP_SIZE=1`.
fn observed_difference(c: &MetricContrast, factor: &str) -> String {
    let (size, direction) = difference_size(c);
    let (treat, base) = (
        format!("{factor}={}", c.treatment_level),
        format!("{factor}={}", c.baseline_level),
    );
    let subject = if c.lower_bound {
        format!("Observed {}", c.prose_label)
    } else {
        c.label.clone()
    };
    match direction {
        0 => format!("{subject} is the same with {treat} and {base}"),
        d => format!(
            "{subject} is {size} {} with {treat} than with {base}",
            if d < 0 { "lower" } else { "higher" }
        ),
    }
}

/// ` (range −31.2 … −24.4 %; 2 vs 3 runs)`, or nothing for a single pair.
fn certainty_parenthesis(c: &MetricContrast) -> String {
    match interval_phrase(c) {
        Some(interval) => format!(" ({interval}; {})", runs_phrase(c)),
        None => String::new(),
    }
}

/// Whether the Welch 95 % interval of a contrast excludes zero.
fn excludes_zero(c: &MetricContrast) -> bool {
    c.interval_kind == "welch_ci95"
        && (c.interval_low.is_some_and(|lo| lo > 0.0) || c.interval_high.is_some_and(|hi| hi < 0.0))
}

struct VerdictInputs<'a> {
    selected_factor: Option<&'a str>,
    candidate_factor_count: usize,
    inclusions: &'a [RunInclusionStatus],
    selection: &'a [bool],
    groups: &'a FactorGroups<'a>,
    contrasts: &'a [MetricContrast],
    confounders: &'a [ConfounderSummary],
    confounder_rows: &'a [&'a FactorMatrixRow],
}

fn verdict(
    id: &str,
    status: &str,
    headline: String,
    detail: String,
    reasons: Vec<String>,
) -> ComparisonVerdict {
    ComparisonVerdict {
        id: id.to_string(),
        status: status.to_string(),
        headline,
        detail,
        reasons,
    }
}

/// The verdict of one selection. A difference is only called significant
/// when the Welch 95 % interval of a verdict metric excludes zero and no
/// other setting differs between the two levels; with fewer than
/// [`MIN_RUNS_PER_LEVEL_FOR_CI`] runs in a level the sentence states the
/// observed range and what to add.
fn build_verdict(inputs: &VerdictInputs<'_>) -> ComparisonVerdict {
    let total = inputs.inclusions.len();
    let counted = |idx: usize| inputs.selection.get(idx).copied().unwrap_or(false);
    let included = (0..total).filter(|&idx| counted(idx)).count();
    let exclusion_reasons: Vec<String> = inputs
        .inclusions
        .iter()
        .enumerate()
        .filter(|(idx, _)| !counted(*idx))
        .map(|(_, r)| {
            if r.exclusion_reasons.is_empty() {
                format!("{}: left out of this selection", r.job_id)
            } else {
                format!("{}: {}", r.job_id, r.exclusion_reasons.join("; "))
            }
        })
        .collect();
    if included < 2 {
        return verdict(
            "too_few_runs",
            "inconclusive",
            format!(
                "Too few runs to compare: {included} of {total} {} counted, and at least two are \
                 needed.",
                if included == 1 { "is" } else { "are" }
            ),
            String::new(),
            exclusion_reasons,
        );
    }
    let Some(factor_path) = inputs.selected_factor else {
        let detail = if inputs.candidate_factor_count == 0 {
            "No config or resource setting differs across the runs.".to_string()
        } else {
            format!(
                "{} config/resource settings differ; pass --factor <path> to compare their levels.",
                inputs.candidate_factor_count
            )
        };
        return verdict(
            "no_factor",
            "inconclusive",
            "No primary factor is selected, so the runs are described but not compared."
                .to_string(),
            detail,
            Vec::new(),
        );
    };
    let factor = factor_short_name(factor_path);
    if inputs.groups.populated_level_count() < 2 {
        return verdict(
            "single_level",
            "inconclusive",
            format!("Every counted run uses the same {factor}, so there is nothing to compare."),
            String::new(),
            exclusion_reasons,
        );
    }
    let primary: Vec<&MetricContrast> = inputs
        .contrasts
        .iter()
        .filter(|c| VERDICT_METRICS.contains(&c.metric.as_str()))
        .collect();
    let Some(first) = primary.first().copied() else {
        return verdict(
            "no_metrics",
            "inconclusive",
            format!(
                "Wall time, GPU energy and GPU utilization are missing for at least one {factor} \
                 level, so the levels cannot be compared."
            ),
            String::new(),
            Vec::new(),
        );
    };
    // One pair of levels decides the sentence: the first treatment level
    // against the baseline.
    let pair: Vec<&MetricContrast> = primary
        .iter()
        .copied()
        .filter(|c| c.treatment_level == first.treatment_level)
        .collect();
    let evidence_lines: Vec<String> = pair.iter().map(|c| describe_contrast(c)).collect();
    let needed = runs_to_add(first, &factor);

    if first.confounded {
        let base_pos = inputs
            .groups
            .levels
            .iter()
            .position(|l| l == &first.baseline_level);
        let treat_pos = inputs
            .groups
            .levels
            .iter()
            .position(|l| l == &first.treatment_level);
        let specs = metric_specs();
        let first_metric = specs.iter().find(|m| m.spec.metric == first.metric);
        let pair_confounder_paths: BTreeSet<&str> = match (base_pos, treat_pos, first_metric) {
            (Some(bp), Some(tp), Some(metric)) => {
                let base_idx =
                    inputs
                        .groups
                        .metric_contributor_indices(inputs.inclusions, bp, metric);
                let treat_idx =
                    inputs
                        .groups
                        .metric_contributor_indices(inputs.inclusions, tp, metric);
                inputs
                    .confounder_rows
                    .iter()
                    .filter(|row| row_confounds_pair(row, &base_idx, &treat_idx, inputs.inclusions))
                    .map(|row| row.path.as_str())
                    .collect()
            }
            _ => BTreeSet::new(),
        };
        let between: Vec<&ConfounderSummary> = inputs
            .confounders
            .iter()
            .filter(|c| pair_confounder_paths.contains(c.path.as_str()))
            .collect();
        let named: Vec<String> = between
            .iter()
            .map(|c| {
                // A plain label reads with an article; a raw path does not.
                if c.plain_label == c.path {
                    c.plain_label.clone()
                } else {
                    format!("the {}", c.plain_label)
                }
            })
            .collect();
        let plain: Vec<String> = between.iter().map(|c| c.plain_label.clone()).collect();
        let scope = if first.interval_kind == "single_pair" {
            "in this one pair of runs"
        } else {
            "in these runs"
        };
        let mut detail = format!(
            "To attribute it, compare runs that share the same {}.",
            join_and(&plain)
        );
        if let Some(needed) = &needed {
            detail.push_str(&format!(" For a 95 % CI, also add {needed}."));
        }
        return verdict(
            "confounded",
            "confounded",
            format!(
                "{} {scope}{}, but {} also differ{} between the two groups, so the {} cannot be \
                 attributed to {factor} alone.",
                observed_difference(first, &factor),
                certainty_parenthesis(first),
                join_and(&named),
                if named.len() == 1 { "s" } else { "" },
                if difference_size(first).1 == 0 {
                    "result"
                } else {
                    "difference"
                }
            ),
            detail,
            between
                .iter()
                .map(|c| format!("{}: {}", c.plain_label, c.values_summary))
                .collect(),
        );
    }

    let significant: Vec<&MetricContrast> = pair
        .iter()
        .copied()
        .filter(|c| !c.confounded && excludes_zero(c))
        .collect();
    if let Some(lead) = significant.first().copied() {
        let (size, direction) = difference_size(lead);
        let actual_dir = if direction != 0 {
            direction
        } else if lead.mean_treat < lead.mean_base {
            -1
        } else {
            1
        };
        let shown_size = if direction == 0 {
            if lead.unit == "%" {
                "< 0.1 percentage points".to_string()
            } else if lead.delta_pct.is_some() {
                "< 0.1 %".to_string()
            } else {
                format!("< 0.01 {}", lead.unit)
            }
        } else {
            size
        };
        let others: Vec<String> = significant[1..]
            .iter()
            .map(|c| {
                if c.lower_bound {
                    format!("observed {} (lower-bound telemetry)", c.prose_label)
                } else {
                    c.prose_label.clone()
                }
            })
            .collect();
        let ci_unclear: Vec<String> = pair
            .iter()
            .filter(|c| !c.confounded && !excludes_zero(c) && c.interval_kind == "welch_ci95")
            .map(|c| c.prose_label.clone())
            .collect();
        let underpowered: Vec<String> = pair
            .iter()
            .filter(|c| !c.confounded && c.interval_kind != "welch_ci95")
            .map(|c| c.prose_label.clone())
            .collect();
        let confounded_others: Vec<String> = pair
            .iter()
            .filter(|c| c.confounded)
            .map(|c| c.prose_label.clone())
            .collect();
        let mut detail_parts: Vec<String> = Vec::new();
        let lead_in = |items: &[String], parts: &[String]| {
            if parts.is_empty() {
                capitalize(&join_and(items))
            } else {
                join_and(items)
            }
        };
        if !others.is_empty() {
            detail_parts.push(format!(
                "{} also differ{}",
                capitalize(&join_and(&others)),
                if others.len() == 1 { "s" } else { "" }
            ));
        }
        if !ci_unclear.is_empty() {
            detail_parts.push(format!(
                "{} show{} no clear difference ({} 95 % CI includes zero)",
                lead_in(&ci_unclear, &detail_parts),
                if ci_unclear.len() == 1 { "s" } else { "" },
                if ci_unclear.len() == 1 {
                    "its"
                } else {
                    "their"
                }
            ));
        }
        if !underpowered.is_empty() {
            detail_parts.push(format!(
                "{} ha{} too few runs for a 95 % CI",
                lead_in(&underpowered, &detail_parts),
                if underpowered.len() == 1 { "s" } else { "ve" }
            ));
        }
        if !confounded_others.is_empty() {
            detail_parts.push(format!(
                "{} {} confounded by another differing setting",
                lead_in(&confounded_others, &detail_parts),
                if confounded_others.len() == 1 {
                    "is"
                } else {
                    "are"
                }
            ));
        }
        let detail = if detail_parts.is_empty() {
            "The 95 % Welch interval of the difference excludes zero.".to_string()
        } else {
            format!("{}.", detail_parts.join("; "))
        };
        let headline = if lead.lower_bound {
            format!(
                "Observed {} is {shown_size} {} with {factor}={} than with {factor}={}{}; \
                 lower-bound telemetry, so total {} cannot be ordered.",
                lead.prose_label,
                if actual_dir < 0 { "lower" } else { "higher" },
                lead.treatment_level,
                lead.baseline_level,
                certainty_parenthesis(lead),
                lead.prose_label
            )
        } else {
            format!(
                "{factor}={} {} {} by {shown_size} compared with {factor}={}{}.",
                lead.treatment_level,
                if actual_dir < 0 { "lowers" } else { "raises" },
                lead.prose_label,
                lead.baseline_level,
                certainty_parenthesis(lead)
            )
        };
        return verdict(
            "significant",
            "significant",
            headline,
            detail,
            evidence_lines,
        );
    }
    let ci_metrics: Vec<&MetricContrast> = pair
        .iter()
        .copied()
        .filter(|c| !c.confounded && c.interval_kind == "welch_ci95")
        .collect();
    if first.interval_kind == "welch_ci95" && !ci_metrics.is_empty() {
        let labels: Vec<String> = ci_metrics.iter().map(|c| c.prose_label.clone()).collect();
        let underpowered: Vec<&MetricContrast> = pair
            .iter()
            .copied()
            .filter(|c| !c.confounded && c.interval_kind != "welch_ci95")
            .collect();
        let confounded_others: Vec<String> = pair
            .iter()
            .filter(|c| c.confounded)
            .map(|c| c.prose_label.clone())
            .collect();
        let mut detail_parts: Vec<String> = Vec::new();
        if !underpowered.is_empty() {
            let names: Vec<String> = underpowered.iter().map(|c| c.prose_label.clone()).collect();
            let add = runs_to_add(underpowered[0], &factor)
                .map(|n| format!(": add {n}"))
                .unwrap_or_default();
            detail_parts.push(format!(
                "{} ha{} too few runs for a 95 % CI{add}",
                capitalize(&join_and(&names)),
                if names.len() == 1 { "s" } else { "ve" }
            ));
        }
        if !confounded_others.is_empty() {
            detail_parts.push(format!(
                "{} {} confounded by another differing setting",
                if detail_parts.is_empty() {
                    capitalize(&join_and(&confounded_others))
                } else {
                    join_and(&confounded_others)
                },
                if confounded_others.len() == 1 {
                    "is"
                } else {
                    "are"
                }
            ));
        }
        let detail = if detail_parts.is_empty() {
            String::new()
        } else {
            format!("{}.", detail_parts.join("; "))
        };
        return verdict(
            "no_difference",
            "no_difference",
            format!(
                "No clear difference between {factor}={} and {factor}={}: the 95 % Welch \
                 interval{} for {} include{} zero ({}).",
                first.treatment_level,
                first.baseline_level,
                if labels.len() == 1 { "" } else { "s" },
                join_and(&labels),
                if labels.len() == 1 { "s" } else { "" },
                runs_phrase(first)
            ),
            detail,
            evidence_lines,
        );
    }
    if first.interval_kind == "single_pair" {
        let detail = match needed {
            Some(n) => format!(
                "One run per level shows a difference, not how certain it is: add {n} for a 95 % \
                 CI."
            ),
            None => "One run per level shows a difference, not how certain it is.".to_string(),
        };
        return verdict(
            "single_pair",
            "inconclusive",
            format!(
                "{} in this one pair of runs.",
                observed_difference(first, &factor)
            ),
            detail,
            evidence_lines,
        );
    }
    let detail = match needed {
        Some(n) => format!("Too few runs for a 95 % CI: add {n}."),
        None => "Too few runs for a 95 % CI.".to_string(),
    };
    verdict(
        "range_only",
        "inconclusive",
        format!(
            "{} in these runs{}.",
            observed_difference(first, &factor),
            certainty_parenthesis(first)
        ),
        detail,
        evidence_lines,
    )
}

/// First letter in upper case.
fn capitalize(text: &str) -> String {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// `Wall time: 52.00 → 48.00 s (−7.7 %), 95 % CI −6.10 … −1.90 s`.
fn describe_contrast(c: &MetricContrast) -> String {
    // A difference between two percentages is stated in percentage points.
    let percentage = c.unit == "%";
    let delta = if percentage {
        format!(" ({} pp)", signed(c.mean_treat - c.mean_base, 1))
    } else {
        c.delta_pct
            .map(|d| format!(" ({} %)", signed(d, 1)))
            .unwrap_or_default()
    };
    let bound_unit = if percentage { "pp" } else { c.unit.as_str() };
    let interval = match (c.interval_kind.as_str(), c.interval_low, c.interval_high) {
        ("welch_ci95", Some(lo), Some(hi)) => {
            format!(
                ", 95 % CI {} … {} {bound_unit}",
                signed(lo, 2),
                signed(hi, 2)
            )
        }
        ("pairwise_range", Some(lo), Some(hi)) => {
            format!(", range {} … {} {bound_unit}", signed(lo, 2), signed(hi, 2))
        }
        _ => ", single pair".to_string(),
    };
    let (base_bound, treat_bound) = if c.base_lower_bound || c.treat_lower_bound {
        (
            if c.base_lower_bound { "≥ " } else { "" },
            if c.treat_lower_bound { "≥ " } else { "" },
        )
    } else if c.lower_bound {
        ("≥ ", "≥ ")
    } else {
        ("", "")
    };
    format!(
        "{}: {base_bound}{} → {treat_bound}{} {}{delta}{interval}",
        c.label,
        fixed(c.mean_base, 2),
        fixed(c.mean_treat, 2),
        c.unit
    )
}

/// Whether the measurement-quality fact `path` (an `evidence` row of the
/// matrix) differs between `runs` only within the tolerances of
/// [`MeasurementTolerances`], so that the difference is noise and no reason
/// to doubt a comparison.
///
/// Every rule reads numbers, never the display strings of the row. A fact a
/// run's records do not hold, a field without a rule, and the collector scope
/// are never within tolerance (fail closed):
///
/// - `coverage_ratio` (telemetry uptime): every run has a ratio and the
///   ratios lie within [`TELEMETRY_UPTIME_SPREAD_TOLERANCE`].
/// - `unobserved_tail_s`: every run's tail is at most
///   [`UNOBSERVED_TAIL_TOLERANCE_INTERVALS`] sampling intervals or
///   [`UNOBSERVED_TAIL_TOLERANCE_WALL_PERCENT`] percent of its wall time,
///   whichever is larger.
/// - `skipped_jsonl_lines`: every run skipped at most
///   [`SKIPPED_LINES_TOLERANCE_PER_MILLE`] per thousand parsed lines.
/// - `<collector>.degraded`, `<collector>.degraded_ticks`: in every run the
///   collector missed part of the allocation for at most
///   [`DEGRADED_TIME_TOLERANCE_WALL_PERCENT`] percent of the wall time.
/// - `<collector>.supports_allocation_conclusions`: the same, and the
///   collector sampled the allocation and saw all of its nodes.
/// - `<collector>.nodes`: in every run the collector saw all nodes.
pub(crate) fn measurement_within_tolerance(path: &str, runs: &[&RunMeasurementEvidence]) -> bool {
    match path {
        "coverage_ratio" => {
            let ratios: Option<Vec<f64>> = runs.iter().map(|r| r.telemetry_uptime_ratio).collect();
            ratios.is_some_and(|ratios| {
                let (low, high) = min_max(&ratios);
                ratios.is_empty() || uptime_spread_within_tolerance(low, high)
            })
        }
        "unobserved_tail_s" => runs.iter().all(|r| {
            r.unobserved_tail_seconds.is_some_and(|tail| {
                tail == 0
                    || r.sampler_interval_seconds
                        .is_some_and(|dt| tail <= UNOBSERVED_TAIL_TOLERANCE_INTERVALS * dt)
                    || r.wall_seconds.is_some_and(|wall| {
                        tail * 100 <= UNOBSERVED_TAIL_TOLERANCE_WALL_PERCENT * wall
                    })
            })
        }),
        "skipped_jsonl_lines" => runs.iter().all(|r| {
            r.skipped_jsonl_lines.is_some_and(|skipped| {
                skipped == 0
                    || r.parsed_jsonl_lines.is_some_and(|parsed| {
                        skipped * 1000 <= SKIPPED_LINES_TOLERANCE_PER_MILLE * parsed
                    })
            })
        }),
        _ => {
            let Some((collector, field)) = path.split_once('.') else {
                return false;
            };
            let check: fn(&RunMeasurementEvidence, &CollectorMeasurementEvidence) -> bool =
                match field {
                    "degraded" | "degraded_ticks" => degraded_time_within_tolerance,
                    "supports_allocation_conclusions" => |run, c| {
                        degraded_time_within_tolerance(run, c)
                            && c.observed_nodes >= c.expected_nodes
                            && (c.scope == "allocation"
                                || (c.expected_nodes <= 1 && c.scope != "batch_node"))
                    },
                    "nodes" => |_, c| c.observed_nodes >= c.expected_nodes,
                    _ => return false,
                };
            runs.iter().all(|run| {
                run.collectors
                    .iter()
                    .find(|c| c.collector == collector)
                    .is_some_and(|c| check(run, c))
            })
        }
    }
}

/// Whether two telemetry uptime ratios lie within
/// [`TELEMETRY_UPTIME_SPREAD_TOLERANCE`], compared at 0.01 percentage points
/// so that `1.00` and `0.95` are exactly on the limit.
pub(crate) fn uptime_spread_within_tolerance(low: f64, high: f64) -> bool {
    ((high - low) * 10_000.0).round() <= (TELEMETRY_UPTIME_SPREAD_TOLERANCE * 10_000.0).round()
}

/// Whether the time a collector missed part of the allocation (degraded
/// ticks times the sampling interval) is at most
/// [`DEGRADED_TIME_TOLERANCE_WALL_PERCENT`] percent of the wall time.
fn degraded_time_within_tolerance(
    run: &RunMeasurementEvidence,
    collector: &CollectorMeasurementEvidence,
) -> bool {
    match collector.degraded_ticks {
        Some(0) => !collector.degraded,
        None => !collector.degraded,
        Some(ticks) => run
            .sampler_interval_seconds
            .zip(run.wall_seconds)
            .is_some_and(|(dt, wall)| {
                ticks * dt * 100 <= DEGRADED_TIME_TOLERANCE_WALL_PERCENT * wall
            }),
    }
}

/// Role of a matrix row whatever the selection is; `None` for a
/// measurement-quality (`evidence`) row, whose role depends on the counted
/// runs.
fn fixed_row_role(
    row: &JobMatrixRow,
    selected_factor: Option<&str>,
) -> Option<(FactorRole, Option<String>)> {
    if selected_factor.is_some_and(|sel| sel == row.path) {
        return Some((
            FactorRole::PrimaryFactor,
            Some("primary factor".to_string()),
        ));
    }
    let (role, note) = match row.section.as_str() {
        "evidence" => return None,
        "metrics" | "phases" => (FactorRole::MetricOutcome, None),
        "outcome" => {
            if matches!(row.path.as_str(), "submitted_at" | "job_id") {
                (
                    FactorRole::ExpectedVariation,
                    Some("expected run variation"),
                )
            } else {
                (
                    FactorRole::UncontrolledConfounder,
                    Some("outcome state differs across runs"),
                )
            }
        }
        "provenance" => {
            if row.path.ends_with("submitted_script_sha256")
                || row.path.ends_with("effective_config_sha256")
            {
                (
                    FactorRole::ExpectedVariation,
                    Some("reflects spec/job differences"),
                )
            } else {
                (
                    FactorRole::UncontrolledConfounder,
                    Some("uncontrolled provenance difference"),
                )
            }
        }
        "host" => {
            if row.path.contains("nodelist") || row.path == "hostname" || row.path == "nodes" {
                (
                    FactorRole::ExpectedVariation,
                    Some("expected nodelist variation"),
                )
            } else {
                (
                    FactorRole::UncontrolledConfounder,
                    Some("uncontrolled hardware/software confounder"),
                )
            }
        }
        _ => (
            FactorRole::UncontrolledConfounder,
            Some("unselected differing config/resource field"),
        ),
    };
    Some((role, note.map(str::to_string)))
}

/// Role of a matrix row for the counted runs whose measurement evidence is
/// `counted`.
fn classify_matrix_row(
    row: &JobMatrixRow,
    selected_factor: Option<&str>,
    counted: &[&RunMeasurementEvidence],
) -> (FactorRole, Option<String>) {
    if let Some(fixed) = fixed_row_role(row, selected_factor) {
        return fixed;
    }
    if measurement_within_tolerance(&row.path, counted) {
        (
            FactorRole::MeasurementQuality,
            Some("within measurement tolerance".to_string()),
        )
    } else {
        (
            FactorRole::UncontrolledConfounder,
            Some("measurement quality differs beyond tolerance".to_string()),
        )
    }
}

/// Everything the report states that depends on which runs are counted.
#[derive(Debug, Clone)]
pub(crate) struct SelectionAnalysis {
    pub(crate) factor_rows: Vec<FactorMatrixRow>,
    pub(crate) confounders: Vec<ConfounderSummary>,
    pub(crate) contrasts: Vec<MetricContrast>,
    pub(crate) aggregates: Vec<MetricAggregate>,
    pub(crate) verdict: ComparisonVerdict,
    pub(crate) confounder_count: usize,
    pub(crate) identical_field_count: usize,
    pub(crate) excluded_only_field_count: usize,
    pub(crate) measurement_tolerance_count: usize,
}

/// Analyzes the runs flagged in `selection` (one flag per entry of
/// `inclusions`): row roles, confounders, contrasts, aggregates and the
/// verdict. The default report is this function applied to the runs counted
/// by default; the report page applies its own copy to whatever the reader
/// selects.
pub(crate) fn analyze_selection(
    matrix_rows: &[JobMatrixRow],
    selected_factor: Option<&str>,
    candidate_factor_count: usize,
    inclusions: &[RunInclusionStatus],
    selection: &[bool],
) -> SelectionAnalysis {
    let counted_evidence: Vec<&RunMeasurementEvidence> = inclusions
        .iter()
        .enumerate()
        .filter(|(idx, _)| selection.get(*idx).copied().unwrap_or(false))
        .map(|(_, inc)| &inc.evidence)
        .collect();
    let factor_rows: Vec<FactorMatrixRow> = matrix_rows
        .iter()
        .map(|row| {
            let (role, note) = classify_matrix_row(row, selected_factor, &counted_evidence);
            let (differs_among_included, differs_only_via_excluded) =
                row_difference(&row.values, selection);
            FactorMatrixRow {
                section: row.section.clone(),
                path: row.path.clone(),
                label: plain_field_label(&row.section, &row.path),
                values: row.values.clone(),
                role,
                note,
                differs_among_included,
                differs_only_via_excluded,
            }
        })
        .collect();
    let confounder_rows: Vec<&FactorMatrixRow> = factor_rows
        .iter()
        .filter(|r| r.role == FactorRole::UncontrolledConfounder && r.differs_among_included)
        .collect();
    let groups = FactorGroups::new(inclusions, selection);
    let confounders: Vec<ConfounderSummary> = confounder_rows
        .iter()
        .map(|row| ConfounderSummary {
            path: row.path.clone(),
            plain_label: row.label.clone(),
            values_summary: summarize_included_values(&row.values, inclusions, selection),
            differs_between_groups: groups.row_mix_differs_between_any_levels(&row.values),
        })
        .collect();
    let contrasts = build_contrasts(inclusions, &groups, &confounder_rows);
    let verdict = build_verdict(&VerdictInputs {
        selected_factor,
        candidate_factor_count,
        inclusions,
        selection,
        groups: &groups,
        contrasts: &contrasts,
        confounders: &confounders,
        confounder_rows: &confounder_rows,
    });
    let aggregates = build_aggregates(inclusions, selection);
    SelectionAnalysis {
        confounder_count: confounder_rows.len(),
        identical_field_count: factor_rows
            .iter()
            .filter(|r| !r.differs_among_included && !r.differs_only_via_excluded)
            .count(),
        excluded_only_field_count: factor_rows
            .iter()
            .filter(|r| r.differs_only_via_excluded)
            .count(),
        measurement_tolerance_count: factor_rows
            .iter()
            .filter(|r| r.role == FactorRole::MeasurementQuality && r.differs_among_included)
            .count(),
        factor_rows,
        confounders,
        contrasts,
        aggregates,
        verdict,
    }
}

/// Aggregates of every compared metric over all counted runs
/// (`all included runs`) and per factor level (`factor=<level>`, levels in
/// first-appearance order).
fn build_aggregates(inclusions: &[RunInclusionStatus], selection: &[bool]) -> Vec<MetricAggregate> {
    let counted = |idx: usize| selection.get(idx).copied().unwrap_or(false);
    let included: Vec<&RunInclusionStatus> = inclusions
        .iter()
        .enumerate()
        .filter(|(idx, _)| counted(*idx))
        .map(|(_, r)| r)
        .collect();
    let metrics = metric_specs();
    let mut out = Vec::new();
    for metric in &metrics {
        out.push(compute_metric_aggregate(
            metric,
            "all included runs",
            &included,
            inclusions.len(),
        ));
    }

    let groups = FactorGroups::new(inclusions, selection);
    for (pos, level) in groups.levels.iter().enumerate() {
        let level_total = inclusions
            .iter()
            .filter(|r| r.factor_value.as_ref() == Some(level))
            .count();
        for metric in &metrics {
            out.push(compute_metric_aggregate(
                metric,
                &format!("factor={level}"),
                &groups.included[pos],
                level_total,
            ));
        }
    }
    out
}

fn compute_metric_aggregate(
    metric: &ContrastMetric,
    group_label: &str,
    included: &[&RunInclusionStatus],
    total_count: usize,
) -> MetricAggregate {
    let contributors: Vec<&RunInclusionStatus> = included
        .iter()
        .copied()
        .filter(|r| (metric.extract)(r).is_some_and(f64::is_finite))
        .collect();
    let k = contributors.len();
    let blank = MetricAggregate {
        metric: metric.spec.metric.to_string(),
        unit: metric.spec.unit.to_string(),
        group_label: group_label.to_string(),
        included_count: k,
        total_count,
        comparable: true,
        not_comparable_reason: None,
        mean: None,
        std_dev: None,
        ci95_half_width: None,
        min: None,
        max: None,
        summary_kind: "individual_only".to_string(),
        lower_bound: any_lower_bound(metric, &contributors),
    };

    if metric.spec.uptime_sensitive
        && let Err(reason) = uptime_comparable(&contributors)
    {
        return MetricAggregate {
            comparable: false,
            not_comparable_reason: Some(reason),
            summary_kind: "not_comparable".to_string(),
            ..blank
        };
    }
    if k == 0 {
        return blank;
    }

    let numbers: Vec<f64> = contributors
        .iter()
        .filter_map(|r| (metric.extract)(r))
        .collect();
    let mean = numbers.iter().sum::<f64>() / k as f64;
    let (min, max) = min_max(&numbers);
    let described = MetricAggregate {
        mean: Some(round2(mean)),
        min: Some(round2(min)),
        max: Some(round2(max)),
        ..blank
    };
    if k == 1 {
        return described;
    }
    if k < MIN_RUNS_PER_LEVEL_FOR_CI {
        // Never a 95 % CI below three runs: the range only.
        return MetricAggregate {
            summary_kind: "range_only".to_string(),
            ..described
        };
    }

    let var = numbers.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (k - 1) as f64;
    let std_dev = var.sqrt();
    let ci95 = student_t_975(k - 1) * std_dev / (k as f64).sqrt();
    MetricAggregate {
        std_dev: Some(round4(std_dev)),
        ci95_half_width: Some(round4(ci95)),
        summary_kind: "ci95".to_string(),
        ..described
    }
}

/// Two-sided 95% Student's-t critical value `t(0.975, df)`.
#[must_use]
pub(crate) fn student_t_975(df: usize) -> f64 {
    if df == 0 {
        return f64::NAN;
    }
    if df <= STUDENT_T_975_TABLE.len() {
        return STUDENT_T_975_TABLE[df - 1];
    }
    // Cornish-Fisher expansion around z = 1.959963984540054 (accurate to < 1e-5 for df > 30).
    let z = 1.959_963_984_540_054_f64;
    let d = df as f64;
    let g1 = (z.powi(3) + z) / 4.0;
    let g2 = (5.0 * z.powi(5) + 16.0 * z.powi(3) + 3.0 * z) / 96.0;
    z + g1 / d + g2 / (d * d)
}

/// `t(0.975, df)` for `df = 1..=30`. The report page carries the same table,
/// so its intervals are the same numbers.
pub(crate) const STUDENT_T_975_TABLE: [f64; 30] = [
    12.706_205, // df = 1
    4.302_653,  // df = 2 (n = 3)
    3.182_446,  // df = 3 (n = 4)
    2.776_445,  // df = 4
    2.570_582,  // df = 5
    2.446_912,  // df = 6
    2.364_624,  // df = 7
    2.306_004,  // df = 8
    2.262_157,  // df = 9
    2.228_139,  // df = 10
    2.200_985,  // df = 11
    2.178_813,  // df = 12
    2.160_369,  // df = 13
    2.144_787,  // df = 14
    2.131_450,  // df = 15
    2.119_905,  // df = 16
    2.109_816,  // df = 17
    2.100_922,  // df = 18
    2.093_024,  // df = 19
    2.085_963,  // df = 20
    2.079_614,  // df = 21
    2.073_873,  // df = 22
    2.068_658,  // df = 23
    2.063_899,  // df = 24
    2.059_539,  // df = 25
    2.055_529,  // df = 26
    2.051_831,  // df = 27
    2.048_407,  // df = 28
    2.045_230,  // df = 29
    2.042_272,  // df = 30
];

/// Phases that frame a run rather than do its work.
const NON_ACTIVE_PHASES: [&str; 4] = ["queue", "boot_to_ready", "teardown", "unobserved_tail"];

/// One main-track phase seen in at least two runs.
struct SharedPhase {
    name: String,
    /// Runs (by index) that contain the phase.
    run_indices: Vec<usize>,
    mean_duration_s: f64,
}

/// Main-track phases present in at least two runs, in declared order (the
/// order in which they first start across the runs).
fn shared_phases(runs: &[SingleRunReportModel]) -> Vec<SharedPhase> {
    let mut order: Vec<String> = Vec::new();
    let mut seen_in: BTreeMap<String, Vec<(usize, f64)>> = BTreeMap::new();
    for (idx, run) in runs.iter().enumerate() {
        let mut bands: Vec<_> = run
            .phase_bands
            .iter()
            .filter(|b| b.track == "main")
            .collect();
        bands.sort_by_key(|b| b.start_unix);
        let mut seen = BTreeSet::new();
        for band in bands {
            if !seen.insert(band.name.as_str()) {
                continue;
            }
            if !order.contains(&band.name) {
                order.push(band.name.clone());
            }
            seen_in
                .entry(band.name.clone())
                .or_default()
                .push((idx, band.duration_seconds));
        }
    }
    order
        .into_iter()
        .filter_map(|name| {
            let entries = seen_in.remove(&name)?;
            (entries.len() >= 2).then(|| SharedPhase {
                mean_duration_s: entries.iter().map(|(_, d)| d).sum::<f64>() / entries.len() as f64,
                run_indices: entries.into_iter().map(|(idx, _)| idx).collect(),
                name,
            })
        })
        .collect()
}

/// Default overlay anchor: the longest shared phase that does the run's work,
/// preferring phases every included run has; framing phases (queue, boot,
/// teardown) only when nothing else is shared.
fn default_anchor(phases: &[SharedPhase], included: &[bool]) -> String {
    let in_all_included = |phase: &SharedPhase| {
        included
            .iter()
            .enumerate()
            .filter(|(_, inc)| **inc)
            .all(|(idx, _)| phase.run_indices.contains(&idx))
    };
    let is_active = |phase: &SharedPhase| !NON_ACTIVE_PHASES.contains(&phase.name.as_str());
    phases
        .iter()
        .enumerate()
        .max_by(|(ia, a), (ib, b)| {
            (in_all_included(a), is_active(a))
                .cmp(&(in_all_included(b), is_active(b)))
                .then_with(|| a.mean_duration_s.total_cmp(&b.mean_duration_s))
                // Earlier declared phases win ties.
                .then_with(|| ib.cmp(ia))
        })
        .map(|(_, phase)| format!("phase:{}", phase.name))
        .unwrap_or_else(|| "job_start".to_string())
}

/// Element-wise mean of the `Some` values of several equally long traces.
fn mean_trace(traces: &[&Vec<Option<f64>>], len: usize) -> Vec<Option<f64>> {
    (0..len)
        .map(|i| {
            let values: Vec<f64> = traces
                .iter()
                .filter_map(|t| t.get(i).copied().flatten())
                .collect();
            (!values.is_empty()).then(|| round2(values.iter().sum::<f64>() / values.len() as f64))
        })
        .collect()
}

/// Notes for runs whose traces of one metric are identical (at least two
/// observed points), whose lines would otherwise hide each other.
fn overlap_notes(runs: &[AlignedOverlayRun]) -> Vec<String> {
    type Pick = fn(&AlignedOverlayRun) -> &Vec<Option<f64>>;
    let metrics: [(&str, Pick); 3] = [
        ("GPU %", |r| &r.gpu_util_pct),
        ("Power W", |r| &r.gpu_power_w),
        ("VRAM GiB", |r| &r.vram_used_gib),
    ];
    let mut notes = Vec::new();
    for (label, pick) in metrics {
        let mut clusters: Vec<(&Vec<Option<f64>>, Vec<&str>)> = Vec::new();
        for run in runs {
            let trace = pick(run);
            if trace.iter().flatten().count() < 2 {
                continue;
            }
            match clusters.iter_mut().find(|(t, _)| *t == trace) {
                Some((_, ids)) => ids.push(run.job_id.as_str()),
                None => clusters.push((trace, vec![run.job_id.as_str()])),
            }
        }
        for (_, ids) in clusters.into_iter().filter(|(_, ids)| ids.len() >= 2) {
            let listed = match ids.as_slice() {
                [a, b] => format!("{a} and {b}"),
                [rest @ .., last] => format!("{}, and {last}", rest.join(", ")),
                [] => continue,
            };
            notes.push(format!(
                "Runs {listed} have identical {label} traces; their lines overlap."
            ));
        }
    }
    notes
}

fn build_phase_aligned_overlay(
    runs: &[SingleRunReportModel],
    inclusions: &[RunInclusionStatus],
    factor_levels: &[String],
) -> PhaseAlignedOverlay {
    let phases = shared_phases(runs);
    let mut available_anchors = vec!["job_start".to_string(), "all_services_ready".to_string()];
    available_anchors.extend(phases.iter().map(|p| format!("phase:{}", p.name)));
    let included: Vec<bool> = inclusions.iter().map(|r| r.included_by_default).collect();
    let anchor_label = default_anchor(&phases, &included);

    // Coarsest interval among included runs (or all runs if none included).
    let coarsest_interval = runs
        .iter()
        .zip(inclusions.iter())
        .filter(|(_, inc)| inc.included_by_default)
        .map(|(r, _)| r.interval_seconds)
        .max()
        .or_else(|| runs.iter().map(|r| r.interval_seconds).max())
        .unwrap_or(5)
        .max(1);

    let anchors: Vec<Option<u64>> = runs
        .iter()
        .map(|r| resolve_anchor_unix(r, &anchor_label))
        .collect();
    let missing_anchor_job_ids: Vec<String> = runs
        .iter()
        .zip(anchors.iter())
        .filter(|(_, anchor)| anchor.is_none())
        .map(|(r, _)| r.job_id.clone())
        .collect();

    let max_span_s = runs
        .iter()
        .zip(anchors.iter())
        .filter_map(|(r, &a)| a.map(|anchor_unix| r.t_end_unix.saturating_sub(anchor_unix)))
        .max()
        .unwrap_or(0);

    // Spread the grid across the full duration even beyond 4,000 intervals,
    // while keeping gap tolerance tied to measurement cadence (`coarsest_interval`).
    let grid_step = if max_span_s > 4_000 * coarsest_interval {
        max_span_s.div_ceil(4_000)
    } else {
        coarsest_interval
    };
    let steps = (max_span_s / grid_step) as usize;
    let mut grid_rel_s: Vec<f64> = (0..=steps).map(|i| (i as u64 * grid_step) as f64).collect();
    if grid_rel_s.last().copied().unwrap_or(0.0) < max_span_s as f64 {
        grid_rel_s.push(max_span_s as f64);
    }

    let aligned_runs: Vec<AlignedOverlayRun> = runs
        .iter()
        .zip(inclusions.iter())
        .zip(anchors.iter())
        .filter_map(|((run, inc), &anchor_unix)| {
            let anchor_unix = anchor_unix?;
            let mut gpu_util = Vec::with_capacity(grid_rel_s.len());
            let mut gpu_power = Vec::with_capacity(grid_rel_s.len());
            let mut vram = Vec::with_capacity(grid_rel_s.len());
            for &rel in &grid_rel_s {
                let target_ts = anchor_unix + rel as u64;
                // Find nearest sample within measurement cadence (never bridging gaps).
                let nearest = run
                    .ticks
                    .iter()
                    .filter(|t| t.ts_unix.abs_diff(target_ts) <= coarsest_interval)
                    .min_by_key(|t| t.ts_unix.abs_diff(target_ts));
                gpu_util.push(nearest.and_then(|t| t.gpu_util_mean_pct));
                gpu_power.push(nearest.and_then(|t| t.gpu_power_total_w));
                vram.push(
                    nearest
                        .and_then(|t| t.vram_used_mib)
                        .map(|mib| round2(mib / 1024.0)),
                );
            }
            Some(AlignedOverlayRun {
                job_id: run.job_id.clone(),
                included_by_default: inc.included_by_default,
                factor_value: inc.factor_value.clone(),
                anchor_unix,
                gpu_util_pct: gpu_util,
                gpu_power_w: gpu_power,
                vram_used_gib: vram,
            })
        })
        .collect();

    let len = grid_rel_s.len();
    let group_means = factor_levels
        .iter()
        .enumerate()
        .filter_map(|(series_index, level)| {
            let members: Vec<&AlignedOverlayRun> = aligned_runs
                .iter()
                .filter(|r| r.included_by_default && r.factor_value.as_ref() == Some(level))
                .collect();
            if members.is_empty() {
                return None;
            }
            let traces = |pick: fn(&AlignedOverlayRun) -> &Vec<Option<f64>>| {
                let picked: Vec<&Vec<Option<f64>>> = members.iter().map(|r| pick(r)).collect();
                mean_trace(&picked, len)
            };
            Some(GroupMeanSeries {
                factor_level: level.clone(),
                series_index,
                gpu_util_pct: traces(|r| &r.gpu_util_pct),
                gpu_power_w: traces(|r| &r.gpu_power_w),
                vram_used_gib: traces(|r| &r.vram_used_gib),
            })
        })
        .collect();
    let overlap_notes = overlap_notes(&aligned_runs);

    PhaseAlignedOverlay {
        anchor_label,
        available_anchors,
        resample_interval_seconds: coarsest_interval,
        grid_rel_s,
        factor_levels: factor_levels.to_vec(),
        runs: aligned_runs,
        group_means,
        overlap_notes,
        missing_anchor_job_ids,
    }
}

fn resolve_anchor_unix(run: &SingleRunReportModel, anchor: &str) -> Option<u64> {
    if anchor == "job_start" {
        return Some(run.t0_unix);
    }
    if let Some(phase_name) = anchor.strip_prefix("phase:") {
        return run
            .phase_bands
            .iter()
            .find(|b| b.track == "main" && b.name == phase_name)
            .map(|band| band.start_unix);
    }
    if anchor == "all_services_ready" {
        return run
            .service_lanes
            .iter()
            .filter_map(|s| s.ready_rel_s)
            .reduce(f64::max)
            .map(|max_ready| run.t0_unix + max_ready.max(0.0) as u64);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};

    /// Measurement evidence of a cleanly observed single-node run: 1000 s of
    /// wall time sampled every 5 s.
    fn clean_evidence() -> RunMeasurementEvidence {
        RunMeasurementEvidence {
            telemetry_uptime_ratio: Some(1.0),
            wall_seconds: Some(1000),
            sampler_interval_seconds: Some(5),
            unobserved_tail_seconds: Some(0),
            parsed_jsonl_lines: Some(2000),
            skipped_jsonl_lines: Some(0),
            collectors: vec![collector("gpu", 1, 1, false, Some(0))],
        }
    }

    fn collector(
        name: &str,
        expected: u32,
        observed: u32,
        degraded: bool,
        ticks: Option<u64>,
    ) -> CollectorMeasurementEvidence {
        CollectorMeasurementEvidence {
            collector: name.to_string(),
            scope: "allocation".to_string(),
            expected_nodes: expected,
            observed_nodes: observed,
            degraded,
            degraded_ticks: ticks,
        }
    }

    fn mk_inc(job_id: &str, cov: f64, wh: f64, included: bool) -> RunInclusionStatus {
        RunInclusionStatus {
            job_id: job_id.to_string(),
            factor_value: Some("tp2".to_string()),
            included_by_default: included,
            exclusion_reasons: Vec::new(),
            coverage_ratio: Some(cov),
            supports_allocation_conclusions: true,
            expected_nodes: 1,
            observed_nodes: 1,
            scheduler_state: Some("COMPLETED".to_string()),
            gpu_energy_evidence: AllocationEvidence::Complete,
            idle_gpu_evidence: AllocationEvidence::Complete,
            gpu_energy_wh: Some(wh),
            gpu_util_mean_pct: Some(80.0),
            idle_gpu_seconds: Some(5.0),
            wall_seconds: Some(100.0),
            time_to_ready_s: Some(10.0),
            peak_vram_gib: Some(4.0),
            evidence: RunMeasurementEvidence {
                telemetry_uptime_ratio: Some(cov),
                ..clean_evidence()
            },
        }
    }

    /// Included (or excluded) run at `level` with the given wall time.
    fn level_run(job_id: &str, level: &str, wall: f64, included: bool) -> RunInclusionStatus {
        RunInclusionStatus {
            factor_value: Some(level.to_string()),
            wall_seconds: Some(wall),
            gpu_energy_wh: Some(wall / 10.0),
            gpu_util_mean_pct: Some(80.0),
            ..mk_inc(job_id, 1.0, 0.0, included)
        }
    }

    fn matrix_row(section: &str, path: &str, values: &[Option<&str>]) -> JobMatrixRow {
        JobMatrixRow {
            section: section.to_string(),
            path: path.to_string(),
            values: values.iter().map(|v| v.map(str::to_string)).collect(),
        }
    }

    /// Analysis of the runs counted by default.
    fn analyze(
        factor: Option<&str>,
        inclusions: &[RunInclusionStatus],
        rows: &[JobMatrixRow],
    ) -> SelectionAnalysis {
        let selection: Vec<bool> = inclusions.iter().map(|r| r.included_by_default).collect();
        analyze_selection(rows, factor, 2, inclusions, &selection)
    }

    const TP: Option<&str> = Some("services.app.environment.TP");

    /// Three runs per level whose wall times are clearly apart.
    fn separated() -> Vec<RunInclusionStatus> {
        vec![
            level_run("1", "1", 100.0, true),
            level_run("2", "1", 102.0, true),
            level_run("3", "1", 98.0, true),
            level_run("4", "2", 50.0, true),
            level_run("5", "2", 52.0, true),
            level_run("6", "2", 48.0, true),
        ]
    }

    /// Two runs of level 1 and one of level 2.
    fn few() -> Vec<RunInclusionStatus> {
        vec![
            level_run("1", "1", 100.0, true),
            level_run("2", "1", 104.0, true),
            level_run("3", "2", 50.0, true),
        ]
    }

    #[test]
    fn four_run_archive_isolates_gpu_model_confounder_and_aligns_on_longest_phase() {
        let tmp = tempfile::tempdir().unwrap();
        let runs = [
            ("88001", "NVIDIA A100-80GB", "1", false, 200.0),
            ("88002", "NVIDIA A100-80GB", "2", false, 240.0),
            ("88003", "NVIDIA H100-80GB", "2", false, 280.0),
            ("88004", "NVIDIA A100-80GB", "2", true, 210.0),
        ];
        for (job_id, gpu_model, tp_size, failed, power_w) in runs {
            let mut run = FixtureRun::new(job_id);
            run.gpu_model = gpu_model.to_string();
            run.tp_size = tp_size.to_string();
            run.failed = failed;
            run.with_outage = failed;
            run.power_w = power_w;
            write_tracked_job(tmp.path(), &run);
        }
        let job_ids: Vec<String> = runs.iter().map(|r| r.0.to_string()).collect();
        let factor = "services.app.environment.TP_SIZE";
        let model = load_comparison_model_from_archive(
            tmp.path(),
            &job_ids,
            Some(factor),
            ReportSource::Archive("bundle"),
        )
        .unwrap();

        assert_eq!(model.workload_name, "fixture-bench");
        assert_eq!(model.run_date_range, "2025-12-07 UTC");
        assert_eq!(model.factor_name.as_deref(), Some("TP_SIZE"));
        assert!(!model.live);
        assert_eq!(model.archive_label, "bundle");

        let included: Vec<bool> = model
            .run_inclusions
            .iter()
            .map(|r| r.included_by_default)
            .collect();
        assert_eq!(included, [true, true, true, false]);
        assert_eq!(model.run_inclusions[0].peak_vram_gib, Some(4.0));
        assert_eq!(model.run_inclusions[0].time_to_ready_s, Some(10.0));
        let left_out = &model.run_inclusions[3];
        assert!(
            left_out
                .exclusion_reasons
                .contains(&"job did not complete (FAILED)".to_string()),
            "{:?}",
            left_out.exclusion_reasons
        );
        assert!(
            left_out
                .exclusion_reasons
                .iter()
                .any(|reason| reason.starts_with("telemetry uptime ")
                    && reason.ends_with(" % is below the 95 % needed")),
            "{:?}",
            left_out.exclusion_reasons
        );
        // The numbers behind the evidence rows travel with every run.
        let evidence = &model.run_inclusions[0].evidence;
        assert_eq!(evidence.sampler_interval_seconds, Some(5));
        assert_eq!(evidence.wall_seconds, Some(60));
        assert!(evidence.collectors.iter().any(|c| c.collector == "gpu"));

        assert_eq!(model.confounder_count, 1, "{:?}", model.confounders);
        let confounder = &model.confounders[0];
        assert_eq!(confounder.path, "host.gpu_model");
        assert_eq!(confounder.plain_label, "GPU model");
        assert!(
            confounder.values_summary.starts_with("88003 = "),
            "{}",
            confounder.values_summary
        );
        assert!(confounder.values_summary.contains(" · others = "));
        assert!(confounder.differs_between_groups);
        assert!(model.excluded_only_field_count >= 1);
        assert!(model.identical_field_count >= 1);
        let primary = model.factor_rows.iter().find(|r| r.path == factor).unwrap();
        assert_eq!(primary.role, FactorRole::PrimaryFactor);
        assert_eq!(primary.label, "TP_SIZE");
        assert!(primary.differs_among_included);
        // The outage of the run left out shows in rows that differ only
        // through it; among the counted runs they are measurement quality.
        let uptime = model
            .factor_rows
            .iter()
            .find(|r| r.section == "evidence" && r.path == "coverage_ratio")
            .unwrap();
        assert_eq!(uptime.label, "telemetry uptime");
        assert_eq!(uptime.role, FactorRole::MeasurementQuality);
        assert!(uptime.differs_only_via_excluded);

        let wall = model
            .contrasts
            .iter()
            .find(|c| c.metric == "wall_seconds")
            .unwrap();
        assert_eq!(
            (wall.baseline_level.as_str(), wall.treatment_level.as_str()),
            ("2", "1")
        );
        assert_eq!((wall.n_base, wall.n_treat), (2, 1));
        assert_eq!((wall.runs_to_add_base, wall.runs_to_add_treat), (1, 2));
        assert_eq!(wall.interval_kind, "pairwise_range");
        assert!(wall.confounded);
        assert_eq!(model.contrasts.len(), 6);

        assert_eq!(model.verdict.id, "confounded");
        assert_eq!(model.verdict.status, "confounded");
        assert!(
            model.verdict.headline.starts_with("Wall time is ")
                && model
                    .verdict
                    .headline
                    .contains(", but the GPU model also differs between the two groups, so the ")
                && model
                    .verdict
                    .headline
                    .ends_with(" cannot be attributed to TP_SIZE alone."),
            "{}",
            model.verdict.headline
        );
        assert_eq!(model.verdict.reasons.len(), 1);
        assert!(model.verdict.reasons[0].starts_with("GPU model: 88003 = "));

        let overlay = &model.overlay;
        assert_eq!(overlay.anchor_label, "phase:eval");
        assert_eq!(
            overlay.available_anchors,
            [
                "job_start",
                "all_services_ready",
                "phase:model_load",
                "phase:eval"
            ]
        );
        assert_eq!(overlay.factor_levels, ["1", "2"]);
        assert_eq!(overlay.group_means.len(), 2);
        let tp2 = &overlay.group_means[1];
        assert_eq!((tp2.factor_level.as_str(), tp2.series_index), ("2", 1));
        assert_eq!(tp2.gpu_power_w[0], Some(260.0), "mean of 240 W and 280 W");
        assert_eq!(overlay.runs[0].vram_used_gib[0], Some(4.0));
        assert!(
            overlay
                .overlap_notes
                .iter()
                .any(|n| n == "Runs 88001, 88002, and 88003 have identical GPU % traces; their lines overlap."),
            "{:?}",
            overlay.overlap_notes
        );
        assert!(!overlay.overlap_notes.iter().any(|n| n.contains("Power W")));

        // Aggregates keep their contract.
        let energy = model
            .aggregates
            .iter()
            .find(|a| a.metric == "gpu_energy_wh" && a.group_label == "all included runs")
            .unwrap();
        assert_eq!((energy.included_count, energy.total_count), (3, 4));
        assert_eq!(energy.summary_kind, "ci95");
        assert!(!energy.lower_bound);
        let per_level: Vec<&str> = model
            .aggregates
            .iter()
            .filter(|a| a.metric == "wall_seconds")
            .map(|a| a.group_label.as_str())
            .collect();
        assert_eq!(per_level, ["all included runs", "factor=1", "factor=2"]);

        // The matrix names no path of the rendering machine.
        let root = tmp.path().to_string_lossy().to_string();
        let payload = serde_json::to_string(&model).unwrap();
        assert!(!payload.contains(&root), "the archive path leaked");
        assert_eq!(
            model.diff_matrix_output.inner.runs[0].compose_file,
            Path::new("<archive-root>/compose.yaml")
        );
    }

    #[test]
    fn contrasts_pick_welch_range_or_single_pair_and_report_effect_sizes() {
        let spec = &metric_specs()[0].spec;
        // 3 vs 3: Welch interval and Hedges' g.
        let welch = metric_contrast(
            spec,
            ("a", &[10.0, 12.0, 14.0]),
            ("b", &[5.0, 6.0, 7.0]),
            false,
        )
        .unwrap();
        assert_eq!(welch.interval_kind, "welch_ci95");
        assert_eq!((welch.mean_base, welch.mean_treat), (12.0, 6.0));
        assert_eq!(welch.delta_pct, Some(-50.0));
        assert_eq!(welch.speedup_x, Some(2.0));
        assert_eq!((welch.runs_to_add_base, welch.runs_to_add_treat), (0, 0));
        // se² = 4/3 + 1/3 = 5/3; df = (5/3)² / ((1/3)²/2 + (4/3)²/2) = 50/17 ≈ 2.94,
        // floored to t(2).
        let half = student_t_975(2) * (5.0_f64 / 3.0).sqrt();
        assert!((welch.interval_low.unwrap() - (-6.0 - half)).abs() < 1e-3);
        assert!((welch.interval_high.unwrap() - (-6.0 + half)).abs() < 1e-3);
        // The same bounds in percent of the baseline mean.
        assert!((welch.interval_low_pct.unwrap() - (-6.0 - half) / 12.0 * 100.0).abs() < 1e-3);
        assert!((welch.interval_high_pct.unwrap() - (-6.0 + half) / 12.0 * 100.0).abs() < 1e-3);
        // Pooled sd = sqrt((2·4 + 2·1)/4) = 1.5811; J = 1 − 3/15 = 0.8.
        let g = 0.8 * -6.0 / 2.5_f64.sqrt();
        assert!((welch.hedges_g.unwrap() - g).abs() < 1e-3);

        let constant = metric_contrast(spec, ("a", &[3.0; 3]), ("b", &[3.0; 3]), false).unwrap();
        assert_eq!(
            (constant.interval_low, constant.interval_high),
            (Some(0.0), Some(0.0))
        );
        assert_eq!(constant.hedges_g, None, "zero pooled variance");

        let range = metric_contrast(spec, ("a", &[10.0, 20.0]), ("b", &[12.0]), true).unwrap();
        assert_eq!(range.interval_kind, "pairwise_range");
        assert_eq!(
            (range.interval_low, range.interval_high),
            (Some(-8.0), Some(2.0))
        );
        assert_eq!((range.runs_to_add_base, range.runs_to_add_treat), (1, 2));
        assert_eq!(range.hedges_g, None);
        assert!(range.confounded);
        assert_eq!(
            interval_phrase(&range).as_deref(),
            Some("range −53.3 … +13.3 %")
        );
        assert_eq!(
            runs_to_add(&range, "TP").as_deref(),
            Some("1 TP=a run and 2 TP=b runs")
        );
        assert_eq!(runs_to_add(&welch, "TP"), None);
        assert!(
            interval_phrase(&welch).unwrap().starts_with("95 % CI −"),
            "{:?}",
            interval_phrase(&welch)
        );

        let energy = &metric_specs()[1].spec;
        let pair = metric_contrast(energy, ("a", &[0.0]), ("b", &[4.0]), false).unwrap();
        assert_eq!(pair.interval_kind, "single_pair");
        assert_eq!((pair.interval_low, pair.interval_high), (None, None));
        assert_eq!(pair.delta_pct, None, "zero baseline has no relative change");
        assert_eq!(pair.speedup_x, None, "energy is not a duration");
        assert_eq!(interval_phrase(&pair), None);
        assert!(metric_contrast(spec, ("a", &[]), ("b", &[1.0]), false).is_none());

        // A metric that is itself a percentage states percentage points.
        let util = &metric_specs()[2].spec;
        let points =
            metric_contrast(util, ("a", &[40.0, 42.0]), ("b", &[63.0, 65.0]), false).unwrap();
        assert_eq!(
            interval_phrase(&points).as_deref(),
            Some("range +21.0 … +25.0 pp")
        );
        assert_eq!(
            describe_contrast(&points),
            "GPU utilization: 41.00 → 64.00 % (+23.0 pp), range +21.00 … +25.00 pp"
        );

        let line = describe_contrast(&welch);
        assert!(
            line.starts_with("Wall time: 12.00 → 6.00 s (−50.0 %), 95 % CI −"),
            "{line}"
        );
        assert!(describe_contrast(&range).ends_with(", range −8.00 … +2.00 s"));
        assert!(describe_contrast(&pair).ends_with(", single pair"));
        let bound = MetricContrast {
            lower_bound: true,
            ..pair.clone()
        };
        assert!(
            describe_contrast(&bound).starts_with("GPU energy: ≥ 0.00 → ≥ 4.00 Wh"),
            "{}",
            describe_contrast(&bound)
        );
    }

    #[test]
    fn numbers_round_halves_away_from_zero_and_carry_typographic_signs() {
        assert_eq!(fixed(0.25, 1), "0.3");
        assert_eq!(fixed(-0.25, 1), "-0.3");
        assert_eq!(fixed(-0.04, 1), "0.0", "no negative zero");
        assert_eq!(fixed(95.0, 0), "95");
        assert_eq!(fixed(1059.5, 2), "1059.50");
        assert_eq!(signed(-27.25, 1), "−27.3");
        assert_eq!(signed(2.0, 1), "+2.0");
        assert_eq!(signed(-0.04, 1), "0.0");
        assert_eq!(signed(0.0, 2), "0.00");
    }

    #[test]
    fn verdict_names_what_is_missing_when_nothing_can_be_compared() {
        let lonely = [
            level_run("1", "1", 10.0, true),
            RunInclusionStatus {
                exclusion_reasons: vec!["job did not complete (FAILED)".to_string()],
                ..level_run("2", "2", 9.0, false)
            },
        ];
        let v = analyze(TP, &lonely, &[]).verdict;
        assert_eq!(
            (v.id.as_str(), v.status.as_str()),
            ("too_few_runs", "inconclusive")
        );
        assert_eq!(
            v.headline,
            "Too few runs to compare: 1 of 2 is counted, and at least two are needed."
        );
        assert_eq!(v.reasons, ["2: job did not complete (FAILED)"]);

        let pair = [
            level_run("1", "1", 10.0, true),
            level_run("2", "2", 9.0, true),
        ];
        let v = analyze(None, &pair, &[]).verdict;
        assert_eq!(v.id, "no_factor");
        assert_eq!(
            v.headline,
            "No primary factor is selected, so the runs are described but not compared."
        );
        assert!(v.detail.contains("pass --factor"));

        let same = [
            level_run("1", "1", 10.0, true),
            level_run("2", "1", 9.0, true),
        ];
        let v = analyze(TP, &same, &[]).verdict;
        assert_eq!(v.id, "single_level");
        assert_eq!(
            v.headline,
            "Every counted run uses the same TP, so there is nothing to compare."
        );

        let mut blank = few();
        for run in &mut blank {
            run.wall_seconds = None;
            run.gpu_energy_wh = None;
            run.gpu_util_mean_pct = None;
        }
        let v = analyze(TP, &blank, &[]).verdict;
        assert_eq!(v.id, "no_metrics");
        assert!(v.headline.contains("missing for at least one TP level"));
    }

    #[test]
    fn verdict_is_significant_only_with_a_welch_interval_that_excludes_zero() {
        // Wall time and GPU energy are clearly apart, GPU utilization is the
        // same in every run: the mixed case, stated metric by metric.
        let analysis = analyze(TP, &separated(), &[]);
        let v = &analysis.verdict;
        assert_eq!(
            (v.id.as_str(), v.status.as_str()),
            ("significant", "significant")
        );
        assert_eq!(
            v.headline,
            "TP=2 lowers wall time by 50.0 % compared with TP=1 (95 % CI −54.5 … −45.5 %; 3 runs \
             per level)."
        );
        assert_eq!(
            v.detail,
            "GPU energy also differs; GPU utilization shows no clear difference (its 95 % CI \
             includes zero)."
        );
        assert_eq!(v.reasons.len(), 3, "one evidence line per verdict metric");
        assert!(v.reasons[0].starts_with("Wall time: 100.00 → 50.00 s (−50.0 %), 95 % CI −"));
        assert!(
            analysis
                .contrasts
                .iter()
                .all(|c| c.interval_kind == "welch_ci95")
        );

        // With a Welch interval on every metric and none excluding zero the
        // sentence says so and claims nothing.
        let overlapping = [
            level_run("1", "1", 100.0, true),
            level_run("2", "1", 120.0, true),
            level_run("3", "1", 80.0, true),
            level_run("4", "2", 101.0, true),
            level_run("5", "2", 121.0, true),
            level_run("6", "2", 79.0, true),
        ];
        let v = analyze(TP, &overlapping, &[]).verdict;
        assert_eq!(
            (v.id.as_str(), v.status.as_str()),
            ("no_difference", "no_difference")
        );
        assert_eq!(
            v.headline,
            "No clear difference between TP=2 and TP=1: the 95 % Welch intervals for wall time, \
             GPU energy and GPU utilization include zero (3 runs per level)."
        );
    }

    #[test]
    fn verdict_states_the_range_and_the_runs_to_add_below_three_runs_per_level() {
        let v = analyze(TP, &few(), &[]).verdict;
        assert_eq!(
            (v.id.as_str(), v.status.as_str()),
            ("range_only", "inconclusive")
        );
        assert_eq!(
            v.headline,
            "Wall time is 51.0 % lower with TP=2 than with TP=1 in these runs (range −52.9 … \
             −49.0 %; 1 vs 2 runs)."
        );
        assert_eq!(
            v.detail,
            "Too few runs for a 95 % CI: add 1 TP=1 run and 2 TP=2 runs."
        );
        assert!(!v.headline.contains("CI"), "no interval is claimed");

        // Three runs in one level are not enough either: both need three.
        let uneven = [
            level_run("1", "1", 100.0, true),
            level_run("2", "1", 104.0, true),
            level_run("3", "1", 102.0, true),
            level_run("4", "2", 50.0, true),
            level_run("5", "2", 52.0, true),
        ];
        let analysis = analyze(TP, &uneven, &[]);
        assert_eq!(analysis.verdict.id, "range_only");
        assert_eq!(
            analysis.verdict.detail,
            "Too few runs for a 95 % CI: add 1 TP=2 run."
        );
        assert!(
            analysis
                .contrasts
                .iter()
                .all(|c| c.interval_kind == "pairwise_range")
        );

        let pair = [
            level_run("1", "1", 100.0, true),
            level_run("2", "2", 50.0, true),
        ];
        let v = analyze(TP, &pair, &[]).verdict;
        assert_eq!(
            (v.id.as_str(), v.status.as_str()),
            ("single_pair", "inconclusive")
        );
        assert_eq!(
            v.headline,
            "Wall time is 50.0 % lower with TP=2 than with TP=1 in this one pair of runs."
        );
        assert_eq!(
            v.detail,
            "One run per level shows a difference, not how certain it is: add 2 TP=1 runs and 2 \
             TP=2 runs for a 95 % CI."
        );
    }

    #[test]
    fn verdict_names_a_confounder_once_and_never_calls_a_confounded_difference_significant() {
        // A setting that differs between the levels confounds them.
        let gpu = matrix_row(
            "host",
            "host.gpu_model",
            &[Some("A100"), Some("A100"), Some("H100")],
        );
        let analysis = analyze(TP, &few(), &[gpu]);
        assert!(analysis.contrasts.iter().all(|c| c.confounded));
        let v = &analysis.verdict;
        assert_eq!(
            (v.id.as_str(), v.status.as_str()),
            ("confounded", "confounded")
        );
        assert_eq!(
            v.headline,
            "Wall time is 51.0 % lower with TP=2 than with TP=1 in these runs (range −52.9 … \
             −49.0 %; 1 vs 2 runs), but the GPU model also differs between the two groups, so \
             the difference cannot be attributed to TP alone."
        );
        assert_eq!(
            v.detail,
            "To attribute it, compare runs that share the same GPU model. For a 95 % CI, also \
             add 1 TP=1 run and 2 TP=2 runs."
        );
        assert_eq!(v.reasons, ["GPU model: 3 = H100 · others = A100"]);
        assert_eq!(analysis.confounder_count, 1);

        // Even a Welch interval far from zero is not called significant
        // while another setting differs between the levels.
        let split = matrix_row(
            "host",
            "host.gpu_model",
            &[
                Some("A100"),
                Some("A100"),
                Some("A100"),
                Some("H100"),
                Some("H100"),
                Some("H100"),
            ],
        );
        let v = analyze(TP, &separated(), &[split]).verdict;
        assert_eq!(
            (v.id.as_str(), v.status.as_str()),
            ("confounded", "confounded")
        );
        assert!(
            v.headline.starts_with(
                "Wall time is 50.0 % lower with TP=2 than with TP=1 in these runs (95 % CI −54.5 \
                 … −45.5 %; 3 runs per level), but the GPU model also differs"
            ),
            "{}",
            v.headline
        );
        assert_eq!(
            v.detail,
            "To attribute it, compare runs that share the same GPU model."
        );

        // A raw spec path reads without an article; two confounders are
        // joined in one sentence.
        let image = matrix_row(
            "config",
            "services.app.image",
            &[Some("a:1"), Some("a:1"), Some("a:2")],
        );
        let kernel = matrix_row(
            "host",
            "host.kernel",
            &[Some("6.8"), Some("6.8"), Some("6.9")],
        );
        let v = analyze(TP, &few(), &[image, kernel]).verdict;
        assert!(
            v.headline.contains(
                ", but services.app.image and the kernel also differ between the two groups, "
            ),
            "{}",
            v.headline
        );
        assert_eq!(v.reasons.len(), 2);

        // The same mix in every level is balanced, not confounding.
        let balanced_runs = [
            level_run("1", "1", 100.0, true),
            level_run("2", "1", 104.0, true),
            level_run("3", "2", 50.0, true),
            level_run("4", "2", 52.0, true),
        ];
        let balanced = matrix_row(
            "host",
            "host.kernel",
            &[Some("6.8"), Some("6.9"), Some("6.8"), Some("6.9")],
        );
        let analysis = analyze(TP, &balanced_runs, &[balanced]);
        assert!(analysis.contrasts.iter().all(|c| !c.confounded));
        assert_eq!(analysis.verdict.id, "range_only");
        assert_eq!(
            analysis.confounder_count, 1,
            "listed, but not between groups"
        );
        assert!(!analysis.confounders[0].differs_between_groups);
    }

    #[test]
    fn unobserved_tail_tolerance_is_two_intervals_or_one_percent_of_wall_time() {
        let run =
            |tail: Option<u64>, interval: Option<u64>, wall: Option<u64>| RunMeasurementEvidence {
                unobserved_tail_seconds: tail,
                sampler_interval_seconds: interval,
                wall_seconds: wall,
                ..clean_evidence()
            };
        let within = |evidence: &RunMeasurementEvidence| {
            measurement_within_tolerance("unobserved_tail_s", &[evidence])
        };
        // Two sampling intervals of 30 s outweigh 1 % of 1000 s.
        assert!(within(&run(Some(60), Some(30), Some(1000))), "on the limit");
        assert!(!within(&run(Some(61), Some(30), Some(1000))), "just beyond");
        // 1 % of 2000 s outweighs two intervals of 5 s.
        assert!(within(&run(Some(20), Some(5), Some(2000))), "on the limit");
        assert!(!within(&run(Some(21), Some(5), Some(2000))), "just beyond");
        // No tail needs no further facts; a tail does, and an unknown tail
        // is never within tolerance.
        assert!(within(&run(Some(0), None, None)));
        assert!(!within(&run(Some(3), None, None)));
        assert!(within(&run(Some(3), Some(5), None)));
        assert!(!within(&run(None, Some(5), Some(1000))));
        // One run beyond the limit decides for the set.
        assert!(!measurement_within_tolerance(
            "unobserved_tail_s",
            &[
                &run(Some(2), Some(5), Some(1000)),
                &run(Some(40), Some(5), Some(1000))
            ]
        ));
    }

    #[test]
    fn telemetry_uptime_tolerance_is_a_spread_of_five_percentage_points() {
        let run = |ratio: Option<f64>| RunMeasurementEvidence {
            telemetry_uptime_ratio: ratio,
            ..clean_evidence()
        };
        let within = |a: Option<f64>, b: Option<f64>| {
            measurement_within_tolerance("coverage_ratio", &[&run(a), &run(b)])
        };
        assert!(within(Some(1.0), Some(0.95)), "exactly on the limit");
        assert!(!within(Some(1.0), Some(0.9499)), "just beyond");
        assert!(within(Some(0.97), Some(0.99)));
        assert!(!within(Some(1.0), None), "unknown uptime");
        assert!(uptime_spread_within_tolerance(0.95, 1.0));
        assert!(!uptime_spread_within_tolerance(0.9499, 1.0));
    }

    #[test]
    fn skipped_line_tolerance_is_one_per_thousand_parsed_lines() {
        let run = |skipped: Option<u64>, parsed: Option<u64>| RunMeasurementEvidence {
            skipped_jsonl_lines: skipped,
            parsed_jsonl_lines: parsed,
            ..clean_evidence()
        };
        let within = |evidence: &RunMeasurementEvidence| {
            measurement_within_tolerance("skipped_jsonl_lines", &[evidence])
        };
        assert!(within(&run(Some(2), Some(2000))), "exactly 0.1 %");
        assert!(!within(&run(Some(3), Some(2000))), "just beyond");
        assert!(within(&run(Some(0), Some(0))));
        assert!(!within(&run(Some(1), Some(0))));
        assert!(!within(&run(None, Some(2000))), "unknown count");
        assert!(!within(&run(Some(1), None)), "unknown total");
    }

    #[test]
    fn degraded_time_tolerance_is_five_percent_of_wall_time() {
        // 1000 s of wall time sampled every 5 s: 10 degraded ticks are 50 s.
        let run = |degraded: bool, ticks: Option<u64>| RunMeasurementEvidence {
            collectors: vec![collector("gpu", 1, 1, degraded, ticks)],
            ..clean_evidence()
        };
        for path in [
            "gpu.degraded",
            "gpu.degraded_ticks",
            "gpu.supports_allocation_conclusions",
        ] {
            let within =
                |evidence: &RunMeasurementEvidence| measurement_within_tolerance(path, &[evidence]);
            assert!(within(&run(true, Some(10))), "{path}: exactly 5 %");
            assert!(!within(&run(true, Some(11))), "{path}: just beyond");
            assert!(within(&run(false, Some(0))), "{path}");
            assert!(within(&run(false, None)), "{path}");
            assert!(
                !within(&run(true, None)),
                "{path}: degraded for an unknown time"
            );
            assert!(
                !within(&run(true, Some(0))),
                "{path}: degraded for an unknown time"
            );
            // The run has no such collector: unknown.
            assert!(
                !measurement_within_tolerance(
                    path.replace("gpu", "cpu").as_str(),
                    &[&run(false, Some(0))]
                ),
                "{path}"
            );
            // Without the interval or the wall time the degraded time is unknown.
            let no_interval = RunMeasurementEvidence {
                sampler_interval_seconds: None,
                ..run(true, Some(1))
            };
            assert!(!within(&no_interval), "{path}");
        }

        // The fixture outage the brief names: 36 ticks of 5 s in 1046 s.
        let outage = RunMeasurementEvidence {
            wall_seconds: Some(1046),
            collectors: vec![collector("gpu", 1, 1, true, Some(36))],
            ..clean_evidence()
        };
        assert!(!measurement_within_tolerance("gpu.degraded", &[&outage]));
    }

    #[test]
    fn node_scope_rows_are_tolerated_only_when_every_node_was_observed() {
        let run = |expected: u32, observed: u32, scope: &str| RunMeasurementEvidence {
            collectors: vec![CollectorMeasurementEvidence {
                scope: scope.to_string(),
                ..collector("gpu", expected, observed, false, Some(0))
            }],
            ..clean_evidence()
        };
        let within = |path: &str, evidence: &RunMeasurementEvidence| {
            measurement_within_tolerance(path, &[evidence])
        };
        assert!(within("gpu.nodes", &run(2, 2, "allocation")));
        assert!(!within("gpu.nodes", &run(2, 1, "allocation")));
        assert!(within(
            "gpu.supports_allocation_conclusions",
            &run(2, 2, "allocation")
        ));
        assert!(!within(
            "gpu.supports_allocation_conclusions",
            &run(2, 1, "allocation")
        ));
        assert!(!within(
            "gpu.supports_allocation_conclusions",
            &run(2, 2, "batch_node")
        ));
        assert!(!within(
            "gpu.supports_allocation_conclusions",
            &run(1, 1, "batch_node")
        ));
        assert!(within(
            "gpu.supports_allocation_conclusions",
            &run(1, 1, "unknown")
        ));
        // The scope itself, the requeue attempt and unknown fields have no
        // rule: they stay confounders.
        for path in ["gpu.scope", "attempt_scope", "gpu.something_new", "odd"] {
            assert!(!within(path, &run(1, 1, "allocation")), "{path}");
        }
    }

    #[test]
    fn measurement_noise_is_no_confounder_and_a_difference_beyond_tolerance_is() {
        let mut runs = separated();
        // Tails of 2 s, 3 s, none and 1 s on runs sampled every 5 s.
        for (run, tail) in runs.iter_mut().zip([2, 3, 0, 1, 0, 1]) {
            run.evidence.unobserved_tail_seconds = Some(tail);
        }
        let tails = matrix_row(
            "evidence",
            "unobserved_tail_s",
            &[Some("2"), Some("3"), None, Some("1"), None, Some("1")],
        );
        let analysis = analyze(TP, &runs, std::slice::from_ref(&tails));
        assert_eq!(analysis.factor_rows[0].role, FactorRole::MeasurementQuality);
        assert_eq!(
            analysis.factor_rows[0].note.as_deref(),
            Some("within measurement tolerance")
        );
        assert!(analysis.factor_rows[0].differs_among_included);
        assert_eq!(analysis.confounder_count, 0);
        assert_eq!(analysis.measurement_tolerance_count, 1);
        assert_eq!(analysis.verdict.id, "significant");
        assert!(analysis.contrasts.iter().all(|c| !c.confounded));

        // A tail of 40 s on one run of level 2 is beyond max(10 s, 1 % of
        // 1000 s): the row is a confounder and blocks the verdict.
        runs[5].evidence.unobserved_tail_seconds = Some(40);
        let long_tail = matrix_row(
            "evidence",
            "unobserved_tail_s",
            &[Some("2"), Some("3"), None, Some("1"), None, Some("40")],
        );
        let analysis = analyze(TP, &runs, std::slice::from_ref(&long_tail));
        assert_eq!(
            analysis.factor_rows[0].role,
            FactorRole::UncontrolledConfounder
        );
        assert_eq!(analysis.confounders[0].plain_label, "unobserved tail");
        assert_eq!(analysis.measurement_tolerance_count, 0);
        assert_eq!(analysis.verdict.id, "confounded");
        assert!(
            analysis
                .verdict
                .headline
                .contains(", but the unobserved tail also differs between the two groups, "),
            "{}",
            analysis.verdict.headline
        );

        // Leaving that run out: the rest is within tolerance again, and the
        // row differs only through the run left out.
        let selection = [true, true, true, true, true, false];
        let reduced = analyze_selection(&[long_tail], TP, 2, &runs, &selection);
        assert_eq!(reduced.factor_rows[0].role, FactorRole::MeasurementQuality);
        assert_eq!(reduced.confounder_count, 0);
        assert_eq!(reduced.verdict.id, "range_only");
        assert_eq!(
            reduced.verdict.detail,
            "Too few runs for a 95 % CI: add 1 TP=2 run."
        );
        assert_eq!(
            reduced
                .aggregates
                .iter()
                .find(|a| a.metric == "wall_seconds" && a.group_label == "factor=2")
                .map(|a| (a.included_count, a.total_count, a.summary_kind.as_str())),
            Some((2, 3, "range_only"))
        );
    }

    #[test]
    fn a_run_is_left_out_for_low_or_unknown_uptime_partial_node_scope_or_failure_only() {
        let facts = InclusionFacts {
            telemetry_uptime_ratio: Some(0.97),
            gpu_energy_evidence: AllocationEvidence::LowerBound,
            idle_gpu_evidence: AllocationEvidence::LowerBound,
            observed_nodes: 2,
            expected_nodes: 2,
            completed: true,
            scheduler_state: "COMPLETED",
        };
        // A two-node run with a past gap and 97 % uptime counts: its totals
        // are lower bounds, not a reason to leave it out.
        assert_eq!(default_exclusion_reasons(&facts), Vec::<String>::new());
        assert_eq!(
            default_exclusion_reasons(&InclusionFacts {
                telemetry_uptime_ratio: Some(0.95),
                ..facts
            }),
            Vec::<String>::new(),
            "95 % is enough"
        );
        assert_eq!(
            default_exclusion_reasons(&InclusionFacts {
                telemetry_uptime_ratio: Some(0.85),
                ..facts
            }),
            ["telemetry uptime 85.0 % is below the 95 % needed"]
        );
        assert_eq!(
            default_exclusion_reasons(&InclusionFacts {
                telemetry_uptime_ratio: None,
                ..facts
            }),
            ["telemetry uptime unknown"]
        );
        // A run that saw one node of two.
        assert_eq!(
            default_exclusion_reasons(&InclusionFacts {
                gpu_energy_evidence: AllocationEvidence::PartialNodeScope,
                idle_gpu_evidence: AllocationEvidence::PartialNodeScope,
                observed_nodes: 1,
                ..facts
            }),
            ["only 1 of 2 nodes was observed"]
        );
        assert_eq!(
            default_exclusion_reasons(&InclusionFacts {
                idle_gpu_evidence: AllocationEvidence::PartialNodeScope,
                observed_nodes: 2,
                expected_nodes: 4,
                ..facts
            }),
            ["only 2 of 4 nodes were observed"]
        );
        assert_eq!(
            default_exclusion_reasons(&InclusionFacts {
                idle_gpu_evidence: AllocationEvidence::PartialNodeScope,
                ..facts
            }),
            ["telemetry did not observe the whole allocation"]
        );
        assert_eq!(
            default_exclusion_reasons(&InclusionFacts {
                telemetry_uptime_ratio: Some(0.5),
                completed: false,
                scheduler_state: "FAILED",
                ..facts
            }),
            [
                "telemetry uptime 50.0 % is below the 95 % needed",
                "job did not complete (FAILED)"
            ]
        );
    }

    /// Rewrites a written fixture job as a two-node run of one GPU per node
    /// sampled every 5 s for 60 s. `node_two_reports` says at which offsets
    /// `node-02` reported.
    fn rewrite_as_two_node_run(root: &Path, job_id: &str, node_two_reports: fn(u64) -> bool) {
        let meta = root.join(".hpc-compose");
        let record_path = meta.join("jobs").join(format!("{job_id}.json"));
        let record = fs::read_to_string(&record_path).unwrap();
        assert!(record.contains("x-slurm:\\n  complete_on"));
        fs::write(
            &record_path,
            record.replace(
                "x-slurm:\\n  complete_on",
                "x-slurm:\\n  nodes: 2\\n  complete_on",
            ),
        )
        .unwrap();
        let metrics_dir = meta.join(job_id).join("metrics");
        let iso = |offset: u64| {
            let total = 20 + offset;
            format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60)
        };
        let ever = (0..=60_u64).step_by(5).any(node_two_reports);
        let always = (0..=60_u64).step_by(5).all(node_two_reports);
        let mut gpu_lines = String::new();
        let mut coverage_lines = String::new();
        for step in (0..=60_u64).step_by(5) {
            let both = node_two_reports(step);
            coverage_lines.push_str(&format!(
                "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\
                 \"observed_nodes\":{},\"degraded\":{}}}\n",
                FIXTURE_T0 + step,
                if both { 2 } else { 1 },
                !both
            ));
            for (node, uuid) in [("node-01", "gpu-01"), ("node-02", "gpu-02")] {
                if node == "node-02" && !both {
                    continue;
                }
                gpu_lines.push_str(&format!(
                    "{{\"sampled_at\":\"{}\",\"node\":\"{node}\",\"index\":\"0\",\"uuid\":\"{uuid}\",\
                     \"utilization_gpu\":\"80\",\"memory_used_mib\":\"4096\",\
                     \"memory_total_mib\":\"81920\",\"power_draw_w\":\"200.0\",\
                     \"power_limit_w\":\"400.0\"}}\n",
                    iso(step)
                ));
            }
        }
        let meta_json = serde_json::json!({
            "interval_seconds": 5,
            "collectors": [{
                "name": "gpu", "enabled": true, "available": true,
                "coverage": {
                    "scope": "allocation",
                    "expected_nodes": 2,
                    "observed_nodes": if ever { 2 } else { 1 },
                    "degraded": !always,
                    "notes": []
                }
            }]
        });
        fs::write(metrics_dir.join("meta.json"), meta_json.to_string()).unwrap();
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
        fs::write(metrics_dir.join("coverage.jsonl"), coverage_lines).unwrap();
    }

    #[test]
    fn a_two_node_run_with_a_past_gap_counts_and_a_run_that_saw_one_node_does_not() {
        let tmp = tempfile::tempdir().unwrap();
        for (job_id, tp_size) in [("91001", "1"), ("91002", "2"), ("91003", "2")] {
            let mut run = FixtureRun::new(job_id);
            run.tp_size = tp_size.to_string();
            write_tracked_job(tmp.path(), &run);
        }
        // 91001: both nodes throughout. 91002: node-02 silent for one tick.
        // 91003: node-02 never reported.
        rewrite_as_two_node_run(tmp.path(), "91001", |_| true);
        rewrite_as_two_node_run(tmp.path(), "91002", |step| step != 30);
        rewrite_as_two_node_run(tmp.path(), "91003", |_| false);
        let job_ids: Vec<String> = ["91001", "91002", "91003"].map(str::to_string).to_vec();
        let model = load_comparison_model_from_archive(
            tmp.path(),
            &job_ids,
            Some("services.app.environment.TP_SIZE"),
            ReportSource::Archive("bundle"),
        )
        .unwrap();
        let [clean, gap, half] = &model.run_inclusions[..] else {
            panic!("three runs expected");
        };

        assert!(clean.included_by_default, "{:?}", clean.exclusion_reasons);
        assert_eq!(clean.gpu_energy_evidence, AllocationEvidence::Complete);

        // Every node was observed, with a gap: the run counts, its totals
        // are lower bounds and say so.
        assert_eq!((gap.expected_nodes, gap.observed_nodes), (2, 2));
        assert!(
            gap.coverage_ratio
                .is_some_and(|ratio| (0.95..1.0).contains(&ratio)),
            "{:?}",
            gap.coverage_ratio
        );
        assert!(!gap.supports_allocation_conclusions, "the gap is on record");
        assert_eq!(gap.gpu_energy_evidence, AllocationEvidence::LowerBound);
        assert!(gap.included_by_default, "{:?}", gap.exclusion_reasons);
        assert!(gap.gpu_energy_wh.is_some());
        let energy = model
            .aggregates
            .iter()
            .find(|a| a.metric == "gpu_energy_wh" && a.group_label == "all included runs")
            .unwrap();
        assert_eq!(energy.included_count, 2);
        assert!(
            energy.lower_bound,
            "the aggregate is marked as a lower bound"
        );
        let contrast = model
            .contrasts
            .iter()
            .find(|c| c.metric == "gpu_energy_wh")
            .unwrap();
        assert!(contrast.lower_bound);
        assert!(
            !model
                .contrasts
                .iter()
                .find(|c| c.metric == "wall_seconds")
                .unwrap()
                .lower_bound
        );

        // The tick on which node-02 was silent breaks the fleet power and
        // VRAM traces of the overlay instead of drawing half the fleet as a
        // dip.
        let gap_trace = &model.overlay.runs[1];
        assert_eq!(gap_trace.job_id, "91002");
        for trace in [&gap_trace.gpu_power_w, &gap_trace.vram_used_gib] {
            let drawn: Vec<f64> = trace.iter().flatten().copied().collect();
            assert!(
                drawn.len() >= 2 && drawn.iter().all(|v| *v == drawn[0]),
                "{trace:?}"
            );
            let first = trace.iter().position(Option::is_some).unwrap();
            let last = trace.iter().rposition(Option::is_some).unwrap();
            assert!(trace[first..=last].contains(&None), "{trace:?}");
        }
        assert_eq!(gap_trace.gpu_power_w.iter().flatten().next(), Some(&400.0));

        // One node of two was never observed: left out, and no total stated.
        assert!(!half.included_by_default);
        assert_eq!(half.idle_gpu_evidence, AllocationEvidence::PartialNodeScope);
        assert!(
            half.exclusion_reasons
                .contains(&"only 1 of 2 nodes was observed".to_string()),
            "{:?}",
            half.exclusion_reasons
        );
        assert_eq!(half.idle_gpu_seconds, None);
    }

    #[test]
    fn matrix_helpers_classify_differences_and_label_fields() {
        let inc = [true, true, false];
        assert_eq!(
            row_difference(
                &[Some("a".into()), Some("b".into()), Some("b".into())],
                &inc
            ),
            (true, false)
        );
        assert_eq!(
            row_difference(
                &[Some("a".into()), Some("a".into()), Some("b".into())],
                &inc
            ),
            (false, true)
        );
        assert_eq!(
            row_difference(&[Some("a".into()), None, Some("a".into())], &inc),
            (true, false),
            "a missing value differs from a present one"
        );
        assert_eq!(
            row_difference(&vec![Some("a".into()); 3], &inc),
            (false, false)
        );

        for (section, path, label) in [
            ("host", "host.slurm_version", "Slurm version"),
            ("evidence", "coverage_ratio", "telemetry uptime"),
            ("evidence", "gpu.nodes", "GPU collector nodes observed"),
            ("evidence", "cpu.scope", "CPU collector scope"),
            (
                "evidence",
                "gpu.supports_allocation_conclusions",
                "GPU collector allocation-wide evidence",
            ),
            ("evidence", "odd", "odd"),
            ("outcome", "scheduler.state", "scheduler state"),
            ("config", "services.app.image", "services.app.image"),
            (
                "config",
                "services.vllm-server.environment.TP_SIZE",
                "TP_SIZE",
            ),
            ("metrics", "wall_s", "wall time (s)"),
            ("metrics", "something_new", "something_new"),
            (
                "phases",
                "phases.eval.coverage_ratio",
                "eval · telemetry uptime (ratio)",
            ),
            (
                "phases",
                "phases.(unattributed).gpu_energy_wh",
                "(unattributed) · GPU energy (Wh)",
            ),
        ] {
            assert_eq!(plain_field_label(section, path), label, "{section} {path}");
        }

        let runs = [
            level_run("1", "x", 1.0, true),
            level_run("2", "x", 1.0, true),
            level_run("3", "x", 1.0, false),
        ];
        let selection = [true, true, false];
        let spread = [Some("6.8".to_string()), None, Some("6.9".to_string())];
        assert_eq!(
            summarize_included_values(&spread, &runs, &selection),
            "1 = 6.8 · 2 = —"
        );
        let long = "v".repeat(50);
        let long_row = [Some(long.clone()), Some(long), None];
        let summary = summarize_included_values(&long_row, &runs, &selection);
        assert!(
            summary.starts_with("others = vvvv") && summary.ends_with('…'),
            "{summary}"
        );

        // Roles that do not depend on the counted runs.
        let role = |section: &str, path: &str, factor: Option<&str>| {
            classify_matrix_row(
                &matrix_row(section, path, &[Some("a"), Some("b")]),
                factor,
                &[],
            )
            .0
        };
        assert_eq!(role("config", "tp", Some("tp")), FactorRole::PrimaryFactor);
        assert_eq!(role("metrics", "wall_s", None), FactorRole::MetricOutcome);
        assert_eq!(
            role("outcome", "submitted_at", None),
            FactorRole::ExpectedVariation
        );
        assert_eq!(
            role("outcome", "scheduler_state", None),
            FactorRole::UncontrolledConfounder
        );
        assert_eq!(
            role("provenance", "submitted_script_sha256", None),
            FactorRole::ExpectedVariation
        );
        assert_eq!(
            role("provenance", "git_sha", None),
            FactorRole::UncontrolledConfounder
        );
        assert_eq!(
            role("host", "nodelist", None),
            FactorRole::ExpectedVariation
        );
        assert_eq!(
            role("host", "gpu_models", None),
            FactorRole::UncontrolledConfounder
        );
        assert_eq!(
            role("config", "services.app.image", None),
            FactorRole::UncontrolledConfounder
        );
        // A measurement-quality row follows the tolerance rules.
        assert_eq!(
            role("evidence", "gpu.scope", None),
            FactorRole::UncontrolledConfounder
        );
        assert_eq!(
            classify_matrix_row(
                &matrix_row("evidence", "coverage_ratio", &[Some("1.00"), Some("0.97")]),
                None,
                &[&clean_evidence()],
            )
            .0,
            FactorRole::MeasurementQuality
        );
    }

    #[test]
    fn matrix_paths_under_the_archive_root_are_relabelled() {
        let mut matrix = JobMatrixReport {
            runs: Vec::new(),
            rows: vec![matrix_row(
                "config",
                "services.app.volumes",
                &[Some("/data/run-7/bundle/cache:/cache"), None],
            )],
            phase_summaries: Vec::new(),
            notes: vec!["status unavailable: /data/run-7/bundle/x is missing".to_string()],
            evidence: Vec::new(),
        };
        relabel_matrix_archive_root_paths(&mut matrix, &[Path::new("/data/run-7/bundle")]);
        assert_eq!(
            matrix.rows[0].values,
            [Some("<archive-root>/cache:/cache".to_string()), None]
        );
        assert_eq!(
            matrix.notes,
            ["status unavailable: <archive-root>/x is missing"]
        );
    }

    #[test]
    fn overlay_helpers_order_phases_pick_anchor_and_note_overlaps() {
        let phase = |name: &str, runs: &[usize], duration: f64| SharedPhase {
            name: name.to_string(),
            run_indices: runs.to_vec(),
            mean_duration_s: duration,
        };
        assert_eq!(default_anchor(&[], &[true, true]), "job_start");
        let framing = [phase("boot_to_ready", &[0, 1], 30.0)];
        assert_eq!(
            default_anchor(&framing, &[true, true]),
            "phase:boot_to_ready"
        );
        let mixed = [
            phase("boot_to_ready", &[0, 1], 300.0),
            phase("warmup", &[0, 1], 20.0),
            phase("train", &[0, 1], 20.0),
            phase("eval", &[0], 900.0),
        ];
        assert_eq!(
            default_anchor(&mixed, &[true, true]),
            "phase:warmup",
            "active, shared by every included run, earliest on ties"
        );

        let overlay_run = |id: &str, util: Vec<Option<f64>>| AlignedOverlayRun {
            job_id: id.to_string(),
            included_by_default: true,
            factor_value: None,
            anchor_unix: 0,
            gpu_util_pct: util,
            gpu_power_w: vec![None, None],
            vram_used_gib: vec![Some(1.0), None],
        };
        let notes = overlap_notes(&[
            overlay_run("a", vec![Some(1.0), Some(2.0)]),
            overlay_run("b", vec![Some(1.0), Some(2.0)]),
            overlay_run("c", vec![Some(3.0), Some(2.0)]),
        ]);
        assert_eq!(
            notes,
            ["Runs a and b have identical GPU % traces; their lines overlap."]
        );
        assert_eq!(
            mean_trace(&[&vec![Some(1.0), None], &vec![Some(3.0), None]], 2),
            [Some(2.0), None]
        );
    }

    #[test]
    fn statistical_guardrails_enforce_n3_ci_n2_range_and_unequal_uptime() {
        let energy = &metric_specs()[1];
        // n = 2 -> range only, NEVER ci95.
        let r1 = mk_inc("1", 1.0, 10.0, true);
        let r2 = mk_inc("2", 1.0, 14.0, true);
        let agg2 = compute_metric_aggregate(energy, "all", &[&r1, &r2], 2);
        assert_eq!(agg2.summary_kind, "range_only");
        assert!(agg2.ci95_half_width.is_none());
        assert_eq!(agg2.min, Some(10.0));
        assert_eq!(agg2.max, Some(14.0));
        assert!(!agg2.lower_bound);

        // n = 3 -> exact t(0.975, 2) = 4.302653 95% CI.
        let r3 = mk_inc("3", 1.0, 12.0, true);
        let agg3 = compute_metric_aggregate(energy, "all", &[&r1, &r2, &r3], 4);
        assert_eq!(agg3.summary_kind, "ci95");
        assert_eq!(agg3.included_count, 3);
        assert_eq!(agg3.total_count, 4);
        // s = 2.0, ci95 = 4.302653 * 2.0 / sqrt(3) = 4.968276
        let expected_ci = 4.302_653 * 2.0 / 3.0_f64.sqrt();
        assert!((agg3.ci95_half_width.unwrap() - expected_ci).abs() < 0.001);

        // Telemetry uptime more than 5 percentage points apart on an
        // integrated total -> not comparable.
        let r_partial = mk_inc("4", 0.60, 8.0, true);
        let agg_uneq = compute_metric_aggregate(energy, "all", &[&r1, &r_partial], 2);
        assert!(!agg_uneq.comparable);
        assert_eq!(agg_uneq.summary_kind, "not_comparable");
        assert_eq!(
            agg_uneq.not_comparable_reason.as_deref(),
            Some("not comparable (telemetry uptime differs: 60.0 … 100.0 %)")
        );
        // Exactly 5 points apart is still comparable.
        let r_edge = mk_inc("5", 0.95, 8.0, true);
        assert!(compute_metric_aggregate(energy, "all", &[&r1, &r_edge], 2).comparable);
        // Wall time is no integrated total: uptime does not matter.
        let wall = &metric_specs()[0];
        assert!(compute_metric_aggregate(wall, "all", &[&r1, &r_partial], 2).comparable);

        // A lower-bound total marks the aggregate.
        let bound = RunInclusionStatus {
            gpu_energy_evidence: AllocationEvidence::LowerBound,
            ..mk_inc("6", 0.97, 9.0, true)
        };
        assert!(compute_metric_aggregate(energy, "all", &[&r1, &bound], 2).lower_bound);
        assert!(!compute_metric_aggregate(wall, "all", &[&r1, &bound], 2).lower_bound);

        // Large df asymptotic accuracy check (df = 60 -> ~2.0003).
        assert!((student_t_975(60) - 2.0003).abs() < 0.001);
        assert!(student_t_975(0).is_nan());

        // n = 0 and n = 1 individual_only paths.
        let agg0 = compute_metric_aggregate(energy, "all", &[], 2);
        assert_eq!(agg0.summary_kind, "individual_only");
        assert!(agg0.mean.is_none());

        let agg1 = compute_metric_aggregate(energy, "all", &[&r1], 2);
        assert_eq!(agg1.summary_kind, "individual_only");
        assert_eq!(agg1.mean, Some(10.0));

        // Unknown uptime on an uptime-sensitive metric fails closed when k >= 2.
        let r_unknown = RunInclusionStatus {
            coverage_ratio: None,
            ..mk_inc("7", 1.0, 12.0, true)
        };
        let agg_unknown = compute_metric_aggregate(energy, "all", &[&r1, &r_unknown], 2);
        assert!(!agg_unknown.comparable);
        assert_eq!(agg_unknown.summary_kind, "not_comparable");
        assert!(
            agg_unknown
                .not_comparable_reason
                .as_deref()
                .is_some_and(|r| r.contains("uptime unknown")),
            "{:?}",
            agg_unknown.not_comparable_reason
        );
    }

    #[test]
    fn reject_duplicate_job_ids_blocks_repeated_runs_before_loading() {
        let dupes = ["101", "101", "102", "102", "101"]
            .into_iter()
            .map(String::from)
            .collect::<Vec<_>>();
        let err = reject_duplicate_job_ids(&dupes).unwrap_err();
        assert!(
            err.to_string().contains("duplicate job IDs: 101, 102"),
            "{err}"
        );
        let unique = ["101", "102", "103"]
            .into_iter()
            .map(String::from)
            .collect::<Vec<_>>();
        assert!(reject_duplicate_job_ids(&unique).is_ok());
    }

    #[test]
    fn explicit_factor_rejects_measured_outcome_rows_and_completing_is_excluded() {
        let tmp = tempfile::tempdir().unwrap();
        let mut r1 = FixtureRun::new("92001");
        r1.tp_size = "1".to_string();
        r1.power_w = 200.0;
        let mut r2 = FixtureRun::new("92002");
        r2.tp_size = "2".to_string();
        r2.power_w = 260.0;
        write_tracked_job(tmp.path(), &r1);
        write_tracked_job(tmp.path(), &r2);

        let ids = vec!["92001".to_string(), "92002".to_string()];
        let err = load_comparison_model_from_archive(
            tmp.path(),
            &ids,
            Some("gpu_energy_wh"),
            ReportSource::Archive("bundle"),
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("not an eligible config or resource setting"),
            "{err}"
        );

        // COMPLETING is non-terminal and must be excluded by default.
        let state_path = tmp.path().join(".hpc-compose/92002/state.json");
        let raw = fs::read_to_string(&state_path).unwrap();
        let mut state: serde_json::Value = serde_json::from_str(&raw).unwrap();
        state["job_status"] = serde_json::json!("COMPLETING");
        fs::write(&state_path, serde_json::to_string_pretty(&state).unwrap()).unwrap();
        let model = load_comparison_model_from_archive(
            tmp.path(),
            &ids,
            Some("services.app.environment.TP_SIZE"),
            ReportSource::Archive("bundle"),
        )
        .unwrap();
        assert!(model.run_inclusions[0].included_by_default);
        assert!(!model.run_inclusions[1].included_by_default);
        assert!(
            model.run_inclusions[1]
                .exclusion_reasons
                .iter()
                .any(|r| r.contains("job did not complete (COMPLETING)")),
            "{:?}",
            model.run_inclusions[1].exclusion_reasons
        );
    }

    #[test]
    fn h15_lower_bound_verdict_three_level_confounders_tiny_diff_mixed_n_and_uptime_suppression() {
        // 1. Lower-bound energy never claims "lowers GPU energy" and preserves per-level bounds.
        let mut lb_runs = vec![
            RunInclusionStatus {
                wall_seconds: Some(100.0),
                gpu_energy_wh: Some(50.0),
                gpu_energy_evidence: AllocationEvidence::Complete,
                ..level_run("1", "1", 100.0, true)
            },
            RunInclusionStatus {
                wall_seconds: Some(100.0),
                gpu_energy_wh: Some(52.0),
                gpu_energy_evidence: AllocationEvidence::Complete,
                ..level_run("2", "1", 100.0, true)
            },
            RunInclusionStatus {
                wall_seconds: Some(100.0),
                gpu_energy_wh: Some(48.0),
                gpu_energy_evidence: AllocationEvidence::Complete,
                ..level_run("3", "1", 100.0, true)
            },
            RunInclusionStatus {
                wall_seconds: Some(100.0),
                gpu_energy_wh: Some(30.0),
                gpu_energy_evidence: AllocationEvidence::LowerBound,
                coverage_ratio: Some(0.97),
                ..level_run("4", "2", 100.0, true)
            },
            RunInclusionStatus {
                wall_seconds: Some(100.0),
                gpu_energy_wh: Some(31.0),
                gpu_energy_evidence: AllocationEvidence::LowerBound,
                coverage_ratio: Some(0.97),
                ..level_run("5", "2", 100.0, true)
            },
            RunInclusionStatus {
                wall_seconds: Some(100.0),
                gpu_energy_wh: Some(29.0),
                gpu_energy_evidence: AllocationEvidence::LowerBound,
                coverage_ratio: Some(0.97),
                ..level_run("6", "2", 100.0, true)
            },
        ];
        let analysis = analyze(TP, &lb_runs, &[]);
        let energy_c = analysis
            .contrasts
            .iter()
            .find(|c| c.metric == "gpu_energy_wh")
            .unwrap();
        assert!(energy_c.lower_bound);
        assert!(!energy_c.base_lower_bound);
        assert!(energy_c.treat_lower_bound);
        assert!(
            describe_contrast(energy_c).starts_with("GPU energy: 50.00 → ≥ 30.00 Wh"),
            "{}",
            describe_contrast(energy_c)
        );
        assert!(
            analysis.verdict.headline.contains("Observed GPU energy is")
                && analysis
                    .verdict
                    .headline
                    .contains("lower-bound telemetry, so total GPU energy cannot be ordered"),
            "{}",
            analysis.verdict.headline
        );
        assert!(!analysis.verdict.headline.contains("lowers GPU energy"));

        // 2. Uptime-sensitive contrasts are suppressed when uptime is incomparable.
        lb_runs[3].coverage_ratio = None;
        let suppressed = analyze(TP, &lb_runs, &[]);
        assert!(
            !suppressed
                .contrasts
                .iter()
                .any(|c| c.metric == "gpu_energy_wh" || c.metric == "idle_gpu_seconds")
        );

        // 3. 3-level comparison: confounder isolated to level 3 does not leak into (1, 2) verdict.
        let three_levels = vec![
            level_run("1", "1", 100.0, true),
            level_run("2", "1", 102.0, true),
            level_run("3", "1", 98.0, true),
            level_run("4", "2", 60.0, true),
            level_run("5", "2", 62.0, true),
            level_run("6", "2", 58.0, true),
            level_run("7", "3", 40.0, true),
            level_run("8", "3", 42.0, true),
            level_run("9", "3", 38.0, true),
        ];
        let rows = vec![
            matrix_row(
                "host",
                "host.gpu_driver",
                &[
                    Some("570"),
                    Some("570"),
                    Some("570"),
                    Some("570"),
                    Some("570"),
                    Some("570"),
                    Some("565"),
                    Some("565"),
                    Some("565"),
                ],
            ),
            matrix_row(
                "host",
                "host.gpu_model",
                &[
                    Some("A100"),
                    Some("A100"),
                    Some("A100"),
                    Some("H100"),
                    Some("H100"),
                    Some("H100"),
                    Some("A100"),
                    Some("A100"),
                    Some("A100"),
                ],
            ),
        ];
        let three_a = analyze(TP, &three_levels, &rows);
        assert_eq!(three_a.verdict.id, "confounded");
        assert!(
            three_a.verdict.headline.contains("GPU model"),
            "{}",
            three_a.verdict.headline
        );
        assert!(
            !three_a.verdict.headline.contains("GPU driver"),
            "level 3 driver confounder leaked into (1, 2): {}",
            three_a.verdict.headline
        );

        // 4. Tiny negative significant diff (-0.04%) never says "raises ... by 0.0 %".
        let tiny_neg = vec![
            level_run("1", "1", 1000.0, true),
            level_run("2", "1", 1000.0, true),
            level_run("3", "1", 1000.0, true),
            level_run("4", "2", 999.6, true),
            level_run("5", "2", 999.6, true),
            level_run("6", "2", 999.6, true),
        ];
        let tiny_a = analyze(TP, &tiny_neg, &[]);
        assert!(
            tiny_a
                .verdict
                .headline
                .contains("lowers wall time by < 0.1 %"),
            "{}",
            tiny_a.verdict.headline
        );

        // 5. Mixed sample-count prose: 3v3 wall time (no diff) + 1v1 GPU util never prints
        //    "add ." or "95 % CI includes zero" for a single-pair metric.
        let mut mixed = vec![
            level_run("1", "1", 100.0, true),
            level_run("2", "1", 120.0, true),
            level_run("3", "1", 80.0, true),
            level_run("4", "2", 101.0, true),
            level_run("5", "2", 121.0, true),
            level_run("6", "2", 79.0, true),
        ];
        for (idx, run) in mixed.iter_mut().enumerate() {
            run.gpu_energy_wh = None;
            if idx != 0 && idx != 3 {
                run.gpu_util_mean_pct = None;
            }
        }
        let mixed_a = analyze(TP, &mixed, &[]);
        assert_eq!(mixed_a.verdict.id, "no_difference");
        assert!(
            !mixed_a.verdict.detail.contains("add ."),
            "{}",
            mixed_a.verdict.detail
        );
        assert!(
            mixed_a
                .verdict
                .detail
                .contains("too few runs for a 95 % CI"),
            "{}",
            mixed_a.verdict.detail
        );
    }

    #[test]
    fn phase_aligned_overlay_excludes_runs_missing_anchor_filters_main_track_and_covers_long_spans()
    {
        let tmp = tempfile::tempdir().unwrap();
        let r1 = FixtureRun::new("93001");
        let r2 = FixtureRun::new("93002");
        write_tracked_job(tmp.path(), &r1);
        write_tracked_job(tmp.path(), &r2);
        let mut m1 = crate::report::series::load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some("93001"),
            "bundle",
            false,
        )
        .unwrap();
        let mut m2 = crate::report::series::load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some("93002"),
            "bundle",
            false,
        )
        .unwrap();

        // Secondary track band with same name must not match `phase:eval`.
        m2.phase_bands.retain(|b| b.name != "eval");
        m2.phase_bands.push(crate::report::series::ReportPhaseBand {
            name: "eval".to_string(),
            track: "background".to_string(),
            start_unix: m2.t0_unix + 10,
            end_unix: m2.t0_unix + 50,
            start_rel_s: 10.0,
            end_rel_s: 50.0,
            expect_idle_gpu: false,
            expect_idle_cpu: false,
            gpu_energy_wh: None,
            duration_seconds: 40.0,
            overrun: false,
        });
        assert!(resolve_anchor_unix(&m1, "phase:eval").is_some());
        assert_eq!(resolve_anchor_unix(&m2, "phase:eval"), None);

        // Long run > 20,000 s spans full duration without truncating at 20,000 s.
        m1.t_end_unix = m1.t0_unix + 40_000;
        let r3 = FixtureRun::new("93003");
        write_tracked_job(tmp.path(), &r3);
        let m3 = crate::report::series::load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some("93003"),
            "bundle",
            false,
        )
        .unwrap();
        // `m1` and `m3` are included and share `phase:eval`, while `m2` (not
        // included) lacks main-track `eval`: `m2` must be excluded from
        // `overlay.runs` and listed in `missing_anchor_job_ids`.
        let inc1 = level_run("93001", "1", 40_000.0, true);
        let inc2 = level_run("93002", "2", 60.0, false);
        let inc3 = level_run("93003", "2", 60.0, true);
        let overlay = build_phase_aligned_overlay(
            &[m1, m2, m3],
            &[inc1, inc2, inc3],
            &["1".into(), "2".into()],
        );
        assert_eq!(overlay.anchor_label, "phase:eval");
        assert_eq!(overlay.missing_anchor_job_ids, ["93002"]);
        assert_eq!(overlay.runs.len(), 2);
        assert!(
            overlay.grid_rel_s.last().copied().unwrap_or(0.0) >= 39_900.0,
            "overlay truncated at {:?}",
            overlay.grid_rel_s.last()
        );
    }
}
