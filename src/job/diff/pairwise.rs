//! Pairwise job-to-job comparison report builder and runtime/telemetry metric diffing.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::job::app_metrics::load_app_metrics_for_record;
use crate::job::measurement::MeasuredRun;
use crate::job::model::SubmissionRecord;
use crate::job::runtime_state::RuntimeStateRead;
use crate::job::scheduler::SchedulerOptions;
use crate::job::status::build_status_snapshot_from_observation;
use crate::job::telemetry_summary::{
    AllocationEvidence, allocation_totals_evidence, round2, round4,
};

use super::sections::{
    RunView, append_redaction_and_script_notes, collect_wrap_confounders, config_changes,
    host_rows, into_pairwise_changes, outcome_rows, provenance_rows, resource_changes,
};
use super::{
    DIFF_UPTIME_SPREAD_TOLERANCE, JobDiffMetricChange, JobDiffReport, batch_scheduler_probes,
    diff_side, measured_coverage, non_comparable_workloads_warning, parse_config_snapshot,
    sampling_comparison_note_for_gpu_runs,
};

/// Builds a compact diff report for two tracked jobs.
pub fn build_job_diff_report(
    left: &SubmissionRecord,
    right: &SubmissionRecord,
    options: &SchedulerOptions,
) -> JobDiffReport {
    build_job_diff_report_with_archive_mode(left, right, options, false)
}

/// Builds a compact diff report for two tracked jobs, optionally using
/// read-only `--archive-root` fallback semantics.
pub fn build_job_diff_report_with_archive_mode(
    left: &SubmissionRecord,
    right: &SubmissionRecord,
    options: &SchedulerOptions,
    archive_mode: bool,
) -> JobDiffReport {
    let mut notes = Vec::new();
    // One squeue + (when needed) one sacct for both jobs instead of a probe pair
    // per side; archive replay never contacts the live scheduler.
    let probes = if archive_mode {
        BTreeMap::new()
    } else {
        batch_scheduler_probes(&[left, right], options)
    };
    let left_boundary = archive_mode.then_some(left.submit_dir.as_path());
    let right_boundary = archive_mode.then_some(right.submit_dir.as_path());
    let left_measured = MeasuredRun::load(left, archive_mode, left_boundary, false, None);
    let right_measured = MeasuredRun::load(right, archive_mode, right_boundary, false, None);
    let load_status = |record: &SubmissionRecord, measured: &MeasuredRun| {
        build_status_snapshot_from_observation(
            record.clone(),
            options,
            probes.get(&record.job_id).cloned(),
            &measured.observation,
            &measured.samples,
        )
    };
    let left_status = match load_status(left, &left_measured) {
        Ok(snapshot) => Some(snapshot),
        Err(err) => {
            notes.push(format!("status unavailable for job {}: {err}", left.job_id));
            None
        }
    };
    let right_status = match load_status(right, &right_measured) {
        Ok(snapshot) => Some(snapshot),
        Err(err) => {
            notes.push(format!(
                "status unavailable for job {}: {err}",
                right.job_id
            ));
            None
        }
    };
    let left_side = diff_side(left, left_status.as_ref());
    let right_side = diff_side(right, right_status.as_ref());
    let left_config = parse_config_snapshot(left, &mut notes);
    let right_config = parse_config_snapshot(right, &mut notes);

    let views = [
        RunView {
            record: left,
            side: &left_side,
            config: left_config.as_ref(),
            host_facts: left_measured.host_facts.as_ref(),
        },
        RunView {
            record: right,
            side: &right_side,
            config: right_config.as_ref(),
            host_facts: right_measured.host_facts.as_ref(),
        },
    ];

    let outcome_changes = into_pairwise_changes(outcome_rows(&views));
    let resource_changes = match (left_config.as_ref(), right_config.as_ref()) {
        (Some(left_config), Some(right_config)) => resource_changes(left_config, right_config),
        _ => Vec::new(),
    };
    let config_changes = match (left_config.as_ref(), right_config.as_ref()) {
        (Some(left_config), Some(right_config)) => config_changes(left_config, right_config),
        _ => Vec::new(),
    };

    let provenance_changes = into_pairwise_changes(provenance_rows(&[left, right]));
    if provenance_changes
        .iter()
        .any(|change| change.path == "provenance.git.sha")
    {
        notes.push("jobs were built from different commits".to_string());
    }
    let wrap_confounders = collect_wrap_confounders(
        provenance_changes.iter().map(|c| c.path.as_str()),
        config_changes.iter().map(|c| c.path.as_str()),
    );
    if !wrap_confounders.is_empty() {
        notes.push(format!(
            "profiler confounder detected across compared runs ({})",
            wrap_confounders.join(", ")
        ));
    }
    let host_changes = into_pairwise_changes(host_rows(&views, &mut notes));
    let metric_changes = build_pairwise_metric_changes(
        &PairwiseRunSide {
            record: left,
            run: &left_measured,
            boundary: left_boundary,
        },
        &PairwiseRunSide {
            record: right,
            run: &right_measured,
            boundary: right_boundary,
        },
        &mut notes,
    );

    if let Some(warning) =
        non_comparable_workloads_warning(&[left_config.as_ref(), right_config.as_ref()])
    {
        notes.push(warning);
    }

    let has_fingerprint_changes = config_changes
        .iter()
        .any(|change| change.path.starts_with("redacted_fingerprints."));
    append_redaction_and_script_notes(
        &views,
        !config_changes.is_empty(),
        !resource_changes.is_empty(),
        has_fingerprint_changes,
        false,
        &mut notes,
    );

    JobDiffReport {
        left: left_side,
        right: right_side,
        outcome_changes,
        provenance_changes,
        host_changes,
        resource_changes,
        config_changes,
        metric_changes,
        notes,
    }
}

struct PairwiseRunSide<'a> {
    record: &'a SubmissionRecord,
    run: &'a MeasuredRun,
    boundary: Option<&'a Path>,
}

struct MetricComparisonSpec<'a> {
    metric: &'a str,
    label: &'a str,
    unit: Option<&'a str>,
    app_reported: bool,
    left_val: Option<f64>,
    right_val: Option<f64>,
    left_lower_bound: bool,
    right_lower_bound: bool,
    not_comparable_reason: Option<String>,
    decimals: usize,
}

fn push_metric_change(out: &mut Vec<JobDiffMetricChange>, spec: MetricComparisonSpec<'_>) {
    if spec.left_val.is_none() && spec.right_val.is_none() {
        return;
    }
    let round = |v: f64| {
        if spec.decimals >= 4 {
            round4(v)
        } else {
            round2(v)
        }
    };
    let l = spec.left_val.map(round);
    let r = spec.right_val.map(round);
    let is_pct = spec.unit == Some("%");
    let (delta, delta_pct) = match (l, r, spec.not_comparable_reason.as_ref()) {
        (Some(lv), Some(rv), None) => {
            let d = round(rv - lv);
            let dp = (!is_pct && lv.abs() > 1e-12).then(|| round2((rv - lv) / lv.abs() * 100.0));
            (Some(d), dp)
        }
        _ => (None, None),
    };
    out.push(JobDiffMetricChange {
        metric: spec.metric.to_string(),
        label: spec.label.to_string(),
        unit: spec.unit.map(str::to_string),
        app_reported: spec.app_reported,
        left: l,
        right: r,
        left_lower_bound: spec.left_lower_bound,
        right_lower_bound: spec.right_lower_bound,
        delta,
        delta_pct,
        not_comparable_reason: spec.not_comparable_reason,
    });
}

fn build_pairwise_metric_changes(
    left: &PairwiseRunSide<'_>,
    right: &PairwiseRunSide<'_>,
    notes: &mut Vec<String>,
) -> Vec<JobDiffMetricChange> {
    let mut out = Vec::new();
    let left_cov = measured_coverage(left.run);
    let right_cov = measured_coverage(right.run);
    let left_gpu_covers = left_cov
        .collectors
        .iter()
        .find(|c| c.collector == "gpu")
        .is_none_or(|c| {
            c.coverage
                .supports_allocation_conclusions(left_cov.expected_nodes)
        });
    let right_gpu_covers = right_cov
        .collectors
        .iter()
        .find(|c| c.collector == "gpu")
        .is_none_or(|c| {
            c.coverage
                .supports_allocation_conclusions(right_cov.expected_nodes)
        });
    let left_summary = left.run.summary.as_ref();
    let right_summary = right.run.summary.as_ref();
    let (left_energy_ev, left_idle_ev) = allocation_totals_evidence(left_summary, left_gpu_covers);
    let (right_energy_ev, right_idle_ev) =
        allocation_totals_evidence(right_summary, right_gpu_covers);

    let sampling_mismatch_reason = sampling_comparison_note_for_gpu_runs([
        (
            left_summary,
            left_cov.sample_count,
            left_cov.interval_seconds,
            left_summary.and_then(|s| s.wall_seconds),
        ),
        (
            right_summary,
            right_cov.sample_count,
            right_cov.interval_seconds,
            right_summary.and_then(|s| s.wall_seconds),
        ),
    ])
    .inspect(|msg| notes.push(msg.clone()));
    let uptime_mismatch_reason = match (
        left_summary.and_then(|s| s.coverage_ratio),
        right_summary.and_then(|s| s.coverage_ratio),
    ) {
        (Some(a), Some(b)) if (a - b).abs() > DIFF_UPTIME_SPREAD_TOLERANCE + f64::EPSILON => {
            Some(format!(
                "telemetry uptime differs beyond 5 pp ({:.1}% vs {:.1}%)",
                a * 100.0,
                b * 100.0
            ))
        }
        _ => None,
    };

    let wall_of = |side: &PairwiseRunSide<'_>| -> Option<f64> {
        side.run
            .summary
            .as_ref()
            .and_then(|s| s.wall_seconds)
            .or_else(|| match &side.run.observation.state {
                RuntimeStateRead::Readable { state, .. } => {
                    let start = state.job_started_at.unwrap_or(side.record.submitted_at);
                    state.job_finished_at.map(|end| end.saturating_sub(start))
                }
                _ => None,
            })
            .map(|s| s as f64)
    };
    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "wall_seconds",
            label: "wall time",
            unit: Some("s"),
            app_reported: false,
            left_val: wall_of(left),
            right_val: wall_of(right),
            left_lower_bound: false,
            right_lower_bound: false,
            not_comparable_reason: None,
            decimals: 2,
        },
    );
    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "time_to_ready_seconds",
            label: "time to ready",
            unit: Some("s"),
            app_reported: false,
            left_val: left_summary
                .and_then(|s| s.time_to_ready_seconds)
                .map(|v| v as f64),
            right_val: right_summary
                .and_then(|s| s.time_to_ready_seconds)
                .map(|v| v as f64),
            left_lower_bound: false,
            right_lower_bound: false,
            not_comparable_reason: None,
            decimals: 2,
        },
    );

    let integrated_reason = sampling_mismatch_reason
        .clone()
        .or_else(|| uptime_mismatch_reason.clone());
    let left_energy = left_summary
        .and_then(|s| s.gpu_energy_wh)
        .filter(|_| left_energy_ev != AllocationEvidence::PartialNodeScope);
    let right_energy = right_summary
        .and_then(|s| s.gpu_energy_wh)
        .filter(|_| right_energy_ev != AllocationEvidence::PartialNodeScope);
    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "gpu_energy_wh",
            label: "GPU energy",
            unit: Some("Wh"),
            app_reported: false,
            left_val: left_energy,
            right_val: right_energy,
            left_lower_bound: left_energy.is_some()
                && left_energy_ev == AllocationEvidence::LowerBound,
            right_lower_bound: right_energy.is_some()
                && right_energy_ev == AllocationEvidence::LowerBound,
            not_comparable_reason: integrated_reason.clone(),
            decimals: 4,
        },
    );

    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "gpu_util_mean_pct",
            label: "GPU utilization",
            unit: Some("%"),
            app_reported: false,
            left_val: left_summary
                .and_then(|s| s.gpu_util_pct.as_ref())
                .and_then(|u| u.mean),
            right_val: right_summary
                .and_then(|s| s.gpu_util_pct.as_ref())
                .and_then(|u| u.mean),
            left_lower_bound: false,
            right_lower_bound: false,
            not_comparable_reason: sampling_mismatch_reason,
            decimals: 2,
        },
    );

    let left_idle = left_summary
        .and_then(|s| s.idle_gpu_seconds)
        .filter(|_| left_idle_ev != AllocationEvidence::PartialNodeScope);
    let right_idle = right_summary
        .and_then(|s| s.idle_gpu_seconds)
        .filter(|_| right_idle_ev != AllocationEvidence::PartialNodeScope);
    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "idle_gpu_seconds",
            label: "idle GPU time",
            unit: Some("GPU-s"),
            app_reported: false,
            left_val: left_idle,
            right_val: right_idle,
            left_lower_bound: left_idle.is_some() && left_idle_ev == AllocationEvidence::LowerBound,
            right_lower_bound: right_idle.is_some()
                && right_idle_ev == AllocationEvidence::LowerBound,
            not_comparable_reason: integrated_reason,
            decimals: 2,
        },
    );

    push_metric_change(
        &mut out,
        MetricComparisonSpec {
            metric: "peak_gpu_memory_mib",
            label: "peak VRAM",
            unit: Some("MiB"),
            app_reported: false,
            left_val: left_summary
                .and_then(|s| s.peak_gpu_memory_mib)
                .map(|v| v as f64),
            right_val: right_summary
                .and_then(|s| s.peak_gpu_memory_mib)
                .map(|v| v as f64),
            left_lower_bound: false,
            right_lower_bound: false,
            not_comparable_reason: None,
            decimals: 2,
        },
    );

    let load_app = |side: &PairwiseRunSide<'_>| {
        let t0 = match &side.run.observation.state {
            RuntimeStateRead::Readable { state, .. } => {
                state.job_started_at.unwrap_or(side.record.submitted_at)
            }
            _ => side.record.submitted_at,
        };
        let span = side
            .run
            .summary
            .as_ref()
            .and_then(|s| s.wall_seconds)
            .unwrap_or(0) as f64;
        let mut map: BTreeMap<String, (f64, Option<String>)> = BTreeMap::new();
        for series in load_app_metrics_for_record(side.record, t0, span, None, side.boundary) {
            map.insert(series.name, (series.last, series.unit));
        }
        map
    };
    let left_app = load_app(left);
    let right_app = load_app(right);
    let app_names: BTreeSet<&str> = left_app
        .keys()
        .chain(right_app.keys())
        .map(String::as_str)
        .collect();
    for name in app_names {
        let l = left_app.get(name);
        let r = right_app.get(name);
        let unit = r
            .and_then(|(_, u)| u.as_deref())
            .or_else(|| l.and_then(|(_, u)| u.as_deref()));
        let metric_key = format!("app.{name}");
        push_metric_change(
            &mut out,
            MetricComparisonSpec {
                metric: &metric_key,
                label: name,
                unit,
                app_reported: true,
                left_val: l.map(|(v, _)| *v),
                right_val: r.map(|(v, _)| *v),
                left_lower_bound: false,
                right_lower_bound: false,
                not_comparable_reason: None,
                decimals: 4,
            },
        );
    }

    out
}
