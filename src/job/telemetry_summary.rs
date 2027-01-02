//! Deterministic, timestamp-delta-integrated run-level telemetry rollups.
//!
//! Shared lower rollup layer consumed by both `job::stats` (`stats --summary`)
//! and `job::diff` (measured columns in `diff --jobs --format csv`). Depends
//! strictly on lower `job` modules (`model`, `record`, `runtime_state`,
//! `sampler_protocol`, `telemetry`) so `stats` and `diff` remain independent
//! top-level consumers.

mod coverage;
mod energy_idle;
mod gpu_table;
mod rollup;
mod types;

use std::path::Path;

use crate::time_util::parse_rfc3339_utc_unix;

use super::model::SubmissionRecord;
use super::runtime_state::ServiceRuntimeStateFile;
use super::sampler_protocol::RecordedTelemetry;
use super::telemetry::HostFacts;

use self::coverage::integrate_coverage;
pub(crate) use self::coverage::{
    SAMPLER_STALL_INTERVAL_MULTIPLIER, coverage_event_credited_seconds,
    coverage_event_observed_fraction, credited_stretch_f64, time_weighted_quantile,
};
pub(super) use self::coverage::{
    TelemetryView, credited_sample_pair, gpu_node_coverage_gaps, has_interior_gap,
    node_sample_timestamps_from_gpu_rows,
};
pub(super) use self::energy_idle::observed_gpu_utilization_device_seconds;
use self::energy_idle::{
    GpuEnergyRollup, IdleGpuRollup, compute_gpu_energy_parsed, compute_idle_gpu_seconds_parsed,
};
use self::gpu_table::ParsedGpuTable;
pub(crate) use self::gpu_table::is_mig_slice_row;
use self::rollup::{
    aggregate_cpu_ticks, classify_allocation_evidence_with_gaps_parsed, derive_phase_timings,
    last_telemetry_timestamp_unix, resolve_attempt_disclosure, summarize_cpu_utilization,
};
pub(super) use self::rollup::{all_services_ready_at, readiness_never_completed};
pub use self::types::{
    AllocationEvidence, DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT, RunTelemetrySummary,
    UtilizationSummary, allocation_totals_evidence,
};
pub(crate) use self::types::{
    MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO, MIN_COMPARABLE_SAMPLE_COUNT, format_coverage_ratio,
    is_undersampled_for_energy, primary_collector_sample_count, undersampled_comparison_reason,
};
pub(super) use self::types::{RunRollup, coverage_ratio};

/// Formats a telemetry uptime percentage (`0.0..=100.0`) rounded **down**
/// (floor) to one decimal place, capping at `99.9` whenever any unobserved
/// duration (`unobserved_seconds > 0.0`) exists so a run with known gaps is
/// never displayed as `100.0%`.
#[must_use]
pub fn format_uptime_pct_floor(pct: f64, unobserved_seconds: f64) -> f64 {
    if !pct.is_finite() {
        return 0.0;
    }
    let clamped = pct.clamp(0.0, 100.0);
    let floored = ((clamped * 10.0) + 1e-9).floor() / 10.0;
    if (unobserved_seconds > 0.0 || clamped < 100.0) && floored >= 100.0 {
        99.9
    } else {
        floored
    }
}

pub(super) fn summarize_observations(
    record: &SubmissionRecord,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    host_facts: Option<&HostFacts>,
    scheduler_bounds: (Option<u64>, Option<u64>),
    archive_boundary: Option<&Path>,
    view: &TelemetryView<'_>,
    observed_until: Option<u64>,
) -> RunRollup {
    let samples = view.samples;
    let window = view.window;
    let RecordedTelemetry {
        meta,
        gpu_rows,
        cpu_rows,
        coverage_events,
        ..
    } = samples;
    let parsed_jsonl_lines = match window {
        None => gpu_rows.len() + cpu_rows.len() + coverage_events.len(),
        Some((w_start, w_end)) => {
            coverage_events
                .iter()
                .filter(|e| e.ts >= w_start && e.ts <= w_end)
                .count()
                + gpu_rows
                    .iter()
                    .filter(|r| {
                        parse_rfc3339_utc_unix(&r.sampled_at)
                            .is_some_and(|ts| ts >= w_start && ts <= w_end)
                    })
                    .count()
                + cpu_rows
                    .iter()
                    .filter(|r| {
                        r.sampled_at
                            .as_deref()
                            .and_then(parse_rfc3339_utc_unix)
                            .is_some_and(|ts| ts >= w_start && ts <= w_end)
                    })
                    .count()
        }
    };
    let skipped_jsonl_lines = samples.skipped();
    let sampler_interval_seconds = meta.as_ref().map(|meta| meta.interval_seconds);

    // Single-pass parsed & string-interned GPU sample table:
    // parses RFC 3339 timestamps and metrics ONCE and interns repeated node/UUID
    // strings to u32 IDs instead of allocating nested `BTreeMap<(String, String), BTreeMap<u64, f64>>`.
    let parsed_gpu = ParsedGpuTable::from_rows(gpu_rows);
    let (gpu_series, peak_gpu_memory_mib, peak_fleet_gpu_memory_mib) =
        parsed_gpu.aggregate_gpu_ticks(window);
    let cpu_series = aggregate_cpu_ticks(cpu_rows);

    let (queue_wait_seconds, time_to_ready_seconds, execution_span, job_end_unix) =
        derive_phase_timings(
            record,
            runtime_state,
            host_facts,
            scheduler_bounds,
            coverage_events,
            &gpu_series,
            &cpu_series,
        );
    // A snapshot taken during execution has an observation cutoff, not a
    // known terminal tail. Never infer completion from an individual service.
    let execution_span = match (job_end_unix, observed_until, runtime_state) {
        (None, Some(end), Some(state)) => state
            .services
            .iter()
            .filter_map(|s| s.started_at)
            .min()
            .or(state.job_started_at)
            .filter(|&start| start < end)
            .map(|start| (start, end))
            .or(execution_span),
        _ => execution_span,
    };
    let wall_seconds = match (execution_span, window) {
        (Some((started, finished)), None) => Some(finished.saturating_sub(started)),
        (Some((started, finished)), Some((w_start, w_end))) => {
            clip_interval(started, finished, Some((w_start, w_end))).map(|(lo, hi)| hi - lo)
        }
        (None, _) => None,
    };

    let has_any_evidence = meta.is_some()
        || !coverage_events.is_empty()
        || !gpu_rows.is_empty()
        || !cpu_rows.is_empty()
        || skipped_jsonl_lines > 0
        || queue_wait_seconds.is_some()
        || time_to_ready_seconds.is_some()
        || wall_seconds.is_some();
    if !has_any_evidence {
        return RunRollup::default();
    }

    let last_observed_ts = last_telemetry_timestamp_unix(
        coverage_events,
        &gpu_series,
        &cpu_series,
        meta.as_ref(),
        window,
    );
    let (unobserved_tail_seconds, unobserved_tail_known) = match (job_end_unix, window) {
        (Some(end_ts), Some((w_start, w_end))) if w_end < end_ts || w_start >= end_ts => {
            (None, false)
        }
        (Some(end_ts), win) => {
            let effective_end = match win {
                Some((_, w_end)) => end_ts.min(w_end),
                None => end_ts,
            };
            match last_observed_ts {
                Some(last_ts) => {
                    let tail = (effective_end > last_ts).then(|| effective_end - last_ts);
                    (tail, true)
                }
                None => (None, false),
            }
        }
        (None, _) => (None, false),
    };
    let (summarized_attempt, total_attempts, attempt_scope) =
        match resolve_attempt_disclosure(record, runtime_state, archive_boundary) {
            Some((k, n)) => (Some(k), Some(n), Some(format!("attempt {k} of {n} only"))),
            None => (None, None, None),
        };

    let (observed_seconds, uncovered_seconds, legacy_samples_stalled) =
        integrate_coverage(view, &gpu_series, &cpu_series, wall_seconds);
    let cpu_util_pct = summarize_cpu_utilization(cpu_rows, window);
    let gpu_util_pct = summarize_series(&gpu_series, sampler_interval_seconds, window);
    let IdleGpuRollup {
        idle_gpu_seconds,
        idle_gpu_basis,
        idle_samples_stalled,
        ..
    } = compute_idle_gpu_seconds_parsed(
        &parsed_gpu,
        coverage_events,
        DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        sampler_interval_seconds,
        window,
    );
    let GpuEnergyRollup {
        gpu_energy_joules,
        gpu_energy_wh,
        gpu_power_mean_w,
        gpu_power_paired_wall_seconds,
        gpu_energy_basis,
        power_samples_stalled,
    } = compute_gpu_energy_parsed(
        &parsed_gpu,
        coverage_events,
        sampler_interval_seconds,
        window,
    );
    let allocation_evidence = classify_allocation_evidence_with_gaps_parsed(
        coverage_events,
        &parsed_gpu,
        sampler_interval_seconds,
        idle_samples_stalled || power_samples_stalled || legacy_samples_stalled,
        (uncovered_seconds, unobserved_tail_seconds),
        window,
    );

    let summary = Some(RunTelemetrySummary {
        observed_seconds,
        uncovered_seconds,
        coverage_ratio: coverage_ratio(observed_seconds, uncovered_seconds),
        allocation_evidence,
        cpu_util_pct,
        gpu_util_pct,
        peak_gpu_memory_mib,
        peak_fleet_gpu_memory_mib,
        idle_gpu_seconds,
        idle_gpu_threshold_pct: DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        idle_gpu_basis,
        gpu_energy_joules,
        gpu_energy_wh,
        gpu_power_mean_w,
        gpu_power_paired_wall_seconds,
        gpu_energy_basis,
        queue_wait_seconds,
        time_to_ready_seconds,
        wall_seconds,
        parsed_jsonl_lines,
        skipped_jsonl_lines,
        unobserved_tail_seconds,
        unobserved_tail_known,
        summarized_attempt,
        total_attempts,
        attempt_scope,
    });
    RunRollup {
        summary,
        execution_span,
    }
}

fn clip_interval(start: u64, end: u64, window: Option<(u64, u64)>) -> Option<(u64, u64)> {
    if end <= start {
        return None;
    }
    match window {
        Some((w_start, w_end)) => {
            let lo = start.max(w_start);
            let hi = end.min(w_end);
            (hi > lo).then_some((lo, hi))
        }
        None => Some((start, end)),
    }
}

fn summarize_series(
    series: &[(u64, f64)],
    sampler_interval_seconds: Option<u64>,
    window: Option<(u64, u64)>,
) -> Option<UtilizationSummary> {
    if series.is_empty() {
        return None;
    }
    let mut in_window_values: Vec<f64> = series
        .iter()
        .filter(|&&(ts, _)| window.is_none_or(|(w_start, w_end)| ts >= w_start && ts <= w_end))
        .map(|&(_, v)| v)
        .collect();

    let mut weighted: Vec<(f64, f64)> = Vec::with_capacity(series.len().saturating_sub(1));
    let mut total_weight = 0.0;
    for pair in series.windows(2) {
        let stretch = pair[1].0.saturating_sub(pair[0].0);
        if stretch == 0 {
            continue;
        }
        let credited = coverage_event_credited_seconds(stretch, sampler_interval_seconds);
        let credited_end = pair[0].0.saturating_add(credited);
        if let Some((lo, hi)) = clip_interval(pair[0].0, credited_end, window) {
            let dt = (hi - lo) as f64;
            weighted.push((pair[0].1, dt));
            total_weight += dt;
        }
    }

    if in_window_values.is_empty() && weighted.is_empty() {
        return None;
    }
    // A window statistic is time-weighted: a window that no sampling
    // interval reaches into (a telemetry gap, or a lone reading on its
    // boundary) observed nothing and has no utilization, not the value of
    // the reading that happens to sit on its edge.
    if window.is_some() && total_weight <= 0.0 {
        return None;
    }

    let mut min = in_window_values
        .iter()
        .copied()
        .fold(f64::INFINITY, f64::min);
    let mut max = in_window_values
        .iter()
        .copied()
        .fold(f64::NEG_INFINITY, f64::max);
    for &(val, _) in &weighted {
        min = min.min(val);
        max = max.max(val);
    }
    let sample_count = if in_window_values.is_empty() {
        weighted.len()
    } else {
        in_window_values.len()
    };

    if sample_count == 1 && total_weight <= 0.0 {
        let v = round2(in_window_values[0]);
        return Some(UtilizationSummary {
            min: Some(v),
            mean: Some(v),
            p95: Some(v),
            max: Some(v),
            sample_count: 1,
        });
    }

    let (mean, p95) = if total_weight > 0.0 {
        let mean = weighted.iter().map(|(v, w)| v * w).sum::<f64>() / total_weight;
        let p95_val = time_weighted_quantile(&weighted, 0.95).unwrap_or(max);
        (mean, p95_val)
    } else {
        let mean = in_window_values.iter().sum::<f64>() / in_window_values.len() as f64;
        in_window_values.sort_by(f64::total_cmp);
        let idx = ((in_window_values.len() as f64 * 0.95).ceil() as usize)
            .saturating_sub(1)
            .min(in_window_values.len() - 1);
        (mean, in_window_values[idx])
    };

    Some(UtilizationSummary {
        min: Some(round2(min)),
        mean: Some(round2(mean)),
        p95: Some(round2(p95)),
        max: Some(round2(max)),
        sample_count,
    })
}

pub(super) fn round2(value: f64) -> f64 {
    let rounded = (value * 100.0).round() / 100.0;
    if rounded == 0.0 { 0.0 } else { rounded }
}

pub(super) fn round4(value: f64) -> f64 {
    let rounded = (value * 10_000.0).round() / 10_000.0;
    if rounded == 0.0 { 0.0 } else { rounded }
}

#[cfg(test)]
mod tests;
