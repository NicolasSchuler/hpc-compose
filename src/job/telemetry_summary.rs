//! Deterministic, timestamp-delta-integrated run-level telemetry rollups.
//!
//! Shared lower rollup layer consumed by both `job::stats` (`stats --summary`)
//! and `job::diff` (measured columns in `diff --jobs --format csv`). Depends
//! strictly on lower `job` modules (`analytics`, `model`, `record`,
//! `runtime_state`, `sampler_protocol`, `telemetry`) so `stats` and `diff`
//! remain independent top-level consumers.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::spec::MetricsCollector;
use crate::time_util::parse_rfc3339_utc_unix;
use crate::tracked_paths;

use super::model::SubmissionRecord;
use super::record::{path_within_boundary, runtime_job_root_for_record};
use super::runtime_state::ServiceRuntimeStateFile;
use super::sampler_protocol::{
    CpuSampleRow, GpuDeviceSampleRow, MigCoveredParents, RecordedTelemetry, SamplerMetaFile,
};
use super::telemetry::{
    CollectorCoverageScope, CoverageEvent, HostFacts, coverage_event_is_incomplete,
};

/// Default GPU utilization threshold (percent) at or below which an observed
/// interval counts toward `idle_gpu_seconds`.
pub const DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT: f64 = 5.0;

/// Minimum distinct telemetry samples required before energy, utilization, and
/// idle-GPU comparisons are considered comparable (`<= 10` samples is too few).
pub(crate) const MIN_COMPARABLE_SAMPLE_COUNT: usize = 11;

/// Maximum ratio of sampler interval to wall time (`dt / wall`) allowed before
/// a run is considered too coarsely sampled for energy and idle-time comparisons.
pub(crate) const MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO: f64 = 0.15;

/// Returns `true` when a run has too few telemetry samples or too coarse a
/// sampling interval relative to its wall time for energy and idle-time
/// comparisons.
#[must_use]
pub(crate) fn is_undersampled_for_energy(
    sample_count: usize,
    interval_seconds: u64,
    wall_seconds: Option<u64>,
) -> bool {
    sample_count < MIN_COMPARABLE_SAMPLE_COUNT
        || wall_seconds.filter(|&w| w > 0).is_some_and(|w| {
            (interval_seconds as f64 / w as f64) >= MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO
        })
}

/// Returns `true` when optional run measurement evidence `(sample_count,
/// interval_seconds, wall_seconds)` indicates too few samples or too coarse a
/// sampling interval relative to wall time for energy and idle-time comparisons.
#[must_use]
fn evidence_is_undersampled(
    sample_count: Option<usize>,
    interval_seconds: Option<u64>,
    wall_seconds: Option<u64>,
) -> bool {
    let low_samples = sample_count.is_some_and(|n| n < MIN_COMPARABLE_SAMPLE_COUNT);
    let coarse_ratio = interval_seconds
        .zip(wall_seconds)
        .is_some_and(|(dt, wall)| {
            wall > 0 && (dt as f64 / wall as f64) >= MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO
        });
    low_samples || coarse_ratio
}

/// Formats the standard non-comparable reason when any run in `runs`
/// (`(sample_count, interval_seconds, wall_seconds)`) is undersampled, or
/// `None` when every run has adequate sampling.
#[must_use]
pub(crate) fn undersampled_comparison_reason(
    runs: impl IntoIterator<Item = (Option<usize>, Option<u64>, Option<u64>)>,
) -> Option<String> {
    let mut any_undersampled = false;
    let mut min_samples: Option<usize> = None;
    let mut max_dt: Option<u64> = None;
    for (sample_count, interval_seconds, wall_seconds) in runs {
        if !evidence_is_undersampled(sample_count, interval_seconds, wall_seconds) {
            continue;
        }
        any_undersampled = true;
        if let Some(n) = sample_count {
            min_samples = Some(min_samples.map_or(n, |cur| cur.min(n)));
        }
        if let Some(dt) = interval_seconds {
            max_dt = Some(max_dt.map_or(dt, |cur| cur.max(dt)));
        }
    }
    if !any_undersampled {
        return None;
    }
    Some(match (min_samples, max_dt) {
        (Some(n), Some(dt)) => format!(
            "too few telemetry samples ({n} sample{}, every {dt}s): energy and idle time are not comparable",
            if n == 1 { "" } else { "s" }
        ),
        (Some(n), None) => format!(
            "too few telemetry samples ({n} sample{}): energy and idle time are not comparable",
            if n == 1 { "" } else { "s" }
        ),
        (None, Some(dt)) => format!(
            "too few telemetry samples (every {dt}s): energy and idle time are not comparable"
        ),
        (None, None) => {
            "too few telemetry samples: energy and idle time are not comparable".to_string()
        }
    })
}

/// Counts distinct sample timestamps of the primary collector (GPU, else CPU).
///
/// When rows carry non-empty node names (after trimming), counts distinct
/// timestamps per named node and returns the minimum per-node count so
/// staggered multi-node clocks cannot inflate sample density. Falls back to
/// the global distinct timestamp count when node names are absent.
#[must_use]
pub(crate) fn primary_collector_sample_count(
    gpu_rows: &[GpuDeviceSampleRow],
    cpu_rows: &[CpuSampleRow],
) -> usize {
    fn count_rows<'a>(rows: impl Iterator<Item = (Option<&'a str>, Option<u64>)>) -> usize {
        let mut by_node: BTreeMap<&str, BTreeSet<u64>> = BTreeMap::new();
        let mut global: BTreeSet<u64> = BTreeSet::new();
        for (node, ts) in rows {
            let Some(ts) = ts else {
                continue;
            };
            global.insert(ts);
            if let Some(trimmed) = node.map(str::trim).filter(|s| !s.is_empty()) {
                by_node.entry(trimmed).or_default().insert(ts);
            }
        }
        if by_node.is_empty() {
            global.len()
        } else {
            by_node.values().map(BTreeSet::len).min().unwrap_or(0)
        }
    }

    let gpu_count = count_rows(
        gpu_rows
            .iter()
            .map(|row| (row.node.as_deref(), parse_rfc3339_utc_unix(&row.sampled_at))),
    );
    if gpu_count > 0 {
        return gpu_count;
    }
    count_rows(cpu_rows.iter().map(|row| {
        (
            row.node.as_deref(),
            row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix),
        )
    }))
}

/// Time-weighted utilization percentiles across observed intervals.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct UtilizationSummary {
    pub min: Option<f64>,
    pub mean: Option<f64>,
    pub p95: Option<f64>,
    pub max: Option<f64>,
    pub sample_count: usize,
}

/// How far run-wide (allocation-wide) conclusions such as idle GPU time and
/// energy are supported by the recorded telemetry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AllocationEvidence {
    /// Every expected node was observed for the whole run.
    Complete,
    /// Every expected node was observed, but some intervals are missing, so
    /// integrated totals are lower bounds.
    LowerBound,
    /// The telemetry never covered the whole allocation, so allocation-wide
    /// totals are not supported.
    PartialNodeScope,
}

/// Keep the measured node-time fraction intact for comparison thresholds.
/// Only presentation code should round the resulting percentage.
pub(super) fn coverage_ratio(observed: f64, uncovered: f64) -> Option<f64> {
    let total = observed + uncovered;
    (total > 0.0).then(|| (observed / total).clamp(0.0, 1.0))
}

/// Preserve the existing two-decimal matrix and CSV spelling when exact.
/// Otherwise retain enough digits to recover the measured ratio.
pub(crate) fn format_coverage_ratio(ratio: f64) -> String {
    if round2(ratio) == ratio {
        format!("{ratio:.2}")
    } else {
        ratio.to_string()
    }
}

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

/// Evidence class of the two allocation-wide totals of a run: the GPU energy
/// total and the idle GPU time total, in this order. Every surface that
/// states these totals (the `stats` text, the HTML report, the `watch`
/// screen) takes the class from here, so all of them state the same one.
///
/// A summary built from per-tick coverage events names the class itself. A
/// summary without one (no coverage events were recorded), and a run without
/// a summary, keep the older reading: both totals are lower bounds when
/// telemetry has gaps or the GPU collector did not cover the allocation
/// (`gpu_covers_allocation` is false), and in that second case the idle GPU
/// time is not stated as a total at all.
#[must_use]
pub fn allocation_totals_evidence(
    summary: Option<&RunTelemetrySummary>,
    gpu_covers_allocation: bool,
) -> (AllocationEvidence, AllocationEvidence) {
    if let Some(class) = summary.and_then(|summary| summary.allocation_evidence) {
        return (class, class);
    }
    let has_gaps = summary.is_some_and(|summary| {
        summary.uncovered_seconds > 0.0 || summary.coverage_ratio.is_some_and(|ratio| ratio < 0.999)
    });
    let bound = if has_gaps || !gpu_covers_allocation {
        AllocationEvidence::LowerBound
    } else {
        AllocationEvidence::Complete
    };
    let idle_gpu = if gpu_covers_allocation {
        bound
    } else {
        AllocationEvidence::PartialNodeScope
    };
    (bound, idle_gpu)
}

/// Deterministic run-level telemetry and phase-timing rollup.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct RunTelemetrySummary {
    pub observed_seconds: f64,
    pub uncovered_seconds: f64,
    pub coverage_ratio: Option<f64>,
    /// How far allocation-wide totals (idle GPU time, energy) are supported by
    /// the recorded coverage; absent when no per-tick coverage events exist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allocation_evidence: Option<AllocationEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_util_pct: Option<UtilizationSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<UtilizationSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_gpu_memory_mib: Option<u64>,
    /// Peak summed GPU memory across all active devices in a single sampling tick (MiB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_fleet_gpu_memory_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_seconds: Option<f64>,
    pub idle_gpu_threshold_pct: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_basis: Option<String>,
    /// Time-integrated physical-GPU energy across covered sampling intervals (joules).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_joules: Option<f64>,
    /// Time-integrated physical-GPU energy across covered sampling intervals (watt-hours).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_wh: Option<f64>,
    /// Time-weighted mean per-device physical GPU power draw across covered intervals (watts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_power_mean_w: Option<f64>,
    /// Wall-clock seconds covered by the paired power intervals integrated for
    /// `gpu_energy_joules` and `gpu_power_mean_w` (union across active devices).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_power_paired_wall_seconds: Option<f64>,
    /// Methodology and device/interval basis for `gpu_energy_joules` / `gpu_energy_wh`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_basis: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_wait_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_to_ready_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_seconds: Option<u64>,
    /// Total valid JSONL rows parsed across `gpu.jsonl`, `cpu.jsonl`, and `coverage.jsonl`.
    #[serde(default)]
    pub parsed_jsonl_lines: usize,
    /// Total malformed non-empty JSONL lines skipped instead of silently ignored.
    #[serde(default)]
    pub skipped_jsonl_lines: usize,
    /// Post-sampler teardown interval (seconds) between the last observed telemetry
    /// sample and final job completion (`collect_artifacts` / `stage_out_paths`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unobserved_tail_seconds: Option<u64>,
    /// Whether the job end and the last telemetry sample were both known, so
    /// an absent `unobserved_tail_seconds` means "no tail" rather than "not
    /// known". Not part of the serialized summary.
    #[serde(skip)]
    pub unobserved_tail_known: bool,
    /// 1-based attempt ordinal summarized when a job was requeued (`total_attempts > 1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summarized_attempt: Option<u32>,
    /// Total number of observed attempts when a job was requeued (`> 1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_attempts: Option<u32>,
    /// Human-readable attempt disclosure (`"attempt k of n only"`) when metrics
    /// cover only the latest requeue attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_scope: Option<String>,
}

impl RunTelemetrySummary {
    /// Device-seconds integrated for `gpu_energy_joules` and `gpu_power_mean_w`
    /// (`joules / mean_watts`), which can differ from `observed_seconds` when
    /// sample pairs straddling an interior gap are excluded from trapezoidal
    /// integration (`ANA-12`).
    #[must_use]
    pub fn gpu_energy_integrated_seconds(&self) -> Option<f64> {
        let joules = self
            .gpu_energy_joules
            .filter(|v| v.is_finite() && *v > 0.0)?;
        let mean_w = self
            .gpu_power_mean_w
            .filter(|v| v.is_finite() && *v > 0.0)?;
        Some(round2(joules / mean_w))
    }

    /// Plain note explaining when `gpu_power_mean_w` was averaged over fewer
    /// wall-clock seconds than `observed_seconds` (for example, because a
    /// sample pair straddling an interior outage gap was excluded from
    /// trapezoidal energy integration, `ANA-12`). Compares wall-seconds against
    /// wall-seconds so gapless multi-GPU runs never emit false notes and gapped
    /// multi-GPU runs never mask gaps by comparing GPU-seconds to wall-seconds.
    #[must_use]
    pub fn power_denominator_note(&self) -> Option<String> {
        let paired_wall = self
            .gpu_power_paired_wall_seconds
            .filter(|v| v.is_finite() && *v > 0.0)?;
        let observed = self.observed_seconds;
        if observed <= 0.0 || (observed - paired_wall).abs() < 1.0 {
            return None;
        }
        if paired_wall < observed {
            Some(format!(
                "mean power is averaged over {:.0}s of paired power intervals ({:.0}s total observed; intervals crossing an interior gap are excluded from trapezoidal integration)",
                paired_wall, observed
            ))
        } else {
            None
        }
    }
}

#[derive(Default)]
pub(super) struct RunRollup {
    pub(super) summary: Option<RunTelemetrySummary>,
    /// Unclipped bounds used for both Rust and browser integration.
    pub(super) execution_span: Option<(u64, u64)>,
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

    // Single-pass parsed & string-interned GPU sample table (`PERF-08`):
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

fn subtract_outage_intervals(start: u64, end: u64, outages: &[(u64, u64)]) -> Vec<(u64, u64)> {
    if end <= start {
        return Vec::new();
    }
    let mut clipped: Vec<(u64, u64)> = outages
        .iter()
        .filter_map(|&(a, b)| {
            let lo = a.max(start);
            let hi = b.min(end);
            (hi > lo).then_some((lo, hi))
        })
        .collect();
    if clipped.is_empty() {
        return vec![(start, end)];
    }
    clipped.sort_unstable();
    let mut covered = Vec::new();
    let mut cursor = start;
    for (out_start, out_end) in clipped {
        if out_start > cursor {
            covered.push((cursor, out_start));
        }
        cursor = cursor.max(out_end);
    }
    if cursor < end {
        covered.push((cursor, end));
    }
    covered
}

#[cfg(test)]
fn classify_allocation_evidence(
    coverage_events: &[CoverageEvent],
    gpu_rows: &[GpuDeviceSampleRow],
    sampler_interval_seconds: Option<u64>,
    device_samples_stalled: bool,
) -> Option<AllocationEvidence> {
    let parsed = ParsedGpuTable::from_rows(gpu_rows);
    classify_allocation_evidence_with_gaps_parsed(
        coverage_events,
        &parsed,
        sampler_interval_seconds,
        device_samples_stalled,
        (0.0, None),
        None,
    )
}

/// Classifies [`AllocationEvidence`] from the per-tick coverage events,
/// unobserved leading/trailing gaps, and the nodes the GPU rows name. Returns
/// `Some(AllocationEvidence::LowerBound)` without coverage events when device
/// samples experienced a stall, or `None` otherwise.
fn classify_allocation_evidence_with_gaps_parsed(
    coverage_events: &[CoverageEvent],
    parsed_gpu: &ParsedGpuTable<'_>,
    sampler_interval_seconds: Option<u64>,
    device_samples_stalled: bool,
    gaps: (f64, Option<u64>),
    window: Option<(u64, u64)>,
) -> Option<AllocationEvidence> {
    let (uncovered_seconds, unobserved_tail_seconds) = gaps;
    let mut full_events_by_collector: BTreeMap<&str, Vec<&CoverageEvent>> = BTreeMap::new();
    for event in coverage_events {
        full_events_by_collector
            .entry(event.collector.as_str())
            .or_default()
            .push(event);
    }
    for events in full_events_by_collector.values_mut() {
        events.sort_by_key(|event| event.ts);
    }
    let mut events_by_collector = full_events_by_collector.clone();
    if let Some((w_start, w_end)) = window {
        for events in events_by_collector.values_mut() {
            let mut active = Vec::new();
            for (idx, &event) in events.iter().enumerate() {
                let in_win = event.ts >= w_start && event.ts <= w_end;
                let governs_win = events
                    .get(idx + 1)
                    .is_some_and(|next| clip_interval(event.ts, next.ts, window).is_some());
                if in_win || governs_win {
                    active.push(event);
                }
            }
            *events = active;
        }
        events_by_collector.retain(|_, events| !events.is_empty());
    }
    let observed_a_node =
        |events: &Vec<&CoverageEvent>| events.iter().any(|event| event.observed_nodes > 0);
    if events_by_collector.values().any(observed_a_node) {
        events_by_collector.retain(|_, events| observed_a_node(events));
    }
    let Some((&deciding_collector, events)) = events_by_collector
        .get_key_value(MetricsCollector::Gpu.as_str())
        .or_else(|| {
            events_by_collector
                .iter()
                .max_by_key(|(_, events)| events.len())
        })
    else {
        return device_samples_stalled.then_some(AllocationEvidence::LowerBound);
    };
    let expected_nodes = events
        .iter()
        .map(|event| event.expected_nodes)
        .max()
        .unwrap_or(0)
        .max(1);
    let whole_allocation_observed = events.iter().any(|event| {
        event.observed_nodes >= expected_nodes
            && (expected_nodes == 1 || event.scope == CollectorCoverageScope::Allocation)
    });
    let (has_gpu_rows, named_gpu_node_count) = match window {
        None => {
            let mut named = BTreeSet::new();
            for row in &parsed_gpu.rows {
                if !parsed_gpu.interner.resolve(row.node).trim().is_empty() {
                    named.insert(row.node);
                }
            }
            (!parsed_gpu.rows.is_empty(), named.len())
        }
        Some((w_start, w_end)) => {
            let mut by_dev: BTreeMap<(u32, u32), Vec<(u64, u32)>> = BTreeMap::new();
            for row in &parsed_gpu.rows {
                if let Some(ts) = row.ts {
                    by_dev
                        .entry((row.node, row.device))
                        .or_default()
                        .push((ts, row.node));
                }
            }
            let mut kept_any = false;
            let mut named = BTreeSet::new();
            for mut rows in by_dev.into_values() {
                rows.sort_by_key(|(ts, _)| *ts);
                for (idx, &(ts, node_id)) in rows.iter().enumerate() {
                    let in_win = ts >= w_start && ts <= w_end;
                    let governs_win = rows
                        .get(idx + 1)
                        .is_some_and(|&(next_ts, _)| clip_interval(ts, next_ts, window).is_some());
                    if in_win || governs_win {
                        kept_any = true;
                        if !parsed_gpu.interner.resolve(node_id).trim().is_empty() {
                            named.insert(node_id);
                        }
                    }
                }
            }
            (kept_any, named.len())
        }
    };
    let gpu_rows_miss_a_node =
        has_gpu_rows && named_gpu_node_count.max(1) < expected_nodes as usize;
    let partial_node_scope = !whole_allocation_observed || gpu_rows_miss_a_node;
    let full_deciding_events = full_events_by_collector
        .get(deciding_collector)
        .map_or(events.as_slice(), Vec::as_slice);
    let events_stalled = full_deciding_events.windows(2).any(|pair| {
        let (credited_end, stalled) =
            credited_sample_pair(pair[0].ts, pair[1].ts, sampler_interval_seconds);
        stalled && clip_interval(credited_end, pair[1].ts, window).is_some()
    });
    let jitter_seconds = sampler_interval_seconds.filter(|&i| i > 0).unwrap_or(0);
    let has_unobserved_run_gap = unobserved_tail_seconds.is_some_and(|tail| tail > jitter_seconds)
        || uncovered_seconds > jitter_seconds as f64 + 1e-9;
    Some(if partial_node_scope {
        AllocationEvidence::PartialNodeScope
    } else if events_stalled
        || device_samples_stalled
        || has_unobserved_run_gap
        || events
            .iter()
            .any(|event| coverage_event_is_incomplete(event))
    {
        AllocationEvidence::LowerBound
    } else {
        AllocationEvidence::Complete
    })
}

fn last_telemetry_timestamp_unix(
    coverage_events: &[CoverageEvent],
    gpu_series: &[(u64, f64)],
    cpu_series: &[(u64, f64)],
    meta: Option<&SamplerMetaFile>,
    window: Option<(u64, u64)>,
) -> Option<u64> {
    let in_window = |ts: u64| window.is_none_or(|(w_start, w_end)| ts >= w_start && ts <= w_end);
    let meta_ts = meta.into_iter().flat_map(|m| {
        m.collectors
            .iter()
            .filter_map(|c| c.last_sampled_at.as_deref())
            .filter_map(parse_rfc3339_utc_unix)
    });
    coverage_events
        .iter()
        .map(|e| e.ts)
        .chain(gpu_series.iter().map(|(ts, _)| *ts))
        .chain(cpu_series.iter().map(|(ts, _)| *ts))
        .chain(meta_ts)
        .filter(|&ts| in_window(ts))
        .max()
}

fn resolve_attempt_disclosure(
    record: &SubmissionRecord,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    archive_boundary: Option<&Path>,
) -> Option<(u32, u32)> {
    let job_root = runtime_job_root_for_record(record);
    let attempts_dir = tracked_paths::attempts_dir(&job_root);
    let mut nums = Vec::new();
    if attempts_dir.is_dir()
        && path_within_boundary(&attempts_dir, archive_boundary)
        && let Ok(entries) = fs::read_dir(&attempts_dir)
    {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir()
                && path_within_boundary(&path, archive_boundary)
                && let Some(num) = entry
                    .file_name()
                    .to_str()
                    .and_then(|name| name.parse::<u32>().ok())
            {
                nums.push(num);
            }
        }
        nums.sort_unstable();
        nums.dedup();
    }

    let state_attempt = runtime_state.and_then(|state| state.attempt);
    let is_resume = runtime_state.and_then(|state| state.is_resume) == Some(true);

    if nums.len() >= 2 {
        let latest = *nums.last()?;
        return if nums[0] == 0 {
            let k = latest.saturating_add(1);
            let n = k.max(nums.len() as u32);
            (n > 1).then_some((k, n))
        } else {
            let n = latest.max(nums.len() as u32);
            (n > 1).then_some((latest, n))
        };
    }

    if let Some(&idx) = nums.first() {
        if idx == 0 {
            return None;
        }
        if is_resume {
            let k = idx.saturating_add(1);
            return Some((k, k));
        }
        if idx >= 2 {
            return Some((idx, idx));
        }
        return None;
    }

    if is_resume
        && let Some(att) = state_attempt
        && att >= 1
    {
        let k = att.saturating_add(1);
        return Some((k, k));
    }
    if let Some(att) = state_attempt
        && att >= 2
    {
        return Some((att, att));
    }
    None
}

/// Whether a GPU sample row describes a MIG slice rather than a physical GPU.
pub(crate) fn is_mig_slice_row(row: &GpuDeviceSampleRow) -> bool {
    row.is_mig()
}

fn aggregate_cpu_ticks(rows: &[CpuSampleRow]) -> Vec<(u64, f64)> {
    let mut by_ts: BTreeMap<u64, Vec<f64>> = BTreeMap::new();
    for row in rows {
        let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
            continue;
        };
        if let Some(util) = row.cpu_util_pct
            && util.is_finite()
        {
            by_ts.entry(ts).or_default().push(util);
        }
    }
    by_ts
        .into_iter()
        .filter_map(|(ts, values)| {
            if values.is_empty() {
                None
            } else {
                let mean = values.iter().sum::<f64>() / values.len() as f64;
                Some((ts, mean))
            }
        })
        .collect()
}

type DerivedPhaseTimings = (Option<u64>, Option<u64>, Option<(u64, u64)>, Option<u64>);

/// True when a service that declares a readiness probe never reported ready:
/// it failed, was blocked or never started before its probe passed, so the
/// run never reached the moment every service was ready.
pub(super) fn readiness_never_completed(state: &ServiceRuntimeStateFile) -> bool {
    state
        .services
        .iter()
        .any(|service| service.readiness_configured == Some(true) && service.ready_at.is_none())
}

/// The moment every service that declares a readiness probe had reported
/// ready: the latest `ready_at`. `None` while (or because) one of them never
/// reported ready, so a failed or blocked startup is never stated as "ready
/// after" the services that did come up. A service whose state does not say
/// whether it declares a probe counts by its `ready_at` alone.
pub(super) fn all_services_ready_at(state: &ServiceRuntimeStateFile) -> Option<u64> {
    if readiness_never_completed(state) {
        return None;
    }
    state.services.iter().filter_map(|s| s.ready_at).max()
}

fn derive_phase_timings(
    record: &SubmissionRecord,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    host_facts: Option<&HostFacts>,
    scheduler_bounds: (Option<u64>, Option<u64>),
    coverage_events: &[CoverageEvent],
    gpu_series: &[(u64, f64)],
    cpu_series: &[(u64, f64)],
) -> DerivedPhaseTimings {
    let (scheduler_start_unix, scheduler_end_unix) = scheduler_bounds;
    let min_started = runtime_state
        .and_then(|state| state.services.iter().filter_map(|s| s.started_at).min())
        .or(scheduler_start_unix);
    let alloc_start = scheduler_start_unix
        .or_else(|| host_facts.and_then(|facts| facts.captured_at_unix))
        .or(min_started);
    let max_ready = runtime_state.and_then(all_services_ready_at);
    let max_service_finished = runtime_state.and_then(|state| {
        let all_finished =
            !state.services.is_empty() && state.services.iter().all(|s| s.finished_at.is_some());
        if all_finished {
            state.services.iter().filter_map(|s| s.finished_at).max()
        } else {
            None
        }
    });
    let job_end_unix = [
        runtime_state.and_then(|state| state.job_finished_at),
        max_service_finished,
        scheduler_end_unix,
    ]
    .into_iter()
    .flatten()
    .max();

    let queue_wait_seconds = alloc_start.and_then(|started| {
        if record.submitted_at > 0 {
            started.checked_sub(record.submitted_at)
        } else {
            None
        }
    });
    let time_to_ready_seconds = match (min_started, max_ready) {
        (Some(started), Some(ready)) => Some(ready.saturating_sub(started)),
        _ => None,
    };
    let execution_span = match (min_started, job_end_unix) {
        (Some(started), Some(finished)) => Some((started, finished)),
        _ => telemetry_span_bounds(coverage_events, gpu_series, cpu_series),
    };

    (
        queue_wait_seconds,
        time_to_ready_seconds,
        execution_span,
        job_end_unix,
    )
}

fn telemetry_span_bounds(
    coverage_events: &[CoverageEvent],
    gpu_series: &[(u64, f64)],
    cpu_series: &[(u64, f64)],
) -> Option<(u64, u64)> {
    let mut min_ts: Option<u64> = None;
    let mut max_ts: Option<u64> = None;
    for ts in coverage_events
        .iter()
        .map(|e| e.ts)
        .chain(gpu_series.iter().map(|(ts, _)| *ts))
        .chain(cpu_series.iter().map(|(ts, _)| *ts))
    {
        min_ts = Some(min_ts.map_or(ts, |curr| curr.min(ts)));
        max_ts = Some(max_ts.map_or(ts, |curr| curr.max(ts)));
    }
    match (min_ts, max_ts) {
        (Some(lo), Some(hi)) if hi > lo => Some((lo, hi)),
        _ => None,
    }
}

/// Multiplier above the nominal sampler interval at which a gap between two
/// consecutive readings is treated as a sampler stall (`dt > 2 × interval`).
pub(crate) const SAMPLER_STALL_INTERVAL_MULTIPLIER: f64 = 2.0;

/// Seconds of the stretch between two consecutive readings of one source that
/// the earlier reading accounts for: two coverage events of one collector, or
/// two samples of one device.
///
/// A reading speaks for one sampler interval. When the sampler stalls and the
/// next reading arrives more than two intervals later, only the first
/// interval is credited to the earlier reading; the rest of the stretch was
/// not observed by anyone. This is the one stall rule and the one threshold of
/// the job layer: telemetry uptime, GPU energy, idle GPU time, the
/// allocation-evidence class and the per-phase integrals all decide through
/// it. The two-interval threshold is the one the sampling summary uses for a
/// missed stretch, so ordinary tick jitter changes nothing. Without a sampler
/// interval (no `meta.json`) the whole stretch is credited.
pub(crate) fn coverage_event_credited_seconds(
    stretch_seconds: u64,
    sampler_interval_seconds: Option<u64>,
) -> u64 {
    match sampler_interval_seconds {
        Some(interval) if interval > 0 && stretch_seconds > interval.saturating_mul(2) => interval,
        _ => stretch_seconds,
    }
}

/// Floating-point counterpart to [`coverage_event_credited_seconds`]: credits
/// `stretch_seconds` in full when within `2 × sampler_interval_seconds`, or
/// caps credited observation time at one `sampler_interval_seconds` when a
/// sampler stall occurred. Non-positive or non-finite stretches yield `0.0`.
#[must_use]
pub(crate) fn credited_stretch_f64(stretch_seconds: f64, sampler_interval_seconds: f64) -> f64 {
    if !stretch_seconds.is_finite() || stretch_seconds <= 0.0 {
        return 0.0;
    }
    if sampler_interval_seconds.is_finite()
        && sampler_interval_seconds > 0.0
        && stretch_seconds > SAMPLER_STALL_INTERVAL_MULTIPLIER * sampler_interval_seconds
    {
        sampler_interval_seconds
    } else {
        stretch_seconds
    }
}

/// Observed node fraction `[0.0, 1.0]` represented by one [`CoverageEvent`]:
/// `1.0` when undegraded and every expected node reported, `0.0` when zero
/// nodes reported or scope is unknown, otherwise `observed / expected`.
#[must_use]
pub(crate) fn coverage_event_observed_fraction(event: &CoverageEvent) -> f64 {
    let expected = event.expected_nodes.max(1) as f64;
    let observed = (event.observed_nodes as f64).min(expected);
    if !event.degraded && observed >= expected {
        1.0
    } else if observed <= 0.0 || event.scope == CollectorCoverageScope::Unknown {
        0.0
    } else {
        (observed / expected).clamp(0.0, 1.0)
    }
}

/// Weighted step-function quantile over `(value, weight)` pairs (`quantile`
/// in `0.0..=1.0`), ignoring non-finite values or non-positive weights.
/// Returns `None` when total positive weight is `<= 0.0`.
#[must_use]
pub(crate) fn time_weighted_quantile(weighted: &[(f64, f64)], quantile: f64) -> Option<f64> {
    let mut pairs: Vec<(f64, f64)> = weighted
        .iter()
        .copied()
        .filter(|&(value, weight)| value.is_finite() && weight.is_finite() && weight > 0.0)
        .collect();
    if pairs.is_empty() {
        return None;
    }
    let total_weight: f64 = pairs.iter().map(|&(_, weight)| weight).sum();
    if !total_weight.is_finite() || total_weight <= 0.0 {
        return None;
    }
    pairs.sort_by(|a, b| a.0.total_cmp(&b.0));
    let target = quantile.clamp(0.0, 1.0) * total_weight;
    let mut acc = 0.0_f64;
    for &(value, weight) in &pairs {
        acc += weight;
        if acc >= target {
            return Some(value);
        }
    }
    pairs.last().map(|&(value, _)| value)
}

/// `(credited_end, stalled)` for two consecutive readings of one source taken
/// at `start` and `end`: the earlier reading accounts for `[start,
/// credited_end]`, and `stalled` says the pair is a stalled stretch
/// ([`coverage_event_credited_seconds`] credited less than the whole of it).
///
/// The integrators hold the earlier reading's value over the credited part of
/// a stalled pair instead of interpolating towards a reading taken after the
/// stall.
pub(super) fn credited_sample_pair(
    start: u64,
    end: u64,
    sampler_interval_seconds: Option<u64>,
) -> (u64, bool) {
    let stretch = end.saturating_sub(start);
    let credited = coverage_event_credited_seconds(stretch, sampler_interval_seconds);
    (start.saturating_add(credited), credited < stretch)
}

/// Whole-history samples plus the analysis interval. Run and phase
/// summaries integrate exactly the same collector, including partial nodes,
/// clipped edges, stalls and windows without any observations.
pub(super) struct TelemetryView<'a> {
    pub(super) samples: &'a RecordedTelemetry,
    pub(super) window: Option<(u64, u64)>,
    selected: Option<SelectedCoverage>,
}

impl<'a> TelemetryView<'a> {
    pub(super) fn new(samples: &'a RecordedTelemetry, window: Option<(u64, u64)>) -> Self {
        let interval = samples.meta.as_ref().map(|meta| meta.interval_seconds);
        let selected = select_coverage(&samples.coverage_events, interval, window);
        Self {
            samples,
            window,
            selected,
        }
    }

    pub(super) fn coverage_windows(&self) -> &[(u64, u64, f64)] {
        self.selected
            .as_ref()
            .map_or(&[], |coverage| coverage.windows.as_slice())
    }
}

struct SelectedCoverage {
    observed: f64,
    uncovered: f64,
    is_gpu: bool,
    windows: Vec<(u64, u64, f64)>,
}

fn select_coverage(
    coverage_events: &[CoverageEvent],
    sampler_interval_seconds: Option<u64>,
    window: Option<(u64, u64)>,
) -> Option<SelectedCoverage> {
    let mut by_collector: BTreeMap<&str, Vec<&CoverageEvent>> = BTreeMap::new();
    for event in coverage_events {
        by_collector
            .entry(event.collector.as_str())
            .or_default()
            .push(event);
    }
    let any_collector_observed = by_collector
        .values()
        .any(|evts| evts.iter().any(|e| e.observed_nodes > 0));
    let mut best: Option<SelectedCoverage> = None;
    for (collector, mut events) in by_collector {
        let collector_observed = events.iter().any(|e| e.observed_nodes > 0);
        // On CPU-only nodes using default collectors `[gpu, slurm, cpu]`,
        // an unavailable GPU collector emits `observed_nodes: 0` ticks.
        // Ignore collectors that never observed any node when another
        // collector did capture real coverage.
        if any_collector_observed && !collector_observed {
            continue;
        }
        events.sort_by_key(|event| event.ts);
        let mut windows = Vec::new();
        let mut observed = 0.0;
        let mut uncovered = 0.0;
        for pair in events.windows(2) {
            let left = pair[0];
            let right = pair[1];
            if right.ts <= left.ts {
                continue;
            }
            let (credited_end, _) =
                credited_sample_pair(left.ts, right.ts, sampler_interval_seconds);
            let frac = coverage_event_observed_fraction(left);
            if let Some((a, b)) = clip_interval(left.ts, credited_end, window) {
                windows.push((a, b, frac));
                let dt = (b - a) as f64;
                observed += dt * frac;
                uncovered += dt * (1.0 - frac);
            }
            // A stalled sampler: nobody observed the rest of the stretch.
            if let Some((a, b)) = clip_interval(credited_end, right.ts, window) {
                windows.push((a, b, 0.0));
                uncovered += (b - a) as f64;
            }
        }
        let is_gpu = MetricsCollector::from_wire_name(collector) == Some(MetricsCollector::Gpu);
        let replace = match best.as_ref() {
            None => true,
            Some(previous) => {
                let (best_obs, best_unc, best_gpu) =
                    (previous.observed, previous.uncovered, previous.is_gpu);
                let best_tot = best_obs + best_unc;
                let cur_tot = observed + uncovered;
                if best_tot > 0.0 && cur_tot <= 0.0 {
                    false
                } else if cur_tot > 0.0 && best_tot <= 0.0 {
                    true
                } else {
                    let best_ratio = if best_tot > 0.0 {
                        best_obs / best_tot
                    } else {
                        1.0
                    };
                    let cur_ratio = if cur_tot > 0.0 {
                        observed / cur_tot
                    } else {
                        1.0
                    };
                    // Prefer the collector that reveals lower coverage (conservative);
                    // break ties by preferring GPU if available, then longer span.
                    cur_ratio < best_ratio - 1e-9
                        || ((cur_ratio - best_ratio).abs() <= 1e-9
                            && ((is_gpu && !best_gpu)
                                || (is_gpu == best_gpu && cur_tot > best_tot)))
                }
            }
        };
        if replace {
            best = Some(SelectedCoverage {
                observed,
                uncovered,
                is_gpu,
                windows,
            });
        }
    }
    best
}

fn integrate_coverage(
    view: &TelemetryView<'_>,
    gpu_series: &[(u64, f64)],
    cpu_series: &[(u64, f64)],
    wall_seconds: Option<u64>,
) -> (f64, f64, bool) {
    let sampler_interval_seconds = view.samples.meta.as_ref().map(|meta| meta.interval_seconds);
    let window = view.window;
    if let Some(coverage) = &view.selected {
        let observed = coverage.observed;
        let mut uncovered = coverage.uncovered;
        if let Some(wall) = wall_seconds {
            let wall_f = wall as f64;
            let accounted = observed + uncovered;
            if wall_f > accounted {
                uncovered += wall_f - accounted;
            }
        }
        return (observed, uncovered, false);
    }

    // Fallback when `coverage.jsonl` is absent (legacy archives): apply the
    // same sampler-stall rule across consecutive sample timestamps and split
    // credited time by `meta.json` coverage ratio.
    let series = if !gpu_series.is_empty() {
        gpu_series
    } else {
        cpu_series
    };
    let mut credited_span = 0.0;
    let mut stalled_span = 0.0;
    let mut legacy_stalled = false;
    for pair in series.windows(2) {
        let start = pair[0].0;
        let end = pair[1].0;
        if end <= start {
            continue;
        }
        let (credited_end, stalled) = credited_sample_pair(start, end, sampler_interval_seconds);
        if let Some((a, b)) = clip_interval(start, credited_end, window) {
            credited_span += (b - a) as f64;
        }
        if stalled && let Some((a, b)) = clip_interval(credited_end, end, window) {
            stalled_span += (b - a) as f64;
            legacy_stalled = true;
        }
    }
    let frac = view
        .samples
        .legacy_coverage_fraction(!gpu_series.is_empty())
        .unwrap_or(if credited_span > 0.0 { 1.0 } else { 0.0 });
    let observed = credited_span * frac;
    let mut uncovered = credited_span * (1.0 - frac) + stalled_span;
    if let Some(wall) = wall_seconds {
        let wall_f = wall as f64;
        let accounted = observed + uncovered;
        if wall_f > accounted {
            uncovered += wall_f - accounted;
        }
    }
    (observed, uncovered, legacy_stalled)
}

/// Summarizes CPU utilization weighting each `/proc/stat` delta sample by the
/// **preceding** interval `[t_{k-1}, t_k]` (preserving the initial `null`
/// baseline timestamp per node so the first measured interval is weighted
/// accurately).
fn summarize_cpu_utilization(
    rows: &[CpuSampleRow],
    window: Option<(u64, u64)>,
) -> Option<UtilizationSummary> {
    let mut by_node: BTreeMap<&str, Vec<(u64, Option<f64>)>> = BTreeMap::new();
    let mut numeric_values = Vec::new();
    for row in rows {
        let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
            continue;
        };
        let util = row.cpu_util_pct.filter(|v| v.is_finite());
        let in_window = window.is_none_or(|(w_start, w_end)| ts >= w_start && ts <= w_end);
        if in_window && let Some(val) = util {
            numeric_values.push(val);
        }
        by_node
            .entry(row.node.as_deref().unwrap_or(""))
            .or_default()
            .push((ts, util));
    }

    let mut weighted: Vec<(f64, f64)> = Vec::new();
    let mut total_weight = 0.0;
    for samples in by_node.values_mut() {
        samples.sort_by_key(|(ts, _)| *ts);
        for pair in samples.windows(2) {
            if let Some((lo, hi)) = clip_interval(pair[0].0, pair[1].0, window)
                && let Some(util) = pair[1].1
            {
                let dt = (hi - lo) as f64;
                weighted.push((util, dt));
                total_weight += dt;
            }
        }
    }

    if numeric_values.is_empty() && weighted.is_empty() {
        return None;
    }

    let mut min = numeric_values.iter().copied().fold(f64::INFINITY, f64::min);
    let mut max = numeric_values
        .iter()
        .copied()
        .fold(f64::NEG_INFINITY, f64::max);
    for &(val, _) in &weighted {
        min = min.min(val);
        max = max.max(val);
    }
    let sample_count = if numeric_values.is_empty() {
        weighted.len()
    } else {
        numeric_values.len()
    };

    let (mean, p95) = if total_weight > 0.0 {
        let mean = weighted.iter().map(|(v, w)| v * w).sum::<f64>() / total_weight;
        let p95_val = time_weighted_quantile(&weighted, 0.95).unwrap_or(max);
        (mean, p95_val)
    } else {
        let mean = numeric_values.iter().sum::<f64>() / numeric_values.len() as f64;
        numeric_values.sort_by(f64::total_cmp);
        let idx = ((numeric_values.len() as f64 * 0.95).ceil() as usize)
            .saturating_sub(1)
            .min(numeric_values.len() - 1);
        (mean, numeric_values[idx])
    };

    Some(UtilizationSummary {
        min: Some(round2(min)),
        mean: Some(round2(mean)),
        p95: Some(round2(p95)),
        max: Some(round2(max)),
        sample_count,
    })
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

pub(super) fn node_sample_timestamps_from_gpu_rows(
    gpu_rows: &[GpuDeviceSampleRow],
) -> BTreeMap<String, BTreeSet<u64>> {
    let mut by_node: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    for row in gpu_rows {
        if let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) {
            let node = row.node.clone().unwrap_or_default();
            by_node.entry(node).or_default().insert(ts);
        }
    }
    by_node
}

fn node_observed_near(timestamps: Option<&BTreeSet<u64>>, target_ts: u64) -> bool {
    let Some(set) = timestamps else {
        return false;
    };
    let lo = target_ts.saturating_sub(2);
    let hi = target_ts.saturating_add(2);
    set.range(lo..=hi).next().is_some()
}

/// Returns `(outage_intervals, unobserved_degraded_ticks)` for `node`.
///
/// Full-allocation outages (`observed_nodes == 0` or `scope == Unknown`) apply
/// to every node. Partial/degraded ticks (such as `batch_node` fallback when
/// multi-node fanout fails) are treated as unobserved gaps for any node that did
/// not emit a sample near that tick, breaking integration across the gap.
pub(super) fn gpu_node_coverage_gaps(
    node: &str,
    node_timestamps: &BTreeMap<String, BTreeSet<u64>>,
    coverage_events: &[CoverageEvent],
) -> (Vec<(u64, u64)>, Vec<u64>) {
    let mut events: Vec<&CoverageEvent> = coverage_events
        .iter()
        .filter(|e| e.collector_kind() == Some(MetricsCollector::Gpu))
        .collect();
    events.sort_by_key(|e| e.ts);
    let observed = node_timestamps.get(node);
    let mut outages = Vec::new();
    let mut unobserved_ticks = Vec::new();
    for event in &events {
        let is_full_outage =
            event.observed_nodes == 0 || event.scope == CollectorCoverageScope::Unknown;
        let is_partial_for_node = (event.scope == CollectorCoverageScope::BatchNode
            || event.degraded
            || (event.expected_nodes > 1 && event.observed_nodes < event.expected_nodes))
            && !node_observed_near(observed, event.ts);
        if is_full_outage || is_partial_for_node {
            unobserved_ticks.push(event.ts);
        }
    }
    for pair in events.windows(2) {
        let left = pair[0];
        let right = pair[1];
        if right.ts <= left.ts {
            continue;
        }
        let is_full_outage =
            left.observed_nodes == 0 || left.scope == CollectorCoverageScope::Unknown;
        let is_partial_for_node = (left.scope == CollectorCoverageScope::BatchNode
            || left.degraded
            || (left.expected_nodes > 1 && left.observed_nodes < left.expected_nodes))
            && !node_observed_near(observed, left.ts);
        if is_full_outage || is_partial_for_node {
            outages.push((left.ts, right.ts));
        }
    }
    (outages, unobserved_ticks)
}

/// Borrowed string interner for compact GPU rollup tables (`PERF-08`).
#[derive(Default)]
struct StrInterner<'a> {
    to_id: BTreeMap<&'a str, u32>,
    strings: Vec<&'a str>,
}

impl<'a> StrInterner<'a> {
    fn intern(&mut self, value: &'a str) -> u32 {
        if let Some(&id) = self.to_id.get(value) {
            return id;
        }
        let id = self.strings.len() as u32;
        self.strings.push(value);
        self.to_id.insert(value, id);
        id
    }

    fn resolve(&self, id: u32) -> &'a str {
        self.strings[id as usize]
    }
}

struct CompactGpuRow {
    ts: Option<u64>,
    node: u32,
    device: u32,
    is_mig: bool,
    skip_util: bool,
    skip_mem: bool,
    util: Option<f64>,
    mem_mib: Option<u64>,
    power_w: Option<f64>,
}

/// Single-pass parsed & string-interned GPU sample table shared by all
/// `summarize_observations` rollups, delegating MIG deduplication to
/// [`MigCoveredParents`].
struct ParsedGpuTable<'a> {
    interner: StrInterner<'a>,
    rows: Vec<CompactGpuRow>,
    node_timestamps: BTreeMap<u32, Vec<u64>>,
}

impl<'a> ParsedGpuTable<'a> {
    fn from_rows(gpu_rows: &'a [GpuDeviceSampleRow]) -> Self {
        let covered = MigCoveredParents::from_rows(gpu_rows);
        let mut interner = StrInterner::default();
        let mut rows = Vec::with_capacity(gpu_rows.len());
        let mut node_timestamps: BTreeMap<u32, Vec<u64>> = BTreeMap::new();

        for row in gpu_rows {
            let ts = parse_rfc3339_utc_unix(&row.sampled_at);
            let node_str = row.node.as_deref().unwrap_or("");
            let node = interner.intern(node_str);
            let uuid_str = row.uuid.as_deref().filter(|s| !s.trim().is_empty());
            let dev_str = uuid_str
                .or_else(|| row.index.as_deref().filter(|s| !s.trim().is_empty()))
                .unwrap_or("0");
            let device = interner.intern(dev_str);
            let is_mig = is_mig_slice_row(row);
            let skip_util = covered.covers_utilization(row);
            let skip_mem = covered.covers_memory_used(row);
            let util = row.utilization_gpu_reading().non_negative();
            let mem_mib = row.memory_used_mib_reading().as_u64_rounded();
            let power_w = row.power_draw_w_reading().non_negative();

            if let Some(ts) = ts {
                node_timestamps.entry(node).or_default().push(ts);
            }

            rows.push(CompactGpuRow {
                ts,
                node,
                device,
                is_mig,
                skip_util,
                skip_mem,
                util,
                mem_mib,
                power_w,
            });
        }

        for stamps in node_timestamps.values_mut() {
            stamps.sort_unstable();
            stamps.dedup();
        }

        Self {
            interner,
            rows,
            node_timestamps,
        }
    }

    fn aggregate_gpu_ticks(
        &self,
        window: Option<(u64, u64)>,
    ) -> (Vec<(u64, f64)>, Option<u64>, Option<u64>) {
        let mut by_ts: BTreeMap<u64, (f64, usize)> = BTreeMap::new();
        let mut mem_by_ts: BTreeMap<u64, BTreeMap<(u32, u32), u64>> = BTreeMap::new();
        let mut peak_mem: Option<u64> = None;
        for row in &self.rows {
            let mem_in_window = match window {
                None => true,
                Some((w_start, w_end)) => row.ts.is_some_and(|ts| ts >= w_start && ts <= w_end),
            };
            if mem_in_window
                && !row.skip_mem
                && let Some(mem) = row.mem_mib
            {
                peak_mem = Some(peak_mem.map_or(mem, |curr| curr.max(mem)));
                if let Some(ts) = row.ts {
                    mem_by_ts
                        .entry(ts)
                        .or_default()
                        .insert((row.node, row.device), mem);
                }
            }
            let Some(ts) = row.ts else {
                continue;
            };
            if !row.skip_util
                && let Some(util) = row.util
            {
                let entry = by_ts.entry(ts).or_insert((0.0, 0));
                entry.0 += util;
                entry.1 += 1;
            }
        }
        let peak_fleet_mem = mem_by_ts
            .values()
            .map(|devs| devs.values().copied().fold(0_u64, u64::saturating_add))
            .max();
        let series = by_ts
            .into_iter()
            .filter(|&(_, (_, count))| count > 0)
            .map(|(ts, (sum, count))| (ts, sum / count as f64))
            .collect();
        (series, peak_mem, peak_fleet_mem)
    }

    fn node_observed_near(&self, node_id: u32, target_ts: u64) -> bool {
        let Some(stamps) = self.node_timestamps.get(&node_id) else {
            return false;
        };
        let lo = target_ts.saturating_sub(2);
        let hi = target_ts.saturating_add(2);
        let idx = stamps.partition_point(|&ts| ts < lo);
        stamps.get(idx).is_some_and(|&ts| ts <= hi)
    }

    fn node_coverage_gaps(
        &self,
        node_id: u32,
        sorted_gpu_events: &[&CoverageEvent],
    ) -> (Vec<(u64, u64)>, Vec<u64>) {
        let mut outages = Vec::new();
        let mut unobserved_ticks = Vec::new();
        for event in sorted_gpu_events {
            let is_full_outage =
                event.observed_nodes == 0 || event.scope == CollectorCoverageScope::Unknown;
            let is_partial_for_node = (event.scope == CollectorCoverageScope::BatchNode
                || event.degraded
                || (event.expected_nodes > 1 && event.observed_nodes < event.expected_nodes))
                && !self.node_observed_near(node_id, event.ts);
            if is_full_outage || is_partial_for_node {
                unobserved_ticks.push(event.ts);
            }
        }
        for pair in sorted_gpu_events.windows(2) {
            let left = pair[0];
            let right = pair[1];
            if right.ts <= left.ts {
                continue;
            }
            let is_full_outage =
                left.observed_nodes == 0 || left.scope == CollectorCoverageScope::Unknown;
            let is_partial_for_node = (left.scope == CollectorCoverageScope::BatchNode
                || left.degraded
                || (left.expected_nodes > 1 && left.observed_nodes < left.expected_nodes))
                && !self.node_observed_near(node_id, left.ts);
            if is_full_outage || is_partial_for_node {
                outages.push((left.ts, right.ts));
            }
        }
        (outages, unobserved_ticks)
    }
}

type NodeCoverageGaps = (Vec<(u64, u64)>, Vec<u64>);

/// Stable-sorts `(ts, val)` samples by timestamp and keeps the last value for
/// each duplicate `ts` (matching `BTreeMap::insert` semantics with flat Vec
/// layout and zero per-node heap allocations).
fn sort_dedup_last_by_ts(series: &mut Vec<(u64, f64)>) {
    if series.len() <= 1 {
        return;
    }
    series.sort_by_key(|(ts, _)| *ts);
    let mut write = 0usize;
    for read in 1..series.len() {
        if series[read].0 == series[write].0 {
            series[write].1 = series[read].1;
        } else {
            write += 1;
            series[write] = series[read];
        }
    }
    series.truncate(write + 1);
}

pub(super) fn has_interior_gap(start: u64, end: u64, unobserved_ticks: &[u64]) -> bool {
    let idx = unobserved_ticks.partition_point(|&ts| ts <= start);
    unobserved_ticks.get(idx).is_some_and(|&ts| ts < end)
}

pub(super) fn uncovered_overlap_seconds(start: u64, end: u64, outages: &[(u64, u64)]) -> u64 {
    if outages.is_empty() || end <= start {
        return 0;
    }
    let first = outages.partition_point(|&(_, out_end)| out_end <= start);
    let mut overlap = 0u64;
    for &(out_start, out_end) in &outages[first..] {
        if out_start >= end {
            break;
        }
        let lo = start.max(out_start);
        let hi = end.min(out_end);
        if hi > lo {
            overlap = overlap.saturating_add(hi - lo);
        }
    }
    overlap.min(end.saturating_sub(start))
}

struct IdleGpuRollup {
    idle_gpu_seconds: Option<f64>,
    observed_gpu_device_seconds: Option<f64>,
    idle_gpu_basis: Option<String>,
    idle_samples_stalled: bool,
}

/// Total observed GPU device-seconds across the exact same covered intervals
/// integrated for `idle_gpu_seconds`. Used by trend totals so `LowerBound` runs
/// never credit GPU outage gaps as active GPU-hours even when other collectors
/// (such as `coverage.jsonl` or `cpu.jsonl`) kept emitting rows.
pub(super) fn observed_gpu_utilization_device_seconds(
    gpu_rows: &[GpuDeviceSampleRow],
    coverage_events: &[CoverageEvent],
    sampler_interval_seconds: Option<u64>,
) -> Option<f64> {
    let parsed_gpu = ParsedGpuTable::from_rows(gpu_rows);
    compute_idle_gpu_seconds_parsed(
        &parsed_gpu,
        coverage_events,
        DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        sampler_interval_seconds,
        None,
    )
    .observed_gpu_device_seconds
}

fn compute_idle_gpu_seconds_parsed(
    parsed_gpu: &ParsedGpuTable<'_>,
    coverage_events: &[CoverageEvent],
    threshold_pct: f64,
    sampler_interval_seconds: Option<u64>,
    window: Option<(u64, u64)>,
) -> IdleGpuRollup {
    let mut by_device: BTreeMap<(u32, u32), Vec<(u64, f64)>> = BTreeMap::new();
    for row in &parsed_gpu.rows {
        let Some(ts) = row.ts else {
            continue;
        };
        if row.skip_util {
            continue;
        }
        let Some(util) = row.util else {
            continue;
        };
        by_device
            .entry((row.node, row.device))
            .or_default()
            .push((ts, util));
    }

    let mut sorted_gpu_events: Vec<&CoverageEvent> = coverage_events
        .iter()
        .filter(|e| e.collector_kind() == Some(MetricsCollector::Gpu))
        .collect();
    sorted_gpu_events.sort_by_key(|e| e.ts);
    let mut node_gaps_cache: BTreeMap<u32, NodeCoverageGaps> = BTreeMap::new();

    let mut idle_seconds = 0.0;
    let mut observed_device_seconds = 0.0;
    let mut interval_count = 0usize;
    let mut stalled_stretch = false;
    let mut active_devices: BTreeSet<(u32, u32)> = BTreeSet::new();
    let total_devices = by_device.len();
    for ((node_id, dev_id), mut series) in by_device {
        sort_dedup_last_by_ts(&mut series);
        let (outages, unobserved_ticks) = node_gaps_cache
            .entry(node_id)
            .or_insert_with(|| parsed_gpu.node_coverage_gaps(node_id, &sorted_gpu_events));
        for pair in series.windows(2) {
            let start = pair[0].0;
            let end = pair[1].0;
            if end <= start {
                continue;
            }
            if has_interior_gap(start, end, unobserved_ticks) {
                continue;
            }
            let (credited_end, stalled) =
                credited_sample_pair(start, end, sampler_interval_seconds);
            if stalled && clip_interval(credited_end, end, window).is_some() {
                stalled_stretch = true;
            }
            let Some((seg_start, seg_end)) = clip_interval(start, credited_end, window) else {
                continue;
            };
            let covered = (seg_end - seg_start)
                .saturating_sub(uncovered_overlap_seconds(seg_start, seg_end, outages));
            if covered == 0 {
                continue;
            }
            interval_count += 1;
            active_devices.insert((node_id, dev_id));
            observed_device_seconds += covered as f64;
            if pair[0].1 <= threshold_pct {
                idle_seconds += covered as f64;
            }
        }
    }
    if interval_count == 0 {
        return IdleGpuRollup {
            idle_gpu_seconds: None,
            observed_gpu_device_seconds: None,
            idle_gpu_basis: None,
            idle_samples_stalled: stalled_stretch,
        };
    }
    let device_count = if window.is_some() {
        active_devices.len()
    } else {
        total_devices
    };
    IdleGpuRollup {
        idle_gpu_seconds: Some(round2(idle_seconds)),
        observed_gpu_device_seconds: Some(round2(observed_device_seconds)),
        idle_gpu_basis: Some(format!(
            "observed_gpu_intervals (util <= {threshold_pct:.0}%, per-device time-weighted across {device_count} GPU(s) and {interval_count} intervals)"
        )),
        idle_samples_stalled: stalled_stretch,
    }
}

struct GpuEnergyRollup {
    gpu_energy_joules: Option<f64>,
    gpu_energy_wh: Option<f64>,
    gpu_power_mean_w: Option<f64>,
    gpu_power_paired_wall_seconds: Option<f64>,
    gpu_energy_basis: Option<String>,
    power_samples_stalled: bool,
}

fn union_interval_seconds(intervals: &mut [(u64, u64)]) -> f64 {
    if intervals.is_empty() {
        return 0.0;
    }
    intervals.sort_by_key(|&(start, end)| (start, end));
    let mut total = 0_u64;
    let mut cur_start = intervals[0].0;
    let mut cur_end = intervals[0].1;
    for &(start, end) in &intervals[1..] {
        if end <= start {
            continue;
        }
        if start <= cur_end {
            cur_end = cur_end.max(end);
        } else {
            total = total.saturating_add(cur_end.saturating_sub(cur_start));
            cur_start = start;
            cur_end = end;
        }
    }
    total = total.saturating_add(cur_end.saturating_sub(cur_start));
    total as f64
}

fn compute_gpu_energy_parsed(
    parsed_gpu: &ParsedGpuTable<'_>,
    coverage_events: &[CoverageEvent],
    sampler_interval_seconds: Option<u64>,
    window: Option<(u64, u64)>,
) -> GpuEnergyRollup {
    let mut by_device: BTreeMap<(u32, u32), Vec<(u64, f64)>> = BTreeMap::new();
    for row in &parsed_gpu.rows {
        if row.is_mig {
            continue;
        }
        let Some(ts) = row.ts else {
            continue;
        };
        let Some(power_w) = row.power_w else {
            continue;
        };
        by_device
            .entry((row.node, row.device))
            .or_default()
            .push((ts, power_w));
    }

    let mut sorted_gpu_events: Vec<&CoverageEvent> = coverage_events
        .iter()
        .filter(|e| e.collector_kind() == Some(MetricsCollector::Gpu))
        .collect();
    sorted_gpu_events.sort_by_key(|e| e.ts);
    let mut node_gaps_cache: BTreeMap<u32, NodeCoverageGaps> = BTreeMap::new();

    let mut total_joules = 0.0_f64;
    let mut total_covered_device_seconds = 0.0_f64;
    let mut paired_wall_intervals: Vec<(u64, u64)> = Vec::new();
    let mut interval_count = 0usize;
    let mut excluded_outage = false;
    let mut stalled_stretch = false;
    let mut active_devices: BTreeSet<(u32, u32)> = BTreeSet::new();
    let total_devices = by_device.len();

    for ((node_id, dev_id), mut series) in by_device {
        sort_dedup_last_by_ts(&mut series);
        let (outages, unobserved_ticks) = node_gaps_cache
            .entry(node_id)
            .or_insert_with(|| parsed_gpu.node_coverage_gaps(node_id, &sorted_gpu_events));
        for pair in series.windows(2) {
            let start = pair[0].0;
            let end = pair[1].0;
            if end <= start {
                continue;
            }
            if has_interior_gap(start, end, unobserved_ticks) {
                if clip_interval(start, end, window).is_some() {
                    excluded_outage = true;
                }
                continue;
            }
            let (credited_end, stalled) =
                credited_sample_pair(start, end, sampler_interval_seconds);
            let stall_in_window = stalled && clip_interval(credited_end, end, window).is_some();
            if stall_in_window {
                excluded_outage = true;
                stalled_stretch = true;
            }
            let Some((seg_start, seg_end)) = clip_interval(start, credited_end, window) else {
                continue;
            };
            if window.is_none() {
                let covered_segs = subtract_outage_intervals(start, credited_end, outages);
                let covered: u64 = covered_segs.iter().map(|(a, b)| b - a).sum();
                if covered < (credited_end - start) {
                    excluded_outage = true;
                }
                if covered == 0 {
                    continue;
                }
                let covered_f = covered as f64;
                // Nobody saw the power during a stall, so the earlier sample is
                // held instead of drawing a line to the sample after it.
                let later_power = if stalled { pair[0].1 } else { pair[1].1 };
                total_joules += 0.5 * (pair[0].1 + later_power) * covered_f;
                total_covered_device_seconds += covered_f;
                paired_wall_intervals.extend(covered_segs);
                interval_count += 1;
                active_devices.insert((node_id, dev_id));
            } else {
                let covered_segs = subtract_outage_intervals(seg_start, seg_end, outages);
                let covered_len: u64 = covered_segs.iter().map(|(a, b)| b - a).sum();
                if covered_len < (seg_end - seg_start) {
                    excluded_outage = true;
                }
                if covered_len == 0 {
                    continue;
                }
                let span_f = (end - start) as f64;
                for &(a, b) in &covered_segs {
                    let dt = (b - a) as f64;
                    let (pa, pb) = if stalled {
                        (pair[0].1, pair[0].1)
                    } else {
                        let fa = (a - start) as f64 / span_f;
                        let fb = (b - start) as f64 / span_f;
                        (
                            pair[0].1 + (pair[1].1 - pair[0].1) * fa,
                            pair[0].1 + (pair[1].1 - pair[0].1) * fb,
                        )
                    };
                    total_joules += 0.5 * (pa + pb) * dt;
                    total_covered_device_seconds += dt;
                }
                paired_wall_intervals.extend(covered_segs);
                interval_count += 1;
                active_devices.insert((node_id, dev_id));
            }
        }
    }

    if interval_count == 0 || total_covered_device_seconds <= 0.0 {
        return GpuEnergyRollup {
            gpu_energy_joules: None,
            gpu_energy_wh: None,
            gpu_power_mean_w: None,
            gpu_power_paired_wall_seconds: None,
            gpu_energy_basis: None,
            power_samples_stalled: stalled_stretch,
        };
    }

    let device_count = if window.is_some() {
        active_devices.len()
    } else {
        total_devices
    };
    let wh = total_joules / 3600.0;
    let mean_w = total_joules / total_covered_device_seconds;
    let paired_wall_s = union_interval_seconds(&mut paired_wall_intervals);
    let outage_suffix = if excluded_outage {
        ", outage_excluded"
    } else {
        ""
    };
    GpuEnergyRollup {
        gpu_energy_joules: Some(round2(total_joules)),
        gpu_energy_wh: Some(round4(wh)),
        gpu_power_mean_w: Some(round2(mean_w)),
        gpu_power_paired_wall_seconds: Some(round2(paired_wall_s)),
        gpu_energy_basis: Some(format!(
            "trapezoidal_power_draw_w_covered ({device_count} physical GPU(s), {interval_count} intervals{outage_suffix})"
        )),
        power_samples_stalled: stalled_stretch,
    }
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
mod tests {
    use super::*;
    use crate::job::model::{SUBMISSION_SCHEMA_VERSION, SubmissionBackend, SubmissionKind};
    use crate::job::record::write_submission_record;
    use crate::job::{MeasuredRun, load_runtime_state_bounded, summarize_run_telemetry};

    fn sample_record(tmpdir: &Path, job_id: &str, submitted_at: u64) -> SubmissionRecord {
        let compose = tmpdir.join("compose.yaml");
        fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
        let record = SubmissionRecord {
            schema_version: SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: job_id.into(),
            submitted_at,
            compose_file: compose,
            overlay_files: Vec::new(),
            submit_dir: tmpdir.to_path_buf(),
            script_path: tmpdir.join("job.sbatch"),
            cache_dir: tmpdir.join("cache"),
            runtime_root: None,
            batch_log: tmpdir.join(format!("hpc-compose-{job_id}.out")),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };
        write_submission_record(&record).expect("write record");
        record
    }

    #[test]
    fn telemetry_summary_integrates_transient_coverage_and_time_weighted_gpu_metrics() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9001", 1_765_100_000);
        let job_root = tmpdir.path().join(".hpc-compose/9001");
        let metrics_dir = job_root.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");

        fs::write(
            job_root.join("state.json"),
            serde_json::json!({
                "backend": "slurm",
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "services": [
                    {
                        "service_name": "server",
                        "started_at": 1_765_100_010u64,
                        "ready_at": 1_765_100_025u64,
                        "finished_at": 1_765_100_050u64,
                        "stop_reason": "completed_trigger"
                    },
                    {
                        "service_name": "client",
                        "started_at": 1_765_100_025u64,
                        "finished_at": 1_765_100_045u64,
                        "completed_successfully": true
                    }
                ]
            })
            .to_string(),
        )
        .expect("state");

        // full (10s) -> partial 1/2 (10s) -> full (20s) = 35s observed, 5s uncovered
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765100010,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false,\"reason\":null}\n",
                "{\"ts\":1765100020,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true,\"reason\":\"GPU samples covered 1/2 allocation nodes\"}\n",
                "{\"ts\":1765100030,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false,\"reason\":null}\n",
                "{\"ts\":1765100050,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false,\"reason\":null}\n"
            ),
        )
        .expect("coverage.jsonl");

        // GPU samples at t=10 (2% idle for 15s), t=25 (80% busy for 20s), t=45 (90%)
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"utilization_gpu\":\"2\",\"memory_used_mib\":\"1024\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:05Z\",\"node\":\"n0\",\"utilization_gpu\":\"80\",\"memory_used_mib\":\"12000\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:25Z\",\"node\":\"n0\",\"utilization_gpu\":\"90\",\"memory_used_mib\":\"10000\"}\n"
            ),
        )
        .expect("gpu.jsonl");

        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.queue_wait_seconds, Some(10));
        assert_eq!(summary.time_to_ready_seconds, Some(15));
        assert_eq!(summary.wall_seconds, Some(40));
        assert_eq!(summary.observed_seconds, 35.0);
        assert_eq!(summary.uncovered_seconds, 5.0);
        assert_eq!(summary.coverage_ratio, Some(0.875));
        assert_eq!(summary.peak_gpu_memory_mib, Some(12000));
        assert_eq!(summary.idle_gpu_seconds, Some(15.0));
        assert!(
            summary
                .idle_gpu_basis
                .as_deref()
                .is_some_and(|b| b.contains("observed_gpu_intervals"))
        );
        let gpu = summary.gpu_util_pct.expect("gpu util");
        assert_eq!(gpu.min, Some(2.0));
        assert_eq!(gpu.max, Some(90.0));
        // time-weighted mean = (2*15 + 80*20) / 35 = 1630 / 35 = 46.57
        assert_eq!(gpu.mean, Some(46.57));
        assert_eq!(gpu.p95, Some(80.0));
        assert_eq!(gpu.sample_count, 3);
        // The GPU rows name only n0 of the two expected nodes.
        assert_eq!(
            summary.allocation_evidence,
            Some(AllocationEvidence::PartialNodeScope)
        );
    }

    #[test]
    fn telemetry_summary_returns_none_when_no_data_exists() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9002", 0);
        assert_eq!(summarize_run_telemetry(&record), None);
    }

    #[test]
    fn telemetry_summary_cpu_interval_weighting_uses_preceding_delta_interval() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9003", 1_765_100_000);
        let metrics_dir = tmpdir.path().join(".hpc-compose/9003/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        // (0, null), (1, 100), (31, 0) -> 1s at 100%, 30s at 0% => mean = 100/31 = 3.23%, p95 = 0.0%
        fs::write(
            metrics_dir.join("cpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"cpu_util_pct\":null}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:41Z\",\"node\":\"n0\",\"cpu_util_pct\":100.0}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:11Z\",\"node\":\"n0\",\"cpu_util_pct\":0.0}\n"
            ),
        )
        .expect("cpu.jsonl");
        let summary = summarize_run_telemetry(&record).expect("summary");
        let cpu = summary.cpu_util_pct.expect("cpu summary");
        assert_eq!(cpu.mean, Some(3.23));
        assert_eq!(cpu.p95, Some(0.0));
        assert_eq!(cpu.min, Some(0.0));
        assert_eq!(cpu.max, Some(100.0));
        assert_eq!(cpu.sample_count, 2);
    }

    #[test]
    fn telemetry_summary_multi_gpu_idle_seconds_sums_per_device_and_excludes_outages() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9004", 1_765_100_000);
        let metrics_dir = tmpdir.path().join(".hpc-compose/9004/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        // 2 GPUs over [t=0, t=10]: GPU-0 at 0% (idle 10s), GPU-1 at 100% (idle 0s) => 10.0 idle GPU-s.
        // Then [t=10, t=20] is a recorded GPU outage (observed_nodes=0) so must NOT count as idle.
        // Then [t=20, t=30]: both GPUs at 0% => +20.0 idle GPU-s => total 30.0 idle GPU-s.
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093610,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true}\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093630,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"100\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\"}\n"
            ),
        )
        .expect("gpu.jsonl");
        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.idle_gpu_seconds, Some(30.0));
        // One node with one recorded outage tick: totals are lower bounds.
        assert_eq!(
            summary.allocation_evidence,
            Some(AllocationEvidence::LowerBound)
        );
    }

    fn coverage_tick(
        collector: &str,
        scope: CollectorCoverageScope,
        expected_nodes: u32,
        observed_nodes: u32,
        degraded: bool,
    ) -> CoverageEvent {
        CoverageEvent {
            ts: 1_765_100_000,
            collector: collector.into(),
            scope,
            expected_nodes,
            observed_nodes,
            degraded,
            reason: None,
        }
    }

    fn gpu_rows_on(nodes: &[&str]) -> Vec<GpuDeviceSampleRow> {
        nodes
            .iter()
            .map(|node| {
                serde_json::from_value(serde_json::json!({
                    "sampled_at": "2025-12-07T07:46:40Z",
                    "node": node,
                    "utilization_gpu": "0"
                }))
                .expect("gpu row")
            })
            .collect()
    }

    #[test]
    fn allocation_evidence_is_complete_when_every_node_reported_every_tick() {
        let events = vec![
            coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false),
            coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false),
        ];
        assert_eq!(
            classify_allocation_evidence(&events, &gpu_rows_on(&["n0", "n1"]), None, false),
            Some(AllocationEvidence::Complete)
        );
    }

    #[test]
    fn allocation_evidence_is_a_lower_bound_when_some_ticks_missed_a_node() {
        let events = vec![
            coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false),
            coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 1, true),
            coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false),
        ];
        assert_eq!(
            classify_allocation_evidence(&events, &gpu_rows_on(&["n0", "n1"]), None, false),
            Some(AllocationEvidence::LowerBound)
        );
    }

    #[test]
    fn allocation_evidence_is_partial_when_the_allocation_was_never_fully_observed() {
        let batch_node_only =
            vec![coverage_tick("gpu", CollectorCoverageScope::BatchNode, 2, 1, true); 3];
        assert_eq!(
            classify_allocation_evidence(&batch_node_only, &gpu_rows_on(&["n0"]), None, false),
            Some(AllocationEvidence::PartialNodeScope)
        );

        let complete_ticks = vec![coverage_tick(
            "gpu",
            CollectorCoverageScope::Allocation,
            2,
            2,
            false,
        )];
        assert_eq!(
            classify_allocation_evidence(&complete_ticks, &gpu_rows_on(&["n0", "n0"]), None, false),
            Some(AllocationEvidence::PartialNodeScope),
            "GPU rows from one of two nodes cannot support allocation-wide totals"
        );
    }

    #[test]
    fn single_node_allocation_with_a_gap_is_a_lower_bound() {
        let events = vec![
            coverage_tick("gpu", CollectorCoverageScope::Allocation, 1, 1, false),
            coverage_tick("gpu", CollectorCoverageScope::Unknown, 1, 0, true),
            coverage_tick("gpu", CollectorCoverageScope::Allocation, 1, 1, false),
        ];
        assert_eq!(
            classify_allocation_evidence(&events, &gpu_rows_on(&["n0"]), None, false),
            Some(AllocationEvidence::LowerBound)
        );
    }

    fn unnamed_gpu_rows(count: usize) -> Vec<GpuDeviceSampleRow> {
        (0..count)
            .map(|_| {
                serde_json::from_value(serde_json::json!({
                    "sampled_at": "2025-12-07T07:46:40Z",
                    "utilization_gpu": "0"
                }))
                .expect("gpu row without a node name")
            })
            .collect()
    }

    #[test]
    fn healthy_single_node_allocation_is_complete() {
        // What the sampler writes for a healthy single-node tick.
        let events = vec![coverage_tick("gpu", CollectorCoverageScope::Allocation, 1, 1, false); 3];
        assert_eq!(
            classify_allocation_evidence(&events, &gpu_rows_on(&["n0"]), None, false),
            Some(AllocationEvidence::Complete)
        );
        // Rows of older samplers carry no node name; they are still one node.
        assert_eq!(
            classify_allocation_evidence(&events, &unnamed_gpu_rows(2), None, false),
            Some(AllocationEvidence::Complete)
        );
    }

    #[test]
    fn single_node_allocation_that_was_never_observed_is_partial() {
        // What the sampler writes on every tick of an unavailable collector.
        let never_observed =
            vec![coverage_tick("gpu", CollectorCoverageScope::Unknown, 1, 0, true); 3];
        assert_eq!(
            classify_allocation_evidence(&never_observed, &[], None, false),
            Some(AllocationEvidence::PartialNodeScope),
            "a node that never reported cannot support even a lower bound"
        );
    }

    #[test]
    fn gpu_rows_naming_more_nodes_than_expected_are_not_partial() {
        let events = vec![coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false); 2];
        assert_eq!(
            classify_allocation_evidence(&events, &gpu_rows_on(&["n0", "n1", "n2"]), None, false),
            Some(AllocationEvidence::Complete)
        );
    }

    #[test]
    fn unnamed_gpu_rows_never_make_up_for_a_missing_node() {
        let events = vec![coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false); 2];
        let mut named_and_unnamed = gpu_rows_on(&["n0"]);
        named_and_unnamed.extend(unnamed_gpu_rows(1));
        assert_eq!(
            classify_allocation_evidence(&events, &named_and_unnamed, None, false),
            Some(AllocationEvidence::PartialNodeScope),
            "rows from n0 plus unnamed rows name one node of two"
        );

        let mut both_named_and_unnamed = gpu_rows_on(&["n0", "n1"]);
        both_named_and_unnamed.extend(unnamed_gpu_rows(1));
        assert_eq!(
            classify_allocation_evidence(&events, &both_named_and_unnamed, None, false),
            Some(AllocationEvidence::Complete)
        );

        assert_eq!(
            classify_allocation_evidence(&events, &unnamed_gpu_rows(4), None, false),
            Some(AllocationEvidence::PartialNodeScope),
            "unnamed rows alone count as one node of two"
        );
    }

    #[test]
    fn cpu_only_run_is_classified_from_its_cpu_events() {
        // `collectors: [cpu]`: no `gpu` events and no GPU rows at all.
        let healthy =
            vec![coverage_tick("cpu", CollectorCoverageScope::Allocation, 2, 2, false); 3];
        assert_eq!(
            classify_allocation_evidence(&healthy, &[], None, false),
            Some(AllocationEvidence::Complete)
        );

        let batch_node_only =
            vec![coverage_tick("cpu", CollectorCoverageScope::BatchNode, 2, 1, true); 3];
        assert_eq!(
            classify_allocation_evidence(&batch_node_only, &[], None, false),
            Some(AllocationEvidence::PartialNodeScope)
        );
    }

    #[test]
    fn unavailable_gpu_collector_of_a_cpu_only_node_does_not_decide() {
        // Default collectors on a node without GPUs: every `gpu` tick is
        // unavailable while the `cpu` collector reports every tick.
        let mut events = vec![coverage_tick("gpu", CollectorCoverageScope::Unknown, 1, 0, true); 3];
        events.extend(vec![
            coverage_tick(
                "cpu",
                CollectorCoverageScope::Allocation,
                1,
                1,
                false
            );
            3
        ]);
        assert_eq!(
            classify_allocation_evidence(&events, &[], None, false),
            Some(AllocationEvidence::Complete)
        );

        // A `gpu` collector that reported at least once still decides.
        events.push(coverage_tick(
            "gpu",
            CollectorCoverageScope::Allocation,
            1,
            1,
            false,
        ));
        assert_eq!(
            classify_allocation_evidence(&events, &gpu_rows_on(&["n0"]), None, false),
            Some(AllocationEvidence::LowerBound)
        );
    }

    #[test]
    fn allocation_evidence_is_absent_without_coverage_events() {
        assert_eq!(
            classify_allocation_evidence(&[], &gpu_rows_on(&["n0"]), None, false),
            None
        );
        assert_eq!(classify_allocation_evidence(&[], &[], None, false), None);
    }

    #[test]
    fn allocation_evidence_prefers_gpu_events_then_the_collector_with_most_events() {
        let events = vec![
            coverage_tick("cpu", CollectorCoverageScope::Allocation, 2, 1, true),
            coverage_tick("cpu", CollectorCoverageScope::Allocation, 2, 2, false),
            coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false),
        ];
        assert_eq!(
            classify_allocation_evidence(&events, &gpu_rows_on(&["n0", "n1"]), None, false),
            Some(AllocationEvidence::Complete)
        );

        let without_gpu_events = vec![
            coverage_tick("cpu", CollectorCoverageScope::Allocation, 2, 1, true),
            coverage_tick("cpu", CollectorCoverageScope::Allocation, 2, 2, false),
            coverage_tick("mem", CollectorCoverageScope::Allocation, 2, 2, false),
        ];
        assert_eq!(
            classify_allocation_evidence(&without_gpu_events, &[], None, false),
            Some(AllocationEvidence::LowerBound)
        );
    }

    #[test]
    fn telemetry_summary_cpu_only_node_ignores_unobserved_gpu_collector_and_handles_clock_skew() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9005", 1_765_100_100);
        let job_root = tmpdir.path().join(".hpc-compose/9005");
        let metrics_dir = job_root.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        // Clock skew: started_at (100050) < submitted_at (100100) must not panic!
        fs::write(
            job_root.join("state.json"),
            r#"{"services":[{"service_name":"app","started_at":1765100050,"finished_at":1765100070}]}"#,
        )
        .expect("state");
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765100050,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true}\n",
                "{\"ts\":1765100070,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true}\n",
                "{\"ts\":1765100050,\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765100070,\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");
        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.queue_wait_seconds, None);
        assert_eq!(summary.observed_seconds, 20.0);
        assert_eq!(summary.uncovered_seconds, 0.0);
        assert_eq!(summary.coverage_ratio, Some(1.0));
        assert_eq!(
            summary.allocation_evidence,
            Some(AllocationEvidence::Complete),
            "the evidence class follows the same collector as the coverage ratio"
        );
    }

    #[test]
    fn telemetry_summary_uses_host_captured_at_over_delayed_service_start_for_queue_wait() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9006", 1_765_100_000);
        let job_root = tmpdir.path().join(".hpc-compose/9006");
        fs::create_dir_all(&job_root).expect("job root");
        // Allocation started at +12s (host.json), stage-in took 60s, service started at +72s.
        fs::write(
            job_root.join("host.json"),
            r#"{"schema_version":1,"captured_at_unix":1765100012}"#,
        )
        .expect("host.json");
        fs::write(
            job_root.join("state.json"),
            r#"{"services":[{"service_name":"app","started_at":1765100072,"finished_at":1765100102}]}"#,
        )
        .expect("state");
        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.queue_wait_seconds, Some(12));
    }

    #[test]
    fn telemetry_summary_integrates_trapezoidal_gpu_energy_excludes_outages_and_deduplicates_mig() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9007", 1_765_093_600);
        let metrics_dir = tmpdir.path().join(".hpc-compose/9007/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");

        // Coverage: [0,10] covered, [10,20] outage (observed_nodes=0), [20,30] covered.
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093610,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true,\"reason\":\"sampler_timeout\"}\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093630,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");

        // Physical board GPU-0 has power_draw_w 100 -> 200 -> 300 -> 300 W.
        // Two child MIG slices also emit synthetic power_draw_w that MUST be ignored
        // so board energy is never multiplied by MIG slice count.
        // Energy: [0,10] = 0.5*(100+200)*10 = 1500 J; [10,20] excluded (outage);
        // [20,30] = 0.5*(300+300)*10 = 3000 J => total 4500.0 J (1.25 Wh), mean 225.0 W.
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"300.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");

        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.gpu_energy_joules, Some(4500.0));
        assert_eq!(summary.gpu_energy_wh, Some(1.25));
        assert_eq!(summary.gpu_power_mean_w, Some(225.0));
        let basis = summary.gpu_energy_basis.as_deref().unwrap_or_default();
        assert!(
            basis.contains("trapezoidal_power_draw_w_covered")
                && basis.contains("1 physical GPU(s)")
                && basis.contains("outage_excluded"),
            "unexpected gpu_energy_basis: {basis}"
        );
        // MIG deduplication: parent physical GPU's util/mem are skipped when child MIG slices report them.
        assert_eq!(summary.peak_gpu_memory_mib, Some(20000));
        let util = summary.gpu_util_pct.expect("gpu util");
        assert_eq!(util.mean, Some(50.0));
    }

    #[test]
    fn gpu_energy_and_idle_break_unobserved_remote_node_across_batch_only_fallback_tick() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9902", 1_765_093_600);
        let metrics_dir = record
            .submit_dir
            .join(".hpc-compose")
            .join(&record.job_id)
            .join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            metrics_dir.join("sampler_meta.json"),
            r#"{"schema_version":1,"interval_seconds":10,"collectors":["gpu"]}"#,
        )
        .expect("sampler_meta.json");

        // 2-node job:
        // t=0: n0 + n1 observed (allocation)
        // t=10: n0 only (batch_node degraded fallback -> n1 unobserved!)
        // t=20: n0 + n1 observed (allocation)
        // t=30: n0 + n1 observed (allocation)
        //
        // Expected energy:
        // - n0 (100W continuously over 0..10..20..30 = 30s): 3000 J
        // - n1 (200W at 0, gap at 10 so [0,20] is EXCLUDED, then [20,30] = 10s): 2000 J
        // Total = 5000 J (NOT 9000 J which would erroneously integrate n1 over [0,20]!).
        // Idle GPU seconds (all samples at 1% util <= 5%):
        // - n0: 30s, n1: 10s => total 40s (NOT 60s!).
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
                "{\"ts\":1765093610,\"collector\":\"gpu\",\"scope\":\"batch_node\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true}\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
                "{\"ts\":1765093630,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n1\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n1\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n1\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"200.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");

        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.gpu_energy_joules, Some(5000.0));
        assert_eq!(summary.idle_gpu_seconds, Some(40.0));
        assert!(
            summary
                .gpu_energy_basis
                .as_deref()
                .unwrap_or_default()
                .contains("outage_excluded")
        );
    }

    #[test]
    fn a_missing_tail_is_no_tail_only_when_the_job_end_and_the_last_sample_are_known() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9098", 1_765_093_590);
        let job_root = tmpdir.path().join(".hpc-compose/9098");
        let metrics_dir = job_root.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");

        // No end time anywhere: the tail is not known, not zero.
        let unknown = summarize_run_telemetry(&record).expect("summary without an end");
        assert_eq!(unknown.unobserved_tail_seconds, None);
        assert!(!unknown.unobserved_tail_known);

        // The job ends exactly at the last sample: a known tail of zero.
        fs::write(
            job_root.join("state.json"),
            serde_json::json!({
                "backend": "slurm",
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "job_finished_at": 1_765_093_620u64,
                "services": [
                    {
                        "service_name": "app",
                        "started_at": 1_765_093_600u64,
                        "finished_at": 1_765_093_620u64,
                        "last_exit_code": 0
                    }
                ]
            })
            .to_string(),
        )
        .expect("state.json");
        let zero = summarize_run_telemetry(&record).expect("summary with an end");
        assert_eq!(zero.unobserved_tail_seconds, None);
        assert!(zero.unobserved_tail_known);

        // The flag is internal: the serialized summary is unchanged.
        let json = serde_json::to_value(&zero).expect("summary json");
        assert!(json.get("unobserved_tail_known").is_none(), "{json}");
    }

    #[test]
    fn telemetry_summary_counts_skipped_jsonl_unobserved_tail_and_attempt_scope() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9099", 1_765_093_590);
        let job_root = tmpdir.path().join(".hpc-compose/9099");
        let attempt0 = job_root.join("attempts/0");
        let attempt1 = job_root.join("attempts/1");
        let metrics_dir = attempt1.join("metrics");
        fs::create_dir_all(&attempt0).expect("attempt0");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            attempt1.join("state.json"),
            serde_json::json!({
                "backend": "slurm",
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "attempt": 1,
                "is_resume": true,
                "job_finished_at": 1_765_093_635u64,
                "services": [
                    {
                        "service_name": "app",
                        "started_at": 1_765_093_600u64,
                        "ready_at": 1_765_093_605u64,
                        "finished_at": 1_765_093_622u64,
                        "last_exit_code": 0
                    }
                ]
            })
            .to_string(),
        )
        .expect("state.json");
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{corrupt-coverage-line\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"power_draw_w\":\"200.0\"}\n",
                "not-json-at-all\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"power_draw_w\":\"200.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");
        fs::write(metrics_dir.join("cpu.jsonl"), "broken-cpu-row\n").expect("cpu.jsonl");

        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.parsed_jsonl_lines, 4);
        assert_eq!(summary.skipped_jsonl_lines, 3);
        assert_eq!(summary.wall_seconds, Some(35));
        assert_eq!(summary.unobserved_tail_seconds, Some(15));
        assert!(summary.unobserved_tail_known);
        assert_eq!(summary.summarized_attempt, Some(2));
        assert_eq!(summary.total_attempts, Some(2));
        assert_eq!(
            summary.attempt_scope.as_deref(),
            Some("attempt 2 of 2 only")
        );
    }

    fn complete_gpu_tick(ts: u64) -> CoverageEvent {
        CoverageEvent {
            ts,
            ..coverage_tick("gpu", CollectorCoverageScope::Allocation, 1, 1, false)
        }
    }

    fn sampler_meta(interval_seconds: u64) -> SamplerMetaFile {
        serde_json::from_value(serde_json::json!({
            "interval_seconds": interval_seconds,
            "collectors": []
        }))
        .expect("sampler meta")
    }

    #[test]
    fn a_ten_minute_sampler_stall_between_complete_ticks_counts_as_unobserved() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9150", 1_765_100_000);
        let job_root = tmpdir.path().join(".hpc-compose/9150");
        let metrics_dir = job_root.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            job_root.join("state.json"),
            serde_json::json!({
                "backend": "slurm",
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "services": [{
                    "service_name": "app",
                    "started_at": 1_765_100_000u64,
                    "finished_at": 1_765_100_620u64,
                    "completed_successfully": true
                }]
            })
            .to_string(),
        )
        .expect("state");
        // Complete ticks every 5 s, except that the sampler recorded nothing
        // between +10 s and +610 s.
        let coverage: String = [0u64, 5, 10, 610, 615, 620]
            .into_iter()
            .map(|offset| {
                format!(
                    "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
                    1_765_100_000u64 + offset
                )
            })
            .collect();
        fs::write(metrics_dir.join("coverage.jsonl"), coverage).expect("coverage.jsonl");

        // Without sampler metadata nothing says how long a tick speaks for,
        // so the whole stretch stays with the tick before it.
        let without_interval = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(without_interval.wall_seconds, Some(620));
        assert_eq!(without_interval.observed_seconds, 620.0);
        assert_eq!(without_interval.uncovered_seconds, 0.0);
        assert_eq!(without_interval.coverage_ratio, Some(1.0));

        fs::write(
            metrics_dir.join("meta.json"),
            serde_json::json!({ "interval_seconds": 5, "collectors": [] }).to_string(),
        )
        .expect("meta.json");
        let summary = summarize_run_telemetry(&record).expect("summary");
        // Five ticks account for one interval each (25 s); the tick before
        // the hole accounts for 5 of its 600 s.
        assert_eq!(summary.observed_seconds, 25.0);
        assert_eq!(summary.uncovered_seconds, 595.0);
        assert_eq!(summary.coverage_ratio, Some(25.0 / 620.0));
        // Every tick was complete, but nobody observed the stalled stretch,
        // so the run's totals are lower bounds once the interval is known.
        assert_eq!(
            without_interval.allocation_evidence,
            Some(AllocationEvidence::Complete)
        );
        assert_eq!(
            summary.allocation_evidence,
            Some(AllocationEvidence::LowerBound)
        );
    }

    /// `sampled_at` of a sample `offset` seconds after the stall runs start
    /// (2025-12-07T09:33:20Z, Unix 1 765 100 000).
    fn stall_run_iso(offset: u64) -> String {
        let total = 20 + offset;
        format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60)
    }

    /// Writes one run for the stall tests and returns its record: `samples`
    /// are `(offset, node, device, util %, board W)`, `ticks` are `(offset,
    /// expected nodes, observed nodes, degraded)` GPU coverage events, offsets
    /// in seconds after the start, and one service ran for `wall_seconds`.
    /// No `meta.json` is written, see [`write_sampler_interval`].
    fn write_stall_run(
        tmpdir: &Path,
        job_id: &str,
        samples: &[(u64, &str, &str, u32, f64)],
        ticks: &[(u64, u32, u32, bool)],
        wall_seconds: u64,
    ) -> SubmissionRecord {
        const START: u64 = 1_765_100_000;
        let record = sample_record(tmpdir, job_id, START);
        let job_root = tmpdir.join(".hpc-compose").join(job_id);
        let metrics_dir = job_root.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            job_root.join("state.json"),
            serde_json::json!({
                "backend": "slurm",
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "services": [{
                    "service_name": "app",
                    "started_at": START,
                    "finished_at": START + wall_seconds,
                    "completed_successfully": true
                }]
            })
            .to_string(),
        )
        .expect("state");
        let coverage: String = ticks
            .iter()
            .map(|&(offset, expected, observed, degraded)| {
                format!(
                    "{}\n",
                    serde_json::json!({
                        "ts": START + offset,
                        "collector": "gpu",
                        "scope": "allocation",
                        "expected_nodes": expected,
                        "observed_nodes": observed,
                        "degraded": degraded
                    })
                )
            })
            .collect();
        fs::write(metrics_dir.join("coverage.jsonl"), coverage).expect("coverage.jsonl");
        let gpu: String = samples
            .iter()
            .map(|&(offset, node, device, util, power)| {
                format!(
                    "{}\n",
                    serde_json::json!({
                        "sampled_at": stall_run_iso(offset),
                        "node": node,
                        "vendor": "nvidia",
                        "device_kind": "physical",
                        "uuid": device,
                        "utilization_gpu": util.to_string(),
                        "memory_used_mib": "1000",
                        "power_draw_w": format!("{power:.1}")
                    })
                )
            })
            .collect();
        fs::write(metrics_dir.join("gpu.jsonl"), gpu).expect("gpu.jsonl");
        record
    }

    /// Records the sampler interval of a run written by [`write_stall_run`].
    fn write_sampler_interval(record: &SubmissionRecord, interval_seconds: u64) {
        fs::write(
            record
                .submit_dir
                .join(".hpc-compose")
                .join(&record.job_id)
                .join("metrics/meta.json"),
            serde_json::json!({ "interval_seconds": interval_seconds, "collectors": [] })
                .to_string(),
        )
        .expect("meta.json");
    }

    /// One GPU on one node, sampled every 5 s, silent between +10 s and
    /// +610 s; every tick that exists is complete. Idle (2 %) before the
    /// stall, busy (90 %) after it.
    const TEN_MINUTE_STALL_SAMPLES: [(u64, &str, &str, u32, f64); 6] = [
        (0, "n0", "GPU-0", 2, 100.0),
        (5, "n0", "GPU-0", 2, 120.0),
        (10, "n0", "GPU-0", 2, 200.0),
        (610, "n0", "GPU-0", 90, 400.0),
        (615, "n0", "GPU-0", 90, 300.0),
        (620, "n0", "GPU-0", 90, 300.0),
    ];
    const TEN_MINUTE_STALL_TICKS: [(u64, u32, u32, bool); 6] = [
        (0, 1, 1, false),
        (5, 1, 1, false),
        (10, 1, 1, false),
        (610, 1, 1, false),
        (615, 1, 1, false),
        (620, 1, 1, false),
    ];

    #[test]
    fn a_ten_minute_stall_counts_one_interval_at_the_sample_before_it() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = write_stall_run(
            tmpdir.path(),
            "9160",
            &TEN_MINUTE_STALL_SAMPLES,
            &TEN_MINUTE_STALL_TICKS,
            620,
        );
        write_sampler_interval(&record, 5);
        let summary = summarize_run_telemetry(&record).expect("summary");
        // Energy, pair by pair:
        //   [0, 5]      0.5 * (100 + 120) * 5 =  550 J
        //   [5, 10]     0.5 * (120 + 200) * 5 =  800 J
        //   [10, 610]   stalled: 200 W * 5 s  = 1000 J  (a trapezoid to the
        //               400 W sample would add 0.5 * 600 * 600 = 180 000 J)
        //   [610, 615]  0.5 * (400 + 300) * 5 = 1750 J
        //   [615, 620]  0.5 * (300 + 300) * 5 = 1500 J
        // 5600 J = 1.5556 Wh over 5 * 5 = 25 observed device-seconds: 224 W.
        assert_eq!(summary.gpu_energy_joules, Some(5600.0));
        assert_eq!(summary.gpu_energy_wh, Some(1.5556));
        assert_eq!(summary.gpu_power_mean_w, Some(224.0));
        assert_eq!(
            summary.gpu_energy_basis.as_deref(),
            Some(
                "trapezoidal_power_draw_w_covered (1 physical GPU(s), 5 intervals, outage_excluded)"
            )
        );
        // Idle: 5 s + 5 s before the stall, one interval for the idle sample
        // at +10 s (not the 600 s up to the next sample), none after it.
        assert_eq!(summary.idle_gpu_seconds, Some(15.0));
        assert_eq!(
            summary.idle_gpu_basis.as_deref(),
            Some(
                "observed_gpu_intervals (util <= 5%, per-device time-weighted across 1 GPU(s) and 5 intervals)"
            )
        );
        // Telemetry uptime: five ticks account for 5 s each.
        assert_eq!(summary.observed_seconds, 25.0);
        assert_eq!(summary.uncovered_seconds, 595.0);
        assert_eq!(summary.coverage_ratio, Some(25.0 / 620.0));
        // H1: GPU utilization weights the stalled stretch by one interval (5 s),
        // not the raw 600 s delta: (2*15 + 90*10) / 25 = 37.2%, p95 = 90.0%.
        let gpu_util = summary.gpu_util_pct.expect("gpu util");
        assert_eq!(gpu_util.mean, Some(37.2));
        assert_eq!(gpu_util.p95, Some(90.0));
    }

    #[test]
    fn without_a_recorded_sampler_interval_a_long_sample_pair_is_integrated_whole() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = write_stall_run(
            tmpdir.path(),
            "9161",
            &TEN_MINUTE_STALL_SAMPLES,
            &TEN_MINUTE_STALL_TICKS,
            620,
        );
        // No `meta.json`: nothing says how long a sample speaks for.
        let summary = summarize_run_telemetry(&record).expect("summary");
        // 550 + 800 + 0.5 * (200 + 400) * 600 + 1750 + 1500 = 184 600 J
        // = 51.2778 Wh over 620 device-seconds: 297.74 W.
        assert_eq!(summary.gpu_energy_joules, Some(184_600.0));
        assert_eq!(summary.gpu_energy_wh, Some(51.2778));
        assert_eq!(summary.gpu_power_mean_w, Some(297.74));
        assert_eq!(
            summary.gpu_energy_basis.as_deref(),
            Some("trapezoidal_power_draw_w_covered (1 physical GPU(s), 5 intervals)")
        );
        // The three idle samples hold for 5 + 5 + 600 s.
        assert_eq!(summary.idle_gpu_seconds, Some(610.0));
        assert_eq!(summary.observed_seconds, 620.0);
        assert_eq!(summary.uncovered_seconds, 0.0);
        assert_eq!(
            summary.allocation_evidence,
            Some(AllocationEvidence::Complete)
        );
    }

    #[test]
    fn a_sample_pair_exactly_two_intervals_apart_is_not_a_stall() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = write_stall_run(
            tmpdir.path(),
            "9162",
            &[
                (0, "n0", "GPU-0", 2, 100.0),
                (5, "n0", "GPU-0", 2, 100.0),
                (15, "n0", "GPU-0", 90, 300.0),
                (20, "n0", "GPU-0", 90, 300.0),
            ],
            &[
                (0, 1, 1, false),
                (5, 1, 1, false),
                (15, 1, 1, false),
                (20, 1, 1, false),
            ],
            20,
        );
        write_sampler_interval(&record, 5);
        let summary = summarize_run_telemetry(&record).expect("summary");
        // [0, 5] 500 J; [5, 15] is 10 s = two intervals, still a trapezoid:
        // 0.5 * (100 + 300) * 10 = 2000 J (a stall would count 100 W * 5 s);
        // [15, 20] 1500 J. 4000 J over 20 device-seconds: 200 W.
        assert_eq!(summary.gpu_energy_joules, Some(4000.0));
        assert_eq!(summary.gpu_power_mean_w, Some(200.0));
        assert_eq!(
            summary.gpu_energy_basis.as_deref(),
            Some("trapezoidal_power_draw_w_covered (1 physical GPU(s), 3 intervals)")
        );
        // Idle samples at +0 s and +5 s hold for 5 s and the whole 10 s.
        assert_eq!(summary.idle_gpu_seconds, Some(15.0));
        assert_eq!(summary.observed_seconds, 20.0);
        assert_eq!(summary.uncovered_seconds, 0.0);
        assert_eq!(
            summary.allocation_evidence,
            Some(AllocationEvidence::Complete)
        );
    }

    /// Two nodes with one GPU each, ticks every 5 s for a minute. `n0`
    /// reports at every tick; `n1` reports nothing between +10 s and +50 s.
    fn one_stalled_node_samples() -> Vec<(u64, &'static str, &'static str, u32, f64)> {
        let mut samples: Vec<_> = (0..=12u64)
            .map(|step| (step * 5, "n0", "GPU-0", 50, 100.0))
            .collect();
        samples.extend([
            (0, "n1", "GPU-1", 3, 200.0),
            (5, "n1", "GPU-1", 3, 200.0),
            (10, "n1", "GPU-1", 3, 240.0),
            (50, "n1", "GPU-1", 80, 400.0),
            (55, "n1", "GPU-1", 80, 400.0),
            (60, "n1", "GPU-1", 80, 400.0),
        ]);
        samples
    }

    #[test]
    fn a_stall_on_one_node_leaves_the_node_that_kept_reporting_untouched() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        // Every tick claims both nodes, so only the spacing of the samples of
        // `n1` shows that it was not observed.
        let complete_ticks: Vec<_> = (0..=12u64).map(|step| (step * 5, 2, 2, false)).collect();
        let record = write_stall_run(
            tmpdir.path(),
            "9163",
            &one_stalled_node_samples(),
            &complete_ticks,
            60,
        );
        write_sampler_interval(&record, 5);
        let summary = summarize_run_telemetry(&record).expect("summary");
        // n0: 100 W over twelve 5 s pairs                      = 6000 J
        // n1: [0, 5]    0.5 * (200 + 200) * 5                  = 1000 J
        //     [5, 10]   0.5 * (200 + 240) * 5                  = 1100 J
        //     [10, 50]  stalled (40 s > 10 s): 240 W * 5 s     = 1200 J
        //               (a trapezoid would add 0.5 * 640 * 40 = 12 800 J)
        //     [50, 55]  2000 J, [55, 60] 2000 J
        // 13 300 J = 3.6944 Wh over 60 + 25 device-seconds: 156.47 W.
        assert_eq!(summary.gpu_energy_joules, Some(13_300.0));
        assert_eq!(summary.gpu_energy_wh, Some(3.6944));
        assert_eq!(summary.gpu_power_mean_w, Some(156.47));
        assert_eq!(
            summary.gpu_energy_basis.as_deref(),
            Some(
                "trapezoidal_power_draw_w_covered (2 physical GPU(s), 17 intervals, outage_excluded)"
            )
        );
        // n0 is never idle; n1 is idle for 5 + 5 s and one interval of the
        // stalled pair (not the 40 s up to its next sample).
        assert_eq!(summary.idle_gpu_seconds, Some(15.0));
        // The ticks themselves were regular and complete.
        assert_eq!(summary.observed_seconds, 60.0);
        assert_eq!(summary.uncovered_seconds, 0.0);
        assert_eq!(
            summary.allocation_evidence,
            Some(AllocationEvidence::LowerBound),
            "a device that went unobserved for a stretch makes the totals lower bounds"
        );
    }

    #[test]
    fn a_stall_the_ticks_recorded_as_a_missing_node_stays_with_the_node_gap_rule() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        // The ticks from +15 s to +45 s say one of two nodes was missing:
        // the per-node gap rule drops the pair of `n1` around them whole, as
        // it did before the stall rule existed.
        let ticks: Vec<_> = (0..=12u64)
            .map(|step| {
                let missing = (3..=9).contains(&step);
                (step * 5, 2, if missing { 1 } else { 2 }, missing)
            })
            .collect();
        let record = write_stall_run(
            tmpdir.path(),
            "9164",
            &one_stalled_node_samples(),
            &ticks,
            60,
        );
        // n0 6000 J; n1 1000 + 1100 + 2000 + 2000 = 6100 J, nothing for
        // [10, 50]. 12 100 J over 60 + 20 device-seconds: 151.25 W.
        let without_interval = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(without_interval.gpu_energy_joules, Some(12_100.0));
        assert_eq!(without_interval.gpu_power_mean_w, Some(151.25));
        assert_eq!(without_interval.idle_gpu_seconds, Some(10.0));

        write_sampler_interval(&record, 5);
        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(summary.gpu_energy_joules, Some(12_100.0));
        assert_eq!(summary.gpu_power_mean_w, Some(151.25));
        assert_eq!(summary.idle_gpu_seconds, Some(10.0));
        // Seven ticks observed half the allocation for 5 s each.
        assert_eq!(summary.observed_seconds, 42.5);
        assert_eq!(summary.uncovered_seconds, 17.5);
        assert_eq!(
            summary.allocation_evidence,
            Some(AllocationEvidence::LowerBound)
        );
    }

    #[test]
    fn a_stalled_run_is_a_lower_bound_and_its_phase_is_not_fully_observed() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = write_stall_run(
            tmpdir.path(),
            "9165",
            &TEN_MINUTE_STALL_SAMPLES,
            &TEN_MINUTE_STALL_TICKS,
            620,
        );
        write_sampler_interval(&record, 5);
        let summary = summarize_run_telemetry(&record).expect("summary");
        assert_eq!(
            summary.allocation_evidence,
            Some(AllocationEvidence::LowerBound)
        );

        let runtime_state = load_runtime_state_bounded(&record, None);
        let report = crate::job::phases::build_phase_telemetry_report_bounded(
            &record,
            runtime_state.as_ref(),
            None,
            (None, None),
            Some(&summary),
            None,
            false,
        )
        .expect("phase report");
        // The phase that spans the stall observed 25 of its 620 s, exactly
        // what the run summary reports, and its energy and idle time add up
        // to the run totals.
        let stalled_phase = report
            .phases
            .iter()
            .find(|phase| {
                phase.start_unix.is_some_and(|start| start <= 1_765_100_010)
                    && phase.end_unix.is_some_and(|end| end >= 1_765_100_610)
            })
            .expect("a phase spans the stall");
        assert_eq!(stalled_phase.duration_seconds, 620.0);
        assert_eq!(stalled_phase.observed_seconds, 25.0);
        assert_eq!(stalled_phase.uncovered_seconds, 595.0);
        assert_eq!(stalled_phase.coverage_ratio, Some(25.0 / 620.0));
        assert!(stalled_phase.degraded_coverage);
        assert_eq!(stalled_phase.gpu_energy_joules, Some(5600.0));
        assert_eq!(stalled_phase.idle_gpu_seconds, Some(15.0));
        assert!(report.conservation.conserved_within_tolerance);
        assert_eq!(report.conservation.idle_gpu_residual_seconds, Some(0.0));
        assert_eq!(
            report.conservation.partial_coverage_residual_gpu_energy_wh,
            Some(0.0)
        );
    }

    #[test]
    fn regular_ticks_integrate_identically_with_and_without_a_sampler_interval() {
        // A full tick, a half-observed tick, an outage tick and jitter of up
        // to two intervals: no stretch is longer than two intervals.
        let mut events = Vec::new();
        for (offset, observed, degraded) in [
            (0u64, 2u32, false),
            (5, 2, false),
            (10, 1, true),
            (15, 0, true),
            (20, 2, false),
            (30, 2, false),
            (37, 2, false),
            (40, 2, false),
        ] {
            events.push(CoverageEvent {
                ts: 1_765_100_000 + offset,
                ..coverage_tick(
                    "gpu",
                    CollectorCoverageScope::Allocation,
                    2,
                    observed,
                    degraded,
                )
            });
        }
        let mut samples = RecordedTelemetry {
            coverage_events: events,
            meta: Some(sampler_meta(5)),
            ..RecordedTelemetry::default()
        };
        let with_interval =
            integrate_coverage(&TelemetryView::new(&samples, None), &[], &[], Some(45));
        samples.meta = None;
        let without_interval =
            integrate_coverage(&TelemetryView::new(&samples, None), &[], &[], Some(45));
        assert_eq!(
            (with_interval.0.to_bits(), with_interval.1.to_bits()),
            (without_interval.0.to_bits(), without_interval.1.to_bits())
        );
        // 5 + 5 + 2.5 + 0 + 10 + 7 + 3 observed; 2.5 + 5 uncovered, plus the
        // 5 s of wall time after the last tick.
        assert_eq!((with_interval.0, with_interval.1), (32.5, 12.5));
    }

    #[test]
    fn a_stalled_stretch_is_credited_one_interval_at_the_fraction_of_its_tick() {
        assert_eq!(coverage_event_credited_seconds(5, Some(5)), 5);
        assert_eq!(coverage_event_credited_seconds(10, Some(5)), 10);
        assert_eq!(coverage_event_credited_seconds(11, Some(5)), 5);
        assert_eq!(coverage_event_credited_seconds(600, Some(5)), 5);
        assert_eq!(coverage_event_credited_seconds(600, None), 600);
        assert_eq!(coverage_event_credited_seconds(600, Some(0)), 600);
        // The same threshold for a pair of device samples: where the earlier
        // sample stops counting, and whether the pair is a stalled stretch.
        assert_eq!(credited_sample_pair(100, 110, Some(5)), (110, false));
        assert_eq!(credited_sample_pair(100, 111, Some(5)), (105, true));
        assert_eq!(credited_sample_pair(100, 700, Some(5)), (105, true));
        assert_eq!(credited_sample_pair(100, 700, None), (700, false));
        assert_eq!(credited_sample_pair(100, 100, Some(5)), (100, false));

        // A half-observed tick before a stall: half of one interval observed,
        // the other half and the whole rest of the stretch not.
        let events = vec![
            CoverageEvent {
                ts: 1_765_100_000,
                ..coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 1, true)
            },
            complete_gpu_tick(1_765_100_100),
            complete_gpu_tick(1_765_100_105),
        ];
        let samples = RecordedTelemetry {
            coverage_events: events,
            meta: Some(sampler_meta(5)),
            ..RecordedTelemetry::default()
        };
        let integrated = integrate_coverage(&TelemetryView::new(&samples, None), &[], &[], None);
        assert_eq!((integrated.0, integrated.1), (7.5, 97.5));
    }

    #[test]
    fn windowed_utilization_without_a_sampled_interval_in_the_window_is_withheld() {
        // Readings at 0 s and 5 s, then a gap until 100 s: a window over the
        // gap that ends on the 100 s reading saw no sampled interval.
        let series = [(0, 80.0), (5, 80.0), (100, 50.0), (105, 50.0)];
        assert_eq!(summarize_series(&series, Some(5), Some((20, 100))), None);
        // The whole run and a window with sampled intervals keep their values.
        assert!(summarize_series(&series, Some(5), None).is_some());
        let around = summarize_series(&series, Some(5), Some((0, 5))).expect("sampled window");
        assert_eq!(around.mean, Some(80.0));
    }

    #[test]
    fn all_services_ready_waits_for_every_probed_service() {
        use crate::job::runtime_state::ServiceRuntimeStateEntry;
        let entry =
            |name: &str, probe: Option<bool>, ready_at: Option<u64>| ServiceRuntimeStateEntry {
                service_name: name.to_string(),
                readiness_configured: probe,
                ready_at,
                ..ServiceRuntimeStateEntry::default()
            };
        let all_ready = ServiceRuntimeStateFile {
            services: vec![
                entry("cache", Some(true), Some(1_010)),
                entry("inference", Some(true), Some(1_025)),
                entry("benchmark", Some(false), None),
            ],
            ..ServiceRuntimeStateFile::default()
        };
        assert!(!readiness_never_completed(&all_ready));
        assert_eq!(all_services_ready_at(&all_ready), Some(1_025));

        let stuck = ServiceRuntimeStateFile {
            services: vec![
                entry("cache", Some(true), Some(1_010)),
                entry("inference", Some(true), None),
            ],
            ..ServiceRuntimeStateFile::default()
        };
        assert!(readiness_never_completed(&stuck));
        assert_eq!(all_services_ready_at(&stuck), None);
    }

    #[test]
    fn resolve_attempt_disclosure_distinguishes_requeue_from_single_attempt() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = sample_record(tmpdir.path(), "9100", 1_765_093_590);
        let single = ServiceRuntimeStateFile {
            attempt: Some(0),
            is_resume: Some(false),
            ..ServiceRuntimeStateFile::default()
        };
        assert_eq!(
            resolve_attempt_disclosure(&record, Some(&single), None),
            None
        );

        let legacy_one = ServiceRuntimeStateFile {
            attempt: Some(1),
            is_resume: Some(false),
            ..ServiceRuntimeStateFile::default()
        };
        assert_eq!(
            resolve_attempt_disclosure(&record, Some(&legacy_one), None),
            None
        );

        let resumed_export = ServiceRuntimeStateFile {
            attempt: Some(1),
            is_resume: Some(true),
            ..ServiceRuntimeStateFile::default()
        };
        assert_eq!(
            resolve_attempt_disclosure(&record, Some(&resumed_export), None),
            Some((2, 2))
        );
    }

    #[test]
    fn unobserved_tail_legacy_stall_exact_coverage_ratio_and_mig_fractional_ts() {
        // 1. 100 s run with only 0 s & 5 s healthy ticks MUST classify as LowerBound, not Complete.
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let rec_tail = write_stall_run(
            tmpdir.path(),
            "9201",
            &[(0, "n0", "GPU-0", 80, 200.0), (5, "n0", "GPU-0", 80, 200.0)],
            &[(0, 1, 1, false), (5, 1, 1, false)],
            100,
        );
        write_sampler_interval(&rec_tail, 5);
        let tail_summary = summarize_run_telemetry(&rec_tail).expect("tail summary");
        assert_eq!(tail_summary.unobserved_tail_seconds, Some(95));
        assert_eq!(tail_summary.observed_seconds, 5.0);
        assert_eq!(tail_summary.uncovered_seconds, 95.0);
        assert_eq!(
            tail_summary.allocation_evidence,
            Some(AllocationEvidence::LowerBound)
        );

        // 2. Legacy archive without coverage.jsonl applies stall cap and sets LowerBound.
        let rec_legacy =
            write_stall_run(tmpdir.path(), "9202", &TEN_MINUTE_STALL_SAMPLES, &[], 620);
        fs::remove_file(
            tmpdir
                .path()
                .join(".hpc-compose/9202/metrics/coverage.jsonl"),
        )
        .expect("remove coverage.jsonl");
        write_sampler_interval(&rec_legacy, 5);
        let legacy_summary = summarize_run_telemetry(&rec_legacy).expect("legacy summary");
        assert_eq!(legacy_summary.observed_seconds, 25.0);
        assert_eq!(legacy_summary.uncovered_seconds, 595.0);
        assert_eq!(
            legacy_summary.allocation_evidence,
            Some(AllocationEvidence::LowerBound)
        );

        // 3. Preserve the measured ratio. Only the displayed percentage is capped.
        let rec_cap = write_stall_run(
            tmpdir.path(),
            "9203",
            &[
                (0, "n0", "GPU-0", 50, 100.0),
                (500, "n0", "GPU-0", 50, 100.0),
                (999, "n0", "GPU-0", 50, 100.0),
            ],
            &[(0, 1, 1, false), (500, 1, 1, false), (999, 1, 1, false)],
            1000,
        );
        let cap_summary = summarize_run_telemetry(&rec_cap).expect("cap summary");
        assert_eq!(cap_summary.observed_seconds, 999.0);
        assert_eq!(cap_summary.uncovered_seconds, 1.0);
        assert_eq!(cap_summary.coverage_ratio, Some(0.999));
        let mut no_ev_summary = cap_summary.clone();
        no_ev_summary.allocation_evidence = None;
        no_ev_summary.coverage_ratio = Some(1.0);
        assert_eq!(
            allocation_totals_evidence(Some(&no_ev_summary), true),
            (
                AllocationEvidence::LowerBound,
                AllocationEvidence::LowerBound
            )
        );
        assert_eq!(format_uptime_pct_floor(100.0, 0.0), 100.0);
        assert_eq!(format_uptime_pct_floor(100.0, 1.0), 99.9);
        assert_eq!(format_uptime_pct_floor(99.96, 1.0), 99.9);
        assert_eq!(format_uptime_pct_floor(0.29 * 100.0, 5.0), 29.0);
        assert_eq!(format_uptime_pct_floor(f64::NAN, 0.0), 0.0);

        // 4. MIG parent dedup normalizes `:00Z` vs `:00.000Z` to identical Unix seconds.
        let rec_mig = sample_record(tmpdir.path(), "9204", 1_765_093_600);
        let mig_metrics = tmpdir.path().join(".hpc-compose/9204/metrics");
        fs::create_dir_all(&mig_metrics).expect("mig metrics");
        fs::write(
            mig_metrics.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40.000Z\",\"node\":\"n0\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50.000Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\"}\n"
            ),
        )
        .expect("mig gpu.jsonl");
        let mig_summary = summarize_run_telemetry(&rec_mig).expect("mig summary");
        assert_eq!(mig_summary.peak_gpu_memory_mib, Some(10000));
        assert_eq!(mig_summary.gpu_util_pct.expect("util").mean, Some(40.0));
    }

    #[test]
    fn windowed_summary_clips_straddling_intervals_wall_seconds_and_tail() {
        const START: u64 = 1_765_100_000;
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = write_stall_run(
            tmpdir.path(),
            "9205",
            &[
                (0, "n0", "GPU-0", 10, 100.0),
                (10, "n0", "GPU-0", 80, 200.0),
                (20, "n0", "GPU-0", 90, 200.0),
            ],
            &[(0, 1, 1, false), (10, 1, 1, false), (20, 1, 1, false)],
            30,
        );
        // meta.json has last_sampled_at outside the requested [START+5, START+15] window.
        fs::write(
            tmpdir.path().join(".hpc-compose/9205/metrics/meta.json"),
            serde_json::json!({
                "interval_seconds": 10,
                "collectors": [{
                    "name": "gpu",
                    "enabled": true,
                    "available": true,
                    "last_sampled_at": stall_run_iso(20)
                }]
            })
            .to_string(),
        )
        .expect("meta.json");

        // Window [5, 15] straddles [0, 10] and [10, 20], ends BEFORE job_end (30).
        let mid = MeasuredRun::load(&record, true, None, false, Some((START + 5, START + 15)))
            .summary
            .expect("mid window");
        assert_eq!(mid.wall_seconds, Some(10));
        assert_eq!(mid.observed_seconds, 10.0);
        assert_eq!(mid.uncovered_seconds, 0.0);
        assert_eq!(mid.coverage_ratio, Some(1.0));
        assert_eq!(mid.unobserved_tail_seconds, None);
        assert!(!mid.unobserved_tail_known);
        // Straddling GPU util: 5 s at 10% + 5 s at 80% => mean 45.0%.
        assert_eq!(mid.gpu_util_pct.expect("gpu util").mean, Some(45.0));
        // Straddling energy: [5,10] linearly 150->200 W (875 J) + [10,15] 200 W (1000 J) = 1875 J.
        assert_eq!(mid.gpu_energy_joules, Some(1875.0));
        assert_eq!(mid.allocation_evidence, Some(AllocationEvidence::Complete));

        // Window [15, 35] covers job_end (30): wall clips to [15, 30] = 15 s,
        // last_observed_ts = 20, effective end = 30 => unobserved_tail = 10 s.
        let tail = MeasuredRun::load(&record, true, None, false, Some((START + 15, START + 35)))
            .summary
            .expect("tail window");
        assert_eq!(tail.wall_seconds, Some(15));
        assert_eq!(tail.unobserved_tail_seconds, Some(10));
        assert!(tail.unobserved_tail_known);
        assert_eq!(tail.observed_seconds, 5.0);
        assert_eq!(tail.uncovered_seconds, 10.0);
    }

    #[test]
    fn energy_integrated_seconds_and_power_denominator_note_flag_interior_gaps_and_parse_unit_suffixes()
     {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = write_stall_run(tmpdir.path(), "9206", &[], &[], 10);
        let meta: SamplerMetaFile = serde_json::from_str(
            r#"{"sampler_protocol":1,"interval_seconds":10,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
        )
        .expect("meta");

        // Unit-suffixed GPU rows ("85 %", "4096 MiB", "200.0 W") and "[N/A]"
        // parse cleanly, and a gapless run needs no denominator note.
        let clean = RecordedTelemetry::from_lines(
            Some(meta.clone()),
            &[
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"85 %","memory_used_mib":"4096 MiB","memory_total_mib":"81920 MiB","power_draw_w":"200.0 W"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"85 %","memory_used_mib":"4096 MiB","memory_total_mib":"81920 MiB","power_draw_w":"200.0 W"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"[N/A]","memory_used_mib":"n/a","power_draw_w":"[N/A]"}"#.to_string(),
            ],
            &[],
            &[],
        );
        let clean_view = TelemetryView::new(&clean, None);
        let clean_summary =
            summarize_observations(&record, None, None, (None, None), None, &clean_view, None)
                .summary
                .expect("clean summary");
        assert_eq!(
            clean_summary.gpu_util_pct.as_ref().and_then(|d| d.mean),
            Some(85.0)
        );
        assert_eq!(clean_summary.gpu_energy_joules, Some(2000.0));
        assert_eq!(clean_summary.gpu_energy_integrated_seconds(), Some(10.0));
        assert_eq!(clean_summary.power_denominator_note(), None);

        // Explicit interior outage at 10:00:20 (`observed_nodes: 0`) splits the
        // sample pair (10:00:10, 10:00:30), so trapezoidal power integrates
        // [0, 10] + [30, 40] = 20s while coverage credits [0, 10] + [10, 20] + [30, 40] = 30s.
        let gapped = RecordedTelemetry::from_lines(
            Some(meta),
            &[
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:30Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:40Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
            ],
            &[],
            &[
                r#"{"ts":1775815200,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815210,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815220,"collector":"gpu","scope":"unknown","expected_nodes":1,"observed_nodes":0,"degraded":true,"reason":"sampler_timeout"}"#.to_string(),
                r#"{"ts":1775815230,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815240,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
            ],
        );
        let gapped_view = TelemetryView::new(&gapped, None);
        let gapped_summary =
            summarize_observations(&record, None, None, (None, None), None, &gapped_view, None)
                .summary
                .expect("gapped summary");
        assert_eq!(gapped_summary.observed_seconds, 30.0);
        assert_eq!(gapped_summary.gpu_energy_integrated_seconds(), Some(20.0));
        let note = gapped_summary
            .power_denominator_note()
            .expect("expected denominator note when integrated < observed");
        assert!(note.contains("20s") && note.contains("30s"), "{note}");
    }

    #[test]
    fn multi_gpu_summary_tracks_peak_fleet_memory_and_compares_paired_wall_seconds_not_gpu_seconds()
    {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = write_stall_run(tmpdir.path(), "9207", &[], &[], 10);
        let meta: SamplerMetaFile = serde_json::from_str(
            r#"{"sampler_protocol":1,"interval_seconds":10,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
        )
        .expect("meta");

        // Gapless 4-GPU run for 20s wall: 4 * 20s = 80 GPU-seconds, 20s paired wall-seconds.
        // GPU 0..3 hold 10000, 12000, 15000, 20000 MiB at tick 1 -> single-GPU peak 20000, fleet peak 57000.
        let clean_multi = RecordedTelemetry::from_lines(
            Some(meta.clone()),
            &[
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","memory_used_mib":"10000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","memory_used_mib":"12000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"2","uuid":"GPU-2","utilization_gpu":"80","memory_used_mib":"15000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"3","uuid":"GPU-3","utilization_gpu":"80","memory_used_mib":"20000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","memory_used_mib":"8000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","memory_used_mib":"8000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"2","uuid":"GPU-2","utilization_gpu":"80","memory_used_mib":"8000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"3","uuid":"GPU-3","utilization_gpu":"80","memory_used_mib":"8000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:20Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","memory_used_mib":"5000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:20Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","memory_used_mib":"5000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:20Z","node":"n0","index":"2","uuid":"GPU-2","utilization_gpu":"80","memory_used_mib":"5000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:20Z","node":"n0","index":"3","uuid":"GPU-3","utilization_gpu":"80","memory_used_mib":"5000","power_draw_w":"200.0"}"#.to_string(),
            ],
            &[],
            &[],
        );
        let view = TelemetryView::new(&clean_multi, None);
        let summary = summarize_observations(&record, None, None, (None, None), None, &view, None)
            .summary
            .expect("summary");
        assert_eq!(summary.peak_gpu_memory_mib, Some(20_000));
        assert_eq!(summary.peak_fleet_gpu_memory_mib, Some(57_000));
        assert_eq!(summary.observed_seconds, 20.0);
        assert_eq!(summary.gpu_energy_integrated_seconds(), Some(80.0));
        assert_eq!(summary.gpu_power_paired_wall_seconds, Some(20.0));
        assert_eq!(
            summary.power_denominator_note(),
            None,
            "gapless multi-GPU run must not emit a bogus GPU-seconds vs wall-seconds note"
        );

        // Gapped 2-GPU run: 30s wall observed, 20s paired wall (40 GPU-seconds!).
        // Must STILL emit the gap note (comparing 20s paired wall vs 30s observed wall).
        let gapped_multi = RecordedTelemetry::from_lines(
            Some(meta),
            &[
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:30Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:30Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:40Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:40Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
            ],
            &[],
            &[
                r#"{"ts":1775815200,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815210,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815220,"collector":"gpu","scope":"unknown","expected_nodes":1,"observed_nodes":0,"degraded":true,"reason":"sampler_timeout"}"#.to_string(),
                r#"{"ts":1775815230,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815240,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
            ],
        );
        let gapped_view = TelemetryView::new(&gapped_multi, None);
        let gapped_summary =
            summarize_observations(&record, None, None, (None, None), None, &gapped_view, None)
                .summary
                .expect("gapped multi summary");
        assert_eq!(gapped_summary.observed_seconds, 30.0);
        assert_eq!(gapped_summary.gpu_power_paired_wall_seconds, Some(20.0));
        let note = gapped_summary
            .power_denominator_note()
            .expect("gapped multi-GPU run must report paired wall-seconds shortfall");
        assert!(note.contains("20s") && note.contains("30s"), "{note}");
    }

    #[test]
    fn primary_collector_sample_count_uses_min_per_node_on_staggered_multinode_runs() {
        // 4 nodes × 8 staggered timestamps = 32 global distinct timestamps,
        // but each node only recorded 8 samples (< 11 -> undersampled).
        let mut staggered_gpu = Vec::new();
        for node_idx in 0..4_u64 {
            for tick in 0..8_u64 {
                let offset = tick * 30 + node_idx;
                let ts = format!("2026-04-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
                staggered_gpu.push(
                    serde_json::from_value::<GpuDeviceSampleRow>(serde_json::json!({
                        "sampled_at": ts,
                        "node": format!("gpu-{node_idx:02}"),
                        "index": "0",
                        "uuid": format!("GPU-{node_idx}"),
                        "utilization_gpu": "80",
                        "power_draw_w": "200.0"
                    }))
                    .expect("gpu row"),
                );
            }
        }
        assert_eq!(primary_collector_sample_count(&staggered_gpu, &[]), 8);
        assert!(is_undersampled_for_energy(8, 30, Some(240)));

        // Asymmetric per-node counts take the conservative minimum (5 on gpu-01 vs 12 on gpu-00).
        let mut asymmetric_gpu = Vec::new();
        for tick in 0..12_u64 {
            let ts = format!(
                "2026-04-10T10:{:02}:{:02}Z",
                (tick * 5) / 60,
                (tick * 5) % 60
            );
            asymmetric_gpu.push(
                serde_json::from_value::<GpuDeviceSampleRow>(serde_json::json!({
                    "sampled_at": ts,
                    "node": "gpu-00",
                    "index": "0",
                    "utilization_gpu": "70"
                }))
                .expect("gpu-00 row"),
            );
            if tick < 5 {
                asymmetric_gpu.push(
                    serde_json::from_value::<GpuDeviceSampleRow>(serde_json::json!({
                        "sampled_at": ts,
                        "node": "gpu-01",
                        "index": "0",
                        "utilization_gpu": "70"
                    }))
                    .expect("gpu-01 row"),
                );
            }
        }
        assert_eq!(primary_collector_sample_count(&asymmetric_gpu, &[]), 5);

        // Legacy rows without non-empty node names fall back to global distinct count.
        let nameless_gpu: Vec<GpuDeviceSampleRow> = (0..6_u64)
            .map(|tick| {
                let ts = format!("2026-04-10T10:00:{:02}Z", tick * 5);
                serde_json::from_value(serde_json::json!({
                    "sampled_at": ts,
                    "node": if tick % 2 == 0 { None } else { Some("   ") },
                    "index": "0",
                    "utilization_gpu": "50"
                }))
                .expect("nameless gpu row")
            })
            .collect();
        assert_eq!(primary_collector_sample_count(&nameless_gpu, &[]), 6);

        // CPU-only fallback also uses minimum per-node distinct timestamps.
        let mut staggered_cpu = Vec::new();
        for node_idx in 0..4_u64 {
            for tick in 0..8_u64 {
                let offset = tick * 30 + node_idx;
                let ts = format!("2026-04-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
                staggered_cpu.push(
                    serde_json::from_value::<CpuSampleRow>(serde_json::json!({
                        "sampled_at": ts,
                        "node": format!("cpu-{node_idx:02}"),
                        "cpu_util_pct": 42.0
                    }))
                    .expect("cpu row"),
                );
            }
        }
        assert_eq!(primary_collector_sample_count(&[], &staggered_cpu), 8);
    }

    #[test]
    fn shared_coverage_fraction_quantile_and_stall_helpers_cover_boundary_cases() {
        let full = CoverageEvent {
            ts: 100,
            collector: "gpu".into(),
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 4,
            observed_nodes: 4,
            degraded: false,
            reason: None,
        };
        assert_eq!(coverage_event_observed_fraction(&full), 1.0);

        let partial = CoverageEvent {
            observed_nodes: 2,
            degraded: true,
            ..full.clone()
        };
        assert_eq!(coverage_event_observed_fraction(&partial), 0.5);

        let unknown_scope = CoverageEvent {
            scope: CollectorCoverageScope::Unknown,
            observed_nodes: 2,
            degraded: true,
            ..full.clone()
        };
        assert_eq!(coverage_event_observed_fraction(&unknown_scope), 0.0);

        let zero_nodes = CoverageEvent {
            observed_nodes: 0,
            degraded: true,
            ..full
        };
        assert_eq!(coverage_event_observed_fraction(&zero_nodes), 0.0);

        assert_eq!(time_weighted_quantile(&[], 0.95), None);
        assert_eq!(
            time_weighted_quantile(&[(10.0, 0.0), (20.0, -5.0)], 0.5),
            None
        );
        let pairs = [(80.0, 10.0), (20.0, 80.0), (95.0, 10.0)];
        assert_eq!(time_weighted_quantile(&pairs, 0.50), Some(20.0));
        assert_eq!(time_weighted_quantile(&pairs, 0.85), Some(80.0));
        assert_eq!(time_weighted_quantile(&pairs, 0.95), Some(95.0));

        assert_eq!(credited_stretch_f64(0.0, 5.0), 0.0);
        assert_eq!(credited_stretch_f64(-3.0, 5.0), 0.0);
        assert_eq!(credited_stretch_f64(10.0, 5.0), 10.0);
        assert_eq!(credited_stretch_f64(10.01, 5.0), 5.0);
        assert_eq!(credited_stretch_f64(600.0, 5.0), 5.0);
        assert_eq!(credited_stretch_f64(600.0, 0.0), 600.0);
    }
}
