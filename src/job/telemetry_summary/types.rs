//! Public data models, sampling-adequacy thresholds, and allocation-evidence
//! helpers for deterministic run-level telemetry rollups.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::job::sampler_protocol::{CpuSampleRow, GpuDeviceSampleRow};
use crate::time_util::parse_rfc3339_utc_unix;

use super::round2;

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
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct UtilizationSummary {
    /// Minimum observed utilization percentage across the series or window.
    pub min: Option<f64>,
    /// Time-weighted mean utilization percentage across observed intervals.
    pub mean: Option<f64>,
    /// Time-weighted 95th-percentile utilization percentage across observed intervals.
    pub p95: Option<f64>,
    /// Maximum observed utilization percentage across the series or window.
    pub max: Option<f64>,
    /// Number of observed samples contributing to this utilization summary.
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
pub(in crate::job) fn coverage_ratio(observed: f64, uncovered: f64) -> Option<f64> {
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
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct RunTelemetrySummary {
    /// Total node-weighted seconds observed by the selected telemetry collector.
    pub observed_seconds: f64,
    /// Total seconds during the run or window that were unobserved or degraded.
    pub uncovered_seconds: f64,
    /// Fraction of accounted run duration with telemetry coverage (`0.0..=1.0`).
    pub coverage_ratio: Option<f64>,
    /// How far allocation-wide totals (idle GPU time, energy) are supported by
    /// the recorded coverage; absent when no per-tick coverage events exist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allocation_evidence: Option<AllocationEvidence>,
    /// Time-weighted host CPU utilization summary across observed intervals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_util_pct: Option<UtilizationSummary>,
    /// Time-weighted GPU utilization summary across observed intervals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<UtilizationSummary>,
    /// Highest single-device GPU memory usage observed across the run, in MiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_gpu_memory_mib: Option<u64>,
    /// Peak summed GPU memory across all active devices in a single sampling tick (MiB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_fleet_gpu_memory_mib: Option<u64>,
    /// Integrated device-seconds with GPU utilization at or below `idle_gpu_threshold_pct`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_seconds: Option<f64>,
    /// GPU utilization percentage threshold used to classify idle intervals.
    pub idle_gpu_threshold_pct: f64,
    /// Human-readable methodology and device/interval basis for `idle_gpu_seconds`.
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
    /// Seconds elapsed between job submission and allocation start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_wait_seconds: Option<u64>,
    /// Seconds elapsed between first service start and all probed services becoming ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_to_ready_seconds: Option<u64>,
    /// Elapsed execution wall duration in seconds (clipped when windowed).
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
    /// integration.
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
    /// trapezoidal energy integration). Compares wall-seconds against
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
pub(in crate::job) struct RunRollup {
    pub(in crate::job) summary: Option<RunTelemetrySummary>,
    /// Unclipped bounds used for both Rust and browser integration.
    pub(in crate::job) execution_span: Option<(u64, u64)>,
}
