//! One derivation of the facts a recorded run's telemetry supports: time
//! bounds, coverage windows, the time-aligned fleet series, fleet capacity,
//! sampling density, per-device utilization, declared phase intervals, and
//! the heuristic pattern findings.
//!
//! Every presentation surface (the HTML report, the SVG figure, the
//! comparison report, and the `watch` TUI) takes these numbers from here, so
//! two surfaces never state different values for the same run.
//! [`derive_run_telemetry`] is pure; [`load_run_telemetry`] reads the tracked
//! files of one job through the bounded job-layer loaders and then derives.

mod brief;
mod devices;
mod health;
mod load;
mod requested;
mod series;
mod uptime;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use serde::Serialize;

use super::patterns::{
    DeviceActiveMean, PatternFinding, analyze_telemetry_patterns, device_active_means,
};
use crate::job::{
    AllocationEvidence, CoverageEvent, CpuSampleRow, DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
    GpuDeviceSampleRow, format_uptime_pct_floor,
};

#[cfg(test)]
pub(crate) use brief::STATUS_PATTERN_FINDINGS_MAX;
pub(crate) use brief::{PatternBriefInputs, TelemetryBriefInputs, telemetry_brief};
pub(crate) use devices::{
    device_display_name, device_index_number, device_key_for_row, physical_gpu_count,
};
pub(crate) use health::{
    CpuUtilizationBreakdown, RunHealth, RunHealthInput, RunHealthTone, SamplingAdequacy,
    SamplingAdequacyTier, assess_sampling_adequacy, derive_cpu_breakdown, derive_run_health,
    is_cpu_only_job, node_cpu_label,
};
pub(crate) use load::{
    LoadedRunTelemetry, RunTelemetryHeadline, declared_idle_gpu_intervals,
    declared_idle_gpu_intervals_from_events, load_run_telemetry, load_run_telemetry_in_window,
    run_telemetry_from_measurement,
};
pub(crate) use requested::{
    RequestedVsUsedOptions, RequestedVsUsedSummary, derive_requested_vs_used,
    metrics_explicitly_off, work_end_unix,
};
pub(crate) use uptime::{
    best_observed_fraction, compute_telemetry_uptime, coverage_at, tick_has_partial_node_coverage,
    window_is_partial,
};

pub(crate) use crate::job::{
    MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO, MIN_COMPARABLE_SAMPLE_COUNT,
    undersampled_comparison_reason,
};

/// Sampler interval assumed when neither the phase report nor the sampler
/// metadata records one.
pub(crate) const DEFAULT_SAMPLER_INTERVAL_SECONDS: u64 = 5;

/// Inclusive time span of consecutive observations reduced to one chart point.
#[derive(Debug, Clone, Copy, Serialize, PartialEq)]
pub(crate) struct TickBucket {
    pub(crate) start_unix: u64,
    pub(crate) end_unix: u64,
    /// At least one contributing sample covered only part of the fleet.
    pub(crate) partial_coverage: bool,
}

/// One time-aligned fleet telemetry sample point (with `None` explicitly marking
/// unobserved gaps so charts never bridge outages).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct AlignedTick {
    /// Sample time in unix seconds (the bucket's middle sample when
    /// pre-bucketed).
    pub(crate) ts_unix: u64,
    /// Original observations behind this midpoint. Absent for raw samples and gaps.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) bucket: Option<TickBucket>,
    /// Seconds after the first recorded fact of the run.
    pub(crate) rel_s: f64,
    /// Mean utilization across the GPUs that reported at this tick.
    pub(crate) gpu_util_mean_pct: Option<f64>,
    /// Lowest per-GPU utilization at this tick.
    pub(crate) gpu_util_min_pct: Option<f64>,
    /// Highest per-GPU utilization at this tick.
    pub(crate) gpu_util_max_pct: Option<f64>,
    /// GPU memory in use, summed over the fleet.
    pub(crate) vram_used_mib: Option<f64>,
    /// Board power draw, summed over the physical GPUs.
    pub(crate) gpu_power_total_w: Option<f64>,
    /// Mean host CPU utilization across the nodes that reported.
    pub(crate) cpu_util_mean_pct: Option<f64>,
}

impl AlignedTick {
    pub(crate) fn start_unix(&self) -> u64 {
        self.bucket.map_or(self.ts_unix, |bucket| bucket.start_unix)
    }

    pub(crate) fn end_unix(&self) -> u64 {
        self.bucket.map_or(self.ts_unix, |bucket| bucket.end_unix)
    }

    /// True only for an explicit all-`None` gap marker across all six plotted
    /// metric fields.
    pub(crate) fn is_gap_marker(&self) -> bool {
        self.gpu_util_mean_pct.is_none()
            && self.gpu_util_min_pct.is_none()
            && self.gpu_util_max_pct.is_none()
            && self.vram_used_mib.is_none()
            && self.gpu_power_total_w.is_none()
            && self.cpu_util_mean_pct.is_none()
    }

    pub(crate) fn has_partial_node_coverage(&self, windows: &[CoverageWindow], best: f64) -> bool {
        self.bucket.map_or_else(
            || tick_has_partial_node_coverage(windows, best, self.ts_unix),
            |bucket| bucket.partial_coverage,
        )
    }
}

/// Evidence classes for the two allocation-wide totals (integrated GPU energy
/// and idle GPU time): complete, lower bound, or partial node scope.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub(crate) struct TotalsEvidence {
    /// Evidence for the integrated GPU energy.
    pub(crate) gpu_energy: AllocationEvidence,
    /// Evidence for the idle GPU time.
    pub(crate) idle_gpu: AllocationEvidence,
}

impl TotalsEvidence {
    /// Reduces the energy and idle-GPU evidence classes conservatively:
    /// partial node scope dominates lower bound, which dominates complete.
    #[must_use]
    pub(crate) const fn overall(self) -> AllocationEvidence {
        if matches!(self.gpu_energy, AllocationEvidence::PartialNodeScope)
            || matches!(self.idle_gpu, AllocationEvidence::PartialNodeScope)
        {
            AllocationEvidence::PartialNodeScope
        } else if matches!(self.gpu_energy, AllocationEvidence::LowerBound)
            || matches!(self.idle_gpu, AllocationEvidence::LowerBound)
        {
            AllocationEvidence::LowerBound
        } else {
            AllocationEvidence::Complete
        }
    }
}

/// One coverage window `[start_unix, end_unix]` with observed node fraction
/// `0.0..=1.0`.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct CoverageWindow {
    /// Time of the coverage event that opens the window, in unix seconds.
    pub(crate) start_unix: u64,
    /// Time of the next coverage event, or the end of the run.
    pub(crate) end_unix: u64,
    /// `start_unix` in seconds after the first recorded fact of the run.
    pub(crate) start_rel_s: f64,
    /// `end_unix` in seconds after the first recorded fact of the run.
    pub(crate) end_rel_s: f64,
    /// Share of the expected nodes that reported: 1 when all did, 0 for an
    /// outage, in between when only some did.
    pub(crate) observed_fraction: f64,
    /// Collector the window describes (`gpu`, else the first by name).
    pub(crate) collector: String,
    /// Coverage scope the collector reported, such as `allocation`.
    pub(crate) scope: String,
    /// True when the collector marked the tick as degraded.
    pub(crate) degraded: bool,
    /// Collector's reason for a degraded tick.
    pub(crate) reason: Option<String>,
}

/// How densely the sampler observed the run, so every chart can state what it
/// cannot resolve.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct SamplingSummary {
    /// Configured sampler interval in seconds.
    pub(crate) nominal_dt_s: u64,
    /// Median spacing between consecutive samples of one node (0 with fewer
    /// than two samples).
    pub(crate) median_dt_s: f64,
    /// Largest spacing between consecutive samples of one node.
    pub(crate) max_dt_s: f64,
    /// Distinct sample timestamps of the primary collector (GPU, else CPU).
    pub(crate) sample_count: usize,
    /// Shortest period the sampler can resolve: twice the nominal interval.
    pub(crate) nyquist_period_s: f64,
    /// Observed share of expected node-time, in percent.
    pub(crate) telemetry_uptime_pct: Option<f64>,
    /// Longest stretch without samples: a zero-coverage window or a missed
    /// stretch between two samples more than two intervals apart.
    pub(crate) largest_gap_s: f64,
    /// Distinct nodes that reported samples.
    pub(crate) observed_nodes: usize,
}

/// Observed utilization samples of one physical GPU or MIG slice.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DeviceSeries {
    /// Node the device sits on (empty when the sampler recorded none).
    pub(crate) node: String,
    /// Stable device key, see [`device_key_for_row`]: the identity of the
    /// device. Not what a person reads; that is `name`.
    pub(crate) device: String,
    /// Name a person reads for the device, such as `GPU 2`, see
    /// [`device_display_name`]. A MIG slice that names its board reads
    /// `<board name> slice <n>`.
    pub(crate) name: String,
    /// Recorded index of the device on its node as a number, see
    /// [`device_index_number`]: where the device is listed
    /// ([`super::patterns::device_listing_order`]). A MIG slice has the number of its board.
    pub(crate) index: Option<u64>,
    /// `(unix seconds, utilization %)`, sorted by time.
    pub(crate) samples: Vec<(u64, f64)>,
}

/// A MIG-enabled physical GPU: a board that MIG slice rows name as their
/// parent. NVML reports no utilization for such a board itself; its memory and
/// board power are still its own readings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MigBoard {
    /// Node the board sits on (empty when the sampler recorded none).
    pub(crate) node: String,
    /// Device key of the board, as in [`DeviceSeries::device`].
    pub(crate) device: String,
    /// Distinct slices of the board per recorded slice profile (`3g.40gb`),
    /// sorted by profile. A slice without a recorded profile is left out.
    pub(crate) slices_by_profile: Vec<(String, usize)>,
}

/// Fleet capacity (sums over GPUs) at one sample timestamp.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct FleetCapacity {
    /// GPU memory capacity, summed over the fleet.
    pub(crate) vram_total_mib: Option<f64>,
    /// Board power limit, summed over the physical GPUs.
    pub(crate) power_limit_w: Option<f64>,
}

/// One declared phase interval paired from a `phase.entered` and a
/// `phase.exited` event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PhaseInterval {
    /// Declared phase name.
    pub(crate) name: String,
    /// Phase track; `main` unless the event names another.
    pub(crate) track: String,
    /// Time of the `phase.entered` event, in unix seconds.
    pub(crate) start_unix: u64,
    /// Exit time, or the end of the run for a phase that never exited.
    pub(crate) end_unix: u64,
    /// The phase declared an idle GPU as expected.
    pub(crate) expect_idle_gpu: bool,
    /// The phase declared an idle CPU as expected.
    pub(crate) expect_idle_cpu: bool,
}

impl PhaseInterval {
    /// `(start, end)` in seconds after `t0_unix`.
    #[must_use]
    pub(crate) fn rel_window(&self, t0_unix: u64) -> (f64, f64) {
        (
            self.start_unix.saturating_sub(t0_unix) as f64,
            self.end_unix.saturating_sub(t0_unix) as f64,
        )
    }
}

/// Raw telemetry of one run plus the few run-level facts the derivation needs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RunTelemetryInput<'a> {
    /// Rows of `gpu.jsonl`: one per device and sample.
    pub(crate) gpu_rows: &'a [GpuDeviceSampleRow],
    /// Rows of `cpu.jsonl`: one per node and sample.
    pub(crate) cpu_rows: &'a [CpuSampleRow],
    /// Per-tick coverage events of every collector.
    pub(crate) coverage_events: &'a [CoverageEvent],
    /// Unix time of the first recorded fact of the run.
    pub(crate) t0_unix: u64,
    /// Unix time of the last recorded fact of the run.
    pub(crate) t_end_unix: u64,
    /// Configured sampler interval in seconds.
    pub(crate) interval_seconds: u64,
    /// Sampler interval the sampler metadata records, `None` without
    /// metadata. Decides where a stretch between two coverage events is a
    /// sampler stall; an assumed default never does.
    pub(crate) sampler_interval_seconds: Option<u64>,
    /// Run-level observed share of expected node-time (`0.0..=1.0`) from the
    /// run telemetry summary.
    pub(crate) coverage_ratio: Option<f64>,
    /// `(start, end)` in seconds after `t0_unix` of the phases that declared
    /// an idle GPU as expected; they never count against the run.
    pub(crate) declared_idle_gpu_windows: &'a [(f64, f64)],
}

/// Distribution summaries of the full-resolution fleet series plus device capacities.
///
/// Percentiles (`gpu_p50`/`gpu_p95`, `power_p50`/`power_p95`, `cpu_p50`/`cpu_p95`)
/// use the single time-weighted interval definition shared with
/// `job::telemetry_summary`. VRAM GiB fields keep 4 decimals so
/// single-decimal display formatting never suffers double rounding.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub(crate) struct MetricPercentiles {
    pub(crate) gpu_p50: Option<f64>,
    pub(crate) gpu_p95: Option<f64>,
    pub(crate) gpu_peak: Option<f64>,
    /// Peak fleet VRAM in use (sum over GPUs) in MiB (unrounded source for
    /// single-step display formatting via [`format_mib_as_gib`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) vram_used_peak_mib: Option<f64>,
    /// Fleet VRAM capacity (sum over GPUs) in MiB.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) vram_total_mib: Option<f64>,
    /// Peak fleet VRAM in use (sum over GPUs) in GiB.
    pub(crate) vram_used_peak_gib: Option<f64>,
    /// Fleet VRAM capacity (sum over GPUs) in GiB.
    pub(crate) vram_total_gib: Option<f64>,
    pub(crate) power_p50: Option<f64>,
    pub(crate) power_p95: Option<f64>,
    pub(crate) power_peak: Option<f64>,
    /// Fleet board power limit (sum over GPUs) in watts.
    pub(crate) power_limit_w: Option<f64>,
    pub(crate) cpu_p50: Option<f64>,
    pub(crate) cpu_p95: Option<f64>,
    pub(crate) cpu_peak: Option<f64>,
}

/// Converts MiB to GiB and formats with `decimals` decimal places in a single
/// rounding step (avoiding `round2` followed by `{:.1}` double rounding).
#[must_use]
pub(crate) fn format_mib_as_gib(mib: f64, decimals: usize) -> String {
    let gib = mib / 1024.0;
    let normalized = if gib == 0.0 { 0.0 } else { gib };
    format!("{normalized:.decimals$}")
}

/// Everything derived from the raw telemetry of one run.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RunTelemetry {
    /// Contiguous coverage windows of the primary collector, sorted by start.
    pub(crate) coverage_windows: Vec<CoverageWindow>,
    /// Contiguous coverage windows of the `cpu` collector, sorted by start;
    /// empty when it recorded no coverage event.
    pub(crate) cpu_coverage_windows: Vec<CoverageWindow>,
    /// Time-aligned fleet series with explicit gap markers.
    pub(crate) ticks: Vec<AlignedTick>,
    /// True when `ticks` holds buckets instead of one entry per sample.
    pub(crate) prebucketed: bool,
    /// Distinct sample timestamps before any pre-bucketing.
    pub(crate) raw_tick_count: usize,
    /// Distributions from the original observations, before display reduction.
    pub(crate) percentiles: MetricPercentiles,
    /// Fleet capacity per sample timestamp (unix seconds).
    pub(crate) fleet_capacity: BTreeMap<u64, FleetCapacity>,
    /// How densely the sampler observed the run.
    pub(crate) sampling: SamplingSummary,
    /// Observed utilization per device, in listing order
    /// ([`super::patterns::device_listing_order`]).
    pub(crate) device_series: Vec<DeviceSeries>,
    /// The MIG-enabled boards of the run, sorted by node, then device.
    pub(crate) mig_boards: Vec<MigBoard>,
    /// Tick spacing the pattern detectors ran with: the sampler interval, or
    /// the median bucket spacing of a pre-bucketed run.
    pub(crate) pattern_interval_seconds: u64,
    /// Telemetry pattern findings, most severe first.
    pub(crate) findings: Vec<PatternFinding>,
    /// Mean and p95 utilization of every device over the active window of
    /// the run: the per-device numbers the uneven-GPU-utilization finding
    /// quotes, see [`device_active_means`].
    pub(crate) device_active_means: Vec<DeviceActiveMean>,
}

/// Derives every telemetry fact of one run from its raw rows, without I/O.
///
/// This is the only place that runs the pattern detectors over a whole
/// recorded run: with the job layer's idle threshold
/// ([`DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT`]) and the declared-idle GPU
/// windows of `input`.
#[must_use]
pub(crate) fn derive_run_telemetry(input: &RunTelemetryInput<'_>) -> RunTelemetry {
    let coverage_windows = uptime::build_coverage_windows(
        input.coverage_events,
        input.t0_unix,
        input.t_end_unix,
        input.sampler_interval_seconds,
    );
    let cpu_coverage_windows = uptime::build_cpu_coverage_windows(
        input.coverage_events,
        input.t0_unix,
        input.t_end_unix,
        input.sampler_interval_seconds,
    );
    let aligned = series::build_aligned_ticks(
        input.gpu_rows,
        input.cpu_rows,
        &coverage_windows,
        input.t0_unix,
        input.interval_seconds,
        input.sampler_interval_seconds,
    );
    let fleet_capacity = aligned.fleet_capacity;
    let telemetry_uptime_pct = input
        .coverage_ratio
        .map(|ratio| format_uptime_pct_floor(ratio * 100.0, 0.0));
    let sampling = series::build_sampling_summary(
        input.gpu_rows,
        input.cpu_rows,
        &coverage_windows,
        input.interval_seconds,
        telemetry_uptime_pct,
    );
    let device_series = devices::build_device_series(input.gpu_rows);
    let pattern_interval_seconds = if aligned.prebucketed {
        series::median_tick_spacing(&aligned.ticks).unwrap_or(input.interval_seconds)
    } else {
        input.interval_seconds
    };
    let (pattern_ticks, device_points) = series::build_pattern_inputs(
        &aligned.ticks,
        &fleet_capacity,
        &device_series,
        &coverage_windows,
        input.t0_unix,
        pattern_interval_seconds,
    );
    let findings = analyze_telemetry_patterns(
        &pattern_ticks,
        &device_points,
        pattern_interval_seconds,
        DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        input.declared_idle_gpu_windows,
    );
    let device_active_means = device_active_means(
        &pattern_ticks,
        &device_points,
        DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        input.declared_idle_gpu_windows,
    );
    RunTelemetry {
        coverage_windows,
        cpu_coverage_windows,
        ticks: aligned.ticks,
        prebucketed: aligned.prebucketed,
        raw_tick_count: aligned.raw_tick_count,
        percentiles: aligned.percentiles,
        fleet_capacity,
        sampling,
        device_series,
        mig_boards: devices::build_mig_boards(input.gpu_rows),
        pattern_interval_seconds,
        findings,
        device_active_means,
    }
}

/// Parses one sampler metric (`"85"`, `"85 %"`, `"4096 MiB"`, `"185.5 W"`);
/// empty and not-available values yield `None`. Delegates to the single
/// typed parser in `job::sampler_protocol`.
#[cfg(test)]
pub(crate) fn parse_metric_f64(raw: Option<&str>) -> Option<f64> {
    GpuDeviceSampleRow::parse_metric_reading(raw).value()
}

/// Linear-interpolated percentile (`p` in `0..=100`) of unsorted values.
pub(crate) fn percentile_linear(values: &[f64], p: f64) -> Option<f64> {
    let mut sorted: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
    sorted.sort_by(f64::total_cmp);
    sorted_percentile(&sorted, p)
}

pub(super) fn sorted_percentile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = (p.clamp(0.0, 100.0) / 100.0) * (sorted.len() - 1) as f64;
    let lower = rank.floor() as usize;
    let upper = rank.ceil() as usize;
    let fraction = rank - lower as f64;
    Some(sorted[lower] + (sorted[upper] - sorted[lower]) * fraction)
}

/// Rounds to two decimals, normalizing negative zero.
pub(crate) fn round2(v: f64) -> f64 {
    let r = (v * 100.0).round() / 100.0;
    if r == 0.0 { 0.0 } else { r }
}

/// Rounds to four decimals, normalizing negative zero.
pub(crate) fn round4(v: f64) -> f64 {
    let r = (v * 10_000.0).round() / 10_000.0;
    if r == 0.0 { 0.0 } else { r }
}
