//! Project measured and sampled telemetry into bounded histories and display evidence.

use super::text::sanitize_plain_text;
use crate::insight::patterns::{
    DevicePoint, PatternFinding, PatternTick, analyze_telemetry_patterns,
};
use crate::insight::run_telemetry::{
    CoverageWindow, LoadedRunTelemetry, PhaseInterval, RunTelemetryHeadline,
    best_observed_fraction, compute_telemetry_uptime, load_run_telemetry, parse_metric_f64,
    percentile_linear, window_is_partial,
};
use crate::job::measurements::{
    AllocationEvidence, CollectorCoverageScope, CollectorCoverageSummary, CoverageEvent,
    DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT, GpuDeviceSampleRow, GpuNodeSummary, StatsSnapshot,
    UtilizationSummary, allocation_totals_evidence, collector_coverage_summaries,
    coverage_event_credited_seconds, summarize_gpu_rows, telemetry_coverage_warnings,
};
use crate::job::observations::{PsSnapshot, parse_scheduler_timestamp};
use crate::job::repository::SubmissionRecord;
use crate::spec::MetricsCollector;
use crate::time_util::parse_rfc3339_utc_unix;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;

/// Telemetry history buckets kept in memory. When the run outgrows this,
/// adjacent buckets merge pairwise, so the history always spans the whole
/// run at a coarser resolution instead of dropping its start.
pub(super) const TELEMETRY_RING_CAPACITY: usize = 240;
/// Per-device utilization readings kept per telemetry bucket.
pub(super) const MAX_TICK_DEVICES: usize = 64;

/// Seconds of raw sampler ticks kept beside the whole-run history, for the
/// `last 15 min` and `last 5 min` chart windows.
pub(super) const TELEMETRY_RECENT_SECONDS: u64 = 15 * 60;

/// One-shot terminal telemetry summary computed once when a job finishes
/// (or when inspecting an offline archive), avoiding per-tick JSONL re-parsing.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct WatchTerminalSummary {
    pub(super) duration_seconds: Option<u64>,
    pub(super) gpu_energy_wh: Option<f64>,
    pub(super) gpu_idle_seconds: Option<u64>,
    /// Share of the run the sampler observed, in percent.
    pub(super) uptime_pct: Option<f64>,
    /// Seconds of the run with no telemetry.
    pub(super) gap_seconds: Option<u64>,
    pub(super) supports_allocation_conclusions: Option<bool>,
    /// Allocation evidence class for `gpu_energy_wh` (populated from `allocation_totals_evidence`).
    pub(super) energy_evidence: Option<AllocationEvidence>,
    /// Allocation evidence class for `gpu_idle_seconds` (populated from `allocation_totals_evidence`).
    pub(super) idle_evidence: Option<AllocationEvidence>,
}

/// Utilization of one GPU in a telemetry history bucket.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct TickDevice {
    /// Node the device sits on.
    pub(super) node: String,
    /// Identity of the device on its node: its index, else its UUID, else
    /// its position in the tick. Never shown to a person; see `name`.
    pub(super) device: String,
    /// Name shown to a person, such as `GPU 2`.
    pub(super) name: String,
    /// Index of the device as a number, which orders a list of devices.
    pub(super) index: Option<u64>,
    /// Utilization in percent.
    pub(super) util_pct: f64,
}

/// Highest single-tick readings of a merged history bucket, so a whole-run
/// peak stays exact after ticks are merged into bucket means.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) struct TickPeaks {
    /// Highest fleet-mean GPU utilization of one tick, in percent.
    pub(super) gpu_util_pct: Option<f64>,
    /// Highest fleet VRAM use of one tick, in percent of capacity.
    pub(super) vram_pct: Option<f64>,
    /// Highest fleet power draw of one tick, in watts.
    pub(super) power_w: Option<f64>,
    /// Highest mean host CPU utilization of one tick, in percent.
    pub(super) cpu_util_pct: Option<f64>,
}

/// One telemetry history bucket: a sampler tick, or several merged ticks
/// once the run outgrows [`TELEMETRY_RING_CAPACITY`].
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct TelemetryTickSample {
    /// Unix time of the (first) sampler tick in this bucket, when known.
    pub(super) at: Option<u64>,
    pub(super) gpu_util_pct: Option<f64>,
    pub(super) vram_pct: Option<f64>,
    pub(super) vram_used_mib: Option<f64>,
    pub(super) vram_total_mib: Option<f64>,
    pub(super) power_w: Option<f64>,
    pub(super) power_limit_w: Option<f64>,
    pub(super) cpu_util_pct: Option<f64>,
    /// Nodes that reported in this bucket (0 when unknown).
    pub(super) nodes_reporting: usize,
    /// Nodes expected to report (0 when unknown).
    pub(super) nodes_expected: usize,
    pub(super) degraded_or_missing: bool,
    /// Per-device GPU utilization.
    pub(super) devices: Vec<TickDevice>,
    /// Host CPU utilization per node, in percent.
    pub(super) cpu_nodes: Vec<(String, f64)>,
    /// Unix time of the newest tick merged into this bucket (`None` for a
    /// raw tick, whose only time is `at`).
    pub(super) last_at: Option<u64>,
    /// Sampler ticks merged into this bucket; 0 means a single raw tick.
    pub(super) ticks: u32,
    /// How many of those ticks recorded nothing, so compaction never hides
    /// a gap inside a bucket that also holds readings.
    pub(super) gap_ticks: u32,
    /// Highest single-tick readings merged into this bucket; `None` for a
    /// raw tick, whose readings are its peaks.
    pub(super) peaks: Option<TickPeaks>,
    /// Node-time a merged bucket's ticks missed because only part of the
    /// fleet reported, in tick-equivalents (two ticks with 1 of 2 nodes
    /// give 1.0). Kept as a sum so merging never changes the uptime; a raw
    /// tick (0 here) derives it from its node counts.
    pub(super) partial_node_ticks: f64,
    /// Per-node GPU summary of the newest raw tick of a sampler poll, for
    /// the live header and per-node rows; empty on every other sample and on
    /// merged buckets.
    pub(super) gpu_nodes: Vec<GpuNodeSummary>,
}

impl TelemetryTickSample {
    /// True when the bucket carries no usable reading at all.
    pub(super) fn is_gap(&self) -> bool {
        self.gpu_util_pct.is_none()
            && self.cpu_util_pct.is_none()
            && self.vram_pct.is_none()
            && self.power_w.is_none()
    }

    /// True when some nodes or ticks were missing, or the collector flagged
    /// the bucket.
    pub(super) fn is_partial(&self) -> bool {
        self.degraded_or_missing
            || (self.nodes_expected > 0 && self.nodes_reporting < self.nodes_expected)
            || (self.gap_tick_count() > 0 && !self.is_gap())
    }

    /// True when the bucket holds a GPU reading (utilization, memory, or
    /// power).
    pub(super) fn has_gpu_reading(&self) -> bool {
        self.gpu_util_pct.is_some() || self.vram_pct.is_some() || self.power_w.is_some()
    }

    /// True when the primary collector recorded nothing in this bucket: the
    /// GPU collector when `gpu_primary`, else every collector. A CPU reading
    /// alone does not make a GPU job's tick observed, matching the shared
    /// run telemetry derivation, which measures uptime on GPU samples and
    /// falls back to CPU samples only when a run has no GPU samples.
    pub(super) fn primary_missing(&self, gpu_primary: bool) -> bool {
        if gpu_primary {
            !self.has_gpu_reading()
        } else {
            self.is_gap()
        }
    }

    pub(super) fn tick_count(&self) -> u32 {
        self.ticks.max(1)
    }

    /// Tick-equivalents of node-time missing from this bucket's observed
    /// ticks because only part of the fleet reported. A raw tick states its
    /// own missing share; a merged bucket the sum of its ticks' shares, not
    /// a share of its smallest node count.
    pub(super) fn missing_node_ticks(&self) -> f64 {
        if self.ticks > 0 {
            return self.partial_node_ticks;
        }
        if self.is_gap() || self.nodes_expected == 0 || self.nodes_reporting >= self.nodes_expected
        {
            return 0.0;
        }
        1.0 - self.nodes_reporting as f64 / self.nodes_expected as f64
    }

    /// Highest single-tick readings of this bucket.
    pub(super) fn peaks(&self) -> TickPeaks {
        self.peaks.unwrap_or(TickPeaks {
            gpu_util_pct: self.gpu_util_pct,
            vram_pct: self.vram_pct,
            power_w: self.power_w,
            cpu_util_pct: self.cpu_util_pct,
        })
    }

    pub(super) fn newest_at(&self) -> Option<u64> {
        self.last_at.or(self.at)
    }

    /// Weight of this bucket's readings when merged: its observed ticks.
    fn weight(&self) -> f64 {
        f64::from(
            self.tick_count()
                .saturating_sub(self.gap_tick_count())
                .max(1),
        )
    }

    pub(super) fn gap_tick_count(&self) -> u32 {
        if self.ticks == 0 {
            u32::from(self.is_gap())
        } else {
            self.gap_ticks
        }
    }
}

/// Weighted mean of two optional readings, or whichever is present.
pub(super) fn merge_weighted(
    left: Option<f64>,
    left_weight: f64,
    right: Option<f64>,
    right_weight: f64,
) -> Option<f64> {
    match (left, right) {
        (Some(left), Some(right)) => {
            Some((left * left_weight + right * right_weight) / (left_weight + right_weight))
        }
        (value, None) | (None, value) => value,
    }
}

/// Merges two consecutive buckets into one covering both; readings are
/// weighted by how many ticks observed them.
pub(super) fn merge_tick_samples(
    left: &TelemetryTickSample,
    right: &TelemetryTickSample,
) -> TelemetryTickSample {
    let (lw, rw) = (left.weight(), right.weight());
    let mut devices = left.devices.clone();
    for device in &right.devices {
        if let Some(existing) = devices
            .iter_mut()
            .find(|d| d.node == device.node && d.device == device.device)
        {
            existing.util_pct = (existing.util_pct * lw + device.util_pct * rw) / (lw + rw);
        } else if devices.len() < MAX_TICK_DEVICES {
            devices.push(device.clone());
        }
    }
    let mut cpu_nodes = left.cpu_nodes.clone();
    for (node, value) in &right.cpu_nodes {
        match cpu_nodes.iter_mut().find(|(name, _)| name == node) {
            Some((_, existing)) => *existing = (*existing * lw + value * rw) / (lw + rw),
            None => cpu_nodes.push((node.clone(), *value)),
        }
    }
    let mean = |l: Option<f64>, r: Option<f64>| merge_weighted(l, lw, r, rw);
    let max = |l: Option<f64>, r: Option<f64>| match (l, r) {
        (Some(l), Some(r)) => Some(l.max(r)),
        (value, None) | (None, value) => value,
    };
    let (left_peaks, right_peaks) = (left.peaks(), right.peaks());
    TelemetryTickSample {
        at: left.at.or(right.at),
        gpu_util_pct: mean(left.gpu_util_pct, right.gpu_util_pct),
        vram_pct: mean(left.vram_pct, right.vram_pct),
        vram_used_mib: mean(left.vram_used_mib, right.vram_used_mib),
        vram_total_mib: mean(left.vram_total_mib, right.vram_total_mib),
        power_w: mean(left.power_w, right.power_w),
        power_limit_w: mean(left.power_limit_w, right.power_limit_w),
        cpu_util_pct: mean(left.cpu_util_pct, right.cpu_util_pct),
        nodes_reporting: left.nodes_reporting.min(right.nodes_reporting),
        nodes_expected: left.nodes_expected.max(right.nodes_expected),
        degraded_or_missing: left.degraded_or_missing || right.degraded_or_missing,
        devices,
        cpu_nodes,
        last_at: right.newest_at().or(left.newest_at()),
        ticks: left.tick_count() + right.tick_count(),
        gap_ticks: left.gap_tick_count() + right.gap_tick_count(),
        peaks: Some(TickPeaks {
            gpu_util_pct: max(left_peaks.gpu_util_pct, right_peaks.gpu_util_pct),
            vram_pct: max(left_peaks.vram_pct, right_peaks.vram_pct),
            power_w: max(left_peaks.power_w, right_peaks.power_w),
            cpu_util_pct: max(left_peaks.cpu_util_pct, right_peaks.cpu_util_pct),
        }),
        gpu_nodes: Vec::new(),
        partial_node_ticks: left.missing_node_ticks() + right.missing_node_ticks(),
    }
}

/// Halves the history resolution by merging adjacent bucket pairs.
fn compact_telemetry_history(history: &mut Vec<TelemetryTickSample>) {
    let merged = history
        .chunks(2)
        .map(|pair| match pair {
            [left, right] => merge_tick_samples(left, right),
            [single] => single.clone(),
            _ => unreachable!("chunks(2) yields one or two buckets"),
        })
        .collect();
    *history = merged;
}

/// Appends a sampler tick with bounded memory over the whole run. A
/// re-delivered tick (same time as the newest one) is ignored or replaces a
/// raw newest bucket. After compaction, new ticks fill the newest bucket up
/// to the common bucket size, so every bucket spans the same number of ticks.
pub(super) fn push_telemetry_sample(
    history: &mut Vec<TelemetryTickSample>,
    sample: TelemetryTickSample,
) {
    let bucket_ticks = history.first().map_or(1, TelemetryTickSample::tick_count);
    if let Some(last) = history.last_mut() {
        if sample.at.is_some() && last.newest_at() == sample.at {
            if last.tick_count() == 1 {
                *last = sample;
            }
            return;
        }
        if last.tick_count() < bucket_ticks {
            *last = merge_tick_samples(last, &sample);
            return;
        }
    }
    history.push(sample);
    while history.len() > TELEMETRY_RING_CAPACITY {
        compact_telemetry_history(history);
    }
}

/// Readings kept per whole-run statistic before every other one is dropped.
/// At a 5 s sampler interval this is about 15 days of exact percentiles.
const LIVE_RUN_STATS_MAX_KEPT: usize = 1 << 18;

/// Every reading of one live series: exact mean and peak, and the kept
/// readings a percentile reads. Past [`LIVE_RUN_STATS_MAX_KEPT`] every other
/// reading is dropped, evenly over the run, and the percentile is marked
/// approximate.
#[derive(Debug, Clone, Default, PartialEq)]
struct RunReadings {
    kept: Vec<f64>,
    /// Every `stride`-th reading is kept (0 and 1 keep all).
    stride: u32,
    since_kept: u32,
    sum: f64,
    count: u64,
    max: Option<f64>,
}

impl RunReadings {
    fn push(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.sum += value;
        self.count += 1;
        self.max = Some(self.max.map_or(value, |max| max.max(value)));
        let stride = self.stride.max(1);
        self.since_kept += 1;
        if self.since_kept < stride {
            return;
        }
        self.since_kept = 0;
        self.kept.push(value);
        if self.kept.len() >= LIVE_RUN_STATS_MAX_KEPT {
            self.kept = self.kept.iter().copied().step_by(2).collect();
            self.stride = stride * 2;
        }
    }

    /// `(mean, p95, peak)` in the chart's statistics order.
    fn summary(&self) -> RunSummary {
        let mean = (self.count > 0).then(|| self.sum / self.count as f64);
        (mean, percentile_linear(&self.kept, 95.0), self.max)
    }
}

/// A live series of [`LiveRunStats`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LiveSeries {
    GpuUtil,
    Vram,
    Power,
    CpuUtil,
}

/// Whole-run statistics of a live run, fed every sampler tick once and kept
/// beside the chart history. The chart merges neighbouring buckets to stay
/// bounded, averaging a 0 % and a 100 % tick into 50 %; percentiles and
/// means read from those buckets would change with the run's length and the
/// terminal's width. These never do.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct LiveRunStats {
    series: [RunReadings; 4],
    cpu_nodes: Vec<(String, RunReadings)>,
    newest_at: Option<u64>,
    /// `(mean, p95, peak)` per series, refreshed by [`Self::refresh`].
    summaries: [RunSummary; 4],
    node_summaries: Vec<(String, RunSummary)>,
}

/// `(mean, p95, peak)` of one series, in the chart's statistics order.
pub(super) type RunSummary = (Option<f64>, Option<f64>, Option<f64>);

impl LiveRunStats {
    fn index(series: LiveSeries) -> usize {
        match series {
            LiveSeries::GpuUtil => 0,
            LiveSeries::Vram => 1,
            LiveSeries::Power => 2,
            LiveSeries::CpuUtil => 3,
        }
    }

    /// Adds one raw tick's readings; a re-delivered tick (the newest time
    /// again) and merged buckets are ignored.
    pub(super) fn push(&mut self, tick: &TelemetryTickSample) {
        if tick.ticks > 0 || (tick.at.is_some() && tick.at == self.newest_at) {
            return;
        }
        for (series, value) in [
            (LiveSeries::GpuUtil, tick.gpu_util_pct),
            (LiveSeries::Vram, tick.vram_pct),
            (LiveSeries::Power, tick.power_w),
            (LiveSeries::CpuUtil, tick.cpu_util_pct),
        ] {
            if let Some(value) = value {
                self.series[Self::index(series)].push(value);
            }
        }
        for (node, value) in &tick.cpu_nodes {
            match self.cpu_nodes.iter_mut().find(|(name, _)| name == node) {
                Some((_, readings)) => readings.push(*value),
                None => {
                    let mut readings = RunReadings::default();
                    readings.push(*value);
                    self.cpu_nodes.push((node.clone(), readings));
                }
            }
        }
        if tick.at.is_some() {
            self.newest_at = tick.at;
        }
    }

    /// Recomputes the summaries after a batch of ticks.
    pub(super) fn refresh(&mut self) {
        for (index, readings) in self.series.iter().enumerate() {
            self.summaries[index] = readings.summary();
        }
        self.node_summaries = self
            .cpu_nodes
            .iter()
            .map(|(node, readings)| (node.clone(), readings.summary()))
            .collect();
    }

    /// `(mean, p95, peak)` of `series` over every tick so far.
    pub(super) fn summary(&self, series: LiveSeries) -> RunSummary {
        self.summaries[Self::index(series)]
    }

    /// `(mean, p95, peak)` of one node's host CPU utilization.
    pub(super) fn node_summary(&self, node: &str) -> Option<RunSummary> {
        self.node_summaries
            .iter()
            .find(|(name, _)| name == node)
            .map(|(_, summary)| *summary)
    }

    /// Whether a percentile reads every other reading of a very long run.
    pub(super) fn approximate(&self) -> bool {
        self.series
            .iter()
            .chain(self.cpu_nodes.iter().map(|(_, readings)| readings))
            .any(|readings| readings.stride > 1)
    }
}

/// Seconds between history buckets: the lower median of timestamp deltas,
/// else `fallback` (the sampler interval), else 1.
pub(super) fn telemetry_history_interval(
    history: &[TelemetryTickSample],
    fallback: Option<u64>,
) -> u64 {
    let mut deltas = history
        .windows(2)
        .filter_map(|pair| match (pair[0].at, pair[1].at) {
            (Some(left), Some(right)) if right > left => Some(right - left),
            _ => None,
        })
        .collect::<Vec<_>>();
    if deltas.is_empty() {
        return fallback.unwrap_or(1).max(1);
    }
    deltas.sort_unstable();
    deltas[(deltas.len() - 1) / 2].max(1)
}

/// Seconds since the first bucket for every bucket. Buckets without a
/// timestamp sit one interval after their predecessor.
fn telemetry_history_offsets(history: &[TelemetryTickSample], interval: u64) -> Vec<f64> {
    let origin = history.iter().find_map(|sample| sample.at);
    let mut offsets = Vec::with_capacity(history.len());
    let mut previous: Option<f64> = None;
    for sample in history {
        let offset = match (sample.at, origin) {
            (Some(at), Some(origin)) => at.saturating_sub(origin) as f64,
            _ => previous.map_or(0.0, |prev| prev + interval as f64),
        };
        let offset = previous.map_or(offset, |prev| offset.max(prev));
        offsets.push(offset);
        previous = Some(offset);
    }
    offsets
}

/// Telemetry uptime of a live job's history so far.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct LiveUptime {
    /// Observed share of the history's span, in percent.
    pub(super) percent: f64,
    /// Seconds without readings.
    pub(super) missing_seconds: u64,
    /// Longest stretch without readings, in seconds.
    pub(super) largest_gap_seconds: u64,
}

/// Telemetry uptime over the history, with the seconds missing and the
/// longest stretch without readings. `interval` is the bucket spacing.
/// Buckets without a reading from the primary collector (GPU when the history
/// holds any GPU reading, see [`gpu_is_primary`]), ticks without any reading
/// inside merged buckets, and pauses longer than 2× the nominal sampler
/// interval count as missing, and so does the missing nodes' share of a bucket
/// where only part of the fleet reported (uptime is node-time, as in the
/// shared derivation).
#[cfg(test)]
pub(super) fn live_uptime(history: &[TelemetryTickSample], interval: u64) -> Option<LiveUptime> {
    live_uptime_for(history, interval, None, None, 0)
}

/// Telemetry uptime over `history`, delegating uptime and stall-gap
/// integration to [`compute_telemetry_uptime`] and
/// [`coverage_event_credited_seconds`] (`ARCH-01`), while incorporating
/// optional job start time (`origin`), live wall-clock time (`now_if_live`),
/// and the longest per-node gap tracked incrementally by [`SamplerTail`]
/// (`max_per_node_gap_s`).
pub(super) fn live_uptime_for(
    history: &[TelemetryTickSample],
    interval: u64,
    origin: Option<u64>,
    now_if_live: Option<u64>,
    max_per_node_gap_s: u64,
) -> Option<LiveUptime> {
    let first = history.first()?;
    let gpu_primary = gpu_is_primary(history);
    let collector = if gpu_primary {
        MetricsCollector::Gpu.as_str()
    } else {
        MetricsCollector::Cpu.as_str()
    };
    let bucket_interval = interval.max(1);
    let bucket_ticks = first.tick_count();
    let tick_s = bucket_interval as f64 / f64::from(bucket_ticks);
    let tick_u64 = tick_s.round().max(1.0) as u64;
    let offsets = telemetry_history_offsets(history, bucket_interval);
    let first_ts = first.at.unwrap_or(0);
    let last_ticks = history.last().map_or(1, TelemetryTickSample::tick_count);
    let last_bucket_s = (tick_s * f64::from(last_ticks)).round().max(1.0) as u64;

    const FRAC_SCALE: u32 = 10_000;
    let mut events = Vec::with_capacity(history.len() + 2);
    let mut effective_origin = first_ts;
    let mut stretch = 0.0_f64;
    let mut largest = 0.0_f64;

    if let (Some(origin_ts), Some(recorded_first_ts)) = (origin, first.at)
        && recorded_first_ts > origin_ts
    {
        let startup_delay = recorded_first_ts - origin_ts;
        if coverage_event_credited_seconds(startup_delay, Some(tick_u64)) < startup_delay {
            effective_origin = origin_ts;
            events.push(CoverageEvent {
                ts: origin_ts,
                collector: collector.to_string(),
                scope: CollectorCoverageScope::Unknown,
                expected_nodes: FRAC_SCALE,
                observed_nodes: 0,
                degraded: true,
                reason: Some("startup_delay".to_string()),
            });
            stretch = startup_delay as f64;
            largest = largest.max(stretch);
        }
    }

    let mut bucket_timestamps = Vec::with_capacity(history.len());
    for (index, sample) in history.iter().enumerate() {
        let ts = first_ts.saturating_add(offsets[index].round() as u64);
        bucket_timestamps.push(ts);

        let unobserved = sample.primary_missing(gpu_primary);
        let k = sample.tick_count();
        let gap_ticks = if unobserved {
            k
        } else {
            sample.gap_tick_count()
        };
        let partial_missing = if unobserved {
            0.0
        } else {
            sample.missing_node_ticks()
        };
        let missing_ticks = (f64::from(gap_ticks) + partial_missing).min(f64::from(k));
        let observed_frac = ((f64::from(k) - missing_ticks) / f64::from(k)).clamp(0.0, 1.0);
        let observed_nodes = (observed_frac * FRAC_SCALE as f64).round() as u32;
        events.push(CoverageEvent {
            ts,
            collector: collector.to_string(),
            scope: if observed_nodes == 0 {
                CollectorCoverageScope::Unknown
            } else {
                CollectorCoverageScope::Allocation
            },
            expected_nodes: FRAC_SCALE,
            observed_nodes,
            degraded: observed_nodes < FRAC_SCALE,
            reason: None,
        });

        let gap_s = tick_s * f64::from(gap_ticks);
        if unobserved {
            stretch += gap_s;
        } else {
            largest = largest.max(stretch).max(gap_s);
            stretch = 0.0;
        }
        if let Some(next_offset) = offsets.get(index + 1) {
            let delta = (next_offset - offsets[index]).round().max(0.0) as u64;
            let expected = (tick_s * f64::from(k)).round().max(1.0) as u64;
            let inner_span = expected.saturating_sub(tick_u64);
            let delta_after_last_tick = delta.saturating_sub(inner_span);
            let tail_credited =
                coverage_event_credited_seconds(delta_after_last_tick, Some(tick_u64));
            if tail_credited < delta_after_last_tick {
                let stall = delta_after_last_tick.saturating_sub(tail_credited);
                stretch += stall as f64;
                // For compacted buckets (`k > 1`), insert an explicit stall boundary at
                // `ts + expected` so `compute_telemetry_uptime` (paced at `bucket_interval`)
                // credits only the bucket's expected span and leaves the stall uncovered.
                if k > 1 && delta > expected {
                    events.push(CoverageEvent {
                        ts: ts.saturating_add(expected),
                        collector: collector.to_string(),
                        scope: CollectorCoverageScope::Unknown,
                        expected_nodes: FRAC_SCALE,
                        observed_nodes: 0,
                        degraded: true,
                        reason: Some("stall".to_string()),
                    });
                }
            }
        }
    }

    let last_bucket_start = *bucket_timestamps.last().unwrap_or(&first_ts);
    let end_after_last = last_bucket_start.saturating_add(last_bucket_s);
    events.push(CoverageEvent {
        ts: end_after_last,
        collector: collector.to_string(),
        scope: CollectorCoverageScope::Unknown,
        expected_nodes: FRAC_SCALE,
        observed_nodes: 0,
        degraded: true,
        reason: None,
    });

    let mut span_end = end_after_last;
    if let (Some(now_ts), Some(last_ts)) = (
        now_if_live,
        history.last().and_then(TelemetryTickSample::newest_at),
    ) && now_ts > last_ts
    {
        let since_last = now_ts - last_ts;
        if coverage_event_credited_seconds(since_last, Some(tick_u64)) < since_last {
            let tail_gap = since_last.saturating_sub(tick_u64);
            span_end = span_end.saturating_add(tail_gap);
            stretch += tail_gap as f64;
        }
    }

    let wall_seconds = span_end.saturating_sub(effective_origin).max(1);
    let uptime = compute_telemetry_uptime(
        &[],
        &[],
        &events,
        Some(bucket_interval),
        None,
        Some(wall_seconds),
        false,
    )?;
    let span_f = (uptime.observed_seconds + uptime.uncovered_seconds).max(1.0);
    largest = largest.max(stretch).max(max_per_node_gap_s as f64);
    Some(LiveUptime {
        percent: uptime.floored_pct,
        missing_seconds: uptime.uncovered_seconds.round() as u64,
        largest_gap_seconds: largest.min(span_f).round() as u64,
    })
}

/// True when the history holds any GPU reading, so the GPU collector is the
/// primary one for uptime and the node track (the shared run telemetry
/// derivation picks GPU samples, else CPU samples, the same way).
pub(super) fn gpu_is_primary(history: &[TelemetryTickSample]) -> bool {
    history.iter().any(TelemetryTickSample::has_gpu_reading)
}

/// Structured telemetry shown in the header gauges, evidence drawer, and per-node GPU bars.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct WatchTelemetry {
    pub(super) gpu_nodes: Vec<GpuNodeSummary>,
    /// Mean GPU utilization across valid device readings, matching the
    /// telemetry panel's denominator. Falls back to [`aggregate_gpu_nodes`]
    /// when `None` (e.g., synthetic test fixtures).
    pub(super) fleet_gpu_util_pct: Option<f64>,
    pub(super) cpu_util_pct: Option<f64>,
    /// Largest per-step peak resident memory reported by Slurm, in bytes.
    pub(super) max_rss_bytes: Option<u64>,
    /// Age of the newest sampler row, when the sampler reports a timestamp.
    pub(super) sample_age_seconds: Option<u64>,
    /// Unix time of the newest sampler row, when the sampler reports one.
    pub(super) sampled_at: Option<u64>,
    /// Sampler interval in seconds, when the sampler reports one.
    pub(super) interval_seconds: Option<u64>,
    /// Plain-text telemetry warnings (coverage gaps, watchdog findings).
    pub(super) warnings: Vec<String>,
    /// Per-collector coverage summaries for the `v` evidence drawer and partial-node flags.
    pub(super) collector_coverages: Vec<CollectorCoverageSummary>,
    /// Watchdog advisory summary line, when present.
    pub(super) watchdog_summary: Option<String>,
    /// Expected allocation node count for multi-node coverage calculations.
    pub(super) expected_nodes: usize,
    /// One-shot terminal run summary (populated once on terminal hold or archive replay).
    pub(super) terminal_summary: Option<WatchTerminalSummary>,
}

impl WatchTelemetry {
    pub(super) fn is_empty(&self) -> bool {
        self.gpu_nodes.is_empty()
            && self.fleet_gpu_util_pct.is_none()
            && self.cpu_util_pct.is_none()
            && self.max_rss_bytes.is_none()
            && self.warnings.is_empty()
            && self.collector_coverages.is_empty()
            && self.watchdog_summary.is_none()
            && self.terminal_summary.is_none()
    }

    /// Fleet GPU summary using the valid-reading utilization mean when known.
    pub(super) fn fleet_gpu_summary(&self) -> Option<GpuNodeSummary> {
        (!self.gpu_nodes.is_empty()).then(|| {
            let mut summary = aggregate_gpu_nodes(&self.gpu_nodes);
            if let Some(util) = self.fleet_gpu_util_pct {
                summary.avg_utilization_gpu = Some(util);
            }
            summary
        })
    }

    /// True when GPU coverage is *currently* partial (missing nodes, active
    /// degradation, or batch-node/unknown multi-node scope), ignoring
    /// historical gaps that have already recovered.
    pub(super) fn has_partial_gpu_coverage_now(&self) -> bool {
        self.collector_coverages.iter().any(|cov| {
            cov.collector_kind() == Some(MetricsCollector::Gpu)
                && (cov.coverage.is_incomplete_now()
                    || cov.coverage.observed_nodes < cov.coverage.expected_nodes.max(1))
        }) || (!self.gpu_nodes.is_empty() && self.expected_nodes > self.gpu_nodes.len())
    }

    pub(super) fn to_tick_sample(&self) -> TelemetryTickSample {
        let fleet = self.fleet_gpu_summary();
        let vram_pct = fleet
            .as_ref()
            .and_then(|f| match (f.memory_used_mib, f.memory_total_mib) {
                (Some(used), Some(total)) if total > 0 => {
                    Some((used as f64 * 100.0) / total as f64)
                }
                _ => None,
            });
        let (nodes_reporting, nodes_expected) = self.uptime_node_coverage(false).unwrap_or((0, 0));
        let degraded_or_missing = (self.gpu_nodes.is_empty() && self.cpu_util_pct.is_none())
            || nodes_reporting < nodes_expected
            || (!self.gpu_nodes.is_empty() && self.has_partial_gpu_coverage_now());
        // A refresh carries per-node means only, never per-device readings,
        // so it adds no device to the bucket: the uneven-GPU detector must
        // never compare a node's mean against its own GPUs.
        TelemetryTickSample {
            at: self.sampled_at,
            gpu_util_pct: self
                .fleet_gpu_util_pct
                .or_else(|| fleet.as_ref().and_then(|f| f.avg_utilization_gpu)),
            vram_pct,
            vram_used_mib: fleet
                .as_ref()
                .and_then(|f| f.memory_used_mib)
                .map(|v| v as f64),
            vram_total_mib: fleet
                .as_ref()
                .and_then(|f| f.memory_total_mib)
                .map(|v| v as f64),
            power_w: fleet.as_ref().and_then(|f| f.power_draw_w),
            power_limit_w: fleet.as_ref().and_then(|f| f.power_limit_w),
            cpu_util_pct: self.cpu_util_pct,
            nodes_reporting,
            nodes_expected,
            degraded_or_missing,
            devices: Vec::new(),
            cpu_nodes: Vec::new(),
            // A raw sampler tick: gap-ness follows from the readings.
            last_at: None,
            ticks: 0,
            gap_ticks: 0,
            peaks: None,
            // A refresh is not a sampler tick; the live view never reads it.
            gpu_nodes: Vec::new(),
            partial_node_ticks: 0.0,
        }
    }

    /// An unavailable GPU collector may report zero nodes on every CPU-only
    /// refresh. A real GPU outage still takes precedence once GPUs were seen.
    pub(super) fn uptime_node_coverage(&self, gpu_primary: bool) -> Option<(usize, usize)> {
        if !gpu_primary
            && self.gpu_nodes.is_empty()
            && self.fleet_gpu_util_pct.is_none()
            && self.cpu_util_pct.is_some()
            && let Some(cpu) = self
                .collector_coverages
                .iter()
                .find(|cov| cov.collector_kind() == Some(MetricsCollector::Cpu))
        {
            let expected = cpu.coverage.expected_nodes.max(1);
            return Some((
                cpu.coverage.observed_nodes.min(expected) as usize,
                expected as usize,
            ));
        }
        self.node_coverage()
    }

    /// `(nodes reporting, nodes expected)` from the GPU collector coverage
    /// (else any collector), falling back to the per-node GPU summaries.
    pub(super) fn node_coverage(&self) -> Option<(usize, usize)> {
        let coverage = self
            .collector_coverages
            .iter()
            .find(|cov| cov.collector_kind() == Some(MetricsCollector::Gpu))
            .or_else(|| self.collector_coverages.first());
        if let Some(cov) = coverage {
            let expected = cov.coverage.expected_nodes.max(1) as usize;
            return Some((
                (cov.coverage.observed_nodes as usize).min(expected),
                expected,
            ));
        }
        (!self.gpu_nodes.is_empty()).then(|| {
            let reporting = self.gpu_nodes.len();
            (reporting, self.expected_nodes.max(reporting))
        })
    }

    /// `(devices reporting, devices expected)`. When nodes are missing, the
    /// expected count assumes they carry as many devices as the mean
    /// reporting node, so a partial view reads `6/9` instead of `≥6`.
    pub(super) fn gpu_device_counts(&self) -> (usize, usize) {
        let reporting: usize = self.gpu_nodes.iter().map(|node| node.gpu_count).sum();
        let reporting_nodes = self.gpu_nodes.len();
        let expected_nodes = self
            .node_coverage()
            .map_or(reporting_nodes, |(_, expected)| expected)
            .max(reporting_nodes);
        if reporting_nodes == 0 || expected_nodes <= reporting_nodes {
            return (reporting, reporting);
        }
        let per_node = reporting.div_ceil(reporting_nodes);
        (
            reporting,
            reporting + (expected_nodes - reporting_nodes) * per_node,
        )
    }
}

/// Facts the watch screen states about a finished or archived run, taken
/// once from the shared run-telemetry derivation ([`load_run_telemetry`]):
/// the numbers, findings, and chart series the HTML report of the same run
/// states.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct FinishedRun {
    /// Telemetry uptime, largest gap, unobserved time, sampler interval, and
    /// observed nodes, as [`LoadedRunTelemetry::headline`] states them.
    pub(super) headline: RunTelemetryHeadline,
    /// Pattern findings of the whole run, most severe first.
    pub(super) findings: Vec<PatternFinding>,
    /// Tick spacing the pattern detectors ran with.
    pub(super) pattern_interval_seconds: u64,
    /// Run-level GPU utilization over the observed ticks.
    pub(super) gpu_util: Option<UtilizationSummary>,
    /// Run-level host CPU utilization over the observed ticks.
    pub(super) cpu_util: Option<UtilizationSummary>,
    /// GPU energy total in watt-hours.
    pub(super) energy_wh: Option<f64>,
    /// How far the energy total is supported by the recorded telemetry.
    pub(super) energy_evidence: AllocationEvidence,
    /// Idle GPU time in GPU-seconds.
    pub(super) idle_gpu_seconds: Option<f64>,
    /// How far the idle GPU time is supported by the recorded telemetry.
    pub(super) idle_evidence: AllocationEvidence,
    /// Stretches in which only part of the fleet reported, oldest first.
    pub(super) partial_stretches: Vec<PartialStretch>,
    /// Shared coverage windows from [`LoadedRunTelemetry`], driving the
    /// finished-run NODES track identically to the HTML report.
    pub(super) coverage_windows: Vec<CoverageWindow>,
    /// Wall-clock duration of the run, when known.
    pub(super) wall_seconds: Option<u64>,
    /// Unix time of the run's first recorded fact: the chart origin that
    /// finding windows are relative to.
    pub(super) t0_unix: u64,
    /// Unix time of the run's last recorded fact: the chart end.
    pub(super) t_end_unix: u64,
    /// Chart series at sampler resolution, oldest first, with the fleet sums
    /// (VRAM, power) dropped inside partial stretches.
    pub(super) ticks: Vec<TelemetryTickSample>,
}

/// A stretch of a finished run in which only part of the fleet reported
/// ([`window_is_partial`]).
#[derive(Debug, Clone, PartialEq)]
pub(super) struct PartialStretch {
    /// Start in seconds after the run's first recorded fact.
    pub(super) start_rel_s: f64,
    /// End in seconds after the run's first recorded fact.
    pub(super) end_rel_s: f64,
    /// Nodes that reported (the fewest across the merged windows).
    pub(super) observed_nodes: usize,
    /// Nodes the allocation spans.
    pub(super) expected_nodes: usize,
}

/// Loads the finished run of `record` once: from `archive_root` in archive
/// replay, else from the job's tracked files. `None` when nothing could be
/// read.
pub(super) fn load_finished_run(
    record: &SubmissionRecord,
    archive_root: Option<&Path>,
) -> Option<FinishedRun> {
    load_run_telemetry(record, archive_root)
        .ok()
        .as_ref()
        .map(finished_run_from_loaded)
}

/// Builds the screen's view of a finished run from the shared derivation.
pub(super) fn finished_run_from_loaded(loaded: &LoadedRunTelemetry) -> FinishedRun {
    let telemetry = &loaded.telemetry;
    let windows = &telemetry.coverage_windows;
    let best = best_observed_fraction(windows);
    let expected = loaded.expected_nodes.max(1) as usize;
    let cpu_nodes_by_tick = loaded.cpu_nodes_by_tick();
    let gpu_nodes_by_tick = gpu_nodes_by_tick(loaded);
    let ticks = telemetry
        .ticks
        .iter()
        .zip(cpu_nodes_by_tick)
        .zip(gpu_nodes_by_tick)
        .map(|((tick, cpu_nodes), gpu_nodes)| {
            // A partial tick keeps the mean utilization of the GPUs that did
            // report, but a sum over fewer nodes is not the fleet's value.
            let partial = tick.has_partial_node_coverage(windows, best);
            let capacity = telemetry
                .fleet_capacity
                .get(&tick.ts_unix)
                .copied()
                .unwrap_or_default();
            let (vram_used, power) = if partial {
                (None, None)
            } else {
                (tick.vram_used_mib, tick.gpu_power_total_w)
            };
            let vram_pct = match (vram_used, capacity.vram_total_mib) {
                (Some(used), Some(total)) if total > 0.0 => Some(used * 100.0 / total),
                _ => None,
            };
            TelemetryTickSample {
                at: Some(tick.ts_unix),
                gpu_util_pct: tick.gpu_util_mean_pct,
                vram_pct,
                vram_used_mib: vram_used,
                vram_total_mib: capacity.vram_total_mib,
                power_w: power,
                power_limit_w: capacity.power_limit_w,
                cpu_util_pct: tick.cpu_util_mean_pct,
                // Partial means "fewer nodes than the best-covered ticks",
                // exactly as the shared predicate says, never re-derived.
                nodes_reporting: 0,
                nodes_expected: 0,
                degraded_or_missing: partial,
                devices: Vec::new(),
                cpu_nodes,
                last_at: None,
                ticks: 0,
                gap_ticks: 0,
                peaks: None,
                gpu_nodes,
                partial_node_ticks: 0.0,
            }
        })
        .collect();
    let mut partial_stretches: Vec<PartialStretch> = Vec::new();
    for window in windows
        .iter()
        .filter(|window| window_is_partial(window, best))
    {
        let observed =
            ((window.observed_fraction * expected as f64).round() as usize).min(expected);
        match partial_stretches.last_mut() {
            Some(last) if (last.end_rel_s - window.start_rel_s).abs() < 1e-6 => {
                last.end_rel_s = window.end_rel_s;
                last.observed_nodes = last.observed_nodes.min(observed);
            }
            _ => partial_stretches.push(PartialStretch {
                start_rel_s: window.start_rel_s,
                end_rel_s: window.end_rel_s,
                observed_nodes: observed,
                expected_nodes: expected,
            }),
        }
    }
    let summary = loaded.snapshot.summary.as_ref();
    let (energy_evidence, idle_evidence) = loaded.totals_evidence();
    FinishedRun {
        headline: loaded.headline(),
        findings: telemetry.findings.clone(),
        pattern_interval_seconds: telemetry.pattern_interval_seconds,
        gpu_util: summary.and_then(|summary| summary.gpu_util_pct.clone()),
        cpu_util: summary.and_then(|summary| summary.cpu_util_pct.clone()),
        energy_wh: summary.and_then(|summary| summary.gpu_energy_wh),
        energy_evidence,
        idle_gpu_seconds: summary.and_then(|summary| summary.idle_gpu_seconds),
        idle_evidence,
        partial_stretches,
        coverage_windows: windows.clone(),
        wall_seconds: summary.and_then(|summary| summary.wall_seconds),
        t0_unix: loaded.t0_unix,
        t_end_unix: loaded.t_end_unix,
        ticks,
    }
}

type NodeTickSamples = BTreeMap<Option<String>, (u64, Vec<GpuDeviceSampleRow>)>;

/// Per-node GPU summaries aligned with `loaded.telemetry.ticks`. Inside any
/// prebucketed tick spanning multiple timestamps, keeps each node's latest
/// timestamp within the bucket so device counts and memory sums never double-count.
fn gpu_nodes_by_tick(loaded: &LoadedRunTelemetry) -> Vec<Vec<GpuNodeSummary>> {
    let ticks = &loaded.telemetry.ticks;
    if ticks.is_empty() || loaded.display.gpu_rows.is_empty() {
        return vec![Vec::new(); ticks.len()];
    }
    let mut per_tick: Vec<NodeTickSamples> = vec![BTreeMap::new(); ticks.len()];
    for row in &loaded.display.gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        let index = ticks.partition_point(|tick| tick.end_unix() < ts);
        if ticks.get(index).is_some_and(|tick| tick.start_unix() <= ts) {
            let entry = per_tick[index]
                .entry(row.node.clone())
                .or_insert_with(|| (ts, Vec::new()));
            if ts > entry.0 {
                entry.0 = ts;
                entry.1.clear();
                entry.1.push(row.clone());
            } else if ts == entry.0 {
                entry.1.push(row.clone());
            }
        }
    }
    per_tick
        .into_iter()
        .map(|nodes| {
            let rows: Vec<GpuDeviceSampleRow> =
                nodes.into_values().flat_map(|(_, rows)| rows).collect();
            if rows.is_empty() {
                Vec::new()
            } else {
                summarize_gpu_rows(rows)
            }
        })
        .collect()
}

/// Appends a raw sampler tick to the recent window and drops ticks older
/// than [`TELEMETRY_RECENT_SECONDS`] before the newest one.
pub(super) fn push_recent_sample(
    recent: &mut Vec<TelemetryTickSample>,
    sample: TelemetryTickSample,
) {
    if let (Some(last), Some(at)) = (recent.last_mut(), sample.at)
        && last.at == Some(at)
    {
        *last = sample;
        return;
    }
    let newest = sample.at;
    recent.push(sample);
    if let Some(newest) = newest {
        let cutoff = newest.saturating_sub(TELEMETRY_RECENT_SECONDS);
        let stale = recent
            .iter()
            .take_while(|sample| sample.at.is_some_and(|at| at < cutoff))
            .count();
        recent.drain(..stale);
    }
}

/// O(1)-eviction `VecDeque` variant of [`push_recent_sample`] (`PERF-11`).
pub(super) fn push_recent_sample_deque(
    recent: &mut VecDeque<TelemetryTickSample>,
    sample: TelemetryTickSample,
) {
    if let (Some(last), Some(at)) = (recent.back_mut(), sample.at)
        && last.at == Some(at)
    {
        *last = sample;
        return;
    }
    let newest = sample.at;
    recent.push_back(sample);
    if let Some(newest) = newest {
        let cutoff = newest.saturating_sub(TELEMETRY_RECENT_SECONDS);
        while recent
            .front()
            .is_some_and(|front| front.at.is_some_and(|at| at < cutoff))
        {
            recent.pop_front();
        }
    }
}

/// Whether the job's spec asks for GPUs, for the allocation or any service
/// step; `None` when the tracked spec snapshot cannot be read. Mirrors the
/// spec layer's `requests_gpu` rule on the effective configuration.
pub(super) fn spec_requests_gpu(record: &SubmissionRecord) -> Option<bool> {
    record
        .config_snapshot_yaml
        .as_deref()
        .and_then(crate::spec::EffectiveComposeConfig::snapshot_requests_gpu)
}

/// What the job asked Slurm for, in plain words: `2 GPUs`, `8 CPUs`, `32G
/// memory`. Empty when the spec leaves everything to the cluster.
pub(super) fn requested_resources(record: &SubmissionRecord) -> Vec<String> {
    let request = record
        .config_snapshot_yaml
        .as_deref()
        .and_then(crate::spec::EffectiveComposeConfig::snapshot_resources)
        .unwrap_or_default();
    let count = |number: u64, noun: &str| {
        let plural = if number == 1 { "" } else { "s" };
        format!("{number} {noun}{plural}")
    };
    let tasks = request.ntasks.filter(|tasks| *tasks > 1);
    let tasks_per_node = request.ntasks_per_node.filter(|tasks| *tasks > 1);
    let multi_task = tasks.is_some() || tasks_per_node.is_some();
    let cpus = request.cpus_per_task.map(|cpus| {
        let each = if multi_task { " per task" } else { "" };
        format!("{}{each}", count(cpus, "CPU"))
    });
    let gpus = request
        .gpus
        .filter(|gpus| *gpus > 0)
        .map(|gpus| count(gpus, "GPU"))
        .or_else(|| {
            request
                .gpus_per_node
                .filter(|gpus| *gpus > 0)
                .map(|gpus| format!("{} per node", count(gpus, "GPU")))
        })
        .or_else(|| {
            request
                .gpus_per_task
                .filter(|gpus| *gpus > 0)
                .map(|gpus| format!("{} per task", count(gpus, "GPU")))
        });
    [
        request.nodes.map(|nodes| count(nodes, "node")),
        gpus.or(request.gres),
        tasks.map(|tasks| count(tasks, "task")),
        tasks_per_node.map(|tasks| format!("{} per node", count(tasks, "task"))),
        cpus,
        request.mem.map(|mem| format!("{mem} memory")),
        request.partition.map(|name| format!("partition {name}")),
    ]
    .into_iter()
    .flatten()
    .map(|part| sanitize_plain_text(&part).into_owned())
    .collect()
}

pub(super) fn fleet_gpu_util_from_devices(
    devices: &[crate::job::measurements::GpuDeviceSample],
) -> Option<f64> {
    let mig_parents_with_util: BTreeSet<(Option<&str>, &str)> = devices
        .iter()
        .filter(|d| {
            d.device_kind.as_deref() == Some("mig")
                && parse_metric_f64(d.utilization_gpu.as_deref()).is_some_and(|v| v >= 0.0)
        })
        .filter_map(|d| {
            d.parent_uuid
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .map(|parent| (d.node.as_deref(), parent))
        })
        .collect();
    let mut sum = 0.0f64;
    let mut count = 0usize;
    for device in devices {
        let covered_parent = device.device_kind.as_deref() != Some("mig")
            && device.uuid.as_deref().is_some_and(|uuid| {
                mig_parents_with_util.contains(&(device.node.as_deref(), uuid))
            });
        if covered_parent {
            continue;
        }
        if let Some(util) =
            parse_metric_f64(device.utilization_gpu.as_deref()).filter(|&v| v >= 0.0)
        {
            sum += util;
            count += 1;
        }
    }
    (count > 0).then(|| sum / count as f64)
}

pub(super) fn watch_terminal_summary_from_stats(
    snapshot: &StatsSnapshot,
    coverages: &[CollectorCoverageSummary],
    expected_nodes: u32,
) -> Option<WatchTerminalSummary> {
    let summary = snapshot.summary.as_ref()?;
    let duration_seconds = summary.wall_seconds.or_else(|| {
        (summary.observed_seconds > 0.0).then_some(summary.observed_seconds.round() as u64)
    });
    let uptime_pct = summary
        .coverage_ratio
        .map(|ratio| (ratio * 100.0).clamp(0.0, 100.0));
    let gap_seconds = (summary.uncovered_seconds.is_finite() && summary.uncovered_seconds > 0.0)
        .then(|| summary.uncovered_seconds.round() as u64)
        .or(uptime_pct.map(|_| 0));
    let supports_allocation_conclusions = (!coverages.is_empty()).then(|| {
        coverages.iter().all(|cov| {
            !cov.coverage.degraded
                && cov.coverage.observed_nodes >= cov.coverage.expected_nodes.max(1)
        })
    });
    let gpu_covers_allocation = coverages
        .iter()
        .filter(|cov| cov.collector_kind() == Some(MetricsCollector::Gpu))
        .all(|cov| cov.coverage.supports_allocation_conclusions(expected_nodes));
    let (energy_evidence, idle_evidence) =
        allocation_totals_evidence(Some(summary), gpu_covers_allocation);
    Some(WatchTerminalSummary {
        duration_seconds,
        gpu_energy_wh: summary.gpu_energy_wh,
        gpu_idle_seconds: summary.idle_gpu_seconds.map(|s| s.round() as u64),
        uptime_pct,
        gap_seconds,
        supports_allocation_conclusions,
        energy_evidence: Some(energy_evidence),
        idle_evidence: Some(idle_evidence),
    })
}

/// Telemetry warnings of `summaries`: for a running job only the collectors
/// that are incomplete right now (a recovered gap is no current problem),
/// for a finished or archived run the full warning, recovered gaps included.
pub(super) fn collector_warnings(
    summaries: &[CollectorCoverageSummary],
    running: bool,
) -> Vec<String> {
    if running {
        summaries
            .iter()
            .filter_map(|summary| summary.coverage.live_warning(&summary.collector))
            .collect()
    } else {
        telemetry_coverage_warnings(summaries)
    }
}

/// Extracts the watch telemetry from a stats snapshot, or `None` when it
/// carries nothing worth showing. `running` picks the live wording of the
/// telemetry warnings ([`collector_warnings`]).
pub(super) fn watch_telemetry_from_stats(
    snapshot: &StatsSnapshot,
    now: u64,
    running: bool,
) -> Option<WatchTelemetry> {
    let mut telemetry = WatchTelemetry::default();
    let mut expected_nodes_u32 = 1u32;
    if let Some(sampler) = &snapshot.sampler {
        expected_nodes_u32 = sampler
            .collectors
            .iter()
            .filter_map(|c| c.coverage.as_ref().map(|cov| cov.expected_nodes))
            .max()
            .unwrap_or(1)
            .max(1);
        telemetry.expected_nodes = expected_nodes_u32 as usize;
        let coverage = collector_coverage_summaries(&sampler.collectors, expected_nodes_u32);
        for warning in collector_warnings(&coverage, running) {
            push_unique(&mut telemetry.warnings, warning);
        }
        telemetry.collector_coverages = coverage;
        if let Some(gpu) = &sampler.gpu {
            telemetry.gpu_nodes = gpu.nodes.clone();
            telemetry.fleet_gpu_util_pct = fleet_gpu_util_from_devices(&gpu.gpus);
        }
        telemetry.cpu_util_pct = sampler
            .cpu
            .as_ref()
            .and_then(|cpu| cpu.summary.mean_util_pct);
        let sampled_at = sampler
            .gpu
            .as_ref()
            .map(|gpu| gpu.sampled_at.as_str())
            .or_else(|| sampler.cpu.as_ref().map(|cpu| cpu.sampled_at.as_str()));
        telemetry.sampled_at = sampled_at.and_then(parse_scheduler_timestamp);
        telemetry.sample_age_seconds = telemetry
            .sampled_at
            .map(|sampled| now.saturating_sub(sampled));
        telemetry.interval_seconds =
            (sampler.interval_seconds > 0).then_some(sampler.interval_seconds);
    }
    if let Some(watchdog) = &snapshot.watchdog {
        for warning in collector_warnings(&watchdog.telemetry_coverage, running) {
            push_unique(&mut telemetry.warnings, warning);
        }
        if let Some(message) = watchdog.warning_message() {
            telemetry.watchdog_summary = Some(message.to_string());
            push_unique(&mut telemetry.warnings, format!("watchdog: {message}"));
        }
    }
    telemetry.max_rss_bytes = snapshot
        .steps
        .iter()
        .filter_map(|step| parse_slurm_memory(&step.max_rss))
        .max();
    telemetry.terminal_summary = watch_terminal_summary_from_stats(
        snapshot,
        &telemetry.collector_coverages,
        expected_nodes_u32,
    );
    (!telemetry.is_empty()).then_some(telemetry)
}

fn push_unique(values: &mut Vec<String>, value: String) {
    if !values.contains(&value) {
        values.push(value);
    }
}

/// Parses a Slurm memory figure such as `1452K`, `2.5G`, or `512M` into bytes.
pub(super) fn parse_slurm_memory(value: &str) -> Option<u64> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let (number, multiplier) = match value.chars().last()? {
        'K' | 'k' => (&value[..value.len() - 1], 1024f64),
        'M' | 'm' => (&value[..value.len() - 1], 1024f64.powi(2)),
        'G' | 'g' => (&value[..value.len() - 1], 1024f64.powi(3)),
        'T' | 't' => (&value[..value.len() - 1], 1024f64.powi(4)),
        _ => (value, 1f64),
    };
    let parsed = number.trim().parse::<f64>().ok()?;
    (parsed.is_finite() && parsed >= 0.0).then_some((parsed * multiplier) as u64)
}

/// Formats bytes compactly with binary units (`41G`, `1.5G`, `512M`).
pub(super) fn format_bytes_compact(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "K", "M", "G", "T"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if value >= 10.0 || unit == 0 {
        format!("{value:.0}{}", UNITS[unit])
    } else {
        format!("{value:.1}{}", UNITS[unit])
    }
}

/// Sums a sequence of optional counts, yielding `None` only when every value is
/// absent (matching the per-node `sum_optional_stats` convention in `stats.rs`).
fn sum_optional_u64(values: impl Iterator<Item = Option<u64>>) -> Option<u64> {
    values
        .flatten()
        .fold(None, |total, value| Some(total.unwrap_or(0) + value))
}

/// Sums a sequence of optional power readings, yielding `None` only when every
/// value is absent.
fn sum_optional_f64(values: impl Iterator<Item = Option<f64>>) -> Option<f64> {
    values
        .flatten()
        .fold(None, |total, value| Some(total.unwrap_or(0.0) + value))
}

/// Collapses the per-node GPU summaries into one fleet-wide summary. Device
/// counts, memory (used/total), and power are summed across nodes; utilization
/// is the mean across every device (each node's average weighted by its device
/// count). Mirrors the summing convention in `summarize_gpu_nodes`.
pub(super) fn aggregate_gpu_nodes(nodes: &[GpuNodeSummary]) -> GpuNodeSummary {
    let gpu_count = nodes.iter().map(|node| node.gpu_count).sum();
    let mut util_weight = 0usize;
    let mut util_total = 0.0f64;
    for node in nodes {
        if let Some(util) = node.avg_utilization_gpu {
            util_total += util * node.gpu_count as f64;
            util_weight += node.gpu_count;
        }
    }
    let avg_utilization_gpu = (util_weight > 0).then(|| util_total / util_weight as f64);
    GpuNodeSummary {
        node: None,
        gpu_count,
        avg_utilization_gpu,
        memory_used_mib: sum_optional_u64(nodes.iter().map(|node| node.memory_used_mib)),
        memory_total_mib: sum_optional_u64(nodes.iter().map(|node| node.memory_total_mib)),
        power_draw_w: sum_optional_f64(nodes.iter().map(|node| node.power_draw_w)),
        power_limit_w: sum_optional_f64(nodes.iter().map(|node| node.power_limit_w)),
    }
}

/// Chart history of a finished run: the whole run merged into the bounded
/// history, and its last 15 minutes at sampler resolution.
pub(super) fn finished_run_history(
    run: &FinishedRun,
) -> (Vec<TelemetryTickSample>, Vec<TelemetryTickSample>) {
    let mut history = Vec::with_capacity(TELEMETRY_RING_CAPACITY);
    for tick in &run.ticks {
        push_telemetry_sample(&mut history, tick.clone());
    }
    let cutoff = run.t_end_unix.saturating_sub(TELEMETRY_RECENT_SECONDS);
    let recent = run
        .ticks
        .iter()
        .filter(|tick| tick.at.is_some_and(|at| at >= cutoff))
        .cloned()
        .collect();
    (history, recent)
}

/// Unix time the live charts start at: the resolved job start when it lies
/// before the first sample (the stretch before it reads as not observed),
/// else the first sample.
pub(super) fn live_chart_origin(
    snapshot: &PsSnapshot,
    history: &[TelemetryTickSample],
) -> Option<u64> {
    let first = history.iter().find_map(|sample| sample.at);
    match (
        snapshot.job_started_at_unix.filter(|start| *start > 0),
        first,
    ) {
        (Some(start), Some(first)) => Some(start.min(first)),
        (start, first) => first.or(start),
    }
}

/// Seconds after `origin` of every history bucket (see
/// [`telemetry_history_offsets`]); without an origin, after the first bucket.
pub(super) fn history_offsets_from(
    history: &[TelemetryTickSample],
    interval: u64,
    origin: Option<u64>,
) -> Vec<f64> {
    let shift = match (origin, history.iter().find_map(|sample| sample.at)) {
        (Some(origin), Some(first)) => first.saturating_sub(origin) as f64,
        _ => 0.0,
    };
    telemetry_history_offsets(history, interval)
        .into_iter()
        .map(|offset| offset + shift)
        .collect()
}

/// Heuristic telemetry findings of a live run over its whole-run history:
/// the job layer's idle threshold ([`DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT`]),
/// the phases that declared an idle GPU, and per-device readings only (the
/// per-node means of `sstat`-era refreshes are never devices). Windows are
/// in seconds after `origin`.
pub(super) fn live_pattern_findings(
    history: &[TelemetryTickSample],
    fallback_interval: Option<u64>,
    origin: Option<u64>,
    declared_idle: &[PhaseInterval],
) -> Vec<PatternFinding> {
    if history.len() < 3 {
        return Vec::new();
    }
    let interval = telemetry_history_interval(history, fallback_interval);
    let offsets = history_offsets_from(history, interval, origin);
    let ticks = history
        .iter()
        .zip(&offsets)
        .map(|(sample, &rel_s)| PatternTick {
            rel_s,
            gpu_util_pct: sample.gpu_util_pct,
            vram_used_mib: sample.vram_used_mib,
            vram_total_mib: sample.vram_total_mib,
            power_w: sample.power_w,
            power_limit_w: sample.power_limit_w,
            is_gap: sample.is_gap(),
            partial_coverage: !sample.is_gap() && sample.is_partial(),
        })
        .collect::<Vec<_>>();
    let devices = history
        .iter()
        .zip(&offsets)
        .flat_map(|(sample, &rel_s)| {
            sample.devices.iter().map(move |device| DevicePoint {
                rel_s,
                node: device.node.clone(),
                device: device.device.clone(),
                name: device.name.clone(),
                index: device.index,
                util_pct: device.util_pct,
            })
        })
        .collect::<Vec<_>>();
    let origin = origin
        .or_else(|| history.iter().find_map(|sample| sample.at))
        .unwrap_or(0);
    let declared_idle_windows = declared_idle
        .iter()
        .filter(|phase| phase.expect_idle_gpu)
        .map(|phase| phase.rel_window(origin))
        .collect::<Vec<_>>();
    analyze_telemetry_patterns(
        &ticks,
        &devices,
        interval,
        DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        &declared_idle_windows,
    )
}

#[cfg(test)]
mod deque_tests {
    use super::{
        TELEMETRY_RECENT_SECONDS, TelemetryTickSample, push_recent_sample, push_recent_sample_deque,
    };
    use std::collections::VecDeque;

    #[test]
    fn push_recent_sample_deque_matches_vec_behavior_across_evictions_and_replacements() {
        let mut as_vec = Vec::new();
        let mut as_deque = VecDeque::new();
        for step in 0..400u64 {
            let tick = TelemetryTickSample {
                at: Some(1_000 + step * 5),
                gpu_util_pct: Some((step % 100) as f64),
                ..TelemetryTickSample::default()
            };
            push_recent_sample(&mut as_vec, tick.clone());
            push_recent_sample_deque(&mut as_deque, tick);
        }
        // Replacing the newest timestamp updates in place.
        let replacement = TelemetryTickSample {
            at: as_vec.last().unwrap().at,
            gpu_util_pct: Some(99.5),
            ..TelemetryTickSample::default()
        };
        push_recent_sample(&mut as_vec, replacement.clone());
        push_recent_sample_deque(&mut as_deque, replacement);

        assert_eq!(
            as_deque.into_iter().collect::<Vec<_>>(),
            as_vec,
            "VecDeque recent buffer must match Vec recent window exactly over {}s",
            TELEMETRY_RECENT_SECONDS
        );
    }
}
