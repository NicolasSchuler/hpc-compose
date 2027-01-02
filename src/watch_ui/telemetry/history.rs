//! Bounded telemetry tick history, bucket compaction, and exact live run statistics.

use crate::insight::run_telemetry::percentile_linear;
use crate::job::measurements::GpuNodeSummary;
use crate::job::observations::PsSnapshot;
use std::collections::VecDeque;

/// Telemetry history buckets kept in memory. When the run outgrows this,
/// adjacent buckets merge pairwise, so the history always spans the whole
/// run at a coarser resolution instead of dropping its start.
pub(in crate::watch_ui) const TELEMETRY_RING_CAPACITY: usize = 240;
/// Per-device utilization readings kept per telemetry bucket.
pub(in crate::watch_ui) const MAX_TICK_DEVICES: usize = 64;

/// Seconds of raw sampler ticks kept beside the whole-run history, for the
/// `last 15 min` and `last 5 min` chart windows.
pub(in crate::watch_ui) const TELEMETRY_RECENT_SECONDS: u64 = 15 * 60;

/// Utilization of one GPU in a telemetry history bucket.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::watch_ui) struct TickDevice {
    /// Node the device sits on.
    pub(in crate::watch_ui) node: String,
    /// Identity of the device on its node: its index, else its UUID, else
    /// its position in the tick. Never shown to a person; see `name`.
    pub(in crate::watch_ui) device: String,
    /// Name shown to a person, such as `GPU 2`.
    pub(in crate::watch_ui) name: String,
    /// Index of the device as a number, which orders a list of devices.
    pub(in crate::watch_ui) index: Option<u64>,
    /// Utilization in percent.
    pub(in crate::watch_ui) util_pct: f64,
}

/// Highest single-tick readings of a merged history bucket, so a whole-run
/// peak stays exact after ticks are merged into bucket means.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(in crate::watch_ui) struct TickPeaks {
    /// Highest fleet-mean GPU utilization of one tick, in percent.
    pub(in crate::watch_ui) gpu_util_pct: Option<f64>,
    /// Highest fleet VRAM use of one tick, in percent of capacity.
    pub(in crate::watch_ui) vram_pct: Option<f64>,
    /// Highest fleet power draw of one tick, in watts.
    pub(in crate::watch_ui) power_w: Option<f64>,
    /// Highest mean host CPU utilization of one tick, in percent.
    pub(in crate::watch_ui) cpu_util_pct: Option<f64>,
}

/// One telemetry history bucket: a sampler tick, or several merged ticks
/// once the run outgrows [`TELEMETRY_RING_CAPACITY`].
#[derive(Debug, Clone, Default, PartialEq)]
pub(in crate::watch_ui) struct TelemetryTickSample {
    /// Unix time of the (first) sampler tick in this bucket, when known.
    pub(in crate::watch_ui) at: Option<u64>,
    pub(in crate::watch_ui) gpu_util_pct: Option<f64>,
    pub(in crate::watch_ui) vram_pct: Option<f64>,
    pub(in crate::watch_ui) vram_used_mib: Option<f64>,
    pub(in crate::watch_ui) vram_total_mib: Option<f64>,
    pub(in crate::watch_ui) power_w: Option<f64>,
    pub(in crate::watch_ui) power_limit_w: Option<f64>,
    pub(in crate::watch_ui) cpu_util_pct: Option<f64>,
    /// Nodes that reported in this bucket (0 when unknown).
    pub(in crate::watch_ui) nodes_reporting: usize,
    /// Nodes expected to report (0 when unknown).
    pub(in crate::watch_ui) nodes_expected: usize,
    pub(in crate::watch_ui) degraded_or_missing: bool,
    /// Per-device GPU utilization.
    pub(in crate::watch_ui) devices: Vec<TickDevice>,
    /// Host CPU utilization per node, in percent.
    pub(in crate::watch_ui) cpu_nodes: Vec<(String, f64)>,
    /// Unix time of the newest tick merged into this bucket (`None` for a
    /// raw tick, whose only time is `at`).
    pub(in crate::watch_ui) last_at: Option<u64>,
    /// Sampler ticks merged into this bucket; 0 means a single raw tick.
    pub(in crate::watch_ui) ticks: u32,
    /// How many of those ticks recorded nothing, so compaction never hides
    /// a gap inside a bucket that also holds readings.
    pub(in crate::watch_ui) gap_ticks: u32,
    /// Highest single-tick readings merged into this bucket; `None` for a
    /// raw tick, whose readings are its peaks.
    pub(in crate::watch_ui) peaks: Option<TickPeaks>,
    /// Node-time a merged bucket's ticks missed because only part of the
    /// fleet reported, in tick-equivalents (two ticks with 1 of 2 nodes
    /// give 1.0). Kept as a sum so merging never changes the uptime; a raw
    /// tick (0 here) derives it from its node counts.
    pub(in crate::watch_ui) partial_node_ticks: f64,
    /// Per-node GPU summary of the newest raw tick of a sampler poll, for
    /// the live header and per-node rows; empty on every other sample and on
    /// merged buckets.
    pub(in crate::watch_ui) gpu_nodes: Vec<GpuNodeSummary>,
}

impl TelemetryTickSample {
    /// True when the bucket carries no usable reading at all.
    pub(in crate::watch_ui) fn is_gap(&self) -> bool {
        self.gpu_util_pct.is_none()
            && self.cpu_util_pct.is_none()
            && self.vram_pct.is_none()
            && self.power_w.is_none()
    }

    /// True when some nodes or ticks were missing, or the collector flagged
    /// the bucket.
    pub(in crate::watch_ui) fn is_partial(&self) -> bool {
        self.degraded_or_missing
            || (self.nodes_expected > 0 && self.nodes_reporting < self.nodes_expected)
            || (self.gap_tick_count() > 0 && !self.is_gap())
    }

    /// True when the bucket holds a GPU reading (utilization, memory, or
    /// power).
    pub(in crate::watch_ui) fn has_gpu_reading(&self) -> bool {
        self.gpu_util_pct.is_some() || self.vram_pct.is_some() || self.power_w.is_some()
    }

    /// True when the primary collector recorded nothing in this bucket: the
    /// GPU collector when `gpu_primary`, else every collector. A CPU reading
    /// alone does not make a GPU job's tick observed, matching the shared
    /// run telemetry derivation, which measures uptime on GPU samples and
    /// falls back to CPU samples only when a run has no GPU samples.
    pub(in crate::watch_ui) fn primary_missing(&self, gpu_primary: bool) -> bool {
        if gpu_primary {
            !self.has_gpu_reading()
        } else {
            self.is_gap()
        }
    }

    pub(in crate::watch_ui) fn tick_count(&self) -> u32 {
        self.ticks.max(1)
    }

    /// Tick-equivalents of node-time missing from this bucket's observed
    /// ticks because only part of the fleet reported. A raw tick states its
    /// own missing share; a merged bucket the sum of its ticks' shares, not
    /// a share of its smallest node count.
    pub(in crate::watch_ui) fn missing_node_ticks(&self) -> f64 {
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
    pub(in crate::watch_ui) fn peaks(&self) -> TickPeaks {
        self.peaks.unwrap_or(TickPeaks {
            gpu_util_pct: self.gpu_util_pct,
            vram_pct: self.vram_pct,
            power_w: self.power_w,
            cpu_util_pct: self.cpu_util_pct,
        })
    }

    pub(in crate::watch_ui) fn newest_at(&self) -> Option<u64> {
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

    pub(in crate::watch_ui) fn gap_tick_count(&self) -> u32 {
        if self.ticks == 0 {
            u32::from(self.is_gap())
        } else {
            self.gap_ticks
        }
    }
}

/// Weighted mean of two optional readings, or whichever is present.
fn merge_weighted(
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
pub(in crate::watch_ui) fn merge_tick_samples(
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
pub(in crate::watch_ui) fn push_telemetry_sample(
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

/// Appends a raw sampler tick to the recent window and drops ticks older
/// than [`TELEMETRY_RECENT_SECONDS`] before the newest one.
pub(in crate::watch_ui) fn push_recent_sample(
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

/// O(1)-eviction `VecDeque` variant of [`push_recent_sample`].
pub(in crate::watch_ui) fn push_recent_sample_deque(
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
pub(in crate::watch_ui) enum LiveSeries {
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
pub(in crate::watch_ui) struct LiveRunStats {
    series: [RunReadings; 4],
    cpu_nodes: Vec<(String, RunReadings)>,
    newest_at: Option<u64>,
    /// `(mean, p95, peak)` per series, refreshed by [`Self::refresh`].
    summaries: [RunSummary; 4],
    node_summaries: Vec<(String, RunSummary)>,
}

/// `(mean, p95, peak)` of one series, in the chart's statistics order.
pub(in crate::watch_ui) type RunSummary = (Option<f64>, Option<f64>, Option<f64>);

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
    pub(in crate::watch_ui) fn push(&mut self, tick: &TelemetryTickSample) {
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
    pub(in crate::watch_ui) fn refresh(&mut self) {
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
    pub(in crate::watch_ui) fn summary(&self, series: LiveSeries) -> RunSummary {
        self.summaries[Self::index(series)]
    }

    /// `(mean, p95, peak)` of one node's host CPU utilization.
    pub(in crate::watch_ui) fn node_summary(&self, node: &str) -> Option<RunSummary> {
        self.node_summaries
            .iter()
            .find(|(name, _)| name == node)
            .map(|(_, summary)| *summary)
    }

    /// Whether a percentile reads every other reading of a very long run.
    pub(in crate::watch_ui) fn approximate(&self) -> bool {
        self.series
            .iter()
            .chain(self.cpu_nodes.iter().map(|(_, readings)| readings))
            .any(|readings| readings.stride > 1)
    }
}

/// Seconds between history buckets: the lower median of timestamp deltas,
/// else `fallback` (the sampler interval), else 1.
pub(in crate::watch_ui) fn telemetry_history_interval(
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
pub(super) fn telemetry_history_offsets(
    history: &[TelemetryTickSample],
    interval: u64,
) -> Vec<f64> {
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

/// True when the history holds any GPU reading, so the GPU collector is the
/// primary one for uptime and the node track (the shared run telemetry
/// derivation picks GPU samples, else CPU samples, the same way).
pub(in crate::watch_ui) fn gpu_is_primary(history: &[TelemetryTickSample]) -> bool {
    history.iter().any(TelemetryTickSample::has_gpu_reading)
}

/// Unix time the live charts start at: the resolved job start when it lies
/// before the first sample (the stretch before it reads as not observed),
/// else the first sample.
pub(in crate::watch_ui) fn live_chart_origin(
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
pub(in crate::watch_ui) fn history_offsets_from(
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
