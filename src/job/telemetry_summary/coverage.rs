//! Coverage-window selection, sampler-stall crediting, weighted quantiles, and
//! per-node GPU outage-gap helpers shared by run and phase summaries.

use std::collections::{BTreeMap, BTreeSet};

use crate::job::sampler_protocol::{GpuDeviceSampleRow, RecordedTelemetry};
use crate::job::telemetry::{CollectorCoverageScope, CoverageEvent};
use crate::spec::MetricsCollector;
use crate::time_util::parse_rfc3339_utc_unix;

use super::clip_interval;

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
pub(in crate::job) fn credited_sample_pair(
    start: u64,
    end: u64,
    sampler_interval_seconds: Option<u64>,
) -> (u64, bool) {
    let stretch = end.saturating_sub(start);
    let credited = coverage_event_credited_seconds(stretch, sampler_interval_seconds);
    (start.saturating_add(credited), credited < stretch)
}

pub(super) fn subtract_outage_intervals(
    start: u64,
    end: u64,
    outages: &[(u64, u64)],
) -> Vec<(u64, u64)> {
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

/// Whole-history samples plus the analysis interval. Run and phase
/// summaries integrate exactly the same collector, including partial nodes,
/// clipped edges, stalls and windows without any observations.
pub(in crate::job) struct TelemetryView<'a> {
    pub(in crate::job) samples: &'a RecordedTelemetry,
    pub(in crate::job) window: Option<(u64, u64)>,
    selected: Option<SelectedCoverage>,
}

impl<'a> TelemetryView<'a> {
    pub(in crate::job) fn new(samples: &'a RecordedTelemetry, window: Option<(u64, u64)>) -> Self {
        let interval = samples.meta.as_ref().map(|meta| meta.interval_seconds);
        let selected = select_coverage(&samples.coverage_events, interval, window);
        Self {
            samples,
            window,
            selected,
        }
    }

    pub(in crate::job) fn coverage_windows(&self) -> &[(u64, u64, f64)] {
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

pub(super) fn integrate_coverage(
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

pub(in crate::job) fn node_sample_timestamps_from_gpu_rows(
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
pub(in crate::job) fn gpu_node_coverage_gaps(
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

pub(in crate::job) fn has_interior_gap(start: u64, end: u64, unobserved_ticks: &[u64]) -> bool {
    let idx = unobserved_ticks.partition_point(|&ts| ts <= start);
    unobserved_ticks.get(idx).is_some_and(|&ts| ts < end)
}

pub(in crate::job) fn uncovered_overlap_seconds(
    start: u64,
    end: u64,
    outages: &[(u64, u64)],
) -> u64 {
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
