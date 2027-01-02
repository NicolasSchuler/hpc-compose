//! Telemetry coverage window construction, partial-coverage grading, outage
//! measurement, and the shared telemetry uptime integrator.

use std::collections::BTreeMap;

use crate::job::{
    CoverageEvent, CpuSampleRow, GpuDeviceSampleRow, coverage_event_credited_seconds,
    coverage_event_observed_fraction, format_uptime_pct_floor,
};
use crate::spec::MetricsCollector;
use crate::time_util::parse_rfc3339_utc_unix;

use super::{CoverageWindow, DEFAULT_SAMPLER_INTERVAL_SECONDS, round4};

/// Observed vs uncovered seconds and uptime percentage computed by the single
/// shared telemetry coverage integrator.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct TelemetryUptime {
    pub(crate) observed_seconds: f64,
    pub(crate) uncovered_seconds: f64,
    /// Unrounded percentage `0.0..=100.0` (`observed / (observed + uncovered) * 100`).
    pub(crate) raw_pct: f64,
    /// Floored 1-decimal percentage (capped at `99.9` whenever `uncovered_seconds > 0`).
    pub(crate) floored_pct: f64,
}

/// Single shared telemetry uptime derivation across `stats`, `report`,
/// `jobs list`, and `watch`.
///
/// - When `coverage_events` exist (filtered/clipped to `window` if supplied),
///   integrates per-tick node coverage with [`coverage_event_credited_seconds`].
/// - Otherwise integrates distinct primary sample timestamps with the same
///   [`coverage_event_credited_seconds`] 2×-interval stall rule (eliminating
///   the legacy 1.5× jump heuristic).
/// - When `wall_seconds` is `Some(wall)`, matches `job::telemetry_summary`
///   closed-span accounting verbatim (trailing/leading time beyond sample pairs
///   is uncovered).
/// - When `wall_seconds` is `None` (rolling tail without a closed run end),
///   credits the final tick for one capped nominal interval.
#[must_use]
pub(crate) fn compute_telemetry_uptime(
    gpu_rows: &[GpuDeviceSampleRow],
    cpu_rows: &[CpuSampleRow],
    coverage_events: &[CoverageEvent],
    sampler_interval_seconds: Option<u64>,
    window: Option<(u64, u64)>,
    wall_seconds: Option<u64>,
    include_cpu_fallback: bool,
) -> Option<TelemetryUptime> {
    let in_window = |ts: u64| window.is_none_or(|(lo, hi)| ts >= lo && ts <= hi);

    // 1. Coverage events path.
    let window_events: Vec<&CoverageEvent> = coverage_events
        .iter()
        .filter(|ev| in_window(ev.ts))
        .collect();
    if !window_events.is_empty() {
        let mut by_collector: BTreeMap<&str, Vec<&CoverageEvent>> = BTreeMap::new();
        for ev in window_events {
            by_collector
                .entry(ev.collector.as_str())
                .or_default()
                .push(ev);
        }
        let any_observed = by_collector
            .values()
            .any(|evts| evts.iter().any(|e| e.observed_nodes > 0));
        if any_observed {
            by_collector.retain(|_, evts| evts.iter().any(|e| e.observed_nodes > 0));
        }
        let chosen = by_collector
            .get(MetricsCollector::Gpu.as_str())
            .or_else(|| by_collector.values().next())
            .cloned()
            .unwrap_or_default();

        // Merge duplicate timestamps conservatively (minimum observed fraction).
        let mut by_ts: BTreeMap<u64, f64> = BTreeMap::new();
        for ev in chosen {
            let frac = coverage_event_observed_fraction(ev);
            by_ts
                .entry(ev.ts)
                .and_modify(|existing| *existing = existing.min(frac))
                .or_insert(frac);
        }
        let ticks: Vec<(u64, f64)> = by_ts.into_iter().collect();
        if ticks.is_empty() {
            return None;
        }
        if ticks.len() == 1 {
            let frac = ticks[0].1;
            let dt = wall_seconds
                .or(sampler_interval_seconds)
                .unwrap_or(1)
                .max(1) as f64;
            let observed = dt * frac;
            let uncovered = dt * (1.0 - frac);
            let raw_pct = (frac * 100.0).clamp(0.0, 100.0);
            return Some(TelemetryUptime {
                observed_seconds: observed,
                uncovered_seconds: uncovered,
                raw_pct,
                floored_pct: format_uptime_pct_floor(raw_pct, uncovered),
            });
        }
        let mut credited_stretches = Vec::with_capacity(ticks.len().saturating_sub(1));
        let mut observed = 0.0_f64;
        let mut uncovered = 0.0_f64;
        for pair in ticks.windows(2) {
            let (start, start_frac) = pair[0];
            let (end, _) = pair[1];
            let stretch = end.saturating_sub(start);
            if stretch == 0 {
                continue;
            }
            let credited = coverage_event_credited_seconds(stretch, sampler_interval_seconds);
            credited_stretches.push(credited);
            let credited_f = credited as f64;
            observed += credited_f * start_frac;
            uncovered += credited_f * (1.0 - start_frac) + (stretch - credited) as f64;
        }
        if let Some(wall) = wall_seconds {
            let wall_f = wall as f64;
            let accounted = observed + uncovered;
            if wall_f > accounted {
                uncovered += wall_f - accounted;
            }
        } else if !credited_stretches.is_empty() {
            credited_stretches.sort_unstable();
            let median_credited = credited_stretches[credited_stretches.len() / 2];
            let tail_dt = sampler_interval_seconds
                .map_or(median_credited, |iv| median_credited.min(iv))
                .max(1) as f64;
            let last_frac = ticks.last().map_or(0.0, |&(_, f)| f);
            observed += tail_dt * last_frac;
            uncovered += tail_dt * (1.0 - last_frac);
        }
        let total = observed + uncovered;
        if total <= 0.0 {
            return None;
        }
        let raw_pct = (observed / total * 100.0).clamp(0.0, 100.0);
        return Some(TelemetryUptime {
            observed_seconds: observed,
            uncovered_seconds: uncovered,
            raw_pct,
            floored_pct: format_uptime_pct_floor(raw_pct, uncovered),
        });
    }

    // 2. Sample-timestamp fallback (legacy runs without `coverage.jsonl`).
    let mut gpu_stamps: BTreeMap<u64, bool> = BTreeMap::new();
    for row in gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at).filter(|&ts| in_window(ts)) else {
            continue;
        };
        let has_util = row.utilization_gpu_reading().non_negative().is_some();
        gpu_stamps
            .entry(ts)
            .and_modify(|seen| *seen |= has_util)
            .or_insert(has_util);
    }
    let stamps: Vec<(u64, bool)> = if !gpu_stamps.is_empty() {
        gpu_stamps.into_iter().collect()
    } else if include_cpu_fallback {
        let mut cpu_stamps: BTreeMap<u64, bool> = BTreeMap::new();
        for row in cpu_rows {
            let Some(ts) = row
                .sampled_at
                .as_deref()
                .and_then(parse_rfc3339_utc_unix)
                .filter(|&ts| in_window(ts))
            else {
                continue;
            };
            let has_util = row.cpu_util_pct.is_some_and(f64::is_finite);
            cpu_stamps
                .entry(ts)
                .and_modify(|seen| *seen |= has_util)
                .or_insert(has_util);
        }
        cpu_stamps.into_iter().collect()
    } else {
        return None;
    };
    if stamps.is_empty() {
        return None;
    }

    let nominal = sampler_interval_seconds
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    if stamps.len() == 1 {
        let ok = stamps[0].1;
        let dt = wall_seconds.unwrap_or(nominal).max(1) as f64;
        let observed = if ok { dt } else { 0.0 };
        let uncovered = if ok { 0.0 } else { dt };
        let raw_pct = if ok { 100.0 } else { 0.0 };
        return Some(TelemetryUptime {
            observed_seconds: observed,
            uncovered_seconds: uncovered,
            raw_pct,
            floored_pct: format_uptime_pct_floor(raw_pct, uncovered),
        });
    }

    let mut observed = 0.0_f64;
    let mut uncovered = 0.0_f64;
    for pair in stamps.windows(2) {
        let (start, start_ok) = pair[0];
        let (end, _) = pair[1];
        let stretch = end.saturating_sub(start);
        if stretch == 0 {
            continue;
        }
        let credited = coverage_event_credited_seconds(stretch, sampler_interval_seconds);
        let credited_f = credited as f64;
        if start_ok {
            observed += credited_f;
        } else {
            uncovered += credited_f;
        }
        uncovered += (stretch - credited) as f64;
    }
    if let Some(wall) = wall_seconds {
        let wall_f = wall as f64;
        let accounted = observed + uncovered;
        if wall_f > accounted {
            uncovered += wall_f - accounted;
        }
    } else {
        let tail_dt = nominal as f64;
        if stamps.last().is_some_and(|&(_, ok)| ok) {
            observed += tail_dt;
        } else {
            uncovered += tail_dt;
        }
    }
    let total = observed + uncovered;
    if total <= 0.0 {
        return None;
    }
    let raw_pct = (observed / total * 100.0).clamp(0.0, 100.0);
    Some(TelemetryUptime {
        observed_seconds: observed,
        uncovered_seconds: uncovered,
        raw_pct,
        floored_pct: format_uptime_pct_floor(raw_pct, uncovered),
    })
}

/// Reason a coverage window carries when it stands for a sampler stall: the
/// stretch between two coverage events that no event accounts for.
pub(super) const SAMPLER_STALL_REASON: &str = "sampler_stalled: no sampler tick in this stretch";

/// Reason a coverage window carries when it stands for an unobserved tail:
/// the stretch after the last coverage event that no later event accounts for.
pub(super) const UNOBSERVED_TAIL_REASON: &str =
    "unobserved_tail: no sampler tick after last sample";

/// Turns the per-tick coverage events of one collector (`gpu` when it observed
/// at least one node, else the first active collector alphabetically) into
/// contiguous windows.
///
/// An event speaks for one sampler interval. When the next event of the
/// collector (or `t_end_unix` for the last event) arrives more than two
/// intervals later, the rest of the stretch becomes its own not-observed window
/// ([`coverage_event_credited_seconds`], the rule the run summary integrates
/// with). Without a sampler interval the whole stretch belongs to the event.
pub(super) fn build_coverage_windows(
    coverage_events: &[CoverageEvent],
    t0_unix: u64,
    t_end_unix: u64,
    sampler_interval_seconds: Option<u64>,
) -> Vec<CoverageWindow> {
    if coverage_events.is_empty() {
        return Vec::new();
    }
    let mut by_collector: BTreeMap<&str, Vec<&CoverageEvent>> = BTreeMap::new();
    for ev in coverage_events {
        by_collector
            .entry(ev.collector.as_str())
            .or_default()
            .push(ev);
    }
    // Mirror `job::telemetry_summary`: on CPU-only nodes using default
    // collectors `[gpu, slurm, cpu]`, an unavailable GPU collector emits
    // `observed_nodes: 0` ticks. Ignore zero-observation collectors whenever
    // another collector captured real coverage.
    let any_collector_observed = by_collector
        .values()
        .any(|evts| evts.iter().any(|e| e.observed_nodes > 0));
    if any_collector_observed {
        by_collector.retain(|_, evts| evts.iter().any(|e| e.observed_nodes > 0));
    }
    // Prefer `gpu` collector when present, else first collector alphabetically.
    let chosen = by_collector
        .get(MetricsCollector::Gpu.as_str())
        .or_else(|| by_collector.values().next())
        .cloned()
        .unwrap_or_default();
    collector_coverage_windows(chosen, t0_unix, t_end_unix, sampler_interval_seconds)
}

/// The coverage windows of the `cpu` collector, built like the primary
/// windows ([`build_coverage_windows`]); empty when that collector recorded
/// no coverage event. A chart fed by the CPU collector reads its gaps here,
/// not from the GPU collector's windows.
pub(super) fn build_cpu_coverage_windows(
    coverage_events: &[CoverageEvent],
    t0_unix: u64,
    t_end_unix: u64,
    sampler_interval_seconds: Option<u64>,
) -> Vec<CoverageWindow> {
    let events: Vec<&CoverageEvent> = coverage_events
        .iter()
        .filter(|event| event.collector_kind() == Some(MetricsCollector::Cpu))
        .collect();
    collector_coverage_windows(events, t0_unix, t_end_unix, sampler_interval_seconds)
}

/// Contiguous windows from the coverage events of one collector.
fn collector_coverage_windows(
    mut sorted: Vec<&CoverageEvent>,
    t0_unix: u64,
    t_end_unix: u64,
    sampler_interval_seconds: Option<u64>,
) -> Vec<CoverageWindow> {
    sorted.sort_by_key(|e| e.ts);
    let mut windows = Vec::new();
    for (idx, left) in sorted.iter().enumerate() {
        let next_ts = sorted.get(idx + 1).map(|next| next.ts);
        let stretch_end = next_ts.unwrap_or(t_end_unix).max(left.ts);
        if stretch_end <= left.ts {
            continue;
        }
        // Apply the stall rule to both intermediate stretches and an
        // unobserved tail after the last coverage event: a tail longer than
        // two intervals credits only one interval to the last event and emits
        // an explicit zero-coverage tail window to `t_end_unix`.
        let end_ts = left.ts
            + coverage_event_credited_seconds(stretch_end - left.ts, sampler_interval_seconds);
        let frac = coverage_event_observed_fraction(left);
        let window = |start_unix: u64, end_unix: u64| CoverageWindow {
            start_unix,
            end_unix,
            start_rel_s: start_unix.saturating_sub(t0_unix) as f64,
            end_rel_s: end_unix.saturating_sub(t0_unix) as f64,
            observed_fraction: round4(frac),
            collector: left.collector.clone(),
            scope: left.scope.as_str().to_string(),
            degraded: left.degraded,
            reason: left.reason.clone(),
        };
        windows.push(window(left.ts, end_ts));
        if end_ts < stretch_end {
            let reason = if next_ts.is_some() {
                SAMPLER_STALL_REASON
            } else {
                UNOBSERVED_TAIL_REASON
            };
            windows.push(CoverageWindow {
                observed_fraction: 0.0,
                degraded: true,
                reason: Some(reason.to_string()),
                ..window(end_ts, stretch_end)
            });
        }
    }
    windows
}

/// Largest observed node share any coverage window of the run reached.
#[must_use]
pub(crate) fn best_observed_fraction(coverage_windows: &[CoverageWindow]) -> f64 {
    coverage_windows
        .iter()
        .map(|window| window.observed_fraction)
        .fold(0.0, f64::max)
}

/// True for a window in which some nodes reported, but fewer than in the
/// best-covered windows of the run ([`best_observed_fraction`]): fleet-wide
/// sums inside it span fewer nodes than everywhere else. A run that is
/// observed on the same share of its nodes throughout (for example on the
/// batch node only) has no such window.
#[must_use]
pub(crate) fn window_is_partial(window: &CoverageWindow, best_observed_fraction: f64) -> bool {
    window.observed_fraction > 0.0 && window.observed_fraction < best_observed_fraction
}

/// True when `ts` lies in a partially covered window
/// ([`window_is_partial`]). `coverage_windows` must be sorted by start, as
/// [`super::RunTelemetry::coverage_windows`] is.
#[must_use]
pub(crate) fn tick_has_partial_node_coverage(
    coverage_windows: &[CoverageWindow],
    best_observed_fraction: f64,
    ts: u64,
) -> bool {
    coverage_at(coverage_windows, ts)
        .is_some_and(|window| window_is_partial(window, best_observed_fraction))
}

/// The window holding `ts` is the last that starts at or before it.
pub(crate) fn coverage_at(coverage_windows: &[CoverageWindow], ts: u64) -> Option<&CoverageWindow> {
    coverage_windows
        .partition_point(|window| window.start_unix <= ts)
        .checked_sub(1)
        .map(|index| &coverage_windows[index])
        .filter(|window| ts <= window.end_unix)
}

/// Longest run of consecutive zero-coverage windows, in seconds.
pub(super) fn longest_outage_seconds(windows: &[CoverageWindow]) -> f64 {
    let mut longest = 0.0_f64;
    let mut current: Option<(f64, f64)> = None;
    for window in windows.iter().filter(|w| w.observed_fraction <= 0.0) {
        current = match current {
            Some((start, end)) if window.start_rel_s <= end => {
                Some((start, end.max(window.end_rel_s)))
            }
            Some((start, end)) => {
                longest = longest.max(end - start);
                Some((window.start_rel_s, window.end_rel_s))
            }
            None => Some((window.start_rel_s, window.end_rel_s)),
        };
    }
    if let Some((start, end)) = current {
        longest = longest.max(end - start);
    }
    longest
}
