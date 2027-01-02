//! Live telemetry uptime integration and heuristic pattern analysis.

use super::history::{
    TelemetryTickSample, gpu_is_primary, history_offsets_from, telemetry_history_interval,
    telemetry_history_offsets,
};
use crate::insight::patterns::{
    DevicePoint, PatternFinding, PatternTick, analyze_telemetry_patterns,
};
use crate::insight::run_telemetry::{PhaseInterval, compute_telemetry_uptime};
use crate::job::measurements::{
    CollectorCoverageScope, CoverageEvent, DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
    coverage_event_credited_seconds,
};
use crate::spec::MetricsCollector;

/// Telemetry uptime of a live job's history so far.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(in crate::watch_ui) struct LiveUptime {
    /// Observed share of the history's span, in percent.
    pub(in crate::watch_ui) percent: f64,
    /// Seconds without readings.
    pub(in crate::watch_ui) missing_seconds: u64,
    /// Longest stretch without readings, in seconds.
    pub(in crate::watch_ui) largest_gap_seconds: u64,
}

/// Telemetry uptime over the history, with the seconds missing and the
/// longest stretch without readings. `interval` is the bucket spacing.
#[cfg(test)]
pub(in crate::watch_ui) fn live_uptime(
    history: &[TelemetryTickSample],
    interval: u64,
) -> Option<LiveUptime> {
    live_uptime_for(history, interval, None, None, 0)
}

/// Telemetry uptime over `history`, delegating uptime and stall-gap
/// integration to [`compute_telemetry_uptime`] and
/// [`coverage_event_credited_seconds`], while incorporating
/// optional job start time (`origin`), live wall-clock time (`now_if_live`),
/// and the longest per-node gap tracked incrementally by the sampler tail
/// (`max_per_node_gap_s`).
pub(in crate::watch_ui) fn live_uptime_for(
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

/// Heuristic telemetry findings of a live run over its whole-run history:
/// the job layer's idle threshold ([`DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT`]),
/// the phases that declared an idle GPU, and per-device readings only (the
/// per-node means of `sstat`-era refreshes are never devices). Windows are
/// in seconds after `origin`.
pub(in crate::watch_ui) fn live_pattern_findings(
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
