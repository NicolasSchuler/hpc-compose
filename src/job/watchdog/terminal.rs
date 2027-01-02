//! Retrospective terminal-job watchdog evaluation and chronological earliest-
//! warning scanning with per-phase policy overrides.

use std::collections::BTreeMap;

use crate::job::phases::MainPhaseWatchdogInterval;
use crate::job::sampler_protocol::RecordedTelemetry;
use crate::job::scheduler::parse_scheduler_timestamp;
use crate::job::telemetry::{
    CollectorCoverage, CoverageEvent, collector_coverage_summaries, coverage_complete_in_range,
    effective_collector_coverage, metrics_dir_for_record_bounded,
};
use crate::spec::EffectiveWatchdogResourceConfig;
use crate::time_util::format_duration_human;

use super::classify::{classify_resource_window_at, suppress_unsafe_idle_conclusion};
use super::history::{
    ResourceWindowSample, duration_by_timestamp_for, earliest_telemetry_timestamp,
    filter_samples_for_phase, watchdog_history,
};
use super::{
    HistorySource, WatchdogEvalContext, WatchdogObservation, WatchdogResource, WatchdogSnapshot,
    WatchdogStatus, merge_phase_watchdog_override,
};

/// Evaluates recorded telemetry retrospectively for a finished/terminal job.
/// Never emits `WatchdogStatus::Pending` or `"watchdog waits for RUNNING jobs"`.
pub(super) fn classify_terminal_watchdog_for_record(
    ctx: &WatchdogEvalContext<'_>,
) -> WatchdogSnapshot {
    let record = ctx.record;
    let started_at = ctx.started_at;
    let finished_at = ctx.finished_at;
    let config = &ctx.config;
    let expected_nodes = ctx.expected_nodes;
    let phase_ctx = ctx.phase_ctx;
    let archive_boundary = ctx.archive_boundary;
    let source = ctx.source;
    // Fast path when start & finish bounds already show the job ended before
    // the grace period: avoids scanning metrics history on short runs.
    if let (Some(start), Some(end)) = (started_at, finished_at)
        && end.saturating_sub(start) < config.grace_period
    {
        return WatchdogSnapshot {
            enabled: true,
            action: config.action,
            status: WatchdogStatus::Ok,
            message: format!(
                "did not run: job ended before the {} grace period",
                format_duration_human(config.grace_period)
            ),
            grace_period_seconds: config.grace_period,
            observations: Vec::new(),
            telemetry_coverage: Vec::new(),
            confidence_notes: Vec::new(),
        };
    }

    let metrics_dir = metrics_dir_for_record_bounded(record, archive_boundary);
    let loaded;
    let telemetry = match source {
        HistorySource::Files => {
            loaded = RecordedTelemetry::load(&metrics_dir, archive_boundary);
            &loaded
        }
        HistorySource::Recorded(data) | HistorySource::Fleet(data) => data,
    };

    let earliest_sample = earliest_telemetry_timestamp(telemetry);
    let latest_sample = telemetry.latest_timestamp();
    let effective_start = started_at.or(earliest_sample);
    let effective_end = finished_at.or(latest_sample);

    // Terminal fleet polls (`jobs list --with-status`) keep reads strictly
    // bounded to the preloaded 64 KiB tails and never open `slurm.jsonl`;
    // full `status`/`stats`/`debug` paths supply `data.slurm` via `Files`/`Recorded`.
    let slurm_window = None;
    let history = watchdog_history(&metrics_dir, record, telemetry, slurm_window);
    let telemetry_coverage = collector_coverage_summaries(&history.collectors, expected_nodes);
    let confidence_notes = telemetry_coverage
        .iter()
        .filter_map(|summary| summary.coverage.confidence_note(&summary.collector))
        .collect();

    if let (Some(start), Some(end)) = (effective_start, effective_end)
        && end.saturating_sub(start) < config.grace_period
    {
        return WatchdogSnapshot {
            enabled: true,
            action: config.action,
            status: WatchdogStatus::Ok,
            message: format!(
                "did not run: job ended before the {} grace period",
                format_duration_human(config.grace_period)
            ),
            grace_period_seconds: config.grace_period,
            observations: Vec::new(),
            telemetry_coverage,
            confidence_notes,
        };
    }

    let Some(start) = effective_start else {
        return WatchdogSnapshot {
            enabled: true,
            action: config.action,
            status: WatchdogStatus::Ok,
            message: "no warning during the run".to_string(),
            grace_period_seconds: config.grace_period,
            observations: Vec::new(),
            telemetry_coverage,
            confidence_notes,
        };
    };

    let grace_end_ts = start.saturating_add(config.grace_period);
    let coverage_events = &telemetry.coverage_events;
    let gpu_coverage = effective_collector_coverage(&history.collectors, "gpu", expected_nodes);
    let cpu_coverage = effective_collector_coverage(&history.collectors, "cpu", expected_nodes);
    let gpu_samples = filter_samples_for_phase(
        &history.gpu_samples,
        None,
        &phase_ctx.expect_idle_gpu_intervals,
    );
    let cpu_samples = filter_samples_for_phase(
        &history.cpu_samples,
        None,
        &phase_ctx.expect_idle_cpu_intervals,
    );

    let gpu_hit = find_earliest_terminal_warning(&TerminalScanContext {
        resource: WatchdogResource::Gpu,
        base_policy: &config.gpu,
        samples: &gpu_samples,
        interval_seconds: history.interval_seconds,
        grace_end_ts,
        coverage: &gpu_coverage,
        expected_nodes,
        coverage_events,
        main_phase_intervals: &phase_ctx.main_phase_intervals,
        skip_coverage_suppression: false,
    });
    let cpu_hit = find_earliest_terminal_warning(&TerminalScanContext {
        resource: WatchdogResource::Cpu,
        base_policy: &config.cpu,
        samples: &cpu_samples,
        interval_seconds: history.interval_seconds,
        grace_end_ts,
        coverage: &cpu_coverage,
        expected_nodes,
        coverage_events,
        main_phase_intervals: &phase_ctx.main_phase_intervals,
        skip_coverage_suppression: history.cpu_uses_job_level,
    });

    let earliest = match (&gpu_hit, &cpu_hit) {
        (Some((t_g, obs_g)), Some((t_c, obs_c))) => {
            if t_g <= t_c {
                Some((*t_g, obs_g))
            } else {
                Some((*t_c, obs_c))
            }
        }
        (Some((t_g, obs_g)), None) => Some((*t_g, obs_g)),
        (None, Some((t_c, obs_c))) => Some((*t_c, obs_c)),
        (None, None) => None,
    };

    if let Some((warn_ts, primary_obs)) = earliest {
        let offset_s = warn_ts.saturating_sub(start);
        let message = format!(
            "would have warned at +{} ({})",
            format_duration_human(offset_s),
            primary_obs.message
        );
        let mut observations = Vec::new();
        if let Some((_, obs)) = gpu_hit {
            observations.push(obs);
        }
        if let Some((_, obs)) = cpu_hit {
            observations.push(obs);
        }
        return WatchdogSnapshot {
            enabled: true,
            action: config.action,
            status: WatchdogStatus::Warning,
            message,
            grace_period_seconds: config.grace_period,
            observations,
            telemetry_coverage,
            confidence_notes,
        };
    }

    WatchdogSnapshot {
        enabled: true,
        action: config.action,
        status: WatchdogStatus::Ok,
        message: "no warning during the run".to_string(),
        grace_period_seconds: config.grace_period,
        observations: Vec::new(),
        telemetry_coverage,
        confidence_notes,
    }
}

pub(super) struct TerminalScanContext<'a> {
    pub(super) resource: WatchdogResource,
    pub(super) base_policy: &'a EffectiveWatchdogResourceConfig,
    pub(super) samples: &'a BTreeMap<String, ResourceWindowSample>,
    pub(super) interval_seconds: Option<u64>,
    pub(super) grace_end_ts: u64,
    pub(super) coverage: &'a CollectorCoverage,
    pub(super) expected_nodes: u32,
    pub(super) coverage_events: &'a [CoverageEvent],
    pub(super) main_phase_intervals: &'a [MainPhaseWatchdogInterval],
    pub(super) skip_coverage_suppression: bool,
}

/// Scans recorded samples chronologically in O(N) to find the earliest
/// timestamp `ts >= grace_end_ts` at which `base_policy` (with per-phase
/// watchdog overrides applied for the active phase at each evaluated window)
/// would have raised a sustained idle warning (honoring coverage suppression
/// strictly within `[window_start, ts_unix]`).
pub(super) fn find_earliest_terminal_warning(
    ctx: &TerminalScanContext<'_>,
) -> Option<(u64, WatchdogObservation)> {
    let TerminalScanContext {
        resource,
        base_policy,
        samples,
        interval_seconds,
        grace_end_ts,
        coverage,
        expected_nodes,
        coverage_events,
        main_phase_intervals,
        skip_coverage_suppression,
    } = *ctx;
    if samples.is_empty() {
        return None;
    }
    let durations = duration_by_timestamp_for(samples.keys().cloned().collect(), interval_seconds);
    let ordered: Vec<(&String, &ResourceWindowSample, Option<u64>, u64)> = samples
        .iter()
        .map(|(ts, sample)| {
            let unix = parse_scheduler_timestamp(ts);
            let dur = durations.get(ts).copied().unwrap_or(1).max(1);
            (ts, sample, unix, dur)
        })
        .collect();

    let mut current_phase_idx: Option<usize> = None;
    let mut low_start_idx: Option<usize> = None;
    let mut low_duration_s = 0_u64;
    let mut saw_compute_in_stretch = false;

    for (idx, (_, sample, unix, dur)) in ordered.iter().enumerate() {
        let active_phase_idx = unix.and_then(|ts_unix| {
            main_phase_intervals
                .iter()
                .rposition(|iv| ts_unix >= iv.start && (iv.open || ts_unix < iv.end))
        });
        if active_phase_idx != current_phase_idx {
            // Entering/leaving a main-track phase resets the rolling idle
            // window and updates the active policy, matching the live path.
            current_phase_idx = active_phase_idx;
            low_start_idx = None;
            low_duration_s = 0;
            saw_compute_in_stretch = false;
        }
        let phase_override = active_phase_idx
            .and_then(|i| main_phase_intervals.get(i))
            .and_then(|iv| iv.watchdog.as_ref())
            .and_then(|ov| match resource {
                WatchdogResource::Gpu => ov.gpu.as_ref(),
                WatchdogResource::Cpu => ov.cpu.as_ref(),
            });
        let policy = merge_phase_watchdog_override(base_policy, phase_override);
        let threshold = policy.compute_below_pct_f64();

        let compute_mean = (!sample.compute_values_pct.is_empty()).then(|| {
            sample.compute_values_pct.iter().sum::<f64>() / sample.compute_values_pct.len() as f64
        });
        if let Some(mean) = compute_mean {
            if mean >= threshold {
                low_start_idx = None;
                low_duration_s = 0;
                saw_compute_in_stretch = false;
                continue;
            }
            saw_compute_in_stretch = true;
        }
        if low_start_idx.is_none() {
            low_start_idx = Some(idx);
        }
        low_duration_s = low_duration_s.saturating_add(*dur);

        let Some(ts_unix) = *unix else {
            continue;
        };
        if ts_unix < grace_end_ts || low_duration_s < policy.window || !saw_compute_in_stretch {
            continue;
        }

        // Build only the trailing slice covering `policy.window` ending at `idx`.
        let mut window_samples = BTreeMap::new();
        let mut acc = 0_u64;
        for j in (low_start_idx.unwrap_or(0)..=idx).rev() {
            let (stamp, s, _, d) = ordered[j];
            window_samples.insert(stamp.clone(), s.clone());
            acc = acc.saturating_add(d);
            if acc >= policy.window {
                break;
            }
        }
        let raw =
            classify_resource_window_at(resource, &policy, &window_samples, interval_seconds, None);
        let window_coverage = window_samples
            .keys()
            .next()
            .and_then(|stamp| parse_scheduler_timestamp(stamp))
            .and_then(|window_start| {
                coverage_complete_in_range(
                    coverage_events,
                    resource.as_str(),
                    window_start,
                    ts_unix,
                    expected_nodes,
                )
            });
        let obs = if skip_coverage_suppression {
            raw
        } else {
            suppress_unsafe_idle_conclusion(raw, coverage, expected_nodes, window_coverage)
        };
        if obs.status == WatchdogStatus::Warning {
            return Some((ts_unix, obs));
        }
    }
    None
}
