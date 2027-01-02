//! Live watchdog window classification, coverage-gap suppression, and rollup
//! status aggregation.

use std::collections::BTreeMap;

use crate::job::sampler_protocol::RecordedTelemetry;
use crate::job::scheduler::{JobState, SchedulerStatus, parse_scheduler_timestamp};
use crate::job::telemetry::{
    CollectorCoverage, CoverageEvent, collector_coverage_summaries, coverage_complete_since,
    effective_collector_coverage, metrics_dir_for_record_bounded,
};
use crate::spec::EffectiveWatchdogResourceConfig;
use crate::time_util::format_duration_human;

use super::history::{
    ResourceWindowSample, filter_samples_for_phase, recent_window_samples, watchdog_history,
};
use super::terminal::classify_terminal_watchdog_for_record;
use super::{
    HistorySource, WatchdogClassification, WatchdogEvalContext, WatchdogObservation,
    WatchdogResource, WatchdogSnapshot, WatchdogStatus, merge_phase_watchdog_override,
};

#[cfg(test)]
pub(super) fn classify_watchdog_for_record(
    ctx: &WatchdogEvalContext<'_>,
    scheduler: &SchedulerStatus,
    now: u64,
) -> WatchdogSnapshot {
    classify_watchdog_for_record_with_end(ctx, scheduler, now)
}

pub(super) fn classify_watchdog_for_record_with_end(
    ctx: &WatchdogEvalContext<'_>,
    scheduler: &SchedulerStatus,
    now: u64,
) -> WatchdogSnapshot {
    let record = ctx.record;
    let started_at = ctx.started_at;
    let config = &ctx.config;
    let expected_nodes = ctx.expected_nodes;
    let phase_ctx = ctx.phase_ctx;
    let archive_boundary = ctx.archive_boundary;
    let source = ctx.source;

    let parsed_state = JobState::parse(&scheduler.state);
    if scheduler.terminal || parsed_state.is_terminal() {
        return classify_terminal_watchdog_for_record(ctx);
    }

    if parsed_state != JobState::Running {
        return WatchdogSnapshot {
            enabled: true,
            action: config.action,
            status: WatchdogStatus::Pending,
            message: format!(
                "watchdog waits for RUNNING jobs; scheduler state is {}",
                scheduler.state
            ),
            grace_period_seconds: config.grace_period,
            observations: Vec::new(),
            telemetry_coverage: Vec::new(),
            confidence_notes: Vec::new(),
        };
    }

    let Some(started_at) = started_at else {
        return WatchdogSnapshot {
            enabled: true,
            action: config.action,
            status: WatchdogStatus::Pending,
            message: "waiting for job start timestamp".to_string(),
            grace_period_seconds: config.grace_period,
            observations: Vec::new(),
            telemetry_coverage: Vec::new(),
            confidence_notes: Vec::new(),
        };
    };
    let age = now.saturating_sub(started_at);
    if age < config.grace_period {
        return WatchdogSnapshot {
            enabled: true,
            action: config.action,
            status: WatchdogStatus::Pending,
            message: format!(
                "watchdog grace period active ({age}/{}s)",
                config.grace_period
            ),
            grace_period_seconds: config.grace_period,
            observations: Vec::new(),
            telemetry_coverage: Vec::new(),
            confidence_notes: Vec::new(),
        };
    }

    let gpu_policy = merge_phase_watchdog_override(
        &config.gpu,
        phase_ctx
            .active_watchdog_override
            .as_ref()
            .and_then(|ov| ov.gpu.as_ref()),
    );
    let cpu_policy = merge_phase_watchdog_override(
        &config.cpu,
        phase_ctx
            .active_watchdog_override
            .as_ref()
            .and_then(|ov| ov.cpu.as_ref()),
    );
    let metrics_dir = metrics_dir_for_record_bounded(record, archive_boundary);
    let loaded;
    let telemetry = match source {
        HistorySource::Files => {
            loaded = RecordedTelemetry::load(&metrics_dir, archive_boundary);
            &loaded
        }
        HistorySource::Recorded(data) | HistorySource::Fleet(data) => data,
    };
    let coverage_events = &telemetry.coverage_events;
    let slurm_window = matches!(source, HistorySource::Fleet(_)).then_some(cpu_policy.window);
    let history = watchdog_history(&metrics_dir, record, telemetry, slurm_window);
    let gpu_coverage = effective_collector_coverage(&history.collectors, "gpu", expected_nodes);
    let cpu_coverage = effective_collector_coverage(&history.collectors, "cpu", expected_nodes);
    let telemetry_coverage = collector_coverage_summaries(&history.collectors, expected_nodes);
    let gpu_samples = filter_samples_for_phase(
        &history.gpu_samples,
        phase_ctx.active_main_phase_entered_at,
        &phase_ctx.expect_idle_gpu_intervals,
    );
    let cpu_samples = filter_samples_for_phase(
        &history.cpu_samples,
        phase_ctx.active_main_phase_entered_at,
        &phase_ctx.expect_idle_cpu_intervals,
    );

    let gpu_obs = if let Some(phase_name) = phase_ctx.active_expect_idle_gpu_phase.as_deref() {
        WatchdogObservation {
            resource: WatchdogResource::Gpu,
            status: WatchdogStatus::Ok,
            classification: WatchdogClassification::Active,
            window_seconds: gpu_policy.window,
            observed_seconds: 0,
            sample_count: gpu_samples.len(),
            mean_compute_pct: None,
            max_compute_pct: None,
            memory_resident_pct: None,
            memory_signal: None,
            message: format!(
                "gpu idle warning suppressed during declared expect_idle phase '{phase_name}'"
            ),
        }
    } else {
        suppress_unsafe_idle_conclusion(
            classify_resource_window_at(
                WatchdogResource::Gpu,
                &gpu_policy,
                &gpu_samples,
                history.interval_seconds,
                Some(now),
            ),
            &gpu_coverage,
            expected_nodes,
            coverage_complete_in_evaluation_window(
                coverage_events,
                WatchdogResource::Gpu,
                &gpu_samples,
                &gpu_policy,
                history.interval_seconds,
                expected_nodes,
                Some(now),
            ),
        )
    };

    let cpu_obs = if let Some(phase_name) = phase_ctx.active_expect_idle_cpu_phase.as_deref() {
        WatchdogObservation {
            resource: WatchdogResource::Cpu,
            status: WatchdogStatus::Ok,
            classification: WatchdogClassification::Active,
            window_seconds: cpu_policy.window,
            observed_seconds: 0,
            sample_count: cpu_samples.len(),
            mean_compute_pct: None,
            max_compute_pct: None,
            memory_resident_pct: None,
            memory_signal: None,
            message: format!(
                "cpu idle warning suppressed during declared expect_idle phase '{phase_name}'"
            ),
        }
    } else {
        let raw_cpu = classify_resource_window_at(
            WatchdogResource::Cpu,
            &cpu_policy,
            &cpu_samples,
            history.interval_seconds,
            Some(now),
        );
        if history.cpu_uses_job_level {
            // Slurm `sstat` job-level CPU spans the entire allocation from the
            // batch node; do not suppress it based on `/proc/stat` node fanout.
            raw_cpu
        } else {
            suppress_unsafe_idle_conclusion(
                raw_cpu,
                &cpu_coverage,
                expected_nodes,
                coverage_complete_in_evaluation_window(
                    coverage_events,
                    WatchdogResource::Cpu,
                    &cpu_samples,
                    &cpu_policy,
                    history.interval_seconds,
                    expected_nodes,
                    Some(now),
                ),
            )
        }
    };

    let observations = vec![gpu_obs, cpu_obs];

    let confidence_notes = telemetry_coverage
        .iter()
        .filter_map(|summary| summary.coverage.confidence_note(&summary.collector))
        .collect();

    let status = overall_status(&observations, &history.notes);
    let message = overall_message(status, &observations, &history.notes);
    WatchdogSnapshot {
        enabled: true,
        action: config.action,
        status,
        message,
        grace_period_seconds: config.grace_period,
        observations,
        telemetry_coverage,
        confidence_notes,
    }
}

#[cfg(test)]
pub(super) fn classify_resource_window(
    resource: WatchdogResource,
    policy: &EffectiveWatchdogResourceConfig,
    samples: &BTreeMap<String, ResourceWindowSample>,
    interval_seconds: Option<u64>,
) -> WatchdogObservation {
    classify_resource_window_at(resource, policy, samples, interval_seconds, None)
}

pub(super) fn classify_resource_window_at(
    resource: WatchdogResource,
    policy: &EffectiveWatchdogResourceConfig,
    samples: &BTreeMap<String, ResourceWindowSample>,
    interval_seconds: Option<u64>,
    live_now_unix: Option<u64>,
) -> WatchdogObservation {
    if samples.is_empty() {
        return WatchdogObservation {
            resource,
            status: WatchdogStatus::Pending,
            classification: WatchdogClassification::NoSamples,
            window_seconds: policy.window,
            observed_seconds: 0,
            sample_count: 0,
            mean_compute_pct: None,
            max_compute_pct: None,
            memory_resident_pct: None,
            memory_signal: None,
            message: format!("{} watchdog has no sampler samples yet", resource.as_str()),
        };
    }

    let selected = recent_window_samples(samples, policy.window, interval_seconds, live_now_unix);
    if let Some(stale_age) = selected.stale_age_seconds {
        return WatchdogObservation {
            resource,
            status: WatchdogStatus::Pending,
            classification: WatchdogClassification::InsufficientWindow,
            window_seconds: policy.window,
            observed_seconds: 0,
            sample_count: 0,
            mean_compute_pct: None,
            max_compute_pct: None,
            memory_resident_pct: None,
            memory_signal: None,
            message: format!(
                "{} watchdog samples are stale (last sample {} ago; waiting for fresh telemetry)",
                resource.as_str(),
                format_duration_human(stale_age)
            ),
        };
    }
    if selected.observed_seconds < policy.window {
        return WatchdogObservation {
            resource,
            status: WatchdogStatus::Pending,
            classification: WatchdogClassification::InsufficientWindow,
            window_seconds: policy.window,
            observed_seconds: selected.observed_seconds,
            sample_count: selected.samples.len(),
            mean_compute_pct: selected.mean_compute_pct,
            max_compute_pct: selected.max_compute_pct,
            memory_resident_pct: selected.mean_memory_resident_pct,
            memory_signal: selected.memory_signal.map(str::to_string),
            message: format!(
                "{} watchdog collecting history ({}/{}s)",
                resource.as_str(),
                selected.observed_seconds,
                policy.window
            ),
        };
    }

    let Some(max_compute) = selected.max_compute_pct else {
        return WatchdogObservation {
            resource,
            status: WatchdogStatus::Pending,
            classification: WatchdogClassification::MissingComputeSignal,
            window_seconds: policy.window,
            observed_seconds: selected.observed_seconds,
            sample_count: selected.samples.len(),
            mean_compute_pct: selected.mean_compute_pct,
            max_compute_pct: selected.max_compute_pct,
            memory_resident_pct: selected.mean_memory_resident_pct,
            memory_signal: selected.memory_signal.map(str::to_string),
            message: format!(
                "{} watchdog has no compute-utilization signal",
                resource.as_str()
            ),
        };
    };

    if max_compute >= policy.compute_below_pct_f64() {
        return WatchdogObservation {
            resource,
            status: WatchdogStatus::Ok,
            classification: WatchdogClassification::Active,
            window_seconds: policy.window,
            observed_seconds: selected.observed_seconds,
            sample_count: selected.samples.len(),
            mean_compute_pct: selected.mean_compute_pct,
            max_compute_pct: selected.max_compute_pct,
            memory_resident_pct: selected.mean_memory_resident_pct,
            memory_signal: selected.memory_signal.map(str::to_string),
            message: format!(
                "{} compute reached {:.1}% within the watchdog window",
                resource.as_str(),
                max_compute
            ),
        };
    }

    let (classification, message) = match (resource, selected.mean_memory_resident_pct) {
        (WatchdogResource::Gpu, Some(memory))
            if memory >= policy.memory_resident_above_pct_f64() =>
        {
            (
                WatchdogClassification::ResidentIdle,
                format!(
                    "low GPU compute (<{}%) with resident VRAM ({memory:.1}% >= {}%)",
                    policy.compute_below_pct, policy.memory_resident_above_pct
                ),
            )
        }
        (WatchdogResource::Gpu, Some(memory)) => (
            WatchdogClassification::Idle,
            format!(
                "low GPU compute (<{}%) and low resident VRAM ({memory:.1}% < {}%)",
                policy.compute_below_pct, policy.memory_resident_above_pct
            ),
        ),
        (WatchdogResource::Gpu, None) => (
            WatchdogClassification::Idle,
            format!(
                "low GPU compute (<{}%); VRAM residency signal is unavailable",
                policy.compute_below_pct
            ),
        ),
        (WatchdogResource::Cpu, Some(memory))
            if memory >= policy.memory_resident_above_pct_f64() =>
        {
            (
                WatchdogClassification::IoWaitLike,
                format!(
                    "low CPU compute (<{}%) with high RSS residency ({memory:.1}% >= {}%)",
                    policy.compute_below_pct, policy.memory_resident_above_pct
                ),
            )
        }
        (WatchdogResource::Cpu, Some(memory)) => (
            WatchdogClassification::WrapperStuck,
            format!(
                "low CPU compute (<{}%) and low RSS residency ({memory:.1}% < {}%)",
                policy.compute_below_pct, policy.memory_resident_above_pct
            ),
        ),
        (WatchdogResource::Cpu, None) => (
            WatchdogClassification::WrapperStuck,
            format!(
                "low CPU compute (<{}%); CPU memory residency signal is unavailable",
                policy.compute_below_pct
            ),
        ),
    };

    WatchdogObservation {
        resource,
        status: WatchdogStatus::Warning,
        classification,
        window_seconds: policy.window,
        observed_seconds: selected.observed_seconds,
        sample_count: selected.samples.len(),
        mean_compute_pct: selected.mean_compute_pct,
        max_compute_pct: selected.max_compute_pct,
        memory_resident_pct: selected.mean_memory_resident_pct,
        memory_signal: selected.memory_signal.map(str::to_string),
        message,
    }
}

/// Unix time at which the evaluation window [`recent_window_samples`] selects
/// starts: the timestamp of its oldest sample. The window has no separate end
/// because the selection always runs up to the newest sample.
pub(super) fn evaluation_window_start_unix(
    samples: &BTreeMap<String, ResourceWindowSample>,
    window_seconds: u64,
    interval_seconds: Option<u64>,
    live_now_unix: Option<u64>,
) -> Option<u64> {
    let selected = recent_window_samples(samples, window_seconds, interval_seconds, live_now_unix);
    let (first_timestamp, _, _) = selected.samples.first()?;
    parse_scheduler_timestamp(first_timestamp)
}

/// Whether `resource` telemetry observed all `expected_nodes` on every tick
/// from the start of the watchdog's own evaluation window onwards
/// ([`coverage_complete_since`]). An interruption that ended before the
/// oldest evaluated sample does not count; one in any later tick does,
/// including the newest tick and ticks after it that produced no sample.
/// `None` when the collector recorded no coverage event since the window
/// started, such as for runs recorded without per-tick coverage events.
fn coverage_complete_in_evaluation_window(
    coverage_events: &[CoverageEvent],
    resource: WatchdogResource,
    samples: &BTreeMap<String, ResourceWindowSample>,
    policy: &EffectiveWatchdogResourceConfig,
    interval_seconds: Option<u64>,
    expected_nodes: u32,
    live_now_unix: Option<u64>,
) -> Option<bool> {
    let start =
        evaluation_window_start_unix(samples, policy.window, interval_seconds, live_now_unix)?;
    coverage_complete_since(coverage_events, resource.as_str(), start, expected_nodes)
}

/// Downgrades an idle warning to `Unavailable` when the telemetry behind it
/// cannot support an allocation-wide conclusion. `window_coverage_complete`
/// is [`coverage_complete_in_evaluation_window`], so an interruption that
/// ended before the window no longer blocks the warning; without coverage
/// events since the window started, the run-wide `coverage` decides.
pub(super) fn suppress_unsafe_idle_conclusion(
    mut observation: WatchdogObservation,
    coverage: &CollectorCoverage,
    expected_nodes: u32,
    window_coverage_complete: Option<bool>,
) -> WatchdogObservation {
    if observation.status != WatchdogStatus::Warning
        || window_coverage_complete
            .unwrap_or_else(|| coverage.supports_allocation_conclusions(expected_nodes))
    {
        return observation;
    }

    let resource = observation.resource.as_str().to_ascii_uppercase();
    let coverage_note = coverage
        .confidence_note(observation.resource.as_str())
        .unwrap_or_else(|| format!("{resource} telemetry is incomplete for the watchdog window"));
    observation.status = WatchdogStatus::Unavailable;
    observation.classification = WatchdogClassification::MissingComputeSignal;
    observation.message = format!(
        "{coverage_note}; partial observations cannot support an allocation-wide idle classification"
    );
    observation
}

pub(super) fn overall_status(
    observations: &[WatchdogObservation],
    notes: &[String],
) -> WatchdogStatus {
    if observations
        .iter()
        .any(|observation| observation.status == WatchdogStatus::Warning)
    {
        return WatchdogStatus::Warning;
    }
    if observations
        .iter()
        .any(|observation| observation.status == WatchdogStatus::Ok)
    {
        return WatchdogStatus::Ok;
    }
    if observations
        .iter()
        .any(|observation| observation.status == WatchdogStatus::Unavailable)
    {
        return WatchdogStatus::Unavailable;
    }
    if !notes.is_empty() {
        return WatchdogStatus::Unavailable;
    }
    WatchdogStatus::Pending
}

pub(super) fn overall_message(
    status: WatchdogStatus,
    observations: &[WatchdogObservation],
    notes: &[String],
) -> String {
    match status {
        WatchdogStatus::Warning => observations
            .iter()
            .filter(|observation| observation.status == WatchdogStatus::Warning)
            .map(|observation| observation.message.as_str())
            .collect::<Vec<_>>()
            .join("; "),
        WatchdogStatus::Ok => "watchdog sees recent resource activity".to_string(),
        WatchdogStatus::Pending => observations
            .first()
            .map(|observation| observation.message.clone())
            .unwrap_or_else(|| "watchdog is collecting sampler history".to_string()),
        WatchdogStatus::Unavailable => observations
            .iter()
            .find(|observation| observation.status == WatchdogStatus::Unavailable)
            .map(|observation| observation.message.clone())
            .or_else(|| notes.first().cloned())
            .unwrap_or_else(|| "watchdog sampler history unavailable".to_string()),
    }
}
