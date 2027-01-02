use std::collections::{BTreeMap, BTreeSet};
#[cfg(test)]
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::memory::parse_memory_bytes;
use crate::spec::{
    EffectiveComposeConfig, EffectiveWatchdogConfig, EffectiveWatchdogResourceConfig,
    WatchdogAction, WatchdogResourceConfig,
};
use crate::time_util::{format_duration_human, parse_rfc3339_utc_unix};
use crate::tracked_paths::MetricsFile;

use super::analytics::{estimated_step_memory_bytes, find_tres_value};
use super::events::JobEvent;
use super::model::SubmissionRecord;
use super::observation::JobObservation;
use super::phases::{
    MainPhaseWatchdogInterval, PhaseWatchdogContext, build_phase_watchdog_context_bounded,
    build_phase_watchdog_context_from_events,
};
use super::polling::{metrics_latest_tick_window_seconds, read_metrics_tail};
use super::record::load_recorded_spec;
use super::runtime_state::ServiceRuntimeStateFile;
use super::sampler_protocol::{
    CpuSampleRow, FleetTick, GpuDeviceSampleRow, RecordedSlurm, RecordedTelemetry, SlurmSampleRow,
    resolve_requested_cpus, slurm_job_cpu_utilization_series, step_from_slurm_sample_row,
};
use super::scheduler::{JobState, QueueDiagnostics, SchedulerStatus, parse_scheduler_timestamp};
use super::telemetry::{
    CollectorCoverage, CollectorCoverageSummary, CollectorStatus, CoverageEvent, StepStats,
    collector_coverage_summaries, coverage_complete_in_range, coverage_complete_since,
    effective_collector_coverage, expected_nodes_for_record_with_mode,
    metrics_dir_for_record_bounded,
};

/// Status of the advisory idle-resource watchdog.
#[allow(missing_docs)]
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WatchdogStatus {
    Ok,
    Warning,
    Pending,
    Unavailable,
}

impl WatchdogStatus {
    /// Returns the stable lowercase status label used in human-readable output.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Warning => "warning",
            Self::Pending => "pending",
            Self::Unavailable => "unavailable",
        }
    }
}

/// Resource classified by the idle-resource watchdog.
#[allow(missing_docs)]
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WatchdogResource {
    Gpu,
    Cpu,
}

impl WatchdogResource {
    fn as_str(self) -> &'static str {
        match self {
            Self::Gpu => "gpu",
            Self::Cpu => "cpu",
        }
    }
}

/// Resource state inferred from sustained sampler history.
#[allow(missing_docs)]
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WatchdogClassification {
    Active,
    Idle,
    ResidentIdle,
    WrapperStuck,
    IoWaitLike,
    InsufficientWindow,
    NoSamples,
    MissingComputeSignal,
}

impl WatchdogClassification {
    /// Returns the stable lowercase classification label used in human-readable output.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Idle => "idle",
            Self::ResidentIdle => "resident_idle",
            Self::WrapperStuck => "wrapper_stuck",
            Self::IoWaitLike => "io_wait_like",
            Self::InsufficientWindow => "insufficient_window",
            Self::NoSamples => "no_samples",
            Self::MissingComputeSignal => "missing_compute_signal",
        }
    }
}

/// One watchdog observation over a sustained history window.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct WatchdogObservation {
    pub resource: WatchdogResource,
    pub status: WatchdogStatus,
    pub classification: WatchdogClassification,
    pub window_seconds: u64,
    pub observed_seconds: u64,
    pub sample_count: usize,
    pub mean_compute_pct: Option<f64>,
    pub max_compute_pct: Option<f64>,
    pub memory_resident_pct: Option<f64>,
    pub memory_signal: Option<String>,
    pub message: String,
}

/// Advisory watchdog snapshot included in status/stats outputs.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct WatchdogSnapshot {
    pub enabled: bool,
    pub action: WatchdogAction,
    pub status: WatchdogStatus,
    pub message: String,
    pub grace_period_seconds: u64,
    pub observations: Vec<WatchdogObservation>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub telemetry_coverage: Vec<CollectorCoverageSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub confidence_notes: Vec<String>,
}

impl WatchdogSnapshot {
    /// Returns the first warning message, if the watchdog is warning.
    #[must_use]
    pub fn warning_message(&self) -> Option<&str> {
        (self.status == WatchdogStatus::Warning).then_some(self.message.as_str())
    }
}

#[derive(Debug, Default)]
pub(crate) struct WatchdogBuildOutcome {
    pub(crate) snapshot: Option<WatchdogSnapshot>,
    pub(crate) notes: Vec<String>,
}

#[derive(Debug, Default)]
struct WatchdogHistory {
    interval_seconds: Option<u64>,
    collectors: Vec<CollectorStatus>,
    gpu_samples: BTreeMap<String, ResourceWindowSample>,
    cpu_samples: BTreeMap<String, ResourceWindowSample>,
    /// True when `cpu_samples` holds job-level CPU utilization derived from
    /// Slurm step `ave_cpu` deltas rather than node-wide `/proc/stat` (`ANA-10`).
    cpu_uses_job_level: bool,
    notes: Vec<String>,
}

#[derive(Debug, Default, Clone)]
struct ResourceWindowSample {
    compute_values_pct: Vec<f64>,
    memory_resident_pct: Option<f64>,
    memory_signal: Option<&'static str>,
}

#[derive(Debug, Default)]
struct CpuAccumulator {
    compute_values_pct: Vec<f64>,
}

/// Resolves the canonical job start timestamp for watchdog grace-period gating
/// so `status` and `stats` agree and never count `PENDING` queue time against
/// the running job's grace period.
///
/// Returns `None` when neither `state.json` nor scheduler queue diagnostics
/// report a start time yet (never falling back to `record.submitted_at`, which
/// includes arbitrary queue wait).
pub(super) fn resolve_watchdog_started_at(
    _record: &SubmissionRecord,
    queue_diagnostics: Option<&QueueDiagnostics>,
    runtime_state: Option<&ServiceRuntimeStateFile>,
) -> Option<u64> {
    runtime_state
        .and_then(|state| state.job_started_at)
        .or_else(|| {
            queue_diagnostics
                .and_then(|queue| queue.start_time.as_deref())
                .and_then(parse_scheduler_timestamp)
        })
        .or_else(|| {
            runtime_state.and_then(|state| {
                state
                    .services
                    .iter()
                    .filter_map(|service| service.started_at)
                    .min()
            })
        })
}

/// Builds an advisory idle-resource watchdog snapshot for a tracked job,
/// bounded by an optional canonical archive root and honoring `archive_mode`
/// (skipping external `ComposeSpec::load(spec_path)`).
pub(crate) fn build_watchdog_snapshot_bounded(
    spec_path: &Path,
    record: &SubmissionRecord,
    scheduler: &SchedulerStatus,
    started_at: Option<u64>,
    now: u64,
    archive_boundary: Option<&Path>,
    archive_mode: bool,
) -> WatchdogBuildOutcome {
    build_watchdog(
        spec_path,
        record,
        scheduler,
        started_at,
        WatchdogInputs {
            now,
            finished_at: None,
            archive_boundary,
            archive_mode,
            events: None,
            history: HistorySource::Files,
        },
    )
}

#[derive(Clone, Copy)]
pub(super) enum HistorySource<'a> {
    Files,
    Recorded(&'a RecordedTelemetry),
    Fleet(&'a RecordedTelemetry),
}

struct WatchdogInputs<'a> {
    now: u64,
    finished_at: Option<u64>,
    archive_boundary: Option<&'a Path>,
    archive_mode: bool,
    events: Option<&'a [JobEvent]>,
    history: HistorySource<'a>,
}

pub(super) fn build_observed_watchdog(
    spec_path: &Path,
    record: &SubmissionRecord,
    scheduler: &SchedulerStatus,
    started_at: Option<u64>,
    observation: &JobObservation,
    history: HistorySource<'_>,
) -> WatchdogBuildOutcome {
    let finished_at = observation.runtime_state().and_then(|state| {
        state.job_finished_at.or_else(|| {
            (!state.services.is_empty()
                && state.services.iter().all(|svc| svc.finished_at.is_some()))
            .then(|| {
                state
                    .services
                    .iter()
                    .filter_map(|svc| svc.finished_at)
                    .max()
            })
            .flatten()
        })
    });
    build_watchdog(
        spec_path,
        record,
        scheduler,
        started_at,
        WatchdogInputs {
            now: observation.observed_at,
            finished_at,
            archive_boundary: observation.boundary.as_deref(),
            archive_mode: observation.archive_mode,
            events: Some(observation.event_rows()),
            history,
        },
    )
}

/// Request enough history for either active policy while staying within
/// the fleet reader's hard per-file cap.
pub(super) fn polling_window_seconds(
    record: &SubmissionRecord,
    observation: &JobObservation,
) -> u64 {
    let path = &record.compose_file;
    let Some(config) =
        watchdog_config_for_record(path, record, false, &mut Vec::new()).filter(|c| c.enabled)
    else {
        return 0;
    };
    let phases = build_phase_watchdog_context_from_events(
        path,
        record,
        observation.observed_at,
        false,
        observation.event_rows(),
    );
    let active = phases.active_watchdog_override.as_ref();
    let gpu = merge_phase_watchdog_override(&config.gpu, active.and_then(|o| o.gpu.as_ref()));
    let cpu = merge_phase_watchdog_override(&config.cpu, active.and_then(|o| o.cpu.as_ref()));
    gpu.window.max(cpu.window)
}

fn build_watchdog(
    spec_path: &Path,
    record: &SubmissionRecord,
    scheduler: &SchedulerStatus,
    started_at: Option<u64>,
    input: WatchdogInputs<'_>,
) -> WatchdogBuildOutcome {
    let WatchdogInputs {
        now,
        finished_at,
        archive_boundary,
        archive_mode,
        events,
        history,
    } = input;
    let mut notes = Vec::new();
    let Some(config) = watchdog_config_for_record(spec_path, record, archive_mode, &mut notes)
    else {
        return WatchdogBuildOutcome {
            snapshot: None,
            notes,
        };
    };
    if !config.enabled {
        return WatchdogBuildOutcome {
            snapshot: None,
            notes,
        };
    }

    let expected_nodes = expected_nodes_for_record_with_mode(spec_path, record, archive_mode);
    let phase_ctx = match events {
        Some(events) => {
            build_phase_watchdog_context_from_events(spec_path, record, now, archive_mode, events)
        }
        None => build_phase_watchdog_context_bounded(
            spec_path,
            record,
            now,
            archive_boundary,
            archive_mode,
        ),
    };
    let snapshot = classify_watchdog_for_record_with_end(
        &WatchdogEvalContext {
            record,
            started_at,
            finished_at,
            config,
            expected_nodes,
            phase_ctx: &phase_ctx,
            archive_boundary,
            source: history,
        },
        scheduler,
        now,
    );
    WatchdogBuildOutcome {
        snapshot: Some(snapshot),
        notes,
    }
}

fn watchdog_config_for_record(
    spec_path: &Path,
    record: &SubmissionRecord,
    archive_mode: bool,
    notes: &mut Vec<String>,
) -> Option<EffectiveWatchdogConfig> {
    if let Some(snapshot_yaml) = record.config_snapshot_yaml.as_deref() {
        match EffectiveComposeConfig::snapshot_watchdog_config(snapshot_yaml) {
            Ok(config) => return config,
            Err(err) => {
                if archive_mode {
                    notes.push(format!("watchdog config snapshot unavailable: {err}"));
                    return None;
                }
                notes.push(format!(
                    "watchdog config snapshot unavailable; falling back to current spec: {err}"
                ));
            }
        }
    }
    if archive_mode {
        return None;
    }

    match load_recorded_spec(spec_path, record) {
        Ok(spec) => spec.slurm.effective_watchdog_config(),
        Err(err) => {
            notes.push(format!("watchdog config unavailable: {err}"));
            None
        }
    }
}

struct WatchdogEvalContext<'a> {
    record: &'a SubmissionRecord,
    started_at: Option<u64>,
    finished_at: Option<u64>,
    config: EffectiveWatchdogConfig,
    expected_nodes: u32,
    phase_ctx: &'a PhaseWatchdogContext,
    archive_boundary: Option<&'a Path>,
    source: HistorySource<'a>,
}

#[cfg(test)]
fn classify_watchdog_for_record(
    ctx: &WatchdogEvalContext<'_>,
    scheduler: &SchedulerStatus,
    now: u64,
) -> WatchdogSnapshot {
    classify_watchdog_for_record_with_end(ctx, scheduler, now)
}

fn classify_watchdog_for_record_with_end(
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

/// Evaluates recorded telemetry retrospectively for a finished/terminal job.
/// Never emits `WatchdogStatus::Pending` or `"watchdog waits for RUNNING jobs"`.
fn classify_terminal_watchdog_for_record(ctx: &WatchdogEvalContext<'_>) -> WatchdogSnapshot {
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

fn earliest_telemetry_timestamp(telemetry: &RecordedTelemetry) -> Option<u64> {
    telemetry
        .coverage_events
        .iter()
        .map(|ev| ev.ts)
        .chain(
            telemetry
                .gpu_rows
                .iter()
                .filter_map(|row| parse_rfc3339_utc_unix(&row.sampled_at)),
        )
        .chain(
            telemetry
                .cpu_rows
                .iter()
                .filter_map(|row| parse_rfc3339_utc_unix(row.sampled_at.as_deref()?)),
        )
        .chain(
            telemetry
                .slurm
                .iter()
                .flat_map(|s| &s.rows)
                .filter_map(|row| parse_rfc3339_utc_unix(&row.sampled_at)),
        )
        .min()
}

struct TerminalScanContext<'a> {
    resource: WatchdogResource,
    base_policy: &'a EffectiveWatchdogResourceConfig,
    samples: &'a BTreeMap<String, ResourceWindowSample>,
    interval_seconds: Option<u64>,
    grace_end_ts: u64,
    coverage: &'a CollectorCoverage,
    expected_nodes: u32,
    coverage_events: &'a [CoverageEvent],
    main_phase_intervals: &'a [MainPhaseWatchdogInterval],
    skip_coverage_suppression: bool,
}

/// Scans recorded samples chronologically in O(N) to find the earliest
/// timestamp `ts >= grace_end_ts` at which `base_policy` (with per-phase
/// watchdog overrides applied for the active phase at each evaluated window)
/// would have raised a sustained idle warning (honoring coverage suppression
/// strictly within `[window_start, ts_unix]`).
fn find_earliest_terminal_warning(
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

fn merge_phase_watchdog_override(
    base: &EffectiveWatchdogResourceConfig,
    override_cfg: Option<&WatchdogResourceConfig>,
) -> EffectiveWatchdogResourceConfig {
    let Some(ov) = override_cfg else {
        return base.clone();
    };
    EffectiveWatchdogResourceConfig {
        window: ov
            .window
            .map(crate::spec::SpecDuration::as_seconds)
            .unwrap_or(base.window),
        compute_below_pct: ov.compute_below_pct.unwrap_or(base.compute_below_pct),
        memory_resident_above_pct: ov
            .memory_resident_above_pct
            .unwrap_or(base.memory_resident_above_pct),
    }
}

fn filter_samples_for_phase(
    samples: &BTreeMap<String, ResourceWindowSample>,
    min_ts: Option<u64>,
    expect_idle_intervals: &[(u64, u64)],
) -> BTreeMap<String, ResourceWindowSample> {
    if min_ts.is_none() && expect_idle_intervals.is_empty() {
        return samples.clone();
    }
    samples
        .iter()
        .filter(|(timestamp, _)| {
            let Some(ts) = parse_rfc3339_utc_unix(timestamp) else {
                return true;
            };
            if let Some(floor) = min_ts
                && ts < floor
            {
                return false;
            }
            !expect_idle_intervals
                .iter()
                .any(|&(start, end)| ts >= start && ts < end)
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn watchdog_history(
    metrics_dir: &Path,
    record: &SubmissionRecord,
    data: &RecordedTelemetry,
    slurm_window: Option<u64>,
) -> WatchdogHistory {
    let interval_seconds = data.meta.as_ref().map(|m| m.interval_seconds);
    let collectors = data.reconciled_collectors();
    let mut notes = data.meta_error.iter().cloned().collect::<Vec<_>>();
    if let Some(warning) = data.protocol_version_warning() {
        notes.push(warning);
    }
    if data.skipped() > 0 {
        notes.push(format!("skipped {} malformed sampler rows", data.skipped()));
    }
    let mut cpu_samples = cpu_sample_history(&data.cpu_rows);
    let mut cpu_uses_job_level = false;
    // Only the fleet poll can defer Slurm memory/CPU evidence. Full observations
    // and watch refreshes already include the rows used to project stats.
    let deferred = slurm_window.filter(|_| data.slurm.is_none()).map(|window| {
        let tail = read_metrics_tail(
            &MetricsFile::Slurm.path_in(metrics_dir),
            window.saturating_add(metrics_latest_tick_window_seconds(interval_seconds)),
        );
        RecordedSlurm::from_lines(&tail.lines)
    });
    if let Some(slurm) = data.slurm.as_ref().or(deferred.as_ref()) {
        if slurm.skipped > 0 {
            notes.push(format!(
                "skipped {} malformed Slurm memory sampler rows",
                slurm.skipped
            ));
        }
        // Prefer job-level CPU utilization computed from Slurm step `ave_cpu`
        // deltas over raw unscaled node-wide `/proc/stat` CPU (`ANA-10`).
        if let Some(requested_cpus) =
            resolve_requested_cpus(&slurm.rows, record.config_snapshot_yaml.as_deref())
        {
            let job_cpu = slurm_job_cpu_utilization_series(&slurm.rows, requested_cpus);
            if !job_cpu.is_empty() {
                cpu_uses_job_level = true;
                cpu_samples = job_cpu
                    .into_iter()
                    .map(|(timestamp, util_pct)| {
                        (
                            timestamp,
                            ResourceWindowSample {
                                compute_values_pct: vec![util_pct],
                                memory_resident_pct: None,
                                memory_signal: None,
                            },
                        )
                    })
                    .collect();
            }
        }
        merge_cpu_memory_samples(
            &mut cpu_samples,
            slurm_memory_history(&slurm.rows, &mut notes),
        );
    }
    WatchdogHistory {
        interval_seconds,
        collectors,
        gpu_samples: gpu_sample_history(&data.gpu_rows),
        cpu_samples,
        cpu_uses_job_level,
        notes,
    }
}

fn gpu_sample_history(rows: &[GpuDeviceSampleRow]) -> BTreeMap<String, ResourceWindowSample> {
    // Group rows by parsed unix timestamp (falling back to raw `sampled_at`)
    // so `:00Z` and `:00.000Z` MIG/physical rows at the same second coalesce
    // inside `FleetTick::from_gpu_rows`.
    let mut by_unix: BTreeMap<u64, (String, Vec<GpuDeviceSampleRow>)> = BTreeMap::new();
    let mut by_raw: BTreeMap<String, Vec<GpuDeviceSampleRow>> = BTreeMap::new();
    for row in rows {
        if let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) {
            by_unix
                .entry(ts)
                .or_insert_with(|| (row.sampled_at.clone(), Vec::new()))
                .1
                .push(row.clone());
        } else {
            by_raw
                .entry(row.sampled_at.clone())
                .or_default()
                .push(row.clone());
        }
    }
    by_unix
        .into_values()
        .chain(by_raw)
        .map(|(timestamp, tick_rows)| {
            let tick = FleetTick::from_gpu_rows(&tick_rows);
            let memory_resident_pct = tick.vram_resident_pct();
            (
                timestamp,
                ResourceWindowSample {
                    compute_values_pct: tick.gpu_utils_pct,
                    memory_resident_pct,
                    memory_signal: memory_resident_pct.map(|_| "gpu_memory_used_total"),
                },
            )
        })
        .collect()
}

fn cpu_sample_history(rows: &[CpuSampleRow]) -> BTreeMap<String, ResourceWindowSample> {
    let mut samples: BTreeMap<String, CpuAccumulator> = BTreeMap::new();
    for row in rows {
        let Some(ts) = row.sampled_at.as_ref() else {
            continue;
        };
        if let Some(value) = row.cpu_util_pct {
            samples
                .entry(ts.clone())
                .or_default()
                .compute_values_pct
                .push(value);
        } else {
            samples.entry(ts.clone()).or_default();
        }
    }

    samples
        .into_iter()
        .map(|(timestamp, sample)| {
            (
                timestamp,
                ResourceWindowSample {
                    compute_values_pct: sample.compute_values_pct,
                    memory_resident_pct: None,
                    memory_signal: None,
                },
            )
        })
        .collect()
}

fn slurm_memory_history(rows: &[SlurmSampleRow], notes: &mut Vec<String>) -> BTreeMap<String, f64> {
    let mut samples: BTreeMap<String, f64> = BTreeMap::new();
    let mut noted = false;
    for row in rows {
        let step = match step_from_slurm_sample_row(row.clone()) {
            Ok(step) => step,
            Err(error) => {
                if !noted {
                    notes.push(format!("failed to parse Slurm memory sampler row: {error}"));
                    noted = true;
                }
                continue;
            }
        };
        if let Some(percent) = step_memory_resident_pct(&step) {
            let max = samples.entry(row.sampled_at.clone()).or_default();
            *max = max.max(percent);
        }
    }
    samples
}

fn merge_cpu_memory_samples(
    cpu_samples: &mut BTreeMap<String, ResourceWindowSample>,
    memory_samples: BTreeMap<String, f64>,
) {
    for (timestamp, memory_resident_pct) in memory_samples {
        let sample = cpu_samples.entry(timestamp).or_default();
        sample.memory_resident_pct = Some(memory_resident_pct);
        sample.memory_signal = Some("slurm_rss_alloc_tres");
    }
}

fn step_memory_resident_pct(step: &StepStats) -> Option<f64> {
    let observed = estimated_step_memory_bytes(&step.max_rss, &step.ave_rss, &step.ntasks)?;
    let allocated = find_tres_value(&step.alloc_tres_map, "mem")
        .or_else(|| find_tres_value(&step.alloc_tres_map, "memory"))
        .and_then(|value| parse_memory_bytes(&value))?;
    (allocated > 0).then(|| observed as f64 * 100.0 / allocated as f64)
}

#[cfg(test)]
fn classify_resource_window(
    resource: WatchdogResource,
    policy: &EffectiveWatchdogResourceConfig,
    samples: &BTreeMap<String, ResourceWindowSample>,
    interval_seconds: Option<u64>,
) -> WatchdogObservation {
    classify_resource_window_at(resource, policy, samples, interval_seconds, None)
}

fn classify_resource_window_at(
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
fn evaluation_window_start_unix(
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
fn suppress_unsafe_idle_conclusion(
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

struct RecentWindow<'a> {
    samples: Vec<(&'a str, &'a ResourceWindowSample, u64)>,
    observed_seconds: u64,
    stale_age_seconds: Option<u64>,
    mean_compute_pct: Option<f64>,
    max_compute_pct: Option<f64>,
    mean_memory_resident_pct: Option<f64>,
    memory_signal: Option<&'static str>,
}

fn live_sample_staleness_threshold(interval_seconds: Option<u64>) -> u64 {
    interval_seconds.unwrap_or(0).saturating_mul(3).max(60)
}

fn recent_window_samples<'a>(
    samples: &'a BTreeMap<String, ResourceWindowSample>,
    window_seconds: u64,
    interval_seconds: Option<u64>,
    live_now_unix: Option<u64>,
) -> RecentWindow<'a> {
    if let Some(now_unix) = live_now_unix
        && let Some((newest_ts, _)) = samples.iter().next_back()
        && let Some(newest_unix) = parse_scheduler_timestamp(newest_ts)
    {
        let age = now_unix.saturating_sub(newest_unix);
        if age > live_sample_staleness_threshold(interval_seconds) {
            return RecentWindow {
                samples: Vec::new(),
                observed_seconds: 0,
                stale_age_seconds: Some(age),
                mean_compute_pct: None,
                max_compute_pct: None,
                mean_memory_resident_pct: None,
                memory_signal: None,
            };
        }
    }

    let durations = duration_by_timestamp_for(samples.keys().cloned().collect(), interval_seconds);
    let mut selected = Vec::new();
    let mut observed_seconds = 0_u64;
    for (timestamp, sample) in samples.iter().rev() {
        let duration = durations.get(timestamp).copied().unwrap_or(1).max(1);
        selected.push((timestamp.as_str(), sample, duration));
        observed_seconds = observed_seconds.saturating_add(duration);
        if observed_seconds >= window_seconds {
            break;
        }
    }
    selected.reverse();

    let mut weighted_compute = 0.0;
    let mut compute_weight = 0_u64;
    let mut max_compute_pct = None;
    let mut weighted_memory = 0.0;
    let mut memory_weight = 0_u64;
    let mut memory_signal = None;
    for (_, sample, duration) in &selected {
        if !sample.compute_values_pct.is_empty() {
            let mean = sample.compute_values_pct.iter().sum::<f64>()
                / sample.compute_values_pct.len() as f64;
            weighted_compute += mean * *duration as f64;
            compute_weight = compute_weight.saturating_add(*duration);
            max_compute_pct = Some(max_compute_pct.map_or(mean, |value: f64| value.max(mean)));
        }
        if let Some(memory) = sample.memory_resident_pct {
            weighted_memory += memory * *duration as f64;
            memory_weight = memory_weight.saturating_add(*duration);
            memory_signal = sample.memory_signal.or(memory_signal);
        }
    }

    RecentWindow {
        samples: selected,
        observed_seconds,
        stale_age_seconds: None,
        mean_compute_pct: (compute_weight > 0).then(|| weighted_compute / compute_weight as f64),
        max_compute_pct,
        mean_memory_resident_pct: (memory_weight > 0)
            .then(|| weighted_memory / memory_weight as f64),
        memory_signal,
    }
}

fn duration_by_timestamp_for(
    timestamps: BTreeSet<String>,
    interval_seconds: Option<u64>,
) -> BTreeMap<String, u64> {
    let parsed = timestamps
        .iter()
        .filter_map(|timestamp| parse_scheduler_timestamp(timestamp).map(|unix| (timestamp, unix)))
        .collect::<Vec<_>>();
    if parsed.is_empty() {
        return timestamps
            .into_iter()
            .map(|timestamp| (timestamp, interval_seconds.unwrap_or(1).max(1)))
            .collect();
    }

    let mut durations = BTreeMap::new();
    for (index, (timestamp, unix)) in parsed.iter().enumerate() {
        let duration = parsed
            .get(index + 1)
            .and_then(|(_, next)| next.checked_sub(*unix))
            .filter(|value| *value > 0)
            .or(interval_seconds)
            .unwrap_or(1);
        let duration = interval_seconds
            .map(|interval| duration.min(interval))
            .unwrap_or(duration);
        durations.insert((*timestamp).clone(), duration.max(1));
    }
    durations
}

fn overall_status(observations: &[WatchdogObservation], notes: &[String]) -> WatchdogStatus {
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

fn overall_message(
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

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> EffectiveWatchdogResourceConfig {
        EffectiveWatchdogResourceConfig {
            window: 120,
            compute_below_pct: 2,
            memory_resident_above_pct: 20,
        }
    }

    fn sample(compute: f64, memory: Option<f64>) -> ResourceWindowSample {
        ResourceWindowSample {
            compute_values_pct: vec![compute],
            memory_resident_pct: memory,
            memory_signal: memory.map(|_| "test"),
        }
    }

    #[test]
    fn gpu_classifier_distinguishes_idle_and_resident_idle() {
        let samples = BTreeMap::from([
            ("2026-04-10T10:00:00Z".to_string(), sample(0.5, Some(5.0))),
            ("2026-04-10T10:01:00Z".to_string(), sample(0.4, Some(5.0))),
        ]);
        let idle = classify_resource_window(WatchdogResource::Gpu, &policy(), &samples, Some(60));
        assert_eq!(idle.status, WatchdogStatus::Warning);
        assert_eq!(idle.classification, WatchdogClassification::Idle);

        let resident = BTreeMap::from([
            ("2026-04-10T10:00:00Z".to_string(), sample(0.5, Some(60.0))),
            ("2026-04-10T10:01:00Z".to_string(), sample(0.4, Some(60.0))),
        ]);
        let resident =
            classify_resource_window(WatchdogResource::Gpu, &policy(), &resident, Some(60));
        assert_eq!(resident.status, WatchdogStatus::Warning);
        assert_eq!(
            resident.classification,
            WatchdogClassification::ResidentIdle
        );
    }

    #[test]
    fn gpu_classifier_uses_compute_not_memory_bandwidth() {
        let samples = BTreeMap::from([
            ("2026-04-10T10:00:00Z".to_string(), sample(0.0, Some(1.0))),
            ("2026-04-10T10:01:00Z".to_string(), sample(0.0, Some(1.0))),
        ]);
        let observation =
            classify_resource_window(WatchdogResource::Gpu, &policy(), &samples, Some(60));
        assert_eq!(observation.classification, WatchdogClassification::Idle);
        assert_eq!(observation.memory_resident_pct, Some(1.0));
    }

    #[test]
    fn cpu_classifier_distinguishes_wrapper_and_high_memory() {
        let low_memory = BTreeMap::from([
            ("2026-04-10T10:00:00Z".to_string(), sample(1.0, Some(3.0))),
            ("2026-04-10T10:01:00Z".to_string(), sample(1.0, Some(3.0))),
        ]);
        let wrapper =
            classify_resource_window(WatchdogResource::Cpu, &policy(), &low_memory, Some(60));
        assert_eq!(wrapper.classification, WatchdogClassification::WrapperStuck);

        let high_memory = BTreeMap::from([
            ("2026-04-10T10:00:00Z".to_string(), sample(1.0, Some(70.0))),
            ("2026-04-10T10:01:00Z".to_string(), sample(1.0, Some(70.0))),
        ]);
        let io_wait =
            classify_resource_window(WatchdogResource::Cpu, &policy(), &high_memory, Some(60));
        assert_eq!(io_wait.classification, WatchdogClassification::IoWaitLike);
    }

    #[test]
    fn classifier_waits_for_sustained_window() {
        let samples =
            BTreeMap::from([("2026-04-10T10:01:00Z".to_string(), sample(0.0, Some(1.0)))]);
        let observation =
            classify_resource_window(WatchdogResource::Gpu, &policy(), &samples, Some(60));
        assert_eq!(observation.status, WatchdogStatus::Pending);
        assert_eq!(
            observation.classification,
            WatchdogClassification::InsufficientWindow
        );
    }

    #[test]
    fn watchdog_memory_lookup_accepts_typed_tres_keys() {
        let step = StepStats {
            step_id: "123.0".into(),
            ntasks: "1".into(),
            ave_cpu: String::new(),
            ave_rss: String::new(),
            max_rss: "1G".into(),
            alloc_tres: "mem:node=4G".into(),
            tres_usage_in_ave: String::new(),
            alloc_tres_map: BTreeMap::from([("mem:node".into(), "4G".into())]),
            usage_tres_in_ave_map: BTreeMap::new(),
            gpu_count: None,
            gpu_util: None,
            gpu_mem: None,
        };

        assert_eq!(step_memory_resident_pct(&step), Some(25.0));
    }

    #[test]
    fn degraded_multi_node_coverage_suppresses_idle_classification() {
        let samples = BTreeMap::from([
            ("2026-04-10T10:00:00Z".to_string(), sample(0.0, Some(1.0))),
            ("2026-04-10T10:01:00Z".to_string(), sample(0.0, Some(1.0))),
        ]);
        let raw = classify_resource_window(WatchdogResource::Gpu, &policy(), &samples, Some(60));
        assert_eq!(raw.classification, WatchdogClassification::Idle);
        let coverage = CollectorCoverage {
            scope: super::super::telemetry::CollectorCoverageScope::BatchNode,
            expected_nodes: 4,
            observed_nodes: 1,
            degraded: true,
            currently_degraded: None,
            degraded_ticks: Some(1),
            reason: Some("fanout failed".into()),
        };

        let suppressed = suppress_unsafe_idle_conclusion(raw, &coverage, 4, None);

        assert_eq!(suppressed.status, WatchdogStatus::Unavailable);
        assert_eq!(
            suppressed.classification,
            WatchdogClassification::MissingComputeSignal
        );
        assert!(suppressed.message.contains("batch node only"));
        assert!(suppressed.message.contains("cannot support"));
    }

    const TWO_NODE_JOB_ID: &str = "4242";
    const IDLE_RUN_LAST_OFFSET_SECONDS: u64 = 300;

    fn two_node_record(submit_dir: &Path) -> SubmissionRecord {
        SubmissionRecord {
            schema_version: crate::job::model::SUBMISSION_SCHEMA_VERSION,
            backend: crate::job::model::SubmissionBackend::Slurm,
            kind: crate::job::model::SubmissionKind::Main,
            job_id: TWO_NODE_JOB_ID.into(),
            submitted_at: 0,
            compose_file: submit_dir.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: submit_dir.to_path_buf(),
            script_path: submit_dir.join("job.sbatch"),
            cache_dir: submit_dir.join("cache"),
            runtime_root: None,
            batch_log: submit_dir.join(format!("hpc-compose-{TWO_NODE_JOB_ID}.out")),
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
        }
    }

    fn idle_run_start_unix() -> u64 {
        parse_rfc3339_utc_unix("2026-04-10T10:00:00Z").expect("fixture start")
    }

    /// One recorded two-node run whose GPUs sit idle, sampled every 10 s from
    /// 10:00:00 to 10:05:00 (written by [`write_two_node_idle_gpu_run`]). With
    /// the 120 s watchdog window of [`policy`], the evaluation window starts
    /// at the sample stamped 10:03:10 (offset 190).
    #[derive(Clone, Copy)]
    struct IdleGpuRun {
        /// Offset of the one tick that sampled node01 only, if any.
        gap_offset_seconds: Option<u64>,
        /// Seconds from the gap tick's sample timestamp to its coverage
        /// event; every other tick's event follows its samples by one second.
        gap_event_delay_seconds: u64,
        /// Adds one more tick after the newest sample that found no GPU
        /// telemetry at all: it appends a coverage event and no sample.
        trailing_tick_without_samples: bool,
        /// Whether `coverage.jsonl` exists; runs recorded before per-tick
        /// coverage events have none.
        with_coverage_events: bool,
        /// The sampler's sticky run-wide `degraded` flag in `meta.json`.
        run_wide_degraded: bool,
    }

    impl IdleGpuRun {
        /// A run in which every tick sampled both nodes.
        fn without_gaps() -> Self {
            Self {
                gap_offset_seconds: None,
                gap_event_delay_seconds: 1,
                trailing_tick_without_samples: false,
                with_coverage_events: true,
                run_wide_degraded: false,
            }
        }

        /// A run whose tick at `gap_offset_seconds` missed node02, which the
        /// sampler also remembers in its sticky run-wide flag.
        fn with_gap_at(gap_offset_seconds: u64) -> Self {
            Self {
                gap_offset_seconds: Some(gap_offset_seconds),
                run_wide_degraded: true,
                ..Self::without_gaps()
            }
        }
    }

    fn write_two_node_idle_gpu_run(submit_dir: &Path, run: IdleGpuRun) {
        let metrics_dir = submit_dir
            .join(".hpc-compose")
            .join(TWO_NODE_JOB_ID)
            .join("metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        let meta = serde_json::json!({
            "interval_seconds": 10,
            "collectors": [{
                "name": "gpu",
                "enabled": true,
                "available": true,
                "note": null,
                "last_sampled_at": null,
                "coverage": {
                    "scope": "allocation",
                    "expected_nodes": 2,
                    "observed_nodes": 2,
                    "degraded": run.run_wide_degraded,
                    "degraded_ticks": run.run_wide_degraded.then_some(1),
                    "reason": run.run_wide_degraded.then_some("node02 sampler timeout")
                }
            }]
        });
        fs::write(metrics_dir.join("meta.json"), meta.to_string()).expect("meta");

        let start = idle_run_start_unix();
        let mut gpu_rows = String::new();
        let mut coverage_rows = String::new();
        for offset in (0..=IDLE_RUN_LAST_OFFSET_SECONDS).step_by(10) {
            let sampled_at = format!("2026-04-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
            let gap = run.gap_offset_seconds == Some(offset);
            let nodes: &[&str] = if gap {
                &["node01"]
            } else {
                &["node01", "node02"]
            };
            let event_delay_seconds = if gap { run.gap_event_delay_seconds } else { 1 };
            for node in nodes {
                let row = serde_json::json!({
                    "sampled_at": sampled_at,
                    "node": node,
                    "index": "0",
                    "uuid": format!("GPU-{node}"),
                    "utilization_gpu": "0",
                    "memory_used_mib": "100",
                    "memory_total_mib": "10000"
                });
                gpu_rows.push_str(&row.to_string());
                gpu_rows.push('\n');
            }
            let event = serde_json::json!({
                "ts": start + offset + event_delay_seconds,
                "collector": "gpu",
                "scope": "allocation",
                "expected_nodes": 2,
                "observed_nodes": nodes.len(),
                "degraded": gap,
                "reason": gap.then_some("node02 sampler timeout")
            });
            coverage_rows.push_str(&event.to_string());
            coverage_rows.push('\n');
        }
        if run.trailing_tick_without_samples {
            let event = serde_json::json!({
                "ts": start + IDLE_RUN_LAST_OFFSET_SECONDS + 11,
                "collector": "gpu",
                "scope": "unknown",
                "expected_nodes": 2,
                "observed_nodes": 0,
                "degraded": true,
                "reason": "nvidia-smi unavailable"
            });
            coverage_rows.push_str(&event.to_string());
            coverage_rows.push('\n');
        }
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_rows).expect("gpu samples");
        if run.with_coverage_events {
            fs::write(
                crate::tracked_paths::coverage_metrics_path(&metrics_dir),
                coverage_rows,
            )
            .expect("coverage events");
        }
    }

    fn classify_two_node_idle_gpu_run(run: IdleGpuRun) -> WatchdogObservation {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        write_two_node_idle_gpu_run(tmpdir.path(), run);
        let record = two_node_record(tmpdir.path());
        let scheduler = SchedulerStatus {
            state: "RUNNING".into(),
            source: crate::job::model::SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };
        let config = EffectiveWatchdogConfig {
            enabled: true,
            action: WatchdogAction::Warn,
            grace_period: 60,
            gpu: policy(),
            cpu: policy(),
        };
        let start = idle_run_start_unix();
        let phase_ctx = PhaseWatchdogContext::default();
        let snapshot = classify_watchdog_for_record(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: None,
                config,
                expected_nodes: 2,
                phase_ctx: &phase_ctx,
                archive_boundary: None,
                source: HistorySource::Files,
            },
            &scheduler,
            start + IDLE_RUN_LAST_OFFSET_SECONDS + 20,
        );
        snapshot
            .observations
            .into_iter()
            .find(|observation| observation.resource == WatchdogResource::Gpu)
            .expect("gpu observation")
    }

    fn assert_idle_warning_stands(observation: &WatchdogObservation) {
        assert_eq!(
            observation.status,
            WatchdogStatus::Warning,
            "{}",
            observation.message
        );
        assert_eq!(observation.classification, WatchdogClassification::Idle);
    }

    fn assert_idle_warning_blocked(observation: &WatchdogObservation) {
        assert_eq!(
            observation.status,
            WatchdogStatus::Unavailable,
            "{}",
            observation.message
        );
        assert_eq!(
            observation.classification,
            WatchdogClassification::MissingComputeSignal
        );
        assert!(observation.message.contains("cannot support"));
        assert!(
            !observation
                .message
                .to_ascii_lowercase()
                .contains("coverage"),
            "user-facing notes name telemetry, not coverage: {}",
            observation.message
        );
    }

    #[test]
    fn evaluation_window_starts_at_the_oldest_selected_sample() {
        let samples = (0..=IDLE_RUN_LAST_OFFSET_SECONDS)
            .step_by(10)
            .map(|offset| {
                (
                    format!("2026-04-10T10:{:02}:{:02}Z", offset / 60, offset % 60),
                    sample(0.0, None),
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            evaluation_window_start_unix(&samples, 120, Some(10), None),
            Some(idle_run_start_unix() + 190)
        );
        assert_eq!(
            evaluation_window_start_unix(&BTreeMap::new(), 120, Some(10), None),
            None
        );
    }

    #[test]
    fn uninterrupted_run_raises_the_idle_warning() {
        assert_idle_warning_stands(&classify_two_node_idle_gpu_run(IdleGpuRun::without_gaps()));
    }

    #[test]
    fn coverage_gap_that_ended_before_the_window_no_longer_blocks_the_idle_warning() {
        assert_idle_warning_stands(&classify_two_node_idle_gpu_run(IdleGpuRun::with_gap_at(50)));
    }

    #[test]
    fn gap_in_the_last_tick_before_the_window_does_not_block_the_idle_warning() {
        // The tick stamped at offset 180 is the last one before the window.
        // Its event lands as late as it can: one second before the samples of
        // the next tick, which open the window at offset 190.
        let run = IdleGpuRun {
            gap_event_delay_seconds: 9,
            ..IdleGpuRun::with_gap_at(180)
        };
        assert_idle_warning_stands(&classify_two_node_idle_gpu_run(run));
    }

    #[test]
    fn gap_in_the_first_tick_of_the_window_blocks_the_idle_warning() {
        // The tick stamped at offset 190 opens the window; its event counts
        // even when it lands in the same second as the tick's samples.
        for gap_event_delay_seconds in [0, 1] {
            let run = IdleGpuRun {
                gap_event_delay_seconds,
                ..IdleGpuRun::with_gap_at(190)
            };
            assert_idle_warning_blocked(&classify_two_node_idle_gpu_run(run));
        }
    }

    #[test]
    fn coverage_gap_inside_the_window_still_blocks_the_idle_warning() {
        assert_idle_warning_blocked(&classify_two_node_idle_gpu_run(IdleGpuRun::with_gap_at(
            250,
        )));
    }

    #[test]
    fn gap_in_the_newest_tick_blocks_the_idle_warning_even_when_its_event_lands_late() {
        // The newest samples are stamped at offset 300. When node02 times
        // out, the tick's event lands more than one sampling interval (10 s)
        // after that timestamp.
        for gap_event_delay_seconds in [1, 12] {
            let run = IdleGpuRun {
                gap_event_delay_seconds,
                ..IdleGpuRun::with_gap_at(IDLE_RUN_LAST_OFFSET_SECONDS)
            };
            assert_idle_warning_blocked(&classify_two_node_idle_gpu_run(run));
        }
    }

    #[test]
    fn tick_without_samples_after_the_newest_sample_blocks_the_idle_warning() {
        // Every recorded sample is complete and idle, but the collector found
        // no telemetry at all on the tick after the newest sample, so the
        // samples no longer describe the allocation's current state.
        let run = IdleGpuRun {
            trailing_tick_without_samples: true,
            ..IdleGpuRun::without_gaps()
        };
        assert_idle_warning_blocked(&classify_two_node_idle_gpu_run(run));
    }

    #[test]
    fn runs_without_coverage_events_keep_the_run_wide_coverage_rule() {
        // Without per-tick events nothing says when the interruption
        // happened, so the sampler's sticky run-wide flag decides.
        let interrupted = IdleGpuRun {
            with_coverage_events: false,
            ..IdleGpuRun::with_gap_at(50)
        };
        assert_idle_warning_blocked(&classify_two_node_idle_gpu_run(interrupted));

        let uninterrupted = IdleGpuRun {
            with_coverage_events: false,
            ..IdleGpuRun::without_gaps()
        };
        assert_idle_warning_stands(&classify_two_node_idle_gpu_run(uninterrupted));
    }

    #[test]
    fn legacy_watchdog_uses_ordered_live_overlays_and_skips_them_in_replay() {
        let tmp = tempfile::tempdir().unwrap();
        let mut record = two_node_record(tmp.path());
        fs::write(
            &record.compose_file,
            "services:\n  app:\n    image: alpine:3.20\n",
        )
        .unwrap();
        let first = tmp.path().join("first.yaml");
        let second = tmp.path().join("second.yaml");
        fs::write(
            &first,
            "slurm:\n  watchdog:\n    enabled: true\n    grace_period: 30\n",
        )
        .unwrap();
        fs::write(&second, "slurm:\n  watchdog:\n    grace_period: 90\n").unwrap();
        record.overlay_files = vec![first, second];
        let mut notes = Vec::new();
        let policy = watchdog_config_for_record(&record.compose_file, &record, false, &mut notes);
        assert_eq!(policy.map(|p| p.grace_period), Some(90), "{notes:?}");
        assert!(
            watchdog_config_for_record(&record.compose_file, &record, true, &mut notes).is_none()
        );
    }

    #[test]
    fn running_job_without_start_timestamp_stays_pending_and_archive_mode_skips_external_spec() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = two_node_record(tmpdir.path());
        assert_eq!(resolve_watchdog_started_at(&record, None, None), None);

        let scheduler = SchedulerStatus {
            state: "RUNNING".into(),
            source: crate::job::model::SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };
        let config = EffectiveWatchdogConfig {
            enabled: true,
            action: WatchdogAction::Warn,
            grace_period: 60,
            gpu: policy(),
            cpu: policy(),
        };
        let phase_ctx = PhaseWatchdogContext::default();
        let pending = classify_watchdog_for_record(
            &WatchdogEvalContext {
                record: &record,
                started_at: None,
                finished_at: None,
                config,
                expected_nodes: 2,
                phase_ctx: &phase_ctx,
                archive_boundary: None,
                source: HistorySource::Files,
            },
            &scheduler,
            idle_run_start_unix() + 9999,
        );
        assert_eq!(pending.status, WatchdogStatus::Pending);
        assert!(pending.message.contains("waiting for job start timestamp"));

        // External spec with watchdog enabled must NOT be loaded in archive_mode when snapshot is absent.
        let external_spec = tmpdir.path().join("external-compose.yaml");
        fs::write(
            &external_spec,
            "services:\n  app:\n    image: alpine:3.20\nslurm:\n  watchdog:\n    enabled: true\n",
        )
        .expect("external spec");
        let outcome = build_watchdog_snapshot_bounded(
            &external_spec,
            &record,
            &scheduler,
            Some(idle_run_start_unix()),
            idle_run_start_unix() + 500,
            Some(tmpdir.path()),
            true,
        );
        assert!(outcome.snapshot.is_none());
    }

    #[test]
    fn slurm_memory_history_records_parse_error_once_even_when_notes_is_non_empty() {
        let bad_row_1: SlurmSampleRow = serde_json::from_value(serde_json::json!({
            "sampled_at": "2026-04-10T10:00:00Z"
        }))
        .expect("bad row 1");
        let bad_row_2: SlurmSampleRow = serde_json::from_value(serde_json::json!({
            "sampled_at": "2026-04-10T10:00:05Z",
            "step_id": "123.0",
            "alloc_tres": "malformed-without-equals"
        }))
        .expect("bad row 2");
        let good_row: SlurmSampleRow = serde_json::from_value(serde_json::json!({
            "sampled_at": "2026-04-10T10:00:10Z",
            "step_id": "123.0",
            "ntasks": "1",
            "max_rss": "512M",
            "alloc_tres": "mem=1G"
        }))
        .expect("good row");

        let mut notes = vec!["skipped 1 malformed Slurm memory sampler rows".to_string()];
        let samples = slurm_memory_history(&[bad_row_1, bad_row_2, good_row], &mut notes);

        assert_eq!(
            notes.len(),
            2,
            "expected existing note plus one parse error note: {notes:?}"
        );
        assert!(
            notes[1].contains("failed to parse Slurm memory sampler row"),
            "unexpected parse error note: {:?}",
            notes[1]
        );
        let pct = samples
            .get("2026-04-10T10:00:10Z")
            .copied()
            .expect("valid sample retained");
        assert!((pct - 50.0).abs() < 1e-6, "expected 50% RSS, got {pct}");
    }

    #[test]
    fn watchdog_prefers_slurm_job_cpu_over_node_wide_proc_stat() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let mut record = two_node_record(tmpdir.path());
        record.config_snapshot_yaml = Some(
            "name: cpu-watchdog\nslurm:\n  cpus_per_task: 4\nservices:\n  app:\n    image: alpine:3.20\n"
                .to_string(),
        );
        let metrics_dir = tmpdir.path().join(".hpc-compose/4242/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            metrics_dir.join("meta.json"),
            serde_json::json!({
                "sampler_protocol": 1,
                "interval_seconds": 60,
                "collectors": [{
                    "name": "cpu",
                    "enabled": true,
                    "available": true,
                    "coverage": {
                        "scope": "allocation",
                        "expected_nodes": 1,
                        "observed_nodes": 1,
                        "degraded": false
                    }
                }]
            })
            .to_string(),
        )
        .expect("meta.json");

        // Case A (partial-node allocation): 1 of 4 requested cores busy on a
        // 32-core node => `/proc/stat` reports 3.1% (< 5%), while Slurm
        // `ave_cpu` increases 60s per 60s wall => 25% of 4 requested cores.
        // Watchdog must prefer job CPU and report Ok (no false alarm).
        fs::write(
            metrics_dir.join("cpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"node\":\"n0\",\"cpu_util_pct\":3.1,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:01:00Z\",\"node\":\"n0\",\"cpu_util_pct\":3.1,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:02:00Z\",\"node\":\"n0\",\"cpu_util_pct\":3.1,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:03:00Z\",\"node\":\"n0\",\"cpu_util_pct\":3.1,\"core_count\":32}\n",
            ),
        )
        .expect("cpu.jsonl");
        fs::write(
            metrics_dir.join("slurm.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:01:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:01:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:02:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:02:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:03:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:03:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
            ),
        )
        .expect("slurm.jsonl");

        let running = SchedulerStatus {
            source: super::super::model::SchedulerSource::Squeue,
            state: "RUNNING".to_string(),
            terminal: false,
            failed: false,
            detail: None,
        };
        let config = EffectiveWatchdogConfig {
            enabled: true,
            action: WatchdogAction::Warn,
            grace_period: 60,
            gpu: policy(),
            cpu: policy(),
        };
        let start = idle_run_start_unix();
        let phase_ctx = PhaseWatchdogContext::default();
        let active_snap = classify_watchdog_for_record(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: None,
                config: config.clone(),
                expected_nodes: 1,
                phase_ctx: &phase_ctx,
                archive_boundary: None,
                source: HistorySource::Files,
            },
            &running,
            start + 180,
        );
        assert_eq!(
            active_snap.status,
            WatchdogStatus::Ok,
            "25% job CPU on 4 allocated cores must not trigger false alarm despite 3.1% node CPU: {active_snap:?}"
        );

        // Case B (shared-node neighbor load): `/proc/stat` is 50% due to other
        // jobs on the node, while this job's `ave_cpu` stays flat at 0s with
        // 50% resident RSS => job CPU is 0% and watchdog MUST warn!
        fs::write(
            metrics_dir.join("cpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"node\":\"n0\",\"cpu_util_pct\":50.0,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:01:00Z\",\"node\":\"n0\",\"cpu_util_pct\":50.0,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:02:00Z\",\"node\":\"n0\",\"cpu_util_pct\":50.0,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:03:00Z\",\"node\":\"n0\",\"cpu_util_pct\":50.0,\"core_count\":32}\n",
            ),
        )
        .expect("cpu.jsonl");
        fs::write(
            metrics_dir.join("slurm.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:01:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:02:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:03:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
            ),
        )
        .expect("slurm.jsonl");
        let idle_snap = classify_watchdog_for_record(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: None,
                config,
                expected_nodes: 1,
                phase_ctx: &phase_ctx,
                archive_boundary: None,
                source: HistorySource::Files,
            },
            &running,
            start + 180,
        );
        assert_eq!(
            idle_snap.status,
            WatchdogStatus::Warning,
            "neighbor load on shared node must not mask 0% job CPU: {idle_snap:?}"
        );
    }

    #[test]
    fn terminal_job_watchdog_never_emits_pending_and_reports_retrospective_outcome() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = two_node_record(tmpdir.path());
        let start = idle_run_start_unix();
        let mk_terminal = |state: &str, failed: bool| SchedulerStatus {
            source: super::super::model::SchedulerSource::Sacct,
            state: state.to_string(),
            terminal: true,
            failed,
            detail: None,
        };
        let config = EffectiveWatchdogConfig {
            enabled: true,
            action: WatchdogAction::Warn,
            grace_period: 600,
            gpu: policy(),
            cpu: policy(),
        };

        // 1. Short completed job ending before the 10m grace period.
        let phase_ctx = PhaseWatchdogContext::default();
        let short = classify_watchdog_for_record_with_end(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: Some(start + 120),
                config: config.clone(),
                expected_nodes: 1,
                phase_ctx: &phase_ctx,
                archive_boundary: None,
                source: HistorySource::Files,
            },
            &mk_terminal("COMPLETED", false),
            start + 900,
        );
        assert_ne!(short.status, WatchdogStatus::Pending);
        assert!(!short.message.contains("waits for RUNNING"));
        assert_eq!(
            short.message,
            "did not run: job ended before the 10m grace period"
        );

        // 2. Completed run that sat GPU-idle past grace period + window -> "would have warned at +...".
        let metrics_dir = tmpdir.path().join(".hpc-compose/4242/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            metrics_dir.join("meta.json"),
            serde_json::json!({
                "sampler_protocol": 1,
                "interval_seconds": 60,
                "collectors": [{
                    "name": "gpu",
                    "enabled": true,
                    "available": true,
                    "coverage": {
                        "scope": "allocation",
                        "expected_nodes": 1,
                        "observed_nodes": 1,
                        "degraded": false
                    }
                }]
            })
            .to_string(),
        )
        .expect("meta.json");
        let mut gpu_lines = String::new();
        for minute in 0..=15_u64 {
            let stamp = format!("2026-04-10T10:{minute:02}:00Z");
            gpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{stamp}\",\"node\":\"n0\",\"index\":\"0\",\"uuid\":\"GPU-0\",\
                 \"utilization_gpu\":\"0\",\"memory_used_mib\":\"40960\",\"memory_total_mib\":\"81920\"}}\n"
            ));
        }
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).expect("gpu.jsonl");

        let warned = classify_watchdog_for_record_with_end(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: Some(start + 900),
                config: config.clone(),
                expected_nodes: 1,
                phase_ctx: &phase_ctx,
                archive_boundary: None,
                source: HistorySource::Files,
            },
            &mk_terminal("COMPLETED", false),
            start + 1200,
        );
        assert_eq!(warned.status, WatchdogStatus::Warning);
        assert!(
            warned.message.starts_with("would have warned at +"),
            "unexpected retrospective warning message: {:?}",
            warned.message
        );
        assert!(!warned.message.contains("waits for RUNNING"));

        // 3. Completed run that stayed busy past grace period -> "no warning during the run".
        let mut busy_lines = String::new();
        for minute in 0..=15_u64 {
            let stamp = format!("2026-04-10T10:{minute:02}:00Z");
            busy_lines.push_str(&format!(
                "{{\"sampled_at\":\"{stamp}\",\"node\":\"n0\",\"index\":\"0\",\"uuid\":\"GPU-0\",\
                 \"utilization_gpu\":\"85\",\"memory_used_mib\":\"40960\",\"memory_total_mib\":\"81920\"}}\n"
            ));
        }
        fs::write(metrics_dir.join("gpu.jsonl"), busy_lines).expect("busy gpu.jsonl");
        for (state, failed) in [
            ("COMPLETED", false),
            ("FAILED", true),
            ("TIMEOUT", true),
            ("CANCELLED", true),
        ] {
            let clean = classify_watchdog_for_record_with_end(
                &WatchdogEvalContext {
                    record: &record,
                    started_at: Some(start),
                    finished_at: Some(start + 900),
                    config: config.clone(),
                    expected_nodes: 1,
                    phase_ctx: &phase_ctx,
                    archive_boundary: None,
                    source: HistorySource::Files,
                },
                &mk_terminal(state, failed),
                start + 1200,
            );
            assert_eq!(clean.status, WatchdogStatus::Ok, "state={state}");
            assert_eq!(clean.message, "no warning during the run", "state={state}");
        }

        // 4. Disabled watchdog on terminal job stays absent (`None`).
        let mut disabled_rec = record;
        disabled_rec.config_snapshot_yaml = Some(
            "name: off\nslurm:\n  watchdog:\n    enabled: false\nservices:\n  app:\n    image: alpine:3.20\n"
                .to_string(),
        );
        let disabled = build_watchdog_snapshot_bounded(
            &disabled_rec.compose_file,
            &disabled_rec,
            &mk_terminal("COMPLETED", false),
            Some(start),
            start + 1200,
            Some(tmpdir.path()),
            true,
        );
        assert!(disabled.snapshot.is_none());
    }

    #[test]
    fn retrospective_watchdog_preserves_early_warning_despite_late_teardown_coverage_drop() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let run = IdleGpuRun {
            trailing_tick_without_samples: true,
            run_wide_degraded: true,
            ..IdleGpuRun::without_gaps()
        };
        write_two_node_idle_gpu_run(tmpdir.path(), run);
        let record = two_node_record(tmpdir.path());
        let start = idle_run_start_unix();
        let terminal = SchedulerStatus {
            state: "COMPLETED".into(),
            source: crate::job::model::SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: None,
        };
        let config = EffectiveWatchdogConfig {
            enabled: true,
            action: WatchdogAction::Warn,
            grace_period: 60,
            gpu: policy(),
            cpu: policy(),
        };
        let phase_ctx = PhaseWatchdogContext::default();
        let snap = classify_watchdog_for_record_with_end(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: Some(start + IDLE_RUN_LAST_OFFSET_SECONDS + 20),
                config,
                expected_nodes: 2,
                phase_ctx: &phase_ctx,
                archive_boundary: None,
                source: HistorySource::Files,
            },
            &terminal,
            start + IDLE_RUN_LAST_OFFSET_SECONDS + 30,
        );
        assert_eq!(
            snap.status,
            WatchdogStatus::Warning,
            "late teardown coverage drop must not erase earlier complete idle warning: {snap:?}"
        );
        assert!(snap.message.contains("would have warned"), "{snap:?}");
    }

    #[test]
    fn observed_watchdog_ignores_partial_service_finished_at_for_timeout_jobs() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let mut record = two_node_record(tmpdir.path());
        record.config_snapshot_yaml = Some(
            concat!(
                "name: timeout-watchdog\n",
                "slurm:\n",
                "  watchdog:\n",
                "    enabled: true\n",
                "    action: warn\n",
                "    grace_period: 60\n",
                "    gpu:\n",
                "      window: 120\n",
                "      compute_below_pct: 5\n",
                "      memory_resident_above_pct: 50\n",
                "    cpu:\n",
                "      window: 120\n",
                "      compute_below_pct: 5\n",
                "      memory_resident_above_pct: 50\n",
                "services:\n",
                "  init:\n",
                "    image: alpine:3.20\n",
                "  train:\n",
                "    image: alpine:3.20\n",
            )
            .to_string(),
        );
        write_two_node_idle_gpu_run(tmpdir.path(), IdleGpuRun::without_gaps());
        let start = idle_run_start_unix();
        // `init` finished after 10s (before grace period), while `train` was
        // killed by TIMEOUT before the supervisor wrote `job_finished_at` or `train.finished_at`.
        let state = serde_json::json!({
            "job_started_at": start,
            "job_finished_at": null,
            "services": [
                { "service_name": "init", "status": "exited", "finished_at": start + 10, "last_exit_code": 0 },
                { "service_name": "train", "status": "running", "finished_at": null }
            ]
        });
        fs::write(
            tmpdir.path().join(".hpc-compose/4242/state.json"),
            state.to_string(),
        )
        .expect("write state");
        let observation = JobObservation::for_stats(&record, false, false, None);
        let timeout_status = SchedulerStatus {
            state: "TIMEOUT".into(),
            source: crate::job::model::SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: None,
        };
        let outcome = build_observed_watchdog(
            &record.compose_file,
            &record,
            &timeout_status,
            Some(start),
            &observation,
            HistorySource::Files,
        );
        let snap = outcome.snapshot.expect("watchdog snapshot");
        assert_eq!(
            snap.status,
            WatchdogStatus::Warning,
            "partial service finished_at must not trigger false 'ended before grace period': {snap:?}"
        );
        assert!(
            !snap.message.contains("ended before"),
            "unexpected grace short-circuit: {}",
            snap.message
        );
    }

    #[test]
    fn terminal_watchdog_applies_per_phase_policy_overrides() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = two_node_record(tmpdir.path());
        let metrics_dir = tmpdir.path().join(".hpc-compose/4242/metrics");
        fs::create_dir_all(&metrics_dir).expect("metrics");
        fs::write(
            metrics_dir.join("meta.json"),
            serde_json::json!({
                "interval_seconds": 10,
                "collectors": [{
                    "name": "gpu",
                    "enabled": true,
                    "available": true,
                    "coverage": { "scope": "allocation", "expected_nodes": 1, "observed_nodes": 1, "degraded": false }
                }]
            })
            .to_string(),
        )
        .expect("meta");
        // GPU runs at 10% throughout (above base 5% threshold, below phase override 20% threshold).
        let mut gpu_rows = String::new();
        for offset in (0..=180u64).step_by(10) {
            let sampled_at = format!("2026-04-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
            gpu_rows.push_str(
                &serde_json::json!({
                    "sampled_at": sampled_at,
                    "node": "node01",
                    "index": "0",
                    "uuid": "GPU-0",
                    "utilization_gpu": "10",
                    "memory_used_mib": "1000",
                    "memory_total_mib": "10000"
                })
                .to_string(),
            );
            gpu_rows.push('\n');
        }
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_rows).expect("gpu");

        let start = idle_run_start_unix();
        let base_config = EffectiveWatchdogConfig {
            enabled: true,
            action: WatchdogAction::Warn,
            grace_period: 20,
            gpu: EffectiveWatchdogResourceConfig {
                window: 600,
                compute_below_pct: 5,
                memory_resident_above_pct: 20,
            },
            cpu: policy(),
        };
        let phase_ctx = PhaseWatchdogContext {
            main_phase_intervals: vec![MainPhaseWatchdogInterval {
                start: start + 60,
                end: start + 180,
                open: false,
                watchdog: Some(crate::spec::PhaseWatchdogOverride {
                    gpu: Some(WatchdogResourceConfig {
                        window: Some(crate::spec::SpecDuration(30)),
                        compute_below_pct: Some(20),
                        memory_resident_above_pct: None,
                    }),
                    cpu: None,
                }),
            }],
            ..PhaseWatchdogContext::default()
        };
        let terminal = SchedulerStatus {
            state: "COMPLETED".into(),
            source: crate::job::model::SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: None,
        };
        let snap = classify_watchdog_for_record_with_end(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: Some(start + 180),
                config: base_config,
                expected_nodes: 1,
                phase_ctx: &phase_ctx,
                archive_boundary: None,
                source: HistorySource::Files,
            },
            &terminal,
            start + 200,
        );
        assert_eq!(
            snap.status,
            WatchdogStatus::Warning,
            "per-phase override (20% threshold, 30s window) must trigger terminal warning: {snap:?}"
        );
    }

    #[test]
    fn live_watchdog_treats_stale_samples_as_insufficient_recent_data() {
        let samples = BTreeMap::from([
            ("2026-04-10T10:00:00Z".to_string(), sample(0.0, Some(1.0))),
            ("2026-04-10T10:01:00Z".to_string(), sample(0.0, Some(1.0))),
        ]);
        let newest = parse_scheduler_timestamp("2026-04-10T10:01:00Z").unwrap();

        // Fresh (30s old, <= max(3*60, 60) = 180s) -> warns normally.
        let fresh = classify_resource_window_at(
            WatchdogResource::Gpu,
            &policy(),
            &samples,
            Some(60),
            Some(newest + 30),
        );
        assert_eq!(fresh.status, WatchdogStatus::Warning);

        // Stale (300s old, > max(3*60, 60) = 180s) -> Pending / InsufficientWindow.
        let stale = classify_resource_window_at(
            WatchdogResource::Gpu,
            &policy(),
            &samples,
            Some(60),
            Some(newest + 300),
        );
        assert_eq!(stale.status, WatchdogStatus::Pending);
        assert_eq!(
            stale.classification,
            WatchdogClassification::InsufficientWindow
        );
        assert!(stale.message.contains("stale"), "{}", stale.message);
    }

    #[test]
    fn watchdog_enum_labels_warning_message_and_overall_status_and_message_cover_all_branches() {
        assert_eq!(WatchdogStatus::Ok.as_str(), "ok");
        assert_eq!(WatchdogStatus::Warning.as_str(), "warning");
        assert_eq!(WatchdogStatus::Pending.as_str(), "pending");
        assert_eq!(WatchdogStatus::Unavailable.as_str(), "unavailable");
        assert_eq!(WatchdogResource::Gpu.as_str(), "gpu");
        assert_eq!(WatchdogResource::Cpu.as_str(), "cpu");
        assert_eq!(WatchdogClassification::Active.as_str(), "active");
        assert_eq!(WatchdogClassification::Idle.as_str(), "idle");
        assert_eq!(
            WatchdogClassification::ResidentIdle.as_str(),
            "resident_idle"
        );
        assert_eq!(
            WatchdogClassification::WrapperStuck.as_str(),
            "wrapper_stuck"
        );
        assert_eq!(WatchdogClassification::IoWaitLike.as_str(), "io_wait_like");
        assert_eq!(
            WatchdogClassification::InsufficientWindow.as_str(),
            "insufficient_window"
        );
        assert_eq!(WatchdogClassification::NoSamples.as_str(), "no_samples");
        assert_eq!(
            WatchdogClassification::MissingComputeSignal.as_str(),
            "missing_compute_signal"
        );

        let make_obs = |resource, status, classification, msg: &str| WatchdogObservation {
            resource,
            status,
            classification,
            window_seconds: 60,
            observed_seconds: 60,
            sample_count: 2,
            mean_compute_pct: None,
            max_compute_pct: None,
            memory_resident_pct: None,
            memory_signal: None,
            message: msg.to_string(),
        };

        let warn_gpu = make_obs(
            WatchdogResource::Gpu,
            WatchdogStatus::Warning,
            WatchdogClassification::Idle,
            "gpu idle",
        );
        let warn_cpu = make_obs(
            WatchdogResource::Cpu,
            WatchdogStatus::Warning,
            WatchdogClassification::WrapperStuck,
            "cpu stuck",
        );
        let ok_gpu = make_obs(
            WatchdogResource::Gpu,
            WatchdogStatus::Ok,
            WatchdogClassification::Active,
            "gpu active",
        );
        let unavail_gpu = make_obs(
            WatchdogResource::Gpu,
            WatchdogStatus::Unavailable,
            WatchdogClassification::MissingComputeSignal,
            "gpu partial",
        );
        let pending_gpu = make_obs(
            WatchdogResource::Gpu,
            WatchdogStatus::Pending,
            WatchdogClassification::NoSamples,
            "gpu pending",
        );

        // Warning joins all warning messages.
        let warn_obs = vec![warn_gpu.clone(), warn_cpu.clone()];
        assert_eq!(overall_status(&warn_obs, &[]), WatchdogStatus::Warning);
        assert_eq!(
            overall_message(WatchdogStatus::Warning, &warn_obs, &[]),
            "gpu idle; cpu stuck"
        );

        // Ok beats Pending/Unavailable when no Warning.
        let ok_obs = vec![ok_gpu.clone(), unavail_gpu.clone()];
        assert_eq!(overall_status(&ok_obs, &[]), WatchdogStatus::Ok);
        assert_eq!(
            overall_message(WatchdogStatus::Ok, &ok_obs, &[]),
            "watchdog sees recent resource activity"
        );

        // Unavailable from observation vs notes vs fallback.
        let unavail_obs = vec![unavail_gpu.clone(), pending_gpu.clone()];
        assert_eq!(
            overall_status(&unavail_obs, &[]),
            WatchdogStatus::Unavailable
        );
        assert_eq!(
            overall_message(WatchdogStatus::Unavailable, &unavail_obs, &[]),
            "gpu partial"
        );
        let notes = vec!["skipped 2 malformed sampler rows".to_string()];
        assert_eq!(
            overall_status(std::slice::from_ref(&pending_gpu), &notes),
            WatchdogStatus::Unavailable
        );
        assert_eq!(
            overall_message(
                WatchdogStatus::Unavailable,
                std::slice::from_ref(&pending_gpu),
                &notes
            ),
            "skipped 2 malformed sampler rows"
        );
        assert_eq!(
            overall_message(WatchdogStatus::Unavailable, &[], &[]),
            "watchdog sampler history unavailable"
        );

        // Pending from observation vs empty fallback.
        assert_eq!(
            overall_status(std::slice::from_ref(&pending_gpu), &[]),
            WatchdogStatus::Pending
        );
        assert_eq!(
            overall_message(WatchdogStatus::Pending, &[pending_gpu], &[]),
            "gpu pending"
        );
        assert_eq!(overall_status(&[], &[]), WatchdogStatus::Pending);
        assert_eq!(
            overall_message(WatchdogStatus::Pending, &[], &[]),
            "watchdog is collecting sampler history"
        );

        // WatchdogSnapshot::warning_message
        let mut snap = WatchdogSnapshot {
            enabled: true,
            action: WatchdogAction::Warn,
            status: WatchdogStatus::Ok,
            message: "ok".to_string(),
            grace_period_seconds: 60,
            observations: Vec::new(),
            telemetry_coverage: Vec::new(),
            confidence_notes: Vec::new(),
        };
        assert_eq!(snap.warning_message(), None);
        snap.status = WatchdogStatus::Warning;
        snap.message = "idle gpu".to_string();
        assert_eq!(snap.warning_message(), Some("idle gpu"));
    }

    #[test]
    fn classify_resource_window_at_covers_no_samples_missing_compute_and_missing_memory_signals() {
        // Empty -> NoSamples / Pending
        let empty = BTreeMap::new();
        let no_samples =
            classify_resource_window_at(WatchdogResource::Gpu, &policy(), &empty, Some(60), None);
        assert_eq!(no_samples.status, WatchdogStatus::Pending);
        assert_eq!(no_samples.classification, WatchdogClassification::NoSamples);
        assert!(no_samples.message.contains("no sampler samples yet"));

        // Samples with memory only (no compute values) -> MissingComputeSignal / Pending
        let no_compute_sample = ResourceWindowSample {
            compute_values_pct: Vec::new(),
            memory_resident_pct: Some(50.0),
            memory_signal: Some("slurm_rss_alloc_tres"),
        };
        let missing_compute_samples = BTreeMap::from([
            (
                "2026-04-10T10:00:00Z".to_string(),
                no_compute_sample.clone(),
            ),
            ("2026-04-10T10:01:00Z".to_string(), no_compute_sample),
        ]);
        let missing_compute = classify_resource_window_at(
            WatchdogResource::Cpu,
            &policy(),
            &missing_compute_samples,
            Some(60),
            None,
        );
        assert_eq!(missing_compute.status, WatchdogStatus::Pending);
        assert_eq!(
            missing_compute.classification,
            WatchdogClassification::MissingComputeSignal
        );
        assert!(
            missing_compute
                .message
                .contains("no compute-utilization signal")
        );

        // GPU low compute with memory_resident_pct = None -> Idle
        let low_no_mem = BTreeMap::from([
            ("2026-04-10T10:00:00Z".to_string(), sample(0.5, None)),
            ("2026-04-10T10:01:00Z".to_string(), sample(0.2, None)),
        ]);
        let gpu_idle_no_mem = classify_resource_window_at(
            WatchdogResource::Gpu,
            &policy(),
            &low_no_mem,
            Some(60),
            None,
        );
        assert_eq!(gpu_idle_no_mem.status, WatchdogStatus::Warning);
        assert_eq!(gpu_idle_no_mem.classification, WatchdogClassification::Idle);
        assert!(
            gpu_idle_no_mem
                .message
                .contains("VRAM residency signal is unavailable")
        );

        // CPU low compute with memory_resident_pct = None -> WrapperStuck
        let cpu_stuck_no_mem = classify_resource_window_at(
            WatchdogResource::Cpu,
            &policy(),
            &low_no_mem,
            Some(60),
            None,
        );
        assert_eq!(cpu_stuck_no_mem.status, WatchdogStatus::Warning);
        assert_eq!(
            cpu_stuck_no_mem.classification,
            WatchdogClassification::WrapperStuck
        );
        assert!(
            cpu_stuck_no_mem
                .message
                .contains("CPU memory residency signal is unavailable")
        );

        // Active GPU / CPU above threshold -> Ok / Active
        let active_samples = BTreeMap::from([
            ("2026-04-10T10:00:00Z".to_string(), sample(42.0, Some(30.0))),
            ("2026-04-10T10:01:00Z".to_string(), sample(55.0, Some(35.0))),
        ]);
        let active_gpu = classify_resource_window_at(
            WatchdogResource::Gpu,
            &policy(),
            &active_samples,
            Some(60),
            None,
        );
        assert_eq!(active_gpu.status, WatchdogStatus::Ok);
        assert_eq!(active_gpu.classification, WatchdogClassification::Active);
        assert!(active_gpu.message.contains("gpu compute reached 55.0%"));
    }

    #[test]
    fn classify_watchdog_for_record_with_end_handles_pending_grace_active_and_expect_idle_phases() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let record = two_node_record(tmp.path());
        let config = EffectiveWatchdogConfig {
            enabled: true,
            action: WatchdogAction::Warn,
            grace_period: 120,
            gpu: policy(),
            cpu: policy(),
        };
        let start = parse_scheduler_timestamp("2026-04-10T10:00:00Z").unwrap();

        // Non-running (PENDING) scheduler state -> Pending
        let pending_sched = SchedulerStatus {
            state: "PENDING".into(),
            source: crate::job::model::SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };
        let empty_telemetry = RecordedTelemetry::default();
        let default_phase = PhaseWatchdogContext::default();
        let pending_snap = classify_watchdog_for_record_with_end(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: None,
                config: config.clone(),
                expected_nodes: 1,
                phase_ctx: &default_phase,
                archive_boundary: None,
                source: HistorySource::Recorded(&empty_telemetry),
            },
            &pending_sched,
            start + 300,
        );
        assert_eq!(pending_snap.status, WatchdogStatus::Pending);
        assert!(
            pending_snap
                .message
                .contains("watchdog waits for RUNNING jobs; scheduler state is PENDING")
        );

        // RUNNING within grace period -> Pending
        let running_sched = SchedulerStatus {
            state: "RUNNING".into(),
            source: crate::job::model::SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };
        let grace_snap = classify_watchdog_for_record_with_end(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: None,
                config: config.clone(),
                expected_nodes: 1,
                phase_ctx: &default_phase,
                archive_boundary: None,
                source: HistorySource::Recorded(&empty_telemetry),
            },
            &running_sched,
            start + 45,
        );
        assert_eq!(grace_snap.status, WatchdogStatus::Pending);
        assert!(
            grace_snap
                .message
                .contains("watchdog grace period active (45/120s)")
        );

        // RUNNING past grace with active GPU and CPU telemetry -> Ok / Active
        let mut telemetry = RecordedTelemetry {
            gpu_rows: vec![
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:02:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":60.0,"memory_used_mib":4000,"memory_total_mib":16000}"#,
                )
                .unwrap(),
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:03:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":70.0,"memory_used_mib":4000,"memory_total_mib":16000}"#,
                )
                .unwrap(),
            ],
            cpu_rows: vec![
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:02:00Z","node":"n0","cpu_util_pct":50.0}"#,
                )
                .unwrap(),
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:03:00Z","node":"n0","cpu_util_pct":55.0}"#,
                )
                .unwrap(),
            ],
            ..RecordedTelemetry::default()
        };
        telemetry.meta =
            Some(serde_json::from_str(r#"{"interval_seconds":60,"collectors":[]}"#).unwrap());
        let active_snap = classify_watchdog_for_record_with_end(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: None,
                config: config.clone(),
                expected_nodes: 1,
                phase_ctx: &default_phase,
                archive_boundary: None,
                source: HistorySource::Recorded(&telemetry),
            },
            &running_sched,
            start + 200,
        );
        assert_eq!(active_snap.status, WatchdogStatus::Ok);
        assert_eq!(active_snap.observations.len(), 2);
        assert_eq!(
            active_snap.observations[0].classification,
            WatchdogClassification::Active
        );
        assert_eq!(
            active_snap.observations[1].classification,
            WatchdogClassification::Active
        );

        // Declared expect_idle phase suppresses both GPU and CPU idle warnings
        let phase_ctx = PhaseWatchdogContext {
            active_expect_idle_gpu_phase: Some("checkpoint".into()),
            active_expect_idle_cpu_phase: Some("checkpoint".into()),
            ..PhaseWatchdogContext::default()
        };
        let suppressed_snap = classify_watchdog_for_record_with_end(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: None,
                config,
                expected_nodes: 1,
                phase_ctx: &phase_ctx,
                archive_boundary: None,
                source: HistorySource::Recorded(&empty_telemetry),
            },
            &running_sched,
            start + 200,
        );
        assert_eq!(suppressed_snap.status, WatchdogStatus::Ok);
        assert!(suppressed_snap.observations[0].message.contains(
            "gpu idle warning suppressed during declared expect_idle phase 'checkpoint'"
        ));
        assert!(suppressed_snap.observations[1].message.contains(
            "cpu idle warning suppressed during declared expect_idle phase 'checkpoint'"
        ));
    }

    #[test]
    fn classify_terminal_watchdog_covers_no_warning_grace_and_gpu_cpu_tie_breaks() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let record = two_node_record(tmp.path());
        let config = EffectiveWatchdogConfig {
            enabled: true,
            action: WatchdogAction::Warn,
            grace_period: 60,
            gpu: EffectiveWatchdogResourceConfig {
                window: 60,
                compute_below_pct: 5,
                memory_resident_above_pct: 20,
            },
            cpu: EffectiveWatchdogResourceConfig {
                window: 60,
                compute_below_pct: 5,
                memory_resident_above_pct: 20,
            },
        };
        let start = parse_scheduler_timestamp("2026-04-10T10:00:00Z").unwrap();

        // 1. No timestamps & no samples -> Ok ("no warning during the run")
        let empty_telemetry = RecordedTelemetry::default();
        let default_phase = PhaseWatchdogContext::default();
        let empty_snap = classify_terminal_watchdog_for_record(&WatchdogEvalContext {
            record: &record,
            started_at: None,
            finished_at: None,
            config: config.clone(),
            expected_nodes: 1,
            phase_ctx: &default_phase,
            archive_boundary: None,
            source: HistorySource::Recorded(&empty_telemetry),
        });
        assert_eq!(empty_snap.status, WatchdogStatus::Ok);
        assert_eq!(empty_snap.message, "no warning during the run");

        // 2. Telemetry-derived bounds shorter than grace period -> Ok ("did not run...")
        let short_telemetry = RecordedTelemetry {
            cpu_rows: vec![
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","cpu_util_pct":0.0}"#,
                )
                .unwrap(),
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:00:30Z","node":"n0","cpu_util_pct":0.0}"#,
                )
                .unwrap(),
            ],
            ..RecordedTelemetry::default()
        };
        let short_snap = classify_terminal_watchdog_for_record(&WatchdogEvalContext {
            record: &record,
            started_at: None,
            finished_at: None,
            config: config.clone(),
            expected_nodes: 1,
            phase_ctx: &default_phase,
            archive_boundary: None,
            source: HistorySource::Recorded(&short_telemetry),
        });
        assert_eq!(short_snap.status, WatchdogStatus::Ok);
        assert!(short_snap.message.contains("did not run: job ended before"));

        // 3. Both GPU and CPU warn with t_g == t_c (t_g <= t_c picks GPU as primary message)
        let meta = serde_json::from_str(r#"{"interval_seconds":30,"collectors":[]}"#).unwrap();
        let tie_telemetry = RecordedTelemetry {
            meta: Some(meta),
            gpu_rows: vec![
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:01:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":0.0,"memory_used_mib":100,"memory_total_mib":16000}"#,
                )
                .unwrap(),
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:01:30Z","node":"n0","uuid":"GPU-1","utilization_gpu":0.0,"memory_used_mib":100,"memory_total_mib":16000}"#,
                )
                .unwrap(),
            ],
            cpu_rows: vec![
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:01:00Z","node":"n0","cpu_util_pct":0.0}"#,
                )
                .unwrap(),
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:01:30Z","node":"n0","cpu_util_pct":0.0}"#,
                )
                .unwrap(),
            ],
            ..RecordedTelemetry::default()
        };
        let gpu_tie = classify_terminal_watchdog_for_record(&WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: Some(start + 180),
            config: config.clone(),
            expected_nodes: 1,
            phase_ctx: &default_phase,
            archive_boundary: None,
            source: HistorySource::Recorded(&tie_telemetry),
        });
        assert_eq!(gpu_tie.status, WatchdogStatus::Warning);
        assert_eq!(gpu_tie.observations.len(), 2);
        assert!(
            gpu_tie.message.contains("low GPU compute"),
            "t_g <= t_c must select GPU observation as primary: {}",
            gpu_tie.message
        );

        // 4. Both GPU and CPU warn with t_c < t_g -> CPU selected as primary message
        let meta2 = serde_json::from_str(r#"{"interval_seconds":30,"collectors":[]}"#).unwrap();
        let cpu_earlier_telemetry = RecordedTelemetry {
            meta: Some(meta2),
            gpu_rows: vec![
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:01:30Z","node":"n0","uuid":"GPU-1","utilization_gpu":0.0,"memory_used_mib":100,"memory_total_mib":16000}"#,
                )
                .unwrap(),
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:02:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":0.0,"memory_used_mib":100,"memory_total_mib":16000}"#,
                )
                .unwrap(),
            ],
            cpu_rows: vec![
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:00:30Z","node":"n0","cpu_util_pct":0.0}"#,
                )
                .unwrap(),
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:01:00Z","node":"n0","cpu_util_pct":0.0}"#,
                )
                .unwrap(),
            ],
            ..RecordedTelemetry::default()
        };
        let cpu_first = classify_terminal_watchdog_for_record(&WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: Some(start + 180),
            config: config.clone(),
            expected_nodes: 1,
            phase_ctx: &default_phase,
            archive_boundary: None,
            source: HistorySource::Recorded(&cpu_earlier_telemetry),
        });
        assert_eq!(cpu_first.status, WatchdogStatus::Warning);
        assert_eq!(cpu_first.observations.len(), 2);
        assert!(
            cpu_first.message.contains("low CPU compute"),
            "t_c < t_g must select CPU observation as primary: {}",
            cpu_first.message
        );

        // 5. Active run with no warning -> Ok ("no warning during the run")
        let meta3 = serde_json::from_str(r#"{"interval_seconds":30,"collectors":[]}"#).unwrap();
        let active_telemetry = RecordedTelemetry {
            meta: Some(meta3),
            gpu_rows: vec![
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:01:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":80.0,"memory_used_mib":4000,"memory_total_mib":16000}"#,
                )
                .unwrap(),
            ],
            cpu_rows: vec![
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:01:00Z","node":"n0","cpu_util_pct":50.0}"#,
                )
                .unwrap(),
            ],
            ..RecordedTelemetry::default()
        };
        let no_warn = classify_terminal_watchdog_for_record(&WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: Some(start + 180),
            config,
            expected_nodes: 1,
            phase_ctx: &default_phase,
            archive_boundary: None,
            source: HistorySource::Recorded(&active_telemetry),
        });
        assert_eq!(no_warn.status, WatchdogStatus::Ok);
        assert_eq!(no_warn.message, "no warning during the run");
    }

    #[test]
    fn filter_samples_for_phase_and_gpu_sample_history_and_watchdog_history_edge_cases() {
        // filter_samples_for_phase: min_ts, expect_idle_intervals, bad ts preserved, and no-op
        let samples = BTreeMap::from([
            ("2026-04-10T10:00:00Z".to_string(), sample(1.0, None)),
            ("2026-04-10T10:01:00Z".to_string(), sample(2.0, None)),
            ("2026-04-10T10:02:00Z".to_string(), sample(3.0, None)),
            ("2026-04-10T10:03:00Z".to_string(), sample(4.0, None)),
            ("not-a-timestamp".to_string(), sample(5.0, None)),
        ]);
        assert_eq!(filter_samples_for_phase(&samples, None, &[]).len(), 5);
        let t1 = parse_scheduler_timestamp("2026-04-10T10:01:00Z").unwrap();
        let t2 = parse_scheduler_timestamp("2026-04-10T10:02:00Z").unwrap();
        let t3 = parse_scheduler_timestamp("2026-04-10T10:03:00Z").unwrap();
        let filtered = filter_samples_for_phase(&samples, Some(t1), &[(t2, t3)]);
        assert!(!filtered.contains_key("2026-04-10T10:00:00Z"));
        assert!(filtered.contains_key("2026-04-10T10:01:00Z"));
        assert!(!filtered.contains_key("2026-04-10T10:02:00Z"));
        assert!(filtered.contains_key("2026-04-10T10:03:00Z"));
        assert!(filtered.contains_key("not-a-timestamp"));

        // gpu_sample_history: coalesces :00Z and :00.000Z at the same unix second + preserves raw unparseable ts
        let gpu_rows: Vec<GpuDeviceSampleRow> = vec![
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":20.0,"memory_used_mib":1000,"memory_total_mib":10000}"#,
            )
            .unwrap(),
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00.000Z","node":"n0","uuid":"GPU-2","utilization_gpu":40.0,"memory_used_mib":2000,"memory_total_mib":10000}"#,
            )
            .unwrap(),
            serde_json::from_str(
                r#"{"sampled_at":"bad-ts","node":"n0","uuid":"GPU-1","utilization_gpu":10.0,"memory_used_mib":500,"memory_total_mib":10000}"#,
            )
            .unwrap(),
        ];
        let gpu_hist = gpu_sample_history(&gpu_rows);
        assert_eq!(gpu_hist.len(), 2);
        let coalesced = gpu_hist
            .get("2026-04-10T10:00:00Z")
            .expect("coalesced tick");
        assert_eq!(coalesced.compute_values_pct.len(), 2);
        assert!(gpu_hist.contains_key("bad-ts"));

        // watchdog_history: records meta_error, protocol_version_warning, skipped sampler rows, and skipped Slurm rows
        let tmp = tempfile::tempdir().expect("tmpdir");
        let record = two_node_record(tmp.path());
        let telemetry = RecordedTelemetry {
            meta: Some(
                serde_json::from_str(
                    r#"{"interval_seconds":10,"sampler_protocol":999,"collectors":[]}"#,
                )
                .unwrap(),
            ),
            meta_error: Some("meta warning".into()),
            skipped_gpu: 2,
            slurm: Some(RecordedSlurm::from_lines(&[
                "{malformed-slurm-json".to_string()
            ])),
            ..RecordedTelemetry::default()
        };
        let hist = watchdog_history(tmp.path(), &record, &telemetry, None);
        assert!(hist.notes.iter().any(|n| n.contains("meta warning")));
        assert!(
            hist.notes
                .iter()
                .any(|n| n.contains("protocol version 999"))
        );
        assert!(
            hist.notes
                .iter()
                .any(|n| n.contains("skipped 2 malformed sampler rows"))
        );
        assert!(
            hist.notes
                .iter()
                .any(|n| n.contains("skipped 1 malformed Slurm memory sampler rows"))
        );
    }

    #[test]
    fn find_earliest_terminal_warning_and_build_watchdog_disabled_cover_edge_cases() {
        // Empty samples -> None
        let full_cov = CollectorCoverage {
            scope: super::super::telemetry::CollectorCoverageScope::Allocation,
            expected_nodes: 1,
            observed_nodes: 1,
            degraded: false,
            currently_degraded: Some(false),
            degraded_ticks: Some(0),
            reason: None,
        };
        let base_policy = policy();
        let empty = BTreeMap::new();
        assert!(
            find_earliest_terminal_warning(&TerminalScanContext {
                resource: WatchdogResource::Gpu,
                base_policy: &base_policy,
                samples: &empty,
                interval_seconds: Some(60),
                grace_end_ts: 0,
                coverage: &full_cov,
                expected_nodes: 1,
                coverage_events: &[],
                main_phase_intervals: &[],
                skip_coverage_suppression: true,
            })
            .is_none()
        );

        // Active spike resets low streak; unparseable timestamp is skipped; phase boundary resets streak
        let samples = BTreeMap::from([
            ("2026-04-10T10:00:00Z".to_string(), sample(0.5, Some(1.0))),
            ("2026-04-10T10:01:00Z".to_string(), sample(50.0, Some(1.0))),
            ("2026-04-10T10:02:00Z".to_string(), sample(0.5, Some(1.0))),
            ("not-a-date".to_string(), sample(0.5, Some(1.0))),
            ("2026-04-10T10:03:00Z".to_string(), sample(0.5, Some(1.0))),
        ]);
        let hit = find_earliest_terminal_warning(&TerminalScanContext {
            resource: WatchdogResource::Gpu,
            base_policy: &base_policy,
            samples: &samples,
            interval_seconds: Some(60),
            grace_end_ts: parse_scheduler_timestamp("2026-04-10T10:00:00Z").unwrap(),
            coverage: &full_cov,
            expected_nodes: 1,
            coverage_events: &[],
            main_phase_intervals: &[],
            skip_coverage_suppression: true,
        });
        let (warn_ts, obs) = hit.expect("should warn at 10:03 after reset at 10:01");
        assert_eq!(
            warn_ts,
            parse_scheduler_timestamp("2026-04-10T10:03:00Z").unwrap()
        );
        assert_eq!(obs.status, WatchdogStatus::Warning);

        // build_watchdog when watchdog is explicitly disabled returns snapshot: None with no notes
        let tmp = tempfile::tempdir().expect("tmpdir");
        let mut record = two_node_record(tmp.path());
        record.config_snapshot_yaml = Some(
            "name: disabled-wd\nslurm:\n  watchdog:\n    enabled: false\n    action: warn\n    grace_period: 60\n    gpu:\n      window: 120\n      compute_below_pct: 2\n      memory_resident_above_pct: 20\n    cpu:\n      window: 120\n      compute_below_pct: 2\n      memory_resident_above_pct: 20\nservices:\n  app:\n    image: alpine:3.21\n    command: sleep 10\n"
                .to_string(),
        );
        let sched = SchedulerStatus {
            state: "RUNNING".into(),
            source: crate::job::model::SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };
        let outcome = build_watchdog(
            &record.compose_file,
            &record,
            &sched,
            Some(1_700_000_000),
            WatchdogInputs {
                now: 1_700_000_500,
                finished_at: None,
                archive_boundary: None,
                archive_mode: false,
                events: Some(&[]),
                history: HistorySource::Recorded(&RecordedTelemetry::default()),
            },
        );
        assert!(outcome.snapshot.is_none());
        assert!(outcome.notes.is_empty());

        // Corrupt snapshot in archive_mode records note and returns None without reading external spec
        record.config_snapshot_yaml = Some(":::invalid-yaml:::".to_string());
        let archive_outcome = build_watchdog(
            &record.compose_file,
            &record,
            &sched,
            Some(1_700_000_000),
            WatchdogInputs {
                now: 1_700_000_500,
                finished_at: None,
                archive_boundary: Some(tmp.path()),
                archive_mode: true,
                events: Some(&[]),
                history: HistorySource::Recorded(&RecordedTelemetry::default()),
            },
        );
        assert!(archive_outcome.snapshot.is_none());
        assert!(
            archive_outcome
                .notes
                .iter()
                .any(|n| n.contains("watchdog config snapshot unavailable"))
        );
    }
}
