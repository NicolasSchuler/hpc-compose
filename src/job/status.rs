//! Combined tracked-job status snapshot assembly and verification DTOs.

use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use super::attention::{
    AttentionCoverageInput, AttentionFirstFailure, AttentionInput, AttentionServiceInput,
    AttentionSummary, AttentionWatchdogInput, FreshnessSummary, derive_attention_and_freshness,
};
use super::events::cursor_from_events_report;
use super::model::{SubmissionBackend, SubmissionRecord};
use super::observation::JobObservation;
use super::phases::{LivePhaseStrip, build_live_phase_strip_from_events};
use super::polling::FleetMetrics;
use super::record::{is_regular_file_within_boundary, load_submission_record, log_dir_for_record};
use super::runtime_state::{
    active_restart_failures_in_window, first_failure_from_runtime_state, runtime_state_by_service,
};
use super::sampler_protocol::{RecordedTelemetry, load_collector_coverage_summaries_bounded};
use super::scheduler::{
    ArrayStatusSnapshot, BatchLogStatus, PsServiceRow, QueueDiagnostics, SchedulerOptions,
    SchedulerStatus, ServiceAssertionStatus, ServiceLogStatus, active_launcher_pid,
    build_archive_scheduler_status, build_array_status_snapshot, build_batch_log_status,
    build_local_scheduler_status, derive_service_duration_seconds, derive_service_status_with_mode,
    probe_status_components, reconcile_scheduler_status, resolve_job_start_for_state_unix,
};
use super::telemetry::{
    CollectorCoverageSummary, collector_coverage_summaries, expected_nodes_for_record_with_mode,
};
use super::watchdog::{
    HistorySource, WatchdogSnapshot, build_observed_watchdog, polling_window_seconds,
    resolve_watchdog_started_at,
};

/// Local consistency report for a tracked job status snapshot.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct StatusVerificationReport {
    /// Schema version of the verification report (`1`).
    pub schema_version: u32,
    /// `true` when zero error-severity checks failed.
    pub ok: bool,
    /// Number of failed checks with `error` severity.
    pub errors: usize,
    /// Number of failed checks with `warning` severity.
    pub warnings: usize,
    /// Individual consistency checks evaluated for this job.
    pub checks: Vec<StatusVerificationCheck>,
}

/// One verification check result.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct StatusVerificationCheck {
    /// Stable machine-readable check identifier.
    pub id: String,
    /// Severity level (`error`, `warning`, or `info`).
    pub severity: String,
    /// Outcome status (`pass`, `warn`, `fail`, or `skip`).
    pub status: String,
    /// Short one-line summary of the check result.
    pub summary: String,
    /// Optional extended diagnostic detail explaining the finding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Optional actionable follow-up suggestion for the operator.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggestion: Option<String>,
}

/// Combined tracked-job status returned by the `status` command.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct StatusSnapshot {
    /// Tracked submission metadata (projected via the public observation view on wire).
    #[schemars(with = "super::model::PublicSubmission<'static>")]
    #[serde(serialize_with = "SubmissionRecord::serialize_observation")]
    pub record: SubmissionRecord,
    /// Observed Slurm or local scheduler status for the job.
    pub scheduler: SchedulerStatus,
    /// Queue-wait reason and estimated start diagnostics while pending, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_diagnostics: Option<QueueDiagnostics>,
    /// Per-task summary for Slurm job arrays, when the job is an array.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub array: Option<ArrayStatusSnapshot>,
    /// Optional local consistency verification report (`status --verify`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<StatusVerificationReport>,
    /// Active per-job service log directory.
    pub log_dir: PathBuf,
    /// Existence and size metadata for the Slurm batch output log.
    pub batch_log: BatchLogStatus,
    /// Per-service runtime status rows in dependency order.
    pub services: Vec<PsServiceRow>,
    /// Per-collector telemetry node-coverage summaries, when metrics exist.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub telemetry_coverage: Vec<CollectorCoverageSummary>,
    /// Stall/idle watchdog evaluation snapshot, when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watchdog: Option<WatchdogSnapshot>,
    /// Active restart attempt index, if recorded in `state.json`.
    pub attempt: Option<u32>,
    /// Whether this attempt resumed from prior checkpoints, if recorded.
    pub is_resume: Option<bool>,
    /// Shared resume directory for this attempt, if configured.
    pub resume_dir: Option<PathBuf>,
    /// Deterministic job-fact attention summary.
    pub attention: AttentionSummary,
    /// Observer transport freshness summary.
    pub freshness: FreshnessSummary,
    /// Compact live phase progression strip derived from `events.jsonl`, when phases exist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_strip: Option<LivePhaseStrip>,
    /// Unix time the job started, as every elapsed-time and walltime display
    /// counts it: the scheduler start while the job is `RUNNING`, otherwise
    /// the supervisor's recorded start. Absent while the job is queued or
    /// when no start is known; queue time is never included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_started_at_unix: Option<u64>,
}

/// Builds the tracked status snapshot used by `hpc-compose status`.
pub fn build_status_snapshot(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &SchedulerOptions,
) -> Result<StatusSnapshot> {
    build_status_snapshot_core(spec_path, job_id, options, false, None, true)
}

impl StatusSnapshot {
    /// The historical first failure is actionable only if that service is
    /// still failing. A successful retry can leave another service to fix.
    pub(crate) fn failed_service(&self) -> Option<&PsServiceRow> {
        failed_service(&self.services, self.attention.first_failure.as_ref())
    }
}

fn failed_service<'a>(
    services: &'a [PsServiceRow],
    first_failure: Option<&AttentionFirstFailure>,
) -> Option<&'a PsServiceRow> {
    first_failure
        .and_then(|first| {
            services
                .iter()
                .find(|row| row.service_name == first.service && row.is_failed())
        })
        .or_else(|| PsServiceRow::first_failed(services))
}

/// Builds the tracked status snapshot, optionally including Slurm array rows.
pub fn build_status_snapshot_with_array(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &SchedulerOptions,
    include_array: bool,
) -> Result<StatusSnapshot> {
    build_status_snapshot_core(spec_path, job_id, options, include_array, None, true)
}

/// Builds the tracked status snapshot reusing an already-probed raw Slurm
/// scheduler status (from [`super::scheduler::probe_scheduler_status_many`]) instead of re-probing.
///
/// The prefetched pair is used only for Slurm-backed records; local records
/// derive their status from runtime state as usual. Callers that batch probes
/// over many jobs (e.g. `diff --jobs`) thread the batched result through here so
/// each snapshot avoids a per-job squeue/sacct spawn.
pub fn build_status_snapshot_with_status(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &SchedulerOptions,
    prefetched: Option<(SchedulerStatus, Option<QueueDiagnostics>)>,
) -> Result<StatusSnapshot> {
    build_status_snapshot_core(spec_path, job_id, options, false, prefetched, true)
}

/// Lightweight tracked status assembly for `ps`: skips batch-log stat,
/// watchdog sampler scans, and collector coverage I/O that `ps` discards.
pub(super) fn build_ps_status_snapshot(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &SchedulerOptions,
) -> Result<StatusSnapshot> {
    build_status_snapshot_core(spec_path, job_id, options, false, None, false)
}

/// [`build_ps_status_snapshot`] reusing an already-probed Slurm scheduler
/// status instead of re-probing (the watch UI probes on its own cadence).
pub(super) fn build_ps_status_snapshot_with_status(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &SchedulerOptions,
    prefetched: Option<(SchedulerStatus, Option<QueueDiagnostics>)>,
) -> Result<StatusSnapshot> {
    build_status_snapshot_core(spec_path, job_id, options, false, prefetched, false)
}

/// Builds the tracked status snapshot from an already-loaded submission record
/// (supporting both live tracked runs and read-only `--archive-root` replay).
pub fn build_status_snapshot_from_record(
    record: SubmissionRecord,
    options: &SchedulerOptions,
    include_array: bool,
    prefetched: Option<(SchedulerStatus, Option<QueueDiagnostics>)>,
    include_telemetry: bool,
    archive_mode: bool,
) -> Result<StatusSnapshot> {
    let spec_path = record.compose_file.clone();
    let observation = JobObservation::for_status(&record, archive_mode);
    build_status_snapshot_for_record(
        &spec_path,
        record,
        options,
        include_array,
        prefetched,
        include_telemetry,
        &observation,
    )
}

fn build_status_snapshot_core(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &SchedulerOptions,
    include_array: bool,
    prefetched: Option<(SchedulerStatus, Option<QueueDiagnostics>)>,
    include_telemetry: bool,
) -> Result<StatusSnapshot> {
    let record = load_submission_record(spec_path, job_id)?;
    let observation = JobObservation::for_status(&record, false);
    build_status_snapshot_for_record(
        spec_path,
        record,
        options,
        include_array,
        prefetched,
        include_telemetry,
        &observation,
    )
}

pub(super) fn build_status_snapshot_for_record(
    spec_path: &Path,
    record: SubmissionRecord,
    options: &SchedulerOptions,
    include_array: bool,
    prefetched: Option<(SchedulerStatus, Option<QueueDiagnostics>)>,
    include_telemetry: bool,
    observation: &JobObservation,
) -> Result<StatusSnapshot> {
    let scheduler = observed_scheduler(&record, options, prefetched, observation);
    assemble_status(
        spec_path,
        record,
        options,
        include_array,
        scheduler,
        include_telemetry.then_some(HistorySource::Files),
        observation,
    )
}

type SchedulerObservation = (SchedulerStatus, Option<QueueDiagnostics>);

fn observed_scheduler(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    prefetched: Option<SchedulerObservation>,
    observation: &JobObservation,
) -> SchedulerObservation {
    let runtime_state = observation.runtime_state();
    let now = observation.observed_at;
    if observation.offline {
        (build_archive_scheduler_status(runtime_state), None)
    } else {
        match record.backend {
            SubmissionBackend::Slurm => {
                let (raw_scheduler, queue_diagnostics) =
                    prefetched.unwrap_or_else(|| probe_status_components(&record.job_id, options));
                (
                    reconcile_scheduler_status(raw_scheduler, record.submitted_at, None, now),
                    queue_diagnostics,
                )
            }
            SubmissionBackend::Local => (build_local_scheduler_status(runtime_state), None),
        }
    }
}

pub(super) fn build_status_snapshot_from_observation(
    record: SubmissionRecord,
    options: &SchedulerOptions,
    prefetched: Option<SchedulerObservation>,
    observation: &JobObservation,
    telemetry: &RecordedTelemetry,
) -> Result<StatusSnapshot> {
    let spec_path = record.compose_file.clone();
    let scheduler = observed_scheduler(&record, options, prefetched, observation);
    assemble_status(
        &spec_path,
        record,
        options,
        false,
        scheduler,
        Some(HistorySource::Recorded(telemetry)),
        observation,
    )
}

/// One scheduler observation chooses both the reader budget and the status
/// reported for this poll. The same tails are available to the job briefs.
pub(crate) fn build_inventory_snapshot(
    record: SubmissionRecord,
    options: &SchedulerOptions,
    prefetched: Option<SchedulerObservation>,
    observation: &JobObservation,
) -> Result<(StatusSnapshot, FleetMetrics)> {
    let scheduler = observed_scheduler(&record, options, prefetched, observation);
    let window = if scheduler.0.terminal {
        0
    } else {
        polling_window_seconds(&record, observation)
    };
    let metrics = FleetMetrics::load(&record, scheduler.0.terminal, window);
    let spec_path = record.compose_file.clone();
    let snapshot = assemble_status(
        &spec_path,
        record,
        options,
        false,
        scheduler,
        Some(HistorySource::Fleet(&metrics.data)),
        observation,
    )?;
    Ok((snapshot, metrics))
}

fn assemble_status(
    spec_path: &Path,
    record: SubmissionRecord,
    options: &SchedulerOptions,
    include_array: bool,
    (scheduler, queue_diagnostics): SchedulerObservation,
    history: Option<HistorySource<'_>>,
    observation: &JobObservation,
) -> Result<StatusSnapshot> {
    let now = observation.observed_at;
    let archive_boundary = observation.boundary.as_deref();
    let archive_mode = observation.offline;
    let runtime_state = observation.runtime_state();
    let log_status = |path: &Path, inspect: bool| {
        if inspect
            && (archive_boundary.is_none()
                || is_regular_file_within_boundary(path, archive_boundary))
        {
            build_batch_log_status(path, now)
        } else {
            BatchLogStatus {
                path: path.to_owned(),
                present: false,
                updated_age_seconds: None,
                updated_at: None,
            }
        }
    };
    let batch_log = log_status(&record.batch_log, history.is_some());
    let archived_running = archive_mode && scheduler.state.eq_ignore_ascii_case("RUNNING");
    let runtime_state_by_service = runtime_state.map(runtime_state_by_service);
    let mut services = Vec::with_capacity(record.service_logs.len());
    for (service_name, path) in &record.service_logs {
        let log_status = log_status(path, true);
        let runtime_state = runtime_state_by_service
            .as_ref()
            .and_then(|state| state.get(service_name));
        let slurm_allocation_terminal =
            record.backend == SubmissionBackend::Slurm && scheduler.terminal;
        let launcher_pid = if archive_mode || slurm_allocation_terminal {
            None
        } else {
            runtime_state.and_then(|state| active_launcher_pid(state, record.backend))
        };
        services.push(ServiceLogStatus {
            service_name: service_name.clone(),
            path: path.clone(),
            present: log_status.present,
            updated_age_seconds: log_status.updated_age_seconds,
            updated_at: log_status.updated_at,
            log_path: runtime_state
                .filter(|_| !archive_mode)
                .and_then(|state| state.log_path.clone())
                .or_else(|| Some(path.clone())),
            step_name: runtime_state.and_then(|state| state.step_name.clone()),
            launch_index: runtime_state.and_then(|state| state.launch_index),
            launcher_pid,
            healthy: runtime_state.and_then(|state| match state.healthy {
                Some(true) => Some(true),
                Some(false)
                    if launcher_pid.is_some() || state.readiness_configured == Some(true) =>
                {
                    Some(false)
                }
                Some(false) => None,
                None => launcher_pid.map(|_| false),
            }),
            completed_successfully: runtime_state.and_then(|state| state.completed_successfully),
            readiness_configured: runtime_state.and_then(|state| state.readiness_configured),
            status: Some(
                derive_service_status_with_mode(
                    &scheduler,
                    runtime_state,
                    record.backend,
                    archive_mode,
                )
                .as_str()
                .to_string(),
            ),
            failure_policy_mode: runtime_state.and_then(|state| {
                state
                    .failure_policy_mode
                    .as_ref()
                    .map(|mode| mode.as_str().to_string())
            }),
            restart_count: runtime_state.and_then(|state| state.restart_count),
            max_restarts: runtime_state.and_then(|state| state.max_restarts),
            window_seconds: runtime_state.and_then(|state| state.window_seconds),
            max_restarts_in_window: runtime_state.and_then(|state| state.max_restarts_in_window),
            restart_failures_in_window: runtime_state
                .and_then(|state| active_restart_failures_in_window(state, now))
                .or_else(|| runtime_state.and_then(|state| state.restart_failures_in_window)),
            last_exit_code: runtime_state.and_then(|state| state.last_exit_code),
            started_at: runtime_state.and_then(|state| state.started_at),
            ready_at: runtime_state.and_then(|state| state.ready_at),
            finished_at: runtime_state.and_then(|state| state.finished_at),
            stop_reason: runtime_state.and_then(|state| {
                state
                    .stop_reason
                    .as_ref()
                    .map(|reason| reason.as_str().to_string())
            }),
            duration_seconds: runtime_state.and_then(|state| {
                state.duration_seconds.or_else(|| {
                    derive_service_duration_seconds(
                        state.started_at,
                        state.finished_at,
                        now,
                        launcher_pid.is_some()
                            || (archived_running
                                && state.last_exit_code.is_none()
                                && state.stop_reason.is_none()
                                && state.backoff_until_unix.is_none()),
                    )
                })
            }),
            assertions: runtime_state
                .and_then(|state| state.assertions.as_ref())
                .map(ServiceAssertionStatus::from),
            placement_mode: runtime_state.and_then(|state| state.placement_mode.clone()),
            nodes: runtime_state.and_then(|state| state.nodes),
            ntasks: runtime_state.and_then(|state| state.ntasks),
            ntasks_per_node: runtime_state.and_then(|state| state.ntasks_per_node),
            nodelist: runtime_state.and_then(|state| state.nodelist.clone()),
        });
    }
    let array = if include_array && !archive_mode {
        Some(build_array_status_snapshot(
            &record,
            Some(&record.job_id),
            options,
        )?)
    } else {
        None
    };
    let events_report = observation.events.as_ref();
    let events = events_report.map_or(&[][..], |report| report.events.as_slice());
    let cursor = events_report.and_then(cursor_from_events_report);

    let (watchdog, telemetry_coverage) = if let Some(history) = history {
        let watchdog_started_at =
            resolve_watchdog_started_at(&record, queue_diagnostics.as_ref(), runtime_state);
        let watchdog = build_observed_watchdog(
            spec_path,
            &record,
            &scheduler,
            watchdog_started_at,
            observation,
            history,
        )
        .snapshot;
        // An evaluated watchdog has already reconciled coverage from this
        // observation. Disabled or pending watchdogs skip the sampler entirely.
        let telemetry_coverage =
            if let Some(evaluated) = watchdog.as_ref().filter(|wd| !wd.observations.is_empty()) {
                evaluated.telemetry_coverage.clone()
            } else {
                let expected_nodes =
                    expected_nodes_for_record_with_mode(spec_path, &record, archive_mode);
                match history {
                    HistorySource::Files => load_collector_coverage_summaries_bounded(
                        &record,
                        expected_nodes,
                        archive_boundary,
                    ),
                    HistorySource::Recorded(data) | HistorySource::Fleet(data) => {
                        let collectors = data.reconciled_collectors();
                        collector_coverage_summaries(&collectors, expected_nodes)
                    }
                }
            };
        (watchdog, telemetry_coverage)
    } else {
        (None, Vec::new())
    };

    let first_failure = runtime_state
        .and_then(first_failure_from_runtime_state)
        .map(Into::into);
    let mut attention_services = services
        .iter()
        .map(|svc| {
            let rt = runtime_state_by_service
                .as_ref()
                .and_then(|map| map.get(&svc.service_name));
            AttentionServiceInput {
                name: svc.service_name.as_str(),
                status: svc.status.as_deref().unwrap_or("unknown"),
                readiness_configured: svc.readiness_configured.unwrap_or(false),
                last_exit_code: svc.last_exit_code,
                assertion_failed: svc.assertions.as_ref().is_some_and(|a| {
                    a.status
                        .as_deref()
                        .is_some_and(|s| s.eq_ignore_ascii_case("failed"))
                }),
                first_failure_exit_code: rt.and_then(|r| r.first_failure_exit_code),
                backoff_until_unix: rt.and_then(|r| r.backoff_until_unix),
            }
        })
        .collect::<Vec<_>>();
    // Keep service display order independent from the failure headline.
    if let Some(first) = failed_service(&services, first_failure.as_ref()) {
        attention_services.sort_by_key(|svc| svc.name != first.service_name);
    }
    let attention_coverage = telemetry_coverage
        .iter()
        .map(|cov| {
            let expected = cov.coverage.expected_nodes as usize;
            let observed = cov.coverage.observed_nodes as usize;
            let ratio = if expected > 0 {
                (observed as f64 / expected as f64).clamp(0.0, 1.0)
            } else {
                1.0
            };
            AttentionCoverageInput {
                collector: cov.collector.as_str(),
                degraded: cov.coverage.degraded,
                currently_degraded: cov.coverage.is_incomplete_now(),
                expected_nodes: expected,
                observed_nodes: observed,
                coverage_ratio: ratio,
            }
        })
        .collect();
    let attention_watchdog = watchdog.as_ref().map(|wd| AttentionWatchdogInput {
        status: wd.status.as_str(),
        reason: (!wd.message.trim().is_empty()).then_some(wd.message.as_str()),
    });
    let (phase_strip, phase_signals) = build_live_phase_strip_from_events(
        Some(spec_path),
        &record,
        events,
        archive_mode,
        now,
        scheduler.terminal,
        observation.terminal_end,
    );
    // One start for the "walltime imminent" rule, the walltime gauge, and
    // every elapsed-time display that reads this snapshot.
    let job_started_at_unix = resolve_job_start_for_state_unix(
        &scheduler,
        queue_diagnostics.as_ref(),
        runtime_state.and_then(|s| s.job_started_at),
    );
    let attention_input = AttentionInput {
        job_id: record.job_id.as_str(),
        scheduler_state: scheduler.state.as_str(),
        scheduler_terminal: scheduler.terminal,
        scheduler_failed: scheduler.failed,
        queue_reason: queue_diagnostics
            .as_ref()
            .and_then(|q| q.pending_reason.as_deref()),
        requested_walltime_seconds: record.requested_walltime.as_ref().map(|w| w.seconds),
        job_started_at: job_started_at_unix,
        state_updated_at_unix: runtime_state.and_then(|s| s.updated_at_unix),
        archive_mode,
        observed_at_unix: now,
        cursor,
        services: attention_services,
        first_failure,
        coverage: attention_coverage,
        watchdog: attention_watchdog,
        phase_overruns: phase_signals.active_overruns,
        phase_too_short: phase_signals.too_short_phases,
    };
    let (attention, freshness) = derive_attention_and_freshness(&attention_input);

    Ok(StatusSnapshot {
        log_dir: log_dir_for_record(&record),
        batch_log,
        record,
        scheduler,
        queue_diagnostics,
        array,
        verification: None,
        services,
        telemetry_coverage,
        watchdog,
        attempt: runtime_state.and_then(|state| state.attempt),
        is_resume: runtime_state.and_then(|state| state.is_resume),
        resume_dir: runtime_state.and_then(|state| state.resume_dir.clone()),
        attention,
        freshness,
        phase_strip,
        job_started_at_unix,
    })
}
