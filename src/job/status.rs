//! Combined tracked-job status snapshot assembly and verification DTOs.

use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::time_util::unix_timestamp_now;

use super::model::{SubmissionBackend, SubmissionRecord};
use super::record::{load_submission_record, log_dir_for_record};
use super::runtime_state::{
    active_restart_failures_in_window, load_runtime_state_bounded, runtime_state_by_service,
};
use super::sampler_protocol::load_collector_coverage_summaries_bounded;
use super::scheduler::{
    ArrayStatusSnapshot, BatchLogStatus, PsServiceRow, QueueDiagnostics, SchedulerOptions,
    SchedulerStatus, ServiceAssertionStatus, ServiceLogStatus, active_launcher_pid,
    build_archive_scheduler_status, build_array_status_snapshot, build_batch_log_status,
    build_local_scheduler_status, build_log_status, derive_service_duration_seconds,
    derive_service_status_with_mode, parse_scheduler_timestamp, probe_status_components,
    reconcile_scheduler_status,
};
use super::telemetry::{CollectorCoverageSummary, expected_nodes_for_record};
use super::watchdog::{WatchdogSnapshot, build_watchdog_snapshot};

/// Local consistency report for a tracked job status snapshot.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct StatusVerificationReport {
    pub schema_version: u32,
    pub ok: bool,
    pub errors: usize,
    pub warnings: usize,
    pub checks: Vec<StatusVerificationCheck>,
}

/// One verification check result.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct StatusVerificationCheck {
    pub id: String,
    pub severity: String,
    pub status: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggestion: Option<String>,
}

/// Combined tracked-job status returned by the `status` command.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct StatusSnapshot {
    pub record: SubmissionRecord,
    pub scheduler: SchedulerStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_diagnostics: Option<QueueDiagnostics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub array: Option<ArrayStatusSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<StatusVerificationReport>,
    pub log_dir: PathBuf,
    pub batch_log: BatchLogStatus,
    pub services: Vec<PsServiceRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub telemetry_coverage: Vec<CollectorCoverageSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watchdog: Option<WatchdogSnapshot>,
    pub attempt: Option<u32>,
    pub is_resume: Option<bool>,
    pub resume_dir: Option<PathBuf>,
}

/// Builds the tracked status snapshot used by `hpc-compose status`.
pub fn build_status_snapshot(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &SchedulerOptions,
) -> Result<StatusSnapshot> {
    build_status_snapshot_core(spec_path, job_id, options, false, None, true)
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
    build_status_snapshot_for_record(
        &spec_path,
        record,
        options,
        include_array,
        prefetched,
        include_telemetry,
        archive_mode,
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
    build_status_snapshot_for_record(
        spec_path,
        record,
        options,
        include_array,
        prefetched,
        include_telemetry,
        false,
    )
}

fn build_status_snapshot_for_record(
    spec_path: &Path,
    record: SubmissionRecord,
    options: &SchedulerOptions,
    include_array: bool,
    prefetched: Option<(SchedulerStatus, Option<QueueDiagnostics>)>,
    include_telemetry: bool,
    archive_mode: bool,
) -> Result<StatusSnapshot> {
    let now = unix_timestamp_now();
    let archive_boundary = archive_mode.then_some(record.submit_dir.as_path());
    let runtime_state = load_runtime_state_bounded(&record, archive_boundary);
    let (scheduler, queue_diagnostics) = if archive_mode {
        (build_archive_scheduler_status(runtime_state.as_ref()), None)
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
            SubmissionBackend::Local => {
                (build_local_scheduler_status(runtime_state.as_ref()), None)
            }
        }
    };
    let batch_log = if include_telemetry {
        build_batch_log_status(&record.batch_log, now)
    } else {
        BatchLogStatus {
            path: record.batch_log.clone(),
            present: false,
            updated_age_seconds: None,
            updated_at: None,
        }
    };
    let runtime_state_by_service = runtime_state.as_ref().map(runtime_state_by_service);
    let mut services = Vec::with_capacity(record.service_logs.len());
    for (service_name, path) in &record.service_logs {
        let log_status = build_log_status(path, now);
        let runtime_state = runtime_state_by_service
            .as_ref()
            .and_then(|state| state.get(service_name));
        let launcher_pid = if archive_mode {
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
                .and_then(|state| state.log_path.clone())
                .or_else(|| Some(path.clone())),
            step_name: runtime_state.and_then(|state| state.step_name.clone()),
            launch_index: runtime_state.and_then(|state| state.launch_index),
            launcher_pid,
            healthy: runtime_state
                .and_then(|state| launcher_pid.map(|_| state.healthy.unwrap_or(false))),
            completed_successfully: runtime_state.and_then(|state| state.completed_successfully),
            readiness_configured: runtime_state.and_then(|state| state.readiness_configured),
            status: Some(
                derive_service_status_with_mode(
                    &scheduler,
                    runtime_state,
                    record.backend,
                    archive_mode,
                )
                .to_string(),
            ),
            failure_policy_mode: runtime_state.and_then(|state| state.failure_policy_mode.clone()),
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
            stop_reason: runtime_state.and_then(|state| state.stop_reason.clone()),
            duration_seconds: runtime_state.and_then(|state| {
                state.duration_seconds.or_else(|| {
                    derive_service_duration_seconds(
                        state.started_at,
                        state.finished_at,
                        now,
                        launcher_pid.is_some(),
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
    let (watchdog, telemetry_coverage) = if include_telemetry {
        let watchdog_started_at = queue_diagnostics
            .as_ref()
            .and_then(|queue| queue.start_time.as_deref())
            .and_then(parse_scheduler_timestamp);
        let watchdog =
            build_watchdog_snapshot(spec_path, &record, &scheduler, watchdog_started_at, now)
                .snapshot;
        let expected_nodes = expected_nodes_for_record(spec_path, &record);
        let telemetry_coverage =
            load_collector_coverage_summaries_bounded(&record, expected_nodes, archive_boundary);
        (watchdog, telemetry_coverage)
    } else {
        (None, Vec::new())
    };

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
        attempt: runtime_state.as_ref().and_then(|state| state.attempt),
        is_resume: runtime_state.as_ref().and_then(|state| state.is_resume),
        resume_dir: runtime_state
            .as_ref()
            .and_then(|state| state.resume_dir.clone()),
    })
}
