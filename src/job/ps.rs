//! Compose-style per-service snapshot projection for the `ps` command.

use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use super::model::SubmissionRecord;
use super::observation::JobObservation;
use super::phases::LivePhaseStrip;
use super::scheduler::{PsServiceRow, QueueDiagnostics, SchedulerOptions, SchedulerStatus};
use super::status::{
    StatusSnapshot, build_ps_status_snapshot, build_ps_status_snapshot_with_status,
    build_status_snapshot_for_record, build_status_snapshot_from_record,
};

/// Compose-style per-service snapshot returned by `ps`.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PsSnapshot {
    /// Tracked submission metadata (projected via the public observation view on wire).
    #[schemars(with = "super::model::PublicSubmission<'static>")]
    #[serde(serialize_with = "SubmissionRecord::serialize_observation")]
    pub record: SubmissionRecord,
    /// Observed Slurm or local scheduler status for the job.
    pub scheduler: SchedulerStatus,
    /// Queue-wait diagnostics while pending, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_diagnostics: Option<QueueDiagnostics>,
    /// Active per-job service log directory.
    pub log_dir: PathBuf,
    /// Per-service runtime status rows in dependency order.
    pub services: Vec<PsServiceRow>,
    /// Active restart attempt index, if recorded in `state.json`.
    pub attempt: Option<u32>,
    /// Whether this attempt resumed from prior checkpoints, if recorded.
    pub is_resume: Option<bool>,
    /// Shared resume directory for this attempt, if configured.
    pub resume_dir: Option<PathBuf>,
    /// Compact live phase progression strip derived from `events.jsonl`, when phases exist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_strip: Option<LivePhaseStrip>,
    /// Unix time the job started, copied from
    /// [`StatusSnapshot::job_started_at_unix`]: the scheduler start while the
    /// job is `RUNNING`, otherwise the supervisor's recorded start. Absent
    /// while the job is queued or when no start is known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_started_at_unix: Option<u64>,
}

/// Builds the tracked per-service snapshot used by `hpc-compose ps`.
pub fn build_ps_snapshot(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &SchedulerOptions,
) -> Result<PsSnapshot> {
    build_ps_status_snapshot(spec_path, job_id, options).map(ps_snapshot_from_owned_status)
}

/// Builds the `ps` snapshot reusing an already-probed Slurm scheduler status
/// and queue diagnostics instead of re-probing. Local records derive their
/// status from runtime state as usual.
pub fn build_ps_snapshot_with_status(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &SchedulerOptions,
    prefetched: Option<(SchedulerStatus, Option<QueueDiagnostics>)>,
) -> Result<PsSnapshot> {
    build_ps_status_snapshot_with_status(spec_path, job_id, options, prefetched)
        .map(ps_snapshot_from_owned_status)
}

/// Builds the `ps` snapshot from an already-loaded (e.g. `--archive-root`) record.
pub fn build_ps_snapshot_from_record(
    record: SubmissionRecord,
    options: &SchedulerOptions,
    archive_mode: bool,
) -> Result<PsSnapshot> {
    build_status_snapshot_from_record(record, options, false, None, false, archive_mode)
        .map(ps_snapshot_from_owned_status)
}

/// Reuse the state, events and observation clock from the same watch refresh
/// as the metrics, without starting an independent watchdog or coverage read.
pub(crate) fn build_ps_snapshot_from_observation(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    prefetched: Option<(SchedulerStatus, Option<QueueDiagnostics>)>,
    observation: &JobObservation,
) -> Result<PsSnapshot> {
    build_status_snapshot_for_record(
        &record.compose_file,
        record.clone(),
        options,
        false,
        prefetched,
        false,
        observation,
    )
    .map(ps_snapshot_from_owned_status)
}

/// Converts an already-built [`StatusSnapshot`] into a [`PsSnapshot`] without
/// re-probing the scheduler.
#[must_use]
pub fn ps_snapshot_from_status(status: &StatusSnapshot) -> PsSnapshot {
    PsSnapshot {
        record: status.record.clone(),
        scheduler: status.scheduler.clone(),
        queue_diagnostics: status.queue_diagnostics.clone(),
        log_dir: status.log_dir.clone(),
        services: status.services.clone(),
        attempt: status.attempt,
        is_resume: status.is_resume,
        resume_dir: status.resume_dir.clone(),
        phase_strip: status.phase_strip.clone(),
        job_started_at_unix: status.job_started_at_unix,
    }
}

fn ps_snapshot_from_owned_status(status: StatusSnapshot) -> PsSnapshot {
    PsSnapshot {
        record: status.record,
        scheduler: status.scheduler,
        queue_diagnostics: status.queue_diagnostics,
        log_dir: status.log_dir,
        services: status.services,
        attempt: status.attempt,
        is_resume: status.is_resume,
        resume_dir: status.resume_dir,
        phase_strip: status.phase_strip,
        job_started_at_unix: status.job_started_at_unix,
    }
}
