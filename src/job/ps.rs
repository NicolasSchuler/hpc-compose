use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use super::model::SubmissionRecord;
use super::scheduler::{PsServiceRow, QueueDiagnostics, SchedulerOptions, SchedulerStatus};
use super::status::{
    StatusSnapshot, build_ps_status_snapshot, build_ps_status_snapshot_with_status,
    build_status_snapshot_from_record,
};

/// Compose-style per-service snapshot returned by `ps`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PsSnapshot {
    pub record: SubmissionRecord,
    pub scheduler: SchedulerStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_diagnostics: Option<QueueDiagnostics>,
    pub log_dir: PathBuf,
    pub services: Vec<PsServiceRow>,
    pub attempt: Option<u32>,
    pub is_resume: Option<bool>,
    pub resume_dir: Option<PathBuf>,
}

/// Builds the tracked per-service snapshot used by `hpc-compose ps`.
pub fn build_ps_snapshot(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &SchedulerOptions,
) -> Result<PsSnapshot> {
    build_ps_status_snapshot(spec_path, job_id, options).map(ps_snapshot_from_status)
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
        .map(ps_snapshot_from_status)
}

/// Builds the `ps` snapshot from an already-loaded (e.g. `--archive-root`) record.
pub fn build_ps_snapshot_from_record(
    record: SubmissionRecord,
    options: &SchedulerOptions,
    archive_mode: bool,
) -> Result<PsSnapshot> {
    build_status_snapshot_from_record(record, options, false, None, false, archive_mode)
        .map(ps_snapshot_from_status)
}

fn ps_snapshot_from_status(status: StatusSnapshot) -> PsSnapshot {
    PsSnapshot {
        record: status.record,
        scheduler: status.scheduler,
        queue_diagnostics: status.queue_diagnostics,
        log_dir: status.log_dir,
        services: status.services,
        attempt: status.attempt,
        is_resume: status.is_resume,
        resume_dir: status.resume_dir,
    }
}
