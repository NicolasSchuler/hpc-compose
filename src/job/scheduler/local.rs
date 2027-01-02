//! Local and archive scheduler status derivation, host process probing, and
//! `scancel` job cancellation and queue withdrawal.

use std::process::Command;

use anyhow::{Context, Result};

use crate::job::model::{JobState, SchedulerSource, normalize_scheduler_state};
use crate::job::runtime_state::ServiceRuntimeStateFile;
use crate::job::scheduler_command::{SchedulerCommandError, run_scheduler_command};

use super::probes::probe_scheduler_status;
use super::state::{build_scheduler_status, is_terminal_state};
use super::{SchedulerOptions, SchedulerStatus};

pub(crate) fn build_local_scheduler_status(
    runtime_state: Option<&ServiceRuntimeStateFile>,
) -> SchedulerStatus {
    let supervisor_pid = runtime_state
        .and_then(|state| state.supervisor_pid)
        .filter(|pid| *pid > 0);
    if let Some(state) = runtime_state
        .and_then(|state| state.job_status.clone())
        .map(|state| normalize_scheduler_state(&state))
        && is_terminal_state(&state)
    {
        return build_scheduler_status(state, SchedulerSource::LocalOnly);
    }

    if let Some(pid) = supervisor_pid
        && pid_is_running(pid)
    {
        let state = runtime_state
            .and_then(|state| state.job_status.clone())
            .map(|state| normalize_scheduler_state(&state))
            .unwrap_or_else(|| JobState::Running.as_str().to_string());
        return SchedulerStatus {
            state,
            source: SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: None,
        };
    }

    if let Some(exit_code) = runtime_state.and_then(|state| state.job_exit_code) {
        return build_scheduler_status(
            if exit_code == 0 {
                JobState::Completed
            } else {
                JobState::Failed
            }
            .as_str()
            .to_string(),
            SchedulerSource::LocalOnly,
        );
    }

    if let Some(pid) = supervisor_pid {
        return SchedulerStatus {
            state: JobState::Failed.as_str().to_string(),
            source: SchedulerSource::LocalOnly,
            terminal: true,
            failed: true,
            detail: Some(format!(
                "local supervisor pid {pid} exited before recording a terminal outcome"
            )),
        };
    }

    if runtime_state.is_some() {
        return SchedulerStatus {
            state: JobState::WaitingForLocalRuntime.as_str().to_string(),
            source: SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: Some(
                "local runtime state exists but the supervisor has not reported a terminal outcome yet"
                    .to_string(),
            ),
        };
    }

    SchedulerStatus {
        state: JobState::WaitingForLocalRuntime.as_str().to_string(),
        source: SchedulerSource::LocalOnly,
        terminal: false,
        failed: false,
        detail: Some(
            "local runtime state has not been written yet; waiting for the launcher to initialize"
                .to_string(),
        ),
    }
}

/// Derives a read-only scheduler status purely from an archived `state.json`
/// without probing live host PIDs (which could collide on another machine).
pub(crate) fn build_archive_scheduler_status(
    runtime_state: Option<&ServiceRuntimeStateFile>,
) -> SchedulerStatus {
    if let Some(state) = runtime_state
        .and_then(|state| state.job_status.clone())
        .map(|state| normalize_scheduler_state(&state))
        && is_terminal_state(&state)
    {
        return build_scheduler_status(state, SchedulerSource::LocalOnly);
    }

    if let Some(exit_code) = runtime_state.and_then(|state| state.job_exit_code) {
        return build_scheduler_status(
            if exit_code == 0 {
                JobState::Completed
            } else {
                JobState::Failed
            }
            .as_str()
            .to_string(),
            SchedulerSource::LocalOnly,
        );
    }

    if let Some(state) = runtime_state
        .and_then(|state| state.job_status.clone())
        .map(|state| normalize_scheduler_state(&state))
    {
        return SchedulerStatus {
            state,
            source: SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: Some("archived runtime state did not record a terminal job status".to_string()),
        };
    }

    SchedulerStatus {
        state: JobState::Unknown.as_str().to_string(),
        source: SchedulerSource::LocalOnly,
        terminal: false,
        failed: false,
        detail: Some("archived run has no scheduler accounting or runtime state file".to_string()),
    }
}

pub(crate) fn pid_is_running(pid: u32) -> bool {
    crate::process_probe::pid_is_running(pid)
}

/// A non-zero `scancel` exit, kept typed so callers can tell a job Slurm no
/// longer knows about (already finished or purged) from a real failure such
/// as a permission, authentication, or controller-transport error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ScancelFailure {
    pub(crate) job_id: String,
    /// scancel's stderr (or stdout when stderr was empty), trimmed.
    pub(crate) detail: String,
}

impl ScancelFailure {
    /// Whether Slurm reported that the job is already finished, completing,
    /// or unknown, so there is nothing left to cancel.
    pub(crate) fn job_already_gone(&self) -> bool {
        scancel_detail_means_job_gone(&self.detail)
    }
}

impl std::fmt::Display for ScancelFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.detail.is_empty() {
            write!(f, "scancel failed for job {}", self.job_id)
        } else {
            write!(f, "scancel failed for job {}: {}", self.job_id, self.detail)
        }
    }
}

impl std::error::Error for ScancelFailure {}

/// Recognizes Slurm's "nothing to cancel" replies (`Invalid job id specified`,
/// `Job/step already completing or completed`, `Job has already finished`).
/// Permission, authentication, and connection errors never match.
fn scancel_detail_means_job_gone(detail: &str) -> bool {
    let detail = detail.to_ascii_lowercase();
    [
        "invalid job id specified",
        "already completing or completed",
        "job has already finished",
        "already finished",
    ]
    .iter()
    .any(|marker| detail.contains(marker))
}

pub(crate) fn cancel_job(job_id: &str, scancel_bin: &str) -> Result<String> {
    run_scancel(job_id, scancel_bin, &[])
}

/// What became of a job after [`withdraw_queued_job`], as Slurm reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WithdrawOutcome {
    /// Slurm cancelled the job before it started.
    Withdrawn,
    /// The job had already started or moved out of the queue, so nothing was cancelled.
    AlreadyStarted {
        /// The state Slurm reports now.
        state: String,
    },
    /// The job had already ended in a non-cancelled terminal state.
    AlreadyEnded {
        /// The state Slurm reports now.
        state: String,
    },
    /// `scancel` accepted the request; Slurm does not show the result yet.
    Unconfirmed,
}

/// Takes a queued job out of the queue. `--state=PENDING` makes Slurm itself
/// skip a job that started in the meantime, and because `scancel` can succeed
/// without matching anything, the state is read again to say what happened.
pub(crate) fn withdraw_queued_job(
    job_id: &str,
    scancel_bin: &str,
    options: &SchedulerOptions,
) -> Result<WithdrawOutcome> {
    let sent = match run_scancel(job_id, scancel_bin, &["--state=PENDING"]) {
        Ok(output) => Ok(output),
        Err(err) => {
            let gone = err
                .downcast_ref::<ScancelFailure>()
                .is_some_and(ScancelFailure::job_already_gone);
            if !gone {
                return Err(err);
            }
            Err(err)
        }
    };
    let status = probe_scheduler_status(job_id, options);
    match JobState::parse(&status.state) {
        JobState::Cancelled => Ok(WithdrawOutcome::Withdrawn),
        JobState::Running
        | JobState::Configuring
        | JobState::Completing
        | JobState::StageOut
        | JobState::Suspended
        | JobState::Stopped
        | JobState::Signaling
        | JobState::Resizing => Ok(WithdrawOutcome::AlreadyStarted {
            state: status.state,
        }),
        _ if status.terminal => Ok(WithdrawOutcome::AlreadyEnded {
            state: status.state,
        }),
        _ => sent.map(|_| WithdrawOutcome::Unconfirmed),
    }
}

fn run_scancel(job_id: &str, scancel_bin: &str, filters: &[&str]) -> Result<String> {
    let mut command = Command::new(scancel_bin);
    command.args(filters).arg(job_id);
    let output = run_scheduler_command(&mut command, "scancel", scancel_bin)
        .map_err(SchedulerCommandError::into_anyhow)
        .with_context(|| format!("failed to execute '{scancel_bin}'"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        return Err(ScancelFailure {
            job_id: job_id.to_string(),
            detail,
        }
        .into());
    }

    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    Ok(stdout)
}
