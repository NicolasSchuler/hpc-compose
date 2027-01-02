//! Slurm and local scheduler state types, probes, array snapshots, walltime
//! progress helpers, and cancellation/withdrawal controls.

mod array;
mod local;
mod probes;
mod state;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

pub use super::model::JobState;
use super::model::SchedulerSource;
use super::runtime_state::{
    FailurePolicyMode, ServiceRuntimeAssertionState, ServiceStatus, StopReason,
};

pub use array::build_array_status_snapshot;
#[cfg(feature = "fuzzing")]
pub(super) use array::{parse_sacct_array_tasks_output, parse_squeue_array_tasks_output};
pub(crate) use local::{
    ScancelFailure, WithdrawOutcome, build_archive_scheduler_status, build_local_scheduler_status,
    cancel_job, pid_is_running, withdraw_queued_job,
};
pub(super) use probes::{
    WatchSchedulerProbe, probe_scheduler_status_live_components, probe_status_components,
};
#[cfg(feature = "fuzzing")]
pub(super) use probes::{
    assemble_status_components, parse_sacct_batch_output, parse_sacct_queue_diagnostics_output,
    parse_squeue_batch_output, parse_squeue_queue_diagnostics_output,
};
pub use probes::{
    probe_scheduler_status, probe_scheduler_status_many,
    probe_scheduler_status_with_queue_diagnostics,
};
pub(super) use state::{
    accounting_gap_grace_for_poll_interval, active_launcher_pid, derive_service_duration_seconds,
    derive_service_status_with_mode, reconcile_scheduler_status_with_accounting_grace,
};
pub(crate) use state::{
    build_batch_log_status, is_transitional_local_only, reconcile_scheduler_status,
    resolve_job_start_for_state_unix, stats_unavailable_reason,
};
#[cfg(test)]
pub(super) use state::{build_scheduler_status, is_terminal_state};
pub use state::{
    format_walltime_duration, format_walltime_summary, parse_scheduler_timestamp,
    resolve_job_start_unix, runtime_state_is_terminal, scheduler_source_label, walltime_progress,
    walltime_progress_percent,
};

/// Live walltime progress derived from a tracked job record and scheduler diagnostics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalltimeProgress {
    /// Original walltime limit string from the tracked spec.
    pub original: String,
    /// Elapsed walltime seconds clamped to `total_seconds`.
    pub elapsed_seconds: u64,
    /// Total requested walltime in seconds.
    pub total_seconds: u64,
    /// Remaining walltime in seconds (`total_seconds - elapsed_seconds`).
    pub remaining_seconds: u64,
}

/// Scheduler state as observed by the tracker.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct SchedulerStatus {
    /// Normalized scheduler state token (for example `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`).
    pub state: String,
    /// Source that supplied this status (`squeue`, `sacct`, or `local_only`).
    pub source: SchedulerSource,
    /// Whether the observed state is a terminal job outcome.
    pub terminal: bool,
    /// Whether the observed terminal outcome represents a failed or cancelled job.
    pub failed: bool,
    /// Optional human-readable diagnostic detail or Slurm cancellation attribution.
    pub detail: Option<String>,
}

impl SchedulerStatus {
    /// The state with Slurm's attribution kept (`CANCELLED by 43`) when the
    /// scheduler reported one, so diagnosis can tell an administrator's or a
    /// policy's cancel from the user's own; otherwise just [`Self::state`].
    #[must_use]
    pub(crate) fn attributed_state(&self) -> &str {
        match self.detail.as_deref() {
            Some(detail) if state::state_attribution_matches(detail, &self.state) => detail,
            _ => &self.state,
        }
    }
}

/// Presence and freshness information for one tracked service log.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PsServiceRow {
    /// Name of the tracked service from the Compose spec.
    pub service_name: String,
    /// Expected service log file path on disk.
    pub path: PathBuf,
    /// Whether the service log file currently exists on disk.
    pub present: bool,
    /// Last modification timestamp of the service log file in Unix seconds.
    pub updated_at: Option<u64>,
    /// Seconds elapsed since the service log file was last modified.
    pub updated_age_seconds: Option<u64>,
    /// Runtime-reported log path override from `state.json`, when present.
    #[serde(default)]
    pub log_path: Option<PathBuf>,
    /// Slurm step name associated with this service (`hpc-compose:<service>`).
    #[serde(default)]
    pub step_name: Option<String>,
    /// Zero-based launch order index of this service within the supervisor.
    #[serde(default)]
    pub launch_index: Option<u32>,
    /// Active supervisor launcher process ID for this service, if running.
    #[serde(default)]
    pub launcher_pid: Option<u32>,
    /// Latest readiness/health probe result for this service, when probed.
    #[serde(default)]
    pub healthy: Option<bool>,
    /// Whether the service exited cleanly according to the supervisor.
    #[serde(default)]
    pub completed_successfully: Option<bool>,
    /// Whether a readiness or healthcheck probe is configured for this service.
    #[serde(default)]
    pub readiness_configured: Option<bool>,
    /// Derived service lifecycle status string (`starting`, `running`, `ready`, `exited`, `failed`, etc.).
    #[serde(default)]
    pub status: Option<String>,
    /// Configured failure policy mode (`fail_fast`, `restart`, `continue`, etc.).
    #[serde(default)]
    pub failure_policy_mode: Option<String>,
    /// Total number of supervisor restarts recorded for this service.
    #[serde(default)]
    pub restart_count: Option<u32>,
    /// Maximum allowed restarts under the service failure policy.
    #[serde(default)]
    pub max_restarts: Option<u32>,
    /// Sliding restart budget window length in seconds, if configured.
    #[serde(default)]
    pub window_seconds: Option<u64>,
    /// Maximum restarts permitted within `window_seconds`, if configured.
    #[serde(default)]
    pub max_restarts_in_window: Option<u32>,
    /// Restart failures counted inside the active sliding window.
    #[serde(default)]
    pub restart_failures_in_window: Option<u32>,
    /// Most recent observed exit code for the service process.
    #[serde(default)]
    pub last_exit_code: Option<i32>,
    /// Unix timestamp (seconds) when the service first started.
    #[serde(default)]
    pub started_at: Option<u64>,
    /// Unix timestamp (seconds) when the service first became ready.
    #[serde(default)]
    pub ready_at: Option<u64>,
    /// Unix timestamp (seconds) when the service exited or was stopped.
    #[serde(default)]
    pub finished_at: Option<u64>,
    /// Supervisor-recorded stop reason when the service was intentionally terminated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    /// Observed service runtime duration in seconds.
    #[serde(default)]
    pub duration_seconds: Option<u64>,
    /// Post-run assertion evaluation summary for this service, if configured.
    #[serde(default)]
    pub assertions: Option<ServiceAssertionStatus>,
    /// Placement strategy applied to this service (`shared`, `exclusive`, `distributed`, etc.).
    #[serde(default)]
    pub placement_mode: Option<String>,
    /// Number of nodes allocated to this service step.
    #[serde(default)]
    pub nodes: Option<u32>,
    /// Total task count launched for this service step.
    #[serde(default)]
    pub ntasks: Option<u32>,
    /// Tasks launched per node for this service step.
    #[serde(default)]
    pub ntasks_per_node: Option<u32>,
    /// Slurm hostlist assigned to this service step, if recorded.
    #[serde(default)]
    pub nodelist: Option<String>,
}

impl PsServiceRow {
    /// A recovered service or one stopped by the supervisor should not
    /// offer a corrective action for a historical exit code.
    pub(crate) fn is_failed(&self) -> bool {
        let status = self.parsed_status();
        if self.stop_reason.is_some()
            || self.completed_successfully == Some(true)
            || status.as_ref().is_some_and(ServiceStatus::is_active)
        {
            return false;
        }
        status == Some(ServiceStatus::Failed)
            || self.last_exit_code.is_some_and(|code| code != 0)
            || self.completed_successfully == Some(false)
                && status == Some(ServiceStatus::Exited)
                && self.last_exit_code != Some(0)
    }

    /// Prefer a recorded nonzero exit over a scheduler-only failure projection.
    pub(crate) fn first_failed(services: &[Self]) -> Option<&Self> {
        services
            .iter()
            .filter(|row| row.is_failed())
            .min_by_key(|row| {
                (
                    row.last_exit_code.is_none_or(|code| code == 0),
                    row.finished_at.is_none(),
                    row.finished_at,
                    row.service_name.as_str(),
                )
            })
    }

    /// Parses the serialized service status into a typed [`ServiceStatus`].
    #[must_use]
    pub fn parsed_status(&self) -> Option<ServiceStatus> {
        self.status.as_deref().map(ServiceStatus::parse)
    }

    /// Parses the serialized stop reason into a typed [`StopReason`].
    #[must_use]
    pub fn parsed_stop_reason(&self) -> Option<StopReason> {
        self.stop_reason.as_deref().map(StopReason::parse)
    }

    /// Parses the serialized failure policy mode into a typed [`FailurePolicyMode`].
    #[must_use]
    pub fn parsed_failure_policy_mode(&self) -> Option<FailurePolicyMode> {
        self.failure_policy_mode
            .as_deref()
            .map(FailurePolicyMode::parse)
    }
}

/// Post-run assertion result for one tracked service.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ServiceAssertionStatus {
    /// Whether post-run assertions were configured for this service.
    pub configured: bool,
    /// Assertion verdict string (`passed`, `failed`, `pending`, etc.).
    pub status: Option<String>,
    /// Expected exit code checked by the assertion, if configured.
    pub expected_exit_code: Option<i32>,
    /// Required artifact glob or path checked by the assertion, if configured.
    pub artifacts_contain: Option<String>,
    /// Maximum allowed runtime duration in seconds, if configured.
    pub max_duration_seconds: Option<u64>,
    /// Observed service runtime duration in seconds evaluated against `max_duration_seconds`.
    pub duration_seconds: Option<u64>,
    /// List of individual assertion failure descriptions.
    pub failures: Vec<String>,
}

impl From<&ServiceRuntimeAssertionState> for ServiceAssertionStatus {
    fn from(value: &ServiceRuntimeAssertionState) -> Self {
        Self {
            configured: value.configured,
            status: value
                .status
                .as_ref()
                .map(|status| status.as_str().to_string()),
            expected_exit_code: value.expected_exit_code,
            artifacts_contain: value.artifacts_contain.clone(),
            max_duration_seconds: value.max_duration_seconds,
            duration_seconds: value.duration_seconds,
            failures: value.failures.clone(),
        }
    }
}

/// Backwards-compatible alias for one tracked service row.
pub type ServiceLogStatus = PsServiceRow;

/// Presence and freshness information for the top-level batch log.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BatchLogStatus {
    /// Path to the Slurm or local batch log file.
    pub path: PathBuf,
    /// Whether the batch log file exists on disk.
    pub present: bool,
    /// Last modification timestamp of the batch log in Unix seconds.
    pub updated_at: Option<u64>,
    /// Seconds elapsed since the batch log was last modified.
    pub updated_age_seconds: Option<u64>,
}

/// External binaries used to query scheduler state.
#[derive(Debug, Clone)]
pub struct SchedulerOptions {
    /// Path or command name for `squeue`.
    pub squeue_bin: String,
    /// Path or command name for `sacct`.
    pub sacct_bin: String,
}

impl Default for SchedulerOptions {
    fn default() -> Self {
        Self {
            squeue_bin: "squeue".to_string(),
            sacct_bin: "sacct".to_string(),
        }
    }
}

/// Slurm array task rows observed by `status --array`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArrayStatusSnapshot {
    /// Whether at least one array task row was observed from the scheduler.
    pub available: bool,
    /// Diagnostic explanation when array status is unavailable or partial.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Parent Slurm array job identifier (without `_<task>` suffix).
    pub parent_job_id: String,
    /// Optional single task index filtered by the caller (`<job>_<task>`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filtered_task_id: Option<u32>,
    /// Observed array task rows ordered by task index and raw job ID.
    pub tasks: Vec<ArrayTaskStatus>,
    /// Aggregate task counts keyed by normalized Slurm state.
    pub state_counts: BTreeMap<String, usize>,
    /// Indices of tasks that ended without completing, as a `slurm.array`
    /// value for rerunning only those tasks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerun_array: Option<String>,
}

/// One Slurm array task row.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArrayTaskStatus {
    /// Parsed numeric array task index, when the row represents a single task.
    pub task_id: Option<u32>,
    /// Raw Slurm job ID string reported by `squeue` or `sacct` (e.g. `12345_0` or `12345_[1-4]`).
    pub job_id_raw: String,
    /// Normalized Slurm state token for this task row.
    pub state: String,
    /// Slurm exit code string (`<exit>:<signal>`) reported by `sacct`, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<String>,
    /// Elapsed runtime in seconds parsed from `sacct` `ElapsedRaw`, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_seconds: Option<u64>,
    /// Human-formatted elapsed runtime string from `squeue` or `sacct`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed: Option<String>,
    /// Pending reason or array specification annotation for this row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Scheduler source that supplied this task row (`squeue` or `sacct`).
    pub source: SchedulerSource,
}

/// Optional queue-facing scheduler diagnostics returned only by `status`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct QueueDiagnostics {
    /// Slurm pending reason code while the job is queued, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_reason: Option<String>,
    /// Slurm accounting `Eligible` timestamp, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eligible_time: Option<String>,
    /// Actual or estimated Slurm `Start` timestamp, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<String>,
}
