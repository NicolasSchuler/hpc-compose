use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::time_util::system_time_to_unix;

use super::model::{SchedulerSource, SubmissionBackend, SubmissionRecord};
use super::runtime_state::{
    FailurePolicyMode, LifecycleStage, ServiceRuntimeAssertionState, ServiceRuntimeStateEntry,
    ServiceRuntimeStateFile, ServiceStatus, StopReason,
};
use super::scheduler_command::{SchedulerCommandError, run_scheduler_command};

const INITIAL_SCHEDULER_LOOKUP_GRACE_SECONDS: u64 = 15;
pub(super) const ACCOUNTING_GAP_GRACE_SECONDS: u64 = 15;

pub(super) fn accounting_gap_grace_for_poll_interval(poll_interval_secs: u64) -> u64 {
    ACCOUNTING_GAP_GRACE_SECONDS.max(poll_interval_secs.saturating_mul(2))
}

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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct SchedulerStatus {
    pub state: String,
    pub source: SchedulerSource,
    pub terminal: bool,
    pub failed: bool,
    pub detail: Option<String>,
}

/// Presence and freshness information for one tracked service log.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PsServiceRow {
    pub service_name: String,
    pub path: PathBuf,
    pub present: bool,
    pub updated_at: Option<u64>,
    pub updated_age_seconds: Option<u64>,
    #[serde(default)]
    pub log_path: Option<PathBuf>,
    #[serde(default)]
    pub step_name: Option<String>,
    #[serde(default)]
    pub launch_index: Option<u32>,
    #[serde(default)]
    pub launcher_pid: Option<u32>,
    #[serde(default)]
    pub healthy: Option<bool>,
    #[serde(default)]
    pub completed_successfully: Option<bool>,
    #[serde(default)]
    pub readiness_configured: Option<bool>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub failure_policy_mode: Option<String>,
    #[serde(default)]
    pub restart_count: Option<u32>,
    #[serde(default)]
    pub max_restarts: Option<u32>,
    #[serde(default)]
    pub window_seconds: Option<u64>,
    #[serde(default)]
    pub max_restarts_in_window: Option<u32>,
    #[serde(default)]
    pub restart_failures_in_window: Option<u32>,
    #[serde(default)]
    pub last_exit_code: Option<i32>,
    #[serde(default)]
    pub started_at: Option<u64>,
    #[serde(default)]
    pub ready_at: Option<u64>,
    #[serde(default)]
    pub finished_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    #[serde(default)]
    pub duration_seconds: Option<u64>,
    #[serde(default)]
    pub assertions: Option<ServiceAssertionStatus>,
    #[serde(default)]
    pub placement_mode: Option<String>,
    #[serde(default)]
    pub nodes: Option<u32>,
    #[serde(default)]
    pub ntasks: Option<u32>,
    #[serde(default)]
    pub ntasks_per_node: Option<u32>,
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ServiceAssertionStatus {
    pub configured: bool,
    pub status: Option<String>,
    pub expected_exit_code: Option<i32>,
    pub artifacts_contain: Option<String>,
    pub max_duration_seconds: Option<u64>,
    pub duration_seconds: Option<u64>,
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct BatchLogStatus {
    pub path: PathBuf,
    pub present: bool,
    pub updated_at: Option<u64>,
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArrayStatusSnapshot {
    pub available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub parent_job_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filtered_task_id: Option<u32>,
    pub tasks: Vec<ArrayTaskStatus>,
    pub state_counts: BTreeMap<String, usize>,
    /// Indices of tasks that ended without completing, as a `slurm.array`
    /// value for rerunning only those tasks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerun_array: Option<String>,
}

/// One Slurm array task row.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArrayTaskStatus {
    pub task_id: Option<u32>,
    pub job_id_raw: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub source: SchedulerSource,
}

/// Optional queue-facing scheduler diagnostics returned only by `status`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct QueueDiagnostics {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eligible_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct QueueDiagnosticsProbe {
    pub(super) state: Option<String>,
    /// The raw state text when Slurm appended an attribution to it, such as
    /// sacct's `CANCELLED by 43`; `state` keeps only the first token.
    pub(super) attributed_state: Option<String>,
    pub(super) pending_reason: Option<String>,
    pub(super) eligible_time: Option<String>,
    pub(super) start_time: Option<String>,
}

/// Formats a duration for watch output using `HH:MM:SS` or `D-HH:MM:SS` when needed.
pub fn format_walltime_duration(seconds: u64) -> String {
    let days = seconds / 86_400;
    let hours = (seconds % 86_400) / 3_600;
    let minutes = (seconds % 3_600) / 60;
    let seconds = seconds % 60;
    if days > 0 {
        format!("{days}-{hours:02}:{minutes:02}:{seconds:02}")
    } else {
        format!("{hours:02}:{minutes:02}:{seconds:02}")
    }
}

/// Formats one walltime progress line for watch output.
pub fn format_walltime_summary(progress: &WalltimeProgress) -> String {
    format!(
        "{} / {} remaining {}",
        format_walltime_duration(progress.elapsed_seconds),
        format_walltime_duration(progress.total_seconds),
        format_walltime_duration(progress.remaining_seconds)
    )
}

/// Returns the integer completion percentage for a walltime progress sample.
pub fn walltime_progress_percent(progress: &WalltimeProgress) -> u64 {
    if progress.total_seconds == 0 {
        return 100;
    }
    ((u128::from(progress.elapsed_seconds) * 100) / u128::from(progress.total_seconds)) as u64
}

/// Parses a scheduler timestamp like `2026-04-10T12:34:56` or `2026-04-10T12:34:56Z`.
pub fn parse_scheduler_timestamp(input: &str) -> Option<u64> {
    let trimmed = input.trim();
    if !trimmed.contains('T') {
        return None;
    }
    crate::time_util::parse_rfc3339_utc_unix(trimmed)
}

/// Resolves the instant a running job started: the scheduler's start time when
/// known (it is what the walltime limit counts from), otherwise the
/// supervisor's recorded `job_started_at`. Queue time is never counted.
#[must_use]
pub fn resolve_job_start_unix(
    queue_diagnostics: Option<&QueueDiagnostics>,
    runtime_job_started_at: Option<u64>,
) -> Option<u64> {
    queue_diagnostics
        .and_then(|queue| queue.start_time.as_deref())
        .and_then(parse_scheduler_timestamp)
        .or(runtime_job_started_at)
}

/// Resolves the start of a tracked job for the state the scheduler reports,
/// in Unix seconds. This is the one start every consumer counts from (the
/// walltime gauge, the "walltime imminent" attention rule, and the elapsed
/// time in `status`, `watch`, and `jobs list`):
///
/// - `RUNNING`: [`resolve_job_start_unix`], the scheduler start when known,
///   otherwise the supervisor's recorded start;
/// - queued ([`JobState::is_queued`]): `None`, because squeue's start time is
///   only an estimate there and a supervisor start can only be left over from
///   an attempt before a requeue;
/// - any other state (finishing, finished, or scheduler state unknown): the
///   supervisor's recorded start.
#[must_use]
pub(crate) fn resolve_job_start_for_state_unix(
    scheduler: &SchedulerStatus,
    queue_diagnostics: Option<&QueueDiagnostics>,
    runtime_job_started_at: Option<u64>,
) -> Option<u64> {
    let state = JobState::parse(&scheduler.state);
    if state.is_queued() {
        None
    } else if state == JobState::Running {
        resolve_job_start_unix(queue_diagnostics, runtime_job_started_at)
    } else {
        runtime_job_started_at
    }
}

/// Derives live walltime progress for a running tracked job, counting from
/// [`resolve_job_start_unix`]. Returns `None` when the job is not running, has
/// no requested walltime, or no start time is known.
pub fn walltime_progress(
    record: &SubmissionRecord,
    scheduler: &SchedulerStatus,
    queue_diagnostics: Option<&QueueDiagnostics>,
    runtime_job_started_at: Option<u64>,
    now: u64,
) -> Option<WalltimeProgress> {
    if JobState::parse(&scheduler.state) != JobState::Running {
        return None;
    }
    let requested = record.requested_walltime.as_ref()?;
    let started_at = resolve_job_start_unix(queue_diagnostics, runtime_job_started_at)?;
    let elapsed_seconds = now.saturating_sub(started_at).min(requested.seconds);
    Some(WalltimeProgress {
        original: requested.original.clone(),
        elapsed_seconds,
        total_seconds: requested.seconds,
        remaining_seconds: requested.seconds.saturating_sub(elapsed_seconds),
    })
}

pub(super) fn derive_service_duration_seconds(
    started_at: Option<u64>,
    finished_at: Option<u64>,
    now: u64,
    active: bool,
) -> Option<u64> {
    let started_at = started_at?;
    match finished_at {
        Some(finished_at) => Some(finished_at.saturating_sub(started_at)),
        None if active => Some(now.saturating_sub(started_at)),
        None => None,
    }
}

pub(super) fn active_launcher_pid(
    state: &ServiceRuntimeStateEntry,
    backend: SubmissionBackend,
) -> Option<u32> {
    let pid = state.launcher_pid.filter(|pid| *pid > 0)?;
    if backend.is_local() {
        pid_is_running(pid).then_some(pid)
    } else {
        Some(pid)
    }
}

/// Returns `true` when `state.json` records a committed terminal job outcome.
#[must_use]
pub fn runtime_state_is_terminal(state: &ServiceRuntimeStateFile) -> bool {
    state.lifecycle == Some(LifecycleStage::Terminal)
        || state.job_exit_code.is_some()
        || state
            .job_status
            .as_deref()
            .is_some_and(|status| JobState::parse(status).is_terminal())
}

#[cfg(test)]
pub(super) fn derive_service_status(
    scheduler: &SchedulerStatus,
    state: Option<&ServiceRuntimeStateEntry>,
    backend: SubmissionBackend,
) -> ServiceStatus {
    derive_service_status_with_mode(scheduler, state, backend, false)
}

pub(super) fn derive_service_status_with_mode(
    scheduler: &SchedulerStatus,
    state: Option<&ServiceRuntimeStateEntry>,
    backend: SubmissionBackend,
    archive_mode: bool,
) -> ServiceStatus {
    let Some(state) = state else {
        return if scheduler.terminal {
            if scheduler.failed {
                ServiceStatus::Failed
            } else {
                ServiceStatus::Exited
            }
        } else if !archive_mode && backend.is_local() {
            ServiceStatus::Starting
        } else {
            ServiceStatus::Unknown
        };
    };

    let launcher_active = !archive_mode
        && !(backend.observes_scheduler() && scheduler.terminal)
        && active_launcher_pid(state, backend).is_some();
    if launcher_active {
        if state.healthy.unwrap_or(false) {
            return ServiceStatus::Ready;
        }
        return if state.readiness_configured.unwrap_or(false) {
            ServiceStatus::Starting
        } else {
            ServiceStatus::Running
        };
    }

    if !archive_mode && !scheduler.terminal && state.backoff_until_unix.is_some() {
        return ServiceStatus::Restarting;
    }

    if state.completed_successfully.unwrap_or(false) {
        return ServiceStatus::Exited;
    }

    if state.stop_reason.is_some() {
        return ServiceStatus::Stopped;
    }

    if backend.observes_scheduler()
        && scheduler.terminal
        && scheduler.failed
        && state.finished_at.is_none()
        && state.completed_successfully != Some(true)
    {
        return ServiceStatus::Failed;
    }

    if let Some(last_exit_code) = state.last_exit_code {
        return if last_exit_code == 0 {
            ServiceStatus::Exited
        } else {
            ServiceStatus::Failed
        };
    }

    if scheduler.terminal {
        if scheduler.failed {
            ServiceStatus::Failed
        } else {
            ServiceStatus::Exited
        }
    } else if backend.is_local() {
        ServiceStatus::Starting
    } else {
        ServiceStatus::Unknown
    }
}

/// Probes scheduler state using `squeue` first and `sacct` as fallback.
///
/// This returns only the state (no queue diagnostics), so sacct is skipped
/// whenever squeue already resolved a live state — no user-visible field is
/// derived from the discarded sacct probe in that case.
pub fn probe_scheduler_status(job_id: &str, options: &SchedulerOptions) -> SchedulerStatus {
    probe_status_components_inner(job_id, options, false).0
}

/// Probes scheduler state and any live `squeue` queue diagnostics without
/// spawning an extra `sacct` call when `squeue` already resolved a live state.
pub(super) fn probe_scheduler_status_live_components(
    job_id: &str,
    options: &SchedulerOptions,
) -> (SchedulerStatus, Option<QueueDiagnostics>) {
    probe_status_components_inner(job_id, options, false)
}

/// Probes scheduler state and returns queue-facing diagnostics when available.
pub fn probe_scheduler_status_with_queue_diagnostics(
    job_id: &str,
    options: &SchedulerOptions,
) -> (SchedulerStatus, Option<QueueDiagnostics>) {
    probe_status_components(job_id, options)
}

/// Session-scoped scheduler probe for long-running watch loops.
///
/// Calls `sacct` at most once while `squeue` reports a live state so the
/// immutable `eligible_time` diagnostic can be cached for the session, then
/// skips `sacct` on subsequent live ticks and only invokes it again once
/// `squeue` no longer lists the job or reports a terminal state.
#[derive(Debug, Default, Clone)]
pub(super) struct WatchSchedulerProbe {
    sacct_eligible_probed: bool,
    cached_eligible_time: Option<String>,
}

impl WatchSchedulerProbe {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn probe(
        &mut self,
        job_id: &str,
        options: &SchedulerOptions,
    ) -> (SchedulerStatus, Option<QueueDiagnostics>) {
        let need_initial_sacct = !self.sacct_eligible_probed;
        let (status, mut diagnostics) =
            probe_status_components_inner(job_id, options, need_initial_sacct);
        if need_initial_sacct {
            if status.source != SchedulerSource::LocalOnly {
                self.sacct_eligible_probed = true;
                self.cached_eligible_time =
                    diagnostics.as_ref().and_then(|d| d.eligible_time.clone());
            }
        } else if let Some(cached) = self.cached_eligible_time.clone() {
            match diagnostics.as_mut() {
                Some(diag) if diag.eligible_time.is_none() => {
                    diag.eligible_time = Some(cached);
                }
                None => {
                    diagnostics = Some(QueueDiagnostics {
                        pending_reason: None,
                        eligible_time: Some(cached),
                        start_time: None,
                    });
                }
                _ => {}
            }
        }
        (status, diagnostics)
    }
}

/// Returns the human-readable label for a scheduler source.
pub fn scheduler_source_label(source: SchedulerSource) -> &'static str {
    match source {
        SchedulerSource::Squeue => "squeue",
        SchedulerSource::Sacct => "sacct",
        SchedulerSource::LocalOnly => "local-only",
    }
}

pub(crate) fn build_batch_log_status(path: &Path, now: u64) -> BatchLogStatus {
    let status = build_log_status(path, now);
    BatchLogStatus {
        path: path.to_path_buf(),
        present: status.present,
        updated_at: status.updated_at,
        updated_age_seconds: status.updated_age_seconds,
    }
}

pub(super) fn build_log_status(path: &Path, now: u64) -> BatchLogStatus {
    let metadata = fs::metadata(path).ok();
    let updated_at = metadata
        .as_ref()
        .and_then(|meta| meta.modified().ok())
        .and_then(system_time_to_unix);
    BatchLogStatus {
        path: path.to_path_buf(),
        present: metadata.is_some(),
        updated_at,
        updated_age_seconds: updated_at.map(|ts| now.saturating_sub(ts)),
    }
}

fn probe_squeue_queue_diagnostics_result(job_id: &str, binary: &str) -> QueueProbeResult {
    let mut command = Command::new(binary);
    command.args(["-h", "-j", job_id, "-o", "%T|%r|%S"]);
    let output = match run_scheduler_command(&mut command, "squeue", binary) {
        Ok(output) => output,
        Err(err) => match err.unavailable_detail() {
            Some(detail) => return QueueProbeResult::Unavailable(detail),
            None => return QueueProbeResult::Probe(None),
        },
    };
    if !output.status.success() {
        return QueueProbeResult::Probe(None);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let Some(row) = stdout.lines().map(str::trim).find(|line| !line.is_empty()) else {
        return QueueProbeResult::Probe(None);
    };
    let mut fields = row.split('|').map(str::trim);
    let raw_state = fields.next();
    let state = raw_state.and_then(normalize_scheduler_state_field);
    let attributed_state = raw_state.and_then(attributed_state_field);
    let pending_reason = fields.next().and_then(normalize_scheduler_metadata);
    let start_time = fields.next().and_then(normalize_scheduler_metadata);
    QueueProbeResult::Probe(Some(QueueDiagnosticsProbe {
        state,
        attributed_state,
        pending_reason,
        start_time,
        ..QueueDiagnosticsProbe::default()
    }))
}

enum QueueProbeResult {
    Probe(Option<QueueDiagnosticsProbe>),
    Unavailable(String),
}

fn probe_sacct_queue_diagnostics_result(job_id: &str, binary: &str) -> QueueProbeResult {
    let mut command = Command::new(binary);
    command.args([
        "-n",
        "-X",
        "-j",
        job_id,
        "--format=State,Eligible,Start,Reason",
        "--parsable2",
    ]);
    let output = match run_scheduler_command(&mut command, "sacct", binary) {
        Ok(output) => output,
        Err(err) => match err.unavailable_detail() {
            Some(detail) => return QueueProbeResult::Unavailable(detail),
            None => return QueueProbeResult::Probe(None),
        },
    };
    if !output.status.success() {
        return QueueProbeResult::Probe(None);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let Some(row) = stdout.lines().map(str::trim).find(|line| !line.is_empty()) else {
        return QueueProbeResult::Probe(None);
    };
    let mut fields = row.split('|').map(str::trim);
    let raw_state = fields.next();
    let state = raw_state.and_then(normalize_scheduler_state_field);
    let attributed_state = raw_state.and_then(attributed_state_field);
    let eligible_time = fields.next().and_then(normalize_scheduler_metadata);
    let start_time = fields.next().and_then(normalize_scheduler_metadata);
    let pending_reason = fields.next().and_then(normalize_scheduler_metadata);
    QueueProbeResult::Probe(Some(QueueDiagnosticsProbe {
        state,
        attributed_state,
        pending_reason,
        eligible_time,
        start_time,
    }))
}

/// Builds a merged Slurm array task snapshot from live queue and accounting probes.
pub fn build_array_status_snapshot(
    record: &SubmissionRecord,
    requested_job_id: Option<&str>,
    options: &SchedulerOptions,
) -> Result<ArrayStatusSnapshot> {
    let (parent_job_id, filtered_task_id) =
        normalize_array_job_id(requested_job_id.unwrap_or(&record.job_id));
    let mut unavailable = Vec::new();
    let mut by_key = BTreeMap::<String, ArrayTaskStatus>::new();

    match probe_sacct_array_tasks(
        &parent_job_id,
        filtered_task_id,
        &options.sacct_bin,
        record.slurm_array.as_deref(),
    )? {
        ArrayProbeResult::Rows(rows) => {
            for row in rows {
                by_key.insert(array_task_key(&row), row);
            }
        }
        ArrayProbeResult::Unavailable(reason) => unavailable.push(reason),
    }
    match probe_squeue_array_tasks(&parent_job_id, filtered_task_id, &options.squeue_bin)? {
        ArrayProbeResult::Rows(rows) => {
            for row in rows {
                by_key.insert(array_task_key(&row), row);
            }
        }
        ArrayProbeResult::Unavailable(reason) => unavailable.push(reason),
    }

    let mut tasks = by_key.into_values().collect::<Vec<_>>();
    tasks.sort_by(|left, right| {
        left.task_id
            .cmp(&right.task_id)
            .then_with(|| left.job_id_raw.cmp(&right.job_id_raw))
    });
    let mut state_counts = BTreeMap::new();
    for task in &tasks {
        *state_counts.entry(task.state.clone()).or_insert(0) += 1;
    }

    let available = !tasks.is_empty();
    let reason = if available {
        if record.slurm_array.is_none() {
            Some(
                "tracked record does not include original slurm.array metadata; rows are scheduler-observed"
                    .to_string(),
            )
        } else {
            None
        }
    } else if !unavailable.is_empty() {
        Some(format!(
            "array task status is not available: {}",
            unavailable.join("; ")
        ))
    } else if record.slurm_array.is_none() {
        Some(
            "no array task rows found; tracked record does not include original slurm.array metadata"
                .to_string(),
        )
    } else {
        Some(format!(
            "no array task rows found for slurm.array={}",
            record.slurm_array.as_deref().unwrap_or("<unknown>")
        ))
    };

    let rerun_array = failed_array_indices(&tasks);
    Ok(ArrayStatusSnapshot {
        available,
        reason,
        parent_job_id,
        filtered_task_id,
        tasks,
        state_counts,
        rerun_array,
    })
}

/// Task indices that ended without completing (failed, timed out, out of
/// memory, cancelled, node failure), compressed into an `--array` range list
/// such as `3,7-9`.
fn failed_array_indices(tasks: &[ArrayTaskStatus]) -> Option<String> {
    let mut indices = tasks
        .iter()
        .filter(|task| {
            let state = JobState::parse(&task.state);
            state.is_terminal() && !state.is_success()
        })
        .filter_map(|task| task.task_id)
        .collect::<Vec<_>>();
    indices.sort_unstable();
    indices.dedup();
    let mut ranges: Vec<(u32, u32)> = Vec::new();
    for index in indices {
        match ranges.last_mut() {
            Some((_, end)) if end.checked_add(1) == Some(index) => *end = index,
            _ => ranges.push((index, index)),
        }
    }
    (!ranges.is_empty()).then(|| {
        ranges
            .iter()
            .map(|(start, end)| {
                if start == end {
                    start.to_string()
                } else {
                    format!("{start}-{end}")
                }
            })
            .collect::<Vec<_>>()
            .join(",")
    })
}

enum ArrayProbeResult {
    Rows(Vec<ArrayTaskStatus>),
    Unavailable(String),
}

fn probe_squeue_array_tasks(
    parent_job_id: &str,
    filtered_task_id: Option<u32>,
    binary: &str,
) -> Result<ArrayProbeResult> {
    let mut command = Command::new(binary);
    command.args(["--array", "-h", "-j", parent_job_id, "-o", "%i|%T|%M|%R"]);
    let output = match run_scheduler_command(&mut command, "squeue", binary) {
        Ok(output) => output,
        Err(err) => match err {
            SchedulerCommandError::Unavailable(err) => {
                return Ok(ArrayProbeResult::Unavailable(err.detail().to_string()));
            }
            SchedulerCommandError::Io(err) => {
                return Err(err).with_context(|| format!("failed to execute '{binary}'"));
            }
        },
    };
    if !output.status.success() {
        bail!(
            "squeue --array failed: {}",
            command_failure_detail(&output.stdout, &output.stderr)
        );
    }
    let mut rows = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        let fields = line.split('|').map(str::trim).collect::<Vec<_>>();
        if fields.len() != 4 {
            bail!("failed to parse squeue --array row '{line}': expected 4 pipe-separated fields");
        }
        let task_id = parse_array_task_id(fields[0], parent_job_id);
        if filtered_task_id.is_some() && task_id != filtered_task_id {
            continue;
        }
        rows.push(ArrayTaskStatus {
            task_id,
            job_id_raw: fields[0].to_string(),
            state: normalize_scheduler_state(fields[1]),
            exit_code: None,
            elapsed_seconds: None,
            elapsed: normalize_scheduler_metadata(fields[2]),
            reason: normalize_scheduler_metadata(fields[3]),
            source: SchedulerSource::Squeue,
        });
    }
    Ok(ArrayProbeResult::Rows(rows))
}

fn probe_sacct_array_tasks(
    parent_job_id: &str,
    filtered_task_id: Option<u32>,
    binary: &str,
    slurm_array: Option<&str>,
) -> Result<ArrayProbeResult> {
    let mut command = Command::new(binary);
    command.args([
        "--array",
        "-n",
        "-X",
        "-j",
        parent_job_id,
        "--parsable2",
        "--format=JobID,State,ExitCode,ElapsedRaw",
    ]);
    let output = match run_scheduler_command(&mut command, "sacct", binary) {
        Ok(output) => output,
        Err(err) => match err {
            SchedulerCommandError::Unavailable(err) => {
                return Ok(ArrayProbeResult::Unavailable(err.detail().to_string()));
            }
            SchedulerCommandError::Io(err) => {
                return Err(err).with_context(|| format!("failed to execute '{binary}'"));
            }
        },
    };
    if !output.status.success() {
        bail!(
            "sacct --array failed: {}",
            command_failure_detail(&output.stdout, &output.stderr)
        );
    }
    let mut rows = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        let fields = line.split('|').map(str::trim).collect::<Vec<_>>();
        if fields.len() != 4 {
            bail!("failed to parse sacct --array row '{line}': expected 4 pipe-separated fields");
        }
        let task_id = parse_array_task_id(fields[0], parent_job_id);
        if filtered_task_id.is_some() && task_id != filtered_task_id {
            continue;
        }
        rows.push(ArrayTaskStatus {
            task_id,
            job_id_raw: fields[0].to_string(),
            state: normalize_scheduler_state_field(fields[1])
                .unwrap_or_else(|| normalize_scheduler_state(fields[1])),
            exit_code: normalize_scheduler_metadata(fields[2]),
            elapsed_seconds: fields[3].parse::<u64>().ok(),
            elapsed: fields[3].parse::<u64>().ok().map(format_walltime_duration),
            reason: slurm_array.map(|array| format!("array={array}")),
            source: SchedulerSource::Sacct,
        });
    }
    Ok(ArrayProbeResult::Rows(rows))
}

fn normalize_array_job_id(job_id: &str) -> (String, Option<u32>) {
    let Some((parent, task)) = job_id.split_once('_') else {
        return (job_id.to_string(), None);
    };
    (parent.to_string(), task.parse::<u32>().ok())
}

fn parse_array_task_id(raw_job_id: &str, parent_job_id: &str) -> Option<u32> {
    let suffix = raw_job_id.strip_prefix(parent_job_id)?;
    let suffix = suffix.strip_prefix('_')?;
    suffix
        .split_once('.')
        .map_or(suffix, |(task, _)| task)
        .parse::<u32>()
        .ok()
}

fn array_task_key(row: &ArrayTaskStatus) -> String {
    match row.task_id {
        Some(task_id) => format!("task:{task_id:010}"),
        None => format!("raw:{}", row.job_id_raw),
    }
}

fn command_failure_detail(stdout: &[u8], stderr: &[u8]) -> String {
    let stderr = String::from_utf8_lossy(stderr).trim().to_string();
    if !stderr.is_empty() {
        return stderr;
    }
    let stdout = String::from_utf8_lossy(stdout).trim().to_string();
    if stdout.is_empty() {
        "command exited with non-zero status".to_string()
    } else {
        stdout
    }
}

pub(super) fn build_scheduler_status(state: String, source: SchedulerSource) -> SchedulerStatus {
    let parsed = JobState::parse(&state);
    let terminal = parsed.is_terminal();
    SchedulerStatus {
        failed: terminal && !parsed.is_success(),
        terminal,
        source,
        state,
        detail: None,
    }
}

pub(crate) fn reconcile_scheduler_status(
    status: SchedulerStatus,
    submitted_at: u64,
    last_visible_at: Option<u64>,
    now: u64,
) -> SchedulerStatus {
    reconcile_scheduler_status_with_accounting_grace(
        status,
        submitted_at,
        last_visible_at,
        ACCOUNTING_GAP_GRACE_SECONDS,
        now,
    )
}

/// Reconciles a `LocalOnly` scheduler miss using an explicit accounting-gap
/// anchor timestamp (such as the first empty probe after the job was visible)
/// and grace duration (`ACCOUNTING_GAP_GRACE_SECONDS.max(2 * poll_interval)`),
/// so long-interval polling never exhausts grace on the first miss.
pub(super) fn reconcile_scheduler_status_with_accounting_grace(
    status: SchedulerStatus,
    submitted_at: u64,
    accounting_gap_since: Option<u64>,
    grace_seconds: u64,
    now: u64,
) -> SchedulerStatus {
    if status.source != SchedulerSource::LocalOnly {
        return status;
    }
    if status
        .detail
        .as_deref()
        .is_some_and(|detail| detail.contains("not available"))
    {
        return status;
    }

    if now.saturating_sub(submitted_at) <= INITIAL_SCHEDULER_LOOKUP_GRACE_SECONDS {
        return SchedulerStatus {
            state: JobState::WaitingForScheduler.as_str().to_string(),
            source: SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: Some(
                "job is not visible in squeue or sacct yet; this is common just after submission"
                    .to_string(),
            ),
        };
    }

    let effective_grace = grace_seconds.max(ACCOUNTING_GAP_GRACE_SECONDS);
    if let Some(gap_since) = accounting_gap_since
        && now.saturating_sub(gap_since) <= effective_grace
    {
        return SchedulerStatus {
            state: JobState::WaitingForAccounting.as_str().to_string(),
            source: SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: Some(
                "job just disappeared from squeue and has not appeared in sacct yet; waiting for accounting data"
                    .to_string(),
            ),
        };
    }

    status
}

pub(crate) fn is_transitional_local_only(status: &SchedulerStatus) -> bool {
    status.source == SchedulerSource::LocalOnly
        && matches!(
            JobState::parse(&status.state),
            JobState::WaitingForScheduler | JobState::WaitingForAccounting
        )
}

pub(crate) fn stats_unavailable_reason(scheduler: &SchedulerStatus) -> String {
    match JobState::parse(&scheduler.state) {
        JobState::Pending | JobState::Configuring | JobState::WaitingForScheduler => {
            "live step statistics are not available because the job is not running yet".to_string()
        }
        JobState::WaitingForAccounting => {
            "live step statistics are unavailable while Slurm accounting data is catching up"
                .to_string()
        }
        _ if scheduler.terminal => {
            "live step statistics are not available because the job is no longer running"
                .to_string()
        }
        JobState::Running => {
            "sstat did not report any numbered job steps for this running job".to_string()
        }
        _ => "sstat did not report any numbered job steps for this job".to_string(),
    }
}

pub(super) fn probe_status_components(
    job_id: &str,
    options: &SchedulerOptions,
) -> (SchedulerStatus, Option<QueueDiagnostics>) {
    // The status/watch surfaces render sacct-sourced queue diagnostics
    // (eligible time) even for live jobs, so this entry point always probes
    // sacct to keep that output intact.
    probe_status_components_inner(job_id, options, true)
}

fn probe_status_components_inner(
    job_id: &str,
    options: &SchedulerOptions,
    always_probe_sacct: bool,
) -> (SchedulerStatus, Option<QueueDiagnostics>) {
    let (squeue, squeue_unavailable) =
        match probe_squeue_queue_diagnostics_result(job_id, &options.squeue_bin) {
            QueueProbeResult::Probe(probe) => (probe, None),
            QueueProbeResult::Unavailable(reason) => (None, Some(reason)),
        };
    let (sacct, sacct_unavailable) =
        if always_probe_sacct || squeue_state_needs_sacct(squeue.as_ref()) {
            match probe_sacct_queue_diagnostics_result(job_id, &options.sacct_bin) {
                QueueProbeResult::Probe(probe) => (probe, None),
                QueueProbeResult::Unavailable(reason) => (None, Some(reason)),
            }
        } else {
            (None, None)
        };
    let unavailable = [squeue_unavailable, sacct_unavailable]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    assemble_status_components(squeue.as_ref(), sacct.as_ref(), &unavailable)
}

/// Assembles the raw `(SchedulerStatus, QueueDiagnostics)` pair from an optional
/// squeue probe (authoritative for live jobs) and sacct probe (authoritative for
/// terminal accounting). A job resolved by neither yields the shared
/// "scheduler state is unavailable" status.
fn assemble_status_components(
    squeue: Option<&QueueDiagnosticsProbe>,
    sacct: Option<&QueueDiagnosticsProbe>,
    unavailable: &[String],
) -> (SchedulerStatus, Option<QueueDiagnostics>) {
    let mut scheduler = scheduler_status_from_probe(squeue, SchedulerSource::Squeue)
        .or_else(|| scheduler_status_from_probe(sacct, SchedulerSource::Sacct))
        .unwrap_or_else(|| SchedulerStatus {
            state: JobState::Unknown.as_str().to_string(),
            source: SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: Some(if unavailable.is_empty() {
                "scheduler state is unavailable because squeue/sacct could not determine this job"
                    .to_string()
            } else {
                format!(
                    "scheduler state is not available: {}",
                    unavailable.join("; ")
                )
            }),
        });
    // squeue's `%T` never carries the `by <uid>` attribution; sacct's State
    // does, so keep it when both report the same state.
    if scheduler.detail.is_none() {
        scheduler.detail = sacct
            .and_then(|probe| probe.attributed_state.clone())
            .filter(|raw| state_attribution_matches(raw, &scheduler.state));
    }
    let queue_diagnostics = build_status_queue_diagnostics(&scheduler, squeue, sacct);
    (scheduler, queue_diagnostics)
}

/// Returns `true` when sacct is still required after a squeue probe: squeue
/// reports live (queued/running) jobs, so any state it returns that is not
/// terminal is authoritative and lets us skip sacct. When squeue is empty (job
/// left the queue) or the state is terminal, accounting remains authoritative.
fn squeue_state_needs_sacct(squeue: Option<&QueueDiagnosticsProbe>) -> bool {
    match squeue.and_then(|probe| probe.state.as_deref()) {
        Some(state) => is_terminal_state(state),
        None => true,
    }
}

/// Batched raw scheduler probe. Issues ONE squeue for every job id and, only for
/// the jobs squeue did not resolve to a live state, ONE sacct. Returns the same
/// raw `(SchedulerStatus, Option<QueueDiagnostics>)` pair `probe_scheduler_status`
/// / `probe_status_components` yield per job (before reconciliation). A job id
/// absent from all probe output maps to the same "scheduler state is unavailable"
/// status the single-job probe produces.
///
/// sacct is gated here (skipped for jobs squeue already reports as live):
/// batched callers such as `diff --jobs` never render the sacct-only
/// `eligible_time` diagnostic, so gating is output-neutral for them.
pub fn probe_scheduler_status_many(
    job_ids: &[&str],
    options: &SchedulerOptions,
) -> BTreeMap<String, (SchedulerStatus, Option<QueueDiagnostics>)> {
    let mut result = BTreeMap::new();
    if job_ids.is_empty() {
        return result;
    }
    // Preserve order while de-duplicating for the comma-joined `-j` list.
    let mut unique = Vec::new();
    for id in job_ids {
        if !unique.contains(id) {
            unique.push(*id);
        }
    }

    let (squeue_map, squeue_unavailable) = probe_squeue_batch(&unique, &options.squeue_bin);
    let squeue_resolved: BTreeMap<&str, QueueDiagnosticsProbe> = unique
        .iter()
        .copied()
        .filter_map(|id| lookup_batch_probe(&squeue_map, id).map(|probe| (id, probe)))
        .collect();
    let sacct_ids = unique
        .iter()
        .copied()
        .filter(|id| squeue_state_needs_sacct(squeue_resolved.get(id)))
        .collect::<Vec<_>>();
    let (sacct_map, sacct_unavailable) = if sacct_ids.is_empty() {
        (BTreeMap::new(), None)
    } else {
        probe_sacct_batch(&sacct_ids, &options.sacct_bin)
    };

    for id in unique {
        let unavailable = [squeue_unavailable.clone(), sacct_unavailable.clone()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        let sacct_probe = lookup_batch_probe(&sacct_map, id);
        let components =
            assemble_status_components(squeue_resolved.get(id), sacct_probe.as_ref(), &unavailable);
        result.insert(id.to_string(), components);
    }
    result
}

/// Priority rank for aggregating multiple Slurm array task rows under one
/// tracked parent job ID: active running > other active non-terminal >
/// pending > failed terminal > completed > unknown.
fn array_probe_state_rank(probe: &QueueDiagnosticsProbe) -> u8 {
    let Some(state) = probe.state.as_deref() else {
        return 0;
    };
    let parsed = JobState::parse(state);
    if parsed == JobState::Running {
        5
    } else if !parsed.is_terminal() && parsed != JobState::Pending && parsed != JobState::Unknown {
        4
    } else if parsed == JobState::Pending {
        3
    } else if parsed.is_terminal() && !parsed.is_success() {
        2
    } else if parsed.is_success() {
        1
    } else {
        0
    }
}

fn merge_array_probes(
    mut current: QueueDiagnosticsProbe,
    candidate: &QueueDiagnosticsProbe,
) -> QueueDiagnosticsProbe {
    if array_probe_state_rank(candidate) > array_probe_state_rank(&current) {
        let fallback_eligible = current.eligible_time;
        let fallback_start = current.start_time;
        let fallback_reason = current.pending_reason;
        current = candidate.clone();
        if current.eligible_time.is_none() {
            current.eligible_time = fallback_eligible;
        }
        if current.start_time.is_none() {
            current.start_time = fallback_start;
        }
        if current.pending_reason.is_none() {
            current.pending_reason = fallback_reason;
        }
    } else {
        if current.eligible_time.is_none() {
            current.eligible_time = candidate.eligible_time.clone();
        }
        if current.start_time.is_none() {
            current.start_time = candidate.start_time.clone();
        }
        if current.pending_reason.is_none() {
            current.pending_reason = candidate.pending_reason.clone();
        }
        if current.attributed_state.is_none() && current.state == candidate.state {
            current.attributed_state = candidate.attributed_state.clone();
        }
    }
    current
}

/// Resolves a tracked job ID from a batched probe table, falling back to
/// aggregating array task rows whose prefix before `_` equals `job_id`
/// (e.g. `123_1`, `123_[2-4]`) when no exact row exists.
fn lookup_batch_probe(
    map: &BTreeMap<String, QueueDiagnosticsProbe>,
    job_id: &str,
) -> Option<QueueDiagnosticsProbe> {
    if let Some(exact) = map.get(job_id) {
        return Some(exact.clone());
    }
    let array_prefix = format!("{job_id}_");
    let mut aggregated: Option<QueueDiagnosticsProbe> = None;
    for (row_id, probe) in map.range(array_prefix.clone()..) {
        if !row_id.starts_with(&array_prefix) {
            break;
        }
        aggregated = Some(match aggregated {
            None => probe.clone(),
            Some(current) => merge_array_probes(current, probe),
        });
    }
    aggregated
}

fn probe_squeue_batch(
    job_ids: &[&str],
    binary: &str,
) -> (BTreeMap<String, QueueDiagnosticsProbe>, Option<String>) {
    let joined = job_ids.join(",");
    let mut command = Command::new(binary);
    command.args(["-h", "-j", &joined, "-o", "%i|%T|%r|%S"]);
    let output = match run_scheduler_command(&mut command, "squeue", binary) {
        Ok(output) => output,
        Err(err) => match err.unavailable_detail() {
            Some(detail) => return (BTreeMap::new(), Some(detail)),
            None => return (BTreeMap::new(), None),
        },
    };
    if !output.status.success() {
        return (BTreeMap::new(), None);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut probes_by_job_id = BTreeMap::new();
    for line in stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        let mut fields = line.split('|').map(str::trim);
        let Some(job_id) = fields.next().filter(|id| !id.is_empty()) else {
            continue;
        };
        let raw_state = fields.next();
        let state = raw_state.and_then(normalize_scheduler_state_field);
        let attributed_state = raw_state.and_then(attributed_state_field);
        let pending_reason = fields.next().and_then(normalize_scheduler_metadata);
        let start_time = fields.next().and_then(normalize_scheduler_metadata);
        probes_by_job_id
            .entry(job_id.to_string())
            .or_insert(QueueDiagnosticsProbe {
                state,
                attributed_state,
                pending_reason,
                start_time,
                ..QueueDiagnosticsProbe::default()
            });
    }
    (probes_by_job_id, None)
}

fn probe_sacct_batch(
    job_ids: &[&str],
    binary: &str,
) -> (BTreeMap<String, QueueDiagnosticsProbe>, Option<String>) {
    let joined = job_ids.join(",");
    let mut command = Command::new(binary);
    command.args([
        "-n",
        "-X",
        "-j",
        &joined,
        "--format=JobID,State,Eligible,Start,Reason",
        "--parsable2",
    ]);
    let output = match run_scheduler_command(&mut command, "sacct", binary) {
        Ok(output) => output,
        Err(err) => match err.unavailable_detail() {
            Some(detail) => return (BTreeMap::new(), Some(detail)),
            None => return (BTreeMap::new(), None),
        },
    };
    if !output.status.success() {
        return (BTreeMap::new(), None);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut probes_by_job_id = BTreeMap::new();
    for line in stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        let mut fields = line.split('|').map(str::trim);
        let Some(job_id) = fields.next().filter(|id| !id.is_empty()) else {
            continue;
        };
        let raw_state = fields.next();
        let state = raw_state.and_then(normalize_scheduler_state_field);
        let attributed_state = raw_state.and_then(attributed_state_field);
        let eligible_time = fields.next().and_then(normalize_scheduler_metadata);
        let start_time = fields.next().and_then(normalize_scheduler_metadata);
        let pending_reason = fields.next().and_then(normalize_scheduler_metadata);
        probes_by_job_id
            .entry(job_id.to_string())
            .or_insert(QueueDiagnosticsProbe {
                state,
                attributed_state,
                pending_reason,
                eligible_time,
                start_time,
            });
    }
    (probes_by_job_id, None)
}

fn build_status_queue_diagnostics(
    scheduler: &SchedulerStatus,
    squeue: Option<&QueueDiagnosticsProbe>,
    sacct: Option<&QueueDiagnosticsProbe>,
) -> Option<QueueDiagnostics> {
    let pending_reason = if JobState::parse(&scheduler.state) == JobState::Pending {
        squeue
            .and_then(|probe| probe.pending_reason.clone())
            .or_else(|| {
                match sacct
                    .and_then(|probe| probe.state.as_deref())
                    .map(JobState::parse)
                {
                    Some(JobState::Pending) => sacct.and_then(|probe| probe.pending_reason.clone()),
                    _ => None,
                }
            })
    } else {
        None
    };
    let diagnostics = QueueDiagnostics {
        pending_reason,
        eligible_time: sacct.and_then(|probe| probe.eligible_time.clone()),
        start_time: squeue
            .and_then(|probe| probe.start_time.clone())
            .or_else(|| sacct.and_then(|probe| probe.start_time.clone())),
    };
    (diagnostics.pending_reason.is_some()
        || diagnostics.eligible_time.is_some()
        || diagnostics.start_time.is_some())
    .then_some(diagnostics)
}

fn scheduler_status_from_probe(
    probe: Option<&QueueDiagnosticsProbe>,
    source: SchedulerSource,
) -> Option<SchedulerStatus> {
    let probe = probe?;
    let mut status = build_scheduler_status(probe.state.clone()?, source);
    status.detail = probe
        .attributed_state
        .clone()
        .filter(|raw| state_attribution_matches(raw, &status.state));
    Some(status)
}

/// Whether `raw` is `state` followed by Slurm's `by <who>` attribution.
fn state_attribution_matches(raw: &str, state: &str) -> bool {
    let mut tokens = raw.split_whitespace();
    tokens
        .next()
        .is_some_and(|first| normalize_scheduler_state(first) == state.to_ascii_uppercase())
        && tokens
            .next()
            .is_some_and(|token| token.eq_ignore_ascii_case("by"))
}

impl SchedulerStatus {
    /// The state with Slurm's attribution kept (`CANCELLED by 43`) when the
    /// scheduler reported one, so diagnosis can tell an administrator's or a
    /// policy's cancel from the user's own; otherwise just [`Self::state`].
    #[must_use]
    pub(crate) fn attributed_state(&self) -> &str {
        match self.detail.as_deref() {
            Some(detail) if state_attribution_matches(detail, &self.state) => detail,
            _ => &self.state,
        }
    }
}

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
    #[cfg(unix)]
    {
        if pid == 0 || pid > i32::MAX as u32 {
            return false;
        }
        // Signal 0 checks for process existence without sending a real signal.
        let result = unsafe { libc::kill(pid as i32, 0) };
        if result == 0 {
            return true;
        }
        let error = std::io::Error::last_os_error();
        matches!(error.raw_os_error(), Some(libc::EPERM))
    }

    #[cfg(not(unix))]
    {
        let _ = pid;
        false
    }
}

fn normalize_scheduler_state_field(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
        return None;
    }
    Some(normalize_scheduler_state(trimmed))
}

fn normalize_scheduler_metadata(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let normalized = trimmed.to_ascii_lowercase();
    if matches!(
        normalized.as_str(),
        "n/a" | "na" | "none" | "null" | "unknown" | "invalid" | "not_set" | "not set"
    ) {
        return None;
    }
    Some(trimmed.to_string())
}

/// The raw state field when Slurm appended an attribution (`CANCELLED by 43`,
/// the uid that cancelled the job), so diagnosis can name who stopped it.
fn attributed_state_field(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let mut tokens = trimmed.split_whitespace();
    tokens.next()?;
    tokens
        .next()
        .is_some_and(|token| token.eq_ignore_ascii_case("by"))
        .then(|| trimmed.to_string())
}

fn normalize_scheduler_state(raw: &str) -> String {
    raw.split_whitespace()
        .next()
        .unwrap_or(raw)
        .trim_end_matches('+')
        .to_ascii_uppercase()
}

/// A Slurm scheduler job state, parsed from raw squeue/sacct output or an
/// internal tracker sentinel.
///
/// Slurm reports job state as a free-form string; this enum models every state
/// the tracker's logic branches on: the terminal states (mirroring the historic
/// `is_terminal_state` list), the live states we name, and the internal
/// `WAITING_FOR_*` / `unknown` sentinels the tracker synthesizes when the
/// scheduler cannot answer. Any state Slurm emits that we do not model is
/// preserved verbatim — uppercased, exactly as [`JobState::parse`] normalizes —
/// in [`JobState::Other`], so it round-trips through serialization unchanged.
///
/// The serialized structs ([`SchedulerStatus`], [`ArrayTaskStatus`], the array
/// `state_counts` map) keep storing `state` as a `String`; `JobState` is the
/// typed lens used at comparison boundaries. [`JobState::as_str`] returns the
/// byte-identical wire string for every variant so converting in either
/// direction never perturbs on-disk state files or `--format json` output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobState {
    /// Node boot failure reported by Slurm (`BOOT_FAIL`).
    BootFail,
    /// Job cancelled explicitly or by admin (`CANCELLED`).
    Cancelled,
    /// Job exited cleanly across all allocated nodes (`COMPLETED`).
    Completed,
    /// Job terminated after hitting its deadline (`DEADLINE`).
    Deadline,
    /// Job terminated with a non-zero exit code (`FAILED`).
    Failed,
    /// Job launch failure reported by Slurm (`LAUNCH_FAILED`).
    LaunchFailed,
    /// Hardware or node failure during the run (`NODE_FAIL`).
    NodeFail,
    /// Killed due to exceeding memory limits (`OUT_OF_MEMORY` / `OOM`).
    OutOfMemory,
    /// Preempted by a higher-priority workload (`PREEMPTED`).
    Preempted,
    /// Node reconfiguration failure (`RECONFIG_FAIL`).
    ReconfigFail,
    /// Allocation license or reservation revoked (`REVOKED`).
    Revoked,
    /// Reached its requested walltime limit (`TIMEOUT`).
    Timeout,
    /// Waiting in the scheduler queue (`PENDING`).
    Pending,
    /// Currently executing (`RUNNING`).
    Running,
    /// Preparing nodes to launch the job (`CONFIGURING`).
    Configuring,
    /// Tearing down steps and epilog (`COMPLETING`).
    Completing,
    /// Execution suspended by the scheduler (`SUSPENDED`).
    Suspended,
    /// Job was requeued and is awaiting restart (`REQUEUED`).
    Requeued,
    /// Requeued and held by scheduler or admin (`REQUEUE_HOLD`).
    RequeueHold,
    /// Requeued in a federated cluster (`REQUEUE_FED`).
    RequeueFed,
    /// Held pending deletion of a reservation (`RESV_DEL_HOLD`).
    ResvDelHold,
    /// Allocation size is being changed (`RESIZING`).
    Resizing,
    /// Outgoing signal is being delivered (`SIGNALING`).
    Signaling,
    /// Requeued in a special exit state (`SPECIAL_EXIT`).
    SpecialExit,
    /// Staging out files/burst buffers (`STAGE_OUT`).
    StageOut,
    /// Execution stopped with resources retained (`STOPPED`).
    Stopped,
    /// Local synthetic state while newly submitted job is not yet visible in `squeue`/`sacct`.
    WaitingForScheduler,
    /// Local synthetic state after leaving `squeue` before `sacct` records appear.
    WaitingForAccounting,
    /// Local host-backend job has not initialized runtime state yet.
    WaitingForLocalRuntime,
    /// Scheduler state could not be determined (`UNKNOWN`).
    Unknown,
    /// Any state we do not model, preserved uppercased (as today's normalize).
    Other(String),
}

impl JobState {
    /// Parses a raw scheduler state, absorbing the historic
    /// `normalize_scheduler_state` behaviour: take the first whitespace-delimited
    /// token (so sacct suffixes like `CANCELLED by 43` collapse to `CANCELLED`),
    /// trim a trailing `+`, and uppercase.
    pub fn parse(raw: &str) -> Self {
        Self::from_normalized(normalize_scheduler_state(raw))
    }

    fn from_normalized(normalized: String) -> Self {
        match normalized.as_str() {
            "BOOT_FAIL" => Self::BootFail,
            "CANCELLED" => Self::Cancelled,
            "COMPLETED" => Self::Completed,
            "DEADLINE" => Self::Deadline,
            "FAILED" => Self::Failed,
            "LAUNCH_FAILED" => Self::LaunchFailed,
            "NODE_FAIL" => Self::NodeFail,
            "OUT_OF_MEMORY" | "OOM" => Self::OutOfMemory,
            "PREEMPTED" => Self::Preempted,
            "RECONFIG_FAIL" => Self::ReconfigFail,
            "REVOKED" => Self::Revoked,
            "TIMEOUT" => Self::Timeout,
            "PENDING" => Self::Pending,
            "RUNNING" => Self::Running,
            "CONFIGURING" => Self::Configuring,
            "COMPLETING" => Self::Completing,
            "SUSPENDED" => Self::Suspended,
            "REQUEUED" => Self::Requeued,
            "REQUEUE_HOLD" => Self::RequeueHold,
            "REQUEUE_FED" => Self::RequeueFed,
            "RESV_DEL_HOLD" => Self::ResvDelHold,
            "RESIZING" => Self::Resizing,
            "SIGNALING" => Self::Signaling,
            "SPECIAL_EXIT" => Self::SpecialExit,
            "STAGE_OUT" => Self::StageOut,
            "STOPPED" => Self::Stopped,
            "WAITING_FOR_SCHEDULER" => Self::WaitingForScheduler,
            "WAITING_FOR_ACCOUNTING" => Self::WaitingForAccounting,
            "WAITING_FOR_LOCAL_RUNTIME" => Self::WaitingForLocalRuntime,
            "UNKNOWN" => Self::Unknown,
            _ => Self::Other(normalized),
        }
    }

    /// Returns the exact wire string for this state — byte-identical to the
    /// strings the tracker has always stored and serialized. The `unknown`
    /// sentinel deliberately keeps its historic lowercase spelling.
    pub fn as_str(&self) -> &str {
        match self {
            Self::BootFail => "BOOT_FAIL",
            Self::Cancelled => "CANCELLED",
            Self::Completed => "COMPLETED",
            Self::Deadline => "DEADLINE",
            Self::Failed => "FAILED",
            Self::LaunchFailed => "LAUNCH_FAILED",
            Self::NodeFail => "NODE_FAIL",
            Self::OutOfMemory => "OUT_OF_MEMORY",
            Self::Preempted => "PREEMPTED",
            Self::ReconfigFail => "RECONFIG_FAIL",
            Self::Revoked => "REVOKED",
            Self::Timeout => "TIMEOUT",
            Self::Pending => "PENDING",
            Self::Running => "RUNNING",
            Self::Configuring => "CONFIGURING",
            Self::Completing => "COMPLETING",
            Self::Suspended => "SUSPENDED",
            Self::Requeued => "REQUEUED",
            Self::RequeueHold => "REQUEUE_HOLD",
            Self::RequeueFed => "REQUEUE_FED",
            Self::ResvDelHold => "RESV_DEL_HOLD",
            Self::Resizing => "RESIZING",
            Self::Signaling => "SIGNALING",
            Self::SpecialExit => "SPECIAL_EXIT",
            Self::StageOut => "STAGE_OUT",
            Self::Stopped => "STOPPED",
            Self::WaitingForScheduler => "WAITING_FOR_SCHEDULER",
            Self::WaitingForAccounting => "WAITING_FOR_ACCOUNTING",
            Self::WaitingForLocalRuntime => "WAITING_FOR_LOCAL_RUNTIME",
            Self::Unknown => "unknown",
            Self::Other(state) => state,
        }
    }

    /// Returns `true` for terminal Slurm states (the job has stopped).
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::BootFail
                | Self::Cancelled
                | Self::Completed
                | Self::Deadline
                | Self::Failed
                | Self::LaunchFailed
                | Self::NodeFail
                | Self::OutOfMemory
                | Self::Preempted
                | Self::ReconfigFail
                | Self::Revoked
                | Self::Timeout
        )
    }

    /// Returns `true` for live Slurm states (the job is queued, executing,
    /// suspended, requeued, or in a non-terminal scheduler transition).
    pub fn is_live(&self) -> bool {
        matches!(
            self,
            Self::Pending
                | Self::Running
                | Self::Configuring
                | Self::Completing
                | Self::Suspended
                | Self::Requeued
                | Self::RequeueHold
                | Self::RequeueFed
                | Self::ResvDelHold
                | Self::Resizing
                | Self::Signaling
                | Self::SpecialExit
                | Self::StageOut
                | Self::Stopped
        )
    }

    /// Returns `true` while the job waits for its allocation to start
    /// (`PENDING`, `CONFIGURING`, or requeue/hold states): nothing of this
    /// attempt has started yet.
    pub fn is_queued(&self) -> bool {
        matches!(
            self,
            Self::Pending
                | Self::Configuring
                | Self::Requeued
                | Self::RequeueHold
                | Self::RequeueFed
                | Self::ResvDelHold
                | Self::SpecialExit
        )
    }

    /// Returns `true` for non-terminal, non-running Slurm states (queued,
    /// suspended, held, requeued, completing, resizing, signaling, staging out,
    /// or stopped).
    pub fn is_waiting(&self) -> bool {
        self.is_live() && !matches!(self, Self::Running)
    }

    /// Returns `true` only for the successful terminal state (`COMPLETED`).
    pub fn is_success(&self) -> bool {
        matches!(self, Self::Completed)
    }

    /// Returns the canonical presentation tone for this scheduler state,
    /// matching [`crate::term::classify_scheduler_state`] (`TST-09`).
    #[allow(dead_code)] // Cross-checked against term::classify_scheduler_state and ready for Wave 2.2 consumers.
    pub(crate) fn scheduler_tone(&self) -> crate::term::SchedulerTone {
        use crate::term::SchedulerTone;
        match self {
            Self::Running => SchedulerTone::Running,
            Self::Completed => SchedulerTone::Completed,
            Self::Pending
            | Self::Configuring
            | Self::Completing
            | Self::Suspended
            | Self::Requeued
            | Self::RequeueHold
            | Self::RequeueFed
            | Self::ResvDelHold
            | Self::Resizing
            | Self::Signaling
            | Self::SpecialExit
            | Self::StageOut
            | Self::Stopped => SchedulerTone::Waiting,
            Self::Cancelled | Self::Preempted => SchedulerTone::Interrupted,
            Self::BootFail
            | Self::Deadline
            | Self::Failed
            | Self::LaunchFailed
            | Self::NodeFail
            | Self::OutOfMemory
            | Self::ReconfigFail
            | Self::Revoked
            | Self::Timeout => SchedulerTone::Failed,
            Self::WaitingForScheduler
            | Self::WaitingForAccounting
            | Self::WaitingForLocalRuntime
            | Self::Unknown
            | Self::Other(_) => SchedulerTone::Other,
        }
    }
}

pub(crate) fn is_terminal_state(state: &str) -> bool {
    JobState::parse(state).is_terminal()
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
    let sent = run_scancel(job_id, scancel_bin, &["--state=PENDING"]);
    if let Err(err) = &sent {
        let gone = err
            .downcast_ref::<ScancelFailure>()
            .is_some_and(ScancelFailure::job_already_gone);
        if !gone {
            return Err(sent.unwrap_err());
        }
    }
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

#[cfg(test)]
mod tests {
    use crate::job::runtime_state::{ServiceRuntimeStateEntry, ServiceRuntimeStateFile};
    use crate::time_util::unix_timestamp_now;

    use super::super::SUBMISSION_SCHEMA_VERSION;
    use super::super::model::{RequestedWalltime, SubmissionKind};
    use super::*;

    #[test]
    fn failed_array_tasks_compress_into_a_rerun_range() {
        // Only the tasks that did not complete need to run again.
        let task = |id: u32, state: &str| ArrayTaskStatus {
            task_id: Some(id),
            job_id_raw: format!("100_{id}"),
            state: state.into(),
            exit_code: None,
            elapsed_seconds: None,
            elapsed: None,
            reason: None,
            source: SchedulerSource::Sacct,
        };
        let tasks = [
            task(0, "COMPLETED"),
            task(1, "FAILED"),
            task(2, "TIMEOUT"),
            task(3, "OUT_OF_MEMORY"),
            task(4, "RUNNING"),
            task(5, "COMPLETED"),
            task(7, "CANCELLED by 42"),
        ];
        assert_eq!(failed_array_indices(&tasks).as_deref(), Some("1-3,7"));
        assert_eq!(failed_array_indices(&tasks[..1]), None);
    }

    fn runtime_entry() -> ServiceRuntimeStateEntry {
        ServiceRuntimeStateEntry {
            service_name: "api".into(),
            step_name: Some("hpc-compose:api".into()),
            log_path: Some(PathBuf::from("/tmp/api.log")),
            launch_index: Some(0),
            launcher_pid: Some(std::process::id()),
            healthy: Some(false),
            completed_successfully: Some(false),
            readiness_configured: Some(false),
            failure_policy_mode: None,
            restart_count: Some(0),
            failure_restart_count: None,
            last_restarted_at: None,
            max_restarts: None,
            window_seconds: None,
            max_restarts_in_window: None,
            restart_failures_in_window: None,
            restart_failure_timestamps: None,
            last_exit_code: None,
            started_at: None,
            last_started_at: None,
            ready_at: None,
            finished_at: None,
            backoff_until_unix: None,
            stop_reason: None,
            duration_seconds: None,
            first_failure_at: None,
            first_failure_exit_code: None,
            first_failure_node: None,
            first_failure_rank: None,
            placement_mode: None,
            nodes: None,
            ntasks: None,
            ntasks_per_node: None,
            nodelist: None,
            assertions: None,
        }
    }

    fn walltime_record(requested_walltime: Option<RequestedWalltime>) -> SubmissionRecord {
        SubmissionRecord {
            schema_version: SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "12345".into(),
            submitted_at: 1_200,
            compose_file: PathBuf::from("/tmp/compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: PathBuf::from("/tmp"),
            script_path: PathBuf::from("/tmp/job.sbatch"),
            cache_dir: PathBuf::from("/tmp/cache"),
            runtime_root: None,
            batch_log: PathBuf::from("/tmp/slurm-12345.out"),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime,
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

    #[cfg(unix)]
    fn write_fake_probe(tmpdir: &Path, name: &str, stdout: &str) -> PathBuf {
        write_fake_script(
            tmpdir,
            name,
            &format!("#!/bin/sh\ncat <<'EOF'\n{stdout}\nEOF\n"),
        )
    }

    #[cfg(unix)]
    fn write_fake_script(tmpdir: &Path, name: &str, body: &str) -> PathBuf {
        let path = tmpdir.join(name);
        crate::platform::write_test_script(&path, body);
        path
    }

    #[test]
    fn walltime_and_log_status_helpers_cover_edge_cases() {
        assert_eq!(format_walltime_duration(3_661), "01:01:01");
        assert_eq!(format_walltime_duration(90_061), "1-01:01:01");
        assert_eq!(parse_scheduler_timestamp("not-a-timestamp"), None);
        assert!(parse_scheduler_timestamp("2026-04-10T12:00:00Z").is_some());
        assert_eq!(
            parse_scheduler_timestamp("2024-02-29T12:00:00.500Z"),
            parse_scheduler_timestamp("2024-02-29T12:00:00")
        );
        for invalid in [
            "2026-02-31T12:00:00Z",
            "2026-02-29T12:00:00Z",
            "2026-13-01T12:00:00Z",
            "2026-04-10T12:00:00.500+02:00",
            "2026-04-10T12:00:00ZZ",
            "2026-04-10 12:00:00Z",
        ] {
            assert_eq!(
                parse_scheduler_timestamp(invalid),
                None,
                "invalid scheduler timestamp {invalid:?} must be rejected"
            );
        }

        let running = build_scheduler_status("RUNNING".into(), SchedulerSource::Squeue);
        let pending = build_scheduler_status("PENDING".into(), SchedulerSource::Squeue);
        let record = walltime_record(Some(RequestedWalltime {
            original: "00:10:00".into(),
            seconds: 600,
        }));

        assert!(walltime_progress(&record, &pending, None, Some(1_200), 1_500).is_none());
        assert!(
            walltime_progress(&walltime_record(None), &running, None, Some(1_200), 1_500).is_none()
        );

        // Queue time never counts: without a scheduler or supervisor start the
        // gauge stays empty instead of counting from `submitted_at`.
        assert!(walltime_progress(&record, &running, None, None, 1_500).is_none());

        let from_runtime_start = walltime_progress(&record, &running, None, Some(1_400), 1_500)
            .expect("progress from the supervisor start");
        assert_eq!(from_runtime_start.elapsed_seconds, 100);
        assert_eq!(from_runtime_start.remaining_seconds, 500);

        let queue = QueueDiagnostics {
            pending_reason: None,
            eligible_time: None,
            start_time: Some("1970-01-01T00:20:00Z".into()),
        };
        let from_queue_start = walltime_progress(&record, &running, Some(&queue), None, 1_500)
            .expect("progress from queue start");
        assert_eq!(from_queue_start.elapsed_seconds, 300);

        let saturated = walltime_progress(&record, &running, Some(&queue), None, 9_999)
            .expect("saturated progress");
        assert_eq!(saturated.elapsed_seconds, 600);
        assert_eq!(saturated.remaining_seconds, 0);
        assert_eq!(walltime_progress_percent(&saturated), 100);

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let missing = build_log_status(&tmpdir.path().join("missing.log"), 10);
        assert!(!missing.present);
        assert!(missing.updated_at.is_none());
        assert!(missing.updated_age_seconds.is_none());

        let log = tmpdir.path().join("app.log");
        fs::write(&log, "ready\n").expect("log");
        let present = build_log_status(&log, unix_timestamp_now());
        assert!(present.present);
        assert!(present.updated_at.is_some());
    }

    #[test]
    fn job_start_prefers_the_scheduler_start_and_falls_back_to_the_supervisor_start() {
        let queue_with_start = |start_time: Option<&str>| QueueDiagnostics {
            pending_reason: None,
            eligible_time: None,
            start_time: start_time.map(str::to_string),
        };
        let scheduler_started = queue_with_start(Some("1970-01-01T00:20:00Z"));

        // The scheduler start wins: the walltime limit counts from it.
        assert_eq!(
            resolve_job_start_unix(Some(&scheduler_started), Some(1_000)),
            Some(1_200)
        );
        assert_eq!(
            resolve_job_start_unix(Some(&scheduler_started), None),
            Some(1_200)
        );

        // A missing or unparsable scheduler start falls back to the supervisor.
        for start_time in [None, Some("N/A"), Some("Unknown")] {
            let queue = queue_with_start(start_time);
            assert_eq!(
                resolve_job_start_unix(Some(&queue), Some(1_000)),
                Some(1_000),
                "{start_time:?}"
            );
            assert_eq!(resolve_job_start_unix(Some(&queue), None), None);
        }
        assert_eq!(resolve_job_start_unix(None, Some(1_000)), Some(1_000));
        assert_eq!(resolve_job_start_unix(None, None), None);

        // The gauge follows the same rule and never covers a queued job.
        let record = walltime_record(Some(RequestedWalltime {
            original: "01:00:00".into(),
            seconds: 3_600,
        }));
        let running = build_scheduler_status("RUNNING".into(), SchedulerSource::Squeue);
        let pending = build_scheduler_status("PENDING".into(), SchedulerSource::Squeue);
        let from_scheduler = walltime_progress(
            &record,
            &running,
            Some(&scheduler_started),
            Some(1_000),
            1_500,
        )
        .expect("progress from the scheduler start");
        assert_eq!(from_scheduler.elapsed_seconds, 300);
        let unparsable = queue_with_start(Some("Unknown"));
        let from_supervisor =
            walltime_progress(&record, &running, Some(&unparsable), Some(1_000), 1_500)
                .expect("progress from the supervisor start");
        assert_eq!(from_supervisor.elapsed_seconds, 500);
        assert!(
            walltime_progress(
                &record,
                &pending,
                Some(&scheduler_started),
                Some(1_000),
                1_500
            )
            .is_none()
        );
    }

    #[test]
    fn job_start_for_state_is_absent_while_queued_and_set_by_the_supervisor_once_finished() {
        let scheduler_started = QueueDiagnostics {
            pending_reason: None,
            eligible_time: None,
            start_time: Some("1970-01-01T00:20:00Z".into()),
        };
        let resolve = |state: &str, supervisor_start: Option<u64>| {
            resolve_job_start_for_state_unix(
                &build_scheduler_status(state.into(), SchedulerSource::Squeue),
                Some(&scheduler_started),
                supervisor_start,
            )
        };

        // Running: the scheduler start, as in `resolve_job_start_unix`.
        assert_eq!(resolve("RUNNING", Some(1_000)), Some(1_200));
        assert_eq!(resolve("RUNNING", None), Some(1_200));
        assert_eq!(
            resolve_job_start_for_state_unix(
                &build_scheduler_status("RUNNING".into(), SchedulerSource::Squeue),
                None,
                Some(1_000)
            ),
            Some(1_000)
        );

        // Queued: squeue's start is an estimate, and a supervisor start can
        // only be left over from an attempt before a requeue.
        for queued in ["PENDING", "CONFIGURING"] {
            assert!(JobState::parse(queued).is_queued());
            assert_eq!(resolve(queued, Some(1_000)), None, "{queued}");
            assert_eq!(resolve(queued, None), None, "{queued}");
        }

        // Any other state: what the supervisor recorded, never squeue's value.
        for state in [
            "COMPLETING",
            "COMPLETED",
            "FAILED",
            "TIMEOUT",
            "CANCELLED",
            "unknown",
        ] {
            assert!(!JobState::parse(state).is_queued());
            assert_eq!(resolve(state, Some(1_000)), Some(1_000), "{state}");
            assert_eq!(resolve(state, None), None, "{state}");
        }
        assert!(!JobState::parse("RUNNING").is_queued());
    }

    #[cfg(unix)]
    #[test]
    fn queue_probe_reads_the_start_time_in_utc_whatever_the_login_host_zone() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        // Answers in UTC only when the zone and format are pinned; otherwise it
        // prints the same instant the way a login host at UTC+14 would.
        let squeue = write_fake_script(
            tmpdir.path(),
            "squeue",
            r#"#!/bin/sh
if [ "$TZ" = "UTC" ] && [ "$SLURM_TIME_FORMAT" = "%Y-%m-%dT%H:%M:%SZ" ]; then
  echo 'RUNNING|None|2026-04-10T12:00:00Z'
else
  echo 'RUNNING|None|2026-04-11T02:00:00'
fi
"#,
        );
        let sacct = write_fake_script(tmpdir.path(), "sacct", "#!/bin/sh\nexit 0\n");
        let options = SchedulerOptions {
            squeue_bin: squeue.to_string_lossy().to_string(),
            sacct_bin: sacct.to_string_lossy().to_string(),
        };

        let (status, diagnostics) = probe_scheduler_status_with_queue_diagnostics("100", &options);
        assert_eq!(status.state, "RUNNING");
        let started_at = resolve_job_start_unix(diagnostics.as_ref(), None)
            .expect("the scheduler start time parses");
        // 2026-04-10T12:00:00Z
        assert_eq!(started_at, 1_775_822_400);

        let record = walltime_record(Some(RequestedWalltime {
            original: "01:00:00".into(),
            seconds: 3_600,
        }));
        let progress = walltime_progress(
            &record,
            &status,
            diagnostics.as_ref(),
            None,
            started_at + 333,
        )
        .expect("walltime progress for the running job");
        assert_eq!(progress.elapsed_seconds, 333);
    }

    #[cfg(unix)]
    #[test]
    fn probe_scheduler_status_many_batches_and_maps_states() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        // squeue emits one `%i|%T|%r|%S` row per requested id (skipping the
        // ones it does not know), recording its argv so we can assert a single
        // comma-joined invocation.
        let squeue_log = tmpdir.path().join("squeue.argv");
        let squeue = write_fake_script(
            tmpdir.path(),
            "squeue",
            &format!(
                r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
job=""
prev=""
for arg in "$@"; do
  if [[ "$prev" == "-j" ]]; then job="$arg"; fi
  prev="$arg"
done
IFS=',' read -ra ids <<< "$job"
for id in "${{ids[@]}}"; do
  case "$id" in
    100) echo "100|RUNNING|N/A|N/A" ;;
    101) echo "101|PENDING|Resources|N/A" ;;
  esac
done
"#,
                squeue_log.display()
            ),
        );
        // sacct records any invocation and resolves only the terminal id (102).
        let sacct_log = tmpdir.path().join("sacct.argv");
        let sacct = write_fake_script(
            tmpdir.path(),
            "sacct",
            &format!(
                r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
job=""
prev=""
for arg in "$@"; do
  if [[ "$prev" == "-j" ]]; then job="$arg"; fi
  prev="$arg"
done
IFS=',' read -ra ids <<< "$job"
for id in "${{ids[@]}}"; do
  case "$id" in
    102) echo "102|COMPLETED|2026-01-01T00:00:00|2026-01-01T00:01:00|None" ;;
  esac
done
"#,
                sacct_log.display()
            ),
        );

        let options = SchedulerOptions {
            squeue_bin: squeue.to_string_lossy().to_string(),
            sacct_bin: sacct.to_string_lossy().to_string(),
        };
        let result = probe_scheduler_status_many(&["100", "101", "102", "103"], &options);
        assert_eq!(result["100"].0.state, "RUNNING");
        assert_eq!(result["100"].0.source, SchedulerSource::Squeue);
        assert_eq!(result["101"].0.state, "PENDING");
        assert_eq!(result["102"].0.state, "COMPLETED");
        assert_eq!(result["102"].0.source, SchedulerSource::Sacct);
        // 103 is absent from both probes -> shared "unavailable" status.
        assert_eq!(result["103"].0.state, "unknown");
        assert_eq!(result["103"].0.source, SchedulerSource::LocalOnly);

        // squeue ran exactly once with a comma-joined `-j` list of every id.
        let squeue_calls = fs::read_to_string(&squeue_log).expect("squeue log");
        assert_eq!(squeue_calls.lines().count(), 1);
        assert!(squeue_calls.contains("100,101,102,103"));
        // sacct ran exactly once, only for the ids squeue left unresolved
        // (the two live states are gated out).
        let sacct_calls = fs::read_to_string(&sacct_log).expect("sacct log");
        assert_eq!(sacct_calls.lines().count(), 1);
        assert!(sacct_calls.contains("102,103"));
        assert!(!sacct_calls.contains("-j 100"));
    }

    #[cfg(unix)]
    #[test]
    fn probe_scheduler_status_skips_sacct_for_live_squeue_state() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let squeue = write_fake_probe(tmpdir.path(), "squeue", "RUNNING|N/A|N/A");
        let sacct_log = tmpdir.path().join("sacct.argv");
        let sacct = write_fake_script(
            tmpdir.path(),
            "sacct",
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\necho 'RUNNING|2026-01-01T00:00:00|2026-01-01T00:01:00|None'\n",
                sacct_log.display()
            ),
        );
        let options = SchedulerOptions {
            squeue_bin: squeue.to_string_lossy().to_string(),
            sacct_bin: sacct.to_string_lossy().to_string(),
        };

        // State-only probe: squeue already reports RUNNING, so sacct is skipped.
        let status = probe_scheduler_status("100", &options);
        assert_eq!(status.state, "RUNNING");
        assert_eq!(status.source, SchedulerSource::Squeue);
        assert!(
            !sacct_log.exists(),
            "sacct must not run when squeue reports a live state for a state-only probe"
        );

        // The status/watch path keeps probing sacct so eligible-time diagnostics
        // survive for live jobs.
        let (with_diag, diagnostics) =
            probe_scheduler_status_with_queue_diagnostics("100", &options);
        assert_eq!(with_diag.state, "RUNNING");
        assert!(sacct_log.exists(), "status path must still probe sacct");
        assert_eq!(
            diagnostics.and_then(|queue| queue.eligible_time).as_deref(),
            Some("2026-01-01T00:00:00")
        );
    }

    #[cfg(unix)]
    #[test]
    fn scheduler_probe_parses_fake_squeue_and_sacct_diagnostics() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let squeue = write_fake_probe(
            tmpdir.path(),
            "squeue",
            "PENDING|Resources|2026-04-10T12:00:00",
        );
        let sacct = write_fake_probe(
            tmpdir.path(),
            "sacct",
            "PENDING|2026-04-10T11:55:00|2026-04-10T12:05:00|Priority",
        );

        let QueueProbeResult::Probe(Some(squeue_probe)) =
            probe_squeue_queue_diagnostics_result("12345", squeue.to_str().expect("squeue path"))
        else {
            panic!("expected squeue probe");
        };
        assert_eq!(squeue_probe.state.as_deref(), Some("PENDING"));
        assert_eq!(squeue_probe.pending_reason.as_deref(), Some("Resources"));
        assert_eq!(
            squeue_probe.start_time.as_deref(),
            Some("2026-04-10T12:00:00")
        );

        let QueueProbeResult::Probe(Some(sacct_probe)) =
            probe_sacct_queue_diagnostics_result("12345", sacct.to_str().expect("sacct path"))
        else {
            panic!("expected sacct probe");
        };
        assert_eq!(sacct_probe.state.as_deref(), Some("PENDING"));
        assert_eq!(sacct_probe.pending_reason.as_deref(), Some("Priority"));
        assert_eq!(
            sacct_probe.eligible_time.as_deref(),
            Some("2026-04-10T11:55:00")
        );

        let (status, diagnostics) = probe_scheduler_status_with_queue_diagnostics(
            "12345",
            &SchedulerOptions {
                squeue_bin: squeue.to_string_lossy().to_string(),
                sacct_bin: sacct.to_string_lossy().to_string(),
            },
        );
        assert_eq!(status.source, SchedulerSource::Squeue);
        assert_eq!(status.state, "PENDING");
        let diagnostics = diagnostics.expect("diagnostics");
        assert_eq!(diagnostics.pending_reason.as_deref(), Some("Resources"));
        assert_eq!(
            diagnostics.eligible_time.as_deref(),
            Some("2026-04-10T11:55:00")
        );
        assert_eq!(
            diagnostics.start_time.as_deref(),
            Some("2026-04-10T12:00:00")
        );
    }

    #[test]
    fn scancel_failure_classifies_only_absent_jobs_as_gone() {
        for detail in [
            "scancel: error: Kill job error on job id 42: Invalid job id specified",
            "scancel: error: Kill job error on job id 42: Job/step already completing or completed",
            "scancel: error: Job has already finished",
        ] {
            let failure = ScancelFailure {
                job_id: "42".into(),
                detail: detail.into(),
            };
            assert!(failure.job_already_gone(), "{detail}");
        }
        for detail in [
            "scancel: error: Kill job error on job id 42: Access/permission denied",
            "scancel: error: Unable to contact slurm controller (connect failure)",
            "Authentication failure",
            "",
        ] {
            let failure = ScancelFailure {
                job_id: "42".into(),
                detail: detail.into(),
            };
            assert!(!failure.job_already_gone(), "{detail:?}");
        }
        assert_eq!(
            ScancelFailure {
                job_id: "42".into(),
                detail: String::new(),
            }
            .to_string(),
            "scancel failed for job 42"
        );
    }

    #[test]
    fn sacct_cancel_attribution_survives_into_the_scheduler_status() {
        assert_eq!(
            attributed_state_field(" CANCELLED by 43 ").as_deref(),
            Some("CANCELLED by 43")
        );
        assert_eq!(attributed_state_field("CANCELLED+"), None);
        assert_eq!(attributed_state_field("COMPLETED"), None);

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let sacct = write_fake_probe(
            tmpdir.path(),
            "sacct",
            "CANCELLED by 43|Unknown|Unknown|None",
        );
        let QueueProbeResult::Probe(Some(sacct_probe)) =
            probe_sacct_queue_diagnostics_result("12345", sacct.to_str().expect("sacct path"))
        else {
            panic!("expected sacct probe");
        };
        assert_eq!(sacct_probe.state.as_deref(), Some("CANCELLED"));
        assert_eq!(
            sacct_probe.attributed_state.as_deref(),
            Some("CANCELLED by 43")
        );

        // sacct alone.
        let (status, _) = assemble_status_components(None, Some(&sacct_probe), &[]);
        assert_eq!(status.state, "CANCELLED");
        assert_eq!(status.attributed_state(), "CANCELLED by 43");

        // squeue still lists the job as CANCELLED (no attribution in `%T`);
        // sacct's attribution for the same state is kept.
        let squeue_probe = QueueDiagnosticsProbe {
            state: Some("CANCELLED".into()),
            ..QueueDiagnosticsProbe::default()
        };
        let (status, _) = assemble_status_components(Some(&squeue_probe), Some(&sacct_probe), &[]);
        assert_eq!(status.source, SchedulerSource::Squeue);
        assert_eq!(status.attributed_state(), "CANCELLED by 43");

        // A different state never borrows the attribution.
        let running = QueueDiagnosticsProbe {
            state: Some("RUNNING".into()),
            ..QueueDiagnosticsProbe::default()
        };
        let (status, _) = assemble_status_components(Some(&running), Some(&sacct_probe), &[]);
        assert_eq!(status.attributed_state(), "RUNNING");
        assert!(status.detail.is_none());
    }

    #[test]
    fn scheduler_helpers_cover_probe_and_service_status_paths() {
        let pending_scheduler = build_scheduler_status("PENDING".into(), SchedulerSource::Squeue);
        let squeue = QueueDiagnosticsProbe {
            state: Some("PENDING".into()),
            attributed_state: None,
            pending_reason: Some("Resources".into()),
            eligible_time: None,
            start_time: Some("2026-04-10T12:00:00".into()),
        };
        let sacct = QueueDiagnosticsProbe {
            state: Some("PENDING".into()),
            attributed_state: None,
            pending_reason: Some("Priority".into()),
            eligible_time: Some("2026-04-10T11:55:00".into()),
            start_time: None,
        };
        let diagnostics =
            build_status_queue_diagnostics(&pending_scheduler, Some(&squeue), Some(&sacct))
                .expect("pending diagnostics");
        assert_eq!(diagnostics.pending_reason.as_deref(), Some("Resources"));
        assert_eq!(
            diagnostics.eligible_time.as_deref(),
            Some("2026-04-10T11:55:00")
        );
        assert_eq!(
            diagnostics.start_time.as_deref(),
            Some("2026-04-10T12:00:00")
        );

        let running_scheduler = build_scheduler_status("RUNNING".into(), SchedulerSource::Squeue);
        let start_only = build_status_queue_diagnostics(
            &running_scheduler,
            Some(&QueueDiagnosticsProbe {
                state: Some("RUNNING".into()),
                attributed_state: None,
                pending_reason: Some("ignored".into()),
                eligible_time: None,
                start_time: Some("2026-04-10T12:01:00".into()),
            }),
            None,
        )
        .expect("start-only diagnostics");
        assert!(start_only.pending_reason.is_none());
        assert_eq!(
            start_only.start_time.as_deref(),
            Some("2026-04-10T12:01:00")
        );
        assert!(build_status_queue_diagnostics(&running_scheduler, None, None).is_none());

        assert!(scheduler_status_from_probe(None, SchedulerSource::Squeue).is_none());
        let sacct_status = scheduler_status_from_probe(
            Some(&QueueDiagnosticsProbe {
                state: Some("COMPLETED".into()),
                attributed_state: None,
                pending_reason: None,
                eligible_time: None,
                start_time: None,
            }),
            SchedulerSource::Sacct,
        )
        .expect("scheduler status");
        assert_eq!(sacct_status.state, "COMPLETED");
        assert_eq!(scheduler_source_label(sacct_status.source), "sacct");

        let mut ready = runtime_entry();
        ready.healthy = Some(true);
        assert_eq!(
            active_launcher_pid(&ready, SubmissionBackend::Slurm),
            Some(std::process::id())
        );
        assert_eq!(
            derive_service_status(&running_scheduler, Some(&ready), SubmissionBackend::Slurm),
            ServiceStatus::Ready
        );

        let mut starting = runtime_entry();
        starting.readiness_configured = Some(true);
        assert_eq!(
            derive_service_status(
                &running_scheduler,
                Some(&starting),
                SubmissionBackend::Slurm
            ),
            ServiceStatus::Starting
        );

        let running = runtime_entry();
        assert_eq!(
            derive_service_status(&running_scheduler, Some(&running), SubmissionBackend::Slurm),
            ServiceStatus::Running
        );

        let mut exited = runtime_entry();
        exited.launcher_pid = None;
        exited.last_exit_code = Some(0);
        assert_eq!(
            derive_service_status(&running_scheduler, Some(&exited), SubmissionBackend::Local),
            ServiceStatus::Exited
        );

        let mut failed = exited.clone();
        failed.last_exit_code = Some(1);
        assert_eq!(
            derive_service_status(&running_scheduler, Some(&failed), SubmissionBackend::Local),
            ServiceStatus::Failed
        );

        let terminal_failed = build_scheduler_status("FAILED".into(), SchedulerSource::LocalOnly);
        assert_eq!(
            derive_service_status(&terminal_failed, None, SubmissionBackend::Slurm),
            ServiceStatus::Failed
        );
        assert_eq!(
            derive_service_status(&running_scheduler, None, SubmissionBackend::Local),
            ServiceStatus::Starting
        );
        assert_eq!(
            derive_service_status(&running_scheduler, None, SubmissionBackend::Slurm),
            ServiceStatus::Unknown
        );

        // Stale Slurm launcher_pid on a terminal TIMEOUT/OOM allocation must
        // never stay "running"/"ready".
        let terminal_timeout = build_scheduler_status("TIMEOUT".into(), SchedulerSource::Sacct);
        assert_eq!(
            derive_service_status(&terminal_timeout, Some(&ready), SubmissionBackend::Slurm),
            ServiceStatus::Failed
        );
        assert_eq!(
            derive_service_status(&terminal_timeout, Some(&running), SubmissionBackend::Slurm),
            ServiceStatus::Failed
        );

        // Backoff between crash and relaunch reports "restarting".
        let mut restarting = runtime_entry();
        restarting.launcher_pid = None;
        restarting.backoff_until_unix = Some(9_999_999_999);
        assert_eq!(
            derive_service_status(
                &running_scheduler,
                Some(&restarting),
                SubmissionBackend::Slurm
            ),
            ServiceStatus::Restarting
        );
    }

    #[test]
    fn local_scheduler_status_covers_waiting_running_exit_and_pid_helpers() {
        let current_pid = std::process::id();
        assert!(pid_is_running(current_pid));
        assert!(!pid_is_running(u32::MAX));

        let waiting = build_local_scheduler_status(None);
        assert_eq!(waiting.state, "WAITING_FOR_LOCAL_RUNTIME");
        assert!(!waiting.terminal);

        let running_state = ServiceRuntimeStateFile {
            backend: Some(SubmissionBackend::Local),
            job_status: Some("running".into()),
            supervisor_pid: Some(current_pid),
            ..ServiceRuntimeStateFile::default()
        };
        let running = build_local_scheduler_status(Some(&running_state));
        assert_eq!(running.state, "RUNNING");
        assert!(!running.terminal);

        let cancelled_state = ServiceRuntimeStateFile {
            backend: Some(SubmissionBackend::Local),
            job_status: Some("cancelled".into()),
            ..ServiceRuntimeStateFile::default()
        };
        let cancelled = build_local_scheduler_status(Some(&cancelled_state));
        assert_eq!(cancelled.state, "CANCELLED");
        assert!(cancelled.terminal);

        let terminal_with_live_pid = ServiceRuntimeStateFile {
            backend: Some(SubmissionBackend::Local),
            job_status: Some("completed".into()),
            job_exit_code: Some(0),
            supervisor_pid: Some(current_pid),
            ..ServiceRuntimeStateFile::default()
        };
        let completed = build_local_scheduler_status(Some(&terminal_with_live_pid));
        assert_eq!(completed.state, "COMPLETED");
        assert!(completed.terminal);
        assert!(!completed.failed);

        let failed_by_exit = ServiceRuntimeStateFile {
            backend: Some(SubmissionBackend::Local),
            job_exit_code: Some(7),
            ..ServiceRuntimeStateFile::default()
        };
        let failed = build_local_scheduler_status(Some(&failed_by_exit));
        assert_eq!(failed.state, "FAILED");
        assert!(failed.failed);

        let pending_local = ServiceRuntimeStateFile {
            backend: Some(SubmissionBackend::Local),
            ..ServiceRuntimeStateFile::default()
        };
        let waiting_existing = build_local_scheduler_status(Some(&pending_local));
        assert_eq!(waiting_existing.state, "WAITING_FOR_LOCAL_RUNTIME");
        assert!(
            waiting_existing
                .detail
                .as_deref()
                .unwrap_or_default()
                .contains("local runtime state exists")
        );
    }

    #[test]
    fn normalize_scheduler_metadata_filters_sentinels() {
        assert_eq!(normalize_scheduler_metadata(""), None);
        assert_eq!(normalize_scheduler_metadata("   "), None);
        for sentinel in [
            "n/a", "N/A", "na", "NA", "none", "None", "NONE", "null", "NULL", "unknown", "Unknown",
            "invalid", "INVALID", "not_set", "NOT_SET", "not set", "Not Set",
        ] {
            assert_eq!(
                normalize_scheduler_metadata(sentinel),
                None,
                "expected sentinel {sentinel:?} to normalize to None",
            );
        }
        assert_eq!(
            normalize_scheduler_metadata("Resources"),
            Some("Resources".to_string())
        );
        assert_eq!(
            normalize_scheduler_metadata("  Priority  "),
            Some("Priority".to_string())
        );
        assert_eq!(
            normalize_scheduler_metadata("none-of-the-above"),
            Some("none-of-the-above".to_string())
        );
    }

    #[test]
    fn derive_service_duration_seconds_covers_all_branches() {
        assert_eq!(
            derive_service_duration_seconds(None, Some(50), 100, true),
            None
        );
        assert_eq!(
            derive_service_duration_seconds(Some(10), Some(50), 999, false),
            Some(40)
        );
        assert_eq!(
            derive_service_duration_seconds(Some(50), Some(10), 999, true),
            Some(0)
        );
        assert_eq!(
            derive_service_duration_seconds(Some(10), None, 100, true),
            Some(90)
        );
        assert_eq!(
            derive_service_duration_seconds(Some(200), None, 100, true),
            Some(0)
        );
        assert_eq!(
            derive_service_duration_seconds(Some(10), None, 100, false),
            None
        );
    }

    #[test]
    fn job_state_round_trips_every_variant() {
        let variants = [
            JobState::BootFail,
            JobState::Cancelled,
            JobState::Completed,
            JobState::Deadline,
            JobState::Failed,
            JobState::LaunchFailed,
            JobState::NodeFail,
            JobState::OutOfMemory,
            JobState::Preempted,
            JobState::ReconfigFail,
            JobState::Revoked,
            JobState::Timeout,
            JobState::Pending,
            JobState::Running,
            JobState::Configuring,
            JobState::Completing,
            JobState::Suspended,
            JobState::Requeued,
            JobState::RequeueHold,
            JobState::RequeueFed,
            JobState::ResvDelHold,
            JobState::Resizing,
            JobState::Signaling,
            JobState::SpecialExit,
            JobState::StageOut,
            JobState::Stopped,
            JobState::WaitingForScheduler,
            JobState::WaitingForAccounting,
            JobState::WaitingForLocalRuntime,
            JobState::Unknown,
            // Other must carry the uppercased form parse would produce.
            JobState::Other("CUSTOM_SITE_STATE".to_string()),
        ];
        for variant in variants {
            assert_eq!(
                JobState::parse(variant.as_str()),
                variant.clone(),
                "round-trip failed for {variant:?} (as_str {:?})",
                variant.as_str()
            );
        }
        // The `unknown` sentinel keeps its historic lowercase wire spelling.
        assert_eq!(JobState::Unknown.as_str(), "unknown");
    }

    #[test]
    fn job_state_parse_absorbs_normalize_and_preserves_unknown_states() {
        // Absorbs normalize_scheduler_state: first token, trailing '+', uppercase.
        assert_eq!(JobState::parse("running"), JobState::Running);
        assert_eq!(JobState::parse("RUNNING+"), JobState::Running);
        assert_eq!(JobState::parse("CANCELLED by 43"), JobState::Cancelled);
        assert_eq!(JobState::parse("suspended"), JobState::Suspended);
        assert_eq!(JobState::parse("OOM"), JobState::OutOfMemory);
        // Unmodeled states round-trip verbatim (uppercased), exactly as the old
        // normalize_scheduler_state produced them.
        assert_eq!(
            JobState::parse("custom_site_state"),
            JobState::Other("CUSTOM_SITE_STATE".to_string())
        );
        assert_eq!(
            JobState::parse("custom_site_state").as_str(),
            normalize_scheduler_state("custom_site_state")
        );
    }

    #[test]
    fn slurm_state_classifiers_agree_on_every_documented_state() {
        use crate::term::{SchedulerTone, classify_scheduler_state};
        use crate::terminal_state::diagnose_run;

        let documented_states = [
            "BOOT_FAIL",
            "CANCELLED",
            "CANCELLED by 1234",
            "CANCELLED+",
            "COMPLETED",
            "COMPLETING",
            "CONFIGURING",
            "DEADLINE",
            "FAILED",
            "LAUNCH_FAILED",
            "NODE_FAIL",
            "OOM",
            "OUT_OF_MEMORY",
            "PENDING",
            "PREEMPTED",
            "RECONFIG_FAIL",
            "REQUEUED",
            "REQUEUE_FED",
            "REQUEUE_HOLD",
            "RESIZING",
            "RESV_DEL_HOLD",
            "REVOKED",
            "RUNNING",
            "SIGNALING",
            "SPECIAL_EXIT",
            "STAGE_OUT",
            "STOPPED",
            "SUSPENDED",
            "TIMEOUT",
            // Internal sentinels and unknown states.
            "WAITING_FOR_SCHEDULER",
            "WAITING_FOR_ACCOUNTING",
            "WAITING_FOR_LOCAL_RUNTIME",
            "unknown",
            "STAGING",
        ];

        for state in documented_states {
            let parsed = JobState::parse(state);
            let tone = classify_scheduler_state(state);
            assert_eq!(
                parsed.scheduler_tone(),
                tone,
                "JobState::scheduler_tone and term::classify_scheduler_state disagreed for {state:?}"
            );
            assert_eq!(is_terminal_state(state), parsed.is_terminal());

            if tone == SchedulerTone::Failed {
                assert!(
                    parsed.is_terminal() && !parsed.is_success(),
                    "Failed tone must imply is_terminal() && !is_success() for {state:?}"
                );
            }
            if tone == SchedulerTone::Interrupted {
                assert!(
                    parsed.is_terminal() && !parsed.is_success(),
                    "Interrupted tone must imply is_terminal() && !is_success() for {state:?}"
                );
            }
            if tone == SchedulerTone::Waiting {
                assert!(
                    !parsed.is_terminal() && parsed.is_waiting(),
                    "Waiting tone must imply !is_terminal() && is_waiting() for {state:?}"
                );
            }
            if tone == SchedulerTone::Running {
                assert!(
                    !parsed.is_terminal() && parsed.is_live(),
                    "Running tone must imply !is_terminal() && is_live() for {state:?}"
                );
            }
            if parsed.is_terminal() {
                assert!(
                    parsed.is_success() || diagnose_run(state, None, None).is_some(),
                    "every terminal state must either be COMPLETED or have a diagnosis: {state:?}"
                );
            }
        }
    }

    #[test]
    fn job_state_terminal_and_live_agree_with_legacy_oracle() {
        // Oracle: the exact literal list of terminal Slurm states (plus OOM alias).
        fn legacy_is_terminal(state: &str) -> bool {
            matches!(
                state,
                "BOOT_FAIL"
                    | "CANCELLED"
                    | "COMPLETED"
                    | "DEADLINE"
                    | "FAILED"
                    | "LAUNCH_FAILED"
                    | "NODE_FAIL"
                    | "OOM"
                    | "OUT_OF_MEMORY"
                    | "PREEMPTED"
                    | "RECONFIG_FAIL"
                    | "REVOKED"
                    | "TIMEOUT"
            )
        }
        let all_states = [
            "BOOT_FAIL",
            "CANCELLED",
            "COMPLETED",
            "DEADLINE",
            "FAILED",
            "LAUNCH_FAILED",
            "NODE_FAIL",
            "OOM",
            "OUT_OF_MEMORY",
            "PREEMPTED",
            "RECONFIG_FAIL",
            "REVOKED",
            "TIMEOUT",
            "PENDING",
            "RUNNING",
            "CONFIGURING",
            "COMPLETING",
            "SUSPENDED",
            "REQUEUED",
            "REQUEUE_HOLD",
            "REQUEUE_FED",
            "RESV_DEL_HOLD",
            "RESIZING",
            "SIGNALING",
            "SPECIAL_EXIT",
            "STAGE_OUT",
            "STOPPED",
            "WAITING_FOR_SCHEDULER",
            "WAITING_FOR_ACCOUNTING",
            "WAITING_FOR_LOCAL_RUNTIME",
            "unknown",
        ];
        for state in all_states {
            let parsed = JobState::parse(state);
            assert_eq!(
                parsed.is_terminal(),
                legacy_is_terminal(state),
                "is_terminal disagreed with legacy oracle for {state}"
            );
            // The is_terminal_state wrapper must agree with the enum too.
            assert_eq!(is_terminal_state(state), parsed.is_terminal());
        }
        for state in [
            "PENDING",
            "RUNNING",
            "CONFIGURING",
            "COMPLETING",
            "SUSPENDED",
            "REQUEUED",
            "REQUEUE_HOLD",
            "REQUEUE_FED",
            "RESV_DEL_HOLD",
            "RESIZING",
            "SIGNALING",
            "SPECIAL_EXIT",
            "STAGE_OUT",
            "STOPPED",
        ] {
            assert!(JobState::parse(state).is_live(), "{state} should be live");
        }
        for state in ["COMPLETED", "FAILED", "WAITING_FOR_SCHEDULER", "unknown"] {
            assert!(
                !JobState::parse(state).is_live(),
                "{state} should not be live"
            );
        }
        assert!(JobState::parse("COMPLETED").is_success());
        assert!(!JobState::parse("FAILED").is_success());
    }

    #[cfg(unix)]
    #[test]
    fn watch_scheduler_probe_caches_eligible_time_and_skips_sacct_while_live() {
        let tmp = tempfile::tempdir().expect("tmp");
        let squeue_calls = tmp.path().join("squeue.calls");
        let sacct_calls = tmp.path().join("sacct.calls");
        let squeue_state = tmp.path().join("squeue.state");

        fs::write(&squeue_state, "RUNNING|None|2026-12-06T10:01:00\n").expect("state");
        let squeue = write_fake_script(
            tmp.path(),
            "squeue",
            &format!(
                "#!/bin/sh\necho call >> '{}'\ncat '{}'\n",
                squeue_calls.display(),
                squeue_state.display()
            ),
        );
        let sacct = write_fake_script(
            tmp.path(),
            "sacct",
            &format!(
                "#!/bin/sh\necho call >> '{}'\nif [ -s '{}' ]; then\n  echo 'RUNNING|2026-12-06T10:00:00|2026-12-06T10:01:00|None'\nelse\n  echo 'COMPLETED|2026-12-06T10:00:00|2026-12-06T10:01:00|None'\nfi\n",
                sacct_calls.display(),
                squeue_state.display()
            ),
        );

        let options = SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        };
        let mut probe = WatchSchedulerProbe::new();

        // First live tick probes sacct once to cache eligible_time.
        let (st1, diag1) = probe.probe("555", &options);
        assert_eq!(st1.state, "RUNNING");
        assert_eq!(st1.source, SchedulerSource::Squeue);
        assert_eq!(
            diag1.as_ref().and_then(|d| d.eligible_time.as_deref()),
            Some("2026-12-06T10:00:00")
        );

        // Subsequent live ticks skip sacct entirely and still surface cached eligible_time.
        for _ in 0..3 {
            let (st, diag) = probe.probe("555", &options);
            assert_eq!(st.state, "RUNNING");
            assert_eq!(
                diag.as_ref().and_then(|d| d.eligible_time.as_deref()),
                Some("2026-12-06T10:00:00")
            );
        }
        assert_eq!(
            fs::read_to_string(&squeue_calls)
                .expect("squeue calls")
                .lines()
                .count(),
            4
        );
        assert_eq!(
            fs::read_to_string(&sacct_calls)
                .expect("sacct calls")
                .lines()
                .count(),
            1,
            "sacct must be probed at most once while squeue keeps reporting a live job"
        );

        // Once squeue no longer lists the job, WatchSchedulerProbe consults sacct for final state.
        fs::write(&squeue_state, "").expect("clear squeue");
        let (final_st, _) = probe.probe("555", &options);
        assert_eq!(final_st.state, "COMPLETED");
        assert!(final_st.terminal);
        assert_eq!(final_st.source, SchedulerSource::Sacct);
        assert_eq!(
            fs::read_to_string(&sacct_calls)
                .expect("sacct calls")
                .lines()
                .count(),
            2
        );
    }

    #[cfg(unix)]
    #[test]
    fn array_sacct_probe_requests_job_id_format_and_populates_rerun_indices() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let sacct_argv = tmpdir.path().join("sacct.argv");
        let sacct = write_fake_script(
            tmpdir.path(),
            "sacct",
            &format!(
                r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
if [[ "$*" != *"--format=JobID,State,ExitCode,ElapsedRaw"* ]]; then
  echo "expected JobID format, got: $*" >&2
  exit 1
fi
printf '500_0|COMPLETED|0:0|60\n500_1|FAILED|1:0|45\n500_2|TIMEOUT|0:15|120\n'
"#,
                sacct_argv.display()
            ),
        );
        let squeue = write_fake_script(
            tmpdir.path(),
            "squeue",
            "#!/bin/bash\nprintf '500_3|RUNNING|00:00:30|node01\\n'\n",
        );
        let options = SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        };
        let mut record = sample_record_for_scheduler_tests(tmpdir.path(), "500");
        record.slurm_array = Some("0-3".to_string());

        let snapshot = build_array_status_snapshot(&record, None, &options).expect("array snap");
        assert!(snapshot.available);
        assert_eq!(snapshot.tasks.len(), 4);
        assert_eq!(
            snapshot.tasks.iter().map(|t| t.task_id).collect::<Vec<_>>(),
            vec![Some(0), Some(1), Some(2), Some(3)]
        );
        assert_eq!(snapshot.rerun_array.as_deref(), Some("1-2"));

        let filtered =
            build_array_status_snapshot(&record, Some("500_1"), &options).expect("filtered");
        assert_eq!(filtered.filtered_task_id, Some(1));
        assert_eq!(filtered.tasks.len(), 1);
        assert_eq!(filtered.tasks[0].state, "FAILED");
    }

    #[cfg(unix)]
    #[test]
    fn batched_scheduler_probes_aggregate_array_task_rows_under_parent_id() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let sacct_log = tmpdir.path().join("sacct.argv");
        let squeue = write_fake_script(
            tmpdir.path(),
            "squeue",
            r#"#!/bin/bash
printf '123_1|RUNNING|N/A|N/A\n'
printf '123_[2-4]|PENDING|Resources|2026-04-10T12:00:00\n'
printf '124_[0-3]|PENDING|Priority|2026-04-10T13:00:00\n'
"#,
        );
        let sacct = write_fake_script(
            tmpdir.path(),
            "sacct",
            &format!(
                r#"#!/bin/bash
printf '%s\n' "$*" >> '{}'
printf '125_0|COMPLETED|2026-04-10T10:00:00|2026-04-10T10:01:00|None\n'
printf '125_1|FAILED|2026-04-10T10:00:00|2026-04-10T10:02:00|None\n'
printf '126_0|COMPLETED|2026-04-10T10:00:00|2026-04-10T10:01:00|None\n'
printf '126_1|COMPLETED|2026-04-10T10:00:00|2026-04-10T10:01:00|None\n'
"#,
                sacct_log.display()
            ),
        );
        let options = SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        };

        let result = probe_scheduler_status_many(&["123", "124", "125", "126"], &options);
        assert_eq!(result["123"].0.state, "RUNNING");
        assert_eq!(result["123"].0.source, SchedulerSource::Squeue);
        assert_eq!(result["124"].0.state, "PENDING");
        assert_eq!(
            result["124"]
                .1
                .as_ref()
                .and_then(|d| d.pending_reason.as_deref()),
            Some("Priority")
        );
        assert_eq!(result["125"].0.state, "FAILED");
        assert!(result["125"].0.failed);
        assert_eq!(result["125"].0.source, SchedulerSource::Sacct);
        assert_eq!(result["126"].0.state, "COMPLETED");
        assert!(!result["126"].0.failed);
        assert_eq!(result["126"].0.source, SchedulerSource::Sacct);

        let sacct_calls = fs::read_to_string(&sacct_log).expect("sacct log");
        assert!(
            !sacct_calls.contains("123") && !sacct_calls.contains("124"),
            "live array parents resolved by squeue should skip sacct: {sacct_calls}"
        );
    }

    #[test]
    fn accounting_gap_grace_measured_from_first_miss_survives_long_poll_interval() {
        let unknown = SchedulerStatus {
            state: JobState::Unknown.as_str().to_string(),
            source: SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: Some("not found".to_string()),
        };
        let poll_grace = accounting_gap_grace_for_poll_interval(30);
        assert_eq!(poll_grace, 60);

        // First miss at t=1030 after 30s poll interval keeps WaitingForAccounting.
        let on_first_miss = reconcile_scheduler_status_with_accounting_grace(
            unknown.clone(),
            100,
            Some(1030),
            poll_grace,
            1030,
        );
        assert_eq!(on_first_miss.state, JobState::WaitingForAccounting.as_str());

        // Still within 2 * 30s grace at t=1085.
        let within_grace = reconcile_scheduler_status_with_accounting_grace(
            unknown.clone(),
            100,
            Some(1030),
            poll_grace,
            1085,
        );
        assert_eq!(within_grace.state, JobState::WaitingForAccounting.as_str());

        // Past grace at t=1091 -> falls back to unknown.
        let expired = reconcile_scheduler_status_with_accounting_grace(
            unknown,
            100,
            Some(1030),
            poll_grace,
            1091,
        );
        assert_eq!(expired.state, JobState::Unknown.as_str());
    }

    #[cfg(unix)]
    #[test]
    fn cancel_job_times_out_bounded_on_wedged_scancel() {
        let _guard = crate::test_support::env_lock().lock().expect("env lock");
        let prev = std::env::var_os("HPC_COMPOSE_SCHEDULER_COMMAND_TIMEOUT_MS");
        unsafe {
            std::env::set_var("HPC_COMPOSE_SCHEDULER_COMMAND_TIMEOUT_MS", "150");
        }
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let hung_scancel = write_fake_script(tmpdir.path(), "scancel", "#!/bin/sh\nsleep 10\n");
        let err = cancel_job("42", hung_scancel.to_str().expect("path"))
            .expect_err("hung scancel must time out");
        unsafe {
            match prev {
                Some(v) => std::env::set_var("HPC_COMPOSE_SCHEDULER_COMMAND_TIMEOUT_MS", v),
                None => std::env::remove_var("HPC_COMPOSE_SCHEDULER_COMMAND_TIMEOUT_MS"),
            }
        }
        assert!(
            format!("{err:#}").contains("timed out"),
            "expected timeout detail in error chain: {err:#}"
        );
    }

    fn sample_record_for_scheduler_tests(root: &Path, job_id: &str) -> SubmissionRecord {
        SubmissionRecord {
            schema_version: SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: job_id.to_string(),
            submitted_at: 1_700_000_000,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("hpc-compose.sbatch"),
            archived_script_path: None,
            script_sha256: None,
            cache_dir: root.join("cache"),
            runtime_root: None,
            batch_log: root.join("hpc-compose.out"),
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
            lineage: None,
            cluster_profile: None,
        }
    }

    #[cfg(unix)]
    #[test]
    fn withdraw_queued_job_classifies_outcomes_and_propagates_scancel_errors() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let ok_scancel = write_fake_script(tmpdir.path(), "scancel-ok", "#!/bin/sh\nexit 0\n");
        let denied_scancel = write_fake_script(
            tmpdir.path(),
            "scancel-denied",
            "#!/bin/sh\necho 'scancel: error: Access/permission denied' >&2\nexit 1\n",
        );
        let gone_scancel = write_fake_script(
            tmpdir.path(),
            "scancel-gone",
            "#!/bin/sh\necho 'scancel: error: Job/step already completing or completed' >&2\nexit 1\n",
        );
        let probe_opts = |name: &str, squeue_out: &str, sacct_out: &str| {
            let squeue = write_fake_script(
                tmpdir.path(),
                &format!("squeue-{name}"),
                &format!("#!/bin/sh\nprintf '%s\\n' '{squeue_out}'\n"),
            );
            let sacct = write_fake_script(
                tmpdir.path(),
                &format!("sacct-{name}"),
                &format!("#!/bin/sh\nprintf '%s\\n' '{sacct_out}'\n"),
            );
            SchedulerOptions {
                squeue_bin: squeue.display().to_string(),
                sacct_bin: sacct.display().to_string(),
            }
        };

        // Real permission failure must propagate even if the job is already RUNNING or CANCELLED.
        let running = probe_opts("running", "RUNNING|None|N/A", "");
        let err = withdraw_queued_job("42", denied_scancel.to_str().unwrap(), &running)
            .expect_err("permission error must not be swallowed");
        assert!(format!("{err:#}").contains("permission denied"), "{err:#}");

        let cancelled = probe_opts(
            "cancelled",
            "",
            "CANCELLED|2026-01-01T00:00:00|2026-01-01T00:01:00|None",
        );
        let err = withdraw_queued_job("42", denied_scancel.to_str().unwrap(), &cancelled)
            .expect_err("permission error must not be swallowed on CANCELLED");
        assert!(format!("{err:#}").contains("permission denied"), "{err:#}");

        // Slurm's "job already completing or completed" falls through to the probe.
        assert_eq!(
            withdraw_queued_job("42", gone_scancel.to_str().unwrap(), &running)
                .expect("job_already_gone falls through"),
            WithdrawOutcome::AlreadyStarted {
                state: "RUNNING".into()
            }
        );

        // Active non-queued states (`SUSPENDED`, `STAGE_OUT`) report AlreadyStarted, not Unconfirmed.
        for active in ["RUNNING", "SUSPENDED", "STAGE_OUT"] {
            let opts = probe_opts(active, &format!("{active}|None|N/A"), "");
            assert_eq!(
                withdraw_queued_job("42", ok_scancel.to_str().unwrap(), &opts).expect(active),
                WithdrawOutcome::AlreadyStarted {
                    state: active.into()
                }
            );
        }

        // Pre-start terminal failures (`DEADLINE`, `BOOT_FAIL`) report AlreadyEnded, not AlreadyStarted.
        let deadline = probe_opts(
            "deadline",
            "",
            "DEADLINE|2026-01-01T00:00:00|2026-01-01T00:01:00|None",
        );
        assert_eq!(
            withdraw_queued_job("42", ok_scancel.to_str().unwrap(), &deadline).expect("deadline"),
            WithdrawOutcome::AlreadyEnded {
                state: "DEADLINE".into()
            }
        );

        // Still PENDING after scancel accepted -> Unconfirmed.
        let pending = probe_opts("pending", "PENDING|Priority|N/A", "");
        assert_eq!(
            withdraw_queued_job("42", ok_scancel.to_str().unwrap(), &pending).expect("pending"),
            WithdrawOutcome::Unconfirmed
        );

        // CANCELLED -> Withdrawn.
        assert_eq!(
            withdraw_queued_job("42", ok_scancel.to_str().unwrap(), &cancelled).expect("cancelled"),
            WithdrawOutcome::Withdrawn
        );
    }

    #[test]
    fn ps_service_row_parsers_and_command_failure_detail_cover_all_branches() {
        let row: PsServiceRow = serde_json::from_value(serde_json::json!({
            "service_name": "app",
            "path": "app.log",
            "present": false,
            "updated_at": null,
            "updated_age_seconds": null,
            "status": "failed",
            "last_exit_code": 137,
            "stop_reason": "oom_killed",
            "failure_policy_mode": "restart",
            "finished_at": 1_700_000_050_u64
        }))
        .expect("row");
        assert_eq!(row.parsed_status(), Some(ServiceStatus::Failed));
        assert!(row.parsed_stop_reason().is_some());
        assert!(row.parsed_failure_policy_mode().is_some());

        assert_eq!(command_failure_detail(b"out", b" err \n"), "err");
        assert_eq!(
            command_failure_detail(b" stdout msg \n", b"   "),
            "stdout msg"
        );
        assert_eq!(
            command_failure_detail(b" ", b""),
            "command exited with non-zero status"
        );
        assert!(!pid_is_running(0));
        assert!(!pid_is_running(u32::MAX));
    }

    #[test]
    fn queue_wait_prober_reuses_cached_eligible_time_when_subsequent_probe_has_no_diagnostics() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let counter = tmpdir.path().join("squeue-count");
        let squeue = write_fake_script(
            tmpdir.path(),
            "squeue-flip",
            &format!(
                "#!/bin/sh\nif [ ! -f '{c}' ]; then\n  touch '{c}'\n  printf 'PENDING|Priority|2026-01-01T00:05:00\\n'\nelse\n  printf 'RUNNING|None|N/A\\n'\nfi\n",
                c = counter.display()
            ),
        );
        let sacct = write_fake_script(
            tmpdir.path(),
            "sacct-elig",
            "#!/bin/sh\nprintf 'PENDING|2026-01-01T00:01:00|Unknown|Priority\\n'\n",
        );
        let opts = SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        };
        let mut prober = WatchSchedulerProbe::new();
        let (s1, d1) = prober.probe("42", &opts);
        assert_eq!(s1.state, "PENDING");
        assert_eq!(
            d1.as_ref().and_then(|d| d.eligible_time.as_deref()),
            Some("2026-01-01T00:01:00")
        );
        // Second probe sees RUNNING with no diagnostics from squeue; cached eligible_time is injected.
        let (s2, d2) = prober.probe("42", &opts);
        assert_eq!(s2.state, "RUNNING");
        assert_eq!(
            d2.as_ref().and_then(|d| d.eligible_time.as_deref()),
            Some("2026-01-01T00:01:00")
        );
    }

    #[test]
    fn build_array_status_snapshot_and_array_probes_cover_reasons_filters_and_errors() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "").expect("compose");
        let mut record =
            super::super::record::tracked_record(&compose, "500", 1_700_000_000, "main");
        record.slurm_array = None;

        // 1. Both binaries missing -> available=false with unavailable reason.
        let missing_opts = SchedulerOptions {
            squeue_bin: tmpdir.path().join("no-squeue").display().to_string(),
            sacct_bin: tmpdir.path().join("no-sacct").display().to_string(),
        };
        let unavail = build_array_status_snapshot(&record, None, &missing_opts).expect("unavail");
        assert!(!unavail.available);
        assert!(
            unavail
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("array task status is not available"))
        );

        // 2. Empty stdout from both -> reason reflects missing slurm.array vs present slurm.array.
        let empty_bin = write_fake_script(tmpdir.path(), "empty-bin", "#!/bin/sh\nexit 0\n");
        let empty_opts = SchedulerOptions {
            squeue_bin: empty_bin.display().to_string(),
            sacct_bin: empty_bin.display().to_string(),
        };
        let empty_no_meta = build_array_status_snapshot(&record, None, &empty_opts).expect("empty");
        assert!(!empty_no_meta.available);
        assert!(
            empty_no_meta
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("does not include original slurm.array"))
        );
        record.slurm_array = Some("0-3".into());
        let empty_with_meta =
            build_array_status_snapshot(&record, None, &empty_opts).expect("empty meta");
        assert!(
            empty_with_meta
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("slurm.array=0-3"))
        );

        // 3. Rows observed when slurm_array is None + raw non-numeric task key + filtered_task_id.
        record.slurm_array = None;
        let sq_rows = write_fake_script(
            tmpdir.path(),
            "sq-rows",
            "#!/bin/sh\nprintf '500_0|RUNNING|00:10|None\\n500_1|PENDING|00:00|Priority\\n500_[2-3]|PENDING|00:00|Priority\\n'\n",
        );
        let sa_rows = write_fake_script(
            tmpdir.path(),
            "sa-rows",
            "#!/bin/sh\nprintf '500_0|FAILED|1:0|12\\n500_1|COMPLETED|0:0|8\\n'\n",
        );
        let rows_opts = SchedulerOptions {
            squeue_bin: sq_rows.display().to_string(),
            sacct_bin: sa_rows.display().to_string(),
        };
        let snap_all = build_array_status_snapshot(&record, None, &rows_opts).expect("snap all");
        assert!(snap_all.available);
        assert!(
            snap_all
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("rows are scheduler-observed"))
        );
        let snap_filtered =
            build_array_status_snapshot(&record, Some("500_1"), &rows_opts).expect("filtered");
        assert_eq!(snap_filtered.tasks.len(), 1);
        assert_eq!(snap_filtered.tasks[0].task_id, Some(1));

        // 4. Non-zero exit and malformed row errors for both squeue and sacct array probes.
        let fail_bin = write_fake_script(
            tmpdir.path(),
            "fail-bin",
            "#!/bin/sh\necho boom >&2\nexit 1\n",
        );
        let bad_row_bin = write_fake_script(
            tmpdir.path(),
            "bad-row",
            "#!/bin/sh\nprintf 'only|two\\n'\n",
        );
        assert!(
            probe_squeue_array_tasks("500", None, fail_bin.to_str().unwrap())
                .err()
                .expect("squeue fail")
                .to_string()
                .contains("squeue --array failed")
        );
        assert!(
            probe_squeue_array_tasks("500", None, bad_row_bin.to_str().unwrap())
                .err()
                .expect("squeue bad row")
                .to_string()
                .contains("failed to parse squeue --array row")
        );
        assert!(
            probe_sacct_array_tasks("500", None, fail_bin.to_str().unwrap(), None)
                .err()
                .expect("sacct fail")
                .to_string()
                .contains("sacct --array failed")
        );
        assert!(
            probe_sacct_array_tasks("500", None, bad_row_bin.to_str().unwrap(), None)
                .err()
                .expect("sacct bad row")
                .to_string()
                .contains("failed to parse sacct --array row")
        );
    }

    #[test]
    fn array_probe_merging_batch_errors_and_local_archive_scheduler_status_cover_edge_cases() {
        // array_probe_state_rank & merge_array_probes across all ranks and fallback directions.
        let mk_probe = |state: Option<&str>,
                        elig: Option<&str>,
                        start: Option<&str>,
                        reason: Option<&str>,
                        attr: Option<&str>| {
            QueueDiagnosticsProbe {
                state: state.map(str::to_string),
                attributed_state: attr.map(str::to_string),
                pending_reason: reason.map(str::to_string),
                eligible_time: elig.map(str::to_string),
                start_time: start.map(str::to_string),
            }
        };
        assert_eq!(
            array_probe_state_rank(&mk_probe(None, None, None, None, None)),
            0
        );
        assert_eq!(
            array_probe_state_rank(&mk_probe(Some("UNKNOWN"), None, None, None, None)),
            0
        );
        assert_eq!(
            array_probe_state_rank(&mk_probe(Some("COMPLETED"), None, None, None, None)),
            1
        );
        assert_eq!(
            array_probe_state_rank(&mk_probe(Some("FAILED"), None, None, None, None)),
            2
        );
        assert_eq!(
            array_probe_state_rank(&mk_probe(Some("PENDING"), None, None, None, None)),
            3
        );
        assert_eq!(
            array_probe_state_rank(&mk_probe(Some("COMPLETING"), None, None, None, None)),
            4
        );
        assert_eq!(
            array_probe_state_rank(&mk_probe(Some("RUNNING"), None, None, None, None)),
            5
        );

        // Higher-rank candidate inherits fallback eligible/start/reason from lower-rank current.
        let upgraded = merge_array_probes(
            mk_probe(
                Some("PENDING"),
                Some("E1"),
                Some("S1"),
                Some("Priority"),
                None,
            ),
            &mk_probe(Some("RUNNING"), None, None, None, None),
        );
        assert_eq!(upgraded.state.as_deref(), Some("RUNNING"));
        assert_eq!(upgraded.eligible_time.as_deref(), Some("E1"));
        assert_eq!(upgraded.start_time.as_deref(), Some("S1"));
        assert_eq!(upgraded.pending_reason.as_deref(), Some("Priority"));

        // Equal/lower-rank candidate fills missing fields + attributed_state when state matches.
        let filled = merge_array_probes(
            mk_probe(Some("CANCELLED"), None, None, None, None),
            &mk_probe(
                Some("CANCELLED"),
                Some("E2"),
                Some("S2"),
                Some("Admin"),
                Some("CANCELLED by 0"),
            ),
        );
        assert_eq!(filled.eligible_time.as_deref(), Some("E2"));
        assert_eq!(filled.start_time.as_deref(), Some("S2"));
        assert_eq!(filled.pending_reason.as_deref(), Some("Admin"));
        assert_eq!(filled.attributed_state.as_deref(), Some("CANCELLED by 0"));

        // build_status_queue_diagnostics falls back to sacct pending_reason only when sacct state is Pending.
        let pending_status = build_scheduler_status("PENDING".into(), SchedulerSource::Sacct);
        let sacct_pending = mk_probe(Some("PENDING"), None, None, Some("Resources"), None);
        let diag_p = build_status_queue_diagnostics(&pending_status, None, Some(&sacct_pending))
            .expect("pending diag");
        assert_eq!(diag_p.pending_reason.as_deref(), Some("Resources"));
        let sacct_running = mk_probe(Some("RUNNING"), None, None, Some("Ignored"), None);
        assert!(
            build_status_queue_diagnostics(&pending_status, None, Some(&sacct_running)).is_none()
        );

        // Batch probes: failing exit codes and blank job_id lines.
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let fail_bin = write_fake_script(tmpdir.path(), "batch-fail", "#!/bin/sh\nexit 1\n");
        let blank_id_bin = write_fake_script(
            tmpdir.path(),
            "batch-blank-id",
            "#!/bin/sh\nprintf '|RUNNING|None|N/A\\n'\n",
        );
        let (m1, u1) = probe_squeue_batch(&["1"], fail_bin.to_str().unwrap());
        assert!(m1.is_empty() && u1.is_none());
        let (m2, u2) = probe_squeue_batch(&["1"], blank_id_bin.to_str().unwrap());
        assert!(m2.is_empty() && u2.is_none());
        let (m3, u3) = probe_sacct_batch(&["1"], fail_bin.to_str().unwrap());
        assert!(m3.is_empty() && u3.is_none());
        let (m4, u4) = probe_sacct_batch(&["1"], blank_id_bin.to_str().unwrap());
        assert!(m4.is_empty() && u4.is_none());

        // Non-zero exit for single-job queue diagnostic probes.
        assert!(matches!(
            probe_squeue_queue_diagnostics_result("1", fail_bin.to_str().unwrap()),
            QueueProbeResult::Probe(None)
        ));
        assert!(matches!(
            probe_sacct_queue_diagnostics_result("1", fail_bin.to_str().unwrap()),
            QueueProbeResult::Probe(None)
        ));

        // build_local_scheduler_status & build_archive_scheduler_status exit_code & waiting branches.
        let mut rt = ServiceRuntimeStateFile {
            job_exit_code: Some(0),
            ..Default::default()
        };
        assert_eq!(build_local_scheduler_status(Some(&rt)).state, "COMPLETED");
        assert_eq!(build_archive_scheduler_status(Some(&rt)).state, "COMPLETED");
        rt.job_exit_code = Some(2);
        assert_eq!(build_local_scheduler_status(Some(&rt)).state, "FAILED");
        assert_eq!(build_archive_scheduler_status(Some(&rt)).state, "FAILED");
        rt.job_exit_code = None;
        rt.job_status = Some("running".into());
        let local_wait = build_local_scheduler_status(Some(&rt));
        assert_eq!(local_wait.state, JobState::WaitingForLocalRuntime.as_str());
        let arch_non_term = build_archive_scheduler_status(Some(&rt));
        assert_eq!(arch_non_term.state, "RUNNING");
        assert!(!arch_non_term.terminal);
        let arch_none = build_archive_scheduler_status(None);
        assert_eq!(arch_none.state, "unknown");
    }
}
