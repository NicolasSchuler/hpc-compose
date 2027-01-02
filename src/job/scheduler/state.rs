//! Scheduler state reconciliation, walltime progress calculations, service
//! lifecycle status derivation, and Slurm field normalization.

use std::fs;
use std::path::Path;

use crate::job::model::{
    JobState, SchedulerSource, SubmissionBackend, SubmissionRecord, normalize_scheduler_state,
};
use crate::job::runtime_state::{
    LifecycleStage, ServiceRuntimeStateEntry, ServiceRuntimeStateFile, ServiceStatus,
};
use crate::time_util::system_time_to_unix;

use super::{BatchLogStatus, QueueDiagnostics, SchedulerStatus, WalltimeProgress};

const INITIAL_SCHEDULER_LOOKUP_GRACE_SECONDS: u64 = 15;
pub(super) const ACCOUNTING_GAP_GRACE_SECONDS: u64 = 15;

pub(in crate::job) fn accounting_gap_grace_for_poll_interval(poll_interval_secs: u64) -> u64 {
    ACCOUNTING_GAP_GRACE_SECONDS.max(poll_interval_secs.saturating_mul(2))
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

pub(in crate::job) fn derive_service_duration_seconds(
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

pub(in crate::job) fn active_launcher_pid(
    state: &ServiceRuntimeStateEntry,
    backend: SubmissionBackend,
) -> Option<u32> {
    let pid = state.launcher_pid.filter(|pid| *pid > 0)?;
    if backend.is_local() {
        crate::process_probe::pid_is_running(pid).then_some(pid)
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

pub(in crate::job) fn derive_service_status_with_mode(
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

pub(in crate::job) fn build_scheduler_status(
    state: String,
    source: SchedulerSource,
) -> SchedulerStatus {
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
pub(in crate::job) fn reconcile_scheduler_status_with_accounting_grace(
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

pub(super) fn normalize_scheduler_state_field(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
        return None;
    }
    Some(normalize_scheduler_state(trimmed))
}

pub(super) fn normalize_scheduler_metadata(raw: &str) -> Option<String> {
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
pub(super) fn attributed_state_field(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let mut tokens = trimmed.split_whitespace();
    tokens.next()?;
    tokens
        .next()
        .is_some_and(|token| token.eq_ignore_ascii_case("by"))
        .then(|| trimmed.to_string())
}

/// Whether `raw` is `state` followed by Slurm's `by <who>` attribution.
pub(super) fn state_attribution_matches(raw: &str, state: &str) -> bool {
    let mut tokens = raw.split_whitespace();
    tokens
        .next()
        .is_some_and(|first| normalize_scheduler_state(first) == state.to_ascii_uppercase())
        && tokens
            .next()
            .is_some_and(|token| token.eq_ignore_ascii_case("by"))
}

pub(crate) fn is_terminal_state(state: &str) -> bool {
    JobState::parse(state).is_terminal()
}
