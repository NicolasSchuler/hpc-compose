//! Queue-wait polling, progressive backoff schedules, pending-reason
//! translation, and compact CLI duration parsing.

use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::job::model::{SchedulerSource, SubmissionRecord};
use crate::job::scheduler::{
    JobState, QueueDiagnostics, SchedulerOptions, SchedulerStatus, WatchSchedulerProbe,
    accounting_gap_grace_for_poll_interval, format_walltime_duration, is_transitional_local_only,
    reconcile_scheduler_status_with_accounting_grace,
};
use crate::time_util::unix_timestamp_now;

pub(super) const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Longest single sleep between interrupt checks, so Ctrl-C detaches promptly
/// even while the queue poll interval has backed off to 30 seconds.
const INTERRUPT_CHECK_SLICE: Duration = Duration::from_millis(200);

pub(crate) fn poll_interval() -> Duration {
    poll_interval_override().unwrap_or(DEFAULT_POLL_INTERVAL)
}

/// The internal test/debug poll override (`HPC_COMPOSE_INTERNAL_POLL_MS`).
fn poll_interval_override() -> Option<Duration> {
    std::env::var("HPC_COMPOSE_INTERNAL_POLL_MS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .map(|ms| Duration::from_millis(ms.clamp(10, 60_000)))
}

/// Explicit watch scheduler refresh override (`HPC_COMPOSE_WATCH_REFRESH_MS`),
/// matching the TUI watch refresh env override.
fn watch_scheduler_refresh_override() -> Option<Duration> {
    std::env::var("HPC_COMPOSE_WATCH_REFRESH_MS")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .map(|ms| Duration::from_millis(ms.clamp(100, 60_000)))
}

/// Progressive scheduler polling schedule for a running job in line-mode watch:
/// poll every 5 s for the first 10 minutes (matching TUI cadence), then back off
/// to 15 s until 30 minutes and 30 s thereafter so long jobs do not hammer
/// `squeue` on shared login nodes while local log tailing stays at ~1 s.
#[must_use]
pub fn watch_running_backoff_interval(running_for: Duration) -> Duration {
    match running_for.as_secs() {
        0..600 => Duration::from_secs(5),
        600..1800 => Duration::from_secs(15),
        _ => Duration::from_secs(30),
    }
}

/// Scheduler polling interval for line-mode watch, decoupled from local log
/// tailing so file reads stay responsive (~1 s) while Slurm RPCs stay bounded.
pub(super) fn line_watch_scheduler_poll_interval(
    status: Option<&SchedulerStatus>,
    state_elapsed: Duration,
) -> Duration {
    if let Some(explicit) = watch_scheduler_refresh_override() {
        return explicit;
    }
    if let Some(internal) = poll_interval_override() {
        return internal;
    }
    match status {
        None => DEFAULT_POLL_INTERVAL,
        Some(status)
            if status.source == SchedulerSource::LocalOnly
                && is_transitional_local_only(status) =>
        {
            DEFAULT_POLL_INTERVAL
        }
        Some(status) if JobState::parse(&status.state).is_queued() => {
            queue_backoff_interval(state_elapsed)
        }
        Some(_) => watch_running_backoff_interval(state_elapsed),
    }
}

/// Progressive queue polling schedule: poll every second for the first ten
/// seconds (most jobs either start immediately or not at all), then back off to
/// 5 s until two minutes, 15 s until ten minutes, and 30 s after that, so a
/// long queue wait does not hammer `squeue`/`sacct` on a shared login node.
#[must_use]
pub fn queue_backoff_interval(waited: Duration) -> Duration {
    match waited.as_secs() {
        0..10 => Duration::from_secs(1),
        10..120 => Duration::from_secs(5),
        120..600 => Duration::from_secs(15),
        _ => Duration::from_secs(30),
    }
}

/// The queue-wait poll interval, honoring the internal fast-poll override so
/// fake-scheduler tests are not slowed down by the production backoff.
fn queue_wait_poll_interval(waited: Duration) -> Duration {
    poll_interval_override().unwrap_or_else(|| queue_backoff_interval(waited))
}

/// Sleeps for `duration` in short slices, returning early once Ctrl-C was
/// pressed (see [`crate::interrupt`]).
pub(super) fn sleep_unless_interrupted(duration: Duration) {
    let deadline = Instant::now() + duration;
    loop {
        if crate::interrupt::is_interrupted() {
            return;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return;
        }
        thread::sleep(remaining.min(INTERRUPT_CHECK_SLICE));
    }
}

/// Plain-English explanation for a Slurm pending reason code, or `None` for
/// reasons without a curated explanation. Matching follows Slurm's reason
/// vocabulary: exact codes, plus the `QOSMax*`/`QOSGrp*`/`AssocMax*`/
/// `AssocGrp*` limit families and `ReqNodeNotAvail, UnavailableNodes:...`.
#[must_use]
pub fn translate_pending_reason(reason: &str) -> Option<&'static str> {
    let reason = reason.trim();
    let code = reason
        .split(|ch: char| ch == ',' || ch.is_whitespace())
        .next()
        .unwrap_or_default();
    let explanation = match code {
        "Priority" => "queued behind higher-priority jobs",
        "Resources" => "waiting for enough nodes or resources to free up",
        "ReqNodeNotAvail" => "requested nodes are unavailable (down, drained, or reserved)",
        "PartitionTimeLimit" => {
            "requested walltime exceeds the partition limit; lower slurm.time or pick another partition"
        }
        "PartitionDown" | "PartitionInactive" => {
            "the partition is down or inactive; the job starts once it is back"
        }
        "DependencyNeverSatisfied" => {
            "a job dependency can never be satisfied; cancel and resubmit"
        }
        "Dependency" => "waiting for a job dependency to finish",
        "BeginTime" => "waiting for its requested begin time",
        "JobHeldUser" => "held by the user; release it with `scontrol release <job-id>`",
        "JobHeldAdmin" => "held by an administrator",
        "Reservation" => "waiting for its advance reservation to start",
        "BadConstraints" => "no node can satisfy the requested constraints",
        code if code.starts_with("QOSMax") || code.starts_with("QOSGrp") => {
            "a QOS limit is reached; the job starts when usage drops below it"
        }
        code if code.starts_with("AssocMax") || code.starts_with("AssocGrp") => {
            "an account limit is reached; the job starts when usage drops below it"
        }
        _ => return None,
    };
    Some(explanation)
}

/// Formats queue diagnostics as indented human lines (`  pending reason: ...`,
/// `  eligible time: ...`, `  start time: ...`), adding the plain-English
/// pending-reason explanation and marking the start time as Slurm's estimate.
#[must_use]
pub fn queue_diagnostic_lines(diagnostics: Option<&QueueDiagnostics>) -> Vec<String> {
    let Some(diagnostics) = diagnostics else {
        return Vec::new();
    };
    let mut lines = Vec::new();
    if let Some(reason) = &diagnostics.pending_reason {
        match translate_pending_reason(reason) {
            Some(explanation) => lines.push(format!("  pending reason: {reason} ({explanation})")),
            None => lines.push(format!("  pending reason: {reason}")),
        }
    }
    if let Some(eligible_time) = &diagnostics.eligible_time {
        lines.push(format!("  eligible time: {eligible_time}"));
    }
    if let Some(start_time) = &diagnostics.start_time {
        lines.push(format!("  start time: {start_time} (estimated)"));
    }
    lines
}

/// Formats the one-time `--queue-warn-after` warning for a job that is still
/// pending, including queue diagnostics when Slurm reports them.
#[must_use]
pub fn pending_queue_warning_message(
    job_id: &str,
    waited_seconds: u64,
    diagnostics: Option<&QueueDiagnostics>,
) -> String {
    let mut detail = format!(
        "job {job_id} still PENDING after {}",
        format_walltime_duration(waited_seconds)
    );
    if let Some(diagnostics) = diagnostics {
        let mut parts = Vec::new();
        if let Some(reason) = &diagnostics.pending_reason {
            parts.push(format!("pending reason: {reason}"));
        }
        if let Some(eligible_time) = &diagnostics.eligible_time {
            parts.push(format!("eligible time: {eligible_time}"));
        }
        if let Some(start_time) = &diagnostics.start_time {
            parts.push(format!("start time: {start_time}"));
        }
        if !parts.is_empty() {
            detail.push_str("; ");
            detail.push_str(&parts.join("; "));
        }
    }
    detail
}

/// One queue poll as seen by a [`QueueWaitReporter`].
#[derive(Debug, Clone, Copy)]
pub struct QueueWaitUpdate<'a> {
    /// The tracked Slurm job id.
    pub job_id: &'a str,
    /// The reconciled scheduler status for this poll.
    pub status: &'a SchedulerStatus,
    /// Pending reason, eligible time, and estimated start time when available.
    pub diagnostics: Option<&'a QueueDiagnostics>,
    /// Time spent waiting since [`wait_for_job_start`] began.
    pub waited: Duration,
}

/// Observer for the queue wait between `sbatch` and job start. The job module
/// reports scheduler transitions; the binary renders them (spinner or plain
/// lines on stderr). All methods default to no-ops so quiet and JSON callers
/// can pass [`NoopQueueWaitReporter`].
pub trait QueueWaitReporter {
    /// The wait for `job_id` began.
    fn on_waiting(&self, _job_id: &str) {}
    /// The scheduler state (or the source reporting it) changed.
    fn on_state_change(&self, _update: &QueueWaitUpdate<'_>) {}
    /// The pending reason or estimated start time changed while the job stayed
    /// in the same state.
    fn on_reason_change(&self, _update: &QueueWaitUpdate<'_>) {}
    /// A poll completed without any state or reason change.
    fn on_tick(&self, _update: &QueueWaitUpdate<'_>) {}
    /// The job stayed pending past `--queue-warn-after`; `message` is the
    /// formatted one-time warning.
    fn on_pending_warning(&self, _message: &str) {}
    /// The wait ended: the job started, finished, or became untrackable.
    fn on_done(&self, _status: &SchedulerStatus) {}
}

/// A [`QueueWaitReporter`] that ignores every event (`--quiet`, `--format json`).
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopQueueWaitReporter;

impl QueueWaitReporter for NoopQueueWaitReporter {}

fn queue_wait_interrupted(record: &SubmissionRecord, state: Option<&str>) -> anyhow::Error {
    let state = state.unwrap_or("PENDING");
    crate::interrupt::InterruptedError::new(
        "queue wait",
        format!(
            "job {} is still {state} on the cluster; detaching does not cancel it",
            record.job_id
        ),
    )
    .into()
}

/// Polls scheduler state until a submitted Slurm job is ready for the normal watch view.
///
/// Every poll is reported to `reporter` (state transitions, pending-reason or
/// start-estimate changes, quiet ticks, and the one-time `--queue-warn-after`
/// warning); pass [`NoopQueueWaitReporter`] for `--quiet`/`--format json`.
/// Polling backs off progressively (see [`queue_backoff_interval`]). Returns as
/// soon as the job is RUNNING or already terminal; callers must check
/// [`SchedulerStatus::terminal`] before assuming the job started. A Ctrl-C
/// (while an interrupt guard is installed) stops the wait with an interrupted
/// error that states the job keeps its place in the queue.
pub fn wait_for_job_start(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    pending_warn_after_seconds: Option<u64>,
    reporter: &dyn QueueWaitReporter,
) -> Result<SchedulerStatus> {
    reporter.on_waiting(&record.job_id);
    let started = Instant::now();
    let mut last_state: Option<(String, SchedulerSource)> = None;
    let mut last_diagnostics: Option<QueueDiagnostics> = None;
    let mut was_visible = false;
    let mut first_accounting_miss_at: Option<u64> = None;
    let mut pending_warning_emitted = false;
    let mut scheduler_probe = WatchSchedulerProbe::new();

    loop {
        if crate::interrupt::is_interrupted() {
            return Err(queue_wait_interrupted(
                record,
                last_state.as_ref().map(|(state, _)| state.as_str()),
            ));
        }
        let (raw_status, queue_diagnostics) = scheduler_probe.probe(&record.job_id, options);
        let now = unix_timestamp_now();
        if raw_status.source != SchedulerSource::LocalOnly {
            was_visible = true;
            first_accounting_miss_at = None;
        } else if was_visible && first_accounting_miss_at.is_none() {
            first_accounting_miss_at = Some(now);
        }
        let grace_secs = accounting_gap_grace_for_poll_interval(
            queue_wait_poll_interval(started.elapsed()).as_secs(),
        );
        let status = reconcile_scheduler_status_with_accounting_grace(
            raw_status,
            record.submitted_at,
            first_accounting_miss_at,
            grace_secs,
            now,
        );
        let pending = JobState::parse(&status.state) == JobState::Pending;
        let update = QueueWaitUpdate {
            job_id: &record.job_id,
            status: &status,
            diagnostics: queue_diagnostics.as_ref(),
            waited: started.elapsed(),
        };
        let state_key = (status.state.clone(), status.source);
        if last_state.as_ref() != Some(&state_key) {
            reporter.on_state_change(&update);
            last_state = Some(state_key);
        } else if pending && queue_reason_changed(last_diagnostics.as_ref(), update.diagnostics) {
            reporter.on_reason_change(&update);
        } else {
            reporter.on_tick(&update);
        }
        last_diagnostics = queue_diagnostics.clone();

        if pending
            && !pending_warning_emitted
            && let Some(seconds) = pending_warn_after_seconds.filter(|seconds| *seconds > 0)
            && now.saturating_sub(record.submitted_at) >= seconds
        {
            reporter.on_pending_warning(&pending_queue_warning_message(
                &record.job_id,
                seconds,
                queue_diagnostics.as_ref(),
            ));
            pending_warning_emitted = true;
        }

        if JobState::parse(&status.state) == JobState::Running || status.terminal {
            reporter.on_done(&status);
            return Ok(status);
        }
        match status.source {
            SchedulerSource::LocalOnly if is_transitional_local_only(&status) => {
                sleep_unless_interrupted(poll_interval());
            }
            SchedulerSource::LocalOnly => {
                reporter.on_done(&status);
                return Ok(status);
            }
            _ => sleep_unless_interrupted(queue_wait_poll_interval(started.elapsed())),
        }
    }
}

/// True when the pending reason or Slurm's start estimate differs between two
/// consecutive polls.
pub(super) fn queue_reason_changed(
    previous: Option<&QueueDiagnostics>,
    current: Option<&QueueDiagnostics>,
) -> bool {
    let reason = |diagnostics: Option<&QueueDiagnostics>| {
        diagnostics.and_then(|diagnostics| diagnostics.pending_reason.clone())
    };
    let start = |diagnostics: Option<&QueueDiagnostics>| {
        diagnostics.and_then(|diagnostics| diagnostics.start_time.clone())
    };
    reason(previous) != reason(current) || start(previous) != start(current)
}

/// Parses a compact positive duration string (`30s`, `15m`, `1h30m`, or bare
/// seconds) while naming `flag_name` in validation errors.
pub fn parse_compact_duration_for_flag(raw: &str, flag_name: &str) -> Result<u64> {
    parse_compact_duration(raw, flag_name, false)?
        .ok_or_else(|| anyhow::anyhow!("{flag_name} must be greater than zero"))
}

/// Parses a compact duration string accepted by `logs --since`.
pub fn parse_log_since_duration(raw: &str) -> Result<u64> {
    parse_compact_duration_for_flag(raw, "--since")
}

/// Parses the compact duration accepted by `up --queue-warn-after`.
pub fn parse_queue_warn_after_duration(raw: &str) -> Result<Option<u64>> {
    parse_compact_duration(raw, "--queue-warn-after", true)
}

fn parse_compact_duration(raw: &str, flag_name: &str, allow_zero: bool) -> Result<Option<u64>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("{flag_name} must not be empty");
    }
    if let Ok(seconds) = trimmed.parse::<u64>() {
        if !allow_zero && seconds == 0 {
            bail!("{flag_name} must be greater than zero");
        }
        return Ok((seconds > 0).then_some(seconds));
    }

    let mut total = 0_u64;
    let mut digits = String::new();
    let mut consumed_unit = false;
    for ch in trimmed.chars() {
        if ch.is_ascii_digit() {
            digits.push(ch);
            continue;
        }
        if digits.is_empty() {
            bail!("unsupported {flag_name} duration '{trimmed}'");
        }
        let value = digits
            .parse::<u64>()
            .with_context(|| format!("unsupported {flag_name} duration '{trimmed}'"))?;
        if !allow_zero && value == 0 {
            bail!("{flag_name} duration segments must be greater than zero");
        }
        let multiplier = match ch {
            's' => 1,
            'm' => 60,
            'h' => 3_600,
            'd' => 86_400,
            _ => {
                bail!(
                    "unsupported {flag_name} duration unit '{ch}' in '{trimmed}'; use s, m, h, or d"
                )
            }
        };
        total = total.saturating_add(value.saturating_mul(multiplier));
        digits.clear();
        consumed_unit = true;
    }
    if !digits.is_empty() || !consumed_unit || (!allow_zero && total == 0) {
        let examples = if allow_zero {
            "30s, 15m, 1h30m, or 0"
        } else {
            "30s, 15m, or 1h30m"
        };
        bail!("unsupported {flag_name} duration '{trimmed}'; use values like {examples}");
    }
    Ok((total > 0).then_some(total))
}
