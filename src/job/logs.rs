use std::fs::{self, File};
use std::io::{self, IsTerminal, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use regex::Regex;
use unicode_width::UnicodeWidthStr;

use crate::term::StyleContext;
use crate::time_util::{system_time_to_unix, unix_timestamp_now};

use super::model::{SchedulerSource, SubmissionBackend, SubmissionRecord};
use super::observation::JobObservation;
use super::record::is_regular_file_within_boundary;
use super::runtime_state::{
    AssertionStatus, ServiceRuntimeStateEntry, ServiceStatus, load_runtime_state_bounded,
};
use super::scheduler::{
    JobState, QueueDiagnostics, SchedulerOptions, SchedulerStatus, WatchSchedulerProbe,
    accounting_gap_grace_for_poll_interval, derive_service_status_with_mode,
    format_walltime_duration, format_walltime_summary, is_transitional_local_only,
    reconcile_scheduler_status_with_accounting_grace, scheduler_source_label, walltime_progress,
    walltime_progress_percent,
};
use super::status::build_status_snapshot;

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(1);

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
fn line_watch_scheduler_poll_interval(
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
fn sleep_unless_interrupted(duration: Duration) {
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
#[allow(unused_variables)]
pub trait QueueWaitReporter {
    /// The wait for `job_id` began.
    fn on_waiting(&self, job_id: &str) {}
    /// The scheduler state (or the source reporting it) changed.
    fn on_state_change(&self, update: &QueueWaitUpdate<'_>) {}
    /// The pending reason or estimated start time changed while the job stayed
    /// in the same state.
    fn on_reason_change(&self, update: &QueueWaitUpdate<'_>) {}
    /// A poll completed without any state or reason change.
    fn on_tick(&self, update: &QueueWaitUpdate<'_>) {}
    /// The job stayed pending past `--queue-warn-after`; `message` is the
    /// formatted one-time warning.
    fn on_pending_warning(&self, message: &str) {}
    /// The wait ended: the job started, finished, or became untrackable.
    fn on_done(&self, status: &SchedulerStatus) {}
}

/// A [`QueueWaitReporter`] that ignores every event (`--quiet`, `--format json`).
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopQueueWaitReporter;

impl QueueWaitReporter for NoopQueueWaitReporter {}

/// Per-service log prefixes for streamed output. On a terminal every prefix is
/// padded to the widest selected service name so log bodies line up; piped or
/// redirected output keeps the compact `[name] line` form that scripts grep.
#[derive(Debug, Clone)]
struct LogPrefixer {
    style: StyleContext,
    width: usize,
    /// Every service of the job in its recorded order, so a service keeps its
    /// color when only some services are selected.
    services: Vec<String>,
}

impl LogPrefixer {
    fn for_stdout(record: &SubmissionRecord, selected: &[(String, PathBuf)]) -> Self {
        let width = if io::stdout().is_terminal() {
            selected
                .iter()
                .map(|(name, _)| name.width())
                .max()
                .unwrap_or(0)
        } else {
            0
        };
        Self {
            style: StyleContext::stdout(),
            width,
            services: record.service_logs.keys().cloned().collect(),
        }
    }

    fn prefix(&self, service: &str) -> String {
        let index = self.services.iter().position(|name| name == service);
        padded_service_prefix(&self.style, service, index, self.width)
    }
}

/// `[service]` (colored by its `index` in the job, or by its name when the
/// index is unknown) followed by enough spaces to align bodies when `width`
/// exceeds the service name's display width.
fn padded_service_prefix(
    style: &StyleContext,
    service: &str,
    index: Option<usize>,
    width: usize,
) -> String {
    let padding = width.saturating_sub(service.width());
    let prefix = match index {
        Some(index) => style.service_log_prefix_indexed(service, index),
        None => style.service_log_prefix(service),
    };
    format!("{prefix}{}", " ".repeat(padding))
}

/// A styled `scheduler state: STATE (source)` transition line for line-mode
/// watch output: the state keeps its semantic color and verdict glyph.
fn scheduler_state_line(style: &StyleContext, state: &str, source: SchedulerSource) -> String {
    let line = format!(
        "{} {} {}",
        style.muted("scheduler state:"),
        style.scheduler_state(state),
        style.muted(&format!("({})", scheduler_source_label(source)))
    );
    match style.scheduler_state_glyph(state) {
        Some(glyph) => format!("{glyph} {line}"),
        None => line,
    }
}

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

/// Final outcome returned by `watch_submission`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchOutcome {
    /// The job reached a successful terminal scheduler state.
    Completed(SchedulerStatus),
    /// The job reached a failed terminal scheduler state.
    Failed(SchedulerStatus),
    /// The tracker stopped with only local information available.
    Unknown(SchedulerStatus),
    /// The user detached from the watch UI before a terminal state.
    Interrupted(SchedulerStatus),
}

#[derive(Debug, Clone)]
pub(super) struct LogCursor {
    pub(super) service_name: String,
    pub(super) path: PathBuf,
    pub(super) offset: u64,
    pub(super) pending: Vec<u8>,
}

const MAX_PENDING_LOG_LINE_BYTES: usize = 64 * 1024;

/// Options for printing tracked service logs.
#[derive(Debug, Clone, Default)]
pub struct LogPrintOptions {
    /// Optional service to select from the tracked service log map.
    pub service: Option<String>,
    /// Number of trailing lines to print before follow mode begins.
    pub lines: usize,
    /// Continue printing appended log output until interrupted.
    pub follow: bool,
    /// Optional Rust regex pattern applied to raw log lines.
    pub grep: Option<String>,
    /// Optional coarse lower bound based on the log file modification time.
    pub since_seconds: Option<u64>,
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
fn queue_reason_changed(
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

/// Prints tracked service logs, optionally following them until interrupted.
pub fn print_logs(record: &SubmissionRecord, options: &LogPrintOptions) -> Result<()> {
    print_logs_with_archive_mode(record, options, false)
}

pub(crate) fn print_logs_with_archive_mode(
    record: &SubmissionRecord,
    options: &LogPrintOptions,
    archive_mode: bool,
) -> Result<()> {
    let grep = match options.grep.as_deref() {
        Some(pattern) => Some(
            Regex::new(pattern).with_context(|| format!("invalid --grep pattern '{pattern}'"))?,
        ),
        None => None,
    };
    let since_cutoff = options.since_seconds.map(|seconds| {
        let now = if archive_mode {
            JobObservation::for_status(record, true).observed_at
        } else {
            unix_timestamp_now()
        };
        now.saturating_sub(seconds)
    });
    let mut selected = selected_service_logs(record, options.service.as_deref())?;
    if archive_mode {
        let mut any_present = false;
        for (_, path) in &mut selected {
            if path
                .symlink_metadata()
                .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
            {
                continue;
            }
            if !is_regular_file_within_boundary(path, Some(&record.submit_dir)) {
                bail!(
                    "expected a regular log file within the archive: {}",
                    path.display()
                );
            }
            *path = path
                .canonicalize()
                .with_context(|| format!("failed to resolve archived log {}", path.display()))?;
            any_present = true;
        }
        if !any_present && !options.follow {
            let mut stdout = io::stdout();
            writeln!(
                stdout,
                "This archive has no service logs (publish-safe export omits them; re-export with `hpc-compose jobs export --include-logs`)."
            )
            .context("failed to write log output")?;
            stdout.flush().context("failed to flush log output")?;
            return Ok(());
        }
    }
    let prefixer = LogPrefixer::for_stdout(record, &selected);
    let mut stdout = io::stdout();
    let mut cursors = if !options.follow && selected.len() > 1 {
        emit_grouped_initial_tail_filtered(
            &selected,
            options.lines,
            grep.as_ref(),
            since_cutoff,
            &prefixer,
            &mut stdout,
        )?;
        Vec::new()
    } else {
        emit_initial_tail_filtered(
            &selected,
            options.lines,
            grep.as_ref(),
            since_cutoff,
            &prefixer,
            &mut stdout,
        )?
    };
    if !options.follow {
        stdout.flush().context("failed to flush log output")?;
        return Ok(());
    }

    loop {
        let emitted =
            drain_log_cursors_filtered(&mut cursors, grep.as_ref(), &prefixer, &mut stdout)?;
        stdout.flush().context("failed to flush log output")?;
        if crate::interrupt::is_interrupted() {
            return Ok(());
        }
        if !emitted {
            sleep_unless_interrupted(poll_interval());
        }
    }
}

/// Streams tracked logs and scheduler state changes until the job finishes.
///
/// Ctrl-C (while an interrupt guard is installed) detaches with
/// [`WatchOutcome::Interrupted`]; the job itself keeps running.
pub fn watch_submission(
    record: &SubmissionRecord,
    service: Option<&str>,
    options: &SchedulerOptions,
    lines: usize,
) -> Result<WatchOutcome> {
    watch_submission_with_notify(
        record,
        service,
        options,
        lines,
        crate::term::TerminalNotificationMode::Off,
        false,
    )
}

fn service_entry_is_failed(
    entry: &ServiceRuntimeStateEntry,
    scheduler: &SchedulerStatus,
    backend: SubmissionBackend,
) -> bool {
    if entry
        .assertions
        .as_ref()
        .is_some_and(|a| a.status == Some(AssertionStatus::Failed))
    {
        return true;
    }
    let status = derive_service_status_with_mode(scheduler, Some(entry), backend, false);
    if entry.stop_reason.is_some()
        || entry.completed_successfully == Some(true)
        || status.is_active()
    {
        return false;
    }
    status == ServiceStatus::Failed
        || entry.last_exit_code.is_some_and(|code| code != 0)
        || (entry.completed_successfully == Some(false)
            && status == ServiceStatus::Exited
            && entry.last_exit_code != Some(0))
}

fn runtime_state_notify_signals(
    record: &SubmissionRecord,
    scheduler: &SchedulerStatus,
) -> (bool, Option<String>) {
    let Ok(Some(state)) = super::runtime_state::try_load_runtime_state(record) else {
        return (false, None);
    };
    let has_probed = state
        .services
        .iter()
        .any(|s| s.readiness_configured == Some(true));
    let all_ready = has_probed
        && state
            .services
            .iter()
            .filter(|s| s.readiness_configured == Some(true))
            .all(|s| s.healthy == Some(true));
    let alert = state
        .services
        .iter()
        .find(|s| service_entry_is_failed(s, scheduler, record.backend))
        .map(|s| format!("service {} failed", s.service_name));
    (all_ready, alert)
}

/// Streams tracked logs and scheduler state changes until the job finishes,
/// optionally emitting sanitized OSC / BEL terminal notifications on transitions.
pub(crate) fn watch_submission_with_notify(
    record: &SubmissionRecord,
    service: Option<&str>,
    options: &SchedulerOptions,
    lines: usize,
    notify: crate::term::TerminalNotificationMode,
    assume_new_submission: bool,
) -> Result<WatchOutcome> {
    if record.backend == SubmissionBackend::Local {
        return watch_local_submission(
            record,
            service,
            options,
            lines,
            notify,
            assume_new_submission,
        );
    }

    let selected = selected_service_logs(record, service)?;
    let prefixer = LogPrefixer::for_stdout(record, &selected);
    let style = prefixer.style;
    let mut stdout = io::stdout();
    writeln!(stdout, "watching job {}...", record.job_id).ok();
    let mut cursors =
        emit_initial_tail_filtered(&selected, lines, None, None, &prefixer, &mut stdout)?;
    let mut last_state: Option<(String, SchedulerSource)> = None;
    let mut was_visible = false;
    let mut first_accounting_miss_at: Option<u64> = None;
    let mut last_progress_minute: Option<u64> = None;
    let mut last_queue_diagnostics = None;
    let mut notifier = if assume_new_submission {
        crate::term::JobTransitionNotifier::for_new_submission(notify, &record.job_id)
    } else {
        crate::term::JobTransitionNotifier::new(notify, &record.job_id)
    };
    // The most recent (always non-terminal) status, reported when Ctrl-C
    // arrives between polls so detaching never waits on another scheduler RPC.
    let mut last_status: Option<SchedulerStatus> = None;
    let mut scheduler_probe = WatchSchedulerProbe::new();
    let mut last_scheduler_probe: Option<Instant> = None;
    let mut current_state_since = Instant::now();
    let mut last_state_name: Option<String> = None;

    loop {
        let emitted_logs = drain_log_cursors_filtered(&mut cursors, None, &prefixer, &mut stdout)?;
        if emitted_logs {
            stdout.flush().ok();
        }
        if let Some(outcome) = detach_before_next_poll(&mut last_status) {
            stdout.flush().ok();
            return Ok(outcome);
        }
        let scheduler_interval =
            line_watch_scheduler_poll_interval(last_status.as_ref(), current_state_since.elapsed());
        if let Some(probed_at) = last_scheduler_probe {
            let elapsed = probed_at.elapsed();
            if elapsed < scheduler_interval {
                let remaining = scheduler_interval.saturating_sub(elapsed);
                sleep_unless_interrupted(poll_interval().min(remaining));
                continue;
            }
        }
        let (raw_status, queue_diagnostics) = scheduler_probe.probe(&record.job_id, options);
        last_scheduler_probe = Some(Instant::now());
        let now = unix_timestamp_now();
        if raw_status.source != SchedulerSource::LocalOnly {
            was_visible = true;
            first_accounting_miss_at = None;
        } else if was_visible && first_accounting_miss_at.is_none() {
            first_accounting_miss_at = Some(now);
        }
        let grace_secs = accounting_gap_grace_for_poll_interval(scheduler_interval.as_secs());
        let status = reconcile_scheduler_status_with_accounting_grace(
            raw_status,
            record.submitted_at,
            first_accounting_miss_at,
            grace_secs,
            now,
        );
        if last_state_name.as_deref() != Some(status.state.as_str()) {
            current_state_since = Instant::now();
            last_state_name = Some(status.state.clone());
        }
        if crate::interrupt::is_interrupted() && !status.terminal {
            stdout.flush().ok();
            return Ok(WatchOutcome::Interrupted(status));
        }
        let state_key = (status.state.clone(), status.source);
        let state_changed = last_state.as_ref() != Some(&state_key);
        if state_changed {
            writeln!(
                stdout,
                "{}",
                scheduler_state_line(&style, &status.state, status.source)
            )
            .ok();
            if let Some(detail) = &status.detail {
                writeln!(stdout, "{}", style.muted(&format!("note: {detail}"))).ok();
            }
            stdout.flush().ok();
            last_state = Some(state_key);
        }
        let (all_ready, alert) = if notify.is_enabled() {
            runtime_state_notify_signals(record, &status)
        } else {
            (false, None)
        };
        notifier.notify_on_change(
            &status.state,
            status.terminal,
            status.failed,
            all_ready,
            alert.as_deref(),
        );
        if queue_diagnostics != last_queue_diagnostics {
            write_queue_diagnostics(&mut stdout, queue_diagnostics.as_ref())?;
            stdout
                .flush()
                .context("failed to flush queue diagnostics")?;
            last_queue_diagnostics = queue_diagnostics.clone();
        }
        if let Some(progress) = walltime_progress(
            record,
            &status,
            queue_diagnostics.as_ref(),
            supervisor_job_start_for_walltime(record, &status),
            now,
        ) {
            let minute = progress.elapsed_seconds / 60;
            if state_changed || last_progress_minute != Some(minute) {
                writeln!(
                    stdout,
                    "walltime: {}% {}",
                    walltime_progress_percent(&progress),
                    format_walltime_summary(&progress)
                )
                .ok();
                stdout.flush().ok();
                last_progress_minute = Some(minute);
            }
        } else if state_changed {
            last_progress_minute = None;
        }

        match status.source {
            SchedulerSource::LocalOnly if is_transitional_local_only(&status) => {
                last_status = Some(status);
                sleep_unless_interrupted(poll_interval());
            }
            SchedulerSource::LocalOnly => return Ok(WatchOutcome::Unknown(status)),
            _ if status.terminal && status.failed => {
                let _ = drain_log_cursors_filtered(&mut cursors, None, &prefixer, &mut stdout)?;
                let _ = flush_pending_cursors_filtered(&mut cursors, None, &prefixer, &mut stdout)?;
                stdout.flush().ok();
                return Ok(WatchOutcome::Failed(status));
            }
            _ if status.terminal => {
                let _ = drain_log_cursors_filtered(&mut cursors, None, &prefixer, &mut stdout)?;
                let _ = flush_pending_cursors_filtered(&mut cursors, None, &prefixer, &mut stdout)?;
                stdout.flush().ok();
                return Ok(WatchOutcome::Completed(status));
            }
            _ => {
                last_status = Some(status);
                let next_scheduler = line_watch_scheduler_poll_interval(
                    last_status.as_ref(),
                    current_state_since.elapsed(),
                );
                sleep_unless_interrupted(poll_interval().min(next_scheduler));
            }
        }
    }
}

/// The supervisor's recorded job start for the line-mode walltime gauge, which
/// [`walltime_progress`] falls back to when the scheduler reports no start
/// time. `state.json` is read only when the gauge can be shown at all: for a
/// running job with a requested walltime.
fn supervisor_job_start_for_walltime(
    record: &SubmissionRecord,
    status: &SchedulerStatus,
) -> Option<u64> {
    if record.requested_walltime.is_none() || JobState::parse(&status.state) != JobState::Running {
        return None;
    }
    load_runtime_state_bounded(record, None).and_then(|state| state.job_started_at)
}

/// Ctrl-C check at the top of a line-mode watch iteration, after buffered logs
/// were drained: once interrupted, detach with the status from the previous
/// poll instead of probing the scheduler again. Before the first poll there is
/// no status yet, so the caller probes once and checks again afterwards.
fn detach_before_next_poll(last_status: &mut Option<SchedulerStatus>) -> Option<WatchOutcome> {
    if !crate::interrupt::is_interrupted() {
        return None;
    }
    last_status.take().map(WatchOutcome::Interrupted)
}

fn write_queue_diagnostics(
    writer: &mut impl Write,
    diagnostics: Option<&QueueDiagnostics>,
) -> Result<()> {
    for line in queue_diagnostic_lines(diagnostics) {
        writeln!(writer, "{line}").context("failed to write queue diagnostics")?;
    }
    Ok(())
}

fn watch_local_submission(
    record: &SubmissionRecord,
    service: Option<&str>,
    options: &SchedulerOptions,
    lines: usize,
    notify: crate::term::TerminalNotificationMode,
    assume_new_submission: bool,
) -> Result<WatchOutcome> {
    let selected = selected_service_logs(record, service)?;
    let prefixer = LogPrefixer::for_stdout(record, &selected);
    let style = prefixer.style;
    let mut stdout = io::stdout();
    writeln!(stdout, "watching job {}...", record.job_id).ok();
    let mut cursors =
        emit_initial_tail_filtered(&selected, lines, None, None, &prefixer, &mut stdout)?;
    let mut last_state: Option<String> = None;
    let mut last_progress_minute: Option<u64> = None;
    let mut last_status: Option<SchedulerStatus> = None;
    let mut notifier = if assume_new_submission {
        crate::term::JobTransitionNotifier::for_new_submission(notify, &record.job_id)
    } else {
        crate::term::JobTransitionNotifier::new(notify, &record.job_id)
    };

    loop {
        let _ = drain_log_cursors_filtered(&mut cursors, None, &prefixer, &mut stdout)?;
        if let Some(outcome) = detach_before_next_poll(&mut last_status) {
            stdout.flush().ok();
            return Ok(outcome);
        }
        let snapshot = build_status_snapshot(&record.compose_file, Some(&record.job_id), options)?;
        if crate::interrupt::is_interrupted() && !snapshot.scheduler.terminal {
            stdout.flush().ok();
            return Ok(WatchOutcome::Interrupted(snapshot.scheduler));
        }
        let state_changed = last_state.as_ref() != Some(&snapshot.scheduler.state);
        if state_changed {
            writeln!(
                stdout,
                "{}",
                scheduler_state_line(&style, &snapshot.scheduler.state, snapshot.scheduler.source)
            )
            .ok();
            if let Some(detail) = &snapshot.scheduler.detail {
                writeln!(stdout, "{}", style.muted(&format!("note: {detail}"))).ok();
            }
            stdout.flush().ok();
            last_state = Some(snapshot.scheduler.state.clone());
        }
        let all_ready = !snapshot.services.is_empty()
            && snapshot
                .services
                .iter()
                .any(|s| s.readiness_configured == Some(true))
            && snapshot
                .services
                .iter()
                .filter(|s| s.readiness_configured == Some(true))
                .all(|s| s.healthy == Some(true));
        let alert = snapshot
            .services
            .iter()
            .find(|s| s.is_failed())
            .map(|s| format!("service {} failed", s.service_name));
        notifier.notify_on_change(
            &snapshot.scheduler.state,
            snapshot.scheduler.terminal,
            snapshot.scheduler.failed,
            all_ready,
            alert.as_deref(),
        );
        if let Some(progress) = walltime_progress(
            &snapshot.record,
            &snapshot.scheduler,
            snapshot.queue_diagnostics.as_ref(),
            snapshot.job_started_at_unix,
            unix_timestamp_now(),
        ) {
            let minute = progress.elapsed_seconds / 60;
            if state_changed || last_progress_minute != Some(minute) {
                writeln!(
                    stdout,
                    "walltime: {}% {}",
                    walltime_progress_percent(&progress),
                    format_walltime_summary(&progress)
                )
                .ok();
                stdout.flush().ok();
                last_progress_minute = Some(minute);
            }
        } else if state_changed {
            last_progress_minute = None;
        }

        if snapshot.scheduler.terminal {
            let _ = drain_log_cursors_filtered(&mut cursors, None, &prefixer, &mut stdout)?;
            let _ = flush_pending_cursors_filtered(&mut cursors, None, &prefixer, &mut stdout)?;
            stdout.flush().ok();
            return Ok(if snapshot.scheduler.failed {
                WatchOutcome::Failed(snapshot.scheduler)
            } else {
                WatchOutcome::Completed(snapshot.scheduler)
            });
        }

        last_status = Some(snapshot.scheduler);
        sleep_unless_interrupted(poll_interval());
    }
}

/// Resolve the ordered service log paths selected for a tracked submission.
pub fn selected_service_logs(
    record: &SubmissionRecord,
    service: Option<&str>,
) -> Result<Vec<(String, PathBuf)>> {
    if let Some(service) = service {
        let path = record.service_logs.get(service).cloned().with_context(|| {
            let available: Vec<&str> = record.service_logs.keys().map(String::as_str).collect();
            crate::suggest::unknown_name_in(
                "service",
                service,
                &format!("tracked job {}", record.job_id),
                &available,
            )
        })?;
        return Ok(vec![(service.to_string(), path)]);
    }
    let mut selected = Vec::with_capacity(record.service_logs.len());
    for (name, path) in &record.service_logs {
        selected.push((name.clone(), path.clone()));
    }
    Ok(selected)
}

#[cfg(test)]
fn emit_initial_tail(
    selected: &[(String, PathBuf)],
    lines: usize,
    writer: &mut impl Write,
) -> Result<()> {
    let prefixer = LogPrefixer {
        style: StyleContext::plain(),
        width: 0,
        services: Vec::new(),
    };
    let _ = emit_initial_tail_filtered(selected, lines, None, None, &prefixer, writer)?;
    Ok(())
}

/// Emits non-following multi-service logs grouped into one clean section per
/// service (`── <service> (<N> lines) ──`) so chatty and quiet services are not
/// interleaved by arbitrary line index (`CLI-16`).
fn emit_grouped_initial_tail_filtered(
    selected: &[(String, PathBuf)],
    lines: usize,
    grep: Option<&Regex>,
    since_cutoff: Option<u64>,
    prefixer: &LogPrefixer,
    writer: &mut impl Write,
) -> Result<()> {
    let tailed = selected
        .iter()
        .map(|(service, path)| {
            let lines = if log_file_is_recent_enough(path, since_cutoff) {
                tail_lines(path, lines)?
                    .into_iter()
                    .filter(|line| grep.is_none_or(|grep| grep.is_match(line)))
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            Ok((service.clone(), lines))
        })
        .collect::<Result<Vec<_>>>()?;
    let rule = if prefixer.style.unicode() {
        "──"
    } else {
        "--"
    };
    let mut emitted_section = false;
    for (service, svc_lines) in &tailed {
        if svc_lines.is_empty() {
            continue;
        }
        if emitted_section {
            writeln!(writer).context("failed to write log output")?;
        }
        emitted_section = true;
        let noun = if svc_lines.len() == 1 {
            "line"
        } else {
            "lines"
        };
        let header = format!("{rule} {service} ({} {noun}) {rule}", svc_lines.len());
        writeln!(writer, "{}", prefixer.style.heading(&header))
            .context("failed to write log output")?;
        for line in svc_lines {
            writeln!(writer, "{line}").context("failed to write log output")?;
        }
    }
    Ok(())
}

fn emit_initial_tail_filtered(
    selected: &[(String, PathBuf)],
    lines: usize,
    grep: Option<&Regex>,
    since_cutoff: Option<u64>,
    prefixer: &LogPrefixer,
    writer: &mut impl Write,
) -> Result<Vec<LogCursor>> {
    let mut tailed = Vec::with_capacity(selected.len());
    let mut cursors = Vec::with_capacity(selected.len());
    for (service, path) in selected {
        let (svc_lines, end_offset) = if log_file_is_recent_enough(path, since_cutoff) {
            let (raw_lines, end_offset) = tail_lines_with_end_offset(path, lines)?;
            let filtered = raw_lines
                .into_iter()
                .filter(|line| grep.is_none_or(|grep| grep.is_match(line)))
                .collect::<Vec<_>>();
            (filtered, end_offset)
        } else {
            let offset = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            (Vec::new(), offset)
        };
        tailed.push((service.clone(), svc_lines));
        cursors.push(LogCursor {
            service_name: service.clone(),
            path: path.clone(),
            offset: end_offset,
            pending: Vec::new(),
        });
    }
    let max_len = tailed
        .iter()
        .map(|(_, lines)| lines.len())
        .max()
        .unwrap_or(0);
    for index in 0..max_len {
        for (service, lines) in &tailed {
            if let Some(line) = lines.get(index) {
                writeln!(writer, "{} {line}", prefixer.prefix(service))
                    .context("failed to write log output")?;
            }
        }
    }
    Ok(cursors)
}

fn log_file_is_recent_enough(path: &Path, since_cutoff: Option<u64>) -> bool {
    let Some(since_cutoff) = since_cutoff else {
        return true;
    };
    fs::metadata(path)
        .ok()
        .and_then(|metadata| metadata.modified().ok())
        .and_then(system_time_to_unix)
        .is_some_and(|updated_at| updated_at >= since_cutoff)
}

#[cfg(test)]
fn build_cursors(selected: &[(String, PathBuf)]) -> Vec<LogCursor> {
    let mut cursors = Vec::with_capacity(selected.len());
    for (service_name, path) in selected {
        let offset = match fs::metadata(path) {
            Ok(meta) => meta.len(),
            Err(_) => 0,
        };
        cursors.push(LogCursor {
            service_name: service_name.clone(),
            path: path.clone(),
            offset,
            pending: Vec::new(),
        });
    }
    cursors
}

#[cfg(test)]
fn drain_log_cursors(cursors: &mut [LogCursor], writer: &mut impl Write) -> Result<bool> {
    let prefixer = LogPrefixer {
        style: StyleContext::plain(),
        width: 0,
        services: Vec::new(),
    };
    drain_log_cursors_filtered(cursors, None, &prefixer, writer)
}

fn drain_log_cursors_filtered(
    cursors: &mut [LogCursor],
    grep: Option<&Regex>,
    prefixer: &LogPrefixer,
    writer: &mut impl Write,
) -> Result<bool> {
    let mut emitted = false;
    for cursor in cursors {
        for line in read_new_lines(cursor)? {
            if grep.is_some_and(|grep| !grep.is_match(&line)) {
                continue;
            }
            writeln!(writer, "{} {line}", prefixer.prefix(&cursor.service_name))
                .context("failed to write log output")?;
            emitted = true;
        }
    }
    Ok(emitted)
}

fn flush_pending_cursor_line(cursor: &mut LogCursor) -> Option<String> {
    let mut pending = std::mem::take(&mut cursor.pending);
    while pending.last() == Some(&b'\r') {
        pending.pop();
    }
    (!pending.is_empty()).then(|| String::from_utf8_lossy(&pending).into_owned())
}

fn flush_pending_cursors_filtered(
    cursors: &mut [LogCursor],
    grep: Option<&Regex>,
    prefixer: &LogPrefixer,
    writer: &mut impl Write,
) -> Result<bool> {
    let mut emitted = false;
    for cursor in cursors {
        if let Some(line) = flush_pending_cursor_line(cursor) {
            if grep.is_some_and(|grep| !grep.is_match(&line)) {
                continue;
            }
            writeln!(writer, "{} {line}", prefixer.prefix(&cursor.service_name))
                .context("failed to write log output")?;
            emitted = true;
        }
    }
    Ok(emitted)
}

/// Finds a byte index `<= max_len` that does not split a trailing multi-byte
/// UTF-8 codepoint (walking back at most 3 bytes for an incomplete UTF-8 lead
/// sequence).
fn utf8_safe_split_point(bytes: &[u8], max_len: usize) -> usize {
    let limit = max_len.min(bytes.len());
    if limit == 0 {
        return 0;
    }
    let inspect_start = limit.saturating_sub(4);
    match std::str::from_utf8(&bytes[inspect_start..limit]) {
        Ok(_) => limit,
        Err(err) => {
            if err.error_len().is_none() {
                let split = inspect_start + err.valid_up_to();
                if split > 0 { split } else { limit }
            } else {
                limit
            }
        }
    }
}

pub(crate) fn read_new_lines(cursor: &mut LogCursor) -> Result<Vec<String>> {
    let Ok(mut file) = File::open(&cursor.path) else {
        return Ok(Vec::new());
    };
    let len = file
        .metadata()
        .context(format!(
            "failed to read metadata for {}",
            cursor.path.display()
        ))?
        .len();
    if cursor.offset > len {
        cursor.offset = 0;
        cursor.pending.clear();
    }
    if cursor.offset == len {
        return Ok(Vec::new());
    }

    file.seek(SeekFrom::Start(cursor.offset))
        .context(format!("failed to seek {}", cursor.path.display()))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .context(format!("failed to read {}", cursor.path.display()))?;
    cursor.offset = cursor.offset.saturating_add(bytes.len() as u64);

    let mut combined = std::mem::take(&mut cursor.pending);
    combined.extend_from_slice(&bytes);
    let mut lines = Vec::new();

    if combined.is_empty() {
        return Ok(lines);
    }

    let mut line_start = 0usize;
    let mut idx = 0usize;
    while idx < combined.len() {
        match combined[idx] {
            b'\n' => {
                let line_end = if idx > line_start && combined[idx - 1] == b'\r' {
                    idx - 1
                } else {
                    idx
                };
                lines.push(String::from_utf8_lossy(&combined[line_start..line_end]).into_owned());
                line_start = idx + 1;
                idx += 1;
            }
            b'\r' => {
                if idx + 1 < combined.len() {
                    if combined[idx + 1] == b'\n' {
                        // Let the `\n` branch emit this `\r\n` line cleanly.
                        idx += 1;
                    } else {
                        // Standalone `\r` progress update followed by more bytes.
                        lines
                            .push(String::from_utf8_lossy(&combined[line_start..idx]).into_owned());
                        line_start = idx + 1;
                        idx += 1;
                    }
                } else {
                    // Trailing `\r` at buffer end may be the start of `\r\n`
                    // split across polls; retain it in `cursor.pending`.
                    break;
                }
            }
            _ => idx += 1,
        }
    }

    let mut remaining = &combined[line_start..];
    while remaining.len() > MAX_PENDING_LOG_LINE_BYTES {
        let split = utf8_safe_split_point(remaining, MAX_PENDING_LOG_LINE_BYTES);
        let chunk = remaining[..split]
            .strip_suffix(b"\r")
            .unwrap_or(&remaining[..split]);
        lines.push(String::from_utf8_lossy(chunk).into_owned());
        remaining = &remaining[split..];
    }
    cursor.pending = remaining.to_vec();

    Ok(lines)
}

pub(crate) fn tail_lines(path: &Path, lines: usize) -> Result<Vec<String>> {
    tail_lines_with_end_offset(path, lines).map(|(collected, _)| collected)
}

fn tail_lines_with_end_offset(path: &Path, lines: usize) -> Result<(Vec<String>, u64)> {
    if fs::metadata(path).is_ok_and(|meta| !meta.is_file()) {
        bail!("expected a regular log file: {}", path.display());
    }
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), 0)),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to open {}", path.display()));
        }
    };
    let file_len = file
        .metadata()
        .with_context(|| format!("failed to read metadata for {}", path.display()))?
        .len();
    if lines == 0 || file_len == 0 {
        return Ok((Vec::new(), file_len));
    }

    const TAIL_CHUNK_SIZE: u64 = 16 * 1024;
    let mut position = file_len;
    let mut newline_count = 0usize;
    let mut chunks = Vec::new();
    while position > 0 && newline_count <= lines {
        let read_len = position.min(TAIL_CHUNK_SIZE) as usize;
        position -= read_len as u64;
        let mut chunk = vec![0_u8; read_len];
        file.seek(SeekFrom::Start(position))
            .with_context(|| format!("failed to seek {}", path.display()))?;
        file.read_exact(&mut chunk)
            .with_context(|| format!("failed to read {}", path.display()))?;
        newline_count += chunk.iter().filter(|byte| **byte == b'\n').count();
        chunks.push(chunk);
    }

    let total_len = chunks.iter().map(Vec::len).sum();
    let mut bytes = Vec::with_capacity(total_len);
    for chunk in chunks.iter().rev() {
        bytes.extend_from_slice(chunk);
    }
    let raw = String::from_utf8_lossy(&bytes);
    let mut collected = raw.lines().map(|line| line.to_string()).collect::<Vec<_>>();
    if collected.len() > lines {
        collected.drain(0..(collected.len() - lines));
    }
    Ok((collected, file_len))
}

/// Parses a compact positive duration string (`30s`, `15m`, `1h30m`, or bare
/// seconds) while naming `flag_name` in validation errors.
/// Parses a compact duration string (e.g. `30s`, `5m`, `1h`) for a named CLI flag.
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

#[cfg(test)]
mod tests {
    use super::super::record::{
        build_submission_record_with_backend, state_path_for_record, write_submission_record,
    };
    use super::*;

    #[test]
    fn log_helpers_cover_selection_cursors_and_local_watch() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        let local_image = tmpdir.path().join("local.sqsh");
        fs::write(&local_image, "sqsh").expect("local image");
        fs::write(
            &compose,
            format!(
                "name: demo\nservices:\n  api:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
                local_image.display(),
                tmpdir.path().join("cache").display()
            ),
        )
        .expect("compose");
        let runtime_plan =
            crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
        let script_path = tmpdir.path().join("job.local.sh");
        let record = build_submission_record_with_backend(
            &compose,
            tmpdir.path(),
            &script_path,
            &runtime_plan,
            "local-logs-123",
            SubmissionBackend::Local,
        )
        .expect("record");
        write_submission_record(&record).expect("write record");

        let api_log = record.service_logs.get("api").expect("api log");
        if let Some(parent) = api_log.parent() {
            fs::create_dir_all(parent).expect("log dir");
        }
        fs::write(api_log, "boot\nready\npartial").expect("api log");

        let selected = selected_service_logs(&record, Some("api")).expect("selected");
        assert_eq!(selected.len(), 1);
        assert!(
            selected_service_logs(&record, Some("missing"))
                .expect_err("missing service")
                .to_string()
                .contains("service 'missing' not found in tracked job")
        );

        let mut rendered = Vec::new();
        emit_initial_tail(&selected, 2, &mut rendered).expect("emit initial");
        let rendered = String::from_utf8(rendered).expect("utf8");
        assert!(rendered.contains("api") && rendered.contains("ready"));

        let mut cursors = build_cursors(&selected);
        fs::write(api_log, "boot\nready\npartial\nnext\n").expect("append api log");
        let mut followed = Vec::new();
        assert!(drain_log_cursors(&mut cursors, &mut followed).expect("drain"));
        let followed = String::from_utf8(followed).expect("utf8");
        assert!(followed.contains("api") && followed.contains("next"));

        let state_path = state_path_for_record(&record);
        if let Some(parent) = state_path.parent() {
            fs::create_dir_all(parent).expect("state dir");
        }
        fs::write(
            &state_path,
            serde_json::to_vec_pretty(&serde_json::json!({
                "backend": SubmissionBackend::Local,
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "supervisor_pid": serde_json::Value::Null,
                "services": [],
            }))
            .expect("state json"),
        )
        .expect("write state");

        let outcome = watch_submission(
            &record,
            Some("api"),
            &SchedulerOptions {
                squeue_bin: "/definitely/missing-squeue".into(),
                sacct_bin: "/definitely/missing-sacct".into(),
            },
            1,
        )
        .expect("watch local");
        assert!(matches!(outcome, WatchOutcome::Completed(_)));
    }

    #[test]
    fn tail_lines_handles_missing_zero_and_short_logs() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let missing = tmpdir.path().join("missing.log");
        assert!(tail_lines(&missing, 10).expect("missing log").is_empty());

        let log = tmpdir.path().join("app.log");
        fs::write(&log, "one\ntwo\n").expect("log");
        assert!(tail_lines(&log, 0).expect("zero lines").is_empty());
        assert_eq!(
            tail_lines(&log, 10).expect("short log"),
            vec!["one".to_string(), "two".to_string()]
        );
        assert_eq!(
            tail_lines(&log, 1).expect("last line"),
            vec!["two".to_string()]
        );
    }

    #[test]
    fn tail_lines_reads_only_needed_suffix_and_decodes_lossily() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let log = tmpdir.path().join("large.log");
        let mut bytes = Vec::new();
        for index in 0..5_000 {
            bytes.extend_from_slice(format!("line-{index}\n").as_bytes());
        }
        bytes.extend_from_slice(b"bad-\xff\nlast\n");
        fs::write(&log, bytes).expect("large log");

        let tailed = tail_lines(&log, 2).expect("tail large log");

        assert_eq!(tailed, vec!["bad-\u{fffd}".to_string(), "last".to_string()]);
    }

    #[test]
    fn tail_lines_preserves_shared_edge_matrix() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let log = tmpdir.path().join("edge.log");

        fs::write(&log, []).expect("empty log");
        assert_eq!(
            tail_lines(&log, 3).expect("empty tail"),
            Vec::<String>::new()
        );

        fs::write(&log, "alpha\nβeta\n終").expect("log without trailing newline");
        assert_eq!(
            tail_lines(&log, 4).expect("fewer lines than limit"),
            vec!["alpha", "βeta", "終"]
        );
        assert_eq!(
            tail_lines(&log, 3).expect("exact line limit"),
            vec!["alpha", "βeta", "終"]
        );
        assert_eq!(
            tail_lines(&log, 2).expect("more lines than limit"),
            vec!["βeta", "終"]
        );
        assert_eq!(
            tail_lines(&log, 0).expect("zero limit"),
            Vec::<String>::new()
        );

        fs::write(&log, "alpha\nβeta\n終\n").expect("log with trailing newline");
        assert_eq!(
            tail_lines(&log, 3).expect("trailing newline"),
            vec!["alpha", "βeta", "終"]
        );
    }

    #[test]
    fn parse_log_since_duration_accepts_compact_units() {
        assert_eq!(parse_log_since_duration("30s").expect("30s"), 30);
        assert_eq!(parse_log_since_duration("15m").expect("15m"), 900);
        assert_eq!(parse_log_since_duration("2h").expect("2h"), 7_200);
        assert_eq!(parse_log_since_duration("1d").expect("1d"), 86_400);
        assert_eq!(parse_log_since_duration("1h30m").expect("compound"), 5_400);
        assert_eq!(parse_log_since_duration("42").expect("seconds"), 42);
        assert!(parse_log_since_duration("").is_err());
        assert!(parse_log_since_duration("0").is_err());
        assert!(parse_log_since_duration("7q").is_err());
        assert!(parse_log_since_duration("7m30").is_err());
    }

    #[test]
    fn parse_queue_warn_after_duration_accepts_compact_units_and_zero() {
        assert_eq!(
            parse_queue_warn_after_duration("30s").expect("30s"),
            Some(30)
        );
        assert_eq!(
            parse_queue_warn_after_duration("15m").expect("15m"),
            Some(900)
        );
        assert_eq!(
            parse_queue_warn_after_duration("1h30m").expect("compound"),
            Some(5_400)
        );
        assert_eq!(parse_queue_warn_after_duration("0").expect("0"), None);
        assert_eq!(parse_queue_warn_after_duration("0s").expect("0s"), None);
        assert!(parse_queue_warn_after_duration("").is_err());
        assert!(parse_queue_warn_after_duration("7q").is_err());
        assert!(parse_queue_warn_after_duration("7m30").is_err());
    }

    #[test]
    fn read_new_lines_buffers_partials_crlf_and_truncation() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let log = tmpdir.path().join("api.log");
        fs::write(&log, "one\r\ntwo").expect("initial log");
        let mut cursor = LogCursor {
            service_name: "api".into(),
            path: log.clone(),
            offset: 0,
            pending: Vec::new(),
        };

        assert_eq!(
            read_new_lines(&mut cursor).expect("first read"),
            vec!["one".to_string()]
        );
        assert_eq!(cursor.pending, b"two");

        std::fs::OpenOptions::new()
            .append(true)
            .open(&log)
            .expect("open append")
            .write_all(b"\r\nthree\n")
            .expect("append");
        assert_eq!(
            read_new_lines(&mut cursor).expect("second read"),
            vec!["two".to_string(), "three".to_string()]
        );
        assert!(cursor.pending.is_empty());

        fs::write(&log, "reset\n").expect("truncate log");
        assert_eq!(
            read_new_lines(&mut cursor).expect("truncated read"),
            vec!["reset".to_string()]
        );

        let mut missing = LogCursor {
            service_name: "api".into(),
            path: tmpdir.path().join("gone.log"),
            offset: 42,
            pending: b"partial".to_vec(),
        };
        assert!(
            read_new_lines(&mut missing)
                .expect("missing read")
                .is_empty()
        );
        assert_eq!(missing.pending, b"partial");
    }

    #[test]
    fn emit_initial_tail_interleaves_multiple_services_with_unequal_lengths() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let api = tmpdir.path().join("api.log");
        let worker = tmpdir.path().join("worker.log");
        fs::write(&api, "api-one\napi-two\n").expect("api log");
        fs::write(&worker, "worker-only\n").expect("worker log");
        let selected = vec![("api".to_string(), api), ("worker".to_string(), worker)];

        let mut rendered = Vec::new();
        emit_initial_tail(&selected, 2, &mut rendered).expect("emit");
        let rendered = String::from_utf8(rendered).expect("utf8");

        assert!(rendered.contains("api-one"));
        assert!(rendered.contains("api-two"));
        assert!(rendered.contains("worker-only"));
        assert!(rendered.find("api-one") < rendered.find("api-two"));
    }

    #[test]
    fn translate_pending_reason_explains_common_slurm_codes() {
        let cases = [
            ("Priority", Some("queued behind higher-priority jobs")),
            (
                "Resources",
                Some("waiting for enough nodes or resources to free up"),
            ),
            (
                "ReqNodeNotAvail, UnavailableNodes:gpu[01-04]",
                Some("requested nodes are unavailable (down, drained, or reserved)"),
            ),
            (
                "PartitionTimeLimit",
                Some(
                    "requested walltime exceeds the partition limit; lower slurm.time or pick another partition",
                ),
            ),
            (
                "PartitionDown",
                Some("the partition is down or inactive; the job starts once it is back"),
            ),
            (
                "PartitionInactive",
                Some("the partition is down or inactive; the job starts once it is back"),
            ),
            (
                "DependencyNeverSatisfied",
                Some("a job dependency can never be satisfied; cancel and resubmit"),
            ),
            ("Dependency", Some("waiting for a job dependency to finish")),
            ("BeginTime", Some("waiting for its requested begin time")),
            (
                "JobHeldUser",
                Some("held by the user; release it with `scontrol release <job-id>`"),
            ),
            ("JobHeldAdmin", Some("held by an administrator")),
            (
                "Reservation",
                Some("waiting for its advance reservation to start"),
            ),
            (
                "BadConstraints",
                Some("no node can satisfy the requested constraints"),
            ),
            (
                "QOSMaxGRESPerUser",
                Some("a QOS limit is reached; the job starts when usage drops below it"),
            ),
            (
                "QOSGrpCpuLimit",
                Some("a QOS limit is reached; the job starts when usage drops below it"),
            ),
            (
                "AssocGrpGRES",
                Some("an account limit is reached; the job starts when usage drops below it"),
            ),
            (
                "AssocMaxJobsLimit",
                Some("an account limit is reached; the job starts when usage drops below it"),
            ),
            ("  Priority  ", Some("queued behind higher-priority jobs")),
            ("None", None),
            ("SomethingNew", None),
            ("", None),
        ];
        for (reason, expected) in cases {
            assert_eq!(translate_pending_reason(reason), expected, "{reason:?}");
        }
    }

    #[test]
    fn queue_backoff_interval_polls_fast_first_then_backs_off() {
        let schedule = [
            (0, 1),
            (9, 1),
            (10, 5),
            (119, 5),
            (120, 15),
            (599, 15),
            (600, 30),
            (86_400, 30),
        ];
        for (waited, expected) in schedule {
            assert_eq!(
                queue_backoff_interval(Duration::from_secs(waited)),
                Duration::from_secs(expected),
                "after {waited}s"
            );
        }
    }

    #[test]
    fn queue_diagnostic_lines_translate_reason_and_mark_estimates() {
        assert!(queue_diagnostic_lines(None).is_empty());
        let diagnostics = QueueDiagnostics {
            pending_reason: Some("Priority".into()),
            eligible_time: Some("2026-12-06T10:00:00".into()),
            start_time: Some("2026-12-06T12:30:00".into()),
        };
        assert_eq!(
            queue_diagnostic_lines(Some(&diagnostics)),
            vec![
                "  pending reason: Priority (queued behind higher-priority jobs)".to_string(),
                "  eligible time: 2026-12-06T10:00:00".to_string(),
                "  start time: 2026-12-06T12:30:00 (estimated)".to_string(),
            ]
        );
        let unknown = QueueDiagnostics {
            pending_reason: Some("Unlisted".into()),
            eligible_time: None,
            start_time: None,
        };
        assert_eq!(
            queue_diagnostic_lines(Some(&unknown)),
            vec!["  pending reason: Unlisted".to_string()]
        );
    }

    #[test]
    fn line_mode_prefixes_pad_to_a_shared_column() {
        let style = StyleContext::plain();
        assert_eq!(padded_service_prefix(&style, "api", None, 6), "[api]   ");
        assert_eq!(padded_service_prefix(&style, "worker", None, 6), "[worker]");
        // Unpadded (non-terminal stdout) output stays byte-identical to the
        // historical `[service]` prefix that scripts grep for.
        assert_eq!(padded_service_prefix(&style, "api", None, 0), "[api]");
        let state = scheduler_state_line(&style, "RUNNING", SchedulerSource::Squeue);
        assert_eq!(state, "* scheduler state: RUNNING (squeue)");
        let unknown = scheduler_state_line(&style, "local-only", SchedulerSource::LocalOnly);
        assert!(
            unknown.starts_with("scheduler state: local-only"),
            "{unknown}"
        );
    }

    #[test]
    fn line_mode_prefixes_color_services_by_their_index_in_the_job() {
        let prefixer = LogPrefixer {
            style: StyleContext::for_test(true, false),
            width: 0,
            services: vec!["client".into(), "server".into()],
        };
        let client = prefixer.prefix("client").replace("client", "");
        let server = prefixer.prefix("server").replace("server", "");
        assert_ne!(client, server);
        // A name the job does not record still gets a stable prefix.
        assert_eq!(
            prefixer.prefix("other"),
            prefixer.style.service_log_prefix("other")
        );
    }

    #[test]
    fn line_watch_detaches_with_the_previous_status_once_interrupted() {
        let running = SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };
        let mut last_status = Some(running.clone());
        assert_eq!(detach_before_next_poll(&mut last_status), None);
        assert_eq!(last_status.as_ref(), Some(&running), "kept while running");

        let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();
        assert_eq!(
            detach_before_next_poll(&mut last_status),
            Some(WatchOutcome::Interrupted(running))
        );
        // Before the first poll there is no status to report: the caller
        // probes once and applies its post-probe interrupt check.
        assert_eq!(detach_before_next_poll(&mut None), None);
    }

    #[test]
    fn poll_interval_validates_and_clamps_internal_override() {
        let _guard = crate::test_support::env_lock().lock().expect("env lock");
        let previous = std::env::var_os("HPC_COMPOSE_INTERNAL_POLL_MS");
        let set_var = |value: Option<&str>| unsafe {
            match value {
                Some(v) => std::env::set_var("HPC_COMPOSE_INTERNAL_POLL_MS", v),
                None => std::env::remove_var("HPC_COMPOSE_INTERNAL_POLL_MS"),
            }
        };

        for bad in [None, Some(""), Some("0"), Some("abc"), Some("-5")] {
            set_var(bad);
            assert_eq!(poll_interval(), DEFAULT_POLL_INTERVAL, "case {bad:?}");
        }
        set_var(Some("1"));
        assert_eq!(poll_interval(), Duration::from_millis(10));
        set_var(Some("40"));
        assert_eq!(poll_interval(), Duration::from_millis(40));
        set_var(Some("120000"));
        assert_eq!(poll_interval(), Duration::from_millis(60_000));

        unsafe {
            match previous {
                Some(v) => std::env::set_var("HPC_COMPOSE_INTERNAL_POLL_MS", v),
                None => std::env::remove_var("HPC_COMPOSE_INTERNAL_POLL_MS"),
            }
        }
    }

    #[test]
    fn watch_running_backoff_and_line_watch_scheduler_interval_schedules() {
        let _guard = crate::test_support::env_lock().lock().expect("env lock");
        let prev_internal = std::env::var_os("HPC_COMPOSE_INTERNAL_POLL_MS");
        let prev_refresh = std::env::var_os("HPC_COMPOSE_WATCH_REFRESH_MS");
        unsafe {
            std::env::remove_var("HPC_COMPOSE_INTERNAL_POLL_MS");
            std::env::remove_var("HPC_COMPOSE_WATCH_REFRESH_MS");
        }

        for (secs, expected) in [
            (0, 5),
            (599, 5),
            (600, 15),
            (1_799, 15),
            (1_800, 30),
            (86_400, 30),
        ] {
            assert_eq!(
                watch_running_backoff_interval(Duration::from_secs(secs)),
                Duration::from_secs(expected),
                "running for {secs}s"
            );
        }

        let running = SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };
        let pending = SchedulerStatus {
            state: "PENDING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };
        assert_eq!(
            line_watch_scheduler_poll_interval(None, Duration::from_secs(0)),
            Duration::from_secs(1)
        );
        assert_eq!(
            line_watch_scheduler_poll_interval(Some(&pending), Duration::from_secs(5)),
            Duration::from_secs(1)
        );
        assert_eq!(
            line_watch_scheduler_poll_interval(Some(&pending), Duration::from_secs(15)),
            Duration::from_secs(5)
        );
        assert_eq!(
            line_watch_scheduler_poll_interval(Some(&running), Duration::from_secs(30)),
            Duration::from_secs(5)
        );
        assert_eq!(
            line_watch_scheduler_poll_interval(Some(&running), Duration::from_secs(700)),
            Duration::from_secs(15)
        );
        assert_eq!(
            line_watch_scheduler_poll_interval(Some(&running), Duration::from_secs(2_000)),
            Duration::from_secs(30)
        );

        unsafe {
            std::env::set_var("HPC_COMPOSE_WATCH_REFRESH_MS", "250");
        }
        assert_eq!(
            line_watch_scheduler_poll_interval(Some(&running), Duration::from_secs(2_000)),
            Duration::from_millis(250)
        );

        unsafe {
            match prev_internal {
                Some(v) => std::env::set_var("HPC_COMPOSE_INTERNAL_POLL_MS", v),
                None => std::env::remove_var("HPC_COMPOSE_INTERNAL_POLL_MS"),
            }
            match prev_refresh {
                Some(v) => std::env::set_var("HPC_COMPOSE_WATCH_REFRESH_MS", v),
                None => std::env::remove_var("HPC_COMPOSE_WATCH_REFRESH_MS"),
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn watch_submission_decouples_log_tailing_from_scheduler_polling_and_avoids_per_tick_sacct() {
        use std::os::unix::fs::PermissionsExt;

        let _guard = crate::test_support::env_lock().lock().expect("env lock");
        let prev_internal = std::env::var_os("HPC_COMPOSE_INTERNAL_POLL_MS");
        let prev_refresh = std::env::var_os("HPC_COMPOSE_WATCH_REFRESH_MS");
        unsafe {
            std::env::set_var("HPC_COMPOSE_INTERNAL_POLL_MS", "25");
            std::env::set_var("HPC_COMPOSE_WATCH_REFRESH_MS", "200");
        }

        let tmp = tempfile::tempdir().expect("tmp");
        let compose = tmp.path().join("compose.yaml");
        let local_image = tmp.path().join("local.sqsh");
        fs::write(&local_image, "sqsh").expect("local image");
        fs::write(
            &compose,
            format!(
                "name: demo\nservices:\n  api:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
                local_image.display(),
                tmp.path().join("cache").display()
            ),
        )
        .expect("write compose");
        let plan =
            crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
        let record = build_submission_record_with_backend(
            &compose,
            tmp.path(),
            &tmp.path().join("job.sbatch"),
            &plan,
            "99901",
            SubmissionBackend::Slurm,
        )
        .expect("record");
        write_submission_record(&record).expect("write record");
        let log_path = record.service_logs.get("api").expect("api log").clone();
        fs::create_dir_all(log_path.parent().expect("log parent")).expect("log dir");
        fs::write(&log_path, "boot\n").expect("seed log");

        let squeue_calls = tmp.path().join("squeue.calls");
        let sacct_calls = tmp.path().join("sacct.calls");
        let squeue = tmp.path().join("squeue");
        let sacct = tmp.path().join("sacct");

        // Report RUNNING for the first 3 squeue calls, then exit queue on call 4.
        fs::write(
            &squeue,
            format!(
                "#!/bin/sh\necho call >> '{}'\ncount=$(wc -l < '{}')\nif [ \"$count\" -le 3 ]; then\n  echo 'RUNNING|None|2026-12-06T10:01:00'\nfi\n",
                squeue_calls.display(),
                squeue_calls.display()
            ),
        )
        .expect("write squeue");
        fs::write(
            &sacct,
            format!(
                "#!/bin/sh\necho call >> '{}'\ncount=$(wc -l < '{}')\nif [ \"$count\" -le 3 ]; then\n  echo 'RUNNING|2026-12-06T10:00:00|2026-12-06T10:01:00|None'\nelse\n  echo 'COMPLETED|2026-12-06T10:00:00|2026-12-06T10:01:00|None'\nfi\n",
                sacct_calls.display(),
                squeue_calls.display()
            ),
        )
        .expect("write sacct");
        for bin in [&squeue, &sacct] {
            fs::set_permissions(bin, fs::Permissions::from_mode(0o755)).expect("chmod");
        }

        let options = SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        };

        let started = Instant::now();
        let outcome = watch_submission_with_notify(
            &record,
            None,
            &options,
            10,
            crate::term::TerminalNotificationMode::Off,
            false,
        );

        unsafe {
            match prev_internal {
                Some(v) => std::env::set_var("HPC_COMPOSE_INTERNAL_POLL_MS", v),
                None => std::env::remove_var("HPC_COMPOSE_INTERNAL_POLL_MS"),
            }
            match prev_refresh {
                Some(v) => std::env::set_var("HPC_COMPOSE_WATCH_REFRESH_MS", v),
                None => std::env::remove_var("HPC_COMPOSE_WATCH_REFRESH_MS"),
            }
        }

        let outcome = outcome.expect("watch completed");
        assert!(
            matches!(outcome, WatchOutcome::Completed(ref s) if s.state == "COMPLETED"),
            "unexpected outcome: {outcome:?}"
        );
        let squeue_count = fs::read_to_string(&squeue_calls)
            .expect("squeue calls")
            .lines()
            .count();
        let sacct_count = fs::read_to_string(&sacct_calls)
            .expect("sacct calls")
            .lines()
            .count();
        assert_eq!(squeue_count, 4, "expected 3 RUNNING polls + 1 exit poll");
        assert_eq!(
            sacct_count, 2,
            "sacct must run only once while RUNNING and once on terminal transition (not every tick)"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(450),
            "scheduler probes must honor the 200ms refresh cadence independently of the 25ms log poll interval (elapsed: {:?})",
            started.elapsed()
        );
    }

    #[test]
    fn emit_grouped_initial_tail_groups_each_service_into_its_own_section() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let server = tmpdir.path().join("server.log");
        let client = tmpdir.path().join("client.log");
        fs::write(&server, "booting\nready\nstopping\n").expect("server log");
        fs::write(&client, "connecting\ndone\n").expect("client log");
        let selected = vec![
            ("server".to_string(), server),
            ("client".to_string(), client),
        ];
        let prefixer = LogPrefixer {
            style: StyleContext::plain(),
            width: 0,
            services: Vec::new(),
        };
        let mut out = Vec::new();
        emit_grouped_initial_tail_filtered(&selected, 10, None, None, &prefixer, &mut out)
            .expect("grouped tail");
        let text = String::from_utf8(out).expect("utf8");
        assert!(text.contains("server (3 lines)"), "{text}");
        assert!(text.contains("client (2 lines)"), "{text}");
        // All server lines appear together before the client section starts.
        assert!(
            text.find("stopping").unwrap() < text.find("client (2 lines)").unwrap(),
            "services must not be interleaved line-by-line:\n{text}"
        );
        assert!(
            text.find("client (2 lines)").unwrap() < text.find("connecting").unwrap(),
            "{text}"
        );
    }

    #[test]
    fn read_new_lines_preserves_split_utf8_handles_cr_progress_bounds_pending_and_flushes_terminal()
    {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let log = tmpdir.path().join("utf8.log");
        // Write first half of 4-byte UTF-8 emoji '🚀' (F0 9F 9A 80) across polls.
        let part1 = [b'o', b'k', b' ', 0xF0, 0x9F];
        let part2 = [0x9A, 0x80, b'\n'];
        fs::write(&log, part1).expect("part1");
        let mut cursor = LogCursor {
            service_name: "train".into(),
            path: log.clone(),
            offset: 0,
            pending: Vec::new(),
        };
        assert!(read_new_lines(&mut cursor).expect("poll1").is_empty());
        assert_eq!(cursor.offset, part1.len() as u64);

        fs::OpenOptions::new()
            .append(true)
            .open(&log)
            .expect("open")
            .write_all(&part2)
            .expect("part2");
        assert_eq!(
            read_new_lines(&mut cursor).expect("poll2"),
            vec!["ok 🚀".to_string()]
        );
        assert_eq!(cursor.offset, (part1.len() + part2.len()) as u64);

        // CR-only progress bar lines split cleanly and trailing partial flushes on terminal.
        fs::OpenOptions::new()
            .append(true)
            .open(&log)
            .expect("open")
            .write_all(b"10%\r20%\r30%")
            .expect("progress");
        assert_eq!(
            read_new_lines(&mut cursor).expect("poll progress"),
            vec!["10%".to_string(), "20%".to_string()]
        );
        assert_eq!(
            flush_pending_cursor_line(&mut cursor),
            Some("30%".to_string())
        );
        assert!(cursor.pending.is_empty());

        // Overlong line without newline stays bounded in `cursor.pending`.
        let huge = vec![b'x'; MAX_PENDING_LOG_LINE_BYTES + 128];
        fs::OpenOptions::new()
            .append(true)
            .open(&log)
            .expect("open")
            .write_all(&huge)
            .expect("huge");
        let emitted = read_new_lines(&mut cursor).expect("poll huge");
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].len(), MAX_PENDING_LOG_LINE_BYTES);
        assert_eq!(cursor.pending.len(), 128);
    }

    #[test]
    fn initial_tail_returns_exact_read_offset_cursor_without_re_stating() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let log = tmpdir.path().join("api.log");
        fs::write(&log, "line1\nline2\n").expect("write");
        let selected = vec![("api".to_string(), log.clone())];
        let prefixer = LogPrefixer {
            style: StyleContext::plain(),
            width: 0,
            services: Vec::new(),
        };
        let mut out = Vec::new();
        let mut cursors = emit_initial_tail_filtered(&selected, 1, None, None, &prefixer, &mut out)
            .expect("tail");
        assert_eq!(cursors.len(), 1);
        assert_eq!(cursors[0].offset, 12);

        fs::OpenOptions::new()
            .append(true)
            .open(&log)
            .expect("open")
            .write_all(b"line3\n")
            .expect("append");
        assert_eq!(
            read_new_lines(&mut cursors[0]).expect("follow"),
            vec!["line3".to_string()]
        );
    }

    #[test]
    fn runtime_state_notify_signals_ignores_historical_failure_after_recovery() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let record = super::super::record::tracked_record(&compose, "4441", 100, "main");
        let state_path = super::super::record::state_path_for_record(&record);
        fs::create_dir_all(state_path.parent().unwrap()).expect("dir");
        let completed_sched = SchedulerStatus {
            state: "COMPLETED".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: None,
        };
        let running_sched = SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };

        // Service had a historical failure, restarted, and recovered cleanly with exit 0.
        fs::write(
            &state_path,
            serde_json::json!({
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "services": [{
                    "service_name": "worker",
                    "completed_successfully": true,
                    "last_exit_code": 0,
                    "first_failure_at": 110,
                    "first_failure_exit_code": 1
                }]
            })
            .to_string(),
        )
        .expect("write state");
        let (_, alert) = runtime_state_notify_signals(&record, &completed_sched);
        assert_eq!(
            alert, None,
            "recovered service with historical first_failure_exit_code must not alert"
        );

        // Service currently in restart backoff after a transient failure must not alert as failed.
        fs::write(
            &state_path,
            serde_json::json!({
                "job_status": "RUNNING",
                "services": [{
                    "service_name": "worker",
                    "completed_successfully": false,
                    "last_exit_code": 1,
                    "backoff_until_unix": 200,
                    "first_failure_at": 110,
                    "first_failure_exit_code": 1
                }]
            })
            .to_string(),
        )
        .expect("write retrying state");
        let (_, alert) = runtime_state_notify_signals(&record, &running_sched);
        assert_eq!(
            alert, None,
            "service actively restarting in backoff must not trigger failed alert"
        );

        // Currently failed service (exited non-zero, no active launcher or backoff) still triggers alert.
        fs::write(
            &state_path,
            serde_json::json!({
                "job_status": "FAILED",
                "job_exit_code": 1,
                "services": [{
                    "service_name": "worker",
                    "completed_successfully": false,
                    "last_exit_code": 1,
                    "first_failure_at": 110,
                    "first_failure_exit_code": 1
                }]
            })
            .to_string(),
        )
        .expect("write failed state");
        let (_, alert) = runtime_state_notify_signals(&record, &running_sched);
        assert_eq!(alert.as_deref(), Some("service worker failed"));
    }

    #[test]
    fn queue_wait_helpers_noop_reporter_and_duration_parser_cover_all_branches() {
        let diag = QueueDiagnostics {
            pending_reason: Some("Priority".into()),
            eligible_time: Some("2026-01-01T00:01:00".into()),
            start_time: Some("2026-01-01T00:05:00".into()),
        };
        let msg = pending_queue_warning_message("99", 120, Some(&diag));
        assert!(msg.contains("pending reason: Priority"));
        assert!(msg.contains("eligible time: 2026-01-01T00:01:00"));
        assert!(msg.contains("start time: 2026-01-01T00:05:00"));
        assert!(!pending_queue_warning_message("99", 120, None).contains("pending reason"));

        let status = SchedulerStatus {
            state: "PENDING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };
        let update = QueueWaitUpdate {
            job_id: "99",
            status: &status,
            diagnostics: Some(&diag),
            waited: Duration::from_secs(5),
        };
        let noop = NoopQueueWaitReporter;
        noop.on_waiting("99");
        noop.on_state_change(&update);
        noop.on_reason_change(&update);
        noop.on_tick(&update);
        noop.on_pending_warning(&msg);
        noop.on_done(&status);

        assert!(!queue_reason_changed(Some(&diag), Some(&diag)));
        assert!(queue_reason_changed(None, Some(&diag)));

        // Compact duration parser: valid forms + every rejection branch.
        assert_eq!(parse_log_since_duration("1d2h3m4s").unwrap(), 93_784);
        assert_eq!(parse_queue_warn_after_duration("0").unwrap(), None);
        assert_eq!(parse_queue_warn_after_duration("30").unwrap(), Some(30));
        assert!(parse_log_since_duration("").is_err());
        assert!(parse_log_since_duration("0").is_err());
        assert!(parse_log_since_duration("m").is_err());
        assert!(parse_log_since_duration("0m").is_err());
        assert!(parse_log_since_duration("5w").is_err());
        assert!(parse_log_since_duration("5m10").is_err());
        assert!(parse_queue_warn_after_duration("5m10").is_err());
    }

    #[test]
    fn cursor_flushing_utf8_splitting_and_tail_edge_cases() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let missing = tmpdir.path().join("missing.log");
        let mut cursor = LogCursor {
            service_name: "api".into(),
            path: missing.clone(),
            offset: 0,
            pending: b"partial-match\r\r".to_vec(),
        };
        assert!(read_new_lines(&mut cursor).unwrap().is_empty());

        let prefixer = LogPrefixer {
            style: StyleContext::plain(),
            width: 6,
            services: vec!["api".into()],
        };
        let re_miss = Regex::new("nope").unwrap();
        let mut out = Vec::new();
        assert!(
            !flush_pending_cursors_filtered(
                std::slice::from_mut(&mut cursor),
                Some(&re_miss),
                &prefixer,
                &mut out,
            )
            .unwrap()
        );
        assert!(out.is_empty());

        cursor.pending = b"final-line\r".to_vec();
        let re_hit = Regex::new("final").unwrap();
        assert!(
            flush_pending_cursors_filtered(
                std::slice::from_mut(&mut cursor),
                Some(&re_hit),
                &prefixer,
                &mut out,
            )
            .unwrap()
        );
        let rendered = String::from_utf8(out).unwrap();
        assert!(rendered.contains("final-line"));

        // utf8_safe_split_point: zero limit, multi-byte boundary walkback, invalid utf-8 fallback.
        assert_eq!(utf8_safe_split_point(b"abc", 0), 0);
        let multibyte = "aé".as_bytes(); // [b'a', 0xc3, 0xa9]
        assert_eq!(utf8_safe_split_point(multibyte, 2), 1);
        assert_eq!(utf8_safe_split_point(&[0xff, 0xfe, 0xfd, 0xfc], 4), 4);

        // read_new_lines: standalone '\r' progress update, trailing '\r', and file truncation reset.
        let log_path = tmpdir.path().join("prog.log");
        fs::write(&log_path, b"step 1\rstep 2\r\nend\r").unwrap();
        let mut c2 = LogCursor {
            service_name: "api".into(),
            path: log_path.clone(),
            offset: 0,
            pending: Vec::new(),
        };
        let lines = read_new_lines(&mut c2).unwrap();
        assert_eq!(lines, vec!["step 1", "step 2"]);
        assert_eq!(c2.pending, b"end\r");
        // Truncate file to smaller size -> resets offset and clears pending.
        fs::write(&log_path, b"fresh\n").unwrap();
        let lines2 = read_new_lines(&mut c2).unwrap();
        assert_eq!(lines2, vec!["fresh"]);

        // tail_lines_with_end_offset: missing file, empty file, lines == 0, and directory error.
        assert_eq!(
            tail_lines_with_end_offset(&missing, 10).unwrap(),
            (vec![], 0)
        );
        let empty = tmpdir.path().join("empty.log");
        fs::write(&empty, b"").unwrap();
        assert_eq!(tail_lines_with_end_offset(&empty, 10).unwrap(), (vec![], 0));
        assert_eq!(
            tail_lines_with_end_offset(&log_path, 0).unwrap().0,
            Vec::<String>::new()
        );
        assert!(tail_lines_with_end_offset(tmpdir.path(), 5).is_err());
    }

    #[test]
    fn print_logs_archive_mode_and_watch_local_failed_with_walltime_and_notify_signals() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "").unwrap();
        let mut record =
            super::super::record::tracked_record(&compose, "local-901", 1_700_000_000, "main");
        record.backend = SubmissionBackend::Local;
        record.requested_walltime = Some(super::super::model::RequestedWalltime {
            original: "01:00:00".into(),
            seconds: 3_600,
        });
        let log_dir = tmpdir.path().join("logs");
        fs::create_dir_all(&log_dir).unwrap();
        let api_log = log_dir.join("api.log");
        let worker_log = log_dir.join("worker.log");
        record.service_logs.clear();
        record.service_logs.insert("api".into(), api_log.clone());
        record
            .service_logs
            .insert("worker".into(), worker_log.clone());
        write_submission_record(&record).unwrap();

        // 1. Archive mode with no log files present prints the archive omission notice cleanly.
        let base_opts = LogPrintOptions {
            service: None,
            lines: 10,
            follow: false,
            grep: None,
            since_seconds: Some(60),
        };
        print_logs_with_archive_mode(&record, &base_opts, true).expect("archive missing logs ok");

        // 2. Invalid --grep pattern fails cleanly.
        let bad_grep = LogPrintOptions {
            grep: Some("[unclosed".into()),
            ..base_opts.clone()
        };
        assert!(print_logs(&record, &bad_grep).is_err());

        // 3. Archive mode rejects symlinked log file outside/inside archive.
        #[cfg(unix)]
        {
            let outside_dir = tempfile::tempdir().expect("outside_dir");
            let target = outside_dir.path().join("outside.log");
            fs::write(&target, "secret\n").unwrap();
            std::os::unix::fs::symlink(&target, &api_log).unwrap();
            assert!(
                print_logs_with_archive_mode(&record, &base_opts, true)
                    .unwrap_err()
                    .to_string()
                    .contains("expected a regular log file within the archive")
            );
            fs::remove_file(&api_log).unwrap();
        }

        // 4. Multi-service logs with regular files hit grouped tail & archive canonicalization.
        fs::write(&api_log, "api line 1\npartial-no-nl").unwrap();
        fs::write(&worker_log, "worker line 1\n").unwrap();
        print_logs_with_archive_mode(&record, &base_opts, true).expect("archive multi-service");
        print_logs(&record, &base_opts).expect("non-archive multi-service");

        // 5. runtime_state_notify_signals with all_ready and assertion-failed service.
        let state_path = state_path_for_record(&record);
        fs::create_dir_all(state_path.parent().unwrap()).unwrap();
        let now = unix_timestamp_now();
        fs::write(
            &state_path,
            serde_json::json!({
                "backend": SubmissionBackend::Local,
                "job_status": "FAILED",
                "job_exit_code": 1,
                "job_started_at": now.saturating_sub(120),
                "supervisor_pid": serde_json::Value::Null,
                "services": [{
                    "service_name": "api",
                    "readiness_configured": true,
                    "healthy": true,
                    "completed_successfully": false,
                    "last_exit_code": 1,
                    "assertions": {
                        "configured": true,
                        "status": "failed",
                        "failures": ["exit code mismatch"]
                    }
                }]
            })
            .to_string(),
        )
        .unwrap();
        let failed_sched = SchedulerStatus {
            state: "FAILED".into(),
            source: SchedulerSource::LocalOnly,
            terminal: true,
            failed: true,
            detail: None,
        };
        let (all_ready, alert) = runtime_state_notify_signals(&record, &failed_sched);
        assert!(all_ready);
        assert_eq!(alert.as_deref(), Some("service api failed"));

        // 6. watch_submission_with_notify on terminal FAILED local job hits walltime progress,
        //    flush_pending_cursors_filtered, and WatchOutcome::Failed.
        let outcome = watch_submission_with_notify(
            &record,
            Some("api"),
            &SchedulerOptions::default(),
            5,
            crate::term::TerminalNotificationMode::Off,
            true,
        )
        .expect("watch failed local");
        assert!(matches!(outcome, WatchOutcome::Failed(_)));
    }
}
