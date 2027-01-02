//! Service log streaming, queue-wait monitoring, and line-mode watch loops.

mod queue_wait;
mod tail;
#[cfg(test)]
mod tests;

use std::io;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use regex::Regex;

use crate::time_util::unix_timestamp_now;

use super::model::{SchedulerSource, SubmissionBackend, SubmissionRecord};
use super::observation::JobObservation;
use super::record::is_regular_file_within_boundary;
use super::runtime_state::{
    AssertionStatus, ServiceRuntimeStateEntry, ServiceStatus, load_runtime_state_bounded,
    try_load_runtime_state,
};
use super::scheduler::{
    JobState, SchedulerOptions, SchedulerStatus, WatchSchedulerProbe,
    accounting_gap_grace_for_poll_interval, derive_service_status_with_mode,
    format_walltime_summary, is_transitional_local_only,
    reconcile_scheduler_status_with_accounting_grace, walltime_progress, walltime_progress_percent,
};
use super::status::build_status_snapshot;

pub(crate) use queue_wait::poll_interval;
pub use queue_wait::{
    NoopQueueWaitReporter, QueueWaitReporter, QueueWaitUpdate, parse_compact_duration_for_flag,
    parse_log_since_duration, parse_queue_warn_after_duration, pending_queue_warning_message,
    queue_backoff_interval, queue_diagnostic_lines, translate_pending_reason, wait_for_job_start,
    watch_running_backoff_interval,
};
#[cfg(test)]
pub(super) use tail::LogCursor;
pub use tail::{LogPrintOptions, selected_service_logs};
pub(crate) use tail::{LogStreamSink, WatchStreamSink, tail_lines};
#[cfg(test)]
pub(crate) use tail::{PlainLogSink, read_new_lines};

use queue_wait::{line_watch_scheduler_poll_interval, sleep_unless_interrupted};
use tail::{
    drain_log_cursors_filtered, emit_grouped_initial_tail_filtered, emit_initial_tail_filtered,
    flush_pending_cursors_filtered,
};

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

/// Streams tracked service logs through `sink`, optionally following them until
/// interrupted.
pub(crate) fn stream_logs_with_archive_mode(
    record: &SubmissionRecord,
    options: &LogPrintOptions,
    archive_mode: bool,
    sink: &mut dyn LogStreamSink,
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
            sink.write_notice_line(
                "This archive has no service logs (publish-safe export omits them; re-export with `hpc-compose jobs export --include-logs`).",
            )?;
            sink.flush()?;
            return Ok(());
        }
    }
    let mut cursors = if !options.follow && selected.len() > 1 {
        emit_grouped_initial_tail_filtered(
            &selected,
            options.lines,
            grep.as_ref(),
            since_cutoff,
            sink,
        )?;
        Vec::new()
    } else {
        emit_initial_tail_filtered(&selected, options.lines, grep.as_ref(), since_cutoff, sink)?
    };
    if !options.follow {
        sink.flush()?;
        return Ok(());
    }

    loop {
        let emitted = drain_log_cursors_filtered(&mut cursors, grep.as_ref(), sink)?;
        sink.flush()?;
        if crate::interrupt::is_interrupted() {
            return Ok(());
        }
        if !emitted {
            sleep_unless_interrupted(poll_interval());
        }
    }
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
    let Ok(Some(state)) = try_load_runtime_state(record) else {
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

/// Streams tracked logs and scheduler state changes through `sink` until the
/// job finishes.
///
/// Ctrl-C (while an interrupt guard is installed) detaches with
/// [`WatchOutcome::Interrupted`]; the job itself keeps running.
pub(crate) fn watch_submission_with_sink(
    record: &SubmissionRecord,
    service: Option<&str>,
    options: &SchedulerOptions,
    lines: usize,
    sink: &mut dyn WatchStreamSink,
) -> Result<WatchOutcome> {
    if record.backend == SubmissionBackend::Local {
        return watch_local_submission(record, service, options, lines, sink);
    }

    let selected = selected_service_logs(record, service)?;
    sink.on_watch_start(&record.job_id);
    let mut cursors = emit_initial_tail_filtered(&selected, lines, None, None, sink)?;
    let mut last_state: Option<(String, SchedulerSource)> = None;
    let mut was_visible = false;
    let mut first_accounting_miss_at: Option<u64> = None;
    let mut last_progress_minute: Option<u64> = None;
    let mut last_queue_diagnostics = None;
    // The most recent (always non-terminal) status, reported when Ctrl-C
    // arrives between polls so detaching never waits on another scheduler RPC.
    let mut last_status: Option<SchedulerStatus> = None;
    let mut scheduler_probe = WatchSchedulerProbe::new();
    let mut last_scheduler_probe: Option<Instant> = None;
    let mut current_state_since = Instant::now();
    let mut last_state_name: Option<String> = None;

    loop {
        let emitted_logs = drain_log_cursors_filtered(&mut cursors, None, sink)?;
        if emitted_logs {
            let _ = sink.flush();
        }
        if let Some(outcome) = detach_before_next_poll(&mut last_status) {
            let _ = sink.flush();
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
            let _ = sink.flush();
            return Ok(WatchOutcome::Interrupted(status));
        }
        let state_key = (status.state.clone(), status.source);
        let state_changed = last_state.as_ref() != Some(&state_key);
        if state_changed {
            sink.on_scheduler_state(&status.state, status.source, status.detail.as_deref());
            last_state = Some(state_key);
        }
        let (all_ready, alert) = if sink.wants_transition_signals() {
            runtime_state_notify_signals(record, &status)
        } else {
            (false, None)
        };
        sink.on_transition_signal(
            &status.state,
            status.terminal,
            status.failed,
            all_ready,
            alert.as_deref(),
        );
        if queue_diagnostics != last_queue_diagnostics {
            let diag_lines = queue_diagnostic_lines(queue_diagnostics.as_ref());
            if !diag_lines.is_empty() {
                sink.on_queue_diagnostics(&diag_lines)?;
            }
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
                sink.on_walltime_progress(
                    walltime_progress_percent(&progress),
                    &format_walltime_summary(&progress),
                );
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
                let _ = drain_log_cursors_filtered(&mut cursors, None, sink)?;
                let _ = flush_pending_cursors_filtered(&mut cursors, None, sink)?;
                let _ = sink.flush();
                return Ok(WatchOutcome::Failed(status));
            }
            _ if status.terminal => {
                let _ = drain_log_cursors_filtered(&mut cursors, None, sink)?;
                let _ = flush_pending_cursors_filtered(&mut cursors, None, sink)?;
                let _ = sink.flush();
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

fn watch_local_submission(
    record: &SubmissionRecord,
    service: Option<&str>,
    options: &SchedulerOptions,
    lines: usize,
    sink: &mut dyn WatchStreamSink,
) -> Result<WatchOutcome> {
    let selected = selected_service_logs(record, service)?;
    sink.on_watch_start(&record.job_id);
    let mut cursors = emit_initial_tail_filtered(&selected, lines, None, None, sink)?;
    let mut last_state: Option<String> = None;
    let mut last_progress_minute: Option<u64> = None;
    let mut last_status: Option<SchedulerStatus> = None;

    loop {
        let _ = drain_log_cursors_filtered(&mut cursors, None, sink)?;
        if let Some(outcome) = detach_before_next_poll(&mut last_status) {
            let _ = sink.flush();
            return Ok(outcome);
        }
        let snapshot = build_status_snapshot(&record.compose_file, Some(&record.job_id), options)?;
        if crate::interrupt::is_interrupted() && !snapshot.scheduler.terminal {
            let _ = sink.flush();
            return Ok(WatchOutcome::Interrupted(snapshot.scheduler));
        }
        let state_changed = last_state.as_ref() != Some(&snapshot.scheduler.state);
        if state_changed {
            sink.on_scheduler_state(
                &snapshot.scheduler.state,
                snapshot.scheduler.source,
                snapshot.scheduler.detail.as_deref(),
            );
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
        sink.on_transition_signal(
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
                sink.on_walltime_progress(
                    walltime_progress_percent(&progress),
                    &format_walltime_summary(&progress),
                );
                last_progress_minute = Some(minute);
            }
        } else if state_changed {
            last_progress_minute = None;
        }

        if snapshot.scheduler.terminal {
            let _ = drain_log_cursors_filtered(&mut cursors, None, sink)?;
            let _ = flush_pending_cursors_filtered(&mut cursors, None, sink)?;
            let _ = sink.flush();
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
