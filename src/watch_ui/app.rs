//! Coordinate the terminal, incoming events and the active job session.

use super::display::FrameRenderer;
use super::frame::render_watch_frame_model;
use super::input::{TerminalEventSource, WatchEventSource, WatchInput, WatchKey};
use super::jobs::{
    ListedJobState, WatchObservation, same_job, switchable_job_list, watch_service_graph,
};
use super::liveness::LivenessBadge;
use super::preferences::WatchPrefs;
use super::session::{
    ExitLogTail, ExitTargets, InputEffect, WatchLoopConfig, WatchLoopResult, WatchSession,
    outcome_for_status,
};
use super::telemetry::load_finished_run;
use super::terminal::{
    DISABLE_WATCH_UI_ENV, PagerOutcome, TerminalGuard, WatchTerminatedBySignal, disable_watch_ui,
    finish_post_entry_result, open_log_in_pager, pending_terminal_signal, set_mouse_capture,
    terminal_size,
};
use super::text::{ANSI_RESET_ALL, sanitize_plain_text, strip_ansi};
use super::widgets::Glyphs;
use super::worker::WatchWorker;
use crate::cli::HoldOnExit;
use crate::job::lifecycle::withdraw_queued_job;
use crate::job::observations::{
    PsServiceRow, SchedulerOptions, SchedulerStatus, ServiceRuntimeStateFile, WalltimeProgress,
    WatchOutcome, load_runtime_state_bounded, walltime_progress,
};
use crate::job::repository::SubmissionRecord;
use crate::term::{JobTransitionNotifier, StyleContext, TerminalNotificationMode};
use anyhow::{Result, bail};
use std::path::Path;
use std::time::{Duration, Instant};

const LOG_TAIL_INTERVAL: Duration = Duration::from_millis(250);
const REPLAY_TICK_INTERVAL: Duration = Duration::from_millis(80);
const INPUT_POLL_INTERVAL: Duration = Duration::from_millis(100);

pub(crate) fn run_watch_ui(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    initial_service: Option<&str>,
    lines: usize,
    hold_on_exit: HoldOnExit,
    prefs: WatchPrefs,
) -> Result<WatchOutcome> {
    if disable_watch_ui() {
        bail!("watch UI disabled by {DISABLE_WATCH_UI_ENV}");
    }
    // The initial scheduler probe may block until the configured command
    // timeout. Resolve it before raw/alternate-screen entry so a slow login node
    // leaves the user's ordinary terminal visible and normally interruptible.
    let initial = WatchObservation::load(record, &prefs, options)?;
    // Ctrl-C during that probe must not be swallowed by raw mode.
    if let Some(outcome) = startup_interrupt_outcome(&initial.snapshot.scheduler) {
        return Ok(outcome);
    }
    let style = prefs.resolved_style(StyleContext::stdout());
    let service_graph = Some(watch_service_graph(record, &initial.snapshot));
    let (jobs, jobs_total) = {
        let _muted = ServiceRuntimeStateFile::mute_read_warnings_on_this_thread();
        switchable_job_list(record, prefs.quit_action)
    };
    let guard = TerminalGuard::enter(prefs.mouse)?;
    // While the alternate screen is up, an unreadable state.json is shown in
    // the status area, never as a raw stderr line drawn over the screen.
    let muted = ServiceRuntimeStateFile::mute_read_warnings_on_this_thread();
    let mut events = TerminalEventSource;
    let result = run_watch_ui_loop(
        record,
        options,
        WatchLoopConfig {
            initial,
            initial_service,
            lines,
            hold_on_exit,
            prefs,
            style,
            service_graph,
            jobs,
            jobs_total,
        },
        &mut events,
    );
    drop(muted);
    drop(guard);
    let result = finish_post_entry_result(result)?;
    print_exit_text(&result, &style);
    Ok(result.outcome)
}

/// Builds the offline read-only watch loop configuration for archive replay
/// without opening a terminal.
pub(super) fn prepare_archive_watch_config<'a>(
    record: &SubmissionRecord,
    initial_service: Option<&'a str>,
    lines: usize,
    prefs: WatchPrefs,
    options: &SchedulerOptions,
) -> Result<WatchLoopConfig<'a>> {
    let style = prefs.resolved_style(StyleContext::stdout());
    WatchLoopConfig::for_archive(record, initial_service, lines, prefs, style, options)
}

/// Opens the watch TUI in offline read-only archive replay mode (`watch --archive-root`).
/// Spawns zero background scheduler probe threads and holds until `q`.
pub(crate) fn run_watch_archive_ui(
    record: SubmissionRecord,
    initial_service: Option<&str>,
    lines: usize,
    prefs: WatchPrefs,
) -> Result<WatchOutcome> {
    if disable_watch_ui() {
        bail!("watch UI disabled by {DISABLE_WATCH_UI_ENV}");
    }
    let options = SchedulerOptions::default();
    // A damaged state.json in the bundle is shown in the view, never as a
    // raw stderr line printed before or drawn over the alternate screen.
    let muted = ServiceRuntimeStateFile::mute_read_warnings_on_this_thread();
    let config = prepare_archive_watch_config(&record, initial_service, lines, prefs, &options)?;
    let _stale = muted.take_read_failure();
    let guard = TerminalGuard::enter(config.prefs.mouse)?;
    let mut events = TerminalEventSource;
    let result = run_watch_ui_loop(&record, &options, config, &mut events);
    drop(muted);
    drop(guard);
    let result = finish_post_entry_result(result)?;
    for line in exit_target_lines(&result) {
        println!("{line}");
    }
    Ok(result.outcome)
}

/// Outcome for a Ctrl-C that arrived before the watch UI took the terminal
/// (typically during a slow initial scheduler probe), or `None` without one.
/// Like the line-mode watcher, it detaches from a live job and reports a job
/// that already finished with its terminal outcome; either way the alternate
/// screen is never entered.
pub(super) fn startup_interrupt_outcome(status: &SchedulerStatus) -> Option<WatchOutcome> {
    crate::interrupt::is_interrupted().then(|| outcome_for_status(status))
}

pub(super) fn exit_log_tail_lines(tail: &ExitLogTail, style: &StyleContext) -> Vec<String> {
    if tail.lines.is_empty() {
        return Vec::new();
    }
    let mut out = vec![style.heading(&format!(
        "Last log lines ({}):",
        sanitize_plain_text(&tail.service)
    ))];
    for line in &tail.lines {
        if style.color() && line.contains('\x1b') {
            out.push(format!("  {line}{ANSI_RESET_ALL}"));
        } else {
            out.push(format!("  {}", strip_ansi(line)));
        }
    }
    out
}

/// The exit text lines after the alternate screen closes: the log tail and
/// the next command, each naming its job when the user switched jobs.
pub(super) fn exit_text_lines(result: &WatchLoopResult, style: &StyleContext) -> Vec<String> {
    let mut lines = Vec::new();
    if let (Some(targets), Some(tail)) = (&result.targets, &result.exit_tail)
        && !tail.lines.is_empty()
    {
        lines.push(format!(
            "Last viewed: job {}",
            sanitize_plain_text(&targets.last_viewed)
        ));
    }
    if let Some(tail) = result.exit_tail.as_ref() {
        lines.extend(exit_log_tail_lines(tail, style));
    }
    lines.extend(exit_target_lines(result));
    lines
}

/// The exit text after the alternate screen closes: the log tail and the
/// next command, each naming its job when the user switched jobs.
fn print_exit_text(result: &WatchLoopResult, style: &StyleContext) {
    for line in exit_text_lines(result, style) {
        println!("{line}");
    }
}

/// `next command` and, after a job switch, which job the summary that
/// follows reports on.
pub(super) fn exit_target_lines(result: &WatchLoopResult) -> Vec<String> {
    let mut lines = Vec::new();
    match (&result.command_hint, &result.hint_job) {
        (Some(command), Some(job)) => lines.push(format!(
            "next command (job {}): {}",
            sanitize_plain_text(job),
            sanitize_plain_text(command),
        )),
        (Some(command), None) => {
            lines.push(format!("next command: {}", sanitize_plain_text(command)));
        }
        (None, _) => {}
    }
    if let Some(targets) = &result.targets {
        lines.push(format!(
            "Originally invoked: job {}; the exit status and anything printed below refer to it.",
            sanitize_plain_text(&targets.invoked)
        ));
    }
    lines
}

/// Runs watch sessions until the user quits. `<`, `>`, and the job picker
/// end the current session and start one for the chosen job; the terminal,
/// renderer, and display preferences carry over.
pub(super) fn run_watch_ui_loop(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    config: WatchLoopConfig<'_>,
    events: &mut dyn WatchEventSource,
) -> Result<WatchLoopResult> {
    let mut renderer = FrameRenderer::new();
    let original_job = record.job_id.clone();
    let mut original_status = config.initial.snapshot.scheduler.clone();
    let mut record = record.clone();
    let mut config = config;
    // The newest copied command and the job it was copied for.
    let mut last_hint: Option<(SubmissionRecord, String)> = None;
    let original_record = record.clone();
    loop {
        match run_watch_session(&record, options, config, events, &mut renderer)? {
            SessionEnd::Exit(result) => {
                let mut result = *result;
                let mut hint_record = result.command_hint.as_ref().map(|_| record.clone());
                if result.command_hint.is_none()
                    && let Some((hint_rec, hint)) = last_hint
                {
                    result.command_hint = Some(hint);
                    hint_record = Some(hint_rec);
                }
                let switched_end = !same_job(&record, &original_record);
                if let Some(hint_rec) = hint_record
                    && (switched_end || !same_job(&hint_rec, &original_record))
                {
                    result.hint_job = Some(hint_rec.job_id);
                }
                if switched_end {
                    // The caller reports on the job it opened, not the one
                    // the user switched to; the exit text names both.
                    result.outcome = outcome_for_status(&original_status);
                    result.targets = Some(ExitTargets {
                        last_viewed: record.job_id.clone(),
                        invoked: original_job.clone(),
                    });
                }
                return Ok(result);
            }
            SessionEnd::Switch(switch) => {
                let SessionSwitch {
                    record: next,
                    config: next_config,
                    previous_status,
                    command_hint,
                } = *switch;
                if same_job(&record, &original_record) {
                    original_status = previous_status;
                }
                if let Some(hint) = command_hint {
                    last_hint = Some((record.clone(), hint));
                }
                record = next;
                config = next_config;
                renderer.invalidate();
            }
        }
    }
}

/// Snapshot of timing and viewport inputs for drawing a single frame.
#[derive(Clone, Copy)]
struct FrameTick<'a> {
    now: u64,
    walltime: Option<&'a WalltimeProgress>,
    badge: &'a LivenessBadge,
    size: (usize, usize),
}

/// Draws one frame of `session` at `tick.size` and hands back what it showed.
/// Returns whether another frame is needed right away (a confirmation the
/// frame could not show in full was dismissed).
fn draw(
    session: &mut WatchSession<'_>,
    renderer: &mut FrameRenderer,
    tick: FrameTick<'_>,
) -> Result<bool> {
    let frame = render_watch_frame_model(
        &session.frame_model(tick.now, tick.walltime, tick.badge),
        tick.size.0,
        tick.size.1,
    );
    renderer.render(&frame.text, tick.size)?;
    Ok(session.after_render(frame.log_view, frame.confirm_shown, frame.overlay_scroll))
}

/// A finished session asking to watch another job.
struct SessionSwitch<'a> {
    record: SubmissionRecord,
    config: WatchLoopConfig<'a>,
    /// Last known scheduler state of the job being left.
    previous_status: SchedulerStatus,
    command_hint: Option<String>,
}

/// How a session ended. Both payloads are large, so both are boxed.
enum SessionEnd<'a> {
    Exit(Box<WatchLoopResult>),
    Switch(Box<SessionSwitch<'a>>),
}

/// Next step after applying a single user input effect.
enum InputStep<'a> {
    Continue,
    Exit(WatchOutcome),
    Switch(Box<SessionSwitch<'a>>),
}

/// Prepares the session for `target`: a fresh snapshot (an offline rebuild
/// in archive replay, one scheduler probe live), the carried-over display
/// preferences, and the jobs list with refreshed `state.json` states.
pub(super) fn switch_config<'a>(
    session: &WatchSession<'_>,
    target: &SubmissionRecord,
    options: &SchedulerOptions,
) -> Result<WatchLoopConfig<'a>> {
    let mut prefs = session.prefs.clone();
    prefs.sort = session.sort_mode;
    prefs.wrap = session.logs.wrap;
    prefs.mouse = session.mouse_enabled;
    let archive_root = session
        .replay
        .archive_root
        .as_deref()
        .filter(|_| session.archive_mode);
    let initial = WatchObservation::load(target, &prefs, options)?;
    let jobs = {
        let muted = ServiceRuntimeStateFile::mute_read_warnings_on_this_thread();
        let refreshed = session
            .jobs
            .jobs
            .iter()
            .cloned()
            .map(|mut job| {
                if let Some(runtime) = load_runtime_state_bounded(&job.record, archive_root)
                    && let Some(status) = runtime.job_status
                {
                    job.state = ListedJobState::classify(&status, false);
                    job.state_at_unix = runtime.updated_at_unix;
                }
                job
            })
            .collect();
        let _stale = muted.take_read_failure();
        refreshed
    };
    Ok(WatchLoopConfig {
        service_graph: Some(watch_service_graph(target, &initial.snapshot)),
        initial,
        initial_service: None,
        lines: session.seed_lines,
        // The user picked this job explicitly: never close it on arrival.
        hold_on_exit: HoldOnExit::Always,
        prefs,
        style: session.style,
        jobs_total: session.jobs.total,
        jobs,
    })
}

fn services_all_ready(services: &[PsServiceRow]) -> bool {
    !services.is_empty()
        && services
            .iter()
            .any(|s| s.readiness_configured == Some(true))
        && services
            .iter()
            .filter(|s| s.readiness_configured == Some(true))
            .all(|s| s.healthy == Some(true))
}

fn init_notifier(session: &WatchSession<'_>, record: &SubmissionRecord) -> JobTransitionNotifier {
    let notify_mode = if session.archive_mode {
        TerminalNotificationMode::Off
    } else {
        session.prefs.notify
    };
    let mut notifier = if session.prefs.assume_new_submission {
        JobTransitionNotifier::for_new_submission(notify_mode, &record.job_id)
    } else {
        JobTransitionNotifier::new(notify_mode, &record.job_id)
    };
    let seed_ready = services_all_ready(&session.snapshot.services);
    let seed_alert = session.notification_alert();
    if session.prefs.assume_new_submission {
        notifier.notify_on_change(
            &session.snapshot.scheduler.state,
            session.snapshot.scheduler.terminal,
            session.snapshot.scheduler.failed,
            seed_ready,
            seed_alert.as_deref(),
        );
    } else {
        let _ = notifier.observe(
            &session.snapshot.scheduler.state,
            session.snapshot.scheduler.terminal,
            session.snapshot.scheduler.failed,
            seed_ready,
            seed_alert.as_deref(),
        );
    }
    notifier
}

fn run_open_pager(
    path: &Path,
    session: &mut WatchSession<'_>,
    worker: Option<&WatchWorker>,
    renderer: &mut FrameRenderer,
) -> Result<()> {
    // Nothing drains the channel while the pager owns the terminal, possibly
    // for hours: pause the worker so no backlog of snapshots builds up. Its
    // refresh timers keep running, so data is refreshed right after the pager.
    if let Some(worker) = worker {
        worker.pause(true);
    }
    let pager = open_log_in_pager(path, session.mouse_enabled);
    if let Some(worker) = worker {
        worker.pause(false);
    }
    // A terminal error ends the loop (`?`); a failing pager command is only a notice.
    if let PagerOutcome::CommandFailed(message) = pager? {
        session.set_notice(format!("pager: {message}"));
    }
    renderer.invalidate();
    Ok(())
}

/// Paints the withdrawal notice immediately and runs `scancel` + re-probe on a
/// background thread so Ctrl-C and signals stay live; returns an exit outcome
/// if the user interrupted while waiting.
fn run_withdraw_job(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    session: &mut WatchSession<'_>,
    worker: Option<&WatchWorker>,
    events: &mut dyn WatchEventSource,
    renderer: &mut FrameRenderer,
    tick: FrameTick<'_>,
) -> Result<Option<WatchOutcome>> {
    draw(session, renderer, tick)?;
    if let Some(worker) = worker {
        worker.pause(true);
    }
    let job_id = record.job_id.clone();
    let scancel_bin = session.prefs.scancel_bin.clone();
    let probe_options = options.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let outcome = withdraw_queued_job(&job_id, &scancel_bin, &probe_options);
        let _ = tx.send(outcome);
    });
    let interrupted = loop {
        if let Some(signum) = pending_terminal_signal() {
            if let Some(worker) = worker {
                worker.pause(false);
            }
            return Err(anyhow::Error::new(WatchTerminatedBySignal { signum }));
        }
        match rx.try_recv() {
            Ok(result) => {
                session.report_withdrawal(result);
                break false;
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                session.set_notice("withdraw interrupted before Slurm replied");
                break false;
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => {}
        }
        if events.poll_interrupt(Duration::from_millis(25))? {
            break true;
        }
    };
    if let Some(worker) = worker {
        worker.pause(false);
        worker.refresh();
    }
    if interrupted
        && let InputEffect::Exit(outcome) =
            session.handle_input(WatchInput::Normal(WatchKey::Interrupt))
    {
        return Ok(Some(outcome));
    }
    Ok(None)
}

fn run_switch_job<'a>(
    index: usize,
    options: &SchedulerOptions,
    session: &mut WatchSession<'_>,
    renderer: &mut FrameRenderer,
    tick: FrameTick<'_>,
) -> Result<InputStep<'a>> {
    let Some(target) = session.jobs.jobs.get(index).map(|job| job.record.clone()) else {
        return Ok(InputStep::Continue);
    };
    // Say what is happening before the (possibly slow) scheduler probe for the new job.
    session.set_notice(format!(
        "loading job {}{}",
        target.job_id,
        Glyphs::for_style(&session.style).ellipsis
    ));
    let frame = render_watch_frame_model(
        &session.frame_model(tick.now, tick.walltime, tick.badge),
        tick.size.0,
        tick.size.1,
    );
    renderer.render(&frame.text, tick.size)?;
    match switch_config(session, &target, options) {
        Ok(config) => Ok(InputStep::Switch(Box::new(SessionSwitch {
            previous_status: session.snapshot.scheduler.clone(),
            command_hint: session.command_hint.clone(),
            record: target,
            config,
        }))),
        Err(err) => {
            session.set_notice(format!("switch to job {} failed: {err:#}", target.job_id));
            Ok(InputStep::Continue)
        }
    }
}

fn run_watch_session<'a>(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    config: WatchLoopConfig<'_>,
    events: &mut dyn WatchEventSource,
    renderer: &mut FrameRenderer,
) -> Result<SessionEnd<'a>> {
    let mut session = WatchSession::new(record, config)?;
    let worker = WatchWorker::start(&session.snapshot, &session.prefs, options)?;
    let mut notifier = init_notifier(&session, record);

    // Redraw gate: the loop wakes every input tick, but the frame only changes
    // on worker data, log growth, input, a notice or badge change, a resize, or
    // the per-second clock. Idle wake-ups skip formatting entirely.
    let mut dirty = true;
    let mut last_tail = Instant::now();
    let mut last_replay_tick = Instant::now();
    let mut last_walltime: Option<WalltimeProgress> = None;
    let mut last_badge: Option<LivenessBadge> = None;
    let mut last_now = 0u64;
    let mut last_render_size: Option<(usize, usize)> = None;

    let outcome = loop {
        if let Some(signum) = pending_terminal_signal() {
            return Err(anyhow::Error::new(WatchTerminatedBySignal { signum }));
        }
        let replay_dt = last_replay_tick.elapsed();
        if replay_dt >= REPLAY_TICK_INTERVAL {
            last_replay_tick = Instant::now();
            dirty |= session.advance_replay(replay_dt);
        }
        if let Some(worker) = &worker {
            let had_status_error = session.notices.status_error.is_some();
            dirty |= session.apply_worker(worker.drain()?, Instant::now());
            if had_status_error && session.notices.status_error.is_none() {
                // Recovery repaints every row, so nothing of the error state
                // (or anything else that reached the terminal) survives.
                renderer.invalidate();
            }
            let all_ready = services_all_ready(&session.snapshot.services);
            let alert = session.notification_alert();
            notifier.notify_on_change(
                &session.snapshot.scheduler.state,
                session.snapshot.scheduler.terminal,
                session.snapshot.scheduler.failed,
                all_ready,
                alert.as_deref(),
            );
        }
        if last_tail.elapsed() >= LOG_TAIL_INTERVAL {
            last_tail = Instant::now();
            dirty |= session.tail_logs();
        }
        dirty |= session.refresh_live_findings(Instant::now());
        let now = session.observation_time();
        if now != last_now {
            last_now = now;
            dirty = true;
        }
        let walltime = walltime_progress(
            &session.snapshot.record,
            &session.snapshot.scheduler,
            session.snapshot.queue_diagnostics.as_ref(),
            session.snapshot.job_started_at_unix,
            now,
        );
        if walltime != last_walltime {
            dirty = true;
            last_walltime = walltime.clone();
        }
        let was_held = session.terminal_outcome.is_some();
        if let Some(outcome) = session.check_terminal() {
            break outcome;
        }
        if !was_held && session.terminal_outcome.is_some() {
            dirty = true;
            if !session.archive_mode
                && let Some(run) = load_finished_run(record, None)
            {
                // Preserve the live history if the recorded summary cannot be read.
                session.adopt_finished_run(run);
            }
        }
        dirty |= session.expire_transients(Instant::now());
        let badge = session.badge(Instant::now());
        if last_badge.as_ref() != Some(&badge) {
            dirty = true;
            last_badge = Some(badge.clone());
        }
        let size = terminal_size();
        dirty |= session.note_terminal_size(size.0, size.1);
        if last_render_size != Some(size) {
            dirty = true;
        }

        let tick = FrameTick {
            now,
            walltime: walltime.as_ref(),
            badge: &badge,
            size,
        };
        if dirty {
            dirty = draw(&mut session, renderer, tick)?;
            last_render_size = Some(size);
        }

        if let Some(input) = events.poll_event(INPUT_POLL_INTERVAL, session.overlays.input_mode)? {
            // A key that arrives after a resize answers what is on screen
            // now: draw the current size first (which dismisses a
            // confirmation the new size cannot show) before handling it.
            let size = terminal_size();
            let tick = FrameTick { size, ..tick };
            if last_render_size != Some(size) {
                session.note_terminal_size(size.0, size.1);
                draw(&mut session, renderer, tick)?;
                last_render_size = Some(size);
            }
            dirty = true;
            let step = match session.handle_input(input) {
                InputEffect::None => InputStep::Continue,
                InputEffect::Exit(outcome) => InputStep::Exit(outcome),
                InputEffect::Redraw => {
                    renderer.invalidate();
                    InputStep::Continue
                }
                InputEffect::Refresh => {
                    renderer.invalidate();
                    if let Some(worker) = &worker {
                        worker.refresh();
                    }
                    InputStep::Continue
                }
                InputEffect::OpenPager(path) => {
                    run_open_pager(&path, &mut session, worker.as_ref(), renderer)?;
                    InputStep::Continue
                }
                InputEffect::SetMouse(enabled) => {
                    if let Err(err) = set_mouse_capture(enabled) {
                        session.mouse_enabled = !enabled;
                        session.set_notice(format!("mouse capture: {err:#}"));
                    }
                    InputStep::Continue
                }
                InputEffect::WithdrawJob => match run_withdraw_job(
                    record,
                    options,
                    &mut session,
                    worker.as_ref(),
                    events,
                    renderer,
                    tick,
                )? {
                    Some(outcome) => InputStep::Exit(outcome),
                    None => InputStep::Continue,
                },
                InputEffect::SwitchJob(index) => {
                    run_switch_job(index, options, &mut session, renderer, tick)?
                }
            };
            match step {
                InputStep::Continue => {}
                InputStep::Exit(outcome) => break outcome,
                InputStep::Switch(switch) => return Ok(SessionEnd::Switch(switch)),
            }
        }
    };
    Ok(SessionEnd::Exit(Box::new(session.into_result(outcome))))
}
