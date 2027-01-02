//! Live progress rendering on stderr.
//!
//! Every renderer resolves one [`ProgressMode`]:
//!
//! - `Hidden` for `--quiet` and `--format json`;
//! - `Plain` when stderr is not an interactive terminal, `TERM` is unset or
//!   `dumb`, `CI` is set, or `NO_COLOR` is set: stable `[run]`/`[done]` lines
//!   (which CI logs and integration tests rely on) plus periodic heartbeats so
//!   a long silent phase never looks hung;
//! - `Spinner` otherwise: braille (UTF-8) or `|/-\` (ASCII) spinners with a live
//!   compact elapsed column pinned to the right edge.
//!
//! A spinner whose indicatif draw target turns out hidden is demoted to `Plain`,
//! so progress never silently disappears.

mod layout;
mod prepare;
mod queue;
#[cfg(test)]
mod tests;
mod wait;

use std::fmt;
use std::io::{self, IsTerminal, Write};
use std::time::{Duration, Instant};

use indicatif::{MultiProgress, ProgressBar, ProgressState, ProgressStyle};

use crate::term::StyleContext;

pub(crate) use self::prepare::{PrepareProgress, image_work_count};
pub(crate) use self::queue::QueueWaitProgress;
pub(crate) use self::wait::{CountedProgress, FsProbeProgress, WaitProgress};

/// How progress is rendered for one command invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProgressMode {
    /// No progress output at all (`--quiet`, `--format json`).
    Hidden,
    /// Line-oriented `[run]`/`[done]` output plus heartbeats.
    Plain,
    /// Animated spinners with live elapsed time.
    Spinner,
}

/// Pure progress-mode policy. `term`, `ci`, and `no_color` are the raw values
/// of `TERM`, `CI`, and `NO_COLOR`; `CI` and `NO_COLOR` count only when set to
/// a non-empty value (per <https://no-color.org/>).
#[must_use]
fn resolve_progress_mode(
    enabled: bool,
    stderr_is_tty: bool,
    term: Option<&str>,
    ci: Option<&str>,
    no_color: Option<&str>,
) -> ProgressMode {
    let set = |value: Option<&str>| value.is_some_and(|value| !value.is_empty());
    if !enabled {
        ProgressMode::Hidden
    } else if !stderr_is_tty
        || term.is_none_or(|term| term.is_empty() || term == "dumb")
        || set(ci)
        || set(no_color)
    {
        ProgressMode::Plain
    } else {
        ProgressMode::Spinner
    }
}

fn detect_progress_mode(enabled: bool) -> ProgressMode {
    #[cfg(test)]
    if let Some(mode) = test_hooks::mode_override() {
        return if enabled { mode } else { ProgressMode::Hidden };
    }
    let var = |name: &str| std::env::var(name).ok();
    resolve_progress_mode(
        enabled,
        io::stderr().is_terminal(),
        var("TERM").as_deref(),
        var("CI").as_deref(),
        var("NO_COLOR").as_deref(),
    )
}

#[cfg(not(test))]
fn make_spinner() -> ProgressBar {
    ProgressBar::new_spinner()
}

#[cfg(test)]
fn make_spinner() -> ProgressBar {
    test_hooks::make_test_spinner()
}

#[cfg(not(test))]
fn make_bar(len: u64) -> ProgressBar {
    ProgressBar::new(len)
}

#[cfg(test)]
fn make_bar(len: u64) -> ProgressBar {
    test_hooks::make_test_bar(len)
}

#[cfg(not(test))]
fn make_multi_progress() -> MultiProgress {
    MultiProgress::new()
}

#[cfg(test)]
fn make_multi_progress() -> MultiProgress {
    test_hooks::make_test_multi_progress()
}

/// Position of a step inside a [`PipelineStepper`] (`[index/total]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StepIndex {
    index: usize,
    total: usize,
}

fn step_prefix(step: Option<StepIndex>) -> String {
    step.map(|step| format!("[{}/{}] ", step.index, step.total))
        .unwrap_or_default()
}

// --- spinner styling ------------------------------------------------------

/// UTF-8 braille spinner frames; the trailing blank is indicatif's "finished"
/// frame.
const UTF8_TICKS: &[&str] = &["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏", " "];
const ASCII_TICKS: &[&str] = &["|", "/", "-", "\\", " "];
const UTF8_TICK_INTERVAL: Duration = Duration::from_millis(120);
const ASCII_TICK_INTERVAL: Duration = Duration::from_millis(150);

fn tick_interval(style: &StyleContext) -> Duration {
    if style.unicode() {
        UTF8_TICK_INTERVAL
    } else {
        ASCII_TICK_INTERVAL
    }
}

/// Whole-second elapsed time for live spinners (`14s`, `2m05s`, `1h02m`).
/// Sub-second precision is deliberately dropped so the column does not jitter.
fn format_elapsed_compact(duration: Duration) -> String {
    let seconds = duration.as_secs();
    if seconds >= 3_600 {
        format!("{}h{:02}m", seconds / 3_600, (seconds % 3_600) / 60)
    } else if seconds >= 60 {
        format!("{}m{:02}s", seconds / 60, seconds % 60)
    } else {
        format!("{seconds}s")
    }
}

fn elapsed_compact_key(state: &ProgressState, writer: &mut dyn fmt::Write) {
    let _ = writer.write_str(&format_elapsed_compact(state.elapsed()));
}

/// Builds a spinner style with the stream's glyph set and the custom
/// `elapsed_compact` key. `colored` and `plain` are the same layout with and
/// without style directives.
fn spinner_style(style: &StyleContext, colored: &str, plain: &str) -> ProgressStyle {
    let template = if style.color() { colored } else { plain };
    let ticks = if style.unicode() {
        UTF8_TICKS
    } else {
        ASCII_TICKS
    };
    ProgressStyle::with_template(template)
        .unwrap_or_else(|_| ProgressStyle::default_spinner())
        .tick_strings(ticks)
        .with_key("elapsed_compact", elapsed_compact_key)
}

/// One-line step spinner: the message absorbs width changes (`wide_msg`) so the
/// elapsed column stays visible on an 80-column terminal.
fn step_style(style: &StyleContext) -> ProgressStyle {
    spinner_style(
        style,
        "{spinner:.cyan} {prefix:.dim}{wide_msg} {elapsed_compact:.dim}",
        "{spinner} {prefix}{wide_msg} {elapsed_compact}",
    )
}

/// Creates a steady-ticking spinner, or `None` when indicatif would draw
/// nothing (a hidden target), in which case callers fall back to plain lines.
fn new_step_spinner(
    style: &StyleContext,
    step: Option<StepIndex>,
    message: &str,
) -> Option<ProgressBar> {
    let pb = make_spinner();
    if pb.is_hidden() {
        return None;
    }
    pb.set_style(step_style(style));
    pb.set_prefix(step_prefix(step));
    pb.set_message(message.to_string());
    pb.enable_steady_tick(tick_interval(style));
    Some(pb)
}

// --- completion lines -----------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Done,
    Failed,
    Checked,
}

/// Formats a step completion line. Plain mode keeps the bracketed badges that
/// CI logs and tests parse (`[done] message (1.2s)`); spinner mode uses the
/// stream's state glyph and the step counter (`✓ [3/5] message 1.2s`).
fn completion_line(
    style: &StyleContext,
    mode: ProgressMode,
    outcome: Outcome,
    step: Option<StepIndex>,
    message: &str,
    elapsed: Duration,
) -> String {
    let elapsed = format_elapsed(elapsed);
    if mode == ProgressMode::Spinner {
        let glyph = match outcome {
            Outcome::Done => style.success(style.glyph_ok()),
            Outcome::Failed => style.danger(style.glyph_fail()),
            Outcome::Checked => style.info(style.glyph_ok()),
        };
        format!(
            "{glyph} {}{message} {}",
            style.muted(&step_prefix(step)),
            style.muted(&format!("({elapsed})"))
        )
    } else {
        let badge = match outcome {
            Outcome::Done => style.badge_done(),
            Outcome::Failed => style.badge_fail(),
            Outcome::Checked => style.badge_checked(),
        };
        format!("[{badge}] {message} ({elapsed})")
    }
}

fn write_stderr_line(line: &str) {
    let mut stderr = io::stderr();
    let _ = writeln!(stderr, "{line}");
    let _ = stderr.flush();
}

fn write_plain_start(style: &StyleContext, message: &str) {
    write_stderr_line(&format!("[{}] {message}", style.badge_run()));
}

fn format_elapsed(duration: Duration) -> String {
    if duration.as_secs() >= 60 {
        let total_seconds = duration.as_secs();
        let minutes = total_seconds / 60;
        let seconds = total_seconds % 60;
        format!("{minutes}m{seconds:02}s")
    } else if duration.as_secs() >= 1 {
        format!("{:.1}s", duration.as_secs_f64())
    } else {
        format!("{}ms", duration.as_millis())
    }
}

// --- heartbeats -----------------------------------------------------------

/// Plain-mode heartbeat cadence: the first beat after 30 s, then every minute
/// up to ten minutes, then every five minutes. Quiet enough for CI logs, but a
/// long import or queue wait never goes silent.
fn next_heartbeat(previous: Option<Duration>) -> Duration {
    match previous {
        None => Duration::from_secs(30),
        Some(previous) if previous < Duration::from_secs(600) => previous + Duration::from_secs(60),
        Some(previous) => previous + Duration::from_secs(300),
    }
}

/// Internal test hook: a fixed heartbeat interval in milliseconds, so
/// fake-scheduler integration tests can observe heartbeats without waiting
/// for the production 30 s first beat.
fn heartbeat_interval_override() -> Option<Duration> {
    std::env::var("HPC_COMPOSE_INTERNAL_HEARTBEAT_MS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .map(Duration::from_millis)
}

#[derive(Debug, Clone, Copy)]
struct Heartbeat {
    started: Instant,
    /// Elapsed time at which the previous heartbeat was actually emitted.
    last: Option<Duration>,
    fixed_interval: Option<Duration>,
}

impl Heartbeat {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            last: None,
            fixed_interval: heartbeat_interval_override(),
        }
    }

    /// Returns the elapsed time when a heartbeat is due at `now`. The next
    /// heartbeat is scheduled one interval after this emission rather than
    /// after the previous due time, so polls resuming after a long pause emit
    /// one heartbeat instead of a catch-up burst.
    fn due(&mut self, now: Instant) -> Option<Duration> {
        let elapsed = now.saturating_duration_since(self.started);
        let next = match self.fixed_interval {
            Some(interval) => self.last.unwrap_or_default() + interval,
            None => next_heartbeat(self.last),
        };
        if elapsed < next {
            return None;
        }
        self.last = Some(elapsed);
        Some(elapsed)
    }
}

// --- single steps ---------------------------------------------------------

/// Factory for single-line progress steps (`[run]` ... `[done]`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct ProgressReporter {
    mode: ProgressMode,
    step: Option<StepIndex>,
}

impl ProgressReporter {
    #[must_use]
    pub(crate) fn new(enabled: bool) -> Self {
        Self {
            mode: detect_progress_mode(enabled),
            step: None,
        }
    }

    /// Tags every step started from this reporter with a pipeline position.
    #[must_use]
    pub(crate) fn with_step(mut self, step: Option<StepIndex>) -> Self {
        self.step = step;
        self
    }

    /// Whether any progress output is produced.
    #[must_use]
    pub(crate) fn enabled(&self) -> bool {
        self.mode != ProgressMode::Hidden
    }

    /// Whether progress would animate on an interactive terminal (as opposed
    /// to plain lines or nothing), for callers that hand the terminal to a
    /// child tool's own progress display.
    #[must_use]
    pub(crate) fn interactive(enabled: bool) -> bool {
        detect_progress_mode(enabled) == ProgressMode::Spinner
    }

    #[must_use]
    pub(crate) fn start(self, message: impl Into<String>) -> ProgressStep {
        ProgressStep::new(self.mode, self.step, message.into())
    }

    pub(crate) fn run_result<T, E>(
        self,
        message: impl Into<String>,
        operation: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let step = self.start(message);
        match operation() {
            Ok(value) => {
                step.finish();
                Ok(value)
            }
            Err(err) => {
                step.fail();
                Err(err)
            }
        }
    }

    pub(crate) fn run_checked_result<T, E>(
        self,
        message: impl Into<String>,
        operation: impl FnOnce() -> Result<T, E>,
        is_failure: impl FnOnce(&T) -> bool,
    ) -> Result<T, E> {
        let step = self.start(message);
        match operation() {
            Ok(value) => {
                if is_failure(&value) {
                    step.fail();
                } else {
                    step.checked();
                }
                Ok(value)
            }
            Err(err) => {
                step.fail();
                Err(err)
            }
        }
    }
}

/// One running step. Spinner mode animates it; plain mode prints `[run]` now
/// and `[done]`/`[fail]` on completion.
pub(crate) struct ProgressStep {
    mode: ProgressMode,
    step: Option<StepIndex>,
    style: StyleContext,
    message: String,
    started_at: Instant,
    pb: Option<ProgressBar>,
    finished: bool,
}

impl ProgressStep {
    fn new(mode: ProgressMode, step: Option<StepIndex>, message: String) -> Self {
        let style = StyleContext::stderr();
        let (mode, pb) = match mode {
            ProgressMode::Hidden => (mode, None),
            ProgressMode::Plain => {
                write_plain_start(&style, &message);
                (mode, None)
            }
            ProgressMode::Spinner => match new_step_spinner(&style, step, &message) {
                Some(pb) => (mode, Some(pb)),
                None => {
                    write_plain_start(&style, &message);
                    (ProgressMode::Plain, None)
                }
            },
        };
        Self {
            mode,
            step,
            style,
            message,
            started_at: Instant::now(),
            pb,
            finished: false,
        }
    }

    /// Replaces the live message (spinner mode only; plain mode stays quiet).
    pub(crate) fn set_message(&self, message: impl Into<String>) {
        if let Some(pb) = &self.pb {
            pb.set_message(message.into());
        }
    }

    /// Prints a persistent line under the running step (above the spinner in
    /// spinner mode).
    pub(crate) fn println(&self, line: &str) {
        match (&self.pb, self.mode) {
            (_, ProgressMode::Hidden) => {}
            (Some(pb), _) => pb.println(line),
            (None, _) => write_stderr_line(line),
        }
    }

    /// Prints a persistent, muted `note:` line under the running step.
    pub(crate) fn note(&self, message: &str) {
        self.println(&self.style.muted(&format!("    note: {message}")));
    }

    pub(crate) fn finish(mut self) {
        self.complete(Outcome::Done);
    }

    /// Removes the step without a completion line (the caller reports the
    /// outcome itself).
    pub(crate) fn clear(mut self) {
        if let Some(pb) = self.pb.take() {
            pb.finish_and_clear();
        }
        self.finished = true;
    }

    pub(crate) fn fail(mut self) {
        self.complete(Outcome::Failed);
    }

    pub(crate) fn checked(mut self) {
        self.complete(Outcome::Checked);
    }

    fn complete(&mut self, outcome: Outcome) {
        if self.finished {
            return;
        }
        if let Some(pb) = self.pb.take() {
            pb.finish_and_clear();
        }
        if self.mode != ProgressMode::Hidden {
            write_stderr_line(&completion_line(
                &self.style,
                self.mode,
                outcome,
                self.step,
                &self.message,
                self.started_at.elapsed(),
            ));
        }
        self.finished = true;
    }
}

impl Drop for ProgressStep {
    fn drop(&mut self) {
        if let Some(pb) = self.pb.take() {
            pb.finish_and_clear();
        }
    }
}

// --- pipeline stepper -----------------------------------------------------

/// Numbers the phases of a multi-step command (`[2/5]`) and prints a dim
/// one-line overview (`preflight → prepare (2 images) → render → submit`) so a
/// user can always tell how far along the command is.
#[derive(Debug, Clone)]
pub(crate) struct PipelineStepper {
    mode: ProgressMode,
    steps: Vec<(&'static str, String)>,
}

impl PipelineStepper {
    /// `steps` pairs a stable lookup key with its display label.
    #[must_use]
    pub(crate) fn new(enabled: bool, steps: Vec<(&'static str, String)>) -> Self {
        Self {
            mode: detect_progress_mode(enabled),
            steps,
        }
    }

    /// The `[index/total]` position of `key`, or `None` when it is not a step
    /// or progress is hidden.
    #[must_use]
    pub(crate) fn step(&self, key: &str) -> Option<StepIndex> {
        if self.mode == ProgressMode::Hidden {
            return None;
        }
        self.steps
            .iter()
            .position(|(step_key, _)| *step_key == key)
            .map(|position| StepIndex {
                index: position + 1,
                total: self.steps.len(),
            })
    }

    /// The dim overview line, e.g. `preflight → prepare → render → submit`.
    #[must_use]
    fn overview(&self, style: &StyleContext) -> String {
        let arrow = format!(" {} ", style.glyph_arrow());
        let labels = self
            .steps
            .iter()
            .map(|(_, label)| label.as_str())
            .collect::<Vec<_>>();
        style.muted(&labels.join(&arrow))
    }

    /// Prints the overview once on stderr (nothing when progress is hidden).
    pub(crate) fn print_overview(&self) {
        if self.mode != ProgressMode::Hidden && self.steps.len() > 1 {
            write_stderr_line(&self.overview(&StyleContext::stderr()));
        }
    }
}

#[cfg(test)]
mod test_hooks {
    use std::cell::{Cell, RefCell};
    use std::io;
    use std::sync::{Arc, Mutex};

    use indicatif::{MultiProgress, ProgressBar, ProgressDrawTarget, TermLike};

    use super::ProgressMode;

    #[derive(Debug, Clone, Default)]
    pub(super) struct BufferedTerm {
        output: Arc<Mutex<Vec<String>>>,
    }

    impl BufferedTerm {
        pub(super) fn snapshot(&self) -> String {
            self.output.lock().expect("buffered term lock").join("\n")
        }
    }

    impl TermLike for BufferedTerm {
        fn width(&self) -> u16 {
            100
        }

        fn height(&self) -> u16 {
            24
        }

        fn move_cursor_up(&self, _n: usize) -> io::Result<()> {
            Ok(())
        }

        fn move_cursor_down(&self, _n: usize) -> io::Result<()> {
            Ok(())
        }

        fn move_cursor_right(&self, _n: usize) -> io::Result<()> {
            Ok(())
        }

        fn move_cursor_left(&self, _n: usize) -> io::Result<()> {
            Ok(())
        }

        fn write_line(&self, s: &str) -> io::Result<()> {
            self.output
                .lock()
                .expect("buffered term lock")
                .push(s.to_string());
            Ok(())
        }

        fn write_str(&self, s: &str) -> io::Result<()> {
            self.output
                .lock()
                .expect("buffered term lock")
                .push(s.to_string());
            Ok(())
        }

        fn clear_line(&self) -> io::Result<()> {
            Ok(())
        }

        fn flush(&self) -> io::Result<()> {
            Ok(())
        }
    }

    thread_local! {
        static TEST_MODE_OVERRIDE: Cell<Option<ProgressMode>> = const { Cell::new(None) };
        static TEST_BUFFERED_TERM: RefCell<Option<BufferedTerm>> = const { RefCell::new(None) };
    }

    pub(super) fn mode_override() -> Option<ProgressMode> {
        TEST_MODE_OVERRIDE.with(Cell::get)
    }

    pub(super) fn make_test_spinner() -> ProgressBar {
        TEST_BUFFERED_TERM.with(|cell| match cell.borrow().as_ref() {
            Some(term) => ProgressBar::with_draw_target(
                None,
                ProgressDrawTarget::term_like(Box::new(term.clone())),
            ),
            None => ProgressBar::new_spinner(),
        })
    }

    pub(super) fn make_test_bar(len: u64) -> ProgressBar {
        TEST_BUFFERED_TERM.with(|cell| match cell.borrow().as_ref() {
            Some(term) => ProgressBar::with_draw_target(
                Some(len),
                ProgressDrawTarget::term_like(Box::new(term.clone())),
            ),
            None => ProgressBar::new(len),
        })
    }

    pub(super) fn make_test_multi_progress() -> MultiProgress {
        TEST_BUFFERED_TERM.with(|cell| match cell.borrow().as_ref() {
            Some(term) => MultiProgress::with_draw_target(ProgressDrawTarget::term_like(Box::new(
                term.clone(),
            ))),
            None => MultiProgress::new(),
        })
    }

    pub(super) struct TestProgressEnv {
        prev_mode: Option<ProgressMode>,
        prev_term: Option<BufferedTerm>,
        term: Option<BufferedTerm>,
    }

    impl TestProgressEnv {
        pub(super) fn enter(mode: ProgressMode, with_term: bool) -> Self {
            let term = with_term.then(BufferedTerm::default);
            let prev_mode = TEST_MODE_OVERRIDE.with(|cell| cell.replace(Some(mode)));
            let prev_term = TEST_BUFFERED_TERM.with(|cell| cell.replace(term.clone()));
            Self {
                prev_mode,
                prev_term,
                term,
            }
        }

        pub(super) fn captured(&self) -> String {
            self.term
                .as_ref()
                .map(BufferedTerm::snapshot)
                .unwrap_or_default()
        }
    }

    impl Drop for TestProgressEnv {
        fn drop(&mut self) {
            TEST_MODE_OVERRIDE.with(|cell| cell.set(self.prev_mode));
            TEST_BUFFERED_TERM.with(|cell| cell.replace(self.prev_term.take()));
        }
    }
}
