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

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::fmt;
use std::io::{self, IsTerminal, Write};
use std::time::{Duration, Instant};

use hpc_compose::job::{
    JobState, QueueWaitReporter, QueueWaitUpdate, SchedulerStatus, queue_diagnostic_lines,
    scheduler_source_label, translate_pending_reason,
};
use hpc_compose::planner::ImageSource;
use hpc_compose::prepare::{ArtifactAction, PrepareReporter, PrepareSummary};
use hpc_compose::runtime_plan::RuntimePlan;
use hpc_compose::spec::RuntimeBackend;
use indicatif::{MultiProgress, ProgressBar, ProgressState, ProgressStyle};

use crate::memory::format_binary_bytes;
use crate::term::StyleContext;

/// How progress is rendered for one command invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProgressMode {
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
pub(crate) fn resolve_progress_mode(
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
    if let Some(mode) = tests::mode_override() {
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
    tests::make_test_spinner()
}

#[cfg(not(test))]
fn make_bar(len: u64) -> ProgressBar {
    ProgressBar::new(len)
}

#[cfg(test)]
fn make_bar(len: u64) -> ProgressBar {
    tests::make_test_bar(len)
}

#[cfg(not(test))]
fn make_multi_progress() -> MultiProgress {
    MultiProgress::new()
}

#[cfg(test)]
fn make_multi_progress() -> MultiProgress {
    tests::make_test_multi_progress()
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

// --- prepare --------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServiceState {
    Waiting,
    Active,
    Built,
    Cached,
    Failed,
}

struct ServiceProgress {
    name: String,
    bar: Option<ProgressBar>,
    phase: String,
    line: String,
    bytes: u64,
    started: Option<Instant>,
    ended: Option<Instant>,
    state: ServiceState,
    heartbeat: Heartbeat,
}

impl ServiceProgress {
    fn elapsed(&self) -> Option<Duration> {
        let started = self.started?;
        Some(
            self.ended
                .unwrap_or_else(Instant::now)
                .saturating_duration_since(started),
        )
    }
}

/// Width of the service-name column of a live prepare row. Longer names are
/// middle-ellipsized to it (keeping their distinctive end, such as `-17`), so a
/// long name never pushes the bytes and elapsed columns off the row.
const SERVICE_NAME_COLUMN: usize = 14;

/// Above this many images the live display shows a row only for the service
/// being worked on; the header's `{pos}/{len} images` counts the rest instead
/// of one `waiting` row each filling the terminal.
const MAX_IDLE_ROWS: usize = 6;

/// Columns a service row spends outside its message: the 4-space indent, the
/// name column, two separating spaces, and the 6-wide elapsed column.
const SERVICE_ROW_OVERHEAD: usize = 4 + SERVICE_NAME_COLUMN + 1 + 1 + 6;

/// The service-name column text for a live prepare row.
fn service_name_column(style: &StyleContext, name: &str) -> String {
    middle_ellipsis(style, name, SERVICE_NAME_COLUMN)
}

/// The message budget of a service row on a terminal `width` columns wide.
fn service_message_budget(width: usize) -> usize {
    width.saturating_sub(SERVICE_ROW_OVERHEAD)
}

/// Builds a per-service progress message: `{phase} · {bytes} · {line}`.
/// Elapsed time is not part of the message; it is rendered by the bar's own
/// right-aligned `elapsed_compact` column. When `budget` is set, the whole
/// message fits in it: the streamed tool line is dropped first, the phase
/// shortened next and then dropped, so the byte count is the last field to
/// lose space on a narrow terminal.
fn service_bar_message(
    style: &StyleContext,
    phase: &str,
    line: &str,
    bytes: u64,
    budget: Option<usize>,
) -> String {
    use unicode_width::UnicodeWidthStr;

    let separator = format!(" {} ", style.glyph_separator());
    let phase = if phase.is_empty() { "waiting" } else { phase };
    let written = bytes;
    let bytes = (written > 0).then(|| format!("{} written", format_binary_bytes(written)));
    let join = |parts: &[&str]| parts.join(&separator);
    let mut parts = vec![phase];
    if let Some(bytes) = bytes.as_deref() {
        parts.push(bytes);
    }
    let without_line = join(&parts);
    if !line.is_empty() {
        parts.push(line);
    }
    let full = join(&parts);
    let Some(budget) = budget else {
        return full;
    };
    if full.width() <= budget {
        return full;
    }
    if without_line.width() <= budget {
        let room = budget.saturating_sub(without_line.width() + separator.width());
        return if room >= 8 {
            format!(
                "{without_line}{separator}{}",
                truncate_to_width(style, line, room)
            )
        } else {
            without_line
        };
    }
    let Some(bytes) = bytes else {
        return middle_ellipsis(style, phase, budget);
    };
    // `without_line` overflows, so the phase cannot fit whole beside the bytes.
    // Keep a shortened phase only while at least one of its columns survives
    // next to the ellipsis; otherwise show the byte count alone.
    let phase_budget = budget.saturating_sub(bytes.width() + separator.width());
    if phase_budget > style.glyph_ellipsis().width() {
        let phase = middle_ellipsis(style, phase, phase_budget);
        format!("{phase}{separator}{bytes}")
    } else if bytes.width() <= budget {
        bytes
    } else {
        // Too narrow for `1.5 GiB written`: the size alone still reads.
        truncate_to_width(style, &format_binary_bytes(written), budget)
    }
}

/// Truncates `text` to at most `width` display columns, marking the cut. The
/// result is never wider than `width`, even when `width` is narrower than the
/// ellipsis itself.
fn truncate_to_width(style: &StyleContext, text: &str, width: usize) -> String {
    use unicode_width::UnicodeWidthStr;

    if text.width() <= width {
        return text.to_string();
    }
    let ellipsis = style.glyph_ellipsis();
    if width < ellipsis.width() {
        return take_columns(ellipsis, width);
    }
    let mut out = take_columns(text, width - ellipsis.width());
    out.push_str(ellipsis);
    out
}

/// Shortens `text` to at most `width` display columns by replacing its middle
/// with an ellipsis, keeping the start and the (slightly longer) end: paths
/// keep their last directories and generated names their distinguishing
/// suffix. Never wider than `width`.
fn middle_ellipsis(style: &StyleContext, text: &str, width: usize) -> String {
    use unicode_width::UnicodeWidthStr;

    if text.width() <= width {
        return text.to_string();
    }
    let ellipsis = style.glyph_ellipsis();
    if width < ellipsis.width() {
        return take_columns(ellipsis, width);
    }
    let room = width - ellipsis.width();
    let start = take_columns(text, room / 2);
    let end = take_last_columns(text, room - start.width());
    format!("{start}{ellipsis}{end}")
}

/// The longest suffix of `text` at most `width` display columns wide, measured
/// in a single reverse pass over extended grapheme clusters without starting
/// on a standalone zero-width combining mark or variation selector.
fn take_last_columns(text: &str, width: usize) -> String {
    use unicode_segmentation::UnicodeSegmentation;
    use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

    let mut taken = 0usize;
    let mut start = text.len();
    for (offset, grapheme) in text.grapheme_indices(true).rev() {
        let grapheme_width = grapheme.width();
        if taken + grapheme_width > width {
            break;
        }
        taken += grapheme_width;
        if grapheme.chars().next().and_then(UnicodeWidthChar::width) != Some(0) {
            start = offset;
        }
    }
    text[start..].to_string()
}

/// One field of a live status line: a prefix that always stays whole, its
/// text and, when the text may be middle-ellipsized to make room, the
/// narrowest the text may become.
struct LiveField {
    prefix: String,
    text: String,
    min_columns: Option<usize>,
}

impl LiveField {
    fn whole(text: impl Into<String>) -> Self {
        Self {
            prefix: String::new(),
            text: text.into(),
            min_columns: None,
        }
    }

    fn shrinkable(text: impl Into<String>, min_columns: usize) -> Self {
        Self {
            prefix: String::new(),
            text: text.into(),
            min_columns: Some(min_columns),
        }
    }

    /// A field whose `prefix` stays whole while `text` may shrink.
    fn shrinkable_after(
        prefix: impl Into<String>,
        text: impl Into<String>,
        min_columns: usize,
    ) -> Self {
        Self {
            prefix: prefix.into(),
            text: text.into(),
            min_columns: Some(min_columns),
        }
    }

    fn width(&self) -> usize {
        use unicode_width::UnicodeWidthStr;

        self.prefix.width() + self.text.width()
    }
}

/// Picks the first of `layouts` (most to least informative) that fits
/// `budget` columns when its fields are joined by a separator
/// `separator_width` columns wide, shrinking its shrinkable fields left to
/// right down to their minimum. Returns no fields when none fits. Callers keep
/// the values that must always stay readable, such as time left, out of the
/// layouts and subtract their width from `budget`, so those are never cut.
fn first_fitting_layout(
    style: &StyleContext,
    layouts: Vec<Vec<LiveField>>,
    separator_width: usize,
    budget: usize,
) -> Vec<String> {
    use unicode_width::UnicodeWidthStr;

    for mut fields in layouts {
        let total = fields.iter().map(LiveField::width).sum::<usize>()
            + separator_width * fields.len().saturating_sub(1);
        let mut excess = total.saturating_sub(budget);
        for field in &mut fields {
            let Some(min_columns) = field.min_columns else {
                continue;
            };
            let width = field.text.width();
            let give = excess.min(width.saturating_sub(min_columns));
            if give > 0 {
                field.text = middle_ellipsis(style, &field.text, width - give);
                excess -= give;
            }
        }
        if excess == 0 {
            return fields
                .into_iter()
                .map(|field| format!("{}{}", field.prefix, field.text))
                .collect();
        }
    }
    Vec::new()
}

/// Columns a one-line step spinner (`step_style`) spends outside its message:
/// the spinner and its space, the step prefix, and a space plus the widest
/// compact elapsed value (`59m59s`).
fn step_message_budget(width: usize, prefix: &str) -> usize {
    use unicode_width::UnicodeWidthStr;

    width.saturating_sub(2 + prefix.width() + 1 + 6)
}

/// The longest prefix of `text` at most `width` display columns wide, measured
/// in a single pass over extended grapheme clusters without splitting
/// combining sequences or variation-selector emoji.
fn take_columns(text: &str, width: usize) -> String {
    use unicode_segmentation::UnicodeSegmentation;
    use unicode_width::UnicodeWidthStr;

    let mut taken = 0usize;
    let mut end = 0usize;
    for (offset, grapheme) in text.grapheme_indices(true) {
        let grapheme_width = grapheme.width();
        if taken + grapheme_width > width {
            break;
        }
        taken += grapheme_width;
        end = offset + grapheme.len();
    }
    text[..end].to_string()
}

fn truncate_line(line: &str) -> String {
    const MAX: usize = 100;
    if line.chars().count() <= MAX {
        return line.to_string();
    }
    let truncated: String = line.chars().take(MAX - 1).collect();
    format!("{truncated}…")
}

/// Whether a service needs image work (and therefore a progress row): remote
/// images are imported and prepared images are built; local images and the host
/// backend need nothing.
fn service_needs_image_work(plan: &RuntimePlan, index: usize) -> bool {
    let service = &plan.ordered_services[index];
    plan.runtime.backend != RuntimeBackend::Host
        && (service.prepare.is_some() || matches!(service.source, ImageSource::Remote(_)))
}

/// Number of services whose images the prepare step imports or builds.
#[must_use]
pub(crate) fn image_work_count(plan: &RuntimePlan) -> usize {
    (0..plan.ordered_services.len())
        .filter(|index| service_needs_image_work(plan, *index))
        .count()
}

/// Live per-service progress for the prepare step. Owns the whole prepare
/// display (header line plus one row per image) and is the [`PrepareReporter`]
/// the library streams sub-progress into. Finished services leave a persistent
/// `✓ name built (elapsed)` / `◐ name cached` line; plain mode prints the same
/// facts as `[done]`/`[cached]` lines plus heartbeats during long phases.
pub(crate) struct PrepareProgress {
    mode: ProgressMode,
    step: Option<StepIndex>,
    style: StyleContext,
    multi: Option<MultiProgress>,
    header: Option<ProgressBar>,
    services: RefCell<Vec<ServiceProgress>>,
    active: Cell<Option<usize>>,
    notices: RefCell<HashSet<String>>,
}

impl PrepareProgress {
    pub(crate) fn new(plan: &RuntimePlan, enabled: bool, verbose: bool) -> Self {
        Self::new_with_step(plan, enabled, None, verbose)
    }

    pub(crate) fn new_with_step(
        plan: &RuntimePlan,
        enabled: bool,
        step: Option<StepIndex>,
        verbose: bool,
    ) -> Self {
        let mut mode = detect_progress_mode(enabled);
        // In verbose mode the library streams raw tool output straight through, so
        // demote the spinner to plain phase lines to avoid fighting that output.
        if mode == ProgressMode::Spinner && verbose {
            mode = ProgressMode::Plain;
        }
        let style = StyleContext::stderr();
        let services = (0..plan.ordered_services.len())
            .filter(|index| service_needs_image_work(plan, *index))
            .map(|index| ServiceProgress {
                name: plan.ordered_services[index].name.clone(),
                bar: None,
                phase: String::new(),
                line: String::new(),
                bytes: 0,
                started: None,
                ended: None,
                state: ServiceState::Waiting,
                heartbeat: Heartbeat::new(),
            })
            .collect::<Vec<_>>();
        let mut progress = Self {
            mode,
            step,
            style,
            multi: None,
            header: None,
            services: RefCell::new(services),
            active: Cell::new(None),
            notices: RefCell::new(HashSet::new()),
        };
        if mode == ProgressMode::Spinner && !progress.attach_spinners() {
            progress.mode = ProgressMode::Plain;
        }
        progress
    }

    /// Creates the header and one idle row per image. Returns `false` when the
    /// draw target is hidden so the caller can fall back to plain lines.
    fn attach_spinners(&mut self) -> bool {
        let multi = make_multi_progress();
        if multi.is_hidden() {
            return false;
        }
        let total = self.services.borrow().len() as u64;
        let header = multi.add(ProgressBar::new(total));
        header.set_style(if total > 0 {
            spinner_style(
                &self.style,
                "{spinner:.cyan} {prefix:.dim}{wide_msg} {pos}/{len} images {elapsed_compact:.dim}",
                "{spinner} {prefix}{wide_msg} {pos}/{len} images {elapsed_compact}",
            )
        } else {
            step_style(&self.style)
        });
        header.set_prefix(step_prefix(self.step));
        if header.is_hidden() {
            return false;
        }
        let idle = spinner_style(
            &self.style,
            "    {prefix:<14.bold} {wide_msg}",
            "    {prefix:<14} {wide_msg}",
        );
        if total as usize <= MAX_IDLE_ROWS {
            for service in self.services.borrow_mut().iter_mut() {
                let bar = multi.add(ProgressBar::new_spinner());
                bar.set_style(idle.clone());
                bar.set_prefix(service_name_column(&self.style, &service.name));
                bar.set_message(self.style.muted("waiting"));
                service.bar = Some(bar);
            }
        }
        self.multi = Some(multi);
        self.header = Some(header);
        true
    }

    fn active_row_style(&self) -> ProgressStyle {
        spinner_style(
            &self.style,
            "    {prefix:<14.bold} {wide_msg} {elapsed_compact:>6.dim}",
            "    {prefix:<14} {wide_msg} {elapsed_compact:>6}",
        )
    }

    fn message_budget(&self) -> Option<usize> {
        self.style.max_width().map(service_message_budget)
    }

    fn index_of(&self, service: &str) -> Option<usize> {
        self.services
            .borrow()
            .iter()
            .position(|progress| progress.name == service)
    }

    fn render_row(&self, index: usize) {
        let services = self.services.borrow();
        let service = &services[index];
        if let Some(bar) = &service.bar {
            bar.set_message(service_bar_message(
                &self.style,
                &service.phase,
                &service.line,
                service.bytes,
                self.message_budget(),
            ));
        }
    }

    /// The persistent line for a finished service, or `None` while it runs.
    fn finished_line(&self, service: &ServiceProgress) -> Option<String> {
        let elapsed = service
            .elapsed()
            .map(|elapsed| format!(" ({})", format_elapsed(elapsed)))
            .unwrap_or_default();
        let style = &self.style;
        let line = match (self.mode, service.state) {
            (ProgressMode::Spinner, ServiceState::Built) => format!(
                "    {} {} built{}",
                style.success(style.glyph_ok()),
                service.name,
                style.muted(&elapsed)
            ),
            (ProgressMode::Spinner, ServiceState::Cached) => format!(
                "    {} {} cached",
                style.info(style.glyph_cached()),
                service.name
            ),
            (ProgressMode::Spinner, ServiceState::Failed) => format!(
                "    {} {} failed{}",
                style.danger(style.glyph_fail()),
                service.name,
                style.muted(&elapsed)
            ),
            (_, ServiceState::Built) => {
                format!(
                    "    [{}] {} built{elapsed}",
                    style.badge_done(),
                    service.name
                )
            }
            (_, ServiceState::Cached) => {
                format!("    [{}] {}", style.info("cached"), service.name)
            }
            (_, ServiceState::Failed) => {
                format!(
                    "    [{}] {} failed{elapsed}",
                    style.badge_fail(),
                    service.name
                )
            }
            (_, ServiceState::Waiting | ServiceState::Active) => return None,
        };
        Some(line)
    }

    /// Marks service `index` finished in `state`, printing its persistent line
    /// above the live rows (spinner) or as a plain line. A finished service is
    /// never the active one, so a later failure is not attributed to it.
    fn finish_service(&self, index: usize, state: ServiceState) {
        if self.active.get() == Some(index) {
            self.active.set(None);
        }
        let line = {
            let mut services = self.services.borrow_mut();
            let service = &mut services[index];
            if matches!(
                service.state,
                ServiceState::Built | ServiceState::Cached | ServiceState::Failed
            ) {
                return;
            }
            service.state = state;
            if service.started.is_some() && service.ended.is_none() {
                service.ended = Some(Instant::now());
            }
            if let Some(bar) = service.bar.take() {
                bar.finish_and_clear();
                if let Some(multi) = &self.multi {
                    multi.remove(&bar);
                }
            }
            drop(services);
            let services = self.services.borrow();
            self.finished_line(&services[index])
        };
        if let Some(header) = &self.header {
            header.inc(1);
        }
        if let Some(line) = line {
            self.print_line(&line);
        }
    }

    fn print_line(&self, line: &str) {
        match (&self.mode, &self.multi) {
            (ProgressMode::Hidden, _) => {}
            (ProgressMode::Spinner, Some(multi)) => {
                let _ = multi.println(line);
            }
            _ => write_stderr_line(line),
        }
    }

    /// A new service started work: any previously active service is done.
    fn switch_active(&self, index: usize) {
        if let Some(previous) = self.active.get()
            && previous != index
        {
            self.finish_service(previous, ServiceState::Built);
        }
        self.active.set(Some(index));
    }

    /// Runs the prepare operation, owning the surrounding `[run]`/`[done]`
    /// timing line and the per-service summary lines.
    pub(crate) fn run(
        &self,
        message: impl AsRef<str>,
        operation: impl FnOnce() -> anyhow::Result<PrepareSummary>,
    ) -> anyhow::Result<PrepareSummary> {
        let message = message.as_ref();
        let started = Instant::now();
        match self.mode {
            ProgressMode::Hidden => {}
            ProgressMode::Plain => write_plain_start(&self.style, message),
            ProgressMode::Spinner => {
                if let Some(header) = &self.header {
                    header.set_message(message.to_string());
                    header.enable_steady_tick(tick_interval(&self.style));
                }
            }
        }
        let result = operation();
        match &result {
            Ok(summary) => self.finish_from_summary(summary),
            Err(_) => {
                if let Some(active) = self.active.get() {
                    self.finish_service(active, ServiceState::Failed);
                }
            }
        }
        self.clear_live_rows();
        if self.mode != ProgressMode::Hidden {
            let outcome = if result.is_ok() {
                Outcome::Done
            } else {
                Outcome::Failed
            };
            write_stderr_line(&completion_line(
                &self.style,
                self.mode,
                outcome,
                self.step,
                message,
                started.elapsed(),
            ));
        }
        result
    }

    /// Settles every service from the authoritative summary: built images get
    /// a `built` line, cache hits a `cached` line, untouched local images none.
    fn finish_from_summary(&self, summary: &PrepareSummary) {
        for result in &summary.services {
            let Some(index) = self.index_of(&result.service_name) else {
                continue;
            };
            match result.runtime_image.action {
                ArtifactAction::Built => self.finish_service(index, ServiceState::Built),
                ArtifactAction::Reused => self.finish_service(index, ServiceState::Cached),
                ArtifactAction::Present => {}
            }
        }
    }

    /// Clears the header and any rows still drawn so the raw completion line is
    /// never appended onto a live bar (which corrupts indicatif's accounting).
    fn clear_live_rows(&self) {
        for service in self.services.borrow_mut().iter_mut() {
            if let Some(bar) = service.bar.take() {
                bar.finish_and_clear();
            }
        }
        if let Some(header) = &self.header {
            header.finish_and_clear();
        }
        if let Some(multi) = &self.multi {
            let _ = multi.clear();
        }
    }

    /// Plain-mode heartbeat for the active service during a long phase.
    fn plain_heartbeat(&self) {
        if self.mode != ProgressMode::Plain {
            return;
        }
        let Some(index) = self.active.get() else {
            return;
        };
        let line = {
            let mut services = self.services.borrow_mut();
            let service = &mut services[index];
            let Some(elapsed) = service.heartbeat.due(Instant::now()) else {
                return;
            };
            let mut detail = format_elapsed_compact(elapsed);
            if service.bytes > 0 {
                detail.push_str(&format!(", {} written", format_binary_bytes(service.bytes)));
            }
            format!("    {}: still {} ({detail})", service.name, service.phase)
        };
        write_stderr_line(&line);
    }
}

impl Drop for PrepareProgress {
    fn drop(&mut self) {
        if self.mode == ProgressMode::Spinner {
            self.clear_live_rows();
        }
    }
}

impl PrepareReporter for PrepareProgress {
    fn step_started(&self, service: &str, phase: &str) {
        let Some(index) = self.index_of(service) else {
            if self.mode == ProgressMode::Plain {
                write_stderr_line(&format!("    {service}: {phase}"));
            }
            return;
        };
        self.switch_active(index);
        {
            let mut services = self.services.borrow_mut();
            let progress = &mut services[index];
            progress.state = ServiceState::Active;
            progress.phase = phase.to_string();
            progress.line.clear();
            progress.bytes = 0;
            progress.started.get_or_insert_with(Instant::now);
            progress.heartbeat = Heartbeat::new();
            // With many images only the active service gets a row, added now.
            if progress.bar.is_none()
                && self.mode == ProgressMode::Spinner
                && let Some(multi) = &self.multi
            {
                let bar = multi.add(ProgressBar::new_spinner());
                bar.set_prefix(service_name_column(&self.style, &progress.name));
                progress.bar = Some(bar);
            }
            if let Some(bar) = &progress.bar {
                bar.set_style(self.active_row_style());
                bar.reset_elapsed();
                bar.enable_steady_tick(tick_interval(&self.style));
            }
        }
        match self.mode {
            ProgressMode::Spinner => self.render_row(index),
            ProgressMode::Plain => write_stderr_line(&format!("    {service}: {phase}")),
            ProgressMode::Hidden => {}
        }
    }

    fn step_output(&self, service: &str, line: &str) {
        let Some(index) = self.index_of(service) else {
            return;
        };
        self.services.borrow_mut()[index].line = truncate_line(line);
        if self.mode == ProgressMode::Spinner {
            self.render_row(index);
        } else {
            self.plain_heartbeat();
        }
    }

    fn step_bytes(&self, service: &str, bytes: u64) {
        let Some(index) = self.index_of(service) else {
            return;
        };
        self.services.borrow_mut()[index].bytes = bytes;
        if self.mode == ProgressMode::Spinner {
            self.render_row(index);
        } else {
            self.plain_heartbeat();
        }
    }

    fn step_completed(&self, service: &str) {
        if let Some(index) = self.index_of(service) {
            self.finish_service(index, ServiceState::Built);
        }
    }

    fn step_reused(&self, service: &str) {
        if let Some(index) = self.index_of(service) {
            self.finish_service(index, ServiceState::Cached);
        }
    }

    fn step_notice(&self, _service: &str, message: &str) {
        if self.mode == ProgressMode::Hidden
            || !self.notices.borrow_mut().insert(message.to_string())
        {
            return;
        }
        let line = format!("    note: {message}");
        let line = if self.mode == ProgressMode::Spinner {
            self.style.muted(&line)
        } else {
            line
        };
        self.print_line(&line);
    }

    fn tick(&self) {
        self.plain_heartbeat();
    }
}

// --- queue wait -----------------------------------------------------------

/// Live queue-wait status between `sbatch` and job start. Plain mode keeps the
/// historical `waiting for job N to start...` / `queue state: ...` lines and
/// adds heartbeats; spinner mode shows the state, translated pending reason,
/// and Slurm's start estimate on one live line with persistent transition
/// lines above it.
pub(crate) struct QueueWaitProgress {
    mode: ProgressMode,
    step: Option<StepIndex>,
    style: StyleContext,
    pb: RefCell<Option<ProgressBar>>,
    heartbeat: Cell<Heartbeat>,
    last_state: RefCell<Option<String>>,
}

impl QueueWaitProgress {
    pub(crate) fn new(enabled: bool, step: Option<StepIndex>) -> Self {
        Self {
            mode: detect_progress_mode(enabled),
            step,
            style: StyleContext::stderr(),
            pb: RefCell::new(None),
            heartbeat: Cell::new(Heartbeat::new()),
            last_state: RefCell::new(None),
        }
    }

    /// The most recent scheduler state seen (`PENDING` before the first poll).
    #[must_use]
    pub(crate) fn last_state(&self) -> String {
        self.last_state
            .borrow()
            .clone()
            .unwrap_or_else(|| "PENDING".to_string())
    }

    fn println(&self, line: &str) {
        match (self.mode, self.pb.borrow().as_ref()) {
            (ProgressMode::Hidden, _) => {}
            (ProgressMode::Spinner, Some(pb)) => pb.println(line),
            _ => write_stderr_line(line),
        }
    }

    fn state_lines(&self, update: &QueueWaitUpdate<'_>) -> Vec<String> {
        let status = update.status;
        let mut lines = vec![format!(
            "queue state: {} ({})",
            status.state,
            scheduler_source_label(status.source)
        )];
        if let Some(detail) = &status.detail {
            lines.push(format!("note: {detail}"));
        }
        lines.extend(queue_diagnostic_lines(update.diagnostics));
        lines
    }

    fn live_message(&self, update: &QueueWaitUpdate<'_>) -> String {
        let style = &self.style;
        let separator = format!(" {} ", style.glyph_separator());
        let mut parts = vec![format!(
            "job {} {}",
            update.job_id,
            style.scheduler_state(&update.status.state)
        )];
        if let Some(diagnostics) = update.diagnostics {
            if let Some(reason) = &diagnostics.pending_reason {
                match translate_pending_reason(reason) {
                    Some(explanation) => {
                        parts.push(format!("{reason} {} {explanation}", style.glyph_dash()))
                    }
                    None => parts.push(reason.clone()),
                }
            }
            if let Some(start) = &diagnostics.start_time {
                parts.push(format!("est. start {start}"));
            }
        }
        parts.join(&separator)
    }

    fn ensure_spinner(&self) {
        if self.mode != ProgressMode::Spinner || self.pb.borrow().is_some() {
            return;
        }
        if let Some(pb) = new_step_spinner(&self.style, self.step, "waiting for the scheduler") {
            *self.pb.borrow_mut() = Some(pb);
        }
    }

    /// Heartbeat for line-oriented output (plain mode, or a spinner that fell
    /// back to lines because its draw target was hidden).
    fn plain_heartbeat(&self, update: &QueueWaitUpdate<'_>) {
        if self.mode == ProgressMode::Hidden || self.pb.borrow().is_some() {
            return;
        }
        let mut heartbeat = self.heartbeat.get();
        let due = heartbeat.due(Instant::now());
        self.heartbeat.set(heartbeat);
        if due.is_none() {
            return;
        }
        let mut detail = update.status.state.clone();
        if let Some(reason) = update
            .diagnostics
            .and_then(|diagnostics| diagnostics.pending_reason.as_deref())
        {
            detail.push_str(&format!(", {reason}"));
        }
        // Deliberately not "still PENDING": that phrase is reserved for the
        // one-time --queue-warn-after warning.
        write_stderr_line(&format!(
            "  still queued ({detail}) after {}",
            format_elapsed_compact(update.waited)
        ));
    }
}

impl QueueWaitReporter for QueueWaitProgress {
    fn on_waiting(&self, job_id: &str) {
        match self.mode {
            ProgressMode::Hidden => {}
            ProgressMode::Plain => {
                write_stderr_line(&format!("waiting for job {job_id} to start..."))
            }
            ProgressMode::Spinner => {
                self.ensure_spinner();
                if self.pb.borrow().is_none() {
                    write_stderr_line(&format!("waiting for job {job_id} to start..."));
                } else {
                    self.println(
                        &self
                            .style
                            .muted(&format!("waiting for job {job_id} to start...")),
                    );
                }
            }
        }
    }

    fn on_state_change(&self, update: &QueueWaitUpdate<'_>) {
        *self.last_state.borrow_mut() = Some(update.status.state.clone());
        if self.mode == ProgressMode::Hidden {
            return;
        }
        self.heartbeat.set(Heartbeat::new());
        let spinner = self.pb.borrow().is_some();
        for (index, line) in self.state_lines(update).into_iter().enumerate() {
            if spinner && index == 0 {
                let glyph = self
                    .style
                    .scheduler_state_glyph(&update.status.state)
                    .map(|glyph| format!("{glyph} "))
                    .unwrap_or_default();
                self.println(&format!("{glyph}{line}"));
            } else {
                self.println(&line);
            }
        }
        if let Some(pb) = self.pb.borrow().as_ref() {
            pb.set_message(self.live_message(update));
        }
    }

    fn on_reason_change(&self, update: &QueueWaitUpdate<'_>) {
        if self.mode == ProgressMode::Hidden {
            return;
        }
        for line in queue_diagnostic_lines(update.diagnostics) {
            self.println(&line);
        }
        if let Some(pb) = self.pb.borrow().as_ref() {
            pb.set_message(self.live_message(update));
        }
    }

    fn on_tick(&self, update: &QueueWaitUpdate<'_>) {
        match self.pb.borrow().as_ref() {
            Some(pb) => pb.set_message(self.live_message(update)),
            None => self.plain_heartbeat(update),
        }
    }

    fn on_pending_warning(&self, message: &str) {
        if self.mode == ProgressMode::Hidden {
            return;
        }
        match self.pb.borrow().as_ref() {
            Some(pb) => pb.suspend(|| crate::diagnostics::warn(message)),
            None => crate::diagnostics::warn(message),
        }
    }

    fn on_done(&self, status: &SchedulerStatus) {
        let Some(pb) = self.pb.borrow_mut().take() else {
            return;
        };
        let elapsed = pb.elapsed();
        pb.finish_and_clear();
        let outcome = if status.failed {
            Outcome::Failed
        } else {
            Outcome::Done
        };
        let verb = if JobState::parse(&status.state) == JobState::Running {
            "started"
        } else {
            "left the queue"
        };
        write_stderr_line(&completion_line(
            &self.style,
            self.mode,
            outcome,
            self.step,
            &format!("job {verb} ({})", status.state),
            elapsed,
        ));
    }
}

impl Drop for QueueWaitProgress {
    fn drop(&mut self) {
        if let Some(pb) = self.pb.borrow_mut().take() {
            pb.finish_and_clear();
        }
    }
}

// --- bounded waits --------------------------------------------------------

/// Progress for a bounded wait with a known deadline (`test --submit`,
/// `preflight --fs-probes`, `doctor mpi-smoke --submit`): a live phase plus a
/// countdown to the timeout. Plain mode prints phase changes and heartbeats.
pub(crate) struct WaitProgress {
    mode: ProgressMode,
    style: StyleContext,
    label: String,
    started: Instant,
    deadline: Option<Instant>,
    phase: RefCell<String>,
    pb: Option<ProgressBar>,
    heartbeat: Cell<Heartbeat>,
    finished: Cell<bool>,
}

impl WaitProgress {
    pub(crate) fn new(enabled: bool, label: impl Into<String>, timeout: Option<Duration>) -> Self {
        let label = label.into();
        let style = StyleContext::stderr();
        let started = Instant::now();
        let (mode, pb) = match detect_progress_mode(enabled) {
            ProgressMode::Hidden => (ProgressMode::Hidden, None),
            ProgressMode::Plain => {
                write_plain_start(&style, &label);
                (ProgressMode::Plain, None)
            }
            ProgressMode::Spinner => match new_step_spinner(&style, None, &label) {
                Some(pb) => (ProgressMode::Spinner, Some(pb)),
                None => {
                    write_plain_start(&style, &label);
                    (ProgressMode::Plain, None)
                }
            },
        };
        Self {
            mode,
            style,
            label,
            started,
            deadline: timeout.and_then(|timeout| started.checked_add(timeout)),
            phase: RefCell::new(String::new()),
            pb,
            heartbeat: Cell::new(Heartbeat::new()),
            finished: Cell::new(false),
        }
    }

    fn remaining_text(&self) -> Option<String> {
        let deadline = self.deadline?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        Some(format!("{} left", format_elapsed_compact(remaining)))
    }

    fn live_message(&self) -> String {
        wait_live_message(
            &self.style,
            &self.label,
            &self.phase.borrow(),
            self.remaining_text().as_deref(),
            self.style.max_width(),
        )
    }

    /// Switches the live phase; plain mode prints each new phase once.
    pub(crate) fn set_phase(&self, phase: impl Into<String>) {
        let phase = phase.into();
        if *self.phase.borrow() == phase {
            self.tick();
            return;
        }
        *self.phase.borrow_mut() = phase.clone();
        self.heartbeat.set(Heartbeat::new());
        match (&self.pb, self.mode) {
            (Some(pb), _) => pb.set_message(self.live_message()),
            (None, ProgressMode::Plain) => {
                let remaining = self
                    .remaining_text()
                    .map(|remaining| format!(" ({remaining})"))
                    .unwrap_or_default();
                write_stderr_line(&format!("    {phase}{remaining}"));
            }
            (None, _) => {}
        }
    }

    /// Refreshes the countdown; plain mode emits a heartbeat when one is due.
    pub(crate) fn tick(&self) {
        match (&self.pb, self.mode) {
            (Some(pb), _) => pb.set_message(self.live_message()),
            (None, ProgressMode::Plain) => {
                let mut heartbeat = self.heartbeat.get();
                let due = heartbeat.due(Instant::now());
                self.heartbeat.set(heartbeat);
                if due.is_some() {
                    let phase = self.phase.borrow();
                    let what = if phase.is_empty() {
                        self.label.as_str()
                    } else {
                        phase.as_str()
                    };
                    let mut detail = format_elapsed_compact(self.started.elapsed());
                    if let Some(remaining) = self.remaining_text() {
                        detail.push_str(&format!(", {remaining}"));
                    }
                    write_stderr_line(&format!("    still {what} ({detail})"));
                }
            }
            (None, _) => {}
        }
    }

    /// Prints a persistent line (above the spinner in spinner mode).
    pub(crate) fn println(&self, line: &str) {
        match (&self.pb, self.mode) {
            (_, ProgressMode::Hidden) => {}
            (Some(pb), _) => pb.println(line),
            (None, _) => write_stderr_line(line),
        }
    }

    /// Ends the wait with a `[done]`/`[fail]` line.
    pub(crate) fn finish(&self, success: bool) {
        if self.finished.replace(true) {
            return;
        }
        if let Some(pb) = &self.pb {
            pb.finish_and_clear();
        }
        if self.mode != ProgressMode::Hidden {
            write_stderr_line(&completion_line(
                &self.style,
                self.mode,
                if success {
                    Outcome::Done
                } else {
                    Outcome::Failed
                },
                None,
                &self.label,
                self.started.elapsed(),
            ));
        }
    }
}

impl Drop for WaitProgress {
    fn drop(&mut self) {
        if let Some(pb) = &self.pb {
            pb.finish_and_clear();
        }
    }
}

/// The live line of a [`WaitProgress`]: `{label} · {phase} · {time left}`.
/// On a terminal `width` columns wide the time left always stays whole; the
/// label shrinks and then gives way before the phase does. Piped output keeps
/// every field whole.
fn wait_live_message(
    style: &StyleContext,
    label: &str,
    phase: &str,
    remaining: Option<&str>,
    width: Option<usize>,
) -> String {
    use unicode_width::UnicodeWidthStr;

    let separator = format!(" {} ", style.glyph_separator());
    let mut parts = match width {
        Some(width) => {
            let pinned = remaining.map_or(0, |remaining| remaining.width() + separator.width());
            let budget = step_message_budget(width, "").saturating_sub(pinned);
            let mut layouts = vec![vec![LiveField::shrinkable(label, 12)]];
            if !phase.is_empty() {
                layouts = vec![
                    vec![
                        LiveField::shrinkable(label, 12),
                        LiveField::shrinkable(phase, 12),
                    ],
                    vec![LiveField::shrinkable(phase, 12)],
                ];
            }
            first_fitting_layout(style, layouts, separator.width(), budget)
        }
        None => [label, phase]
            .into_iter()
            .filter(|field| !field.is_empty())
            .map(str::to_string)
            .collect(),
    };
    if let Some(remaining) = remaining {
        parts.push(style.muted(remaining));
    }
    parts.join(&separator)
}

/// Borrowed fields formatted into a live filesystem-probe status line.
struct FsProbeLine<'a> {
    step_prefix: &'a str,
    step_message: &'a str,
    probe: &'a str,
    path: &'a str,
    job_id: Option<&'a str>,
    remaining: &'a str,
}

/// The live line of a filesystem probe inside its preflight step:
/// `{step} · fs probe i/n: {label} {path} · job {id} · {time left}`. On a
/// terminal the time left always stays whole: the probe target is
/// middle-ellipsized first (its full text is printed once above the live
/// line), then the step message gives way, then the target, then the job id.
fn fs_probe_live_message(
    style: &StyleContext,
    line: &FsProbeLine<'_>,
    width: Option<usize>,
) -> String {
    use unicode_width::UnicodeWidthStr;

    let separator = format!(" {} ", style.glyph_separator());
    let job = line.job_id.map(|job_id| format!("job {job_id}"));
    let probe_prefix = if line.probe.is_empty() || line.path.is_empty() {
        line.probe.to_string()
    } else {
        format!("{} ", line.probe)
    };
    let mut parts = match width {
        Some(width) => {
            let budget = step_message_budget(width, line.step_prefix)
                .saturating_sub(line.remaining.width() + separator.width());
            let with_job = |mut fields: Vec<LiveField>| {
                fields.extend(job.as_deref().map(LiveField::whole));
                fields
            };
            // The probe position and label stay whole; only the path shrinks,
            // keeping its first and last directories.
            let layouts = vec![
                with_job(vec![
                    LiveField::whole(line.step_message),
                    LiveField::shrinkable_after(probe_prefix.as_str(), line.path, 16),
                ]),
                with_job(vec![LiveField::shrinkable_after(
                    probe_prefix.as_str(),
                    line.path,
                    12,
                )]),
                with_job(vec![LiveField::whole(line.probe)]),
                with_job(Vec::new()),
            ];
            first_fitting_layout(style, layouts, separator.width(), budget)
        }
        None => [
            Some(line.step_message.to_string()),
            Some(format!("{probe_prefix}{}", line.path)),
            job,
        ]
        .into_iter()
        .flatten()
        .collect(),
    };
    parts.push(style.muted(line.remaining));
    parts.join(&separator)
}

// --- filesystem probes ----------------------------------------------------

/// Reports `preflight --fs-probes` through the surrounding preflight step:
/// spinner mode extends the step's live message with the probe position,
/// target, job id, and countdown; plain mode prints one line per probe and per
/// submitted job, plus heartbeats while a probe job waits in the queue.
pub(crate) struct FsProbeProgress<'a> {
    step: &'a ProgressStep,
    timeout: Duration,
    /// The running probe: its position and label, and its target path.
    current: RefCell<(String, String)>,
    job_id: RefCell<Option<String>>,
    started: Cell<Instant>,
    heartbeat: Cell<Heartbeat>,
}

impl<'a> FsProbeProgress<'a> {
    /// `timeout` is the per-probe deadline shown as a countdown.
    pub(crate) fn new(step: &'a ProgressStep, timeout: Duration) -> Self {
        Self {
            step,
            timeout,
            current: RefCell::new((String::new(), String::new())),
            job_id: RefCell::new(None),
            started: Cell::new(Instant::now()),
            heartbeat: Cell::new(Heartbeat::new()),
        }
    }

    fn remaining(&self) -> Duration {
        self.timeout.saturating_sub(self.started.get().elapsed())
    }

    fn refresh(&self) {
        let style = &self.step.style;
        let current = self.current.borrow();
        let prefix = step_prefix(self.step.step);
        let job_id = self.job_id.borrow();
        let remaining = format!("{} left", format_elapsed_compact(self.remaining()));
        self.step.set_message(fs_probe_live_message(
            style,
            &FsProbeLine {
                step_prefix: &prefix,
                step_message: &self.step.message,
                probe: &current.0,
                path: &current.1,
                job_id: job_id.as_deref(),
                remaining: &remaining,
            },
            style.max_width(),
        ));
    }
}

impl hpc_compose::preflight::FsProbeReporter for FsProbeProgress<'_> {
    fn probe_started(&self, index: usize, total: usize, label: &str, path: &std::path::Path) {
        let probe = format!("fs probe {index}/{total}: {label}");
        let path = path.display().to_string();
        let headline = format!("{probe} {path}");
        *self.current.borrow_mut() = (probe, path);
        *self.job_id.borrow_mut() = None;
        self.started.set(Instant::now());
        self.heartbeat.set(Heartbeat::new());
        // The full target once, above the live line that may shorten its path.
        self.step.println(&format!("    {headline}"));
        self.refresh();
    }

    fn probe_submitted(&self, job_id: &str) {
        *self.job_id.borrow_mut() = Some(job_id.to_string());
        self.step
            .println(&format!("      submitted probe job {job_id}"));
        self.refresh();
    }

    fn probe_waiting(&self) {
        if self.step.mode != ProgressMode::Plain {
            self.refresh();
            return;
        }
        let mut heartbeat = self.heartbeat.get();
        let due = heartbeat.due(Instant::now());
        self.heartbeat.set(heartbeat);
        if let Some(elapsed) = due {
            let job = self
                .job_id
                .borrow()
                .as_deref()
                .map(|job_id| format!(" {job_id}"))
                .unwrap_or_default();
            write_stderr_line(&format!(
                "      still waiting for probe job{job} ({}, {} left)",
                format_elapsed_compact(elapsed),
                format_elapsed_compact(self.remaining())
            ));
        }
    }
}

// --- counted checks -------------------------------------------------------

/// Progress over a known number of quick checks (`doctor`). Spinner mode
/// shows `label: item {pos}/{len}` with a live elapsed column; plain mode
/// prints only `[run]` and `[done]` around the whole run.
pub(crate) struct CountedProgress {
    mode: ProgressMode,
    style: StyleContext,
    label: String,
    started: Instant,
    started_items: Cell<u64>,
    pb: Option<ProgressBar>,
    finished: Cell<bool>,
}

impl CountedProgress {
    pub(crate) fn new(enabled: bool, label: impl Into<String>, total: usize) -> Self {
        let label = label.into();
        let style = StyleContext::stderr();
        let (mode, pb) = match detect_progress_mode(enabled) {
            ProgressMode::Hidden => (ProgressMode::Hidden, None),
            ProgressMode::Plain => {
                write_plain_start(&style, &label);
                (ProgressMode::Plain, None)
            }
            ProgressMode::Spinner => {
                let pb = make_bar(total as u64);
                if pb.is_hidden() {
                    write_plain_start(&style, &label);
                    (ProgressMode::Plain, None)
                } else {
                    pb.set_style(spinner_style(
                        &style,
                        "{spinner:.cyan} {wide_msg} {pos}/{len} {elapsed_compact:.dim}",
                        "{spinner} {wide_msg} {pos}/{len} {elapsed_compact}",
                    ));
                    pb.set_message(label.clone());
                    pb.enable_steady_tick(tick_interval(&style));
                    (ProgressMode::Spinner, Some(pb))
                }
            }
        };
        Self {
            mode,
            style,
            label,
            started: Instant::now(),
            started_items: Cell::new(0),
            pb,
            finished: Cell::new(false),
        }
    }

    /// Marks the next item as running: `{pos}` counts the items started so far.
    pub(crate) fn start_item(&self, item: &str) {
        let position = self.started_items.get() + 1;
        self.started_items.set(position);
        if let Some(pb) = &self.pb {
            pb.set_position(position);
            pb.set_message(format!("{}: {item}", self.label));
        }
    }

    /// Ends the run with a `[done]`/`[fail]` line.
    pub(crate) fn finish(&self, success: bool) {
        if self.finished.replace(true) {
            return;
        }
        if let Some(pb) = &self.pb {
            pb.finish_and_clear();
        }
        if self.mode != ProgressMode::Hidden {
            let outcome = if success {
                Outcome::Done
            } else {
                Outcome::Failed
            };
            write_stderr_line(&completion_line(
                &self.style,
                self.mode,
                outcome,
                None,
                &self.label,
                self.started.elapsed(),
            ));
        }
    }
}

impl Drop for CountedProgress {
    fn drop(&mut self) {
        if let Some(pb) = &self.pb {
            pb.finish_and_clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_progress_mode_covers_tty_ci_term_and_no_color() {
        use ProgressMode::{Hidden, Plain, Spinner};
        let xterm = Some("xterm-256color");
        // (enabled, tty, TERM, CI, NO_COLOR) -> mode
        let cases = [
            ((true, true, xterm, None, None), Spinner),
            ((true, false, xterm, None, None), Plain),
            ((true, true, xterm, None, Some("1")), Plain),
            ((true, true, xterm, None, Some("")), Spinner),
            ((true, true, Some("dumb"), None, None), Plain),
            ((true, true, None, None, None), Plain),
            ((true, true, Some(""), None, None), Plain),
            ((true, true, xterm, Some("true"), None), Plain),
            ((true, true, xterm, Some(""), None), Spinner),
            ((false, true, xterm, None, None), Hidden),
            ((false, false, Some("dumb"), Some("1"), Some("1")), Hidden),
        ];
        for ((enabled, tty, term, ci, no_color), expected) in cases {
            assert_eq!(
                resolve_progress_mode(enabled, tty, term, ci, no_color),
                expected,
                "enabled={enabled} tty={tty} TERM={term:?} CI={ci:?} NO_COLOR={no_color:?}"
            );
        }
    }

    #[test]
    fn progress_reporter_run_result_covers_success_and_failure() {
        let hidden = ProgressReporter {
            mode: ProgressMode::Hidden,
            step: None,
        };
        let ok = hidden
            .run_result("ok", || -> Result<_, &'static str> { Ok(7) })
            .expect("success result");
        assert_eq!(ok, 7);
        let err = hidden
            .run_result("err", || -> Result<(), &'static str> { Err("boom") })
            .expect_err("failure result");
        assert_eq!(err, "boom");
        assert!(!hidden.enabled());
    }

    #[test]
    fn progress_step_helpers_cover_plain_spinner_and_hidden_paths() {
        let plain = ProgressStep::new(ProgressMode::Plain, None, "plain".into());
        assert!(plain.pb.is_none());
        assert!(!plain.finished);
        plain.finish();

        // Unit tests never run on a terminal, so a requested spinner is hidden
        // by indicatif and must demote to plain lines instead of vanishing.
        let spinner = ProgressStep::new(ProgressMode::Spinner, None, "spinner".into());
        if spinner.pb.is_none() {
            assert_eq!(spinner.mode, ProgressMode::Plain);
        }
        spinner.fail();

        let hidden = ProgressStep::new(ProgressMode::Hidden, None, "hidden".into());
        hidden.finish();
    }

    #[test]
    fn completion_lines_keep_plain_badges_and_use_glyphs_for_spinners() {
        let style = StyleContext::for_test(false, true);
        let step = Some(StepIndex { index: 3, total: 5 });
        let elapsed = Duration::from_millis(1_500);
        assert_eq!(
            completion_line(
                &style,
                ProgressMode::Plain,
                Outcome::Done,
                step,
                "Rendering",
                elapsed
            ),
            "[done] Rendering (1.5s)"
        );
        assert_eq!(
            completion_line(
                &style,
                ProgressMode::Plain,
                Outcome::Failed,
                None,
                "Submit",
                elapsed
            ),
            "[fail] Submit (1.5s)"
        );
        assert_eq!(
            completion_line(
                &style,
                ProgressMode::Plain,
                Outcome::Checked,
                None,
                "Preflight",
                elapsed
            ),
            "[checked] Preflight (1.5s)"
        );
        assert_eq!(
            completion_line(
                &style,
                ProgressMode::Spinner,
                Outcome::Done,
                step,
                "Rendering",
                elapsed
            ),
            "\u{2713} [3/5] Rendering (1.5s)"
        );
        let ascii = StyleContext::for_test(false, false);
        assert_eq!(
            completion_line(
                &ascii,
                ProgressMode::Spinner,
                Outcome::Failed,
                None,
                "Submit",
                elapsed
            ),
            "x Submit (1.5s)"
        );
    }

    #[test]
    fn format_elapsed_covers_subsecond_seconds_and_minutes() {
        assert_eq!(format_elapsed(Duration::from_millis(345)), "345ms");
        assert_eq!(format_elapsed(Duration::from_millis(1500)), "1.5s");
        assert_eq!(format_elapsed(Duration::from_secs(125)), "2m05s");
    }

    #[test]
    fn elapsed_compact_uses_whole_units() {
        assert_eq!(format_elapsed_compact(Duration::from_millis(999)), "0s");
        assert_eq!(format_elapsed_compact(Duration::from_secs(14)), "14s");
        assert_eq!(format_elapsed_compact(Duration::from_secs(125)), "2m05s");
        assert_eq!(format_elapsed_compact(Duration::from_secs(3_725)), "1h02m");
    }

    #[test]
    fn plain_heartbeats_follow_30s_then_minutely_then_five_minute_cadence() {
        let mut beats = Vec::new();
        let mut previous = None;
        for _ in 0..14 {
            let next = next_heartbeat(previous);
            beats.push(next.as_secs());
            previous = Some(next);
        }
        assert_eq!(
            beats,
            vec![
                30, 90, 150, 210, 270, 330, 390, 450, 510, 570, 630, 930, 1230, 1530
            ]
        );

        let start = Instant::now();
        let mut heartbeat = Heartbeat {
            started: start,
            last: None,
            fixed_interval: None,
        };
        assert_eq!(heartbeat.due(start + Duration::from_secs(29)), None);
        assert!(heartbeat.due(start + Duration::from_secs(31)).is_some());
        assert_eq!(heartbeat.due(start + Duration::from_secs(60)), None);
        assert!(heartbeat.due(start + Duration::from_secs(91)).is_some());
    }

    #[test]
    fn heartbeat_after_a_long_pause_fires_once_instead_of_catching_up() {
        let start = Instant::now();
        let mut heartbeat = Heartbeat {
            started: start,
            last: None,
            fixed_interval: None,
        };
        let resumed = start + Duration::from_secs(20 * 60);
        assert_eq!(heartbeat.due(resumed), Some(Duration::from_secs(20 * 60)));
        for later in [1, 60, 299] {
            assert_eq!(
                heartbeat.due(resumed + Duration::from_secs(later)),
                None,
                "no catch-up beat {later}s after the resumed one"
            );
        }
        assert!(heartbeat.due(resumed + Duration::from_secs(300)).is_some());

        let interval = Duration::from_millis(100);
        let mut fixed = Heartbeat {
            started: start,
            last: None,
            fixed_interval: Some(interval),
        };
        let resumed = start + 50 * interval;
        assert!(fixed.due(resumed).is_some());
        assert_eq!(fixed.due(resumed + Duration::from_millis(1)), None);
        assert_eq!(
            fixed.due(resumed + interval - Duration::from_millis(1)),
            None
        );
        assert!(fixed.due(resumed + interval).is_some());
    }

    #[test]
    fn truncate_to_width_never_exceeds_narrow_widths() {
        use unicode_width::UnicodeWidthStr;

        let ascii = StyleContext::for_test(false, false);
        let unicode = StyleContext::for_test(false, true);
        assert_eq!(truncate_to_width(&ascii, "importing", 2), "..");
        assert_eq!(truncate_to_width(&ascii, "importing", 4), "i...");
        assert_eq!(truncate_to_width(&unicode, "importing", 0), "");
        assert_eq!(truncate_to_width(&unicode, "importing", 1), "\u{2026}");
        for style in [&ascii, &unicode] {
            for text in [
                "importing docker://pytorch",
                "数据数据数据数据",
                "3.0 GiB written",
            ] {
                for width in 0..=32 {
                    let cut = truncate_to_width(style, text, width);
                    assert!(cut.width() <= width, "{cut:?} is wider than {width}");
                }
            }
        }
    }

    #[test]
    fn service_bar_message_fits_every_narrow_budget_and_keeps_bytes_longest() {
        use unicode_width::UnicodeWidthStr;

        let long_phase = "importing docker://registry.example.org/team/image:2026.12";
        let long_line = "Fetching image layer sha256:0123456789abcdef (37/112)";
        for style in [
            StyleContext::for_test(false, true),
            StyleContext::for_test(false, false),
        ] {
            for (phase, line, bytes) in [
                (long_phase, long_line, 3 * 1024 * 1024 * 1024),
                (long_phase, "", 2048),
                (long_phase, long_line, 0),
                ("", "", 0),
                ("数据数据数据数据", "", 512 * 1024 * 1024),
            ] {
                let written =
                    (bytes > 0).then(|| format!("{} written", format_binary_bytes(bytes)));
                for budget in 0..=80 {
                    let message = service_bar_message(&style, phase, line, bytes, Some(budget));
                    assert!(
                        message.width() <= budget,
                        "{message:?} is {} columns, budget {budget}",
                        message.width()
                    );
                    if let Some(written) = &written
                        && written.width() <= budget
                    {
                        assert!(
                            message.contains(written.as_str()),
                            "bytes dropped at budget {budget}: {message:?}"
                        );
                    }
                    let size = format_binary_bytes(bytes);
                    if bytes > 0 && size.width() <= budget {
                        assert!(
                            message.contains(size.as_str()),
                            "size dropped at budget {budget}: {message:?}"
                        );
                    }
                }
            }
        }
    }

    fn hidden_prepare_progress(names: &[&str]) -> PrepareProgress {
        let services = names
            .iter()
            .map(|name| ServiceProgress {
                name: (*name).to_string(),
                bar: None,
                phase: String::new(),
                line: String::new(),
                bytes: 0,
                started: None,
                ended: None,
                state: ServiceState::Waiting,
                heartbeat: Heartbeat::new(),
            })
            .collect();
        PrepareProgress {
            mode: ProgressMode::Hidden,
            step: None,
            style: StyleContext::for_test(false, false),
            multi: None,
            header: None,
            services: RefCell::new(services),
            active: Cell::new(None),
            notices: RefCell::new(HashSet::new()),
        }
    }

    fn service_states(progress: &PrepareProgress) -> Vec<(String, ServiceState)> {
        progress
            .services
            .borrow()
            .iter()
            .map(|service| (service.name.clone(), service.state))
            .collect()
    }

    #[test]
    fn prepare_failure_after_a_service_settles_is_not_blamed_on_that_service() {
        use ServiceState::{Built, Cached, Failed, Waiting};

        // `worker` fails before reporting any event of its own.
        let progress = hidden_prepare_progress(&["api", "worker"]);
        let result = progress.run("Preparing images", || {
            progress.step_started("api", "importing docker://api");
            progress.step_completed("api");
            Err(anyhow::anyhow!("worker image is missing"))
        });
        assert!(result.is_err());
        assert_eq!(
            service_states(&progress),
            [("api".to_string(), Built), ("worker".to_string(), Waiting)]
        );

        let progress = hidden_prepare_progress(&["api", "worker"]);
        let result = progress.run("Preparing images", || {
            progress.step_started("api", "waiting for another hpc-compose build");
            progress.step_reused("api");
            Err(anyhow::anyhow!("worker image is missing"))
        });
        assert!(result.is_err());
        assert_eq!(
            service_states(&progress),
            [("api".to_string(), Cached), ("worker".to_string(), Waiting)]
        );

        // The service still running when prepare fails is the one blamed.
        let progress = hidden_prepare_progress(&["api", "worker"]);
        let result = progress.run("Preparing images", || {
            progress.step_started("api", "importing docker://api");
            progress.step_completed("api");
            progress.step_started("worker", "importing docker://worker");
            Err(anyhow::anyhow!("worker import failed"))
        });
        assert!(result.is_err());
        assert_eq!(
            service_states(&progress),
            [("api".to_string(), Built), ("worker".to_string(), Failed)]
        );
    }

    #[test]
    fn service_bar_message_never_bakes_in_elapsed_time() {
        let style = StyleContext::for_test(false, true);
        assert_eq!(service_bar_message(&style, "", "", 0, None), "waiting");
        assert_eq!(
            service_bar_message(&style, "importing docker://pytorch", "", 0, None),
            "importing docker://pytorch"
        );
        assert_eq!(
            service_bar_message(
                &style,
                "importing docker://pytorch",
                "Parsing layer 3/12",
                512 * 1024 * 1024,
                None,
            ),
            "importing docker://pytorch \u{b7} 512.0 MiB written \u{b7} Parsing layer 3/12"
        );
        let ascii = StyleContext::for_test(false, false);
        assert_eq!(
            service_bar_message(&ascii, "exporting", "", 2048, None),
            "exporting - 2.0 KiB written"
        );
    }

    #[test]
    fn service_rows_fit_80_columns_with_bytes_and_elapsed_visible() {
        use unicode_width::UnicodeWidthStr;

        let style = StyleContext::for_test(false, true);
        let budget = service_message_budget(80);
        assert_eq!(budget, 80 - SERVICE_ROW_OVERHEAD);
        let long_phase =
            "importing docker://registry.example.org/team/very-long-image-name:2026.12-cuda12.4";
        let long_line = "Fetching image layer sha256:0123456789abcdef0123456789abcdef (37/112)";
        for (phase, line, bytes) in [
            (long_phase, long_line, 3 * 1024 * 1024 * 1024),
            (long_phase, "", 0),
            ("importing docker://vllm", long_line, 1024 * 1024),
            ("exporting prepared image", "", 0),
        ] {
            let message = service_bar_message(&style, phase, line, bytes, Some(budget));
            assert!(
                message.width() <= budget,
                "{message:?} is {} columns, budget {budget}",
                message.width()
            );
            if bytes > 0 {
                assert!(message.contains("written"), "bytes dropped: {message:?}");
            }
            // The full row (indent, name column, message, elapsed column)
            // fits on 80 columns, so the right-pinned elapsed is never cut.
            let row = format!("    {:<14} {message} {:>6}", "trainer", "12m05s");
            assert!(row.width() <= 80, "row overflows: {row:?}");
            assert!(row.ends_with("12m05s"));
        }
    }

    #[test]
    fn middle_ellipsis_keeps_both_ends_and_never_exceeds_width() {
        use unicode_width::UnicodeWidthStr;

        let unicode = StyleContext::for_test(false, true);
        let ascii = StyleContext::for_test(false, false);
        let worker = "distributed-evaluation-long-context-tensor-parallel-worker-17";
        assert_eq!(
            middle_ellipsis(&unicode, worker, 14),
            "distri\u{2026}rker-17"
        );
        assert_eq!(middle_ellipsis(&ascii, worker, 14), "distr...ker-17");
        assert_eq!(middle_ellipsis(&unicode, "cache", 14), "cache");
        for style in [&unicode, &ascii] {
            for text in [
                worker,
                "/cluster/shared/data",
                "\u{6570}\u{636e}\u{6570}\u{636e}\u{6570}",
            ] {
                for width in 0..=24 {
                    let cut = middle_ellipsis(style, text, width);
                    assert!(cut.width() <= width, "{cut:?} is wider than {width}");
                }
            }
        }
    }

    #[test]
    fn take_last_columns_and_middle_ellipsis_respect_variation_selectors_and_combining_marks() {
        use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

        let unicode = StyleContext::for_test(false, true);
        let ascii = StyleContext::for_test(false, false);

        // Warning sign + emoji variation selector renders 2 columns wide even
        // though each scalar's individual width sums to 1 + 0 = 1.
        let emoji = "x\u{26A0}\u{FE0F}";
        assert_eq!(take_last_columns(emoji, 0), "");
        assert_eq!(take_last_columns(emoji, 1), "");
        assert_eq!(take_last_columns(emoji, 2), "\u{26A0}\u{FE0F}");
        assert_eq!(take_last_columns(emoji, 3), emoji);

        // Combining acute accent must never become the leading char of a suffix.
        let combining = "a\u{0301}bc";
        assert_eq!(take_last_columns(combining, 0), "");
        assert_eq!(take_last_columns(combining, 1), "c");
        assert_eq!(take_last_columns(combining, 2), "bc");
        assert_eq!(take_last_columns(combining, 3), combining);
        assert_eq!(middle_ellipsis(&unicode, "xxa\u{0301}bc", 4), "x\u{2026}bc");

        // Single-pass `take_columns` preserves whole grapheme clusters and wide glyphs.
        assert_eq!(take_columns("\u{26A0}\u{FE0F}x", 0), "");
        assert_eq!(take_columns("\u{26A0}\u{FE0F}x", 1), "");
        assert_eq!(take_columns("\u{26A0}\u{FE0F}x", 2), "\u{26A0}\u{FE0F}");
        assert_eq!(take_columns("\u{26A0}\u{FE0F}x", 3), "\u{26A0}\u{FE0F}x");
        assert_eq!(take_columns(combining, 1), "a\u{0301}");
        assert_eq!(take_columns("漢字abc", 3), "漢");
        assert_eq!(take_columns("漢字abc", 4), "漢字");
        let large = "a".repeat(20_000);
        assert_eq!(take_columns(&large, 128).len(), 128);

        for text in [emoji, combining, "xxa\u{0301}bc"] {
            for width in 0..=10 {
                let suffix = take_last_columns(text, width);
                assert!(
                    suffix.width() <= width,
                    "suffix {suffix:?} of {text:?} exceeds width {width}"
                );
                assert_ne!(
                    suffix.chars().next().and_then(UnicodeWidthChar::width),
                    Some(0),
                    "suffix {suffix:?} of {text:?} must not start with a zero-width scalar"
                );
                for style in [&unicode, &ascii] {
                    let cut = middle_ellipsis(style, text, width);
                    assert!(
                        cut.width() <= width,
                        "{cut:?} of {text:?} is wider than {width}"
                    );
                }
            }
        }
    }

    #[test]
    fn long_service_names_keep_bytes_and_elapsed_on_an_80_column_row() {
        use unicode_width::UnicodeWidthStr;

        for style in [
            StyleContext::for_test(false, true),
            StyleContext::for_test(false, false),
        ] {
            let name = service_name_column(
                &style,
                "distributed-evaluation-long-context-tensor-parallel-worker-01",
            );
            assert_eq!(name.width(), SERVICE_NAME_COLUMN);
            assert!(name.ends_with("-01"), "{name:?}");
            let message = service_bar_message(
                &style,
                "importing docker://registry.example.org/team/very-long-image-name:2026.12",
                "Fetching layer sha256:0123456789abcdef (37/112)",
                1536 * 1024 * 1024,
                Some(service_message_budget(80)),
            );
            let row = format!("    {name:<14} {message} {:>6}", "12m05s");
            assert!(row.width() <= 80, "row overflows: {row:?}");
            assert!(row.contains("1.5 GiB written"), "{row:?}");
            assert!(row.ends_with("12m05s"), "{row:?}");
        }
    }

    #[test]
    fn wait_line_keeps_time_left_whole_at_40_80_and_120_columns() {
        use unicode_width::UnicodeWidthStr;

        for style in [
            StyleContext::for_test(false, true),
            StyleContext::for_test(false, false),
        ] {
            for width in [40, 80, 120] {
                let message = wait_live_message(
                    &style,
                    "MPI smoke probe",
                    "job 90300252 running",
                    Some("44s left"),
                    Some(width),
                );
                // The spinner row: glyph, space, message, space, elapsed.
                let row = format!("| {message} {:>6}", "59m59s");
                assert!(row.width() <= width, "{width}: {row:?}");
                assert!(message.ends_with("44s left"), "{width}: {message:?}");
                assert!(
                    message.contains("job 90300252 running"),
                    "{width}: {message:?}"
                );
                if width >= 80 {
                    assert!(message.starts_with("MPI smoke probe"), "{message:?}");
                }
            }
        }
        // Piped output keeps every field whole.
        let style = StyleContext::for_test(false, true);
        assert_eq!(
            wait_live_message(&style, "MPI smoke probe", "queued", Some("44s left"), None),
            "MPI smoke probe \u{b7} queued \u{b7} 44s left"
        );
    }

    #[test]
    fn fs_probe_line_keeps_job_and_time_left_with_a_long_shared_path() {
        use unicode_width::UnicodeWidthStr;

        let probe = "fs probe 1/3: cache";
        let path = "/cluster/shared/experiments/long-context-window/reproducibility/inputs";
        for style in [
            StyleContext::for_test(false, true),
            StyleContext::for_test(false, false),
        ] {
            for width in [40, 80, 120] {
                let message = fs_probe_live_message(
                    &style,
                    &FsProbeLine {
                        step_prefix: "[1/5] ",
                        step_message: "Running preflight checks",
                        probe,
                        path,
                        job_id: Some("90300250"),
                        remaining: "44s left",
                    },
                    Some(width),
                );
                let row = format!("| [1/5] {message} {:>6}", "59m59s");
                assert!(row.width() <= width, "{width}: {row:?}");
                assert!(
                    message.ends_with("job 90300250 \u{b7} 44s left")
                        || message.ends_with("job 90300250 - 44s left"),
                    "{width}: {message:?}"
                );
                if width >= 80 {
                    assert!(
                        message.contains("fs probe 1/3: cache /cluster"),
                        "{message:?}"
                    );
                    assert!(message.contains("/inputs"), "{message:?}");
                }
                if width >= 120 {
                    assert!(
                        message.starts_with("Running preflight checks"),
                        "{message:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn pipeline_stepper_numbers_steps_and_renders_overview() {
        let stepper = PipelineStepper {
            mode: ProgressMode::Plain,
            steps: vec![
                ("preflight", "preflight".to_string()),
                ("prepare", "prepare (2 images)".to_string()),
                ("render", "render".to_string()),
                ("submit", "submit".to_string()),
            ],
        };
        assert_eq!(
            stepper.step("render"),
            Some(StepIndex { index: 3, total: 4 })
        );
        assert_eq!(stepper.step("watch"), None);
        assert_eq!(step_prefix(stepper.step("prepare")), "[2/4] ");
        assert_eq!(step_prefix(None), "");
        assert_eq!(
            stepper.overview(&StyleContext::for_test(false, false)),
            "preflight -> prepare (2 images) -> render -> submit"
        );
        assert_eq!(
            stepper.overview(&StyleContext::for_test(false, true)),
            "preflight \u{2192} prepare (2 images) \u{2192} render \u{2192} submit"
        );
    }

    #[derive(Debug, Clone, Default)]
    struct BufferedTerm {
        output: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl BufferedTerm {
        fn snapshot(&self) -> String {
            self.output.lock().expect("buffered term lock").join("\n")
        }
    }

    impl indicatif::TermLike for BufferedTerm {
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
                indicatif::ProgressDrawTarget::term_like(Box::new(term.clone())),
            ),
            None => ProgressBar::new_spinner(),
        })
    }

    pub(super) fn make_test_bar(len: u64) -> ProgressBar {
        TEST_BUFFERED_TERM.with(|cell| match cell.borrow().as_ref() {
            Some(term) => ProgressBar::with_draw_target(
                Some(len),
                indicatif::ProgressDrawTarget::term_like(Box::new(term.clone())),
            ),
            None => ProgressBar::new(len),
        })
    }

    pub(super) fn make_test_multi_progress() -> MultiProgress {
        TEST_BUFFERED_TERM.with(|cell| match cell.borrow().as_ref() {
            Some(term) => MultiProgress::with_draw_target(
                indicatif::ProgressDrawTarget::term_like(Box::new(term.clone())),
            ),
            None => MultiProgress::new(),
        })
    }

    struct TestProgressEnv {
        prev_mode: Option<ProgressMode>,
        prev_term: Option<BufferedTerm>,
        term: Option<BufferedTerm>,
    }

    impl TestProgressEnv {
        fn enter(mode: ProgressMode, with_term: bool) -> Self {
            let term = with_term.then(BufferedTerm::default);
            let prev_mode = TEST_MODE_OVERRIDE.with(|cell| cell.replace(Some(mode)));
            let prev_term = TEST_BUFFERED_TERM.with(|cell| cell.replace(term.clone()));
            Self {
                prev_mode,
                prev_term,
                term,
            }
        }

        fn captured(&self) -> String {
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

    fn plan_from_yaml(yaml: &str) -> RuntimePlan {
        let tmpdir = tempfile::tempdir().expect("tempdir");
        let path = tmpdir.path().join("compose.yaml");
        std::fs::write(&path, yaml).expect("write compose yaml");
        let spec = hpc_compose::spec::ComposeSpec::load_with_interpolation_vars_from_str(
            &path,
            yaml,
            &std::collections::BTreeMap::new(),
        )
        .expect("parse compose yaml");
        let plan = hpc_compose::planner::build_plan(&path, spec).expect("build plan");
        hpc_compose::runtime_plan::build_runtime_plan(&plan)
    }

    fn remote_services_plan(names: &[&str]) -> RuntimePlan {
        let mut yaml =
            String::from("name: progress-test\nslurm:\n  cache_dir: /shared/cache\nservices:\n");
        for name in names {
            yaml.push_str(&format!(
                "  {name}:\n    image: alpine:3.20\n    command: /bin/true\n"
            ));
        }
        plan_from_yaml(&yaml)
    }

    fn make_service_result(
        name: &str,
        action: ArtifactAction,
    ) -> hpc_compose::prepare::ServicePrepareResult {
        hpc_compose::prepare::ServicePrepareResult {
            service_name: name.to_string(),
            base_image: None,
            runtime_image: hpc_compose::prepare::ArtifactStatus {
                path: std::path::PathBuf::from(format!("/shared/cache/{name}.sqsh")),
                action,
                note: None,
                artifact_sha256: None,
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                verification: None,
            },
        }
    }

    #[test]
    fn buffered_term_spinner_is_visible_and_drives_prepare_progress_modes() {
        let host_plan = plan_from_yaml(
            "name: host-plan\nruntime:\n  backend: host\nslurm:\n  cache_dir: /shared/cache\nservices:\n  app:\n    command: /bin/true\n",
        );
        assert_eq!(image_work_count(&host_plan), 0);

        let plan = remote_services_plan(&["api", "worker", "sidecar"]);
        assert_eq!(image_work_count(&plan), 3);

        // Spinner mode with BufferedTerm: non-hidden MultiProgress + live rows + persistent lines.
        {
            let env = TestProgressEnv::enter(ProgressMode::Spinner, true);
            let step = Some(StepIndex { index: 2, total: 4 });
            let progress = PrepareProgress::new_with_step(&plan, true, step, false);
            assert_eq!(progress.mode, ProgressMode::Spinner);
            assert!(progress.multi.is_some());
            assert!(progress.header.is_some());

            let summary = progress
                .run("Preparing runtime artifacts", || {
                    progress.step_started("api", "importing docker://api");
                    progress.step_output("api", &"x".repeat(140));
                    progress.step_bytes("api", 2 * 1024 * 1024);
                    progress.step_notice("api", "retrying manifest lookup");
                    progress.step_notice("api", "retrying manifest lookup"); // deduplicated
                    progress.tick();
                    // Switching to `worker` automatically settles `api` as Built.
                    progress.step_started("worker", "importing docker://worker");
                    progress.step_output("worker", "Downloading layer 2/5");
                    progress.step_bytes("worker", 512 * 1024);
                    progress.step_reused("sidecar");
                    progress.step_reused("sidecar"); // idempotent
                    progress.step_started("unknown-svc", "ignored in spinner");
                    progress.step_output("unknown-svc", "ignored");
                    progress.step_bytes("unknown-svc", 42);
                    Ok(PrepareSummary {
                        services: vec![
                            make_service_result("api", ArtifactAction::Built),
                            make_service_result("worker", ArtifactAction::Built),
                            make_service_result("sidecar", ArtifactAction::Reused),
                            make_service_result("local", ArtifactAction::Present),
                            make_service_result("ghost", ArtifactAction::Built),
                        ],
                    })
                })
                .expect("prepare spinner run");
            assert_eq!(summary.services.len(), 5);
            let output = env.captured();
            assert!(output.contains("api built"), "{output}");
            assert!(output.contains("worker built"), "{output}");
            assert!(output.contains("sidecar cached"), "{output}");
            assert!(
                output.contains("note: retrying manifest lookup"),
                "{output}"
            );
        }

        // Spinner mode with failure blames active service and clears live rows on drop.
        {
            let env = TestProgressEnv::enter(ProgressMode::Spinner, true);
            let progress = PrepareProgress::new(&plan, true, false);
            let err = progress
                .run("Preparing runtime artifacts", || {
                    progress.step_started("api", "importing docker://api");
                    Err(anyhow::anyhow!("import failed"))
                })
                .expect_err("expected prepare failure");
            assert!(err.to_string().contains("import failed"));
            assert!(env.captured().contains("api failed"));
        }

        // Spinner mode with > MAX_IDLE_ROWS (7 services) creates bars lazily on step_started,
        // and 0-image plan uses step_style header.
        {
            let _env = TestProgressEnv::enter(ProgressMode::Spinner, true);
            let zero_progress = PrepareProgress::new(&host_plan, true, false);
            assert_eq!(zero_progress.mode, ProgressMode::Spinner);
            zero_progress.clear_live_rows();

            let many_plan = remote_services_plan(&["s1", "s2", "s3", "s4", "s5", "s6", "s7"]);
            let many_progress = PrepareProgress::new(&many_plan, true, false);
            assert_eq!(many_progress.mode, ProgressMode::Spinner);
            assert!(
                many_progress
                    .services
                    .borrow()
                    .iter()
                    .all(|s| s.bar.is_none())
            );
            many_progress.step_started("s1", "importing");
            assert!(many_progress.services.borrow()[0].bar.is_some());
            many_progress.step_completed("s1");
        }

        // Spinner requested without a visible draw target demotes to Plain.
        {
            let _env = TestProgressEnv::enter(ProgressMode::Spinner, false);
            let demoted = PrepareProgress::new(&plan, true, false);
            assert_eq!(demoted.mode, ProgressMode::Plain);
        }

        // Plain mode with forced-due heartbeats, notices, unknown service, and finish_from_summary.
        {
            let _env = TestProgressEnv::enter(ProgressMode::Plain, false);
            let plain = PrepareProgress::new(&plan, true, false);
            assert_eq!(plain.mode, ProgressMode::Plain);
            let _ = plain.run("Preparing runtime artifacts", || {
                plain.step_started("unknown-svc", "probing");
                plain.step_started("api", "importing docker://api");
                plain.services.borrow_mut()[0].heartbeat.started =
                    Instant::now() - Duration::from_secs(60);
                plain.step_output("api", "layer 1");
                plain.services.borrow_mut()[0].heartbeat.started =
                    Instant::now() - Duration::from_secs(120);
                plain.services.borrow_mut()[0].heartbeat.last = None;
                plain.step_bytes("api", 4096);
                plain.tick();
                plain.step_notice("api", "plain notice");
                plain.step_completed("api");
                plain.step_started("worker", "building");
                Err(anyhow::anyhow!("plain failure"))
            });
        }

        // Hidden mode suppresses notices and heartbeats cleanly.
        {
            let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
            let hidden = PrepareProgress::new(&plan, false, false);
            assert_eq!(hidden.mode, ProgressMode::Hidden);
            hidden.step_started("api", "importing");
            hidden.step_notice("api", "suppressed");
            hidden.tick();
            hidden.step_reused("api");
        }
    }

    #[test]
    fn prepare_progress_demotes_spinner_to_plain_from_explicit_verbose_without_reading_env() {
        struct EnvRestore(Option<std::ffi::OsString>);
        impl Drop for EnvRestore {
            fn drop(&mut self) {
                // SAFETY: caller holds `crate::test_support::env_lock()`.
                unsafe {
                    match &self.0 {
                        Some(val) => {
                            std::env::set_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV, val)
                        }
                        None => std::env::remove_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV),
                    }
                }
            }
        }

        let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = EnvRestore(std::env::var_os(hpc_compose::prepare::PREPARE_VERBOSE_ENV));
        // SAFETY: serialized via `env_lock()`.
        unsafe { std::env::remove_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV) };

        let plan = remote_services_plan(&["api"]);

        // Explicit verbose=true demotes Spinner -> Plain even with the env var unset,
        // and does not touch the process environment.
        {
            let _progress_env = TestProgressEnv::enter(ProgressMode::Spinner, true);
            let progress = PrepareProgress::new(&plan, true, true);
            assert_eq!(progress.mode, ProgressMode::Plain);
            assert!(progress.multi.is_none());

            let stepped = PrepareProgress::new_with_step(
                &plan,
                true,
                Some(StepIndex { index: 2, total: 4 }),
                true,
            );
            assert_eq!(stepped.mode, ProgressMode::Plain);
            assert!(stepped.multi.is_none());

            let hidden = PrepareProgress::new(&plan, false, true);
            assert_eq!(hidden.mode, ProgressMode::Hidden);
        }
        assert_eq!(
            std::env::var_os(hpc_compose::prepare::PREPARE_VERBOSE_ENV),
            None
        );

        // Explicit verbose=false keeps Spinner even when the env var is set, proving
        // PrepareProgress relies strictly on the caller-supplied verbose flag.
        // SAFETY: serialized via `env_lock()`.
        unsafe { std::env::set_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV, "1") };
        {
            let _progress_env = TestProgressEnv::enter(ProgressMode::Spinner, true);
            let spinner = PrepareProgress::new(&plan, true, false);
            assert_eq!(spinner.mode, ProgressMode::Spinner);
            assert!(spinner.multi.is_some());
        }
    }

    #[test]
    fn queue_wait_progress_drives_plain_hidden_and_spinner_transitions() {
        let pending_status = SchedulerStatus {
            state: "PENDING".to_string(),
            source: hpc_compose::job::SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: Some("waiting in partition gpu".to_string()),
        };
        let known_diag = hpc_compose::job::QueueDiagnostics {
            pending_reason: Some("Resources".to_string()),
            eligible_time: Some("2026-01-01T00:00:00".to_string()),
            start_time: Some("2026-01-01T00:05:00".to_string()),
        };
        let unknown_diag = hpc_compose::job::QueueDiagnostics {
            pending_reason: Some("CustomSiteHold".to_string()),
            eligible_time: None,
            start_time: None,
        };
        let running_status = SchedulerStatus {
            state: "RUNNING".to_string(),
            source: hpc_compose::job::SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        };
        let failed_status = SchedulerStatus {
            state: "FAILED".to_string(),
            source: hpc_compose::job::SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: None,
        };
        let completed_status = SchedulerStatus {
            state: "COMPLETED".to_string(),
            source: hpc_compose::job::SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: None,
        };

        // Spinner mode with BufferedTerm.
        {
            let env = TestProgressEnv::enter(ProgressMode::Spinner, true);
            let queue = QueueWaitProgress::new(true, Some(StepIndex { index: 4, total: 5 }));
            assert_eq!(queue.last_state(), "PENDING");
            queue.on_waiting("42001");
            assert!(queue.pb.borrow().is_some());

            let update_known = QueueWaitUpdate {
                job_id: "42001",
                status: &pending_status,
                diagnostics: Some(&known_diag),
                waited: Duration::from_secs(12),
            };
            queue.on_state_change(&update_known);
            assert_eq!(queue.last_state(), "PENDING");
            let msg_known = queue.live_message(&update_known);
            assert!(msg_known.contains("Resources"), "{msg_known}");
            assert!(
                msg_known.contains("est. start 2026-01-01T00:05:00"),
                "{msg_known}"
            );

            let update_unknown = QueueWaitUpdate {
                job_id: "42001",
                status: &pending_status,
                diagnostics: Some(&unknown_diag),
                waited: Duration::from_secs(20),
            };
            queue.on_reason_change(&update_unknown);
            let msg_unknown = queue.live_message(&update_unknown);
            assert!(msg_unknown.contains("CustomSiteHold"), "{msg_unknown}");

            queue.on_tick(&update_unknown);
            queue.on_pending_warning("job 42001 still queued");
            queue.on_state_change(&QueueWaitUpdate {
                job_id: "42001",
                status: &running_status,
                diagnostics: None,
                waited: Duration::from_secs(35),
            });
            assert_eq!(queue.last_state(), "RUNNING");
            queue.on_done(&running_status);
            assert!(queue.pb.borrow().is_none());
            // Second on_done is a no-op once spinner is taken.
            queue.on_done(&running_status);

            // Also cover on_done for terminal Completed, Failed, and Drop cleanup.
            let q_done = QueueWaitProgress::new(true, None);
            q_done.on_waiting("42002");
            q_done.on_done(&completed_status);

            let q_fail = QueueWaitProgress::new(true, None);
            q_fail.on_waiting("42003");
            q_fail.on_done(&failed_status);

            let q_drop = QueueWaitProgress::new(true, None);
            q_drop.on_waiting("42004");
            drop(q_drop);

            assert!(env.captured().contains("waiting for job 42001 to start..."));
        }

        // Spinner mode with hidden target falls back to line output.
        {
            let _env = TestProgressEnv::enter(ProgressMode::Spinner, false);
            let fallback = QueueWaitProgress::new(true, None);
            fallback.on_waiting("42005");
            assert!(fallback.pb.borrow().is_none());
        }

        // Plain mode with due heartbeats (with and without pending_reason) and warnings.
        {
            let _env = TestProgressEnv::enter(ProgressMode::Plain, false);
            let plain = QueueWaitProgress::new(true, None);
            plain.on_waiting("42006");
            let update_reason = QueueWaitUpdate {
                job_id: "42006",
                status: &pending_status,
                diagnostics: Some(&known_diag),
                waited: Duration::from_secs(45),
            };
            plain.on_state_change(&update_reason);
            plain.on_reason_change(&update_reason);
            let mut hb = plain.heartbeat.get();
            hb.started = Instant::now() - Duration::from_secs(60);
            plain.heartbeat.set(hb);
            plain.on_tick(&update_reason);
            plain.on_pending_warning("still waiting in queue");
            plain.on_done(&running_status);
        }

        // Hidden mode updates last_state but prints nothing.
        {
            let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
            let hidden = QueueWaitProgress::new(false, None);
            hidden.on_waiting("42007");
            let update = QueueWaitUpdate {
                job_id: "42007",
                status: &running_status,
                diagnostics: Some(&known_diag),
                waited: Duration::from_secs(5),
            };
            hidden.on_state_change(&update);
            hidden.on_reason_change(&update);
            hidden.on_tick(&update);
            hidden.on_pending_warning("suppressed");
            hidden.on_done(&running_status);
            assert_eq!(hidden.last_state(), "RUNNING");
        }
    }

    #[test]
    fn wait_progress_fs_probe_counted_and_reporter_cover_all_modes() {
        use hpc_compose::preflight::FsProbeReporter;

        // WaitProgress across Spinner, Spinner-fallback, Plain, and Hidden.
        {
            let env = TestProgressEnv::enter(ProgressMode::Spinner, true);
            let wait = WaitProgress::new(true, "smoke test job 99", Some(Duration::from_secs(30)));
            assert_eq!(wait.mode, ProgressMode::Spinner);
            assert!(wait.pb.is_some());
            wait.set_phase("waiting for services");
            wait.set_phase("waiting for services"); // same phase triggers tick()
            wait.tick();
            wait.println("    service ready");
            wait.finish(true);
            wait.finish(false); // idempotent after first finish

            let wait_drop = WaitProgress::new(true, "unterminated wait", None);
            wait_drop.set_phase("polling");
            drop(wait_drop);
            assert!(env.captured().contains("service ready"));
        }
        {
            let _env = TestProgressEnv::enter(ProgressMode::Spinner, false);
            let demoted = WaitProgress::new(true, "demoted wait", Some(Duration::from_secs(10)));
            assert_eq!(demoted.mode, ProgressMode::Plain);
            demoted.finish(false);
        }
        {
            let _env = TestProgressEnv::enter(ProgressMode::Plain, false);
            let plain = WaitProgress::new(true, "plain wait", Some(Duration::from_secs(60)));
            // Trigger heartbeat while phase is empty (uses label).
            let mut hb = plain.heartbeat.get();
            hb.started = Instant::now() - Duration::from_secs(60);
            plain.heartbeat.set(hb);
            plain.tick();
            plain.set_phase("waiting for job");
            // Trigger heartbeat with active phase.
            let mut hb = plain.heartbeat.get();
            hb.started = Instant::now() - Duration::from_secs(60);
            plain.heartbeat.set(hb);
            plain.tick();
            plain.println("plain detail");
            plain.finish(true);
        }
        {
            let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
            let hidden = WaitProgress::new(false, "hidden wait", None);
            hidden.set_phase("ignored");
            hidden.tick();
            hidden.println("ignored");
            hidden.finish(true);
        }

        // FsProbeProgress across Spinner, Plain (with heartbeat), and Hidden.
        {
            let env = TestProgressEnv::enter(ProgressMode::Spinner, true);
            let step = ProgressStep::new(
                ProgressMode::Spinner,
                Some(StepIndex { index: 1, total: 4 }),
                "Running preflight checks".into(),
            );
            assert_eq!(step.mode, ProgressMode::Spinner);
            step.note("checking shared filesystems");
            let probe = FsProbeProgress::new(&step, Duration::from_secs(60));
            probe.probe_started(1, 2, "cache", std::path::Path::new("/shared/cache"));
            probe.probe_submitted("55001");
            probe.probe_waiting();
            step.checked();
            assert!(env.captured().contains("submitted probe job 55001"));

            let cleared = ProgressStep::new(ProgressMode::Spinner, None, "clearing".into());
            cleared.clear();
            let dropped = ProgressStep::new(ProgressMode::Spinner, None, "dropping".into());
            drop(dropped);
        }
        {
            let _env = TestProgressEnv::enter(ProgressMode::Plain, false);
            let step = ProgressStep::new(ProgressMode::Plain, None, "Running preflight".into());
            let probe = FsProbeProgress::new(&step, Duration::from_secs(60));
            probe.probe_started(1, 1, "work", std::path::Path::new("/shared/work"));
            let mut hb = probe.heartbeat.get();
            hb.started = Instant::now() - Duration::from_secs(60);
            probe.heartbeat.set(hb);
            probe.probe_waiting();
            probe.probe_submitted("55002");
            let mut hb = probe.heartbeat.get();
            hb.started = Instant::now() - Duration::from_secs(60);
            probe.heartbeat.set(hb);
            probe.probe_waiting();
            step.finish();
        }
        {
            let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
            let step = ProgressStep::new(ProgressMode::Hidden, None, "Hidden preflight".into());
            let probe = FsProbeProgress::new(&step, Duration::from_secs(30));
            probe.probe_started(1, 1, "cache", std::path::Path::new("/shared/cache"));
            probe.probe_submitted("55003");
            probe.probe_waiting();
            step.note("suppressed");
            step.clear();
        }

        // CountedProgress across Spinner, Spinner-fallback, Plain, and Hidden.
        {
            let _env = TestProgressEnv::enter(ProgressMode::Spinner, true);
            let counted = CountedProgress::new(true, "Doctor checks", 2);
            assert_eq!(counted.mode, ProgressMode::Spinner);
            counted.start_item("slurm");
            counted.start_item("enroot");
            counted.finish(true);
            counted.finish(false); // idempotent

            let dropped = CountedProgress::new(true, "Dropped checks", 1);
            dropped.start_item("check");
            drop(dropped);
        }
        {
            let _env = TestProgressEnv::enter(ProgressMode::Spinner, false);
            let demoted = CountedProgress::new(true, "Demoted checks", 1);
            assert_eq!(demoted.mode, ProgressMode::Plain);
            demoted.finish(false);
        }
        {
            let _env = TestProgressEnv::enter(ProgressMode::Plain, false);
            let plain = CountedProgress::new(true, "Plain checks", 1);
            plain.start_item("only");
            plain.finish(true);
        }
        {
            let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
            let hidden = CountedProgress::new(false, "Hidden checks", 1);
            hidden.start_item("only");
            hidden.finish(true);
        }

        // ProgressReporter + PipelineStepper methods across modes.
        {
            let _env = TestProgressEnv::enter(ProgressMode::Spinner, true);
            assert!(ProgressReporter::interactive(true));
            assert!(!ProgressReporter::interactive(false));
            let stepper = PipelineStepper::new(
                true,
                vec![
                    ("preflight", "preflight".to_string()),
                    ("submit", "submit".to_string()),
                ],
            );
            stepper.print_overview();
            let reporter = ProgressReporter::new(true).with_step(stepper.step("preflight"));
            assert!(reporter.enabled());
            let pass = reporter
                .run_checked_result(
                    "Checking",
                    || -> Result<bool, &'static str> { Ok(false) },
                    |failed| *failed,
                )
                .expect("checked pass");
            assert!(!pass);
            let fail_val = reporter
                .run_checked_result(
                    "Checking fail",
                    || -> Result<bool, &'static str> { Ok(true) },
                    |failed| *failed,
                )
                .expect("checked fail");
            assert!(fail_val);
            let err = reporter
                .run_checked_result(
                    "Checking err",
                    || -> Result<bool, &'static str> { Err("io") },
                    |failed| *failed,
                )
                .expect_err("checked err");
            assert_eq!(err, "io");
        }
        {
            let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
            let hidden_stepper = PipelineStepper::new(false, vec![("only", "only".to_string())]);
            assert_eq!(hidden_stepper.step("only"), None);
            hidden_stepper.print_overview();
        }
    }

    #[test]
    fn first_fitting_layout_and_style_helpers_cover_shrinking_fallback_and_empty() {
        let unicode = StyleContext::for_test(true, true);
        let ascii = StyleContext::for_test(false, false);

        assert_eq!(tick_interval(&unicode), UTF8_TICK_INTERVAL);
        assert_eq!(tick_interval(&ascii), ASCII_TICK_INTERVAL);
        let _colored = spinner_style(&unicode, "{spinner:.cyan} {msg}", "{spinner} {msg}");
        let _plain = spinner_style(&ascii, "{spinner:.cyan} {msg}", "{spinner} {msg}");

        // Exact fit on first layout without shrinking.
        let exact = first_fitting_layout(
            &ascii,
            vec![vec![
                LiveField::whole("job 1"),
                LiveField::shrinkable("running", 4),
            ]],
            3,
            20,
        );
        assert_eq!(exact, vec!["job 1", "running"]);

        // Shrinks shrinkable_after while keeping prefix intact.
        let shrunk = first_fitting_layout(
            &ascii,
            vec![vec![LiveField::shrinkable_after(
                "probe: ",
                "/cluster/shared/very/long/path",
                10,
            )]],
            3,
            20,
        );
        assert_eq!(shrunk.len(), 1);
        assert!(shrunk[0].starts_with("probe: "), "{shrunk:?}");
        assert!(shrunk[0].len() <= 20, "{shrunk:?}");

        // Falls back to second layout when first cannot fit even at min_columns.
        let fallback = first_fitting_layout(
            &unicode,
            vec![
                vec![
                    LiveField::whole("long fixed prefix"),
                    LiveField::shrinkable("abcdefghijklmnop", 12),
                ],
                vec![LiveField::whole("short")],
            ],
            3,
            10,
        );
        assert_eq!(fallback, vec!["short"]);

        // Returns empty when no layout fits.
        let none = first_fitting_layout(
            &unicode,
            vec![vec![LiveField::whole("too wide for budget")]],
            3,
            5,
        );
        assert!(none.is_empty());

        // truncate_line leaves <=100 chars intact and truncates longer lines with ellipsis.
        let exact_100 = "a".repeat(100);
        assert_eq!(truncate_line(&exact_100), exact_100);
        let over = "b".repeat(120);
        let cut = truncate_line(&over);
        assert_eq!(cut.chars().count(), 100);
        assert!(cut.ends_with('…'));
    }
}
