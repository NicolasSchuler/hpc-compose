//! Bounded-wait, filesystem-probe, and counted-check progress renderers.

use std::cell::{Cell, RefCell};
use std::path::Path;
use std::time::{Duration, Instant};

use indicatif::ProgressBar;
use unicode_width::UnicodeWidthStr;

use super::layout::{LiveField, first_fitting_layout, step_message_budget};
use super::{
    Heartbeat, Outcome, ProgressMode, ProgressStep, completion_line, detect_progress_mode,
    format_elapsed_compact, make_bar, new_step_spinner, spinner_style, step_prefix, tick_interval,
    write_plain_start, write_stderr_line,
};
use crate::preflight::FsProbeReporter;
use crate::term::StyleContext;

// --- bounded waits --------------------------------------------------------

/// Progress for a bounded wait with a known deadline (`test --submit`,
/// `preflight --fs-probes`, `doctor mpi-smoke --submit`): a live phase plus a
/// countdown to the timeout. Plain mode prints phase changes and heartbeats.
pub(crate) struct WaitProgress {
    pub(super) mode: ProgressMode,
    style: StyleContext,
    label: String,
    started: Instant,
    deadline: Option<Instant>,
    phase: RefCell<String>,
    pub(super) pb: Option<ProgressBar>,
    pub(super) heartbeat: Cell<Heartbeat>,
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
pub(super) fn wait_live_message(
    style: &StyleContext,
    label: &str,
    phase: &str,
    remaining: Option<&str>,
    width: Option<usize>,
) -> String {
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
pub(super) struct FsProbeLine<'a> {
    pub(super) step_prefix: &'a str,
    pub(super) step_message: &'a str,
    pub(super) probe: &'a str,
    pub(super) path: &'a str,
    pub(super) job_id: Option<&'a str>,
    pub(super) remaining: &'a str,
}

/// The live line of a filesystem probe inside its preflight step:
/// `{step} · fs probe i/n: {label} {path} · job {id} · {time left}`. On a
/// terminal the time left always stays whole: the probe target is
/// middle-ellipsized first (its full text is printed once above the live
/// line), then the step message gives way, then the target, then the job id.
pub(super) fn fs_probe_live_message(
    style: &StyleContext,
    line: &FsProbeLine<'_>,
    width: Option<usize>,
) -> String {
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
    pub(super) heartbeat: Cell<Heartbeat>,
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

impl FsProbeReporter for FsProbeProgress<'_> {
    fn probe_started(&self, index: usize, total: usize, label: &str, path: &Path) {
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
    pub(super) mode: ProgressMode,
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
