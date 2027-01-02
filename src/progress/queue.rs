//! Live scheduler queue-wait progress renderer between `sbatch` and job start.

use std::cell::{Cell, RefCell};
use std::time::Instant;

use indicatif::ProgressBar;

use super::{
    Heartbeat, Outcome, ProgressMode, StepIndex, completion_line, detect_progress_mode,
    format_elapsed_compact, new_step_spinner, write_stderr_line,
};
use crate::job::{
    JobState, QueueWaitReporter, QueueWaitUpdate, SchedulerStatus, queue_diagnostic_lines,
    scheduler_source_label, translate_pending_reason,
};
use crate::term::StyleContext;

/// Live queue-wait status between `sbatch` and job start. Plain mode keeps the
/// historical `waiting for job N to start...` / `queue state: ...` lines and
/// adds heartbeats; spinner mode shows the state, translated pending reason,
/// and Slurm's start estimate on one live line with persistent transition
/// lines above it.
pub(crate) struct QueueWaitProgress {
    mode: ProgressMode,
    step: Option<StepIndex>,
    style: StyleContext,
    pub(super) pb: RefCell<Option<ProgressBar>>,
    pub(super) heartbeat: Cell<Heartbeat>,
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

    pub(super) fn live_message(&self, update: &QueueWaitUpdate<'_>) -> String {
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
