//! Log tailing, scroll anchoring, search navigation, and exit-tail capture.

use super::{EXIT_LOG_TAIL_LINES, WatchSession};
use crate::insight::files::{LogSeverity, log_severity};
use crate::watch_ui::actions::copy_menu_command;
use crate::watch_ui::input::{CopyKey, LogViewMode};
use crate::watch_ui::logs::{TailUpdate, line_matches_query, log_line_at, read_log_suffix};
use crate::watch_ui::model::LogAnchor;
use crate::watch_ui::selection::selected_effective_service;
use crate::watch_ui::text::{skip_cells, strip_ansi, wrapped_row_count};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NavDirection {
    Older,
    Newer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NavTarget {
    Match,
    Error,
}

impl<'r> WatchSession<'r> {
    /// The lines of the active log view: committed lines and live partials.
    pub(super) fn log_source(&self) -> (&[String], &[String]) {
        match (self.logs.view_mode, &self.logs.all) {
            (LogViewMode::All, Some(all)) => (all.ring.lines(), &all.partials),
            _ => (
                self.logs.selected.ring.lines(),
                self.logs.selected.partial.as_slice(),
            ),
        }
    }

    pub(super) fn log_prefix_cells(&self) -> usize {
        match (self.logs.view_mode, &self.logs.all) {
            (LogViewMode::All, Some(all)) => all.prefix_cells(),
            _ => 0,
        }
    }

    /// Command (or log text) the copy menu puts on the clipboard, or why it
    /// cannot.
    pub(super) fn copy_menu_text(
        &self,
        key: CopyKey,
    ) -> Result<(String, &'static str), &'static str> {
        if key != CopyKey::LogLine {
            return copy_menu_command(
                key,
                self.record,
                self.selected_name().as_deref(),
                &self.hint_context,
                self.archive_mode,
            );
        }
        let (lines, partials) = self.log_source();
        let Some((index, label)) = self.log_copy_target() else {
            return Err("no log lines yet");
        };
        let line = strip_ansi(log_line_at(lines, partials, index));
        // The merged view keeps the service in the copied text, so the line
        // says where it came from when it is shared.
        Ok((line.trim_end().to_string(), label))
    }

    /// The log line `y y` copies and its name: the cursor line; while paused
    /// without one, the newest line on screen (never one scrolled out of
    /// view); following, the latest line.
    pub(super) fn log_copy_target(&self) -> Option<(usize, &'static str)> {
        let (lines, partials) = self.log_source();
        let total = lines.len() + partials.len();
        if total == 0 {
            return None;
        }
        if let Some(cursor) = self.logs.cursor {
            return Some((cursor.min(total - 1), "cursor line"));
        }
        if !self.logs.follow && self.logs.viewport.end_line > self.logs.viewport.first_line {
            return Some((
                (self.logs.viewport.end_line - 1).min(total - 1),
                "last line on screen",
            ));
        }
        Some((total - 1, "latest line"))
    }

    pub(super) fn reset_log_view(&mut self) {
        self.logs.follow = true;
        self.logs.scroll = 0;
        self.logs.anchor = None;
        self.logs.unseen_while_paused = 0;
        self.logs.cursor = None;
    }

    /// Re-seeds the selected log after the selection may have changed.
    pub(super) fn after_selection_change(&mut self) {
        let row = selected_effective_service(
            &self.snapshot.services,
            self.filter.as_deref(),
            self.sort_mode,
            self.selected_index,
        );
        let changed = self.logs.selected.reseed_if_needed(row, self.seed_lines);
        if changed && self.logs.view_mode == LogViewMode::Selected {
            self.reset_log_view();
        }
    }

    /// Tails log files; returns whether the view changed.
    pub(in crate::watch_ui) fn tail_logs(&mut self) -> bool {
        let mut changed = false;
        let selected_update = self.logs.selected.poll();
        let selected_active =
            self.logs.view_mode == LogViewMode::Selected || self.logs.all.is_none();
        changed |= self.absorb_update(selected_update, selected_active);
        if self.logs.view_mode == LogViewMode::All
            && let Some(all) = self.logs.all.as_mut()
        {
            let update = all.poll(&self.style);
            changed |= self.absorb_update(update, true);
        }
        changed
    }

    fn absorb_update(&mut self, update: TailUpdate, active: bool) -> bool {
        let mut changed = false;
        match &update.error {
            Some(error) => {
                let message = format!("log read failed: {error}");
                if self.logs.error.as_deref() != Some(message.as_str()) {
                    self.logs.error = Some(message);
                    changed = true;
                }
            }
            None => {
                if active && self.logs.error.take().is_some() {
                    changed = true;
                }
            }
        }
        if !active || !update.changed() {
            return changed;
        }
        if let Some(cursor) = self.logs.cursor {
            self.logs.cursor = cursor.checked_sub(update.evicted);
        }
        if let Some(anchor) = self.logs.anchor.as_mut() {
            *anchor = match anchor.line.checked_sub(update.evicted) {
                Some(line) => LogAnchor { line, ..*anchor },
                None => LogAnchor::default(),
            };
        }
        if !self.logs.follow {
            // Keep the paused view anchored on the same content.
            let new_rows = if self.logs.wrap {
                let (lines, _) = self.log_source();
                let width = self.logs.viewport.text_width.max(1);
                lines[lines.len().saturating_sub(update.new_lines)..]
                    .iter()
                    .map(|line| wrapped_row_count(&strip_ansi(line), width))
                    .sum()
            } else {
                update.new_lines
            };
            let appended =
                (new_rows + update.partials_after).saturating_sub(update.partials_before);
            self.logs.scroll = self.logs.scroll.saturating_add(appended);
            self.logs.unseen_while_paused += update.new_lines;
        }
        true
    }

    pub(super) fn navigate(&mut self, direction: NavDirection, target: NavTarget) {
        let query = match target {
            NavTarget::Match => match self.logs.query.clone().filter(|query| !query.is_empty()) {
                Some(query) => Some(query),
                None => {
                    self.set_notice("no active search; press f to find in logs");
                    return;
                }
            },
            NavTarget::Error => None,
        };
        let prefix = self.log_prefix_cells();
        let (lines, partials) = self.log_source();
        let total = lines.len() + partials.len();
        if total == 0 {
            self.set_notice("no log lines yet");
            return;
        }
        let is_target = |index: usize| {
            let line = log_line_at(lines, partials, index);
            match &query {
                Some(query) => line_matches_query(line, query),
                None => {
                    log_severity(skip_cells(&strip_ansi(line), prefix)) == Some(LogSeverity::Error)
                }
            }
        };
        let (found, wrapped) = match direction {
            NavDirection::Older => {
                let start = self
                    .logs
                    .cursor
                    .unwrap_or(if self.logs.follow {
                        total
                    } else {
                        self.logs.viewport.end_line
                    })
                    .min(total);
                match (0..start).rev().find(|&index| is_target(index)) {
                    Some(index) => (Some(index), false),
                    None => ((start..total).rev().find(|&index| is_target(index)), true),
                }
            }
            NavDirection::Newer => {
                let start = match self.logs.cursor {
                    Some(cursor) => cursor + 1,
                    None if self.logs.follow => total,
                    None => self.logs.viewport.first_line,
                }
                .min(total);
                match (start..total).find(|&index| is_target(index)) {
                    Some(index) => (Some(index), false),
                    None => ((0..start).find(|&index| is_target(index)), true),
                }
            }
        };
        match found {
            Some(index) => {
                self.focus_log_line(index);
                if wrapped {
                    self.set_notice(match direction {
                        NavDirection::Older => "search wrapped to the newest lines",
                        NavDirection::Newer => "search wrapped to the oldest lines",
                    });
                }
            }
            None => self.set_notice(match target {
                NavTarget::Match => "no matching log lines",
                NavTarget::Error => "no error lines in this log view",
            }),
        }
    }

    /// Pauses and scrolls so `index` sits about two thirds down the pane.
    pub(super) fn focus_log_line(&mut self, index: usize) {
        let (lines, partials) = self.log_source();
        let width = self.logs.viewport.text_width.max(1);
        let wrap = self.logs.wrap;
        let rows_of = |line: &String| {
            if wrap {
                wrapped_row_count(&strip_ansi(line), width)
            } else {
                1
            }
        };
        let row_start: usize = lines.iter().chain(partials).take(index).map(rows_of).sum();
        let total_rows: usize = lines.iter().chain(partials).map(rows_of).sum();
        let visible = self.logs.viewport.page_rows().max(1);
        let top = row_start
            .saturating_sub(visible * 2 / 3)
            .min(total_rows.saturating_sub(visible));
        self.logs.cursor = Some(index);
        self.logs.follow = false;
        self.logs.unseen_while_paused = 0;
        self.logs.anchor = None;
        self.logs.scroll = total_rows.saturating_sub(visible).saturating_sub(top);
    }

    pub(super) fn scroll_older(&mut self, rows: usize) {
        let max = self.logs.viewport.max_scroll();
        if max == 0 {
            return;
        }
        self.logs.follow = false;
        self.logs.cursor = None;
        self.logs.anchor = None;
        self.logs.scroll = self.logs.scroll.saturating_add(rows).min(max);
    }

    pub(super) fn scroll_newer(&mut self, rows: usize) {
        self.logs.cursor = None;
        self.logs.anchor = None;
        self.logs.scroll = self.logs.scroll.saturating_sub(rows);
        if self.logs.scroll == 0 {
            self.reset_log_view();
        }
    }

    pub(super) fn log_home(&mut self) {
        let max = self.logs.viewport.max_scroll();
        if max == 0 {
            return;
        }
        self.logs.follow = false;
        self.logs.cursor = None;
        self.logs.anchor = None;
        self.logs.scroll = max;
    }

    /// The newest lines of the selected (on failure, the failing) service for
    /// the post-exit tail, re-read from the end of its log so output flushed
    /// after the last tail tick (a final traceback line written just before
    /// the scheduler reported the terminal state) is not lost. Falls back to
    /// the in-memory view when the file is missing, empty, or unreadable.
    pub(super) fn exit_tail_lines(&self) -> Vec<String> {
        read_log_suffix(&self.logs.selected.path, EXIT_LOG_TAIL_LINES)
            .filter(|lines| !lines.is_empty())
            .unwrap_or_else(|| self.logs.selected.last_lines(EXIT_LOG_TAIL_LINES))
    }
}
