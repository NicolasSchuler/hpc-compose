//! Keyboard, modal prompt, confirmation, copy menu, and job picker handling.

use super::logs::{NavDirection, NavTarget};
use super::{InputEffect, MOUSE_SCROLL_ROWS, SearchSaved, WatchSession};
use crate::job::lifecycle::WithdrawOutcome;
use crate::job::observations::{WatchOutcome, try_load_runtime_state};
use crate::job::repository::{SubmissionBackend, runtime_job_root_for_record};
use crate::watch_ui::actions::{
    StopMode, copy_to_clipboard, request_service_restart, restart_supported, stop_mode,
};
use crate::watch_ui::input::{
    ActiveOverlay, BandMode, BodyView, COPY_MOVED, ConfirmAction, ConfirmKey, CopyKey, InputMode,
    LogViewMode, PaneFocus, PickerKey, SearchKey, WatchInput, WatchKey, apply_watch_key,
};
use crate::watch_ui::logs::{AllLogs, line_matches_query, log_line_at};
use crate::watch_ui::model::STOPS_JOB_HINT;
use crate::watch_ui::preferences::{QuitAction, ServiceSort};
use crate::watch_ui::text::visible_width;
use crate::watch_ui::widgets::Glyphs;
use anyhow::Result;

impl<'r> WatchSession<'r> {
    pub(in crate::watch_ui) fn handle_input(&mut self, input: WatchInput) -> InputEffect {
        match input {
            WatchInput::Search(key) => {
                if matches!(
                    self.overlays.input_mode,
                    InputMode::Search | InputMode::LogSearch
                ) {
                    self.handle_search_key(key);
                }
                InputEffect::None
            }
            WatchInput::Confirm(key) => {
                if let InputMode::Confirm(action) = self.overlays.input_mode {
                    return self.handle_confirm_key(action, key);
                }
                InputEffect::None
            }
            WatchInput::Copy(key) => {
                if self.overlays.input_mode == InputMode::CopyMenu {
                    self.handle_copy_key(key);
                }
                InputEffect::None
            }
            WatchInput::Picker(key) => {
                if self.overlays.input_mode == InputMode::JobPicker {
                    return self.handle_picker_key(key);
                }
                InputEffect::None
            }
            // While typing or confirming, only Ctrl-C (quit), Ctrl-L (redraw), and the mouse
            // wheel act; everything else is handled by the active modal or ignored.
            WatchInput::Normal(
                key @ (WatchKey::Quit
                | WatchKey::Interrupt
                | WatchKey::Redraw
                | WatchKey::ScrollUp
                | WatchKey::ScrollDown),
            ) => self.handle_key(key),
            WatchInput::Normal(_) if self.overlays.input_mode != InputMode::Normal => {
                InputEffect::None
            }
            WatchInput::Normal(key) => self.handle_key(key),
        }
    }

    fn handle_copy_key(&mut self, key: CopyKey) {
        self.overlays.input_mode = InputMode::Normal;
        if key == CopyKey::Cancel {
            // Closing the menu sent nothing and needs no notice.
            self.clear_notice();
            return;
        }
        match self.copy_menu_text(key) {
            Err(reason) => self.set_notice(reason),
            Ok((text, label)) => {
                let target = match (key, self.selected_name()) {
                    (CopyKey::Logs, Some(service)) => format!("{label} for {service}"),
                    _ => label.to_string(),
                };
                let notice = match copy_to_clipboard(&text) {
                    Ok(()) => format!("sent {target} to clipboard (OSC 52)"),
                    Err(err) => format!("copy failed: {err}"),
                };
                if key != CopyKey::LogLine {
                    self.command_hint = Some(text);
                }
                self.set_notice(notice);
            }
        }
    }

    fn handle_picker_key(&mut self, key: PickerKey) -> InputEffect {
        let count = self.jobs.jobs.len();
        match key {
            PickerKey::Up => self.jobs.picker_index = self.jobs.picker_index.saturating_sub(1),
            PickerKey::Down => {
                self.jobs.picker_index = (self.jobs.picker_index + 1).min(count.saturating_sub(1));
            }
            PickerKey::Close => self.overlays.input_mode = InputMode::Normal,
            PickerKey::Select => {
                self.overlays.input_mode = InputMode::Normal;
                if self.current_job_index() != Some(self.jobs.picker_index)
                    && self.jobs.picker_index < count
                {
                    return InputEffect::SwitchJob(self.jobs.picker_index);
                }
            }
        }
        InputEffect::None
    }

    /// Closes the confirmation without sending anything, saying so in words
    /// that cannot be read as a scheduler outcome.
    pub(super) fn dismiss_confirm(&mut self, action: ConfirmAction, reason: Option<&str>) {
        self.overlays.input_mode = InputMode::Normal;
        self.overlays.pending_confirm_service = None;
        self.overlays.confirm_visible = false;
        let what = match action {
            ConfirmAction::RestartService => "Restart",
            ConfirmAction::GracefulCancel => "Stop",
            ConfirmAction::WithdrawQueued => "Withdrawal",
        };
        self.set_notice(match reason {
            Some(reason) => format!("{what} dismissed ({reason}). No request sent."),
            None => format!("{what} dismissed. No request sent."),
        });
    }

    /// Why a confirmed action must not be sent now, re-checked right before
    /// writing it: the confirmation is no longer on screen, the job ended,
    /// its state cannot be read, or the service left the job.
    fn confirm_blocker(&self, action: ConfirmAction, service: Option<&str>) -> Option<String> {
        if self.snapshot.scheduler.terminal {
            return Some("job already terminal".to_string());
        }
        if let Some(error) = &self.notices.status_error {
            return Some(format!("job state could not be checked ({error})"));
        }
        // The job can leave or re-enter the queue while the prompt is open.
        match (action, stop_mode(self.record, &self.snapshot.scheduler)) {
            // Slurm checks the state again, and an earlier attempt of a
            // requeued job may have left a finished runtime state behind.
            (ConfirmAction::WithdrawQueued, StopMode::Withdraw) => return None,
            (ConfirmAction::WithdrawQueued, StopMode::Graceful) => {
                return Some("the job has started; press c again to stop it gently".to_string());
            }
            (_, StopMode::Graceful) => {}
            (_, StopMode::Withdraw) => return Some("the job is queued again".to_string()),
            (_, StopMode::NotYet(reason)) => return Some(reason.to_string()),
        }
        let fresh = match try_load_runtime_state(self.record) {
            Ok(state) => state,
            Err(err) => return Some(format!("job state could not be checked ({err:#})")),
        };
        if fresh
            .as_ref()
            .is_some_and(|state| state.job_finished_at.is_some())
        {
            return Some("job already terminal".to_string());
        }
        if action == ConfirmAction::RestartService {
            let Some(service) = service else {
                return Some("no service selected".to_string());
            };
            let listed = self
                .snapshot
                .services
                .iter()
                .any(|row| row.service_name == service);
            let in_state = fresh.as_ref().is_none_or(|state| {
                state.services.is_empty()
                    || state
                        .services
                        .iter()
                        .any(|entry| entry.service_name == service)
            });
            if !listed || !in_state {
                return Some(format!("service {service} is no longer part of the job"));
            }
        }
        None
    }

    pub(in crate::watch_ui) fn handle_confirm_key(
        &mut self,
        action: ConfirmAction,
        key: ConfirmKey,
    ) -> InputEffect {
        if key == ConfirmKey::Cancel {
            self.dismiss_confirm(action, None);
            return InputEffect::None;
        }
        if !self.frame_usable || !self.overlays.confirm_visible {
            self.dismiss_confirm(action, Some("its target was not fully on screen"));
            return InputEffect::None;
        }
        let target_service = self.overlays.pending_confirm_service.take();
        self.overlays.input_mode = InputMode::Normal;
        self.overlays.confirm_visible = false;
        let label = match action {
            ConfirmAction::RestartService => "restart",
            ConfirmAction::GracefulCancel => "graceful stop",
            ConfirmAction::WithdrawQueued => "withdraw",
        };
        if let Some(reason) = self.confirm_blocker(action, target_service.as_deref()) {
            self.set_notice(format!("{label}: {reason}; no request sent"));
            return InputEffect::None;
        }
        match action {
            ConfirmAction::WithdrawQueued => {
                self.set_notice(format!(
                    "withdrawing job {}{}",
                    self.record.job_id,
                    Glyphs::for_style(&self.style).ellipsis
                ));
                return InputEffect::WithdrawJob;
            }
            ConfirmAction::RestartService => {
                let service = target_service.unwrap_or_default();
                match request_service_restart(self.record, &service) {
                    Ok(_) => self.set_notice(format!(
                        "restart requested: {service} (job {})",
                        self.record.job_id
                    )),
                    Err(err) => self.set_notice(format!("restart failed: {err}")),
                }
            }
            ConfirmAction::GracefulCancel => {
                let job_root = runtime_job_root_for_record(self.record);
                let control_dir = crate::runtime_control::control_dir_for_job_root(
                    &job_root,
                    self.record.backend == SubmissionBackend::Local,
                );
                if crate::runtime_control::graceful_cleanup_already_finished(
                    &control_dir,
                    self.snapshot.scheduler.terminal,
                ) {
                    self.set_notice("graceful stop: supervisor teardown already finished");
                } else {
                    match crate::runtime_control::write_graceful_stop_request_with_id(&control_dir)
                    {
                        Ok(_) => self.set_notice(format!(
                            "graceful stop requested for job {} (SIGTERM -> artifacts -> stage-out)",
                            self.record.job_id
                        )),
                        Err(err) => self.set_notice(format!("graceful stop failed: {err}")),
                    }
                }
            }
        }
        InputEffect::None
    }

    /// Says what a withdrawal did, in the words of the state Slurm reported
    /// afterwards rather than of the request.
    pub(in crate::watch_ui) fn report_withdrawal(&mut self, outcome: Result<WithdrawOutcome>) {
        let job_id = &self.record.job_id;
        self.set_notice(match outcome {
            Ok(WithdrawOutcome::Withdrawn) => format!("job {job_id} withdrawn from the queue"),
            Ok(WithdrawOutcome::AlreadyStarted { state }) => {
                format!("job {job_id} had already started ({state}); nothing was withdrawn")
            }
            Ok(WithdrawOutcome::AlreadyEnded { state }) => {
                format!("job {job_id} had already ended ({state}); nothing was withdrawn")
            }
            Ok(WithdrawOutcome::Unconfirmed) => {
                format!("withdrawal of job {job_id} sent; waiting for Slurm to confirm")
            }
            Err(err) => format!("withdraw failed: {err:#}"),
        });
    }

    /// Closes every active overlay and full-body view before switching to a
    /// mutually exclusive view or search prompt (`?` remains stackable on top
    /// of `BodyView::ServiceDetail`).
    fn close_overlays(&mut self) {
        self.overlays.help_open = false;
        self.overlays.active_overlay = ActiveOverlay::None;
        self.overlays.body_view = BodyView::Panes;
    }

    /// Whether `q` would stop the job while the screen is too narrow to say
    /// so (the smallest view reads `q stops job` once it fits).
    fn quit_stops_unexplained(&self) -> bool {
        self.quit_action == QuitAction::StopJob
            && !self.archive_mode
            && self.terminal_outcome.is_none()
            && !self.frame_usable
            && self.frame_width < visible_width(STOPS_JOB_HINT)
    }

    /// Whether a scrolling overlay (help, quality, files) is open. It owns
    /// the movement keys: they scroll it and never move the service
    /// selection or the log underneath.
    fn scrolling_overlay_open(&self) -> bool {
        self.overlays.help_open || self.overlays.active_overlay != ActiveOverlay::None
    }

    /// Scrolls the open overlay; returns whether `key` was a movement key.
    fn scroll_overlay(&mut self, key: WatchKey) -> bool {
        const PAGE: usize = 10;
        let scroll = self.overlays.scroll;
        self.overlays.scroll = match key {
            WatchKey::Up | WatchKey::ScrollUp => scroll.saturating_sub(1),
            WatchKey::Down | WatchKey::ScrollDown => scroll.saturating_add(1),
            WatchKey::PageUp => scroll.saturating_sub(PAGE),
            WatchKey::PageDown => scroll.saturating_add(PAGE),
            WatchKey::First | WatchKey::Home => 0,
            // The renderer clamps to the last page.
            WatchKey::Last | WatchKey::End => usize::MAX / 2,
            WatchKey::SelectNumber(_) => scroll,
            _ => return false,
        };
        true
    }

    pub(in crate::watch_ui) fn handle_key(&mut self, key: WatchKey) -> InputEffect {
        if self.scrolling_overlay_open() && self.scroll_overlay(key) {
            return InputEffect::None;
        }
        match key {
            // `q` of a session that stops its job on quit waits for a
            // terminal wide enough to say so; Ctrl-C always leaves.
            WatchKey::Quit if self.quit_stops_unexplained() => InputEffect::None,
            WatchKey::Quit | WatchKey::Interrupt => InputEffect::Exit(
                self.terminal_outcome
                    .clone()
                    .unwrap_or_else(|| WatchOutcome::Interrupted(self.snapshot.scheduler.clone())),
            ),
            WatchKey::Redraw if self.archive_mode => InputEffect::Redraw,
            WatchKey::Redraw => {
                if self.overlays.input_mode == InputMode::Normal {
                    self.set_notice("refreshing job state");
                }
                InputEffect::Refresh
            }
            WatchKey::Moved(notice) => {
                self.set_notice(notice);
                InputEffect::None
            }
            WatchKey::Help
            | WatchKey::Escape
            | WatchKey::ShowDetail
            | WatchKey::FocusNext
            | WatchKey::Zoom
            | WatchKey::ToggleEvidence
            | WatchKey::ToggleDag
            | WatchKey::ToggleFiles
            | WatchKey::CycleBandMode
            | WatchKey::CycleTelemetryWindow
            | WatchKey::Yank
            | WatchKey::JobPicker => {
                self.handle_view_and_overlay_key(key);
                InputEffect::None
            }
            WatchKey::PrevJob | WatchKey::NextJob => {
                let step = if key == WatchKey::PrevJob { -1 } else { 1 };
                match self.neighbor_job(step) {
                    Some(index) => InputEffect::SwitchJob(index),
                    None => {
                        self.set_notice("no other tracked jobs to switch to");
                        InputEffect::None
                    }
                }
            }
            // One key away right after a failure; the copy menu has it always.
            WatchKey::CopyDebug if self.snapshot.scheduler.failed => {
                self.overlays.help_open = false;
                self.handle_copy_key(CopyKey::Debug);
                InputEffect::None
            }
            WatchKey::CopyDebug => {
                self.set_notice(COPY_MOVED);
                InputEffect::None
            }
            WatchKey::OpenPager => {
                self.overlays.help_open = false;
                match self.selected_row() {
                    Some(row) if row.path.is_file() => InputEffect::OpenPager(row.path.clone()),
                    Some(row) => {
                        let message = format!("no log file yet for {}", row.service_name);
                        self.set_notice(message);
                        InputEffect::None
                    }
                    None => {
                        self.set_notice("pager: no service selected");
                        InputEffect::None
                    }
                }
            }
            WatchKey::ToggleMouse => {
                self.mouse_enabled = !self.mouse_enabled;
                self.set_notice(if self.mouse_enabled {
                    "mouse capture on: wheel scrolls logs (hold Shift to select text)"
                } else {
                    "mouse capture off: drag to select and copy natively"
                });
                InputEffect::SetMouse(self.mouse_enabled)
            }
            WatchKey::TogglePause
            | WatchKey::ReplayBack
            | WatchKey::ReplayForward
            | WatchKey::ReplayFaster
            | WatchKey::ReplaySlower => {
                self.handle_replay_and_pause_key(key);
                InputEffect::None
            }
            _ => {
                self.handle_navigation_and_action_key(key);
                InputEffect::None
            }
        }
    }

    fn handle_view_and_overlay_key(&mut self, key: WatchKey) {
        match key {
            WatchKey::Help => {
                self.clear_notice();
                self.overlays.help_open = !self.overlays.help_open;
                self.overlays.scroll = 0;
            }
            WatchKey::Escape => self.escape(),
            WatchKey::ShowDetail => {
                let open = self.overlays.body_view != BodyView::ServiceDetail;
                self.clear_notice();
                self.close_overlays();
                if open {
                    self.overlays.body_view = BodyView::ServiceDetail;
                }
            }
            WatchKey::FocusNext => {
                self.overlays.focus = match self.overlays.focus {
                    PaneFocus::Services => PaneFocus::Logs,
                    PaneFocus::Logs => PaneFocus::Services,
                };
            }
            WatchKey::Zoom => {
                if self.overlays.body_view == BodyView::ServiceDetail {
                    self.overlays.body_view = BodyView::Panes;
                }
                self.overlays.zoomed = !self.overlays.zoomed;
            }
            WatchKey::ToggleEvidence => {
                let open = self.overlays.active_overlay != ActiveOverlay::Evidence;
                self.clear_notice();
                self.close_overlays();
                if open {
                    self.overlays.active_overlay = ActiveOverlay::Evidence;
                }
                self.overlays.scroll = 0;
            }
            WatchKey::ToggleDag => {
                let open = self.overlays.body_view != BodyView::Dag;
                self.clear_notice();
                self.close_overlays();
                if open {
                    self.overlays.body_view = BodyView::Dag;
                }
            }
            WatchKey::ToggleFiles => {
                let open = self.overlays.active_overlay != ActiveOverlay::Files;
                self.clear_notice();
                self.close_overlays();
                if open {
                    self.overlays.active_overlay = ActiveOverlay::Files;
                    self.overlays.files_inventory = Some(self.load_files_inventory());
                }
                self.overlays.scroll = 0;
            }
            WatchKey::CycleBandMode => {
                self.overlays.band_mode = match self.overlays.band_mode {
                    BandMode::Auto => BandMode::On,
                    BandMode::On => BandMode::Off,
                    BandMode::Off => BandMode::Auto,
                };
                self.set_notice(match self.overlays.band_mode {
                    BandMode::Auto => "telemetry band: auto",
                    BandMode::On => "telemetry band: on",
                    BandMode::Off => "telemetry band: off",
                });
            }
            WatchKey::CycleTelemetryWindow => {
                self.telemetry.window = self.telemetry.window.next();
                self.set_notice(format!(
                    "telemetry window: {}",
                    self.telemetry.window.label()
                ));
            }
            WatchKey::Yank => {
                self.overlays.help_open = false;
                self.clear_notice();
                self.overlays.input_mode = InputMode::CopyMenu;
            }
            WatchKey::JobPicker => {
                self.overlays.help_open = false;
                self.clear_notice();
                if self.jobs.jobs.is_empty() {
                    self.set_notice("no tracked jobs found");
                } else {
                    self.jobs.picker_index = self.current_job_index().unwrap_or(0);
                    self.overlays.input_mode = InputMode::JobPicker;
                }
            }
            _ => {}
        }
    }

    fn handle_replay_and_pause_key(&mut self, key: WatchKey) {
        match key {
            WatchKey::TogglePause => {
                if self.archive_mode
                    && let Some(replay) = self.replay.controller.as_mut()
                {
                    self.replay.active = true;
                    let playing = replay.toggle_play();
                    let badge = replay.badge();
                    let dot = Glyphs::for_style(&self.style).dot;
                    self.sync_replay_projection();
                    self.set_notice(format!(
                        "replay {}: {}",
                        if playing { "playing" } else { "paused" },
                        badge.summary_text(dot)
                    ));
                } else if self.logs.follow {
                    self.logs.follow = false;
                } else {
                    self.reset_log_view();
                }
            }
            WatchKey::ReplayBack | WatchKey::ReplayForward => {
                if self.archive_mode
                    && let Some(replay) = self.replay.controller.as_mut()
                {
                    self.replay.active = true;
                    let delta = if key == WatchKey::ReplayBack { -1 } else { 1 };
                    replay.step(delta);
                    let badge = replay.badge();
                    let dot = Glyphs::for_style(&self.style).dot;
                    self.sync_replay_projection();
                    self.set_notice(format!("replay scrub: {}", badge.summary_text(dot)));
                }
            }
            WatchKey::ReplayFaster | WatchKey::ReplaySlower => {
                if self.archive_mode
                    && let Some(replay) = self.replay.controller.as_mut()
                {
                    self.replay.active = true;
                    let delta = if key == WatchKey::ReplayFaster { 1 } else { -1 };
                    let speed = replay.adjust_speed(delta);
                    let badge = replay.badge();
                    let dot = Glyphs::for_style(&self.style).dot;
                    self.sync_replay_projection();
                    self.set_notice(format!(
                        "replay speed: {speed:.0}x ({})",
                        badge.summary_text(dot)
                    ));
                }
            }
            _ => {}
        }
    }

    fn handle_navigation_and_action_key(&mut self, key: WatchKey) {
        match key {
            WatchKey::Search => {
                let mode = if self.overlays.focus == PaneFocus::Logs
                    && self.overlays.body_view == BodyView::Panes
                {
                    InputMode::LogSearch
                } else {
                    InputMode::Search
                };
                self.begin_search(mode);
            }
            WatchKey::LogSearch => self.begin_search(InputMode::LogSearch),
            WatchKey::ToggleWrap => {
                self.logs.wrap = !self.logs.wrap;
                // A paused view keeps its top line (and cursor) when the
                // rows are rewrapped; following stays at the end.
                if let Some(anchor) = self.logs.anchor.as_mut() {
                    anchor.row = 0;
                }
                if self.logs.follow {
                    self.logs.scroll = 0;
                }
            }
            WatchKey::CycleSort => {
                let current = self.anchor_name();
                self.sort_mode = match self.sort_mode {
                    ServiceSort::Spec => ServiceSort::Triage,
                    ServiceSort::Triage => ServiceSort::Spec,
                };
                let fallback = self.selected_index;
                self.select_service(current.as_deref(), fallback);
            }
            WatchKey::Restart => self.request_restart(),
            WatchKey::GracefulCancel => self.request_graceful_cancel(),
            WatchKey::SelectNumber(number) => {
                let target = usize::from(number.saturating_sub(1));
                let count = self.effective().len();
                if target < count {
                    self.selected_index = target;
                    self.anchor_selection();
                    self.after_selection_change();
                }
            }
            WatchKey::ToggleAllLogs => {
                self.logs.view_mode = match self.logs.view_mode {
                    LogViewMode::Selected => {
                        self.logs.all = Some(AllLogs::build(
                            &self.snapshot.services,
                            self.seed_lines,
                            &self.style,
                        ));
                        LogViewMode::All
                    }
                    LogViewMode::All => {
                        self.logs.all = None;
                        LogViewMode::Selected
                    }
                };
                self.reset_log_view();
            }
            WatchKey::PageUp => self.scroll_older(self.logs.viewport.page_rows()),
            WatchKey::PageDown => self.scroll_newer(self.logs.viewport.page_rows()),
            WatchKey::ScrollUp => self.scroll_older(MOUSE_SCROLL_ROWS),
            WatchKey::ScrollDown => self.scroll_newer(MOUSE_SCROLL_ROWS),
            WatchKey::Home => self.log_home(),
            WatchKey::End => self.reset_log_view(),
            WatchKey::MatchOlder => self.navigate(NavDirection::Older, NavTarget::Match),
            WatchKey::MatchNewer => self.navigate(NavDirection::Newer, NavTarget::Match),
            WatchKey::ErrorOlder => self.navigate(NavDirection::Older, NavTarget::Error),
            WatchKey::ErrorNewer => self.navigate(NavDirection::Newer, NavTarget::Error),
            WatchKey::Up | WatchKey::Down | WatchKey::First | WatchKey::Last => {
                if self.overlays.focus == PaneFocus::Logs
                    && self.overlays.body_view == BodyView::Panes
                {
                    match key {
                        WatchKey::Up => self.scroll_older(1),
                        WatchKey::Down => self.scroll_newer(1),
                        WatchKey::First => self.log_home(),
                        _ => self.reset_log_view(),
                    }
                } else {
                    let count = self.effective().len();
                    self.selected_index = apply_watch_key(self.selected_index, count, key);
                    self.anchor_selection();
                    self.after_selection_change();
                }
            }
            _ => {}
        }
    }

    /// `Esc`: close the topmost overlay, then clear search/filter, then unzoom.
    fn escape(&mut self) {
        self.overlays.scroll = 0;
        if self.overlays.help_open {
            self.overlays.help_open = false;
        } else if self.overlays.active_overlay != ActiveOverlay::None {
            self.overlays.active_overlay = ActiveOverlay::None;
        } else if self.overlays.body_view != BodyView::Panes {
            self.overlays.body_view = BodyView::Panes;
        } else if self.logs.query.is_some() || self.filter.is_some() {
            self.logs.query = None;
            self.logs.cursor = None;
            if self.filter.is_some() {
                // Back to the service the user chose before filtering.
                let name = self.anchor_name();
                self.filter = None;
                let fallback = self.selected_index;
                self.select_service(name.as_deref(), fallback);
            }
        } else if self.overlays.zoomed {
            self.overlays.zoomed = false;
        } else if self.logs.cursor.is_some() {
            self.logs.cursor = None;
        }
    }

    /// Why a mutating action cannot be armed right now, beyond the archive
    /// and read-only guards: the screen cannot show its target, or the job
    /// state cannot be read to check it.
    fn arming_blocker(&self) -> Option<&'static str> {
        if !self.frame_usable {
            Some("enlarge the terminal first")
        } else if self.notices.status_error.is_some() {
            Some("job state cannot be read right now")
        } else {
            None
        }
    }

    fn request_restart(&mut self) {
        self.overlays.help_open = false;
        self.clear_notice();
        if self.archive_mode {
            self.set_notice("archive replay: live cluster actions disabled");
            return;
        }
        if self.readonly {
            self.set_notice("read-only mode: mutating controls disabled");
            return;
        }
        if self.snapshot.scheduler.terminal {
            self.set_notice("restart: job already terminal");
            return;
        }
        if let Some(reason) = self.arming_blocker() {
            self.set_notice(format!("restart unavailable: {reason}"));
            return;
        }
        match self.selected_name() {
            None => self.set_notice("restart: no service selected"),
            Some(_) if !restart_supported(self.record, &self.snapshot.scheduler) => {
                self.set_notice("restart: the job is not running yet");
            }
            Some(service) => {
                self.overlays.pending_confirm_service = Some(service);
                self.overlays.input_mode = InputMode::Confirm(ConfirmAction::RestartService);
            }
        }
    }

    fn request_graceful_cancel(&mut self) {
        self.overlays.help_open = false;
        self.clear_notice();
        if self.archive_mode {
            self.set_notice("archive replay: live cluster actions disabled");
            return;
        }
        if self.readonly {
            self.set_notice("read-only mode: mutating controls disabled");
            return;
        }
        if self.snapshot.scheduler.terminal {
            self.set_notice("graceful stop: job already terminal");
            return;
        }
        if let Some(reason) = self.arming_blocker() {
            self.set_notice(format!("stop unavailable: {reason}"));
            return;
        }
        match stop_mode(self.record, &self.snapshot.scheduler) {
            StopMode::Graceful => {}
            StopMode::Withdraw => {
                self.overlays.pending_confirm_service = None;
                self.overlays.input_mode = InputMode::Confirm(ConfirmAction::WithdrawQueued);
                return;
            }
            StopMode::NotYet(reason) => {
                self.set_notice(format!("stop: {reason}"));
                return;
            }
        }
        let job_root = runtime_job_root_for_record(self.record);
        let control_dir = crate::runtime_control::control_dir_for_job_root(
            &job_root,
            self.record.backend == SubmissionBackend::Local,
        );
        if crate::runtime_control::graceful_cleanup_already_finished(
            &control_dir,
            self.snapshot.scheduler.terminal,
        ) {
            self.set_notice("graceful stop: supervisor teardown already finished");
            return;
        }
        self.overlays.pending_confirm_service = None;
        self.overlays.input_mode = InputMode::Confirm(ConfirmAction::GracefulCancel);
    }

    fn begin_search(&mut self, mode: InputMode) {
        self.clear_notice();
        self.close_overlays();
        let value = match mode {
            InputMode::LogSearch => self.logs.query.clone(),
            _ => self.filter.clone(),
        };
        let (lines, partials) = self.log_source();
        let total = lines.len() + partials.len();
        let origin = match self.logs.cursor {
            Some(cursor) => cursor + 1,
            None if self.logs.follow => total,
            None => self.logs.viewport.end_line.min(total),
        };
        self.overlays.search_saved = Some(SearchSaved {
            value: value.clone(),
            follow: self.logs.follow,
            scroll: self.logs.scroll,
            anchor: self.logs.anchor,
            cursor: self.logs.cursor,
            origin,
        });
        self.overlays.search_buffer = value.unwrap_or_default();
        self.overlays.input_mode = mode;
    }

    fn handle_search_key(&mut self, key: SearchKey) {
        match key {
            SearchKey::Char(ch) => {
                self.overlays.search_buffer.push(ch);
                self.apply_search_buffer();
            }
            SearchKey::Backspace => {
                self.overlays.search_buffer.pop();
                self.apply_search_buffer();
            }
            SearchKey::Clear => {
                self.overlays.search_buffer.clear();
                self.apply_search_buffer();
            }
            SearchKey::Submit => {
                let mode = self.overlays.input_mode;
                self.apply_search_buffer();
                self.overlays.input_mode = InputMode::Normal;
                self.overlays.search_saved = None;
                // Accepting a filter that hides the chosen service makes the
                // row now shown the choice.
                if mode == InputMode::Search
                    && self.selected_name() != self.selection_anchor
                    && let Some(name) = self.selected_name()
                {
                    self.selection_anchor = Some(name);
                    self.selection_explicit = true;
                }
            }
            SearchKey::Cancel => {
                let saved = self.overlays.search_saved.take();
                let mode = self.overlays.input_mode;
                self.overlays.input_mode = InputMode::Normal;
                self.overlays.search_buffer.clear();
                if let Some(saved) = saved {
                    match mode {
                        InputMode::LogSearch => {
                            self.logs.query = saved.value;
                            self.logs.follow = saved.follow;
                            self.logs.scroll = saved.scroll;
                            self.logs.anchor = saved.anchor;
                            self.logs.cursor = saved.cursor;
                        }
                        InputMode::Search => {
                            let name = self.anchor_name();
                            self.filter = saved.value;
                            let fallback = self.selected_index;
                            self.select_service(name.as_deref(), fallback);
                        }
                        InputMode::Normal
                        | InputMode::Confirm(_)
                        | InputMode::CopyMenu
                        | InputMode::JobPicker => {}
                    }
                }
            }
        }
    }

    /// Applies the prompt text on every keystroke (incremental search).
    fn apply_search_buffer(&mut self) {
        let value =
            (!self.overlays.search_buffer.is_empty()).then(|| self.overlays.search_buffer.clone());
        match self.overlays.input_mode {
            InputMode::Search => {
                let name = self.anchor_name();
                self.filter = value;
                self.select_service(name.as_deref(), 0);
            }
            InputMode::LogSearch => {
                self.logs.query = value;
                let Some(saved) = self.overlays.search_saved.clone() else {
                    return;
                };
                let found = self.logs.query.clone().and_then(|query| {
                    let (lines, partials) = self.log_source();
                    let total = lines.len() + partials.len();
                    let origin = saved.origin.min(total);
                    (0..origin)
                        .rev()
                        .chain((origin..total).rev())
                        .find(|&index| {
                            line_matches_query(log_line_at(lines, partials, index), &query)
                        })
                });
                match found {
                    Some(index) => self.focus_log_line(index),
                    None => {
                        self.logs.follow = saved.follow;
                        self.logs.scroll = saved.scroll;
                        self.logs.anchor = saved.anchor;
                        self.logs.cursor = saved.cursor;
                    }
                }
            }
            InputMode::Normal
            | InputMode::Confirm(_)
            | InputMode::CopyMenu
            | InputMode::JobPicker => {}
        }
    }
}
