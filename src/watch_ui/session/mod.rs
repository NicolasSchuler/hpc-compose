//! State transitions for a single watched job, independent of terminal control.

mod input;
mod logs;
mod state;
mod telemetry;

pub(super) use self::state::{
    ExitLogTail, ExitTargets, InputEffect, WatchLoopConfig, WatchLoopResult, outcome_for_status,
};

#[cfg(test)]
use self::state::WatchExitState;
use self::state::{
    JobListState, LogState, NoticeState, OverlayState, ReplayState, SearchSaved, TelemetryState,
};
use super::input::{
    ActiveOverlay, BandMode, BodyView, InputMode, LogViewMode, PaneFocus, TelemetryWindow,
    WatchHoldState,
};
use super::jobs::{ListedJobState, WatchObservation, same_job};
use super::liveness::{LivenessBadge, SourceLiveness};
use super::logs::ServiceLog;
use super::model::{
    FrameJobListView, FrameLogView, FrameOverlayView, FrameStatusView, FrameTelemetryView,
    LogAnchor, LogViewport, WatchFrameModel, frame_is_usable,
};
use super::preferences::{QuitAction, ServiceSort, WatchPrefs};
use super::replay::ArchiveReplayState;
use super::sampler::SamplerGapState;
use super::selection::{
    effective_services, first_failed_service_name, initial_selected_index, preserve_selected_index,
    selected_effective_service,
};
use super::telemetry::{
    FinishedRun, LiveRunStats, TELEMETRY_RING_CAPACITY, TelemetryTickSample, finished_run_history,
    gpu_is_primary, requested_resources, spec_requests_gpu,
};
use super::worker::probe_failure;
use crate::cli::HoldOnExit;
use crate::insight::service_graph::ServiceGraph;
use crate::job::measurements::load_declared_phases_for_record;
use crate::job::observations::{
    JobEvent, PsServiceRow, PsSnapshot, WalltimeProgress, WatchOutcome,
};
use crate::job::repository::{SchedulerSource, SubmissionBackend, SubmissionRecord};
use crate::output::HintContext;
use crate::term::StyleContext;
use anyhow::Result;
use std::time::{Duration, Instant};

pub(super) const EXIT_LOG_TAIL_LINES: usize = 20;
pub(super) const MOUSE_SCROLL_ROWS: usize = 3;

/// Live pattern findings are recomputed at most this often.
const LIVE_FINDINGS_INTERVAL: Duration = Duration::from_secs(5);
/// The declared-idle GPU phases of a live job are re-read at most this often.
const DECLARED_IDLE_REFRESH_INTERVAL: Duration = Duration::from_secs(30);

const NOTICE_DURATION: Duration = Duration::from_secs(4);
/// How long the row of a service that just became ready stays lit.
const NEWLY_READY_DURATION: Duration = Duration::from_secs(2);

/// All mutable UI state of one watch session.
pub(super) struct WatchSession<'r> {
    record: &'r SubmissionRecord,
    pub(super) seed_lines: usize,
    hold_on_exit: HoldOnExit,
    quit_action: QuitAction,
    readonly: bool,
    pub(super) archive_mode: bool,
    hint_context: HintContext,
    pub(super) style: StyleContext,
    pub(super) snapshot: PsSnapshot,
    selected_index: usize,
    /// The service the user chose, by name. A filter can hide it and a
    /// snapshot can reorder it; the selection returns to it when it is
    /// listed again instead of landing on whatever row has its index.
    selection_anchor: Option<String>,
    /// The selection came from `--service` or the user: a job failure does
    /// not move it to the failed service.
    selection_explicit: bool,
    filter: Option<String>,
    pub(super) sort_mode: ServiceSort,
    /// The last frame showed the watch screen, not the resize view. Mutating
    /// actions are only armed on a usable screen.
    frame_usable: bool,
    /// Width of the last frame, for the quit guard of a dev session.
    frame_width: usize,
    pub(super) mouse_enabled: bool,
    pub(super) terminal_outcome: Option<WatchOutcome>,
    pub(super) command_hint: Option<String>,
    service_graph: Option<ServiceGraph>,
    /// Preferences the session started with, carried into job switches.
    pub(super) prefs: WatchPrefs,
    pub(super) logs: LogState,
    pub(super) telemetry: TelemetryState,
    pub(super) replay: ReplayState,
    pub(super) overlays: OverlayState,
    pub(super) jobs: JobListState,
    pub(super) notices: NoticeState,
}

/// Reorders services so dependencies come before their dependents (graph
/// layer, then declaration order). Services the graph does not know keep
/// their relative order at the end.
pub(super) fn order_services_topologically(
    services: &mut [PsServiceRow],
    graph: Option<&ServiceGraph>,
) {
    let Some(graph) = graph.filter(|graph| !graph.edges.is_empty()) else {
        return;
    };
    services.sort_by_key(|service| {
        graph
            .node(&service.service_name)
            .map_or(usize::MAX, |node| node.layer)
    });
}

/// Builds the initial archive DVR replay controller when inspecting an archive
/// with either finished-run ticks or lifecycle events.
fn build_initial_replay(
    record: &SubmissionRecord,
    finished_run: Option<&FinishedRun>,
    events: Vec<JobEvent>,
    archive_mode: bool,
    archive_replay: bool,
) -> Option<ArchiveReplayState> {
    if !archive_mode {
        return None;
    }
    let declared_phases = load_declared_phases_for_record(None, record, true);
    if let Some(run) = finished_run {
        let ev_min = events.iter().map(|e| e.ts_unix).min();
        let ev_max = events.iter().map(|e| e.ts_unix).max();
        let t0 = ev_min.map_or(run.t0_unix, |m| run.t0_unix.min(m));
        let t_end = ev_max.map_or(run.t_end_unix, |m| run.t_end_unix.max(m));
        Some(ArchiveReplayState::new(
            run.ticks.clone(),
            events,
            declared_phases,
            t0,
            t_end,
            archive_replay,
        ))
    } else if !events.is_empty() {
        let t0 = events
            .iter()
            .map(|e| e.ts_unix)
            .min()
            .unwrap_or(record.submitted_at);
        let t_end = events.iter().map(|e| e.ts_unix).max().unwrap_or(t0);
        Some(ArchiveReplayState::new(
            Vec::new(),
            events,
            declared_phases,
            t0,
            t_end,
            archive_replay,
        ))
    } else {
        None
    }
}

impl<'r> WatchSession<'r> {
    pub(super) fn new(record: &'r SubmissionRecord, config: WatchLoopConfig<'_>) -> Result<Self> {
        let WatchLoopConfig {
            initial:
                WatchObservation {
                    mut snapshot,
                    telemetry: mut initial_telemetry,
                    finished_run,
                    events,
                    mut archive_time,
                    state_error,
                },
            initial_service,
            lines,
            hold_on_exit,
            prefs,
            style,
            service_graph,
            mut jobs,
            jobs_total,
        } = config;
        order_services_topologically(&mut snapshot.services, service_graph.as_ref());
        if let Some(job) = jobs.iter_mut().find(|job| same_job(&job.record, record)) {
            job.state =
                ListedJobState::classify(&snapshot.scheduler.state, snapshot.scheduler.failed);
        }
        let sort_mode = prefs.sort;
        let archive_mode = prefs.archive_mode;
        let readonly = prefs.readonly || archive_mode;
        let hint_context = prefs.hint_context_for(record);
        let initial = initial_selected_index(&snapshot, initial_service)?;
        let initial_name = snapshot
            .services
            .get(initial)
            .map(|row| row.service_name.clone());
        let selected_index = preserve_selected_index(
            &snapshot.services,
            None,
            sort_mode,
            initial_name.as_deref(),
            initial,
        );
        let selected_log = ServiceLog::seed(
            selected_effective_service(&snapshot.services, None, sort_mode, selected_index),
            lines,
        );
        let mut liveness = SourceLiveness::default();
        if archive_mode
            || record.backend == SubmissionBackend::Local
            || snapshot.scheduler.source != SchedulerSource::LocalOnly
        {
            liveness.last_ok = Some(Instant::now());
        } else if let Some(error) = probe_failure(&snapshot.scheduler) {
            liveness.last_error = Some(error);
        }
        let mut telemetry_history = Vec::with_capacity(TELEMETRY_RING_CAPACITY);
        let mut telemetry_recent = Vec::new();
        let mut live_run_stats = LiveRunStats::default();
        if let Some(run) = &finished_run {
            (telemetry_history, telemetry_recent) = finished_run_history(run);
        }
        if telemetry_history.is_empty()
            && let Some(telemetry) = initial_telemetry.as_ref()
        {
            let tick = telemetry.to_tick_sample();
            live_run_stats.push(&tick);
            telemetry_history.push(tick);
        }
        live_run_stats.refresh();
        let base_snapshot = snapshot.clone();
        let base_telemetry = initial_telemetry.clone();
        let mut replay_controller = build_initial_replay(
            record,
            finished_run.as_ref(),
            events,
            archive_mode,
            prefs.archive_replay,
        );
        let replay_active = archive_mode && prefs.archive_replay && replay_controller.is_some();
        if replay_active && let Some(state) = replay_controller.as_mut() {
            state.sync_cache();
            initial_telemetry = state.materialize_telemetry(base_telemetry.as_ref());
            snapshot = state.materialize_snapshot(&base_snapshot);
            if let Some(job) = jobs.iter_mut().find(|job| same_job(&job.record, record)) {
                job.state =
                    ListedJobState::classify(&snapshot.scheduler.state, snapshot.scheduler.failed);
            }
            archive_time = Some(state.cursor_unix());
        }
        let gpu_requested = spec_requests_gpu(record);
        let jobs_total = jobs_total.max(jobs.len());
        let log_wrap = prefs.wrap;
        let mouse_enabled = prefs.mouse;
        let archive_root = prefs.archive_root.clone();
        Ok(Self {
            record,
            seed_lines: lines,
            hold_on_exit,
            quit_action: prefs.quit_action,
            readonly,
            archive_mode,
            hint_context,
            style,
            snapshot,
            selection_anchor: initial_name,
            selection_explicit: initial_service.is_some(),
            selected_index,
            filter: None,
            sort_mode,
            frame_usable: true,
            frame_width: usize::MAX,
            mouse_enabled,
            terminal_outcome: None,
            command_hint: None,
            service_graph,
            prefs,
            logs: LogState {
                selected: selected_log,
                all: None,
                view_mode: LogViewMode::Selected,
                follow: true,
                scroll: 0,
                anchor: None,
                query: None,
                wrap: log_wrap,
                cursor: None,
                unseen_while_paused: 0,
                viewport: LogViewport::default(),
                error: None,
            },
            telemetry: TelemetryState {
                current: initial_telemetry,
                history: telemetry_history,
                recent: telemetry_recent,
                live_run_stats,
                window: TelemetryWindow::default(),
                sampler_gap_state: SamplerGapState::default(),
                tail_has_data: false,
                finished_run,
                live_findings: Vec::new(),
                live_findings_stale: true,
                live_findings_at: None,
                declared_idle: Vec::new(),
                declared_idle_at: None,
                gpu_requested,
                requested_resources: requested_resources(record),
            },
            replay: ReplayState {
                base_snapshot,
                base_telemetry,
                controller: replay_controller,
                active: replay_active,
                archive_time,
                archive_root,
            },
            overlays: OverlayState {
                body_view: BodyView::Panes,
                active_overlay: ActiveOverlay::None,
                help_open: false,
                band_mode: BandMode::Auto,
                input_mode: InputMode::Normal,
                pending_confirm_service: None,
                confirm_visible: false,
                search_buffer: String::new(),
                search_saved: None,
                files_inventory: None,
                scroll: 0,
                focus: PaneFocus::Services,
                zoomed: false,
            },
            jobs: JobListState {
                jobs,
                total: jobs_total,
                picker_index: 0,
            },
            notices: NoticeState {
                notice: None,
                notice_until: None,
                newly_ready: Vec::new(),
                newly_ready_expiries: Vec::new(),
                status_error: state_error,
                status_ok_at: Instant::now(),
                liveness,
            },
        })
    }

    /// Index of the watched job in the jobs list.
    fn current_job_index(&self) -> Option<usize> {
        self.jobs
            .jobs
            .iter()
            .position(|job| same_job(&job.record, self.record))
    }

    /// The job `step` places away from the watched one (wrapping), or `None`
    /// when there is nothing to switch to.
    fn neighbor_job(&self, step: isize) -> Option<usize> {
        let count = self.jobs.jobs.len();
        if count < 2 {
            return None;
        }
        let current = self.current_job_index().unwrap_or(0) as isize;
        Some((current + step).rem_euclid(count as isize) as usize)
    }

    fn effective(&self) -> Vec<&PsServiceRow> {
        effective_services(
            &self.snapshot.services,
            self.filter.as_deref(),
            self.sort_mode,
        )
    }

    fn selected_row(&self) -> Option<&PsServiceRow> {
        self.effective().get(self.selected_index).copied()
    }

    fn selected_name(&self) -> Option<String> {
        self.selected_row().map(|row| row.service_name.clone())
    }

    /// The service the selection should stay on: the one the user chose,
    /// even while a filter hides it.
    fn anchor_name(&self) -> Option<String> {
        self.selection_anchor
            .clone()
            .or_else(|| self.selected_name())
    }

    /// Records an explicit choice of the selected row.
    fn anchor_selection(&mut self) {
        self.selection_anchor = self.selected_name();
        self.selection_explicit = true;
    }

    pub(super) fn set_notice(&mut self, message: impl Into<String>) {
        self.notices.notice = Some(message.into());
        self.notices.notice_until = Some(Instant::now() + NOTICE_DURATION);
    }

    /// Drops the transient notice when another operation starts, so the
    /// footer never describes an earlier action over a new prompt or view.
    fn clear_notice(&mut self) {
        self.notices.notice = None;
        self.notices.notice_until = None;
    }

    /// Ends the transient notice and highlight whose time is up; returns
    /// whether the view changed.
    pub(super) fn expire_transients(&mut self, now: Instant) -> bool {
        let is_over = |until: Option<Instant>| until.is_some_and(|deadline| now >= deadline);
        let notice_over = is_over(self.notices.notice_until);
        if notice_over {
            self.clear_notice();
        }
        let before_len = self.notices.newly_ready_expiries.len();
        self.notices
            .newly_ready_expiries
            .retain(|(_, deadline)| now < *deadline);
        let highlight_over = self.notices.newly_ready_expiries.len() != before_len;
        if highlight_over {
            self.notices.newly_ready = self
                .notices
                .newly_ready_expiries
                .iter()
                .map(|(name, _)| name.clone())
                .collect();
        }
        notice_over || highlight_over
    }

    fn select_service(&mut self, name: Option<&str>, fallback: usize) {
        self.selected_index = preserve_selected_index(
            &self.snapshot.services,
            self.filter.as_deref(),
            self.sort_mode,
            name,
            fallback,
        );
        self.after_selection_change();
    }

    /// Detects a terminal scheduler state. Returns the outcome when the loop
    /// should exit; holds the view (per `--hold-on-exit`) otherwise.
    pub(super) fn check_terminal(&mut self) -> Option<WatchOutcome> {
        if self.terminal_outcome.is_some() || !self.snapshot.scheduler.terminal {
            return None;
        }
        let outcome = if self.snapshot.scheduler.failed {
            WatchOutcome::Failed(self.snapshot.scheduler.clone())
        } else {
            WatchOutcome::Completed(self.snapshot.scheduler.clone())
        };
        if matches!(outcome, WatchOutcome::Failed(_))
            && let Some(failed) =
                first_failed_service_name(&self.snapshot.services).map(str::to_string)
        {
            if self.selection_explicit {
                // A service the user asked for stays selected; the failure
                // is named instead of taking the selection away.
                if self.selected_name().as_deref() != Some(failed.as_str()) {
                    self.set_notice(format!(
                        "job failed in {failed}; selection stays on {}",
                        self.selected_name().unwrap_or_else(|| "-".to_string())
                    ));
                }
            } else {
                self.filter = None;
                let fallback = self.selected_index;
                self.select_service(Some(&failed), fallback);
                self.selection_anchor = Some(failed);
                self.overlays.focus = PaneFocus::Services;
            }
        }
        if should_hold_on_exit(self.hold_on_exit, &outcome) {
            self.terminal_outcome = Some(outcome);
            None
        } else {
            Some(outcome)
        }
    }

    pub(super) fn frame_model<'a>(
        &'a self,
        now: u64,
        walltime: Option<&'a WalltimeProgress>,
        badge: &'a LivenessBadge,
    ) -> WatchFrameModel<'a> {
        let (log_lines, log_partials) = self.log_source();
        let error_banner = self
            .notices
            .status_error
            .as_deref()
            .map(|error| format!("status refresh failed: {error}"))
            .or_else(|| {
                self.notices
                    .liveness
                    .last_error
                    .as_deref()
                    .map(|error| format!("scheduler probe failed: {error}"))
            })
            .or_else(|| self.logs.error.clone());
        let hold_state = self
            .terminal_outcome
            .as_ref()
            .map(|outcome| WatchHoldState {
                failed: matches!(outcome, WatchOutcome::Failed(_)),
            });
        let (telemetry_history, telemetry_recent, active_live_stats) = if self.replay.active
            && let Some(replay) = self.replay.controller.as_ref()
        {
            (
                replay.cached_history(),
                replay.cached_recent(),
                replay.cached_stats(),
            )
        } else {
            (
                self.telemetry.history.as_slice(),
                self.telemetry.recent.as_slice(),
                &self.telemetry.live_run_stats,
            )
        };
        let gpu_primary = gpu_is_primary(telemetry_history);
        let newest_tick_ts = telemetry_history
            .last()
            .and_then(TelemetryTickSample::newest_at);
        let current_ts = (!self.snapshot.scheduler.terminal && !self.archive_mode)
            .then_some(now)
            .max(newest_tick_ts);
        let max_node_gap_s = if self.telemetry.finished_run.is_none() && !self.archive_mode {
            self.telemetry
                .sampler_gap_state
                .max_per_node_gap_seconds(gpu_primary, current_ts)
        } else {
            0
        };
        let replay_at_end = self.replay.active
            && self
                .replay
                .controller
                .as_ref()
                .is_some_and(|r| r.cursor_unix() >= r.bounds().1)
            && self.snapshot.scheduler.terminal;
        WatchFrameModel {
            snapshot: &self.snapshot,
            selected_index: self.selected_index,
            walltime_progress: walltime,
            hold_state,
            readonly: self.readonly,
            archive_mode: self.archive_mode,
            replay_badge: self
                .replay
                .active
                .then(|| {
                    self.replay
                        .controller
                        .as_ref()
                        .map(ArchiveReplayState::badge)
                })
                .flatten(),
            hint_context: &self.hint_context,
            filter: self.filter.as_deref(),
            sort_mode: self.sort_mode,
            mouse_enabled: self.mouse_enabled,
            quit_action: self.quit_action,
            now,
            style: self.style,
            service_graph: self.service_graph.as_ref(),
            logs: FrameLogView {
                lines: log_lines,
                partials: log_partials,
                prefix_cells: self.log_prefix_cells(),
                follow: self.logs.follow,
                scroll: self.logs.scroll,
                anchor: self.logs.anchor,
                view_mode: self.logs.view_mode,
                query: self.logs.query.as_deref(),
                wrap: self.logs.wrap,
                unseen_while_paused: self.logs.unseen_while_paused,
                cursor: self.logs.cursor,
                copy: self.log_copy_target(),
            },
            telemetry: FrameTelemetryView {
                current: self.telemetry.current.as_ref(),
                history: telemetry_history,
                recent: telemetry_recent,
                window: self.telemetry.window,
                max_node_gap_s,
                finished: (!self.replay.active || replay_at_end)
                    .then_some(self.telemetry.finished_run.as_ref())
                    .flatten(),
                live_findings: &self.telemetry.live_findings,
                gpu_requested: self.telemetry.gpu_requested,
                requested_resources: &self.telemetry.requested_resources,
                live_run_stats: ((self.telemetry.finished_run.is_none() && !self.archive_mode)
                    || (self.replay.active && !replay_at_end))
                    .then_some(active_live_stats),
            },
            overlays: FrameOverlayView {
                body_view: self.overlays.body_view,
                active_overlay: self.overlays.active_overlay,
                help_open: self.overlays.help_open,
                band_mode: self.overlays.band_mode,
                input_mode: self.overlays.input_mode,
                pending_confirm_service: self.overlays.pending_confirm_service.as_deref(),
                search_buffer: &self.overlays.search_buffer,
                focus: self.overlays.focus,
                zoomed: self.overlays.zoomed,
                files: self.overlays.files_inventory.as_ref(),
                scroll: self.overlays.scroll,
            },
            jobs: FrameJobListView {
                jobs: &self.jobs.jobs,
                total: self.jobs.total,
                picker_index: self.jobs.picker_index,
            },
            status: FrameStatusView {
                notice: self.notices.notice.as_deref(),
                error_banner,
                state_age_seconds: self
                    .notices
                    .status_error
                    .as_ref()
                    .map(|_| self.notices.status_ok_at.elapsed().as_secs()),
                liveness: Some(badge),
                newly_ready: &self.notices.newly_ready,
            },
        }
    }

    /// Records the terminal size the next frame is drawn at. Shrinking to the
    /// resize view dismisses an open confirmation (no request is sent), so no
    /// `y` can confirm a target that is not on screen. Returns whether the
    /// view changed.
    pub(super) fn note_terminal_size(&mut self, width: usize, height: usize) -> bool {
        self.frame_width = width;
        let usable = frame_is_usable(width, height);
        let changed = usable != self.frame_usable;
        self.frame_usable = usable;
        if !usable && let InputMode::Confirm(action) = self.overlays.input_mode {
            self.dismiss_confirm(action, Some("terminal too small"));
            return true;
        }
        changed
    }

    /// Takes what the last frame showed. The paused log position is kept
    /// while a view hides the log pane (details, DAG, a zoomed list), and a
    /// confirmation the frame could not show in full is dismissed. Returns
    /// whether another frame is needed.
    pub(super) fn after_render(
        &mut self,
        view: Option<LogViewport>,
        confirm_shown: bool,
        overlay_scroll: Option<usize>,
    ) -> bool {
        if let Some(scroll) = overlay_scroll {
            self.overlays.scroll = scroll;
        }
        if let Some(view) = view {
            self.logs.viewport = view;
            if !self.logs.follow {
                // The pane names its top record; the next frame starts there
                // even if the pane changes size or wrapping meanwhile.
                self.logs.scroll = view.scroll;
                self.logs.anchor = (view.end_line > view.first_line).then_some(LogAnchor {
                    line: view.first_line,
                    row: view.first_row,
                });
            }
        }
        self.overlays.confirm_visible = confirm_shown;
        if let InputMode::Confirm(action) = self.overlays.input_mode
            && !confirm_shown
        {
            self.dismiss_confirm(action, Some("terminal too small to show its target"));
            return true;
        }
        false
    }

    pub(super) fn into_result(self, outcome: WatchOutcome) -> WatchLoopResult {
        #[cfg(test)]
        let selected_service = self.selected_name();
        let exit_tail = if self.logs.selected.service_name.is_empty() {
            None
        } else {
            let lines = self.exit_tail_lines();
            (!lines.is_empty()).then(|| ExitLogTail {
                service: self.logs.selected.service_name.clone(),
                lines,
            })
        };
        WatchLoopResult {
            outcome,
            command_hint: self.command_hint,
            hint_job: None,
            exit_tail,
            targets: None,
            #[cfg(test)]
            state: WatchExitState {
                selected_service,
                filter: self.filter,
                log_view_mode: self.logs.view_mode,
                log_query: self.logs.query,
                log_wrap: self.logs.wrap,
                sort_mode: self.sort_mode,
                body_view: self.overlays.body_view,
                active_overlay: self.overlays.active_overlay,
                help_open: self.overlays.help_open,
                input_mode: self.overlays.input_mode,
                band_mode: self.overlays.band_mode,
                focus: self.overlays.focus,
                zoomed: self.overlays.zoomed,
                mouse_enabled: self.mouse_enabled,
                follow_logs: self.logs.follow,
                log_scroll: self.logs.scroll,
                log_cursor: self.logs.cursor,
                notice: self.notices.notice,
                job_id: self.record.job_id.clone(),
            },
        }
    }
}

pub(super) fn should_hold_on_exit(policy: HoldOnExit, outcome: &WatchOutcome) -> bool {
    match policy {
        HoldOnExit::Never => false,
        HoldOnExit::Failure => matches!(outcome, WatchOutcome::Failed(_)),
        HoldOnExit::Always => matches!(
            outcome,
            WatchOutcome::Completed(_) | WatchOutcome::Failed(_)
        ),
    }
}
