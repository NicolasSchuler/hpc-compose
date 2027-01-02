//! State transitions for a single watched job, independent of terminal control.

use super::actions::{
    StopMode, copy_menu_command, copy_to_clipboard, request_service_restart, restart_supported,
    stop_mode,
};
use super::input::{
    BandMode, COPY_MOVED, ConfirmAction, ConfirmKey, CopyKey, InputMode, LogViewMode, PaneFocus,
    PickerKey, SearchKey, TelemetryWindow, WatchHoldState, WatchInput, WatchKey, apply_watch_key,
};
use super::jobs::{
    ListedJob, ListedJobState, WatchObservation, discover_job_list, same_job, watch_service_graph,
};
use super::liveness::{LivenessBadge, SourceLiveness};
use super::logs::{
    AllLogs, ServiceLog, TailUpdate, line_matches_query, log_line_at, read_log_suffix,
};
use super::model::{LogAnchor, LogViewport, STOPS_JOB_HINT, WatchFrameModel, frame_is_usable};
use super::preferences::{QuitAction, ServiceSort, WatchPrefs};
use super::replay::ArchiveReplayState;
use super::sampler::SamplerGapState;
use super::selection::{
    effective_services, first_failed_service_name, initial_selected_index, preserve_selected_index,
    selected_effective_service,
};
use super::services::{newly_ready, service_is_live_ready};
use super::telemetry::{
    FinishedRun, LiveRunStats, TELEMETRY_RING_CAPACITY, TelemetryTickSample, WatchTelemetry,
    finished_run_history, gpu_is_primary, live_chart_origin, live_pattern_findings,
    push_recent_sample, push_telemetry_sample, requested_resources, spec_requests_gpu,
};
use super::text::{skip_cells, strip_ansi, visible_width, wrapped_row_count};
use super::widgets::Glyphs;
use super::worker::{DrainedWorker, ProbeEvent, probe_failure};
use crate::cli::HoldOnExit;
use crate::insight::files::{
    JobFilesInventory, LogSeverity, build_job_files_inventory, build_job_files_inventory_with,
    log_severity,
};
use crate::insight::patterns::PatternFinding;
use crate::insight::run_telemetry::{PhaseInterval, declared_idle_gpu_intervals};
use crate::insight::service_graph::ServiceGraph;
use crate::job::lifecycle::WithdrawOutcome;
use crate::job::measurements::load_declared_phases_for_record;
use crate::job::observations::{
    PsServiceRow, PsSnapshot, SchedulerOptions, SchedulerStatus, WalltimeProgress, WatchOutcome,
    try_load_runtime_state,
};
use crate::job::repository::{
    SchedulerSource, SubmissionBackend, SubmissionRecord, runtime_job_root_for_record,
};
use crate::output::HintContext;
use crate::term::StyleContext;
use anyhow::Result;
use std::path::PathBuf;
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

/// The outcome to report for `status`: detached while the job runs, else
/// its terminal result.
pub(super) fn outcome_for_status(status: &SchedulerStatus) -> WatchOutcome {
    let status = status.clone();
    if !status.terminal {
        WatchOutcome::Interrupted(status)
    } else if status.failed {
        WatchOutcome::Failed(status)
    } else {
        WatchOutcome::Completed(status)
    }
}

/// Lines printed after leaving the alternate screen so the end of the
/// service's output is not lost with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ExitLogTail {
    pub(super) service: String,
    pub(super) lines: Vec<String>,
}

#[derive(Debug)]
pub(super) struct WatchLoopResult {
    pub(super) outcome: WatchOutcome,
    pub(super) command_hint: Option<String>,
    /// The job `command_hint` belongs to whenever it needs disambiguation
    /// (after exiting on another job, or when copied for another job before
    /// switching back).
    pub(super) hint_job: Option<String>,
    pub(super) exit_tail: Option<ExitLogTail>,
    /// Set when the user exited on a different job than originally invoked:
    /// which job the tail belongs to, and which one the caller's summary
    /// reports on.
    pub(super) targets: Option<ExitTargets>,
    /// State captured when the loop exited; tests assert on this without a TTY.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) state: WatchExitState,
}

/// The jobs a watch exit names after the user switched jobs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ExitTargets {
    /// The job on screen at exit; the log tail is from it.
    pub(super) last_viewed: String,
    /// The job the watch was started on; its outcome is what the caller
    /// reports and summarizes.
    pub(super) invoked: String,
}

/// UI state at loop exit (test observability).
#[derive(Debug, Clone)]
#[cfg_attr(not(test), allow(dead_code))]
pub(super) struct WatchExitState {
    pub(super) selected_service: Option<String>,
    pub(super) filter: Option<String>,
    pub(super) log_view_mode: LogViewMode,
    pub(super) log_query: Option<String>,
    pub(super) log_wrap: bool,
    pub(super) sort_mode: ServiceSort,
    pub(super) show_detail: bool,
    pub(super) show_help: bool,
    pub(super) show_evidence: bool,
    pub(super) input_mode: InputMode,
    pub(super) band_mode: BandMode,
    pub(super) focus: PaneFocus,
    pub(super) zoomed: bool,
    pub(super) mouse_enabled: bool,
    pub(super) follow_logs: bool,
    pub(super) log_scroll: usize,
    pub(super) log_cursor: Option<usize>,
    pub(super) notice: Option<String>,
    pub(super) show_dag: bool,
    pub(super) show_files: bool,
    /// Job watched when the loop exited (differs after `<`, `>`, or `J`).
    pub(super) job_id: String,
}

pub(super) struct WatchLoopConfig<'a> {
    pub(super) initial: WatchObservation,
    pub(super) initial_service: Option<&'a str>,
    pub(super) lines: usize,
    pub(super) hold_on_exit: HoldOnExit,
    pub(super) prefs: WatchPrefs,
    pub(super) style: StyleContext,
    /// Dependency graph of the watched job, when its spec is readable.
    pub(super) service_graph: Option<ServiceGraph>,
    /// Tracked jobs for the jobs strip and picker (empty disables both).
    pub(super) jobs: Vec<ListedJob>,
    /// Tracked jobs found before `jobs` was cut to the most recent ones.
    pub(super) jobs_total: usize,
}

impl<'a> WatchLoopConfig<'a> {
    /// Builds the offline read-only watch loop configuration shared by archive
    /// inspection (`watch --archive-root`) and asciinema `.cast` export.
    pub(super) fn for_archive(
        record: &SubmissionRecord,
        initial_service: Option<&'a str>,
        lines: usize,
        mut prefs: WatchPrefs,
        style: StyleContext,
        options: &SchedulerOptions,
    ) -> Result<Self> {
        prefs.archive_mode = true;
        prefs.readonly = true;
        let initial = WatchObservation::load(record, &prefs, options)?;
        let service_graph = Some(watch_service_graph(record, &initial.snapshot));
        let (jobs, jobs_total) = prefs
            .archive_root
            .as_deref()
            .map(|root| discover_job_list(record, Some(root)))
            .unwrap_or_default();
        Ok(Self {
            initial,
            initial_service,
            lines,
            hold_on_exit: HoldOnExit::Always,
            prefs,
            style,
            service_graph,
            jobs,
            jobs_total,
        })
    }
}

/// Side effects a key press asks the loop to perform with terminal access.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum InputEffect {
    None,
    Exit(WatchOutcome),
    Redraw,
    Refresh,
    OpenPager(PathBuf),
    SetMouse(bool),
    /// Watch the job at this index of the jobs list instead.
    SwitchJob(usize),
    /// Take the queued job out of the queue (calls Slurm, so it can be slow).
    WithdrawJob,
}

/// State saved when a search prompt opens, restored on `Esc`.
#[derive(Debug, Clone)]
struct SearchSaved {
    value: Option<String>,
    follow: bool,
    scroll: usize,
    anchor: Option<LogAnchor>,
    cursor: Option<usize>,
    /// Matches are searched from this line upward while typing.
    origin: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NavDirection {
    Older,
    Newer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NavTarget {
    Match,
    Error,
}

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
    selected_log: ServiceLog,
    all_logs: Option<AllLogs>,
    log_view_mode: LogViewMode,
    telemetry: Option<WatchTelemetry>,
    telemetry_history: Vec<TelemetryTickSample>,
    /// Raw sampler ticks of the last 15 minutes, oldest first.
    telemetry_recent: Vec<TelemetryTickSample>,
    /// Exact whole-run statistics of the live ticks, apart from the chart's
    /// merged buckets.
    live_run_stats: LiveRunStats,
    /// Window the telemetry charts show (`t`).
    telemetry_window: TelemetryWindow,
    /// Compact `O(nodes)` per-node silence tracker streamed from the
    /// background worker's sampler tail.
    sampler_gap_state: SamplerGapState,
    /// The tail reader handed out a tick, so worker refreshes no longer
    /// feed the history.
    tail_has_data: bool,
    /// Shared derivation of the finished or archived run, loaded once.
    finished_run: Option<FinishedRun>,
    /// Authoritative final snapshot retained for archive DVR replay so
    /// scrubbing reconstructs intermediate states and returning to summary
    /// restores the full recorded outcome.
    base_snapshot: PsSnapshot,
    /// Unsliced base telemetry snapshot retained for archive DVR replay.
    base_telemetry: Option<WatchTelemetry>,
    /// Interactive archive DVR playback controller (`watch --archive-root --replay`).
    replay: Option<ArchiveReplayState>,
    /// True once the user started DVR replay (`--replay` or replay keys).
    replay_active: bool,
    /// Pattern findings of the live history.
    live_findings: Vec<PatternFinding>,
    /// The history grew since the live findings were computed.
    live_findings_stale: bool,
    live_findings_at: Option<Instant>,
    /// Declared-idle GPU phases of the live job, and when they were read.
    declared_idle: Vec<PhaseInterval>,
    declared_idle_at: Option<Instant>,
    /// Whether the spec asks for GPUs; `None` when it cannot be read.
    gpu_requested: Option<bool>,
    /// What the job asked Slurm for, shown while it is queued.
    requested_resources: Vec<String>,
    /// Services that became ready with a recent snapshot, and per-service
    /// deadlines until their rows stop lighting up.
    pub(super) newly_ready: Vec<String>,
    newly_ready_expiries: Vec<(String, Instant)>,
    archive_time: Option<u64>,
    liveness: SourceLiveness,
    pub(super) status_error: Option<String>,
    /// When the runtime state was last read successfully; its age is shown
    /// while a newer read fails.
    status_ok_at: Instant,
    log_error: Option<String>,
    show_help: bool,
    show_detail: bool,
    show_evidence: bool,
    band_mode: BandMode,
    pub(super) input_mode: InputMode,
    pub(super) pending_confirm_service: Option<String>,
    /// The last frame showed the watch screen, not the resize view. Mutating
    /// actions are only armed on a usable screen.
    frame_usable: bool,
    /// Width of the last frame, for the quit guard of a dev session.
    frame_width: usize,
    /// The last frame showed the open confirmation with its whole target and
    /// keys; `y` is only accepted then.
    confirm_visible: bool,
    search_buffer: String,
    search_saved: Option<SearchSaved>,
    pub(super) follow_logs: bool,
    pub(super) log_scroll: usize,
    /// While paused, the record at the top of the pane (see [`LogAnchor`]).
    /// Set from each frame; an explicit scroll clears it.
    log_anchor: Option<LogAnchor>,
    log_query: Option<String>,
    pub(super) log_wrap: bool,
    log_cursor: Option<usize>,
    pub(super) unseen_while_paused: usize,
    pub(super) notice: Option<String>,
    notice_until: Option<Instant>,
    focus: PaneFocus,
    zoomed: bool,
    pub(super) mouse_enabled: bool,
    pub(super) terminal_outcome: Option<WatchOutcome>,
    pub(super) command_hint: Option<String>,
    pub(super) log_view: LogViewport,
    service_graph: Option<ServiceGraph>,
    pub(super) jobs: Vec<ListedJob>,
    pub(super) jobs_total: usize,
    job_picker_index: usize,
    show_dag: bool,
    show_files: bool,
    files_inventory: Option<JobFilesInventory>,
    /// First content row of the help, quality or files overlay.
    overlay_scroll: usize,
    pub(super) archive_root: Option<PathBuf>,
    /// Preferences the session started with, carried into job switches.
    pub(super) prefs: WatchPrefs,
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
            jobs,
            jobs_total,
        } = config;
        order_services_topologically(&mut snapshot.services, service_graph.as_ref());
        let mut jobs = jobs;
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
        let sampler_gap_state = SamplerGapState::default();
        let tail_has_data = false;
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
        let mut replay = if archive_mode {
            let declared_phases = load_declared_phases_for_record(None, record, true);
            if let Some(run) = finished_run.as_ref() {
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
                    prefs.archive_replay,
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
                    prefs.archive_replay,
                ))
            } else {
                None
            }
        } else {
            None
        };
        let replay_active = archive_mode && prefs.archive_replay && replay.is_some();
        if replay_active && let Some(state) = replay.as_mut() {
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
            selection_anchor: initial_name.clone(),
            selection_explicit: initial_service.is_some(),
            selected_index,
            filter: None,
            sort_mode,
            selected_log,
            all_logs: None,
            log_view_mode: LogViewMode::Selected,
            telemetry: initial_telemetry,
            telemetry_history,
            telemetry_recent,
            live_run_stats,
            telemetry_window: TelemetryWindow::default(),
            sampler_gap_state,
            tail_has_data,
            finished_run,
            base_snapshot,
            base_telemetry,
            replay,
            replay_active,
            live_findings: Vec::new(),
            live_findings_stale: true,
            live_findings_at: None,
            declared_idle: Vec::new(),
            declared_idle_at: None,
            gpu_requested,
            requested_resources: requested_resources(record),
            newly_ready: Vec::new(),
            newly_ready_expiries: Vec::new(),
            archive_time,
            liveness,
            status_error: state_error,
            status_ok_at: Instant::now(),
            log_error: None,
            show_help: false,
            show_detail: false,
            show_evidence: false,
            band_mode: BandMode::Auto,
            input_mode: InputMode::Normal,
            pending_confirm_service: None,
            frame_usable: true,
            frame_width: usize::MAX,
            confirm_visible: false,
            search_buffer: String::new(),
            search_saved: None,
            follow_logs: true,
            log_scroll: 0,
            log_anchor: None,
            log_query: None,
            log_wrap: prefs.wrap,
            log_cursor: None,
            unseen_while_paused: 0,
            notice: None,
            notice_until: None,
            focus: PaneFocus::Services,
            zoomed: false,
            mouse_enabled: prefs.mouse,
            terminal_outcome: None,
            command_hint: None,
            log_view: LogViewport::default(),
            service_graph,
            jobs_total: jobs_total.max(jobs.len()),
            jobs,
            job_picker_index: 0,
            show_dag: false,
            show_files: false,
            files_inventory: None,
            overlay_scroll: 0,
            archive_root: prefs.archive_root.clone(),
            prefs,
        })
    }

    /// Index of the watched job in the jobs list.
    fn current_job_index(&self) -> Option<usize> {
        self.jobs
            .iter()
            .position(|job| same_job(&job.record, self.record))
    }

    /// The job `step` places away from the watched one (wrapping), or `None`
    /// when there is nothing to switch to.
    fn neighbor_job(&self, step: isize) -> Option<usize> {
        let count = self.jobs.len();
        if count < 2 {
            return None;
        }
        let current = self.current_job_index().unwrap_or(0) as isize;
        Some((current + step).rem_euclid(count as isize) as usize)
    }

    /// Builds the files drawer contents. Runs once per `F` press: digests and
    /// sizes need disk reads, so the frame never recomputes them.
    fn load_files_inventory(&self) -> JobFilesInventory {
        match self.archive_root.as_deref().filter(|_| self.archive_mode) {
            Some(root) => {
                let label = root.display().to_string();
                build_job_files_inventory(self.record, Some(root), Some(&label))
            }
            None => {
                let job_id = self.record.job_id.clone();
                let hints = &self.hint_context;
                build_job_files_inventory_with(self.record, None, None, &|subcommand, extra| {
                    hints.format_command(subcommand, Some(&job_id), extra)
                })
            }
        }
    }

    /// Command (or log text) the copy menu puts on the clipboard, or why it
    /// cannot.
    fn copy_menu_text(&self, key: CopyKey) -> Result<(String, &'static str), &'static str> {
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
    fn log_copy_target(&self) -> Option<(usize, &'static str)> {
        let (lines, partials) = self.log_source();
        let total = lines.len() + partials.len();
        if total == 0 {
            return None;
        }
        if let Some(cursor) = self.log_cursor {
            return Some((cursor.min(total - 1), "cursor line"));
        }
        if !self.follow_logs && self.log_view.end_line > self.log_view.first_line {
            return Some((
                (self.log_view.end_line - 1).min(total - 1),
                "last line on screen",
            ));
        }
        Some((total - 1, "latest line"))
    }

    fn handle_copy_key(&mut self, key: CopyKey) {
        self.input_mode = InputMode::Normal;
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
        let count = self.jobs.len();
        match key {
            PickerKey::Up => self.job_picker_index = self.job_picker_index.saturating_sub(1),
            PickerKey::Down => {
                self.job_picker_index = (self.job_picker_index + 1).min(count.saturating_sub(1));
            }
            PickerKey::Close => self.input_mode = InputMode::Normal,
            PickerKey::Select => {
                self.input_mode = InputMode::Normal;
                if self.current_job_index() != Some(self.job_picker_index)
                    && self.job_picker_index < count
                {
                    return InputEffect::SwitchJob(self.job_picker_index);
                }
            }
        }
        InputEffect::None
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
        self.notice = Some(message.into());
        self.notice_until = Some(Instant::now() + NOTICE_DURATION);
    }

    /// Drops the transient notice when another operation starts, so the
    /// footer never describes an earlier action over a new prompt or view.
    fn clear_notice(&mut self) {
        self.notice = None;
        self.notice_until = None;
    }

    /// Ends the transient notice and highlight whose time is up; returns
    /// whether the view changed.
    pub(super) fn expire_transients(&mut self, now: Instant) -> bool {
        let is_over = |until: Option<Instant>| until.is_some_and(|deadline| now >= deadline);
        let notice_over = is_over(self.notice_until);
        if notice_over {
            self.clear_notice();
        }
        let before_len = self.newly_ready_expiries.len();
        self.newly_ready_expiries
            .retain(|(_, deadline)| now < *deadline);
        let highlight_over = self.newly_ready_expiries.len() != before_len;
        if highlight_over {
            self.newly_ready = self
                .newly_ready_expiries
                .iter()
                .map(|(name, _)| name.clone())
                .collect();
        }
        notice_over || highlight_over
    }

    fn reset_log_view(&mut self) {
        self.follow_logs = true;
        self.log_scroll = 0;
        self.log_anchor = None;
        self.unseen_while_paused = 0;
        self.log_cursor = None;
    }

    /// Re-seeds the selected log after the selection may have changed.
    fn after_selection_change(&mut self) {
        let row = selected_effective_service(
            &self.snapshot.services,
            self.filter.as_deref(),
            self.sort_mode,
            self.selected_index,
        );
        let changed = self.selected_log.reseed_if_needed(row, self.seed_lines);
        if changed && self.log_view_mode == LogViewMode::Selected {
            self.reset_log_view();
        }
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

    fn apply_snapshot(&mut self, mut snapshot: PsSnapshot) {
        let name = self.anchor_name();
        order_services_topologically(&mut snapshot.services, self.service_graph.as_ref());
        self.snapshot = snapshot;
        // The watched job's strip glyph follows the live scheduler state.
        if let Some(index) = self.current_job_index() {
            self.jobs[index].state = ListedJobState::classify(
                &self.snapshot.scheduler.state,
                self.snapshot.scheduler.failed,
            );
        }
        let fallback = self.selected_index;
        self.select_service(name.as_deref(), fallback);
        if self
            .all_logs
            .as_ref()
            .is_some_and(|all| !all.tracks(&self.snapshot.services))
        {
            self.all_logs = Some(AllLogs::build(
                &self.snapshot.services,
                self.seed_lines,
                &self.style,
            ));
            self.reset_log_view();
        }
    }

    /// Applies everything the worker produced; returns whether to repaint.
    pub(super) fn apply_worker(&mut self, drained: DrainedWorker, now: Instant) -> bool {
        let mut changed = false;
        for event in drained.probes {
            self.liveness.record(event, now);
            changed = true;
        }
        let local = self.record.backend == SubmissionBackend::Local;
        if let Some(result) = drained.snapshot {
            changed = true;
            match result {
                Ok(snapshot) => {
                    let ready = newly_ready(&self.snapshot.services, &snapshot.services);
                    self.newly_ready_expiries.retain(|(name, deadline)| {
                        now < *deadline
                            && snapshot.services.iter().any(|service| {
                                service.service_name == *name && service_is_live_ready(service)
                            })
                    });
                    for name in ready {
                        let deadline = now + NEWLY_READY_DURATION;
                        if let Some(entry) = self
                            .newly_ready_expiries
                            .iter_mut()
                            .find(|(existing, _)| *existing == name)
                        {
                            entry.1 = deadline;
                        } else {
                            self.newly_ready_expiries.push((name, deadline));
                        }
                    }
                    self.newly_ready = self
                        .newly_ready_expiries
                        .iter()
                        .map(|(name, _)| name.clone())
                        .collect();
                    self.apply_snapshot(*snapshot);
                    self.status_error = None;
                    self.status_ok_at = now;
                    if local {
                        self.liveness
                            .record(ProbeEvent::Finished { error: None }, now);
                    }
                }
                Err(error) => {
                    if local {
                        self.liveness.record(
                            ProbeEvent::Finished {
                                error: Some(error.clone()),
                            },
                            now,
                        );
                    }
                    self.status_error = Some(error);
                }
            }
        }
        if let Some(Some(boxed)) = drained.telemetry {
            let mut telemetry = *boxed;
            // Preserve a latched one-shot terminal summary across subsequent ticks.
            if let Some(existing_summary) = self
                .telemetry
                .as_ref()
                .and_then(|t| t.terminal_summary.clone())
                && telemetry.terminal_summary.is_none()
            {
                telemetry.terminal_summary = Some(existing_summary);
            }
            // Without sampler files (an `sstat`-only job), the refreshes are
            // the only history there is.
            if !self.tail_has_data && self.finished_run.is_none() {
                let tick = telemetry.to_tick_sample();
                self.live_run_stats.push(&tick);
                self.live_run_stats.refresh();
                push_telemetry_sample(&mut self.telemetry_history, tick);
                self.live_findings_stale = true;
            }
            let incoming = Some(telemetry);
            if self.telemetry != incoming {
                self.telemetry = incoming;
                changed = true;
            }
        }
        if !drained.sampler_ticks.is_empty() || drained.sampler_gap_state.is_some() {
            changed |= self.apply_sampler_ticks(drained.sampler_ticks, drained.sampler_gap_state);
        }
        changed
    }

    pub(super) fn advance_replay(&mut self, dt: Duration) -> bool {
        if !self.replay_active {
            return false;
        }
        let changed = self.replay.as_mut().is_some_and(|state| state.advance(dt));
        if changed {
            self.sync_replay_projection();
        }
        changed
    }

    fn sync_replay_projection(&mut self) {
        if let Some(state) = self.replay.as_mut() {
            state.sync_cache();
            let tel = state.materialize_telemetry(self.base_telemetry.as_ref());
            let snapshot = state.materialize_snapshot(&self.base_snapshot);
            let cursor = state.cursor_unix();
            self.telemetry = tel;
            self.archive_time = Some(cursor);
            self.snapshot = snapshot;
            if let Some(index) = self.current_job_index() {
                self.jobs[index].state = ListedJobState::classify(
                    &self.snapshot.scheduler.state,
                    self.snapshot.scheduler.failed,
                );
            }
            let anchor = self.anchor_name();
            let fallback = self.selected_index;
            self.select_service(anchor.as_deref(), fallback);
        }
    }

    /// Returns `(t0_unix, t_end_unix)` of the replay timeline, when available.
    #[must_use]
    pub(super) fn replay_bounds(&self) -> Option<(u64, u64)> {
        self.replay.as_ref().map(ArchiveReplayState::bounds)
    }

    /// Keyframe timestamps across the archived run for deterministic `.cast` export.
    #[must_use]
    pub(super) fn replay_keyframe_timestamps(&self, max_frames: usize) -> Vec<u64> {
        self.replay
            .as_ref()
            .map(|r| r.keyframe_timestamps(max_frames))
            .unwrap_or_default()
    }

    /// Seeks the archive replay state directly to `ts_unix` for headless `.cast` export.
    pub(super) fn seek_replay_to_unix(&mut self, ts_unix: u64, speed: f64) {
        if let Some(state) = self.replay.as_mut() {
            self.replay_active = true;
            state.seek_to_unix(ts_unix, speed);
            self.sync_replay_projection();
        }
    }

    /// Restores the full finished-run summary projection for the closing `.cast` frame.
    pub(super) fn finish_replay_to_final_summary(&mut self) {
        self.replay_active = false;
        self.snapshot = self.base_snapshot.clone();
        if let Some(index) = self.current_job_index() {
            self.jobs[index].state = ListedJobState::classify(
                &self.snapshot.scheduler.state,
                self.snapshot.scheduler.failed,
            );
        }
        let anchor = self.anchor_name();
        let fallback = self.selected_index;
        self.select_service(anchor.as_deref(), fallback);
        if let Some(run) = self.finished_run.as_ref() {
            let (hist, rec) = finished_run_history(run);
            self.telemetry_history = hist;
            self.telemetry_recent = rec;
            self.archive_time = Some(run.t_end_unix);
        } else if let Some(replay) = self.replay.as_ref() {
            self.archive_time = Some(replay.bounds().1);
        }
        self.telemetry = self.base_telemetry.clone();
    }

    pub(super) fn badge(&self, now: Instant) -> LivenessBadge {
        let label = match self.record.backend {
            SubmissionBackend::Local => "state",
            SubmissionBackend::Slurm => match self.snapshot.scheduler.source {
                SchedulerSource::Sacct => "sacct",
                _ => "squeue",
            },
        };
        self.liveness.badge(label, now)
    }

    /// The lines of the active log view: committed lines and live partials.
    fn log_source(&self) -> (&[String], &[String]) {
        match (self.log_view_mode, &self.all_logs) {
            (LogViewMode::All, Some(all)) => (all.ring.lines(), &all.partials),
            _ => (
                self.selected_log.ring.lines(),
                self.selected_log.partial.as_slice(),
            ),
        }
    }

    fn log_prefix_cells(&self) -> usize {
        match (self.log_view_mode, &self.all_logs) {
            (LogViewMode::All, Some(all)) => all.prefix_cells(),
            _ => 0,
        }
    }

    /// Absorbs complete sampler ticks streamed from the background worker into
    /// the whole-run history and recent window; returns whether any arrived.
    pub(super) fn apply_sampler_ticks(
        &mut self,
        ticks: Vec<TelemetryTickSample>,
        gap_state: Option<SamplerGapState>,
    ) -> bool {
        if self.finished_run.is_some() {
            return false;
        }
        if let Some(gap_state) = gap_state {
            self.sampler_gap_state = gap_state;
        }
        if ticks.is_empty() {
            return false;
        }
        if !self.tail_has_data {
            // Refresh-built buckets carry no per-device readings; the
            // sampler's own ticks replace them.
            self.telemetry_history.clear();
            self.live_run_stats = LiveRunStats::default();
            self.tail_has_data = true;
        }
        for tick in ticks {
            self.live_run_stats.push(&tick);
            push_telemetry_sample(&mut self.telemetry_history, tick.clone());
            push_recent_sample(&mut self.telemetry_recent, tick);
        }
        self.live_run_stats.refresh();
        self.live_findings_stale = true;
        true
    }

    /// Recomputes the live pattern findings when the history grew, at most
    /// every [`LIVE_FINDINGS_INTERVAL`]; returns whether they changed.
    pub(super) fn refresh_live_findings(&mut self, now: Instant) -> bool {
        if self.archive_mode
            || self.finished_run.is_some()
            || !self.live_findings_stale
            || self
                .live_findings_at
                .is_some_and(|at| now.saturating_duration_since(at) < LIVE_FINDINGS_INTERVAL)
        {
            return false;
        }
        let unix_now = crate::time_util::unix_timestamp_now();
        if self
            .declared_idle_at
            .is_none_or(|at| now.saturating_duration_since(at) >= DECLARED_IDLE_REFRESH_INTERVAL)
        {
            self.declared_idle = declared_idle_gpu_intervals(self.record, unix_now);
            self.declared_idle_at = Some(now);
        }
        let origin = live_chart_origin(&self.snapshot, &self.telemetry_history);
        let fallback = self.telemetry.as_ref().and_then(|t| t.interval_seconds);
        let findings = live_pattern_findings(
            &self.telemetry_history,
            fallback,
            origin,
            &self.declared_idle,
        );
        self.live_findings_stale = false;
        self.live_findings_at = Some(now);
        if findings != self.live_findings {
            self.live_findings = findings;
            return true;
        }
        false
    }

    /// Takes the finished run from the shared derivation (once): its chart
    /// series replace the live history and further live ticks are ignored.
    pub(super) fn adopt_finished_run(&mut self, run: FinishedRun) {
        (self.telemetry_history, self.telemetry_recent) = finished_run_history(&run);
        self.sampler_gap_state = SamplerGapState::default();
        self.live_findings.clear();
        self.finished_run = Some(run);
    }

    /// Tails log files; returns whether the view changed.
    pub(super) fn tail_logs(&mut self) -> bool {
        let mut changed = false;
        let selected_update = self.selected_log.poll();
        let selected_active =
            self.log_view_mode == LogViewMode::Selected || self.all_logs.is_none();
        changed |= self.absorb_update(selected_update, selected_active);
        if self.log_view_mode == LogViewMode::All
            && let Some(all) = self.all_logs.as_mut()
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
                if self.log_error.as_deref() != Some(message.as_str()) {
                    self.log_error = Some(message);
                    changed = true;
                }
            }
            None => {
                if active && self.log_error.take().is_some() {
                    changed = true;
                }
            }
        }
        if !active || !update.changed() {
            return changed;
        }
        if let Some(cursor) = self.log_cursor {
            self.log_cursor = cursor.checked_sub(update.evicted);
        }
        if let Some(anchor) = self.log_anchor.as_mut() {
            *anchor = match anchor.line.checked_sub(update.evicted) {
                Some(line) => LogAnchor { line, ..*anchor },
                None => LogAnchor::default(),
            };
        }
        if !self.follow_logs {
            // Keep the paused view anchored on the same content.
            let new_rows = if self.log_wrap {
                let (lines, _) = self.log_source();
                let width = self.log_view.text_width.max(1);
                lines[lines.len().saturating_sub(update.new_lines)..]
                    .iter()
                    .map(|line| wrapped_row_count(&strip_ansi(line), width))
                    .sum()
            } else {
                update.new_lines
            };
            let appended =
                (new_rows + update.partials_after).saturating_sub(update.partials_before);
            self.log_scroll = self.log_scroll.saturating_add(appended);
            self.unseen_while_paused += update.new_lines;
        }
        true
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
                self.focus = PaneFocus::Services;
            }
        }
        if should_hold_on_exit(self.hold_on_exit, &outcome) {
            self.terminal_outcome = Some(outcome);
            None
        } else {
            Some(outcome)
        }
    }

    /// Returns a brief one-line alert string when a service fails or a critical
    /// live telemetry pattern triggers, suitable for terminal notifications.
    pub(super) fn notification_alert(&self) -> Option<String> {
        if let Some(failed) = first_failed_service_name(&self.snapshot.services) {
            return Some(format!("service {failed} failed"));
        }
        self.live_findings
            .iter()
            .find(|finding| finding.severity == crate::insight::patterns::PatternSeverity::Critical)
            .map(|finding| format!("{}: {}", finding.title, finding.short_summary))
    }

    /// Replayed measurements and walltime stay at the same recorded instant.
    pub(super) fn observation_time(&self) -> u64 {
        self.archive_time
            .unwrap_or_else(crate::time_util::unix_timestamp_now)
    }

    /// Recorded archive timestamp, if any (never falls back to wall clock).
    pub(super) fn archive_time(&self) -> Option<u64> {
        self.archive_time
    }

    pub(super) fn frame_model<'a>(
        &'a self,
        now: u64,
        walltime: Option<&'a WalltimeProgress>,
        badge: &'a LivenessBadge,
    ) -> WatchFrameModel<'a> {
        let (log_lines, log_partials) = self.log_source();
        let error_banner = self
            .status_error
            .as_deref()
            .map(|error| format!("status refresh failed: {error}"))
            .or_else(|| {
                self.liveness
                    .last_error
                    .as_deref()
                    .map(|error| format!("scheduler probe failed: {error}"))
            })
            .or_else(|| self.log_error.clone());
        let hold_state = self
            .terminal_outcome
            .as_ref()
            .map(|outcome| WatchHoldState {
                failed: matches!(outcome, WatchOutcome::Failed(_)),
            });
        let (telemetry_history, telemetry_recent, active_live_stats) = if self.replay_active
            && let Some(replay) = self.replay.as_ref()
        {
            (
                replay.cached_history(),
                replay.cached_recent(),
                replay.cached_stats(),
            )
        } else {
            (
                self.telemetry_history.as_slice(),
                self.telemetry_recent.as_slice(),
                &self.live_run_stats,
            )
        };
        let gpu_primary = gpu_is_primary(telemetry_history);
        let newest_tick_ts = telemetry_history
            .last()
            .and_then(TelemetryTickSample::newest_at);
        let current_ts = (!self.snapshot.scheduler.terminal && !self.archive_mode)
            .then_some(now)
            .max(newest_tick_ts);
        let telemetry_max_node_gap_s = if self.finished_run.is_none() && !self.archive_mode {
            self.sampler_gap_state
                .max_per_node_gap_seconds(gpu_primary, current_ts)
        } else {
            0
        };
        let replay_at_end = self.replay_active
            && self
                .replay
                .as_ref()
                .is_some_and(|r| r.cursor_unix() >= r.bounds().1)
            && self.snapshot.scheduler.terminal;
        WatchFrameModel {
            snapshot: &self.snapshot,
            selected_index: self.selected_index,
            walltime_progress: walltime,
            log_lines,
            log_partials,
            log_prefix_cells: self.log_prefix_cells(),
            follow_logs: self.follow_logs,
            log_scroll: self.log_scroll,
            log_anchor: self.log_anchor,
            log_view_mode: self.log_view_mode,
            hold_state,
            telemetry: self.telemetry.as_ref(),
            telemetry_history,
            telemetry_recent,
            live_run_stats: ((self.finished_run.is_none() && !self.archive_mode)
                || (self.replay_active && !replay_at_end))
                .then_some(active_live_stats),
            telemetry_window: self.telemetry_window,
            telemetry_max_node_gap_s,
            finished: (!self.replay_active || replay_at_end)
                .then_some(self.finished_run.as_ref())
                .flatten(),
            live_findings: &self.live_findings,
            gpu_requested: self.gpu_requested,
            requested_resources: &self.requested_resources,
            newly_ready: &self.newly_ready,
            show_help: self.show_help,
            show_evidence: self.show_evidence,
            band_mode: self.band_mode,
            readonly: self.readonly,
            archive_mode: self.archive_mode,
            replay_badge: self
                .replay_active
                .then(|| self.replay.as_ref().map(ArchiveReplayState::badge))
                .flatten(),
            pending_confirm_service: self.pending_confirm_service.as_deref(),
            hint_context: &self.hint_context,
            filter: self.filter.as_deref(),
            search_buffer: &self.search_buffer,
            input_mode: self.input_mode,
            log_query: self.log_query.as_deref(),
            log_wrap: self.log_wrap,
            sort_mode: self.sort_mode,
            notice: self.notice.as_deref(),
            error_banner,
            state_age_seconds: self
                .status_error
                .as_ref()
                .map(|_| self.status_ok_at.elapsed().as_secs()),
            show_detail: self.show_detail,
            focus: self.focus,
            zoomed: self.zoomed,
            mouse_enabled: self.mouse_enabled,
            unseen_while_paused: self.unseen_while_paused,
            log_cursor: self.log_cursor,
            log_copy: self.log_copy_target(),
            liveness: Some(badge),
            quit_action: self.quit_action,
            now,
            style: self.style,
            service_graph: self.service_graph.as_ref(),
            jobs: &self.jobs,
            jobs_total: self.jobs_total,
            job_picker_index: self.job_picker_index,
            show_dag: self.show_dag,
            show_files: self.show_files,
            files: self.files_inventory.as_ref(),
            overlay_scroll: self.overlay_scroll,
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
        if !usable && let InputMode::Confirm(action) = self.input_mode {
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
            self.overlay_scroll = scroll;
        }
        if let Some(view) = view {
            self.log_view = view;
            if !self.follow_logs {
                // The pane names its top record; the next frame starts there
                // even if the pane changes size or wrapping meanwhile.
                self.log_scroll = view.scroll;
                self.log_anchor = (view.end_line > view.first_line).then_some(LogAnchor {
                    line: view.first_line,
                    row: view.first_row,
                });
            }
        }
        self.confirm_visible = confirm_shown;
        if let InputMode::Confirm(action) = self.input_mode
            && !confirm_shown
        {
            self.dismiss_confirm(action, Some("terminal too small to show its target"));
            return true;
        }
        false
    }

    pub(super) fn handle_input(&mut self, input: WatchInput) -> InputEffect {
        match input {
            WatchInput::Search(key) => {
                if matches!(self.input_mode, InputMode::Search | InputMode::LogSearch) {
                    self.handle_search_key(key);
                }
                InputEffect::None
            }
            WatchInput::Confirm(key) => {
                if let InputMode::Confirm(action) = self.input_mode {
                    return self.handle_confirm_key(action, key);
                }
                InputEffect::None
            }
            WatchInput::Copy(key) => {
                if self.input_mode == InputMode::CopyMenu {
                    self.handle_copy_key(key);
                }
                InputEffect::None
            }
            WatchInput::Picker(key) => {
                if self.input_mode == InputMode::JobPicker {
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
            WatchInput::Normal(_) if self.input_mode != InputMode::Normal => InputEffect::None,
            WatchInput::Normal(key) => self.handle_key(key),
        }
    }

    /// Closes the confirmation without sending anything, saying so in words
    /// that cannot be read as a scheduler outcome.
    fn dismiss_confirm(&mut self, action: ConfirmAction, reason: Option<&str>) {
        self.input_mode = InputMode::Normal;
        self.pending_confirm_service = None;
        self.confirm_visible = false;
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
        if let Some(error) = &self.status_error {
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

    pub(super) fn handle_confirm_key(
        &mut self,
        action: ConfirmAction,
        key: ConfirmKey,
    ) -> InputEffect {
        if key == ConfirmKey::Cancel {
            self.dismiss_confirm(action, None);
            return InputEffect::None;
        }
        if !self.frame_usable || !self.confirm_visible {
            self.dismiss_confirm(action, Some("its target was not fully on screen"));
            return InputEffect::None;
        }
        let target_service = self.pending_confirm_service.take();
        self.input_mode = InputMode::Normal;
        self.confirm_visible = false;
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
    pub(super) fn report_withdrawal(&mut self, outcome: Result<WithdrawOutcome>) {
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

    /// Closes every active overlay before switching to a mutually exclusive
    /// view or search prompt (`?` remains stackable on top of `show_detail`).
    fn close_overlays(&mut self) {
        self.show_help = false;
        self.show_detail = false;
        self.show_evidence = false;
        self.show_dag = false;
        self.show_files = false;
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
        self.show_help || self.show_evidence || self.show_files
    }

    /// Scrolls the open overlay; returns whether `key` was a movement key.
    fn scroll_overlay(&mut self, key: WatchKey) -> bool {
        const PAGE: usize = 10;
        let scroll = self.overlay_scroll;
        self.overlay_scroll = match key {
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

    pub(super) fn handle_key(&mut self, key: WatchKey) -> InputEffect {
        if self.scrolling_overlay_open() && self.scroll_overlay(key) {
            return InputEffect::None;
        }
        match key {
            // `q` of a session that stops its job on quit waits for a
            // terminal wide enough to say so; Ctrl-C always leaves.
            WatchKey::Quit if self.quit_stops_unexplained() => {}
            WatchKey::Quit | WatchKey::Interrupt => {
                return InputEffect::Exit(self.terminal_outcome.clone().unwrap_or_else(|| {
                    WatchOutcome::Interrupted(self.snapshot.scheduler.clone())
                }));
            }
            WatchKey::Redraw if self.archive_mode => return InputEffect::Redraw,
            WatchKey::Redraw => {
                if self.input_mode == InputMode::Normal {
                    self.set_notice("refreshing job state");
                }
                return InputEffect::Refresh;
            }
            WatchKey::Moved(notice) => self.set_notice(notice),
            WatchKey::Help => {
                self.clear_notice();
                self.show_help = !self.show_help;
                self.overlay_scroll = 0;
            }
            WatchKey::Escape => self.escape(),
            WatchKey::ShowDetail => {
                let open = !self.show_detail;
                self.clear_notice();
                self.close_overlays();
                self.show_detail = open;
            }
            WatchKey::FocusNext => {
                self.focus = match self.focus {
                    PaneFocus::Services => PaneFocus::Logs,
                    PaneFocus::Logs => PaneFocus::Services,
                };
            }
            WatchKey::Zoom => {
                self.show_detail = false;
                self.zoomed = !self.zoomed;
            }
            WatchKey::Search => {
                let mode = if self.focus == PaneFocus::Logs && !self.show_detail && !self.show_dag {
                    InputMode::LogSearch
                } else {
                    InputMode::Search
                };
                self.begin_search(mode);
            }
            WatchKey::LogSearch => self.begin_search(InputMode::LogSearch),
            WatchKey::ToggleWrap => {
                self.log_wrap = !self.log_wrap;
                // A paused view keeps its top line (and cursor) when the
                // rows are rewrapped; following stays at the end.
                if let Some(anchor) = self.log_anchor.as_mut() {
                    anchor.row = 0;
                }
                if self.follow_logs {
                    self.log_scroll = 0;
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
            WatchKey::ToggleEvidence => {
                let open = !self.show_evidence;
                self.clear_notice();
                self.close_overlays();
                self.show_evidence = open;
                self.overlay_scroll = 0;
            }
            WatchKey::CycleBandMode => {
                self.band_mode = match self.band_mode {
                    BandMode::Auto => BandMode::On,
                    BandMode::On => BandMode::Off,
                    BandMode::Off => BandMode::Auto,
                };
                self.set_notice(match self.band_mode {
                    BandMode::Auto => "telemetry band: auto",
                    BandMode::On => "telemetry band: on",
                    BandMode::Off => "telemetry band: off",
                });
            }
            WatchKey::CycleTelemetryWindow => {
                self.telemetry_window = self.telemetry_window.next();
                self.set_notice(format!(
                    "telemetry window: {}",
                    self.telemetry_window.label()
                ));
            }
            WatchKey::SelectNumber(number) => {
                let target = usize::from(number.saturating_sub(1));
                let count = self.effective().len();
                if target < count {
                    self.selected_index = target;
                    self.anchor_selection();
                    self.after_selection_change();
                }
            }
            WatchKey::Yank => {
                self.show_help = false;
                self.clear_notice();
                self.input_mode = InputMode::CopyMenu;
            }
            WatchKey::PrevJob | WatchKey::NextJob => {
                let step = if key == WatchKey::PrevJob { -1 } else { 1 };
                match self.neighbor_job(step) {
                    Some(index) => return InputEffect::SwitchJob(index),
                    None => self.set_notice("no other tracked jobs to switch to"),
                }
            }
            WatchKey::JobPicker => {
                self.show_help = false;
                self.clear_notice();
                if self.jobs.is_empty() {
                    self.set_notice("no tracked jobs found");
                } else {
                    self.job_picker_index = self.current_job_index().unwrap_or(0);
                    self.input_mode = InputMode::JobPicker;
                }
            }
            WatchKey::ToggleDag => {
                let open = !self.show_dag;
                self.clear_notice();
                self.close_overlays();
                self.show_dag = open;
            }
            WatchKey::ToggleFiles => {
                let open = !self.show_files;
                self.clear_notice();
                self.close_overlays();
                self.show_files = open;
                self.overlay_scroll = 0;
                if self.show_files {
                    self.files_inventory = Some(self.load_files_inventory());
                }
            }
            // One key away right after a failure; the copy menu has it always.
            WatchKey::CopyDebug if self.snapshot.scheduler.failed => {
                self.show_help = false;
                self.handle_copy_key(CopyKey::Debug);
            }
            WatchKey::CopyDebug => self.set_notice(COPY_MOVED),
            WatchKey::OpenPager => {
                self.show_help = false;
                match self.selected_row() {
                    Some(row) if row.path.is_file() => {
                        return InputEffect::OpenPager(row.path.clone());
                    }
                    Some(row) => {
                        let message = format!("no log file yet for {}", row.service_name);
                        self.set_notice(message);
                    }
                    None => self.set_notice("pager: no service selected"),
                }
            }
            WatchKey::ToggleMouse => {
                self.mouse_enabled = !self.mouse_enabled;
                self.set_notice(if self.mouse_enabled {
                    "mouse capture on: wheel scrolls logs (hold Shift to select text)"
                } else {
                    "mouse capture off: drag to select and copy natively"
                });
                return InputEffect::SetMouse(self.mouse_enabled);
            }
            WatchKey::TogglePause => {
                if self.archive_mode
                    && let Some(replay) = self.replay.as_mut()
                {
                    self.replay_active = true;
                    let playing = replay.toggle_play();
                    let badge = replay.badge();
                    let dot = Glyphs::for_style(&self.style).dot;
                    self.sync_replay_projection();
                    self.set_notice(format!(
                        "replay {}: {}",
                        if playing { "playing" } else { "paused" },
                        badge.summary_text(dot)
                    ));
                } else if self.follow_logs {
                    self.follow_logs = false;
                } else {
                    self.reset_log_view();
                }
            }
            WatchKey::ReplayBack | WatchKey::ReplayForward => {
                if self.archive_mode
                    && let Some(replay) = self.replay.as_mut()
                {
                    self.replay_active = true;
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
                    && let Some(replay) = self.replay.as_mut()
                {
                    self.replay_active = true;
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
            WatchKey::ToggleAllLogs => {
                self.log_view_mode = match self.log_view_mode {
                    LogViewMode::Selected => {
                        self.all_logs = Some(AllLogs::build(
                            &self.snapshot.services,
                            self.seed_lines,
                            &self.style,
                        ));
                        LogViewMode::All
                    }
                    LogViewMode::All => {
                        self.all_logs = None;
                        LogViewMode::Selected
                    }
                };
                self.reset_log_view();
            }
            WatchKey::PageUp => self.scroll_older(self.log_view.page_rows()),
            WatchKey::PageDown => self.scroll_newer(self.log_view.page_rows()),
            WatchKey::ScrollUp => self.scroll_older(MOUSE_SCROLL_ROWS),
            WatchKey::ScrollDown => self.scroll_newer(MOUSE_SCROLL_ROWS),
            WatchKey::Home => self.log_home(),
            WatchKey::End => self.reset_log_view(),
            WatchKey::MatchOlder => self.navigate(NavDirection::Older, NavTarget::Match),
            WatchKey::MatchNewer => self.navigate(NavDirection::Newer, NavTarget::Match),
            WatchKey::ErrorOlder => self.navigate(NavDirection::Older, NavTarget::Error),
            WatchKey::ErrorNewer => self.navigate(NavDirection::Newer, NavTarget::Error),
            WatchKey::Up | WatchKey::Down | WatchKey::First | WatchKey::Last => {
                if self.focus == PaneFocus::Logs && !self.show_detail && !self.show_dag {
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
        }
        InputEffect::None
    }

    /// `Esc`: close the topmost overlay, then clear search/filter, then unzoom.
    fn escape(&mut self) {
        self.overlay_scroll = 0;
        if self.show_help {
            self.show_help = false;
        } else if self.show_evidence {
            self.show_evidence = false;
        } else if self.show_files {
            self.show_files = false;
        } else if self.show_dag {
            self.show_dag = false;
        } else if self.show_detail {
            self.show_detail = false;
        } else if self.log_query.is_some() || self.filter.is_some() {
            self.log_query = None;
            self.log_cursor = None;
            if self.filter.is_some() {
                // Back to the service the user chose before filtering.
                let name = self.anchor_name();
                self.filter = None;
                let fallback = self.selected_index;
                self.select_service(name.as_deref(), fallback);
            }
        } else if self.zoomed {
            self.zoomed = false;
        } else if self.log_cursor.is_some() {
            self.log_cursor = None;
        }
    }

    /// Why a mutating action cannot be armed right now, beyond the archive
    /// and read-only guards: the screen cannot show its target, or the job
    /// state cannot be read to check it.
    fn arming_blocker(&self) -> Option<&'static str> {
        if !self.frame_usable {
            Some("enlarge the terminal first")
        } else if self.status_error.is_some() {
            Some("job state cannot be read right now")
        } else {
            None
        }
    }

    fn request_restart(&mut self) {
        self.show_help = false;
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
                self.pending_confirm_service = Some(service);
                self.input_mode = InputMode::Confirm(ConfirmAction::RestartService);
            }
        }
    }

    fn request_graceful_cancel(&mut self) {
        self.show_help = false;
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
                self.pending_confirm_service = None;
                self.input_mode = InputMode::Confirm(ConfirmAction::WithdrawQueued);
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
        self.pending_confirm_service = None;
        self.input_mode = InputMode::Confirm(ConfirmAction::GracefulCancel);
    }

    fn begin_search(&mut self, mode: InputMode) {
        self.clear_notice();
        self.close_overlays();
        let value = match mode {
            InputMode::LogSearch => self.log_query.clone(),
            _ => self.filter.clone(),
        };
        let (lines, partials) = self.log_source();
        let total = lines.len() + partials.len();
        let origin = match self.log_cursor {
            Some(cursor) => cursor + 1,
            None if self.follow_logs => total,
            None => self.log_view.end_line.min(total),
        };
        self.search_saved = Some(SearchSaved {
            value: value.clone(),
            follow: self.follow_logs,
            scroll: self.log_scroll,
            anchor: self.log_anchor,
            cursor: self.log_cursor,
            origin,
        });
        self.search_buffer = value.unwrap_or_default();
        self.input_mode = mode;
    }

    fn handle_search_key(&mut self, key: SearchKey) {
        match key {
            SearchKey::Char(ch) => {
                self.search_buffer.push(ch);
                self.apply_search_buffer();
            }
            SearchKey::Backspace => {
                self.search_buffer.pop();
                self.apply_search_buffer();
            }
            SearchKey::Clear => {
                self.search_buffer.clear();
                self.apply_search_buffer();
            }
            SearchKey::Submit => {
                let mode = self.input_mode;
                self.apply_search_buffer();
                self.input_mode = InputMode::Normal;
                self.search_saved = None;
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
                let saved = self.search_saved.take();
                let mode = self.input_mode;
                self.input_mode = InputMode::Normal;
                self.search_buffer.clear();
                if let Some(saved) = saved {
                    match mode {
                        InputMode::LogSearch => {
                            self.log_query = saved.value;
                            self.follow_logs = saved.follow;
                            self.log_scroll = saved.scroll;
                            self.log_anchor = saved.anchor;
                            self.log_cursor = saved.cursor;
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
        let value = (!self.search_buffer.is_empty()).then(|| self.search_buffer.clone());
        match self.input_mode {
            InputMode::Search => {
                let name = self.anchor_name();
                self.filter = value;
                self.select_service(name.as_deref(), 0);
            }
            InputMode::LogSearch => {
                self.log_query = value;
                let Some(saved) = self.search_saved.clone() else {
                    return;
                };
                let found = self.log_query.clone().and_then(|query| {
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
                        self.follow_logs = saved.follow;
                        self.log_scroll = saved.scroll;
                        self.log_anchor = saved.anchor;
                        self.log_cursor = saved.cursor;
                    }
                }
            }
            InputMode::Normal
            | InputMode::Confirm(_)
            | InputMode::CopyMenu
            | InputMode::JobPicker => {}
        }
    }

    fn navigate(&mut self, direction: NavDirection, target: NavTarget) {
        let query = match target {
            NavTarget::Match => match self.log_query.clone().filter(|query| !query.is_empty()) {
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
                    .log_cursor
                    .unwrap_or(if self.follow_logs {
                        total
                    } else {
                        self.log_view.end_line
                    })
                    .min(total);
                match (0..start).rev().find(|&index| is_target(index)) {
                    Some(index) => (Some(index), false),
                    None => ((start..total).rev().find(|&index| is_target(index)), true),
                }
            }
            NavDirection::Newer => {
                let start = match self.log_cursor {
                    Some(cursor) => cursor + 1,
                    None if self.follow_logs => total,
                    None => self.log_view.first_line,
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
    fn focus_log_line(&mut self, index: usize) {
        let (lines, partials) = self.log_source();
        let width = self.log_view.text_width.max(1);
        let wrap = self.log_wrap;
        let rows_of = |line: &String| {
            if wrap {
                wrapped_row_count(&strip_ansi(line), width)
            } else {
                1
            }
        };
        let row_start: usize = lines.iter().chain(partials).take(index).map(rows_of).sum();
        let total_rows: usize = lines.iter().chain(partials).map(rows_of).sum();
        let visible = self.log_view.page_rows().max(1);
        let top = row_start
            .saturating_sub(visible * 2 / 3)
            .min(total_rows.saturating_sub(visible));
        self.log_cursor = Some(index);
        self.follow_logs = false;
        self.unseen_while_paused = 0;
        self.log_anchor = None;
        self.log_scroll = total_rows.saturating_sub(visible).saturating_sub(top);
    }

    fn scroll_older(&mut self, rows: usize) {
        let max = self.log_view.max_scroll();
        if max == 0 {
            return;
        }
        self.follow_logs = false;
        self.log_cursor = None;
        self.log_anchor = None;
        self.log_scroll = self.log_scroll.saturating_add(rows).min(max);
    }

    fn scroll_newer(&mut self, rows: usize) {
        self.log_cursor = None;
        self.log_anchor = None;
        self.log_scroll = self.log_scroll.saturating_sub(rows);
        if self.log_scroll == 0 {
            self.reset_log_view();
        }
    }

    fn log_home(&mut self) {
        let max = self.log_view.max_scroll();
        if max == 0 {
            return;
        }
        self.follow_logs = false;
        self.log_cursor = None;
        self.log_anchor = None;
        self.log_scroll = max;
    }

    /// The newest lines of the selected (on failure, the failing) service for
    /// the post-exit tail, re-read from the end of its log so output flushed
    /// after the last tail tick (a final traceback line written just before
    /// the scheduler reported the terminal state) is not lost. Falls back to
    /// the in-memory view when the file is missing, empty, or unreadable.
    fn exit_tail_lines(&self) -> Vec<String> {
        read_log_suffix(&self.selected_log.path, EXIT_LOG_TAIL_LINES)
            .filter(|lines| !lines.is_empty())
            .unwrap_or_else(|| self.selected_log.last_lines(EXIT_LOG_TAIL_LINES))
    }

    pub(super) fn into_result(self, outcome: WatchOutcome) -> WatchLoopResult {
        let selected_service = self.selected_name();
        let exit_tail = if self.selected_log.service_name.is_empty() {
            None
        } else {
            let lines = self.exit_tail_lines();
            (!lines.is_empty()).then(|| ExitLogTail {
                service: self.selected_log.service_name.clone(),
                lines,
            })
        };
        WatchLoopResult {
            outcome,
            command_hint: self.command_hint,
            hint_job: None,
            exit_tail,
            targets: None,
            state: WatchExitState {
                selected_service,
                filter: self.filter,
                log_view_mode: self.log_view_mode,
                log_query: self.log_query,
                log_wrap: self.log_wrap,
                sort_mode: self.sort_mode,
                show_detail: self.show_detail,
                show_help: self.show_help,
                show_evidence: self.show_evidence,
                input_mode: self.input_mode,
                band_mode: self.band_mode,
                focus: self.focus,
                zoomed: self.zoomed,
                mouse_enabled: self.mouse_enabled,
                follow_logs: self.follow_logs,
                log_scroll: self.log_scroll,
                log_cursor: self.log_cursor,
                notice: self.notice,
                show_dag: self.show_dag,
                show_files: self.show_files,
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
