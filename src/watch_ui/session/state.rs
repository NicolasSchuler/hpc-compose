//! Cohesive state sub-structs, loop configuration, and exit types for watch sessions.

use crate::cli::HoldOnExit;
use crate::insight::files::JobFilesInventory;
use crate::insight::patterns::PatternFinding;
use crate::insight::run_telemetry::PhaseInterval;
use crate::insight::service_graph::ServiceGraph;
use crate::job::observations::{SchedulerOptions, SchedulerStatus, WatchOutcome};
use crate::job::repository::SubmissionRecord;
use crate::term::StyleContext;
use crate::watch_ui::input::{
    ActiveOverlay, BandMode, BodyView, InputMode, LogViewMode, PaneFocus, TelemetryWindow,
};
use crate::watch_ui::jobs::{ListedJob, WatchObservation, discover_job_list, watch_service_graph};
use crate::watch_ui::liveness::SourceLiveness;
use crate::watch_ui::logs::{AllLogs, ServiceLog};
use crate::watch_ui::model::{LogAnchor, LogViewport};
#[cfg(test)]
use crate::watch_ui::preferences::ServiceSort;
use crate::watch_ui::preferences::WatchPrefs;
use crate::watch_ui::replay::ArchiveReplayState;
use crate::watch_ui::sampler::SamplerGapState;
use crate::watch_ui::telemetry::{FinishedRun, LiveRunStats, TelemetryTickSample, WatchTelemetry};
use anyhow::Result;
use std::path::PathBuf;
use std::time::Instant;

/// The outcome to report for `status`: detached while the job runs, else
/// its terminal result.
pub(in crate::watch_ui) fn outcome_for_status(status: &SchedulerStatus) -> WatchOutcome {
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
pub(in crate::watch_ui) struct ExitLogTail {
    pub(in crate::watch_ui) service: String,
    pub(in crate::watch_ui) lines: Vec<String>,
}

#[derive(Debug)]
pub(in crate::watch_ui) struct WatchLoopResult {
    pub(in crate::watch_ui) outcome: WatchOutcome,
    pub(in crate::watch_ui) command_hint: Option<String>,
    /// The job `command_hint` belongs to whenever it needs disambiguation
    /// (after exiting on another job, or when copied for another job before
    /// switching back).
    pub(in crate::watch_ui) hint_job: Option<String>,
    pub(in crate::watch_ui) exit_tail: Option<ExitLogTail>,
    /// Set when the user exited on a different job than originally invoked:
    /// which job the tail belongs to, and which one the caller's summary
    /// reports on.
    pub(in crate::watch_ui) targets: Option<ExitTargets>,
    /// State captured when the loop exited; tests assert on this without a TTY.
    #[cfg(test)]
    pub(in crate::watch_ui) state: WatchExitState,
}

/// The jobs a watch exit names after the user switched jobs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::watch_ui) struct ExitTargets {
    /// The job on screen at exit; the log tail is from it.
    pub(in crate::watch_ui) last_viewed: String,
    /// The job the watch was started on; its outcome is what the caller
    /// reports and summarizes.
    pub(in crate::watch_ui) invoked: String,
}

/// UI state at loop exit (test observability).
#[cfg(test)]
#[derive(Debug, Clone)]
pub(in crate::watch_ui) struct WatchExitState {
    pub(in crate::watch_ui) selected_service: Option<String>,
    pub(in crate::watch_ui) filter: Option<String>,
    pub(in crate::watch_ui) log_view_mode: LogViewMode,
    pub(in crate::watch_ui) log_query: Option<String>,
    pub(in crate::watch_ui) log_wrap: bool,
    pub(in crate::watch_ui) sort_mode: ServiceSort,
    pub(in crate::watch_ui) body_view: BodyView,
    pub(in crate::watch_ui) active_overlay: ActiveOverlay,
    pub(in crate::watch_ui) help_open: bool,
    pub(in crate::watch_ui) input_mode: InputMode,
    pub(in crate::watch_ui) band_mode: BandMode,
    pub(in crate::watch_ui) focus: PaneFocus,
    pub(in crate::watch_ui) zoomed: bool,
    pub(in crate::watch_ui) mouse_enabled: bool,
    pub(in crate::watch_ui) follow_logs: bool,
    pub(in crate::watch_ui) log_scroll: usize,
    pub(in crate::watch_ui) log_cursor: Option<usize>,
    pub(in crate::watch_ui) notice: Option<String>,
    /// Job watched when the loop exited (differs after `<`, `>`, or `J`).
    pub(in crate::watch_ui) job_id: String,
}

pub(in crate::watch_ui) struct WatchLoopConfig<'a> {
    pub(in crate::watch_ui) initial: WatchObservation,
    pub(in crate::watch_ui) initial_service: Option<&'a str>,
    pub(in crate::watch_ui) lines: usize,
    pub(in crate::watch_ui) hold_on_exit: HoldOnExit,
    pub(in crate::watch_ui) prefs: WatchPrefs,
    pub(in crate::watch_ui) style: StyleContext,
    /// Dependency graph of the watched job, when its spec is readable.
    pub(in crate::watch_ui) service_graph: Option<ServiceGraph>,
    /// Tracked jobs for the jobs strip and picker (empty disables both).
    pub(in crate::watch_ui) jobs: Vec<ListedJob>,
    /// Tracked jobs found before `jobs` was cut to the most recent ones.
    pub(in crate::watch_ui) jobs_total: usize,
}

impl<'a> WatchLoopConfig<'a> {
    /// Builds the offline read-only watch loop configuration shared by archive
    /// inspection (`watch --archive-root`) and asciinema `.cast` export.
    pub(in crate::watch_ui) fn for_archive(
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
pub(in crate::watch_ui) enum InputEffect {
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
pub(super) struct SearchSaved {
    pub(super) value: Option<String>,
    pub(super) follow: bool,
    pub(super) scroll: usize,
    pub(super) anchor: Option<LogAnchor>,
    pub(super) cursor: Option<usize>,
    /// Matches are searched from this line upward while typing.
    pub(super) origin: usize,
}

/// Log buffers, tail viewport, search query, and scroll anchor for a session.
pub(in crate::watch_ui) struct LogState {
    pub(super) selected: ServiceLog,
    pub(super) all: Option<AllLogs>,
    pub(super) view_mode: LogViewMode,
    pub(in crate::watch_ui) follow: bool,
    pub(in crate::watch_ui) scroll: usize,
    /// While paused, the record at the top of the pane (see [`LogAnchor`]).
    /// Set from each frame; an explicit scroll clears it.
    pub(super) anchor: Option<LogAnchor>,
    pub(super) query: Option<String>,
    pub(in crate::watch_ui) wrap: bool,
    pub(super) cursor: Option<usize>,
    pub(in crate::watch_ui) unseen_while_paused: usize,
    pub(in crate::watch_ui) viewport: LogViewport,
    pub(super) error: Option<String>,
}

/// Live and finished telemetry histories, sampler gap tracking, and findings.
pub(in crate::watch_ui) struct TelemetryState {
    pub(super) current: Option<WatchTelemetry>,
    pub(super) history: Vec<TelemetryTickSample>,
    /// Raw sampler ticks of the last 15 minutes, oldest first.
    pub(super) recent: Vec<TelemetryTickSample>,
    /// Exact whole-run statistics of the live ticks, apart from the chart's
    /// merged buckets.
    pub(super) live_run_stats: LiveRunStats,
    /// Window the telemetry charts show (`t`).
    pub(super) window: TelemetryWindow,
    /// Compact `O(nodes)` per-node silence tracker streamed from the
    /// background worker's sampler tail.
    pub(super) sampler_gap_state: SamplerGapState,
    /// The tail reader handed out a tick, so worker refreshes no longer
    /// feed the history.
    pub(super) tail_has_data: bool,
    /// Shared derivation of the finished or archived run, loaded once.
    pub(super) finished_run: Option<FinishedRun>,
    /// Pattern findings of the live history.
    pub(super) live_findings: Vec<PatternFinding>,
    /// The history grew since the live findings were computed.
    pub(super) live_findings_stale: bool,
    pub(super) live_findings_at: Option<Instant>,
    /// Declared-idle GPU phases of the live job, and when they were read.
    pub(super) declared_idle: Vec<PhaseInterval>,
    pub(super) declared_idle_at: Option<Instant>,
    /// Whether the spec asks for GPUs; `None` when it cannot be read.
    pub(super) gpu_requested: Option<bool>,
    /// What the job asked Slurm for, shown while it is queued.
    pub(super) requested_resources: Vec<String>,
}

/// Archive DVR replay playback state and unsliced base snapshot/telemetry.
pub(in crate::watch_ui) struct ReplayState {
    /// Authoritative final snapshot retained for archive DVR replay so
    /// scrubbing reconstructs intermediate states and returning to summary
    /// restores the full recorded outcome.
    pub(super) base_snapshot: crate::job::observations::PsSnapshot,
    /// Unsliced base telemetry snapshot retained for archive DVR replay.
    pub(super) base_telemetry: Option<WatchTelemetry>,
    /// Interactive archive DVR playback controller (`watch --archive-root --replay`).
    pub(super) controller: Option<ArchiveReplayState>,
    /// True once the user started DVR replay (`--replay` or replay keys).
    pub(super) active: bool,
    pub(super) archive_time: Option<u64>,
    pub(in crate::watch_ui) archive_root: Option<PathBuf>,
}

/// Body views, modal drawers, help, focus, prompts, and confirmation arming.
pub(in crate::watch_ui) struct OverlayState {
    pub(super) body_view: BodyView,
    pub(super) active_overlay: ActiveOverlay,
    pub(super) help_open: bool,
    pub(super) band_mode: BandMode,
    pub(in crate::watch_ui) input_mode: InputMode,
    pub(in crate::watch_ui) pending_confirm_service: Option<String>,
    /// The last frame showed the open confirmation with its whole target and
    /// keys; `y` is only accepted then.
    pub(super) confirm_visible: bool,
    pub(super) search_buffer: String,
    pub(super) search_saved: Option<SearchSaved>,
    pub(super) files_inventory: Option<JobFilesInventory>,
    /// First content row of the help, quality or files overlay.
    pub(super) scroll: usize,
    pub(super) focus: PaneFocus,
    pub(super) zoomed: bool,
}

/// Tracked jobs strip and job picker cursor state.
pub(in crate::watch_ui) struct JobListState {
    pub(in crate::watch_ui) jobs: Vec<ListedJob>,
    pub(in crate::watch_ui) total: usize,
    pub(super) picker_index: usize,
}

/// Transient notices, newly-ready row highlights, status errors, and liveness.
pub(in crate::watch_ui) struct NoticeState {
    pub(in crate::watch_ui) notice: Option<String>,
    pub(super) notice_until: Option<Instant>,
    /// Services that became ready with a recent snapshot, and per-service
    /// deadlines until their rows stop lighting up.
    pub(in crate::watch_ui) newly_ready: Vec<String>,
    pub(super) newly_ready_expiries: Vec<(String, Instant)>,
    pub(in crate::watch_ui) status_error: Option<String>,
    /// When the runtime state was last read successfully; its age is shown
    /// while a newer read fails.
    pub(super) status_ok_at: Instant,
    pub(super) liveness: SourceLiveness,
}
