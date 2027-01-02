//! Immutable view data shared by the frame and its panels.

use super::input::{BandMode, InputMode, LogViewMode, PaneFocus, TelemetryWindow, WatchHoldState};
use super::jobs::ListedJob;
use super::liveness::LivenessBadge;
use super::preferences::{QuitAction, ServiceSort};
use super::replay::ReplayBadge;
use super::sampler::DEFAULT_SAMPLER_INTERVAL_SECONDS;
use super::telemetry::{FinishedRun, LiveRunStats, TelemetryTickSample, WatchTelemetry};
use crate::insight::files::JobFilesInventory;
use crate::insight::patterns::PatternFinding;
use crate::insight::service_graph::ServiceGraph;
use crate::job::observations::{JobState, PsSnapshot, SchedulerStatus, WalltimeProgress};
use crate::output::HintContext;
use crate::term::StyleContext;

const FALLBACK_PAGE_ROWS: usize = 10;

/// Log pane geometry from the last render, used to clamp and page scrolling.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct LogViewport {
    /// Rows available for log lines.
    pub(super) visible_rows: usize,
    /// Display rows of the whole buffer (after wrapping).
    pub(super) total_rows: usize,
    /// Index of the first line with a visible row.
    pub(super) first_line: usize,
    /// One past the index of the last line with a visible row.
    pub(super) end_line: usize,
    /// Cells available for log text (used to count wrapped rows).
    pub(super) text_width: usize,
    /// Wrapped row of `first_line` shown at the top (0 without wrapping).
    pub(super) first_row: usize,
    /// Rows between the bottom of the pane and the end of the buffer.
    pub(super) scroll: usize,
}

/// Where a paused log view starts: a logical line and the wrapped row of it
/// at the top of the pane. Unlike a row count from the end, it names the
/// same record after the pane was hidden, resized or rewrapped.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct LogAnchor {
    pub(super) line: usize,
    pub(super) row: usize,
}

impl LogViewport {
    pub(super) fn max_scroll(&self) -> usize {
        self.total_rows.saturating_sub(self.visible_rows)
    }

    pub(super) fn page_rows(&self) -> usize {
        if self.visible_rows > 0 {
            self.visible_rows
        } else {
            FALLBACK_PAGE_ROWS
        }
    }
}

pub(super) const MIN_USABLE_WIDTH: usize = 20;
// Seven rows are the smallest compact view that can show a title, scheduler
// state, service context, log context, and a persistent recovery footer. Below
// that, a dedicated resize/quit view is more honest than partially rendering an
// interaction whose controls or selected content may be invisible.
pub(super) const MIN_USABLE_HEIGHT: usize = 7;
/// Minimum terminal height at which compact chrome still draws a dedicated
/// attention row; below this height, alert counts move into the title chip.
pub(super) const COMPACT_ATTENTION_MIN_HEIGHT: usize = 9;

/// Whether a `width` x `height` terminal shows the watch screen. Below this
/// the dedicated resize view replaces it, and no mutating action may be armed
/// or confirmed, since its target could not be read.
pub(super) fn frame_is_usable(width: usize, height: usize) -> bool {
    width >= MIN_USABLE_WIDTH && height >= MIN_USABLE_HEIGHT
}

/// The smallest-screen hint of a session whose `q` stops the job; narrower
/// than this, `q` waits for a larger terminal (Ctrl-C still leaves).
pub(super) const STOPS_JOB_HINT: &str = "q stops job";

pub(super) struct RenderedFrame {
    pub(super) text: String,
    /// Geometry of the log pane, or `None` when no log pane was drawn (a
    /// detail view, the DAG, a zoomed service list, or a too-small terminal),
    /// so the paused log position survives views that hide the pane.
    pub(super) log_view: Option<LogViewport>,
    /// Whether an open confirmation showed its action, its whole target and
    /// its keys. The session never accepts `y` for a confirmation that was
    /// not fully on screen.
    pub(super) confirm_shown: bool,
    /// First row a scrolling overlay (help, quality, files) showed, clamped
    /// to its content; `None` without one.
    pub(super) overlay_scroll: Option<usize>,
}

/// Owned render input used by tests to snapshot frames without a live loop.
#[cfg(test)]
#[derive(Debug, Clone)]
pub(super) struct WatchModel {
    pub(super) snapshot: PsSnapshot,
    pub(super) selected_index: usize,
    pub(super) walltime_progress: Option<WalltimeProgress>,
    pub(super) log_lines: Vec<String>,
    pub(super) log_partials: Vec<String>,
    pub(super) log_prefix_cells: usize,
    pub(super) follow_logs: bool,
    pub(super) log_scroll: usize,
    /// While paused, the record the pane starts at; it takes precedence
    /// over `log_scroll` (see [`LogAnchor`]).
    pub(super) log_anchor: Option<LogAnchor>,
    pub(super) log_view_mode: LogViewMode,
    pub(super) hold_state: Option<WatchHoldState>,
    pub(super) telemetry: Option<WatchTelemetry>,
    pub(super) telemetry_history: Vec<TelemetryTickSample>,
    pub(super) telemetry_recent: Vec<TelemetryTickSample>,
    pub(super) telemetry_window: TelemetryWindow,
    pub(super) telemetry_max_node_gap_s: u64,
    pub(super) finished: Option<FinishedRun>,
    pub(super) live_findings: Vec<PatternFinding>,
    pub(super) gpu_requested: Option<bool>,
    pub(super) requested_resources: Vec<String>,
    pub(super) newly_ready: Vec<String>,
    pub(super) show_help: bool,
    pub(super) show_evidence: bool,
    pub(super) band_mode: BandMode,
    pub(super) readonly: bool,
    pub(super) archive_mode: bool,
    pub(super) replay_badge: Option<ReplayBadge>,
    pub(super) pending_confirm_service: Option<String>,
    pub(super) hint_context: HintContext,
    pub(super) filter: Option<String>,
    pub(super) search_buffer: String,
    pub(super) input_mode: InputMode,
    pub(super) log_query: Option<String>,
    pub(super) log_wrap: bool,
    pub(super) sort_mode: ServiceSort,
    pub(super) notice: Option<String>,
    pub(super) error_banner: Option<String>,
    pub(super) state_age_seconds: Option<u64>,
    pub(super) show_detail: bool,
    pub(super) focus: PaneFocus,
    pub(super) zoomed: bool,
    pub(super) mouse_enabled: bool,
    pub(super) unseen_while_paused: usize,
    pub(super) log_cursor: Option<usize>,
    pub(super) log_copy: Option<(usize, &'static str)>,
    pub(super) liveness: Option<LivenessBadge>,
    pub(super) quit_action: QuitAction,
    pub(super) now: u64,
    pub(super) style: StyleContext,
    pub(super) service_graph: Option<ServiceGraph>,
    pub(super) jobs: Vec<ListedJob>,
    pub(super) jobs_total: usize,
    pub(super) job_picker_index: usize,
    pub(super) show_dag: bool,
    pub(super) show_files: bool,
    pub(super) files: Option<JobFilesInventory>,
    pub(super) overlay_scroll: usize,
    pub(super) live_run_stats: Option<LiveRunStats>,
}

/// Borrowed render input; the loop builds one per frame without cloning logs.
#[derive(Clone)]
pub(super) struct WatchFrameModel<'a> {
    pub(super) snapshot: &'a PsSnapshot,
    pub(super) selected_index: usize,
    pub(super) walltime_progress: Option<&'a WalltimeProgress>,
    pub(super) log_lines: &'a [String],
    pub(super) log_partials: &'a [String],
    /// Cells of the `[service]` prefix in the merged view (0 otherwise).
    pub(super) log_prefix_cells: usize,
    pub(super) follow_logs: bool,
    pub(super) log_scroll: usize,
    /// While paused, the record the pane starts at; it takes precedence
    /// over `log_scroll` (see [`LogAnchor`]).
    pub(super) log_anchor: Option<LogAnchor>,
    pub(super) log_view_mode: LogViewMode,
    pub(super) hold_state: Option<WatchHoldState>,
    pub(super) telemetry: Option<&'a WatchTelemetry>,
    pub(super) telemetry_history: &'a [TelemetryTickSample],
    /// Raw sampler ticks of the last 15 minutes, oldest first.
    pub(super) telemetry_recent: &'a [TelemetryTickSample],
    /// Window the telemetry charts show.
    pub(super) telemetry_window: TelemetryWindow,
    /// Longest per-node telemetry silence tracked by [`SamplerTail`], in seconds.
    pub(super) telemetry_max_node_gap_s: u64,
    /// Shared derivation of a finished or archived run.
    pub(super) finished: Option<&'a FinishedRun>,
    /// Pattern findings of the live history.
    pub(super) live_findings: &'a [PatternFinding],
    /// Whether the spec asks for GPUs; `None` when unknown.
    pub(super) gpu_requested: Option<bool>,
    /// What the job asked Slurm for; empty when the spec does not say.
    pub(super) requested_resources: &'a [String],
    /// Services that became ready a moment ago: their rows light up briefly.
    pub(super) newly_ready: &'a [String],
    pub(super) show_help: bool,
    pub(super) show_evidence: bool,
    pub(super) band_mode: BandMode,
    pub(super) readonly: bool,
    pub(super) archive_mode: bool,
    pub(super) replay_badge: Option<ReplayBadge>,
    pub(super) pending_confirm_service: Option<&'a str>,
    pub(super) hint_context: &'a HintContext,
    pub(super) filter: Option<&'a str>,
    pub(super) search_buffer: &'a str,
    pub(super) input_mode: InputMode,
    pub(super) log_query: Option<&'a str>,
    pub(super) log_wrap: bool,
    pub(super) sort_mode: ServiceSort,
    pub(super) notice: Option<&'a str>,
    pub(super) error_banner: Option<String>,
    /// Seconds since the last good runtime-state read while the newest read
    /// failed (the screen shows that older state); `None` when it succeeded.
    pub(super) state_age_seconds: Option<u64>,
    pub(super) show_detail: bool,
    pub(super) focus: PaneFocus,
    pub(super) zoomed: bool,
    pub(super) mouse_enabled: bool,
    pub(super) unseen_while_paused: usize,
    pub(super) log_cursor: Option<usize>,
    /// The log line `y y` copies and how it is named: the cursor line, the
    /// newest line on screen while paused, else the latest line.
    pub(super) log_copy: Option<(usize, &'static str)>,
    pub(super) liveness: Option<&'a LivenessBadge>,
    pub(super) quit_action: QuitAction,
    pub(super) now: u64,
    pub(super) style: StyleContext,
    pub(super) service_graph: Option<&'a ServiceGraph>,
    pub(super) jobs: &'a [ListedJob],
    /// Tracked jobs found before the list was cut to the most recent ones.
    pub(super) jobs_total: usize,
    pub(super) job_picker_index: usize,
    pub(super) show_dag: bool,
    pub(super) show_files: bool,
    pub(super) files: Option<&'a JobFilesInventory>,
    /// First content row of the help, quality or files overlay (`j`/`k`).
    pub(super) overlay_scroll: usize,
    /// Exact whole-run statistics of a live run, kept beside the chart's
    /// merged buckets.
    pub(super) live_run_stats: Option<&'a LiveRunStats>,
}

#[cfg(test)]
impl<'a> From<&'a WatchModel> for WatchFrameModel<'a> {
    fn from(model: &'a WatchModel) -> Self {
        Self {
            snapshot: &model.snapshot,
            selected_index: model.selected_index,
            walltime_progress: model.walltime_progress.as_ref(),
            log_lines: &model.log_lines,
            log_partials: &model.log_partials,
            log_prefix_cells: model.log_prefix_cells,
            follow_logs: model.follow_logs,
            log_scroll: model.log_scroll,
            log_anchor: model.log_anchor,
            log_view_mode: model.log_view_mode,
            hold_state: model.hold_state,
            telemetry: model.telemetry.as_ref(),
            telemetry_history: &model.telemetry_history,
            telemetry_recent: &model.telemetry_recent,
            telemetry_window: model.telemetry_window,
            telemetry_max_node_gap_s: model.telemetry_max_node_gap_s,
            finished: model.finished.as_ref(),
            live_findings: &model.live_findings,
            gpu_requested: model.gpu_requested,
            requested_resources: &model.requested_resources,
            newly_ready: &model.newly_ready,
            show_help: model.show_help,
            show_evidence: model.show_evidence,
            band_mode: model.band_mode,
            readonly: model.readonly,
            archive_mode: model.archive_mode,
            replay_badge: model.replay_badge.clone(),
            pending_confirm_service: model.pending_confirm_service.as_deref(),
            hint_context: &model.hint_context,
            filter: model.filter.as_deref(),
            search_buffer: &model.search_buffer,
            input_mode: model.input_mode,
            log_query: model.log_query.as_deref(),
            log_wrap: model.log_wrap,
            sort_mode: model.sort_mode,
            notice: model.notice.as_deref(),
            error_banner: model.error_banner.clone(),
            state_age_seconds: model.state_age_seconds,
            show_detail: model.show_detail,
            focus: model.focus,
            zoomed: model.zoomed,
            mouse_enabled: model.mouse_enabled,
            unseen_while_paused: model.unseen_while_paused,
            log_cursor: model.log_cursor,
            log_copy: model.log_copy,
            liveness: model.liveness.as_ref(),
            quit_action: model.quit_action,
            now: model.now,
            style: model.style,
            service_graph: model.service_graph.as_ref(),
            jobs: &model.jobs,
            jobs_total: model.jobs_total,
            job_picker_index: model.job_picker_index,
            show_dag: model.show_dag,
            show_files: model.show_files,
            files: model.files.as_ref(),
            overlay_scroll: model.overlay_scroll,
            live_run_stats: model.live_run_stats.as_ref(),
        }
    }
}

/// Whether the job has not started yet (no logs can exist).
pub(super) fn job_is_queued(scheduler: &SchedulerStatus) -> bool {
    matches!(
        JobState::parse(&scheduler.state),
        JobState::Pending | JobState::WaitingForScheduler | JobState::Configuring
    )
}

/// The live telemetry a frame shows: the last stats refresh, with its
/// per-node GPU summaries and CPU mean taken from the newest raw sampler tick
/// when that tick is at least as new and every node reported in it. The
/// header gauges, the per-node GPU rows and the telemetry panel's "now"
/// column then read one sample. The refresh and the sampler tail run on
/// separate clocks; without this, one frame showed GPU 51 % in the header,
/// 47 % on the node's row and 34 % in the panel during a dip. A partial tick
/// has no fleet sums, so a degraded job keeps the refresh and its `≥` lower
/// bounds.
pub(super) fn live_telemetry_view(m: &WatchFrameModel<'_>) -> Option<WatchTelemetry> {
    if m.finished.is_some() || m.archive_mode {
        return None;
    }
    let telemetry = m.telemetry?;
    let last = m.telemetry_recent.last()?;
    // Never skip past an active gap or degraded tick at the tail of the stream:
    // keep the refresh (and its `≥` lower bounds) instead.
    if last.is_gap() || last.degraded_or_missing {
        return None;
    }
    let nominal = telemetry
        .interval_seconds
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    let max_stagger = nominal.saturating_mul(2);
    // If the newest tick is a healthy staggered CPU-only tick on a GPU job,
    // look back within `<= 2 * nominal` for the matching GPU tick.
    let tick = if !telemetry.gpu_nodes.is_empty() && !last.has_gpu_reading() {
        let last_at = last.at?;
        m.telemetry_recent.iter().rev().find(|candidate| {
            candidate.has_gpu_reading()
                && candidate
                    .at
                    .is_some_and(|at| last_at.saturating_sub(at) <= max_stagger)
        })?
    } else {
        last
    };
    let at = tick.at?;
    let qualifies = tick.ticks == 0
        && !tick.degraded_or_missing
        && tick.nodes_expected > 0
        && tick.nodes_expected >= telemetry.expected_nodes
        && tick.nodes_reporting >= tick.nodes_expected
        && telemetry
            .sampled_at
            .is_none_or(|sampled_at| at >= sampled_at)
        // Never trade the refresh's GPU rows for none.
        && (telemetry.gpu_nodes.is_empty() || !tick.gpu_nodes.is_empty());
    if !qualifies {
        return None;
    }
    let mut live = telemetry.clone();
    if !tick.gpu_nodes.is_empty() {
        live.gpu_nodes = tick.gpu_nodes.clone();
    }
    if tick.gpu_util_pct.is_some() {
        live.fleet_gpu_util_pct = tick.gpu_util_pct;
    }
    let newest_cpu = last
        .cpu_util_pct
        .or(tick.cpu_util_pct)
        .or(telemetry.cpu_util_pct);
    live.cpu_util_pct = newest_cpu;
    let display_at = last.at.unwrap_or(at).max(at);
    live.sampled_at = Some(display_at);
    live.sample_age_seconds = Some(m.now.saturating_sub(display_at));
    Some(live)
}

/// The findings the screen shows: the finished run's from the shared
/// derivation, else the live ones.
pub(super) fn shown_findings<'a>(m: &'a WatchFrameModel<'_>) -> &'a [PatternFinding] {
    match m.finished {
        Some(run) => &run.findings,
        None => m.live_findings,
    }
}
