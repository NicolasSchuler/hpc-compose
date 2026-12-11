//! Live alternate-screen watch UI ("mission control") for tracked jobs.
//!
//! Architecture:
//! - The UI thread owns the terminal. It polls input (~100 ms), tails the
//!   selected service log (and, only while the merged view is open, every
//!   service log) every 250 ms, and repaints only the rows that changed inside
//!   one synchronized terminal update per frame.
//! - A background probe worker refreshes runtime state (`state.json`, every
//!   second), scheduler state (`squeue`/`sacct`: every 5 s while running and
//!   15 s, then 30 s, while pending; it stops once a terminal state is
//!   confirmed), and telemetry (sampler files at the metrics cadence, never
//!   attempting `sstat` more often than every 30 s, even when it fails or `R`
//!   forces a refresh). A slow scheduler therefore never freezes keystrokes
//!   or live logs. The worker pauses while the pager owns the terminal.
//! - Probe and log-read failures are non-fatal: the last good state stays on
//!   screen with an error banner and a liveness badge in the header. Only
//!   terminal I/O errors end the event loop.

use crate::design_tokens::design_tokens;
use crate::insight::files::{
    JobFileEntry, JobFilesInventory, LogSeverity, build_job_files_inventory,
    build_job_files_inventory_with, log_severity,
};
use crate::insight::patterns::{
    DevicePoint, PatternFinding, PatternSeverity, PatternTick, analyze_telemetry_patterns,
};
use crate::insight::run_telemetry::{
    CoverageWindow, LoadedRunTelemetry, PhaseInterval, RunTelemetryHeadline,
    best_observed_fraction, declared_idle_gpu_intervals, device_display_name, device_index_number,
    device_key_for_row, load_run_telemetry, mig_covered_parents, mig_slice_has_parent,
    parse_metric_f64, percentile_linear, tick_has_partial_node_coverage, window_is_partial,
};
use crate::insight::service_graph::{
    ServiceGraph, build_service_graph, service_was_launched, unmet_dependencies,
};
use crate::job::{
    CoverageEvent, CpuSampleRow, GpuDeviceSampleRow, metrics_dir_for_record,
    metrics_dir_for_record_bounded,
};
use crate::output::HintContext;
use crate::shell_quote::quote_if_needed_for_display;
use crate::term::StyleContext;
use crate::time_util::{format_duration_human, format_gpu_time, parse_rfc3339_utc_unix};

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, BufWriter, IsTerminal, Read, Seek, SeekFrom, Write};
use std::panic::PanicHookInfo;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use crossterm::cursor::MoveTo;
#[cfg(not(test))]
use crossterm::event::EnableMouseCapture;
use crossterm::event::{
    self, DisableMouseCapture, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseEventKind,
};
use crossterm::style::Print;
use crossterm::terminal::{self, BeginSynchronizedUpdate, Clear, ClearType, EndSynchronizedUpdate};
use crossterm::{execute, queue};
use hpc_compose::cli::{HoldOnExit, WatchGlyphMode};
use hpc_compose::job::{
    AllocationEvidence, CollectorCoverageScope, CollectorCoverageSummary,
    DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT, GpuNodeSummary, JobState, PsServiceRow, PsSnapshot,
    QueueDiagnostics, SchedulerOptions, SchedulerSource, SchedulerStatus, StatsOptions,
    StatsSnapshot, SubmissionBackend, SubmissionRecord, UtilizationSummary, WalltimeProgress,
    WatchOutcome, allocation_totals_evidence, build_ps_snapshot, build_ps_snapshot_from_record,
    build_ps_snapshot_with_status, build_stats_snapshot_from_record,
    build_stats_snapshot_with_status, collector_coverage_summaries, format_uptime_pct_floor,
    format_walltime_duration, is_regular_file_within_boundary, load_runtime_state_bounded,
    load_submission_record, load_submission_record_from_archive_root, parse_scheduler_timestamp,
    probe_scheduler_status_with_queue_diagnostics, runtime_job_root_for_record,
    telemetry_coverage_warnings, translate_pending_reason, walltime_progress,
    walltime_progress_percent,
};
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

/// Lines retained per log view (selected service or merged view).
const DEFAULT_LOG_RING_CAPACITY: usize = 2000;
/// Visible characters kept per sanitized log line before it is cut.
const MAX_LOG_LINE_CHARS: usize = 4096;
/// An unterminated tail longer than this is committed as a line so a progress
/// bar that never prints a newline cannot grow memory without bound.
const MAX_PENDING_LOG_BYTES: usize = 64 * 1024;
/// Upper bound on bytes read from one log file per tail tick.
const MAX_LOG_READ_BYTES: u64 = 4 * 1024 * 1024;
/// Upper bound on bytes read from the end of a log to seed a view (or the
/// exit tail), independent of the line count, so a log without newlines or
/// one rewritten only with `\r` is never loaded in full.
const MAX_SEED_BYTES: u64 = 512 * 1024;
const LOG_TAIL_INTERVAL: Duration = Duration::from_millis(250);
const LOCAL_STATE_REFRESH_INTERVAL: Duration = Duration::from_secs(1);
const SCHEDULER_RUNNING_INTERVAL: Duration = Duration::from_secs(5);
const SCHEDULER_PENDING_INTERVAL: Duration = Duration::from_secs(15);
const SCHEDULER_PENDING_SLOW_INTERVAL: Duration = Duration::from_secs(30);
/// How long a job may stay pending before scheduler polling slows further.
const PENDING_SLOWDOWN_AFTER: Duration = Duration::from_secs(120);
/// `sstat` is a scheduler RPC; never run it more often than this.
const SSTAT_MIN_INTERVAL: Duration = Duration::from_secs(30);
/// A probe in flight for at least this long shows the busy badge.
const BUSY_BADGE_AFTER: Duration = Duration::from_secs(2);
const INPUT_POLL_INTERVAL: Duration = Duration::from_millis(100);
const DEFAULT_WIDTH: usize = 120;
const DEFAULT_HEIGHT: usize = 30;
/// At or above this width services and logs sit side by side.
const SPLIT_LAYOUT_MIN_WIDTH: usize = 90;
const LEFT_PANE_MIN_WIDTH: usize = 32;
const LEFT_PANE_TARGET_MIN_WIDTH: usize = 42;
const LEFT_PANE_MAX_WIDTH: usize = 80;
/// Below this height the header and footer collapse to one row each.
const FULL_CHROME_MIN_HEIGHT: usize = 12;
const MIN_USABLE_WIDTH: usize = 20;
// Seven rows are the smallest compact view that can show a title, scheduler
// state, service context, log context, and a persistent recovery footer. Below
// that, a dedicated resize/quit view is more honest than partially rendering an
// interaction whose controls or selected content may be invisible.
const MIN_USABLE_HEIGHT: usize = 7;
const STATE_COLUMN_WIDTH: usize = 6;
/// Narrowest node-name column (the `NODE` header).
const NODE_COLUMN_MIN_WIDTH: usize = 4;
const UP_COLUMN_WIDTH: usize = 5;
const RESTART_COLUMN_WIDTH: usize = 5;
const EXIT_COLUMN_WIDTH: usize = 3;
const EXIT_LOG_TAIL_LINES: usize = 20;
const MOUSE_SCROLL_ROWS: usize = 3;
const FALLBACK_PAGE_ROWS: usize = 10;
const MAX_GPU_NODE_LINES: usize = 8;
/// Telemetry history buckets kept in memory. When the run outgrows this,
/// adjacent buckets merge pairwise, so the history always spans the whole
/// run at a coarser resolution instead of dropping its start.
const TELEMETRY_RING_CAPACITY: usize = 240;
/// Per-device utilization readings kept per telemetry bucket.
const MAX_TICK_DEVICES: usize = 64;
/// With `P` on auto, the telemetry panel needs this much room.
const TELEMETRY_PANEL_MIN_WIDTH: usize = 100;
const TELEMETRY_PANEL_MIN_HEIGHT: usize = 30;
/// With `P` forced on, the telemetry panel still needs this much room.
const TELEMETRY_PANEL_FORCED_MIN_WIDTH: usize = 60;
const TELEMETRY_PANEL_FORCED_MIN_HEIGHT: usize = 20;
const PHASE_STRIP_MIN_HEIGHT: usize = 16;
/// The jobs strip appears from this height when two or more jobs exist.
const JOBS_STRIP_MIN_HEIGHT: usize = 14;
/// Most recent tracked jobs offered by the jobs strip and picker.
const MAX_LISTED_JOBS: usize = 12;
/// Scheduler data older than this shows the header badge as delayed. It sits
/// above the slowest explicit refresh (60 s) so a slow cadence never flickers.
const DATA_DELAYED_AFTER_SECONDS: u64 = 90;
/// A running job whose newest sampler row is this old has stale metrics.
const METRICS_STALE_AFTER_SECONDS: u64 = 60;
/// Seconds of raw sampler ticks kept beside the whole-run history, for the
/// `last 15 min` and `last 5 min` chart windows.
const TELEMETRY_RECENT_SECONDS: u64 = 15 * 60;
/// Bytes one poll reads from one sampler file at most; a long run's files
/// are caught up over several polls.
const MAX_SAMPLER_READ_BYTES: u64 = 16 * 1024 * 1024;
/// Live pattern findings are recomputed at most this often.
const LIVE_FINDINGS_INTERVAL: Duration = Duration::from_secs(5);
/// The declared-idle GPU phases of a live job are re-read at most this often.
const DECLARED_IDLE_REFRESH_INTERVAL: Duration = Duration::from_secs(30);
/// Widest node-name column of the services table; longer names keep their
/// distinguishing tail behind an ellipsis.
const NODE_COLUMN_MAX_WIDTH: usize = 14;
const FORCE_WATCH_UI_ENV: &str = "HPC_COMPOSE_FORCE_WATCH_UI";
const DISABLE_WATCH_UI_ENV: &str = "HPC_COMPOSE_DISABLE_WATCH_UI";
const METRICS_REFRESH_INTERVAL: Duration = Duration::from_secs(5);
const DATA_REFRESH_ENV: &str = "HPC_COMPOSE_WATCH_REFRESH_MS";
const METRICS_REFRESH_ENV: &str = "HPC_COMPOSE_WATCH_METRICS_REFRESH_MS";
const NOTICE_DURATION: Duration = Duration::from_secs(4);
const WATCH_MOUSE_ENV: &str = "HPC_COMPOSE_WATCH_MOUSE";
/// How often the background probe worker wakes to check its refresh timers and
/// the shutdown flag between probes. Small enough that quit is observed
/// promptly, large enough to avoid a busy-loop.
const WORKER_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// Upper bound the UI thread waits for the probe worker to finish on shutdown
/// before detaching it. Kept short so a worker parked in a ~10s sstat/squeue
/// timeout never delays terminal restore.
const WORKER_JOIN_TIMEOUT: Duration = Duration::from_millis(200);
const ANSI_RESET_ALL: &str = "\x1b[0m";

type PanicHook = Box<dyn Fn(&PanicHookInfo<'_>) + Sync + Send + 'static>;
type SharedPanicHook = Arc<Mutex<Option<PanicHook>>>;

// ---------------------------------------------------------------------------
// Preferences
// ---------------------------------------------------------------------------

/// Resolves an explicit refresh interval with precedence env override >
/// settings value, or `None` when neither is configured. Values are clamped to
/// `[min_ms, max_ms]`.
fn resolve_interval_opt(
    env_name: &str,
    settings_ms: Option<u64>,
    min_ms: u64,
    max_ms: u64,
) -> Option<Duration> {
    env_refresh_interval_opt(std::env::var(env_name).ok().as_deref(), min_ms, max_ms)
        .or_else(|| settings_ms.map(|ms| Duration::from_millis(ms.clamp(min_ms, max_ms))))
}

/// Parses a clamped interval from a raw env value, or `None` when unset/invalid.
fn env_refresh_interval_opt(value: Option<&str>, min_ms: u64, max_ms: u64) -> Option<Duration> {
    value
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .map(|ms| Duration::from_millis(ms.clamp(min_ms, max_ms)))
}

/// Reads a boolean env toggle (`Some(false)` only for `"0"`).
fn env_bool(name: &str) -> Option<bool> {
    std::env::var_os(name).map(|value| value != OsStr::new("0"))
}

/// What `q` does, so the footer can say it honestly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuitAction {
    /// Leave the view; the tracked job keeps running.
    Detach,
    /// The caller stops the job after the view closes (`dev --tui`).
    StopJob,
}

/// Resolved watch display preferences threaded into the loop.
#[derive(Debug, Clone)]
pub(crate) struct WatchPrefs {
    pub(crate) sort: ServiceSort,
    pub(crate) wrap: bool,
    /// Explicit scheduler and runtime-state refresh cadence from the
    /// environment or settings. `None` selects the adaptive defaults
    /// (state every second; scheduler every 5 s running, 15–30 s pending).
    pub(crate) data_refresh: Option<Duration>,
    pub(crate) metrics_refresh: Duration,
    pub(crate) mouse: bool,
    pub(crate) sstat_bin: String,
    pub(crate) quit_action: QuitAction,
    /// Disable mutating TUI actions (`r` restart, `c` graceful stop).
    pub(crate) readonly: bool,
    /// Offline archive replay mode (`watch --archive-root`).
    pub(crate) archive_mode: bool,
    /// Glyph mode (`auto`, `utf8`, `ascii`).
    pub(crate) glyphs: WatchGlyphMode,
    /// Optional command-hint overrides (`--hint-remote`, `--hint-file`, `--hint-profile`, `--archive-root`).
    pub(crate) hint_remote: Option<String>,
    pub(crate) hint_files: Vec<String>,
    pub(crate) hint_profile: Option<String>,
    pub(crate) archive_root: Option<PathBuf>,
}

impl Default for WatchPrefs {
    fn default() -> Self {
        Self {
            sort: ServiceSort::Spec,
            wrap: false,
            data_refresh: None,
            metrics_refresh: METRICS_REFRESH_INTERVAL,
            mouse: false,
            sstat_bin: "sstat".to_string(),
            quit_action: QuitAction::Detach,
            readonly: false,
            archive_mode: false,
            glyphs: WatchGlyphMode::Auto,
            hint_remote: None,
            hint_files: Vec::new(),
            hint_profile: None,
            archive_root: None,
        }
    }
}

impl WatchPrefs {
    /// Resolves prefs from settings, with env vars taking precedence.
    pub(crate) fn resolve(settings: &hpc_compose::context::WatchSettings) -> Self {
        Self {
            sort: match settings.sort.as_deref() {
                Some("triage") => ServiceSort::Triage,
                _ => ServiceSort::Spec,
            },
            wrap: settings.wrap.unwrap_or(false),
            data_refresh: resolve_interval_opt(DATA_REFRESH_ENV, settings.refresh_ms, 100, 60_000),
            metrics_refresh: resolve_interval_opt(
                METRICS_REFRESH_ENV,
                settings.metrics_refresh_ms,
                500,
                600_000,
            )
            .unwrap_or(METRICS_REFRESH_INTERVAL),
            mouse: env_bool(WATCH_MOUSE_ENV)
                .or(settings.mouse)
                .unwrap_or(false),
            sstat_bin: "sstat".to_string(),
            quit_action: QuitAction::Detach,
            readonly: false,
            archive_mode: false,
            glyphs: WatchGlyphMode::Auto,
            hint_remote: None,
            hint_files: Vec::new(),
            hint_profile: None,
            archive_root: None,
        }
    }

    /// Resolves prefs from a full [`ResolvedContext`](hpc_compose::context::ResolvedContext),
    /// threading its configured `sstat` binary override into the background metrics probe.
    pub(crate) fn from_context(context: &hpc_compose::context::ResolvedContext) -> Self {
        let mut prefs = Self::resolve(&context.watch);
        prefs.sstat_bin = context.binaries.sstat.value.clone();
        prefs
    }

    pub(crate) fn resolved_style(&self, base: StyleContext) -> StyleContext {
        match self.glyphs {
            WatchGlyphMode::Auto => base,
            WatchGlyphMode::Utf8 => base.with_unicode(true),
            WatchGlyphMode::Ascii => base.with_unicode(false),
        }
    }

    pub(crate) fn hint_context_for(&self, record: &SubmissionRecord) -> HintContext {
        let mut ctx = HintContext::from_record(record);
        ctx.apply_overrides(
            self.hint_remote.clone(),
            &self.hint_files,
            self.hint_profile.clone(),
            self.archive_root.as_deref(),
        );
        ctx
    }
}

/// Probe cadences derived from [`WatchPrefs`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RefreshCadence {
    local_state: Duration,
    scheduler_running: Duration,
    scheduler_pending: Duration,
    scheduler_pending_slow: Duration,
}

impl RefreshCadence {
    fn from_prefs(prefs: &WatchPrefs) -> Self {
        match prefs.data_refresh {
            Some(explicit) => Self {
                local_state: explicit,
                scheduler_running: explicit,
                scheduler_pending: explicit,
                scheduler_pending_slow: explicit,
            },
            None => Self {
                local_state: LOCAL_STATE_REFRESH_INTERVAL,
                scheduler_running: SCHEDULER_RUNNING_INTERVAL,
                scheduler_pending: SCHEDULER_PENDING_INTERVAL,
                scheduler_pending_slow: SCHEDULER_PENDING_SLOW_INTERVAL,
            },
        }
    }

    /// Scheduler poll interval for the current state: queued jobs change
    /// slowly and every probe costs a scheduler RPC, so they back off.
    fn scheduler_interval(
        &self,
        status: &SchedulerStatus,
        pending_for: Option<Duration>,
    ) -> Duration {
        if JobState::parse(&status.state) == JobState::Pending {
            if pending_for.is_some_and(|waited| waited >= PENDING_SLOWDOWN_AFTER) {
                self.scheduler_pending_slow
            } else {
                self.scheduler_pending
            }
        } else {
            self.scheduler_running
        }
    }
}

// ---------------------------------------------------------------------------
// Input model
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WatchKey {
    Up,
    Down,
    PageUp,
    PageDown,
    First,
    Last,
    Home,
    End,
    FocusNext,
    TogglePause,
    ToggleAllLogs,
    DebugHint,
    LogsHint,
    StatsHint,
    Quit,
    Help,
    Search,
    LogSearch,
    ToggleWrap,
    CycleSort,
    Restart,
    GracefulCancel,
    ToggleEvidence,
    ExportHint,
    ShellHint,
    SelectNumber(u8),
    CycleBandMode,
    Refresh,
    ShowDetail,
    Yank,
    Zoom,
    ToggleMouse,
    MatchOlder,
    MatchNewer,
    ErrorOlder,
    ErrorNewer,
    OpenPager,
    Redraw,
    Escape,
    ScrollUp,
    ScrollDown,
    /// `<`: watch the previous job of the jobs strip.
    PrevJob,
    /// `>`: watch the next job of the jobs strip.
    NextJob,
    /// `J`: open the job picker.
    JobPicker,
    /// `D`: full-screen service DAG and lifecycle timeline.
    ToggleDag,
    /// `F`: files, artifacts, and logs drawer.
    ToggleFiles,
    /// `t`: cycle the telemetry charts through whole run, last 15 minutes,
    /// and last 5 minutes.
    CycleTelemetryWindow,
}

/// Time span the telemetry charts show; `t` cycles through them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum TelemetryWindow {
    /// The whole run, from the merged history.
    #[default]
    WholeRun,
    /// The last 15 minutes at sampler resolution.
    Last15Min,
    /// The last 5 minutes at sampler resolution.
    Last5Min,
}

impl TelemetryWindow {
    /// The window `t` switches to.
    fn next(self) -> Self {
        match self {
            Self::WholeRun => Self::Last15Min,
            Self::Last15Min => Self::Last5Min,
            Self::Last5Min => Self::WholeRun,
        }
    }

    /// Name shown in the panel title and the notice.
    fn label(self) -> &'static str {
        match self {
            Self::WholeRun => "whole run",
            Self::Last15Min => "last 15 min",
            Self::Last5Min => "last 5 min",
        }
    }

    /// Seconds the window spans; `None` for the whole run.
    fn span_seconds(self) -> Option<u64> {
        match self {
            Self::WholeRun => None,
            Self::Last15Min => Some(TELEMETRY_RECENT_SECONDS),
            Self::Last5Min => Some(5 * 60),
        }
    }
}

/// Second key of the `y` copy menu.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CopyKey {
    Logs,
    Artifacts,
    Pull,
    Stats,
    Debug,
    Shell,
    /// The log line under the cursor (else the newest line).
    LogLine,
    Cancel,
}

/// Keys of the job picker overlay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PickerKey {
    Up,
    Down,
    Select,
    Close,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConfirmAction {
    RestartService,
    GracefulCancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BandMode {
    Auto,
    On,
    Off,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InputMode {
    Normal,
    /// Typing a service-name filter.
    Search,
    /// Typing a query to find within log content.
    LogSearch,
    /// Awaiting explicit `y`-only confirmation for a mutating action.
    Confirm(ConfirmAction),
    /// `y` copy menu: the next key picks what to copy.
    CopyMenu,
    /// `J` job picker: arrows move, Enter switches, Esc closes.
    JobPicker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConfirmKey {
    Yes,
    Cancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LogViewMode {
    Selected,
    All,
}

/// Which pane receives navigation keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PaneFocus {
    Services,
    Logs,
}

/// Ordering applied to the service table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ServiceSort {
    /// Declaration order from the compose spec (default).
    Spec,
    /// Surface problems first: failed, then unhealthy, then the rest.
    Triage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WatchHoldState {
    pub(crate) failed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatchInput {
    Normal(WatchKey),
    Search(SearchKey),
    Confirm(ConfirmKey),
    Copy(CopyKey),
    Picker(PickerKey),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SearchKey {
    Char(char),
    Backspace,
    Clear,
    Submit,
    Cancel,
}

// ---------------------------------------------------------------------------
// Terminal guard and signal handling
// ---------------------------------------------------------------------------

/// Returned when the watch UI exits because of an external terminal signal
/// (`SIGINT`, `SIGTERM`, `SIGHUP`, or a closed TTY mapped to `SIGHUP`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WatchTerminatedBySignal {
    pub(crate) signum: i32,
}

impl std::fmt::Display for WatchTerminatedBySignal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "watch UI terminated by signal {}", self.signum)
    }
}

impl std::error::Error for WatchTerminatedBySignal {}

/// Wraps any watch UI error that occurred *after* entering the terminal so
/// `watch_with_fallback` never drops into line-mode on a dead TTY.
#[derive(Debug)]
struct WatchPostEntryError(anyhow::Error);

impl std::fmt::Display for WatchPostEntryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for WatchPostEntryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

/// Ends the process after the watch UI exited due to a terminal signal.
///
/// On Unix, `SIGINT` restores `SIG_DFL` and re-raises `SIGINT` so shells see
/// standard interrupt termination; `SIGHUP`, `SIGTERM`, and non-Unix platforms
/// exit with conventional status `128 + signum`.
pub(crate) fn exit_for_terminal_signal(signum: i32) -> ! {
    #[cfg(unix)]
    if signum == libc::SIGINT {
        unsafe {
            let mut default_action: libc::sigaction = std::mem::zeroed();
            default_action.sa_sigaction = libc::SIG_DFL;
            libc::sigemptyset(&mut default_action.sa_mask);
            libc::sigaction(libc::SIGINT, &default_action, std::ptr::null_mut());
            libc::raise(libc::SIGINT);
        }
    }
    std::process::exit(128 + signum)
}

/// Returns `true` when `err` originated after entering the alternate-screen
/// watch UI (either a terminal signal or a post-entry terminal/session error),
/// so callers never fall back to line-mode watching on a dead TTY.
pub(crate) fn is_post_entry_watch_error(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|cause| cause.is::<WatchTerminatedBySignal>() || cause.is::<WatchPostEntryError>())
}

/// Converts the loop result after [`TerminalGuard`] has dropped: consumes any
/// pending terminal signal as [`WatchTerminatedBySignal`] and wraps all other
/// post-entry errors in [`WatchPostEntryError`].
fn finish_post_entry_result<T>(result: Result<T>) -> Result<T> {
    if let Some(signum) = take_pending_terminal_signal() {
        return Err(anyhow::Error::new(WatchTerminatedBySignal { signum }));
    }
    result.map_err(|err| {
        if err.downcast_ref::<WatchTerminatedBySignal>().is_some()
            || err.downcast_ref::<WatchPostEntryError>().is_some()
        {
            err
        } else {
            anyhow::Error::new(WatchPostEntryError(err))
        }
    })
}

/// Armed while a `TerminalGuard` holds the terminal in raw / alternate-screen
/// mode. The panic hook and `Drop` each try to claim the restore with
/// `swap(false)`; the first to win performs it, so the terminal is restored
/// exactly once. Signal handlers do not touch terminal APIs: they only publish
/// a bit in [`PENDING_TERMINAL_SIGNALS`] for the normal UI loop to observe,
/// after which `Drop` restores the terminal and callers handle the returned
/// [`WatchTerminatedBySignal`].
static TERMINAL_RESTORE_ARMED: AtomicBool = AtomicBool::new(false);

/// Async-signal-safe bitmask of externally delivered terminal signals awaiting
/// normal-flow handling. Using a bitmask ensures a Ctrl-C while `$PAGER` owns
/// the terminal never masks or discards a subsequent `SIGTERM` or `SIGHUP`.
#[cfg(unix)]
const SIGINT_BIT: u8 = 1 << 0;
#[cfg(unix)]
const SIGTERM_BIT: u8 = 1 << 1;
#[cfg(unix)]
const SIGHUP_BIT: u8 = 1 << 2;

#[cfg(unix)]
static PENDING_TERMINAL_SIGNALS: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

#[cfg(unix)]
fn signal_bit(signum: libc::c_int) -> u8 {
    match signum {
        libc::SIGINT => SIGINT_BIT,
        libc::SIGTERM => SIGTERM_BIT,
        libc::SIGHUP => SIGHUP_BIT,
        _ => 0,
    }
}

/// Picks the highest-priority pending signal from a bitmask (`SIGTERM` >
/// `SIGHUP` > `SIGINT`).
#[cfg(unix)]
fn signal_from_mask(mask: u8) -> Option<libc::c_int> {
    if mask & SIGTERM_BIT != 0 {
        Some(libc::SIGTERM)
    } else if mask & SIGHUP_BIT != 0 {
        Some(libc::SIGHUP)
    } else if mask & SIGINT_BIT != 0 {
        Some(libc::SIGINT)
    } else {
        None
    }
}

/// Clears only `SIGINT_BIT` from a pending-signal bitmask so a pager Ctrl-C
/// never discards `SIGTERM` or `SIGHUP`.
#[cfg(unix)]
fn clear_interrupt_bit(mask: u8) -> u8 {
    mask & !SIGINT_BIT
}

struct TerminalGuard {
    entered_terminal: bool,
    previous_hook: Option<SharedPanicHook>,
}

impl TerminalGuard {
    fn enter(mouse: bool) -> Result<Self> {
        #[cfg(test)]
        {
            let _ = mouse;
            Ok(Self::new(false))
        }

        #[cfg(not(test))]
        {
            terminal::enable_raw_mode().context("failed to enable terminal raw mode")?;
            // Construct the guard immediately after raw mode succeeds. Every
            // subsequent `?` then drops it transactionally, including failures
            // while entering the alternate screen, hiding the cursor, enabling
            // mouse capture, or flushing the entry sequence.
            let guard = Self::new(true);
            let mut stdout = io::stdout();
            execute!(
                stdout,
                crossterm::terminal::EnterAlternateScreen,
                crossterm::cursor::Hide
            )
            .context("failed to enter alternate-screen watch UI")?;
            if mouse {
                execute!(stdout, EnableMouseCapture).context("failed to enable mouse capture")?;
            }
            stdout
                .flush()
                .context("failed to flush alternate-screen entry")?;
            Ok(guard)
        }
    }

    fn new(entered_terminal: bool) -> Self {
        // Arm the shared restore guard before installing any handler so a panic
        // or signal that fires immediately still finds the flag set.
        TERMINAL_RESTORE_ARMED.store(true, Ordering::SeqCst);
        let previous_hook = install_terminal_panic_hook(entered_terminal);
        if entered_terminal {
            signal_restore::install();
        }
        Self {
            entered_terminal,
            previous_hook,
        }
    }

    #[cfg(test)]
    fn panic_restore_armed(&self) -> bool {
        TERMINAL_RESTORE_ARMED.load(Ordering::SeqCst)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        // Claim the restore first so our still-installed signal handler cannot
        // repeat it; then neutralize the handlers now that no guard is live.
        let claimed = TERMINAL_RESTORE_ARMED.swap(false, Ordering::SeqCst);
        if self.entered_terminal && claimed {
            restore_terminal_best_effort();
        }
        if self.entered_terminal {
            signal_restore::remove();
        }
        if let Some(previous_hook) = self.previous_hook.take() {
            restore_previous_panic_hook(previous_hook);
        }
    }
}

#[cfg(not(test))]
fn install_terminal_panic_hook(entered_terminal: bool) -> Option<SharedPanicHook> {
    let previous_hook = std::panic::take_hook();
    let previous_hook = Arc::new(Mutex::new(Some(previous_hook)));
    let hook_previous = Arc::clone(&previous_hook);
    std::panic::set_hook(Box::new(move |info| {
        if entered_terminal && TERMINAL_RESTORE_ARMED.swap(false, Ordering::SeqCst) {
            restore_terminal_best_effort();
        }
        if let Ok(guard) = hook_previous.lock()
            && let Some(previous_hook) = guard.as_ref()
        {
            previous_hook(info);
        }
    }));
    Some(previous_hook)
}

#[cfg(test)]
fn install_terminal_panic_hook(_entered_terminal: bool) -> Option<SharedPanicHook> {
    None
}

/// How long the UI thread has to leave on its own after SIGHUP, SIGTERM, or a
/// closed terminal before the exit watcher restores the terminal and ends the
/// process itself. Several input ticks, well under the one second a hangup
/// may take to end the process.
#[cfg(all(unix, not(test)))]
const EXIT_GRACE: Duration = Duration::from_millis(400);
/// How often the exit watcher looks at the signal flag and the terminal.
#[cfg(all(unix, not(test)))]
const EXIT_WATCH_INTERVAL: Duration = Duration::from_millis(50);
/// Upper bound the exit watcher waits for the terminal restore before it
/// exits anyway: a terminal that stopped draining output must not keep the
/// process alive.
#[cfg(all(unix, not(test)))]
const EXIT_RESTORE_DEADLINE: Duration = Duration::from_millis(250);

/// Conventional exit status after `signum` ends the watch UI: 128 + the
/// signal number for SIGHUP (129) and SIGTERM (143). SIGINT keeps its own
/// handling (the signal is re-raised with its default disposition), so it has
/// no status here.
#[cfg(unix)]
fn exit_status_for_signal(signum: libc::c_int) -> Option<i32> {
    (signum == libc::SIGHUP || signum == libc::SIGTERM).then_some(128 + signum)
}

/// What the exit watcher acts on: a pending SIGHUP or SIGTERM bit, or a
/// terminal that hung up, which counts as SIGHUP (the kernel's own signal for
/// it may never reach a process outside the terminal's session). SIGINT is
/// left to the UI loop, because Ctrl-C while the pager owns the terminal is
/// aimed at the pager and is forgotten afterwards.
#[cfg(unix)]
fn exit_request(pending_mask: u8, terminal_hung_up: bool) -> Option<libc::c_int> {
    if pending_mask & SIGTERM_BIT != 0 {
        Some(libc::SIGTERM)
    } else if pending_mask & SIGHUP_BIT != 0 || terminal_hung_up {
        Some(libc::SIGHUP)
    } else {
        None
    }
}

/// SIGINT/SIGTERM/SIGHUP handling that requests a normal-flow terminal exit,
/// backed by an exit watcher thread for when the normal flow cannot run.
///
/// The async handler only sets the signal's bit in [`PENDING_TERMINAL_SIGNALS`].
/// The UI loop notices it on its next bounded input tick and returns
/// [`WatchTerminatedBySignal`], `TerminalGuard::drop` performs all terminal IO
/// and restores the previous `sigaction` dispositions in normal Rust flow, and
/// callers invoke [`exit_for_terminal_signal`] after cleanup finishes.
///
/// The UI thread can be stuck where it never sees the flag: crossterm's input
/// reader loops forever on a terminal that returns end-of-file. So a separate
/// watcher thread also looks at the bitmask, and at the terminal itself
/// (`POLLHUP`/`POLLERR`), and when the UI thread has not left within
/// [`EXIT_GRACE`] it stops a running pager, restores the terminal best-effort,
/// and exits with the same status.
#[cfg(all(unix, not(test)))]
mod signal_restore {
    use super::{
        EXIT_GRACE, EXIT_RESTORE_DEADLINE, EXIT_WATCH_INTERVAL, Ordering, PENDING_TERMINAL_SIGNALS,
        SIGHUP_BIT, TERMINAL_RESTORE_ARMED, clear_interrupt_bit, exit_request,
        exit_status_for_signal, signal_bit, terminal_liveness,
    };
    use std::sync::atomic::{AtomicBool, AtomicI32};
    use std::sync::{Mutex, Once};
    use std::time::Instant;

    /// Full previous `sigaction` dispositions captured at install time,
    /// preserving flags such as `SA_RESETHAND` and `SIG_IGN`.
    struct SavedSigactions {
        sigint: Option<libc::sigaction>,
        sigterm: Option<libc::sigaction>,
        sighup: Option<libc::sigaction>,
    }

    static SAVED_ACTIONS: Mutex<Option<SavedSigactions>> = Mutex::new(None);
    /// Set while a terminal guard is live; the exit watcher acts only then.
    static GUARD_LIVE: AtomicBool = AtomicBool::new(false);
    /// Process id of the pager that owns the terminal, or zero.
    static PAGER_PID: AtomicI32 = AtomicI32::new(0);
    static START_EXIT_WATCHER: Once = Once::new();

    extern "C" fn handle_terminal_signal(signum: libc::c_int) {
        let bit = signal_bit(signum);
        if bit != 0 {
            PENDING_TERMINAL_SIGNALS.fetch_or(bit, Ordering::SeqCst);
        }
    }

    fn install_one(signum: libc::c_int) -> Option<libc::sigaction> {
        unsafe {
            let mut current: libc::sigaction = std::mem::zeroed();
            if libc::sigaction(signum, std::ptr::null(), &mut current) != 0 {
                return None;
            }
            if current.sa_sigaction == libc::SIG_IGN {
                // Preserve inherited SIG_IGN (e.g., nohup / background job).
                return None;
            }
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = handle_terminal_signal as *const () as libc::sighandler_t;
            // Omit SA_RESTART so poll(2) wakes promptly on EINTR.
            action.sa_flags = 0;
            libc::sigemptyset(&mut action.sa_mask);
            let mut previous: libc::sigaction = std::mem::zeroed();
            if libc::sigaction(signum, &action, &mut previous) != 0 {
                return None;
            }
            if previous.sa_sigaction == libc::SIG_IGN {
                libc::sigaction(signum, &previous, std::ptr::null_mut());
                return None;
            }
            Some(previous)
        }
    }

    fn restore_one(signum: libc::c_int, previous: Option<libc::sigaction>) {
        if let Some(previous) = previous {
            unsafe {
                libc::sigaction(signum, &previous, std::ptr::null_mut());
            }
        }
    }

    pub(super) fn install() {
        PENDING_TERMINAL_SIGNALS.store(0, Ordering::SeqCst);
        let saved = SavedSigactions {
            sigint: install_one(libc::SIGINT),
            sigterm: install_one(libc::SIGTERM),
            sighup: install_one(libc::SIGHUP),
        };
        if let Ok(mut guard) = SAVED_ACTIONS.lock() {
            *guard = Some(saved);
        }
        GUARD_LIVE.store(true, Ordering::SeqCst);
        START_EXIT_WATCHER.call_once(|| {
            // Without the watcher the normal flow still handles every signal
            // that arrives while the UI thread is responsive.
            let _ = std::thread::Builder::new()
                .name("hpc-watch-exit".to_string())
                .spawn(watch_for_exit_requests);
        });
    }

    pub(super) fn remove() {
        GUARD_LIVE.store(false, Ordering::SeqCst);
        if let Ok(mut guard) = SAVED_ACTIONS.lock()
            && let Some(saved) = guard.take()
        {
            restore_one(libc::SIGINT, saved.sigint);
            restore_one(libc::SIGTERM, saved.sigterm);
            restore_one(libc::SIGHUP, saved.sighup);
        }
    }

    /// Forgets a SIGINT delivered while a foreground child (the pager) owned
    /// the terminal: Ctrl-C there is aimed at the child, not at the watch UI.
    /// Leaves any pending SIGTERM or SIGHUP bit intact.
    pub(super) fn clear_pending_interrupt() {
        PENDING_TERMINAL_SIGNALS.fetch_and(clear_interrupt_bit(u8::MAX), Ordering::SeqCst);
    }

    /// Records the pager that owns the terminal (zero once it has exited), so
    /// the exit watcher can pass SIGHUP or SIGTERM on to it.
    pub(super) fn set_pager_pid(pid: u32) {
        PAGER_PID.store(i32::try_from(pid).unwrap_or(0), Ordering::SeqCst);
    }

    /// Records a closed terminal as a pending SIGHUP bit so it ends the
    /// process with status 129 like a hangup (without clobbering SIGTERM).
    pub(super) fn record_terminal_lost() {
        PENDING_TERMINAL_SIGNALS.fetch_or(SIGHUP_BIT, Ordering::SeqCst);
    }

    fn watch_for_exit_requests() {
        let mut requested_since: Option<Instant> = None;
        loop {
            std::thread::sleep(EXIT_WATCH_INTERVAL);
            if !GUARD_LIVE.load(Ordering::SeqCst) {
                requested_since = None;
                continue;
            }
            let hung_up = terminal_liveness::terminal_hung_up();
            if hung_up {
                // Lets a responsive UI thread leave through the normal flow.
                record_terminal_lost();
            }
            let pending = PENDING_TERMINAL_SIGNALS.load(Ordering::SeqCst);
            let Some(signum) = exit_request(pending, hung_up) else {
                requested_since = None;
                continue;
            };
            let since = *requested_since.get_or_insert_with(Instant::now);
            if since.elapsed() >= EXIT_GRACE && GUARD_LIVE.load(Ordering::SeqCst) {
                force_exit(signum);
            }
        }
    }

    /// Ends the process for `signum` from the watcher thread: the UI thread had
    /// its chance and may be stuck in a terminal read.
    fn force_exit(signum: libc::c_int) -> ! {
        let pager = PAGER_PID.load(Ordering::SeqCst);
        if pager > 0 {
            unsafe {
                libc::kill(pager, signum);
            }
        }
        if TERMINAL_RESTORE_ARMED.swap(false, Ordering::SeqCst) {
            // The UI thread may hold the stdout lock in a write that never
            // finishes, so the restore runs on its own thread with a deadline.
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let restore = std::thread::Builder::new()
                .name("hpc-watch-restore".to_string())
                .spawn(move || {
                    super::restore_terminal_best_effort();
                    let _ = done_tx.send(());
                });
            if restore.is_ok() {
                let _ = done_rx.recv_timeout(EXIT_RESTORE_DEADLINE);
            }
        }
        let status = exit_status_for_signal(signum).unwrap_or(128 + libc::SIGHUP);
        unsafe { libc::_exit(status) }
    }
}

/// Non-Unix / test builds have no signal restore; `Drop` and the panic hook
/// remain the only restore paths.
#[cfg(not(all(unix, not(test))))]
mod signal_restore {
    pub(super) fn install() {}
    pub(super) fn remove() {}
    #[allow(dead_code)]
    pub(super) fn clear_pending_interrupt() {}
    #[allow(dead_code)]
    pub(super) fn set_pager_pid(_pid: u32) {}
    #[allow(dead_code)]
    pub(super) fn record_terminal_lost() {}
}

/// Checks the terminal with `poll(2)` before crossterm reads it. crossterm's
/// Unix input reader loops on `read()` without leaving when the terminal
/// returns end-of-file, which a closed terminal does at once, so control is
/// handed to crossterm only when input is really waiting.
#[cfg(unix)]
mod terminal_liveness {
    use std::os::fd::RawFd;
    use std::sync::OnceLock;
    use std::time::Duration;

    /// What `poll(2)` says about the terminal's input side.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) enum TerminalInput {
        /// Nothing arrived within the timeout (or a signal interrupted the
        /// wait, so the caller looks at its flags again).
        Idle,
        /// Input bytes are waiting.
        Ready,
        /// The terminal hung up, is no longer open, or reads end-of-file.
        Lost,
    }

    /// The descriptor crossterm reads input from: standard input when it is a
    /// terminal, else `/dev/tty`. Resolved once, because a terminal that hangs
    /// up may stop answering `isatty`, and the hangup must still be seen.
    pub(super) fn terminal_input_fd() -> Option<RawFd> {
        static FD: OnceLock<Option<RawFd>> = OnceLock::new();
        *FD.get_or_init(|| {
            if unsafe { libc::isatty(libc::STDIN_FILENO) } == 1 {
                return Some(libc::STDIN_FILENO);
            }
            let path = c"/dev/tty";
            let fd = unsafe { libc::open(path.as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
            (fd >= 0).then_some(fd)
        })
    }

    /// Waits up to `timeout` for input on `fd`.
    pub(super) fn wait_for_input(fd: RawFd, timeout: Duration) -> TerminalInput {
        let mut pollfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let timeout_ms = libc::c_int::try_from(timeout.as_millis()).unwrap_or(libc::c_int::MAX);
        let ready = unsafe { libc::poll(&mut pollfd, 1, timeout_ms) };
        if ready < 0 {
            return if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                TerminalInput::Idle
            } else {
                TerminalInput::Lost
            };
        }
        if ready == 0 {
            return TerminalInput::Idle;
        }
        if pollfd.revents & (libc::POLLHUP | libc::POLLNVAL | libc::POLLERR) != 0 {
            return TerminalInput::Lost;
        }
        if pollfd.revents & libc::POLLIN != 0 {
            // Readable with no bytes waiting is end-of-file; EIO/EBADF/ENXIO
            // from FIONREAD means the controlling terminal has gone away.
            let mut waiting: libc::c_int = 0;
            let rc = unsafe { libc::ioctl(fd, libc::FIONREAD, &mut waiting) };
            let terminal_lost = (rc == 0 && waiting == 0)
                || (rc != 0
                    && matches!(
                        std::io::Error::last_os_error().raw_os_error(),
                        Some(libc::EIO | libc::EBADF | libc::ENXIO)
                    ));
            return if terminal_lost {
                TerminalInput::Lost
            } else {
                TerminalInput::Ready
            };
        }
        TerminalInput::Idle
    }

    /// Whether the terminal hung up, without consuming input (safe from a
    /// thread other than the one reading the terminal).
    #[cfg_attr(test, allow(dead_code))]
    pub(super) fn terminal_hung_up() -> bool {
        let Some(fd) = terminal_input_fd() else {
            return false;
        };
        let mut pollfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let ready = unsafe { libc::poll(&mut pollfd, 1, 0) };
        if ready < 0 {
            return std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted;
        }
        ready > 0 && pollfd.revents & (libc::POLLHUP | libc::POLLNVAL | libc::POLLERR) != 0
    }
}

fn pending_terminal_signal() -> Option<i32> {
    #[cfg(unix)]
    {
        signal_from_mask(PENDING_TERMINAL_SIGNALS.load(Ordering::SeqCst))
    }
    #[cfg(not(unix))]
    {
        None
    }
}

fn take_pending_terminal_signal() -> Option<i32> {
    #[cfg(unix)]
    {
        signal_from_mask(PENDING_TERMINAL_SIGNALS.swap(0, Ordering::SeqCst))
    }
    #[cfg(not(unix))]
    {
        None
    }
}

#[cfg(not(test))]
fn restore_previous_panic_hook(previous_hook: SharedPanicHook) {
    // Calling `std::panic::set_hook` while unwinding panics again (aborting
    // the process with a double panic). Skip hook restoration during unwind;
    // the installed hook already forwarded to `previous_hook` and restored the
    // terminal.
    if std::thread::panicking() {
        return;
    }
    if let Ok(mut guard) = previous_hook.lock()
        && let Some(previous_hook) = guard.take()
    {
        std::panic::set_hook(previous_hook);
    }
}

#[cfg(test)]
fn restore_previous_panic_hook(_previous_hook: SharedPanicHook) {}

fn restore_terminal_best_effort() {
    // Disable raw mode BEFORE writing escape sequences to stdout so a blocked
    // stdout queue hitting the forced-exit deadline never leaves the terminal
    // stuck in raw mode.
    if let Err(err) = terminal::disable_raw_mode() {
        crate::diagnostics::warn(format!("failed to disable raw terminal mode: {err}"));
    }
    let mut stdout = io::stdout();
    // DisableMouseCapture is harmless when capture was never enabled, so it is
    // always sent here (including from the panic hook, which has no state).
    if let Err(err) = execute!(
        stdout,
        DisableMouseCapture,
        crossterm::cursor::Show,
        crossterm::terminal::LeaveAlternateScreen
    ) {
        crate::diagnostics::warn(format!(
            "failed to restore alternate-screen terminal state: {err}"
        ));
    }
    if let Err(err) = stdout.flush() {
        crate::diagnostics::warn(format!("failed to flush terminal restore output: {err}"));
    }
}

/// Turns mouse capture on or off while the alternate screen is active.
#[cfg(not(test))]
fn set_mouse_capture(enabled: bool) -> Result<()> {
    let mut stdout = io::stdout();
    if enabled {
        execute!(stdout, EnableMouseCapture).context("failed to enable mouse capture")
    } else {
        execute!(stdout, DisableMouseCapture).context("failed to disable mouse capture")
    }
}

#[cfg(test)]
fn set_mouse_capture(_enabled: bool) -> Result<()> {
    Ok(())
}

/// Splits `$PAGER` into a program and its arguments, defaulting to
/// `less -R +G` so colored logs render and the pager opens at the newest line.
fn pager_command(pager_env: Option<&str>) -> (String, Vec<String>) {
    let mut words = pager_env
        .map(str::split_whitespace)
        .into_iter()
        .flatten()
        .map(str::to_string);
    match words.next() {
        Some(program) => (program, words.collect()),
        None => ("less".to_string(), vec!["-R".to_string(), "+G".to_string()]),
    }
}

/// How a pager session ended, once the watch UI owns the terminal again.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PagerOutcome {
    /// The pager ran and exited successfully.
    Closed,
    /// The pager could not start or exited unsuccessfully. The watch UI is
    /// intact, so this is only a footer notice.
    CommandFailed(String),
}

/// Hands the terminal to a foreground pager and takes it back.
///
/// `leave` (leave the alternate screen, disable raw mode) must succeed before
/// the pager runs. Afterwards `enable_raw` and `enter_screen` are both
/// attempted even when the other fails, so neither half of the watch UI's
/// terminal mode is skipped, and the first error is returned. Any terminal
/// error is fatal to the watch loop, so [`TerminalGuard`] restores the cooked
/// screen instead of the loop drawing frames onto it; a failing pager command
/// is only a [`PagerOutcome::CommandFailed`] notice.
#[cfg(test)]
fn hand_terminal_to_pager(
    leave: impl FnOnce() -> Result<()>,
    run_pager: impl FnOnce() -> PagerOutcome,
    enable_raw: impl FnOnce() -> Result<()>,
    enter_screen: impl FnOnce() -> Result<()>,
) -> Result<PagerOutcome> {
    hand_terminal_to_pager_with_signal_check(leave, run_pager, || None, enable_raw, enter_screen)
}

/// Hands the terminal to a foreground pager and takes it back, skipping
/// re-entering raw mode and the alternate screen if a terminal exit signal
/// arrived while the pager ran.
fn hand_terminal_to_pager_with_signal_check(
    leave: impl FnOnce() -> Result<()>,
    run_pager: impl FnOnce() -> PagerOutcome,
    pending_signal: impl FnOnce() -> Option<i32>,
    enable_raw: impl FnOnce() -> Result<()>,
    enter_screen: impl FnOnce() -> Result<()>,
) -> Result<PagerOutcome> {
    leave()?;
    let outcome = run_pager();
    if let Some(signum) = pending_signal() {
        return Err(anyhow::Error::new(WatchTerminatedBySignal { signum }));
    }
    let raw = enable_raw();
    let screen = enter_screen();
    raw.and(screen)?;
    Ok(outcome)
}

/// Shows `path` in the user's pager (`$PAGER`, default `less -R +G`) with the
/// watch UI suspended. See [`hand_terminal_to_pager_with_signal_check`] for
/// error handling.
#[cfg(not(test))]
fn open_log_in_pager(path: &Path, mouse: bool) -> Result<PagerOutcome> {
    let (program, args) = pager_command(std::env::var("PAGER").ok().as_deref());
    hand_terminal_to_pager_with_signal_check(
        || {
            terminal::disable_raw_mode().context("failed to disable raw mode for the pager")?;
            execute!(
                io::stdout(),
                DisableMouseCapture,
                crossterm::cursor::Show,
                crossterm::terminal::LeaveAlternateScreen
            )
            .context("failed to leave the watch UI for the pager")
        },
        || {
            let status = std::process::Command::new(&program)
                .args(&args)
                .arg(path)
                .spawn()
                .and_then(|mut child| {
                    // The exit watcher passes SIGHUP or SIGTERM on to it.
                    signal_restore::set_pager_pid(child.id());
                    let status = child.wait();
                    signal_restore::set_pager_pid(0);
                    status
                });
            // Ctrl-C while the pager owned the terminal was aimed at the pager.
            signal_restore::clear_pending_interrupt();
            match status {
                Ok(status) if status.success() => PagerOutcome::Closed,
                Ok(status) => {
                    PagerOutcome::CommandFailed(format!("pager '{program}' exited with {status}"))
                }
                Err(err) => {
                    PagerOutcome::CommandFailed(format!("failed to run pager '{program}': {err}"))
                }
            }
        },
        pending_terminal_signal,
        || terminal::enable_raw_mode().context("failed to re-enable raw mode after the pager"),
        || {
            let mut stdout = io::stdout();
            execute!(
                stdout,
                crossterm::terminal::EnterAlternateScreen,
                crossterm::cursor::Hide
            )
            .context("failed to re-enter the watch UI after the pager")?;
            if mouse {
                execute!(stdout, EnableMouseCapture)
                    .context("failed to re-enable mouse capture after the pager")?;
            }
            Ok(())
        },
    )
}

#[cfg(test)]
fn open_log_in_pager(path: &Path, _mouse: bool) -> Result<PagerOutcome> {
    tests::record_pager_request(path)
}

// ---------------------------------------------------------------------------
// Log ingestion: sanitizer, incremental tail, ring buffers
// ---------------------------------------------------------------------------

/// Makes one raw log line safe and readable inside the TUI.
///
/// - Carriage returns overwrite: the newest `\r` segment that still shows
///   visible text is kept, so `tqdm`/PyTorch progress bars show their latest
///   state, and a trailing erase (`\r\x1b[K` from Rich) or blank padding (a
///   `tqdm` clear) does not hide the line it cleared.
/// - Tabs expand to four spaces.
/// - SGR color sequences (`ESC [ <digits;> m`) are kept; every other escape
///   (cursor movement, screen clears, OSC 52 clipboard writes, DCS, ...) and
///   all other C0/C1 control characters are removed.
/// - Lines longer than [`MAX_LOG_LINE_CHARS`] visible characters are cut and
///   marked with `…`.
pub(crate) fn sanitize_log_line(raw: &str) -> String {
    let mut blank = None;
    for part in raw.rsplit('\r').filter(|part| !part.is_empty()) {
        let segment = sanitize_log_segment(part);
        if has_visible_text(&segment) {
            return segment;
        }
        blank.get_or_insert(segment);
    }
    blank.unwrap_or_default()
}

/// Whether an already-sanitized segment shows anything besides color codes
/// and whitespace.
fn has_visible_text(sanitized: &str) -> bool {
    !strip_ansi(sanitized).trim().is_empty()
}

/// Returns `true` for any of the 12 Unicode `Bidi_Control` characters
/// (`LRE`, `RLE`, `PDF`, `LRO`, `RLO`, `LRI`, `RLI`, `FSI`, `PDI`, `LRM`,
/// `RLM`, `ALM`) that can visually reorder rendered terminal text.
fn is_bidi_control(ch: char) -> bool {
    matches!(
        ch,
        '\u{202A}'..='\u{202E}'
            | '\u{2066}'..='\u{2069}'
            | '\u{200E}'
            | '\u{200F}'
            | '\u{061C}'
    )
}

/// Sanitizes untrusted plain-text metadata (job/service names, Slurm states
/// and reasons, file paths, findings, coverage reasons, banners) before
/// interpolating it into a TUI row.
///
/// Strips ALL ANSI/ESC sequences (CSI, OSC, DCS, SOS, PM, APC, nF, 2-byte),
/// replaces `\r`/`\n`/`\t` with single spaces, drops all other C0/C1 control
/// characters, and drops all 12 Unicode `Bidi_Control` characters.
fn sanitize_plain_text(s: &str) -> Cow<'_, str> {
    if !s
        .chars()
        .any(|ch| ch == '\x1b' || ch.is_control() || is_bidi_control(ch))
    {
        return Cow::Borrowed(s);
    }
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            consume_escape(&mut chars, None);
            continue;
        }
        match ch {
            '\r' | '\n' | '\t' => out.push(' '),
            ch if ch.is_control() || is_bidi_control(ch) => {}
            ch => out.push(ch),
        }
    }
    Cow::Owned(out)
}

/// Sanitizes one carriage-return segment (see [`sanitize_log_line`]).
fn sanitize_log_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len().min(MAX_LOG_LINE_CHARS + 16));
    let mut visible = 0usize;
    let mut chars = segment.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            consume_escape(&mut chars, Some(&mut out));
            continue;
        }
        if (ch != '\t' && ch.is_control()) || is_bidi_control(ch) {
            continue;
        }
        // Only visible characters count toward the cap, so a trailing color
        // reset after exactly the limit does not mark the line as cut.
        if visible >= MAX_LOG_LINE_CHARS {
            out.push('\u{2026}');
            break;
        }
        if ch == '\t' {
            out.push_str("    ");
            visible += 4;
        } else {
            out.push(ch);
            visible += 1;
        }
    }
    out
}

/// Consumes one escape sequence after `ESC`, appending it to `sgr_out` only
/// when `sgr_out` is `Some` and the sequence is a plain SGR color sequence.
fn consume_escape(
    chars: &mut std::iter::Peekable<std::str::Chars<'_>>,
    sgr_out: Option<&mut String>,
) {
    match chars.peek().copied() {
        Some('[') => {
            chars.next();
            let mut params = String::new();
            let mut intermediates = false;
            let mut final_byte = None;
            for ch in chars.by_ref() {
                match ch {
                    '\u{30}'..='\u{3f}' if !intermediates => params.push(ch),
                    '\u{20}'..='\u{2f}' => intermediates = true,
                    '\u{40}'..='\u{7e}' => {
                        final_byte = Some(ch);
                        break;
                    }
                    // Malformed: abandon the sequence without consuming more.
                    _ => break,
                }
            }
            let is_sgr = final_byte == Some('m')
                && !intermediates
                && params
                    .chars()
                    .all(|ch| ch.is_ascii_digit() || ch == ';' || ch == ':');
            if is_sgr && let Some(out) = sgr_out {
                out.push_str("\x1b[");
                out.push_str(&params);
                out.push('m');
            }
        }
        // OSC: terminated by BEL, C1 ST, or 7-bit ST (ESC \).
        Some(']') => {
            chars.next();
            while let Some(ch) = chars.next() {
                if ch == '\u{7}' || ch == '\u{9c}' {
                    break;
                }
                if ch == '\u{1b}' {
                    if chars.peek() == Some(&'\\') {
                        chars.next();
                    }
                    break;
                }
            }
        }
        // DCS, SOS, PM, APC: string controls terminated by ST (or BEL).
        Some('P' | 'X' | '^' | '_') => {
            chars.next();
            while let Some(ch) = chars.next() {
                if ch == '\u{7}' || ch == '\u{9c}' {
                    break;
                }
                if ch == '\u{1b}' {
                    if chars.peek() == Some(&'\\') {
                        chars.next();
                    }
                    break;
                }
            }
        }
        // nF escapes (charset designation such as `ESC ( B`): intermediates
        // followed by one final byte.
        Some('\u{20}'..='\u{2f}') => {
            while chars
                .peek()
                .is_some_and(|ch| ('\u{20}'..='\u{2f}').contains(ch))
            {
                chars.next();
            }
            if chars
                .peek()
                .is_some_and(|ch| ('\u{30}'..='\u{7e}').contains(ch))
            {
                chars.next();
            }
        }
        // Two-byte escapes such as `ESC 7`, `ESC c`, `ESC =`.
        Some('\u{30}'..='\u{7e}') => {
            chars.next();
        }
        _ => {}
    }
}

/// Removes every CSI/OSC escape from an already-sanitized line.
fn strip_ansi(value: &str) -> Cow<'_, str> {
    if !value.contains('\x1b') {
        return Cow::Borrowed(value);
    }
    let bytes = value.as_bytes();
    let mut out = String::with_capacity(value.len());
    let mut index = 0;
    while index < value.len() {
        if let Some(len) = ansi_escape_len(bytes, index) {
            index += len;
            continue;
        }
        if bytes[index] == b'\x1b' {
            // An escape form not recognized above: drop the ESC itself.
            index += 1;
            continue;
        }
        let run_end = value[index..]
            .find('\x1b')
            .map_or(value.len(), |offset| index + offset);
        out.push_str(&value[index..run_end]);
        index = run_end;
    }
    Cow::Owned(out)
}

/// Keeps only what the pending bytes of an unterminated line still need, so a
/// progress bar updated thousands of times without a newline stays small: the
/// live segment after the final `\r` and, while that segment shows nothing (a
/// bare `\r`, or an erase such as `\r\x1b[K`), the newest earlier segment with
/// visible text, which [`sanitize_log_line`] then displays.
fn compact_pending(pending: &mut Vec<u8>) {
    let Some(last_cr) = pending.iter().rposition(|byte| *byte == b'\r') else {
        return;
    };
    let live = last_cr + 1;
    if segment_bytes_visible(&pending[live..]) {
        pending.drain(..live);
        return;
    }
    let mut end = last_cr;
    let visible = loop {
        let start = pending[..end]
            .iter()
            .rposition(|byte| *byte == b'\r')
            .map_or(0, |index| index + 1);
        if segment_bytes_visible(&pending[start..end]) {
            break Some(start..end);
        }
        if start == 0 {
            break None;
        }
        end = start - 1;
    };
    let mut compacted = Vec::new();
    if let Some(range) = visible {
        compacted.extend_from_slice(&pending[range]);
        compacted.push(b'\r');
    }
    compacted.extend_from_slice(&pending[live..]);
    *pending = compacted;
}

fn segment_bytes_visible(segment: &[u8]) -> bool {
    has_visible_text(&sanitize_log_segment(&String::from_utf8_lossy(segment)))
}

/// Output of one incremental read of a log file.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct TailRead {
    /// Newly completed, sanitized lines.
    lines: Vec<String>,
    /// Sanitized preview of the unterminated tail, if any.
    partial: Option<String>,
}

/// Incremental reader for one append-only log file.
#[derive(Debug, Clone)]
struct LogTail {
    path: PathBuf,
    offset: u64,
    pending: Vec<u8>,
}

impl LogTail {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            offset: 0,
            pending: Vec::new(),
        }
    }

    /// Reads bytes appended since the last poll. Truncation or rotation
    /// restarts from the beginning; a missing file is not an error.
    fn poll(&mut self) -> Result<TailRead> {
        if self.path.as_os_str().is_empty() {
            return Ok(TailRead::default());
        }
        match std::fs::metadata(&self.path) {
            Ok(meta) if meta.is_file() => {}
            Ok(_) => {
                // Never open FIFOs, sockets, device nodes, or directories on the UI thread.
                self.offset = 0;
                self.pending.clear();
                return Ok(TailRead::default());
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                self.offset = 0;
                self.pending.clear();
                return Ok(TailRead::default());
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to read metadata for {}", self.path.display())
                });
            }
        }
        let mut file = match File::open(&self.path) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                self.offset = 0;
                self.pending.clear();
                return Ok(TailRead::default());
            }
            Err(err) => {
                return Err(err).with_context(|| format!("failed to open {}", self.path.display()));
            }
        };
        let len = file
            .metadata()
            .with_context(|| format!("failed to read metadata for {}", self.path.display()))?
            .len();
        if len < self.offset {
            self.offset = 0;
            self.pending.clear();
        }
        if len > self.offset {
            let to_read = (len - self.offset).min(MAX_LOG_READ_BYTES);
            file.seek(SeekFrom::Start(self.offset))
                .with_context(|| format!("failed to seek {}", self.path.display()))?;
            let mut chunk = Vec::with_capacity(to_read as usize);
            file.take(to_read)
                .read_to_end(&mut chunk)
                .with_context(|| format!("failed to read {}", self.path.display()))?;
            self.offset += chunk.len() as u64;
            self.pending.extend_from_slice(&chunk);
        }
        Ok(self.drain_pending())
    }

    fn drain_pending(&mut self) -> TailRead {
        let mut lines = Vec::new();
        if let Some(last_newline) = self.pending.iter().rposition(|byte| *byte == b'\n') {
            let complete: Vec<u8> = self.pending.drain(..=last_newline).collect();
            for raw in complete[..complete.len() - 1].split(|byte| *byte == b'\n') {
                lines.push(sanitize_log_line(&String::from_utf8_lossy(raw)));
            }
        }
        if self.pending.len() > MAX_PENDING_LOG_BYTES {
            lines.push(sanitize_log_line(&String::from_utf8_lossy(&self.pending)));
            self.pending.clear();
        }
        compact_pending(&mut self.pending);
        let partial = (!self.pending.is_empty())
            .then(|| sanitize_log_line(&String::from_utf8_lossy(&self.pending)))
            .filter(|line| !line.is_empty());
        TailRead { lines, partial }
    }
}

/// Seeds a view with the last `max_lines` complete lines of `path`, reading at
/// most [`MAX_SEED_BYTES`] from its end.
///
/// The returned tail sits at EOF with any unterminated final line already
/// pending (compacted and bounded), so a live progress bar keeps updating in
/// place instead of being frozen in the seed, and tailing never re-reads the
/// file from the start, even when it contains no newline at all. When the
/// byte bound skipped older content the requested lines would have covered,
/// the first seeded line says so.
fn seed_log_tail(path: &Path, max_lines: usize) -> Result<(Vec<String>, LogTail)> {
    let mut tail = LogTail::new(path.to_path_buf());
    if path.as_os_str().is_empty() {
        return Ok((Vec::new(), tail));
    }
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => {}
        Ok(_) => return Ok((Vec::new(), tail)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok((Vec::new(), tail)),
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to read metadata for {}", path.display()));
        }
    }
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok((Vec::new(), tail)),
        Err(err) => return Err(err).with_context(|| format!("failed to open {}", path.display())),
    };
    let len = file
        .metadata()
        .with_context(|| format!("failed to read metadata for {}", path.display()))?
        .len();
    if len == 0 {
        return Ok((Vec::new(), tail));
    }
    const CHUNK: u64 = 16 * 1024;
    let floor = len.saturating_sub(MAX_SEED_BYTES);
    let mut position = len;
    let mut newlines = 0usize;
    let mut chunks = Vec::new();
    while position > floor && newlines <= max_lines {
        let read_len = (position - floor).min(CHUNK);
        position -= read_len;
        let mut chunk = vec![0u8; read_len as usize];
        file.seek(SeekFrom::Start(position))
            .with_context(|| format!("failed to seek {}", path.display()))?;
        file.read_exact(&mut chunk)
            .with_context(|| format!("failed to read {}", path.display()))?;
        newlines += chunk.iter().filter(|byte| **byte == b'\n').count();
        chunks.push(chunk);
    }
    let mut bytes = Vec::with_capacity((len - position) as usize);
    for chunk in chunks.iter().rev() {
        bytes.extend_from_slice(chunk);
    }
    let (mut lines, partial) = match bytes.iter().rposition(|byte| *byte == b'\n') {
        Some(index) => {
            let mut lines = bytes[..index]
                .split(|byte| *byte == b'\n')
                .map(|raw| sanitize_log_line(&String::from_utf8_lossy(raw)))
                .collect::<Vec<_>>();
            if position > 0 && !lines.is_empty() {
                // The first segment may start mid-line.
                lines.remove(0);
            }
            (lines, &bytes[index + 1..])
        }
        None => (Vec::new(), &bytes[..]),
    };
    if lines.len() > max_lines {
        lines.drain(..lines.len() - max_lines);
    }
    // Stopping at the byte bound before finding enough newlines means older
    // content (possibly the start of the pending line) was never read.
    if position > 0 && newlines <= max_lines && max_lines > 0 {
        lines.insert(
            0,
            format!(
                "\u{2026} older output not shown: seeded from the last {} KiB of this log",
                MAX_SEED_BYTES / 1024
            ),
        );
    }
    tail.offset = len;
    tail.pending = bounded_pending(partial);
    Ok((lines, tail))
}

/// Reads the newest `max_lines` lines of `path` from its end, including an
/// unterminated final line, within the same byte bound as [`seed_log_tail`].
/// Returns `None` when the file cannot be read.
fn read_log_suffix(path: &Path, max_lines: usize) -> Option<Vec<String>> {
    let (mut lines, mut tail) = seed_log_tail(path, max_lines).ok()?;
    let rest = tail.drain_pending();
    lines.extend(rest.lines);
    lines.extend(rest.partial);
    let start = lines.len().saturating_sub(max_lines);
    Some(lines.split_off(start))
}

/// Compacts an unterminated line for [`LogTail::pending`] and keeps at most
/// its newest [`MAX_PENDING_LOG_BYTES`], cut at a UTF-8 character boundary.
fn bounded_pending(partial: &[u8]) -> Vec<u8> {
    let mut pending = partial.to_vec();
    compact_pending(&mut pending);
    if pending.len() > MAX_PENDING_LOG_BYTES {
        let mut start = pending.len() - MAX_PENDING_LOG_BYTES;
        while start < pending.len() && pending[start] & 0xC0 == 0x80 {
            start += 1;
        }
        pending.drain(..start);
    }
    pending
}

/// Fixed-capacity line buffer. Lines are appended to a `Vec` and the front is
/// trimmed in amortized batches, so the visible window is always a contiguous
/// slice of exactly the newest `capacity` lines.
#[derive(Debug, Clone)]
struct LogRing {
    lines: Vec<String>,
    capacity: usize,
}

impl LogRing {
    fn new(capacity: usize) -> Self {
        Self {
            lines: Vec::new(),
            capacity: capacity.max(1),
        }
    }

    /// Appends a line and returns how many old lines left the visible window.
    fn push(&mut self, line: String) -> usize {
        let before = self.len();
        self.lines.push(line);
        let slack = self.capacity / 4 + 1;
        if self.lines.len() > self.capacity + slack {
            let excess = self.lines.len() - self.capacity;
            self.lines.drain(..excess);
        }
        (before + 1).saturating_sub(self.len())
    }

    fn lines(&self) -> &[String] {
        let excess = self.lines.len().saturating_sub(self.capacity);
        &self.lines[excess..]
    }

    fn len(&self) -> usize {
        self.lines.len().min(self.capacity)
    }
}

/// What one tail tick changed in a log view.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct TailUpdate {
    new_lines: usize,
    evicted: usize,
    partials_before: usize,
    partials_after: usize,
    partial_changed: bool,
    error: Option<String>,
}

impl TailUpdate {
    fn changed(&self) -> bool {
        self.new_lines > 0 || self.partial_changed || self.partials_before != self.partials_after
    }
}

/// Live log view for the selected service.
#[derive(Debug, Clone)]
struct ServiceLog {
    service_name: String,
    path: PathBuf,
    tail: LogTail,
    ring: LogRing,
    partial: Option<String>,
}

impl ServiceLog {
    fn seed(row: Option<&PsServiceRow>, seed_lines: usize) -> Self {
        let capacity = seed_lines.max(DEFAULT_LOG_RING_CAPACITY);
        let (service_name, path) = match row {
            Some(row) => (row.service_name.clone(), row.path.clone()),
            None => (String::new(), PathBuf::new()),
        };
        let (lines, tail) = seed_log_tail(&path, seed_lines)
            .unwrap_or_else(|_| (Vec::new(), LogTail::new(path.clone())));
        let mut ring = LogRing::new(capacity);
        for line in lines {
            ring.push(line);
        }
        let mut log = Self {
            service_name,
            path,
            tail,
            ring,
            partial: None,
        };
        // Pick up an unterminated tail immediately.
        let _ = log.poll();
        log
    }

    /// Re-seeds when the selected service or its log path changed; returns
    /// whether it did.
    fn reseed_if_needed(&mut self, row: Option<&PsServiceRow>, seed_lines: usize) -> bool {
        let matches = match row {
            Some(row) => self.service_name == row.service_name && self.path == row.path,
            None => self.service_name.is_empty(),
        };
        if !matches {
            *self = Self::seed(row, seed_lines);
        }
        !matches
    }

    fn poll(&mut self) -> TailUpdate {
        let partials_before = usize::from(self.partial.is_some());
        match self.tail.poll() {
            Ok(read) => {
                let mut update = TailUpdate {
                    partials_before,
                    ..TailUpdate::default()
                };
                for line in read.lines {
                    update.evicted += self.ring.push(line);
                    update.new_lines += 1;
                }
                update.partial_changed = self.partial != read.partial;
                self.partial = read.partial;
                update.partials_after = usize::from(self.partial.is_some());
                update
            }
            Err(err) => TailUpdate {
                partials_before,
                partials_after: partials_before,
                error: Some(format!("{err:#}")),
                ..TailUpdate::default()
            },
        }
    }

    /// The newest `count` lines, including the live partial line.
    fn last_lines(&self, count: usize) -> Vec<String> {
        let mut lines = self.ring.lines().to_vec();
        if let Some(partial) = &self.partial {
            lines.push(partial.clone());
        }
        let start = lines.len().saturating_sub(count);
        lines.split_off(start)
    }
}

/// One source feeding the merged all-services view.
#[derive(Debug, Clone)]
struct AllLogSource {
    name: String,
    tail: LogTail,
    partial: Option<String>,
}

/// Merged, arrival-ordered log view across every tracked service. Built only
/// while the `All` view is open. Historical seed lines are grouped per
/// service; everything tailed afterwards is interleaved in arrival order.
#[derive(Debug, Clone)]
struct AllLogs {
    sources: Vec<AllLogSource>,
    paths: Vec<PathBuf>,
    ring: LogRing,
    partials: Vec<String>,
    prefix_width: usize,
}

impl AllLogs {
    fn build(services: &[PsServiceRow], seed_lines: usize, style: &StyleContext) -> Self {
        let prefix_width = services
            .iter()
            .map(|service| UnicodeWidthStr::width(service.service_name.as_str()))
            .max()
            .unwrap_or(0)
            .min(16);
        let mut ring = LogRing::new(seed_lines.max(DEFAULT_LOG_RING_CAPACITY));
        let mut sources = Vec::with_capacity(services.len());
        for service in services {
            let (lines, tail) = seed_log_tail(&service.path, seed_lines)
                .unwrap_or_else(|_| (Vec::new(), LogTail::new(service.path.clone())));
            for line in lines {
                ring.push(prefixed_log_line(
                    style,
                    &service.service_name,
                    prefix_width,
                    &line,
                ));
            }
            sources.push(AllLogSource {
                name: service.service_name.clone(),
                tail,
                partial: None,
            });
        }
        let mut all = Self {
            sources,
            paths: services
                .iter()
                .map(|service| service.path.clone())
                .collect(),
            ring,
            partials: Vec::new(),
            prefix_width,
        };
        let _ = all.poll(style);
        all
    }

    /// Whether this merged view still matches the tracked services.
    fn tracks(&self, services: &[PsServiceRow]) -> bool {
        self.sources.len() == services.len()
            && self.sources.iter().zip(&self.paths).zip(services).all(
                |((source, path), service)| {
                    source.name == service.service_name && *path == service.path
                },
            )
    }

    /// Visible cells taken by the `[service]` prefix on every merged line.
    fn prefix_cells(&self) -> usize {
        self.prefix_width + 3
    }

    fn poll(&mut self, style: &StyleContext) -> TailUpdate {
        let mut update = TailUpdate {
            partials_before: self.partials.len(),
            ..TailUpdate::default()
        };
        for source in &mut self.sources {
            match source.tail.poll() {
                Ok(read) => {
                    for line in read.lines {
                        update.evicted += self.ring.push(prefixed_log_line(
                            style,
                            &source.name,
                            self.prefix_width,
                            &line,
                        ));
                        update.new_lines += 1;
                    }
                    source.partial = read.partial;
                }
                Err(err) => {
                    if update.error.is_none() {
                        update.error = Some(format!("{}: {err:#}", source.name));
                    }
                }
            }
        }
        let partials = self
            .sources
            .iter()
            .filter_map(|source| {
                source.partial.as_deref().map(|partial| {
                    prefixed_log_line(style, &source.name, self.prefix_width, partial)
                })
            })
            .collect::<Vec<_>>();
        update.partial_changed = partials != self.partials;
        self.partials = partials;
        update.partials_after = self.partials.len();
        update
    }
}

fn prefixed_log_line(style: &StyleContext, service: &str, width: usize, line: &str) -> String {
    let service = sanitize_plain_text(service);
    format!(
        "{} {line}",
        pad_line(&style.service_log_prefix(&service), width + 2)
    )
}

// ---------------------------------------------------------------------------
// Telemetry
// ---------------------------------------------------------------------------

/// One-shot terminal telemetry summary computed once when a job finishes
/// (or when inspecting an offline archive), avoiding per-tick JSONL re-parsing.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct WatchTerminalSummary {
    pub(crate) duration_seconds: Option<u64>,
    pub(crate) gpu_energy_wh: Option<f64>,
    pub(crate) gpu_idle_seconds: Option<u64>,
    /// Share of the run the sampler observed, in percent.
    pub(crate) uptime_pct: Option<f64>,
    /// Seconds of the run with no telemetry.
    pub(crate) gap_seconds: Option<u64>,
    pub(crate) supports_allocation_conclusions: Option<bool>,
    /// Allocation evidence class for `gpu_energy_wh` (populated from `allocation_totals_evidence`).
    pub(crate) energy_evidence: Option<AllocationEvidence>,
    /// Allocation evidence class for `gpu_idle_seconds` (populated from `allocation_totals_evidence`).
    pub(crate) idle_evidence: Option<AllocationEvidence>,
}

/// Utilization of one GPU in a telemetry history bucket.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TickDevice {
    /// Node the device sits on.
    pub(crate) node: String,
    /// Identity of the device on its node: its index, else its UUID, else
    /// its position in the tick. Never shown to a person; see `name`.
    pub(crate) device: String,
    /// Name shown to a person, such as `GPU 2`.
    pub(crate) name: String,
    /// Index of the device as a number, which orders a list of devices.
    pub(crate) index: Option<u64>,
    /// Utilization in percent.
    pub(crate) util_pct: f64,
}

/// Highest single-tick readings of a merged history bucket, so a whole-run
/// peak stays exact after ticks are merged into bucket means.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct TickPeaks {
    /// Highest fleet-mean GPU utilization of one tick, in percent.
    pub(crate) gpu_util_pct: Option<f64>,
    /// Highest fleet VRAM use of one tick, in percent of capacity.
    pub(crate) vram_pct: Option<f64>,
    /// Highest fleet power draw of one tick, in watts.
    pub(crate) power_w: Option<f64>,
    /// Highest mean host CPU utilization of one tick, in percent.
    pub(crate) cpu_util_pct: Option<f64>,
}

/// One telemetry history bucket: a sampler tick, or several merged ticks
/// once the run outgrows [`TELEMETRY_RING_CAPACITY`].
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct TelemetryTickSample {
    /// Unix time of the (first) sampler tick in this bucket, when known.
    pub(crate) at: Option<u64>,
    pub(crate) gpu_util_pct: Option<f64>,
    pub(crate) vram_pct: Option<f64>,
    pub(crate) vram_used_mib: Option<f64>,
    pub(crate) vram_total_mib: Option<f64>,
    pub(crate) power_w: Option<f64>,
    pub(crate) power_limit_w: Option<f64>,
    pub(crate) cpu_util_pct: Option<f64>,
    /// Nodes that reported in this bucket (0 when unknown).
    pub(crate) nodes_reporting: usize,
    /// Nodes expected to report (0 when unknown).
    pub(crate) nodes_expected: usize,
    pub(crate) degraded_or_missing: bool,
    /// Per-device GPU utilization.
    pub(crate) devices: Vec<TickDevice>,
    /// Host CPU utilization per node, in percent.
    pub(crate) cpu_nodes: Vec<(String, f64)>,
    /// Unix time of the newest tick merged into this bucket (`None` for a
    /// raw tick, whose only time is `at`).
    pub(crate) last_at: Option<u64>,
    /// Sampler ticks merged into this bucket; 0 means a single raw tick.
    pub(crate) ticks: u32,
    /// How many of those ticks recorded nothing, so compaction never hides
    /// a gap inside a bucket that also holds readings.
    pub(crate) gap_ticks: u32,
    /// Highest single-tick readings merged into this bucket; `None` for a
    /// raw tick, whose readings are its peaks.
    pub(crate) peaks: Option<TickPeaks>,
    /// Per-node GPU summary of the newest raw tick of a sampler poll, for
    /// the live header and per-node rows; empty on every other sample and on
    /// merged buckets.
    pub(crate) gpu_nodes: Vec<GpuNodeSummary>,
}

impl TelemetryTickSample {
    /// True when the bucket carries no usable reading at all.
    fn is_gap(&self) -> bool {
        self.gpu_util_pct.is_none()
            && self.cpu_util_pct.is_none()
            && self.vram_pct.is_none()
            && self.power_w.is_none()
    }

    /// True when some nodes or ticks were missing, or the collector flagged
    /// the bucket.
    fn is_partial(&self) -> bool {
        self.degraded_or_missing
            || (self.nodes_expected > 0 && self.nodes_reporting < self.nodes_expected)
            || (self.gap_tick_count() > 0 && !self.is_gap())
    }

    /// True when the bucket holds a GPU reading (utilization, memory, or
    /// power).
    fn has_gpu_reading(&self) -> bool {
        self.gpu_util_pct.is_some() || self.vram_pct.is_some() || self.power_w.is_some()
    }

    /// True when the primary collector recorded nothing in this bucket: the
    /// GPU collector when `gpu_primary`, else every collector. A CPU reading
    /// alone does not make a GPU job's tick observed, matching the shared
    /// run telemetry derivation, which measures uptime on GPU samples and
    /// falls back to CPU samples only when a run has no GPU samples.
    fn primary_missing(&self, gpu_primary: bool) -> bool {
        if gpu_primary {
            !self.has_gpu_reading()
        } else {
            self.is_gap()
        }
    }

    fn tick_count(&self) -> u32 {
        self.ticks.max(1)
    }

    /// Highest single-tick readings of this bucket.
    fn peaks(&self) -> TickPeaks {
        self.peaks.unwrap_or(TickPeaks {
            gpu_util_pct: self.gpu_util_pct,
            vram_pct: self.vram_pct,
            power_w: self.power_w,
            cpu_util_pct: self.cpu_util_pct,
        })
    }

    fn newest_at(&self) -> Option<u64> {
        self.last_at.or(self.at)
    }

    /// Weight of this bucket's readings when merged: its observed ticks.
    fn weight(&self) -> f64 {
        f64::from(
            self.tick_count()
                .saturating_sub(self.gap_tick_count())
                .max(1),
        )
    }

    fn gap_tick_count(&self) -> u32 {
        if self.ticks == 0 {
            u32::from(self.is_gap())
        } else {
            self.gap_ticks
        }
    }
}

/// Weighted mean of two optional readings, or whichever is present.
fn merge_weighted(
    left: Option<f64>,
    left_weight: f64,
    right: Option<f64>,
    right_weight: f64,
) -> Option<f64> {
    match (left, right) {
        (Some(left), Some(right)) => {
            Some((left * left_weight + right * right_weight) / (left_weight + right_weight))
        }
        (value, None) | (None, value) => value,
    }
}

/// Merges two consecutive buckets into one covering both; readings are
/// weighted by how many ticks observed them.
fn merge_tick_samples(
    left: &TelemetryTickSample,
    right: &TelemetryTickSample,
) -> TelemetryTickSample {
    let (lw, rw) = (left.weight(), right.weight());
    let mut devices = left.devices.clone();
    for device in &right.devices {
        if let Some(existing) = devices
            .iter_mut()
            .find(|d| d.node == device.node && d.device == device.device)
        {
            existing.util_pct = (existing.util_pct * lw + device.util_pct * rw) / (lw + rw);
        } else if devices.len() < MAX_TICK_DEVICES {
            devices.push(device.clone());
        }
    }
    let mut cpu_nodes = left.cpu_nodes.clone();
    for (node, value) in &right.cpu_nodes {
        match cpu_nodes.iter_mut().find(|(name, _)| name == node) {
            Some((_, existing)) => *existing = (*existing * lw + value * rw) / (lw + rw),
            None => cpu_nodes.push((node.clone(), *value)),
        }
    }
    let mean = |l: Option<f64>, r: Option<f64>| merge_weighted(l, lw, r, rw);
    let max = |l: Option<f64>, r: Option<f64>| match (l, r) {
        (Some(l), Some(r)) => Some(l.max(r)),
        (value, None) | (None, value) => value,
    };
    let (left_peaks, right_peaks) = (left.peaks(), right.peaks());
    TelemetryTickSample {
        at: left.at.or(right.at),
        gpu_util_pct: mean(left.gpu_util_pct, right.gpu_util_pct),
        vram_pct: mean(left.vram_pct, right.vram_pct),
        vram_used_mib: mean(left.vram_used_mib, right.vram_used_mib),
        vram_total_mib: mean(left.vram_total_mib, right.vram_total_mib),
        power_w: mean(left.power_w, right.power_w),
        power_limit_w: mean(left.power_limit_w, right.power_limit_w),
        cpu_util_pct: mean(left.cpu_util_pct, right.cpu_util_pct),
        nodes_reporting: left.nodes_reporting.min(right.nodes_reporting),
        nodes_expected: left.nodes_expected.max(right.nodes_expected),
        degraded_or_missing: left.degraded_or_missing || right.degraded_or_missing,
        devices,
        cpu_nodes,
        last_at: right.newest_at().or(left.newest_at()),
        ticks: left.tick_count() + right.tick_count(),
        gap_ticks: left.gap_tick_count() + right.gap_tick_count(),
        peaks: Some(TickPeaks {
            gpu_util_pct: max(left_peaks.gpu_util_pct, right_peaks.gpu_util_pct),
            vram_pct: max(left_peaks.vram_pct, right_peaks.vram_pct),
            power_w: max(left_peaks.power_w, right_peaks.power_w),
            cpu_util_pct: max(left_peaks.cpu_util_pct, right_peaks.cpu_util_pct),
        }),
        gpu_nodes: Vec::new(),
    }
}

/// Halves the history resolution by merging adjacent bucket pairs.
fn compact_telemetry_history(history: &mut Vec<TelemetryTickSample>) {
    let merged = history
        .chunks(2)
        .map(|pair| match pair {
            [left, right] => merge_tick_samples(left, right),
            [single] => single.clone(),
            _ => unreachable!("chunks(2) yields one or two buckets"),
        })
        .collect();
    *history = merged;
}

/// Appends a sampler tick with bounded memory over the whole run. A
/// re-delivered tick (same time as the newest one) is ignored or replaces a
/// raw newest bucket. After compaction, new ticks fill the newest bucket up
/// to the common bucket size, so every bucket spans the same number of ticks.
fn push_telemetry_sample(history: &mut Vec<TelemetryTickSample>, sample: TelemetryTickSample) {
    let bucket_ticks = history.first().map_or(1, TelemetryTickSample::tick_count);
    if let Some(last) = history.last_mut() {
        if sample.at.is_some() && last.newest_at() == sample.at {
            if last.tick_count() == 1 {
                *last = sample;
            }
            return;
        }
        if last.tick_count() < bucket_ticks {
            *last = merge_tick_samples(last, &sample);
            return;
        }
    }
    history.push(sample);
    while history.len() > TELEMETRY_RING_CAPACITY {
        compact_telemetry_history(history);
    }
}

/// Seconds between history buckets: the lower median of timestamp deltas,
/// else `fallback` (the sampler interval), else 1.
fn telemetry_history_interval(history: &[TelemetryTickSample], fallback: Option<u64>) -> u64 {
    let mut deltas = history
        .windows(2)
        .filter_map(|pair| match (pair[0].at, pair[1].at) {
            (Some(left), Some(right)) if right > left => Some(right - left),
            _ => None,
        })
        .collect::<Vec<_>>();
    if deltas.is_empty() {
        return fallback.unwrap_or(1).max(1);
    }
    deltas.sort_unstable();
    deltas[(deltas.len() - 1) / 2].max(1)
}

/// Seconds since the first bucket for every bucket. Buckets without a
/// timestamp sit one interval after their predecessor.
fn telemetry_history_offsets(history: &[TelemetryTickSample], interval: u64) -> Vec<f64> {
    let origin = history.iter().find_map(|sample| sample.at);
    let mut offsets = Vec::with_capacity(history.len());
    let mut previous: Option<f64> = None;
    for sample in history {
        let offset = match (sample.at, origin) {
            (Some(at), Some(origin)) => at.saturating_sub(origin) as f64,
            _ => previous.map_or(0.0, |prev| prev + interval as f64),
        };
        let offset = previous.map_or(offset, |prev| offset.max(prev));
        offsets.push(offset);
        previous = Some(offset);
    }
    offsets
}

/// Telemetry uptime of a live job's history so far.
#[derive(Debug, Clone, Copy, PartialEq)]
struct LiveUptime {
    /// Observed share of the history's span, in percent.
    percent: f64,
    /// Seconds without readings.
    missing_seconds: u64,
    /// Longest stretch without readings, in seconds.
    largest_gap_seconds: u64,
}

/// Telemetry uptime over the history, with the seconds missing and the
/// longest stretch without readings. `interval` is the bucket spacing.
/// Buckets without a reading from the primary collector (GPU when the history
/// holds any GPU reading, see [`gpu_is_primary`]), ticks without any reading
/// inside merged buckets, and pauses longer than 2× the nominal sampler
/// interval count as missing, and so does the missing nodes' share of a bucket
/// where only part of the fleet reported (uptime is node-time, as in the
/// shared derivation).
#[cfg(test)]
fn live_uptime(history: &[TelemetryTickSample], interval: u64) -> Option<LiveUptime> {
    live_uptime_for(history, interval, None, None, 0)
}

/// Telemetry uptime over `history`, incorporating optional job start time
/// (`origin`, to account for startup telemetry delays), live wall-clock time
/// (`now_if_live`, to detect active sampler stalls), and the longest per-node
/// gap tracked incrementally by [`SamplerTail`] (`max_per_node_gap_s`, which
/// captures partial-node outages and survives history compaction).
fn live_uptime_for(
    history: &[TelemetryTickSample],
    interval: u64,
    origin: Option<u64>,
    now_if_live: Option<u64>,
    max_per_node_gap_s: u64,
) -> Option<LiveUptime> {
    let first = history.first()?;
    let gpu_primary = gpu_is_primary(history);
    let offsets = telemetry_history_offsets(history, interval);
    // Seconds per sampler tick: every full bucket holds the same tick count.
    let tick = interval.max(1) as f64 / f64::from(first.tick_count());
    let stall_threshold = 2.0 * tick;
    let last_ticks = history.last().map_or(1, TelemetryTickSample::tick_count);
    let mut span = offsets.last().copied().unwrap_or(0.0) + tick * f64::from(last_ticks);
    let mut missing = 0.0;
    let mut stretch = 0.0f64;
    let mut largest = 0.0f64;

    if let (Some(origin_ts), Some(first_ts)) = (origin, first.at)
        && first_ts > origin_ts
    {
        let startup_delay = (first_ts - origin_ts) as f64;
        if startup_delay > stall_threshold {
            span += startup_delay;
            missing += startup_delay;
            stretch = startup_delay;
            largest = largest.max(startup_delay);
        }
    }

    for (index, sample) in history.iter().enumerate() {
        let unobserved = sample.primary_missing(gpu_primary);
        let gap_ticks = if unobserved {
            sample.tick_count()
        } else {
            sample.gap_tick_count()
        };
        let gap = tick * f64::from(gap_ticks);
        missing += gap;
        // Uptime is node-time: ticks where only part of the fleet reported
        // count the missing nodes' share as not observed.
        if !unobserved
            && sample.nodes_expected > 0
            && sample.nodes_reporting < sample.nodes_expected
        {
            let observed_ticks = sample.tick_count().saturating_sub(gap_ticks);
            let share = 1.0 - sample.nodes_reporting as f64 / sample.nodes_expected as f64;
            missing += tick * f64::from(observed_ticks) * share;
        }
        if unobserved {
            stretch += gap;
        } else {
            largest = largest.max(stretch).max(gap);
            stretch = 0.0;
        }
        if let Some(next) = offsets.get(index + 1) {
            let expected = tick * f64::from(sample.tick_count());
            let delta = next - offsets[index];
            // Unified > 2× nominal stall threshold: for a bucket of k ticks,
            // the gap after its last tick exceeds 2 * tick iff delta > (k + 1) * tick.
            if delta > expected + tick {
                missing += delta - expected;
                stretch += delta - expected;
            }
        }
    }

    if let (Some(now_ts), Some(last_ts)) = (
        now_if_live,
        history.last().and_then(TelemetryTickSample::newest_at),
    ) && now_ts > last_ts
    {
        let since_last = (now_ts - last_ts) as f64;
        if since_last > stall_threshold {
            let tail_gap = (since_last - tick).max(0.0);
            span += tail_gap;
            missing += tail_gap;
            stretch += tail_gap;
        }
    }

    largest = largest.max(stretch).max(max_per_node_gap_s as f64);
    let missing = missing.min(span);
    let raw_pct = if span > 0.0 {
        (100.0 * (1.0 - missing / span)).clamp(0.0, 100.0)
    } else {
        100.0
    };
    Some(LiveUptime {
        percent: format_uptime_pct_floor(raw_pct, missing),
        missing_seconds: missing.round() as u64,
        largest_gap_seconds: largest.min(span).round() as u64,
    })
}

/// True when the history holds any GPU reading, so the GPU collector is the
/// primary one for uptime and the node track (the shared run telemetry
/// derivation picks GPU samples, else CPU samples, the same way).
fn gpu_is_primary(history: &[TelemetryTickSample]) -> bool {
    history.iter().any(TelemetryTickSample::has_gpu_reading)
}

/// Structured telemetry shown in the header gauges, evidence drawer, and per-node GPU bars.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct WatchTelemetry {
    pub(crate) gpu_nodes: Vec<GpuNodeSummary>,
    /// Mean GPU utilization across valid device readings, matching the
    /// telemetry panel's denominator. Falls back to [`aggregate_gpu_nodes`]
    /// when `None` (e.g., synthetic test fixtures).
    pub(crate) fleet_gpu_util_pct: Option<f64>,
    pub(crate) cpu_util_pct: Option<f64>,
    /// Largest per-step peak resident memory reported by Slurm, in bytes.
    pub(crate) max_rss_bytes: Option<u64>,
    /// Age of the newest sampler row, when the sampler reports a timestamp.
    pub(crate) sample_age_seconds: Option<u64>,
    /// Unix time of the newest sampler row, when the sampler reports one.
    pub(crate) sampled_at: Option<u64>,
    /// Sampler interval in seconds, when the sampler reports one.
    pub(crate) interval_seconds: Option<u64>,
    /// Plain-text telemetry warnings (coverage gaps, watchdog findings).
    pub(crate) warnings: Vec<String>,
    /// Per-collector coverage summaries for the `v` evidence drawer and partial-node flags.
    pub(crate) collector_coverages: Vec<CollectorCoverageSummary>,
    /// Watchdog advisory summary line, when present.
    pub(crate) watchdog_summary: Option<String>,
    /// Expected allocation node count for multi-node coverage calculations.
    pub(crate) expected_nodes: usize,
    /// One-shot terminal run summary (populated once on terminal hold or archive replay).
    pub(crate) terminal_summary: Option<WatchTerminalSummary>,
}

impl WatchTelemetry {
    fn is_empty(&self) -> bool {
        self.gpu_nodes.is_empty()
            && self.fleet_gpu_util_pct.is_none()
            && self.cpu_util_pct.is_none()
            && self.max_rss_bytes.is_none()
            && self.warnings.is_empty()
            && self.collector_coverages.is_empty()
            && self.watchdog_summary.is_none()
            && self.terminal_summary.is_none()
    }

    /// Fleet GPU summary using the valid-reading utilization mean when known.
    fn fleet_gpu_summary(&self) -> Option<GpuNodeSummary> {
        (!self.gpu_nodes.is_empty()).then(|| {
            let mut summary = aggregate_gpu_nodes(&self.gpu_nodes);
            if let Some(util) = self.fleet_gpu_util_pct {
                summary.avg_utilization_gpu = Some(util);
            }
            summary
        })
    }

    /// True when GPU coverage is *currently* partial (missing nodes, active
    /// degradation, or batch-node/unknown multi-node scope), ignoring
    /// historical gaps that have already recovered.
    fn has_partial_gpu_coverage_now(&self) -> bool {
        self.collector_coverages.iter().any(|cov| {
            cov.collector == "gpu"
                && (cov.coverage.is_incomplete_now()
                    || cov.coverage.observed_nodes < cov.coverage.expected_nodes.max(1))
        }) || (!self.gpu_nodes.is_empty() && self.expected_nodes > self.gpu_nodes.len())
    }

    fn to_tick_sample(&self) -> TelemetryTickSample {
        let fleet = self.fleet_gpu_summary();
        let vram_pct = fleet
            .as_ref()
            .and_then(|f| match (f.memory_used_mib, f.memory_total_mib) {
                (Some(used), Some(total)) if total > 0 => {
                    Some((used as f64 * 100.0) / total as f64)
                }
                _ => None,
            });
        let degraded_or_missing = (self.gpu_nodes.is_empty() && self.cpu_util_pct.is_none())
            || self.has_partial_gpu_coverage_now();
        let (nodes_reporting, nodes_expected) = self.node_coverage().unwrap_or((0, 0));
        // A refresh carries per-node means only, never per-device readings,
        // so it adds no device to the bucket: the uneven-GPU detector must
        // never compare a node's mean against its own GPUs.
        TelemetryTickSample {
            at: self.sampled_at,
            gpu_util_pct: self
                .fleet_gpu_util_pct
                .or_else(|| fleet.as_ref().and_then(|f| f.avg_utilization_gpu)),
            vram_pct,
            vram_used_mib: fleet
                .as_ref()
                .and_then(|f| f.memory_used_mib)
                .map(|v| v as f64),
            vram_total_mib: fleet
                .as_ref()
                .and_then(|f| f.memory_total_mib)
                .map(|v| v as f64),
            power_w: fleet.as_ref().and_then(|f| f.power_draw_w),
            power_limit_w: fleet.as_ref().and_then(|f| f.power_limit_w),
            cpu_util_pct: self.cpu_util_pct,
            nodes_reporting,
            nodes_expected,
            degraded_or_missing,
            devices: Vec::new(),
            cpu_nodes: Vec::new(),
            // A raw sampler tick: gap-ness follows from the readings.
            last_at: None,
            ticks: 0,
            gap_ticks: 0,
            peaks: None,
            // A refresh is not a sampler tick; the live view never reads it.
            gpu_nodes: Vec::new(),
        }
    }

    /// `(nodes reporting, nodes expected)` from the GPU collector coverage
    /// (else any collector), falling back to the per-node GPU summaries.
    fn node_coverage(&self) -> Option<(usize, usize)> {
        let coverage = self
            .collector_coverages
            .iter()
            .find(|cov| cov.collector == "gpu")
            .or_else(|| self.collector_coverages.first());
        if let Some(cov) = coverage {
            let expected = cov.coverage.expected_nodes.max(1) as usize;
            return Some((
                (cov.coverage.observed_nodes as usize).min(expected),
                expected,
            ));
        }
        (!self.gpu_nodes.is_empty()).then(|| {
            let reporting = self.gpu_nodes.len();
            (reporting, self.expected_nodes.max(reporting))
        })
    }

    /// `(devices reporting, devices expected)`. When nodes are missing, the
    /// expected count assumes they carry as many devices as the mean
    /// reporting node, so a partial view reads `6/9` instead of `≥6`.
    fn gpu_device_counts(&self) -> (usize, usize) {
        let reporting: usize = self.gpu_nodes.iter().map(|node| node.gpu_count).sum();
        let reporting_nodes = self.gpu_nodes.len();
        let expected_nodes = self
            .node_coverage()
            .map_or(reporting_nodes, |(_, expected)| expected)
            .max(reporting_nodes);
        if reporting_nodes == 0 || expected_nodes <= reporting_nodes {
            return (reporting, reporting);
        }
        let per_node = reporting.div_ceil(reporting_nodes);
        (
            reporting,
            reporting + (expected_nodes - reporting_nodes) * per_node,
        )
    }
}

/// Facts the watch screen states about a finished or archived run, taken
/// once from the shared run-telemetry derivation ([`load_run_telemetry`]):
/// the numbers, findings, and chart series the HTML report of the same run
/// states.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FinishedRun {
    /// Telemetry uptime, largest gap, unobserved time, sampler interval, and
    /// observed nodes, as [`LoadedRunTelemetry::headline`] states them.
    pub(crate) headline: RunTelemetryHeadline,
    /// Pattern findings of the whole run, most severe first.
    pub(crate) findings: Vec<PatternFinding>,
    /// Tick spacing the pattern detectors ran with.
    pub(crate) pattern_interval_seconds: u64,
    /// Run-level GPU utilization over the observed ticks.
    pub(crate) gpu_util: Option<UtilizationSummary>,
    /// Run-level host CPU utilization over the observed ticks.
    pub(crate) cpu_util: Option<UtilizationSummary>,
    /// GPU energy total in watt-hours.
    pub(crate) energy_wh: Option<f64>,
    /// How far the energy total is supported by the recorded telemetry.
    pub(crate) energy_evidence: AllocationEvidence,
    /// Idle GPU time in GPU-seconds.
    pub(crate) idle_gpu_seconds: Option<f64>,
    /// How far the idle GPU time is supported by the recorded telemetry.
    pub(crate) idle_evidence: AllocationEvidence,
    /// Stretches in which only part of the fleet reported, oldest first.
    pub(crate) partial_stretches: Vec<PartialStretch>,
    /// Shared coverage windows from [`LoadedRunTelemetry`], driving the
    /// finished-run NODES track identically to the HTML report.
    pub(crate) coverage_windows: Vec<CoverageWindow>,
    /// Wall-clock duration of the run, when known.
    pub(crate) wall_seconds: Option<u64>,
    /// Unix time of the run's first recorded fact: the chart origin that
    /// finding windows are relative to.
    pub(crate) t0_unix: u64,
    /// Unix time of the run's last recorded fact: the chart end.
    pub(crate) t_end_unix: u64,
    /// Chart series at sampler resolution, oldest first, with the fleet sums
    /// (VRAM, power) dropped inside partial stretches.
    pub(crate) ticks: Vec<TelemetryTickSample>,
}

/// A stretch of a finished run in which only part of the fleet reported
/// ([`window_is_partial`]).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PartialStretch {
    /// Start in seconds after the run's first recorded fact.
    pub(crate) start_rel_s: f64,
    /// End in seconds after the run's first recorded fact.
    pub(crate) end_rel_s: f64,
    /// Nodes that reported (the fewest across the merged windows).
    pub(crate) observed_nodes: usize,
    /// Nodes the allocation spans.
    pub(crate) expected_nodes: usize,
}

/// Loads the finished run of `record` once: from `archive_root` in archive
/// replay, else from the job's tracked files. `None` when nothing could be
/// read.
fn load_finished_run(
    record: &SubmissionRecord,
    archive_root: Option<&Path>,
) -> Option<FinishedRun> {
    let fallback_metrics_dir = metrics_dir_for_record_bounded(record, archive_root);
    load_run_telemetry(record, archive_root).ok().map(|loaded| {
        finished_run_from_loaded_with_dir(&loaded, Some(&fallback_metrics_dir), archive_root)
    })
}

/// Builds the screen's view of a finished run from the shared derivation.
#[cfg_attr(not(test), allow(dead_code))]
fn finished_run_from_loaded(loaded: &LoadedRunTelemetry) -> FinishedRun {
    finished_run_from_loaded_with_dir(loaded, None, None)
}

/// Loads per-node CPU utilization from `cpu.jsonl` and aligns it onto each
/// finished-run tick timestamp, preserving per-node host CPU rows for CPU-only
/// finished/archived runs.
fn load_finished_cpu_nodes_by_tick(
    metrics_dir: Option<&Path>,
    archive_root: Option<&Path>,
    tick_timestamps: &[u64],
    prebucketed: bool,
    interval_seconds: u64,
) -> Vec<Vec<(String, f64)>> {
    use std::io::BufRead;
    let mut out = vec![Vec::new(); tick_timestamps.len()];
    let Some(metrics_dir) = metrics_dir else {
        return out;
    };
    if tick_timestamps.is_empty() {
        return out;
    }
    let path = metrics_dir.join("cpu.jsonl");
    if !is_regular_file_within_boundary(&path, archive_root) {
        return out;
    }
    let Ok(file) = File::open(&path) else {
        return out;
    };
    let mut per_tick: Vec<BTreeMap<String, (f64, usize)>> = (0..tick_timestamps.len())
        .map(|_| BTreeMap::new())
        .collect();
    let tolerance = interval_seconds / 2;
    for line in std::io::BufReader::new(file).lines().map_while(Result::ok) {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(row) = serde_json::from_str::<CpuSampleRow>(&line) else {
            continue;
        };
        let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
            continue;
        };
        let Some(util) = row.cpu_util_pct.filter(|value| value.is_finite()) else {
            continue;
        };
        let node = row.node.unwrap_or_default();
        let pos = tick_timestamps.partition_point(|&t| t < ts);
        let target = if prebucketed {
            match (
                pos.checked_sub(1),
                (pos < tick_timestamps.len()).then_some(pos),
            ) {
                (Some(left), Some(right)) => {
                    if ts.saturating_sub(tick_timestamps[left])
                        <= tick_timestamps[right].saturating_sub(ts)
                    {
                        Some(left)
                    } else {
                        Some(right)
                    }
                }
                (Some(left), None) => Some(left),
                (None, Some(right)) => Some(right),
                (None, None) => None,
            }
        } else if pos < tick_timestamps.len() && tick_timestamps[pos] == ts {
            Some(pos)
        } else {
            let left = pos
                .checked_sub(1)
                .filter(|&i| ts.saturating_sub(tick_timestamps[i]) <= tolerance);
            let right = (pos < tick_timestamps.len())
                .then_some(pos)
                .filter(|&i| tick_timestamps[i].saturating_sub(ts) <= tolerance);
            match (left, right) {
                (Some(l), Some(r)) => {
                    if ts.saturating_sub(tick_timestamps[l])
                        <= tick_timestamps[r].saturating_sub(ts)
                    {
                        Some(l)
                    } else {
                        Some(r)
                    }
                }
                (Some(l), None) => Some(l),
                (None, Some(r)) => Some(r),
                (None, None) => None,
            }
        };
        if let Some(index) = target {
            let entry = per_tick[index].entry(node).or_insert((0.0, 0));
            entry.0 += util;
            entry.1 += 1;
        }
    }
    for (slot, nodes) in out.iter_mut().zip(per_tick) {
        *slot = nodes
            .into_iter()
            .filter_map(|(node, (sum, count))| (count > 0).then(|| (node, sum / count as f64)))
            .collect();
    }
    out
}

fn finished_run_from_loaded_with_dir(
    loaded: &LoadedRunTelemetry,
    fallback_metrics_dir: Option<&Path>,
    archive_root: Option<&Path>,
) -> FinishedRun {
    let telemetry = &loaded.telemetry;
    let windows = &telemetry.coverage_windows;
    let best = best_observed_fraction(windows);
    let expected = loaded.expected_nodes.max(1) as usize;
    let tick_timestamps: Vec<u64> = telemetry.ticks.iter().map(|tick| tick.ts_unix).collect();
    let cpu_nodes_by_tick = load_finished_cpu_nodes_by_tick(
        loaded
            .snapshot
            .metrics_dir
            .as_deref()
            .or(fallback_metrics_dir),
        archive_root,
        &tick_timestamps,
        telemetry.prebucketed,
        loaded.interval_seconds.max(1),
    );
    let ticks = telemetry
        .ticks
        .iter()
        .zip(cpu_nodes_by_tick)
        .map(|(tick, cpu_nodes)| {
            // A partial tick keeps the mean utilization of the GPUs that did
            // report, but a sum over fewer nodes is not the fleet's value.
            let partial = tick_has_partial_node_coverage(windows, best, tick.ts_unix);
            let capacity = telemetry
                .fleet_capacity
                .get(&tick.ts_unix)
                .copied()
                .unwrap_or_default();
            let (vram_used, power) = if partial {
                (None, None)
            } else {
                (tick.vram_used_mib, tick.gpu_power_total_w)
            };
            let vram_pct = match (vram_used, capacity.vram_total_mib) {
                (Some(used), Some(total)) if total > 0.0 => Some(used * 100.0 / total),
                _ => None,
            };
            TelemetryTickSample {
                at: Some(tick.ts_unix),
                gpu_util_pct: tick.gpu_util_mean_pct,
                vram_pct,
                vram_used_mib: vram_used,
                vram_total_mib: capacity.vram_total_mib,
                power_w: power,
                power_limit_w: capacity.power_limit_w,
                cpu_util_pct: tick.cpu_util_mean_pct,
                // Partial means "fewer nodes than the best-covered ticks",
                // exactly as the shared predicate says, never re-derived.
                nodes_reporting: 0,
                nodes_expected: 0,
                degraded_or_missing: partial,
                devices: Vec::new(),
                cpu_nodes,
                last_at: None,
                ticks: 0,
                gap_ticks: 0,
                peaks: None,
                gpu_nodes: Vec::new(),
            }
        })
        .collect();
    let mut partial_stretches: Vec<PartialStretch> = Vec::new();
    for window in windows
        .iter()
        .filter(|window| window_is_partial(window, best))
    {
        let observed =
            ((window.observed_fraction * expected as f64).round() as usize).min(expected);
        match partial_stretches.last_mut() {
            Some(last) if (last.end_rel_s - window.start_rel_s).abs() < 1e-6 => {
                last.end_rel_s = window.end_rel_s;
                last.observed_nodes = last.observed_nodes.min(observed);
            }
            _ => partial_stretches.push(PartialStretch {
                start_rel_s: window.start_rel_s,
                end_rel_s: window.end_rel_s,
                observed_nodes: observed,
                expected_nodes: expected,
            }),
        }
    }
    let summary = loaded.snapshot.summary.as_ref();
    let (energy_evidence, idle_evidence) = loaded.totals_evidence();
    FinishedRun {
        headline: loaded.headline(),
        findings: telemetry.findings.clone(),
        pattern_interval_seconds: telemetry.pattern_interval_seconds,
        gpu_util: summary.and_then(|summary| summary.gpu_util_pct.clone()),
        cpu_util: summary.and_then(|summary| summary.cpu_util_pct.clone()),
        energy_wh: summary.and_then(|summary| summary.gpu_energy_wh),
        energy_evidence,
        idle_gpu_seconds: summary.and_then(|summary| summary.idle_gpu_seconds),
        idle_evidence,
        partial_stretches,
        coverage_windows: windows.clone(),
        wall_seconds: summary.and_then(|summary| summary.wall_seconds),
        t0_unix: loaded.t0_unix,
        t_end_unix: loaded.t_end_unix,
        ticks,
    }
}

/// Byte cursor into one append-only sampler file.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct SamplerFileCursor {
    /// Bytes consumed so far; always the end of a complete line.
    offset: u64,
    /// Identity (device and inode on Unix) of the file the cursor reads, so
    /// a replaced file is read again from its start.
    identity: Option<(u64, u64)>,
    /// Newest tick time read from the file.
    newest_ts: Option<u64>,
    /// The last read reached the end of the file.
    at_end: bool,
}

/// What one read of a sampler file found.
enum SamplerFileRead {
    /// Complete lines appended since the cursor.
    Lines(Vec<String>),
    /// The file was truncated, replaced, or removed: start over.
    Restart,
}

#[cfg(unix)]
fn sampler_file_identity(metadata: &std::fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((metadata.dev(), metadata.ino()))
}

#[cfg(not(unix))]
fn sampler_file_identity(_metadata: &std::fs::Metadata) -> Option<(u64, u64)> {
    None
}

/// Reads the complete lines appended to `path` since `cursor`, at most
/// [`MAX_SAMPLER_READ_BYTES`] per call. An incomplete last line is left for
/// the next read. Non-regular files (such as FIFOs) are skipped without
/// opening so the UI thread never hangs.
fn read_sampler_lines(path: &Path, cursor: &mut SamplerFileCursor) -> SamplerFileRead {
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => {}
        Ok(_) => {
            cursor.at_end = true;
            return SamplerFileRead::Lines(Vec::new());
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            if cursor.offset > 0 || cursor.identity.is_some() {
                return SamplerFileRead::Restart;
            }
            // Not written yet: nothing is missing from it.
            cursor.at_end = true;
            return SamplerFileRead::Lines(Vec::new());
        }
        Err(_) => {
            cursor.at_end = false;
            return SamplerFileRead::Lines(Vec::new());
        }
    }
    let Ok(mut file) = File::open(path) else {
        if cursor.offset > 0 || cursor.identity.is_some() {
            return SamplerFileRead::Restart;
        }
        cursor.at_end = true;
        return SamplerFileRead::Lines(Vec::new());
    };
    let Ok(metadata) = file.metadata() else {
        cursor.at_end = false;
        return SamplerFileRead::Lines(Vec::new());
    };
    if !metadata.is_file() {
        cursor.at_end = true;
        return SamplerFileRead::Lines(Vec::new());
    }
    let identity = sampler_file_identity(&metadata);
    if (cursor.identity.is_some() && identity != cursor.identity) || metadata.len() < cursor.offset
    {
        return SamplerFileRead::Restart;
    }
    cursor.identity = identity;
    let available = metadata.len() - cursor.offset;
    if available == 0 {
        cursor.at_end = true;
        return SamplerFileRead::Lines(Vec::new());
    }
    let wanted = available.min(MAX_SAMPLER_READ_BYTES);
    let mut buffer = Vec::with_capacity(wanted as usize);
    if file.seek(SeekFrom::Start(cursor.offset)).is_err()
        || Read::by_ref(&mut file)
            .take(wanted)
            .read_to_end(&mut buffer)
            .is_err()
    {
        cursor.at_end = false;
        return SamplerFileRead::Lines(Vec::new());
    }
    let consumed = match buffer.iter().rposition(|byte| *byte == b'\n') {
        Some(position) => position + 1,
        // A single line longer than a whole read is skipped, not retried.
        None if buffer.len() as u64 >= MAX_SAMPLER_READ_BYTES => buffer.len(),
        None => 0,
    };
    cursor.offset += consumed as u64;
    cursor.at_end = buffer.len() as u64 == available;
    let lines = String::from_utf8_lossy(&buffer[..consumed])
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(str::to_string)
        .collect();
    SamplerFileRead::Lines(lines)
}

/// Default sampler cadence in seconds when neither `meta.json` nor the spec
/// snapshot specifies one.
const DEFAULT_SAMPLER_INTERVAL_SECONDS: u64 = 5;

fn read_sampler_interval_from_meta(dir: &Path) -> Option<u64> {
    let path = dir.join("meta.json");
    if !std::fs::metadata(&path).is_ok_and(|meta| meta.is_file()) {
        return None;
    }
    let raw = std::fs::read_to_string(&path).ok()?;
    let value: serde_json::Value = serde_json::from_str(&raw).ok()?;
    value
        .get("interval_seconds")
        .and_then(serde_json::Value::as_u64)
        .filter(|&seconds| seconds > 0)
}

fn spec_sampler_interval(record: &SubmissionRecord) -> Option<u64> {
    let config = record.config_snapshot_yaml.as_deref().and_then(|yaml| {
        serde_norway::from_str::<crate::spec::EffectiveComposeConfig>(yaml).ok()
    })?;
    let interval = config.slurm.metrics?.interval_seconds;
    (interval > 0).then_some(interval)
}

/// Rows of one sampler tick, collected until the tick is complete.
#[derive(Debug, Default)]
struct PendingSamplerTick {
    gpu_rows: Vec<GpuDeviceSampleRow>,
    cpu_rows: Vec<CpuSampleRow>,
    /// Coverage row per collector: `(observed nodes, expected nodes)`.
    coverage: BTreeMap<String, (u32, u32)>,
}

impl PendingSamplerTick {
    fn has_data(&self) -> bool {
        !self.gpu_rows.is_empty() || !self.cpu_rows.is_empty()
    }

    /// True when `other` belongs to the same sampling cycle (disjoint GPU
    /// `(node, device_key)` pairs, disjoint CPU nodes, and disjoint collector
    /// coverage keys).
    fn can_merge_with(&self, other: &Self) -> bool {
        if other
            .coverage
            .keys()
            .any(|collector| self.coverage.contains_key(collector))
        {
            return false;
        }
        if !self.gpu_rows.is_empty() && !other.gpu_rows.is_empty() {
            let existing: BTreeSet<(Option<&str>, String)> = self
                .gpu_rows
                .iter()
                .map(|row| (row.node.as_deref(), device_key_for_row(row)))
                .collect();
            if other
                .gpu_rows
                .iter()
                .any(|row| existing.contains(&(row.node.as_deref(), device_key_for_row(row))))
            {
                return false;
            }
        }
        if !self.cpu_rows.is_empty() && !other.cpu_rows.is_empty() {
            let existing: BTreeSet<Option<&str>> = self
                .cpu_rows
                .iter()
                .map(|row| row.node.as_deref())
                .collect();
            if other
                .cpu_rows
                .iter()
                .any(|row| existing.contains(&row.node.as_deref()))
            {
                return false;
            }
        }
        true
    }

    fn merge_from(&mut self, mut other: Self) {
        self.gpu_rows.append(&mut other.gpu_rows);
        self.cpu_rows.append(&mut other.cpu_rows);
        for (collector, counts) in other.coverage {
            self.coverage.entry(collector).or_insert(counts);
        }
    }
}

/// Reads complete sampler ticks from the job's `coverage.jsonl`,
/// `gpu.jsonl`, and `cpu.jsonl` as the sampler appends them, with one byte
/// cursor per file, independent of the scheduler and `sstat` refreshes.
///
/// Staggered GPU, CPU, and coverage lines belonging to the same sampling cycle
/// (within `interval / 2`) are coalesced onto one tick, and coverage-only rows
/// with `observed_nodes > 0` never materialize as phantom empty gap ticks.
/// Pending lag is bounded at `2 * interval` so a stalled `coverage.jsonl`
/// cannot pin `pending` indefinitely, and even terminal `flush` never advances
/// `last_emitted` past chunks not yet read from larger files.
pub(crate) struct SamplerTail {
    record: SubmissionRecord,
    dir: Option<PathBuf>,
    coverage: SamplerFileCursor,
    gpu: SamplerFileCursor,
    cpu: SamplerFileCursor,
    pending: BTreeMap<u64, PendingSamplerTick>,
    /// Collectors that wrote a coverage row so far.
    collectors: BTreeSet<String>,
    /// Newest tick handed out.
    last_emitted: Option<u64>,
    /// Largest observed node share of any tick so far: a tick with fewer
    /// nodes is partial, as the shared `window_is_partial` rule says.
    best_fraction: f64,
    /// Configured or observed sampler cadence, in seconds.
    interval_seconds: u64,
    /// Last expected allocation node count observed from `coverage.jsonl`.
    last_expected_nodes: usize,
    /// Per-node last-seen timestamp for GPU readings (O(nodes), survives compaction).
    gpu_node_last_seen: BTreeMap<String, u64>,
    /// Per-node last-seen timestamp for CPU readings (O(nodes), survives compaction).
    cpu_node_last_seen: BTreeMap<String, u64>,
    /// Longest observed per-node GPU telemetry gap, in seconds.
    gpu_max_node_gap_s: u64,
    /// Longest observed per-node CPU telemetry gap, in seconds.
    cpu_max_node_gap_s: u64,
}

impl SamplerTail {
    /// A reader for the sampler files of `record`'s latest attempt.
    pub(crate) fn new(record: SubmissionRecord) -> Self {
        let interval_seconds =
            spec_sampler_interval(&record).unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS);
        Self {
            record,
            dir: None,
            coverage: SamplerFileCursor::default(),
            gpu: SamplerFileCursor::default(),
            cpu: SamplerFileCursor::default(),
            pending: BTreeMap::new(),
            collectors: BTreeSet::new(),
            last_emitted: None,
            best_fraction: 0.0,
            interval_seconds,
            last_expected_nodes: 0,
            gpu_node_last_seen: BTreeMap::new(),
            cpu_node_last_seen: BTreeMap::new(),
            gpu_max_node_gap_s: 0,
            cpu_max_node_gap_s: 0,
        }
    }

    fn coalesce_tolerance(&self) -> u64 {
        self.interval_seconds / 2
    }

    /// Longest per-node telemetry silence observed so far (O(nodes), survives
    /// history compaction), including any node currently silent at `current_ts`.
    pub(crate) fn max_per_node_gap_seconds(
        &self,
        gpu_primary: bool,
        current_ts: Option<u64>,
    ) -> u64 {
        let (seen, mut max_gap) = if gpu_primary && !self.gpu_node_last_seen.is_empty() {
            (&self.gpu_node_last_seen, self.gpu_max_node_gap_s)
        } else if !self.cpu_node_last_seen.is_empty() {
            (&self.cpu_node_last_seen, self.cpu_max_node_gap_s)
        } else {
            (&self.gpu_node_last_seen, self.gpu_max_node_gap_s)
        };
        let interval = self.interval_seconds.max(1);
        let threshold = interval.saturating_mul(2);
        if let Some(now) = current_ts {
            for &last in seen.values() {
                let delta = now.saturating_sub(last);
                if delta > threshold {
                    max_gap = max_gap.max(delta.saturating_sub(interval));
                }
            }
        }
        max_gap
    }

    /// Forgets every cursor and collected row, keeping what was handed out.
    fn restart(&mut self) {
        self.coverage = SamplerFileCursor::default();
        self.gpu = SamplerFileCursor::default();
        self.cpu = SamplerFileCursor::default();
        self.pending.clear();
    }

    /// Reads what the sampler appended since the last poll and returns the
    /// ticks that became complete, oldest first. With `flush` every pending
    /// tick whose files have read past it counts as complete (never advancing
    /// `last_emitted` past unread chunks of larger files).
    pub(crate) fn poll(&mut self, flush: bool) -> Vec<TelemetryTickSample> {
        let dir = metrics_dir_for_record(&self.record);
        if self.dir.as_ref() != Some(&dir) {
            // A requeue attempt writes into its own directory.
            self.restart();
            self.gpu_node_last_seen.clear();
            self.cpu_node_last_seen.clear();
            self.gpu_max_node_gap_s = 0;
            self.cpu_max_node_gap_s = 0;
            if let Some(interval) = read_sampler_interval_from_meta(&dir) {
                self.interval_seconds = interval;
            }
            self.dir = Some(dir.clone());
        } else if let Some(interval) = read_sampler_interval_from_meta(&dir) {
            self.interval_seconds = interval;
        }
        if !self.read_files(&dir) {
            self.restart();
            self.read_files(&dir);
        }
        self.coalesce_pending();
        self.take_complete(flush)
    }

    /// Reads all three files; `false` when one of them asks for a restart.
    fn read_files(&mut self, dir: &Path) -> bool {
        let SamplerFileRead::Lines(lines) =
            read_sampler_lines(&dir.join("coverage.jsonl"), &mut self.coverage)
        else {
            return false;
        };
        for line in lines {
            let Ok(event) = serde_json::from_str::<CoverageEvent>(&line) else {
                continue;
            };
            self.coverage.newest_ts = self.coverage.newest_ts.max(Some(event.ts));
            self.collectors.insert(event.collector.clone());
            self.last_expected_nodes = self
                .last_expected_nodes
                .max(event.expected_nodes.max(1) as usize);
            if self.last_emitted.is_some_and(|last| event.ts <= last) {
                continue;
            }
            self.pending.entry(event.ts).or_default().coverage.insert(
                event.collector,
                (event.observed_nodes, event.expected_nodes),
            );
        }
        let SamplerFileRead::Lines(lines) =
            read_sampler_lines(&dir.join("gpu.jsonl"), &mut self.gpu)
        else {
            return false;
        };
        for line in lines {
            let Ok(row) = serde_json::from_str::<GpuDeviceSampleRow>(&line) else {
                continue;
            };
            let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
                continue;
            };
            self.gpu.newest_ts = self.gpu.newest_ts.max(Some(ts));
            if self.last_emitted.is_none_or(|last| ts > last) {
                self.pending.entry(ts).or_default().gpu_rows.push(row);
            }
        }
        let SamplerFileRead::Lines(lines) =
            read_sampler_lines(&dir.join("cpu.jsonl"), &mut self.cpu)
        else {
            return false;
        };
        for line in lines {
            let Ok(row) = serde_json::from_str::<CpuSampleRow>(&line) else {
                continue;
            };
            let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
                continue;
            };
            self.cpu.newest_ts = self.cpu.newest_ts.max(Some(ts));
            if self.last_emitted.is_none_or(|last| ts > last) {
                self.pending.entry(ts).or_default().cpu_rows.push(row);
            }
        }
        true
    }

    /// Coalesces staggered GPU, CPU, and coverage lines that belong to the
    /// same sampling cycle (`<= interval / 2`).
    fn coalesce_pending(&mut self) {
        let tol = self.coalesce_tolerance();
        if tol == 0 || self.pending.len() < 2 {
            return;
        }
        // Pass 1: merge compatible data ticks within `<= tol` onto the earlier
        // data tick's timestamp.
        let data_keys: Vec<u64> = self
            .pending
            .iter()
            .filter_map(|(&ts, tick)| tick.has_data().then_some(ts))
            .collect();
        let mut anchor: Option<u64> = None;
        for ts in data_keys {
            let can_merge = anchor.is_some_and(|anchor_ts| {
                ts.saturating_sub(anchor_ts) <= tol
                    && self
                        .pending
                        .get(&anchor_ts)
                        .zip(self.pending.get(&ts))
                        .is_some_and(|(a, b)| a.can_merge_with(b))
            });
            if can_merge && let Some(anchor_ts) = anchor {
                if let Some(later) = self.pending.remove(&ts)
                    && let Some(target) = self.pending.get_mut(&anchor_ts)
                {
                    target.merge_from(later);
                }
            } else {
                anchor = Some(ts);
            }
        }
        // Pass 2: attach each non-outage coverage-only entry (`observed_nodes > 0`)
        // to the nearest compatible data tick within `<= tol`. Outage events with
        // `observed_nodes == 0` remain standalone gap ticks.
        let cov_only_keys: Vec<u64> = self
            .pending
            .iter()
            .filter_map(|(&ts, tick)| {
                (!tick.has_data()
                    && !tick.coverage.is_empty()
                    && tick.coverage.values().any(|&(observed, _)| observed > 0))
                .then_some(ts)
            })
            .collect();
        if cov_only_keys.is_empty() {
            return;
        }
        let data_keys: Vec<u64> = self
            .pending
            .iter()
            .filter_map(|(&ts, tick)| tick.has_data().then_some(ts))
            .collect();
        for cov_ts in cov_only_keys {
            let Some(cov_tick) = self.pending.get(&cov_ts) else {
                continue;
            };
            let pos = data_keys.partition_point(|&t| t < cov_ts);
            let mut candidates = Vec::with_capacity(2);
            if let Some(left_idx) = pos.checked_sub(1) {
                let left_ts = data_keys[left_idx];
                let dist = cov_ts.saturating_sub(left_ts);
                if dist <= tol {
                    candidates.push((dist, left_ts));
                }
            }
            if let Some(&right_ts) = data_keys.get(pos) {
                let dist = right_ts.saturating_sub(cov_ts);
                if dist <= tol {
                    candidates.push((dist, right_ts));
                }
            }
            candidates.sort_by_key(|&(dist, ts)| (dist, ts));
            let target_ts = candidates.into_iter().find_map(|(_, data_ts)| {
                self.pending
                    .get(&data_ts)
                    .is_some_and(|data_tick| data_tick.can_merge_with(cov_tick))
                    .then_some(data_ts)
            });
            if let Some(target_ts) = target_ts
                && let Some(cov_entry) = self.pending.remove(&cov_ts)
                && let Some(target) = self.pending.get_mut(&target_ts)
            {
                target.merge_from(cov_entry);
            }
        }
    }

    /// True once every sampler file has reached EOF or read past `ts + tol`,
    /// guaranteeing no unread chunk still holds rows for `ts`.
    fn all_files_read_past(&self, ts: u64) -> bool {
        let cutoff = ts.saturating_add(self.coalesce_tolerance());
        let read_past = |cursor: &SamplerFileCursor| {
            cursor.at_end || cursor.newest_ts.is_some_and(|newest| newest > cutoff)
        };
        read_past(&self.coverage) && read_past(&self.gpu) && read_past(&self.cpu)
    }

    /// Whether every row of the pending tick at `ts` has been read.
    fn tick_is_complete(&self, ts: u64, tick: &PendingSamplerTick) -> bool {
        if !self.all_files_read_past(ts) {
            return false;
        }
        let cutoff = ts.saturating_add(self.coalesce_tolerance());
        let covered = !self.collectors.is_empty()
            && self
                .collectors
                .iter()
                .all(|collector| tick.coverage.contains_key(collector));
        let later =
            |cursor: &SamplerFileCursor| cursor.newest_ts.is_some_and(|newest| newest > cutoff);
        // Bound pending lag: if coverage stalls while GPU/CPU data continues
        // advancing past `2 * interval`, emit older pending ticks as
        // incomplete instead of letting `pending` grow unboundedly.
        let max_lag = self.interval_seconds.saturating_mul(2).max(1);
        let newest_data = self.gpu.newest_ts.max(self.cpu.newest_ts);
        let data_lag_exceeded =
            newest_data.is_some_and(|newest| newest.saturating_sub(ts) > max_lag);
        covered
            || later(&self.coverage)
            || data_lag_exceeded
            || (self.collectors.is_empty() && (later(&self.gpu) || later(&self.cpu)))
    }

    fn take_complete(&mut self, flush: bool) -> Vec<TelemetryTickSample> {
        let mut ready = Vec::new();
        while let Some((&ts, tick)) = self.pending.first_key_value() {
            // Even on terminal flush, never emit or advance `last_emitted` past
            // unread chunks of larger files.
            if !self.all_files_read_past(ts) {
                break;
            }
            if !flush && !self.tick_is_complete(ts, tick) {
                break;
            }
            let Some((entry_ts, entry_tick)) = self.pending.pop_first() else {
                break;
            };
            if !entry_tick.has_data() {
                // Only emit a coverage-only tick as a gap when primary coverage
                // explicitly reports zero observed nodes. Coverage-only events
                // with `observed_nodes > 0` must never materialize as phantom
                // empty gap ticks.
                let primary_observed = entry_tick
                    .coverage
                    .get("gpu")
                    .or_else(|| entry_tick.coverage.values().next())
                    .map(|(observed, _)| *observed);
                if primary_observed != Some(0) {
                    continue;
                }
            }
            self.last_emitted = Some(entry_ts);
            ready.push((entry_ts, entry_tick));
        }
        let newest = ready.len().checked_sub(1);
        ready
            .into_iter()
            .enumerate()
            .map(|(index, (ts, tick))| {
                let mut sample = self.aggregate(ts, &tick);
                // Only the newest tick feeds the live header and per-node
                // rows; the first poll of a long run reads thousands.
                if Some(index) == newest {
                    sample.gpu_nodes = crate::job::summarize_gpu_rows(tick.gpu_rows);
                }
                sample
            })
            .collect()
    }

    /// Folds the rows of one tick into a history sample: per-device GPU
    /// readings (MIG parents counted once, as the shared derivation counts
    /// them), fleet sums, the CPU mean, and the node count of the tick.
    fn aggregate(&mut self, ts: u64, tick: &PendingSamplerTick) -> TelemetryTickSample {
        fn add(total: &mut Option<f64>, value: f64) {
            *total = Some(total.unwrap_or(0.0) + value);
        }
        let covered = mig_covered_parents(&tick.gpu_rows);
        let mut devices = Vec::new();
        let mut utils = Vec::new();
        let (mut vram_used, mut vram_total, mut power, mut power_limit) = (None, None, None, None);
        let mut nodes = BTreeSet::new();
        let mut gpu_seen_nodes = BTreeSet::new();
        for row in &tick.gpu_rows {
            let node = row.node.clone().unwrap_or_default();
            nodes.insert(node.clone());
            let mut row_has_reading = false;
            if !covered.utilization(row)
                && let Some(util) = parse_metric_f64(row.utilization_gpu.as_deref())
            {
                row_has_reading = true;
                utils.push(util);
                if devices.len() < MAX_TICK_DEVICES {
                    let key = device_key_for_row(row);
                    devices.push(TickDevice {
                        node: node.clone(),
                        name: device_display_name(row.index.as_deref(), &key),
                        index: device_index_number(row.index.as_deref()),
                        device: key,
                        util_pct: util,
                    });
                }
            }
            if !covered.memory_used(row)
                && let Some(used) = parse_metric_f64(row.memory_used_mib.as_deref())
            {
                row_has_reading = true;
                add(&mut vram_used, used);
            }
            if !covered.memory_total(row)
                && let Some(total) = parse_metric_f64(row.memory_total_mib.as_deref())
            {
                add(&mut vram_total, total);
            }
            if !mig_slice_has_parent(row) {
                if let Some(draw) = parse_metric_f64(row.power_draw_w.as_deref()) {
                    row_has_reading = true;
                    add(&mut power, draw);
                }
                if let Some(limit) = parse_metric_f64(row.power_limit_w.as_deref()) {
                    add(&mut power_limit, limit);
                }
            }
            if row_has_reading {
                gpu_seen_nodes.insert(node);
            }
        }
        let mut cpu = Vec::new();
        let mut cpu_nodes: Vec<(String, f64)> = Vec::new();
        let mut cpu_seen_nodes = BTreeSet::new();
        for row in &tick.cpu_rows {
            let node = row.node.clone().unwrap_or_default();
            nodes.insert(node.clone());
            if let Some(value) = row.cpu_util_pct.filter(|value| value.is_finite()) {
                cpu.push(value);
                cpu_seen_nodes.insert(node.clone());
                if !cpu_nodes.iter().any(|(name, _)| *name == node) {
                    cpu_nodes.push((node, value));
                }
            }
        }
        // Update O(nodes) per-node gap tracking using the unified > 2× nominal threshold.
        let interval = self.interval_seconds.max(1);
        let gap_threshold = interval.saturating_mul(2);
        for node in gpu_seen_nodes {
            if let Some(prev) = self.gpu_node_last_seen.insert(node, ts) {
                let delta = ts.saturating_sub(prev);
                if delta > gap_threshold {
                    self.gpu_max_node_gap_s =
                        self.gpu_max_node_gap_s.max(delta.saturating_sub(interval));
                }
            }
        }
        for node in cpu_seen_nodes {
            if let Some(prev) = self.cpu_node_last_seen.insert(node, ts) {
                let delta = ts.saturating_sub(prev);
                if delta > gap_threshold {
                    self.cpu_max_node_gap_s =
                        self.cpu_max_node_gap_s.max(delta.saturating_sub(interval));
                }
            }
        }
        let coverage = tick
            .coverage
            .get("gpu")
            .or_else(|| tick.coverage.values().next())
            .copied();
        let missing_coverage = !self.collectors.is_empty() && tick.coverage.is_empty();
        let (nodes_reporting, nodes_expected) = match coverage {
            Some((observed, expected)) => {
                let expected = expected.max(1) as usize;
                ((observed as usize).min(expected), expected)
            }
            None => {
                let expected = self.last_expected_nodes.max(nodes.len());
                (nodes.len().min(expected), expected)
            }
        };
        let fraction = if nodes_expected > 0 {
            nodes_reporting as f64 / nodes_expected as f64
        } else {
            0.0
        };
        self.best_fraction = self.best_fraction.max(fraction);
        let partial = nodes_reporting > 0 && fraction < self.best_fraction;
        if partial {
            vram_used = None;
            power = None;
        }
        let mean = |values: &[f64]| {
            (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
        };
        TelemetryTickSample {
            at: Some(ts),
            gpu_util_pct: mean(&utils),
            vram_pct: match (vram_used, vram_total) {
                (Some(used), Some(total)) if total > 0.0 => Some(used * 100.0 / total),
                _ => None,
            },
            vram_used_mib: vram_used,
            vram_total_mib: vram_total,
            power_w: power,
            power_limit_w: power_limit,
            cpu_util_pct: mean(&cpu),
            nodes_reporting,
            nodes_expected,
            degraded_or_missing: partial || nodes_reporting < nodes_expected || missing_coverage,
            devices,
            cpu_nodes,
            last_at: None,
            ticks: 0,
            gap_ticks: 0,
            peaks: None,
            gpu_nodes: Vec::new(),
        }
    }
}

/// Appends a raw sampler tick to the recent window and drops ticks older
/// than [`TELEMETRY_RECENT_SECONDS`] before the newest one.
fn push_recent_sample(recent: &mut Vec<TelemetryTickSample>, sample: TelemetryTickSample) {
    if let (Some(last), Some(at)) = (recent.last_mut(), sample.at)
        && last.at == Some(at)
    {
        *last = sample;
        return;
    }
    let newest = sample.at;
    recent.push(sample);
    if let Some(newest) = newest {
        let cutoff = newest.saturating_sub(TELEMETRY_RECENT_SECONDS);
        let stale = recent
            .iter()
            .take_while(|sample| sample.at.is_some_and(|at| at < cutoff))
            .count();
        recent.drain(..stale);
    }
}

/// Whether the job's spec asks for GPUs, for the allocation or any service
/// step; `None` when the tracked spec snapshot cannot be read. Mirrors the
/// spec layer's `requests_gpu` rule on the effective configuration.
fn spec_requests_gpu(record: &SubmissionRecord) -> Option<bool> {
    let config = record.config_snapshot_yaml.as_deref().and_then(|yaml| {
        serde_norway::from_str::<crate::spec::EffectiveComposeConfig>(yaml).ok()
    })?;
    let gres = |value: Option<&str>| value.is_some_and(crate::spec::gres_requests_gpu);
    let slurm = &config.slurm;
    let allocation = slurm.gpus.unwrap_or(0) > 0
        || slurm.gpus_per_node.unwrap_or(0) > 0
        || slurm.gpus_per_task.unwrap_or(0) > 0
        || slurm.cpus_per_gpu.unwrap_or(0) > 0
        || slurm.mem_per_gpu.is_some()
        || gres(slurm.gres.as_deref());
    let service = config.services.values().any(|service| {
        let slurm = &service.slurm;
        slurm.gpus.unwrap_or(0) > 0
            || slurm.gpus_per_node.unwrap_or(0) > 0
            || slurm.gpus_per_task.unwrap_or(0) > 0
            || slurm.cpus_per_gpu.unwrap_or(0) > 0
            || slurm.mem_per_gpu.is_some()
            || gres(slurm.gres.as_deref())
    });
    Some(allocation || service)
}

fn fleet_gpu_util_from_devices(devices: &[hpc_compose::job::GpuDeviceSample]) -> Option<f64> {
    let mig_parents_with_util: BTreeSet<(Option<&str>, &str)> = devices
        .iter()
        .filter(|d| {
            d.device_kind.as_deref() == Some("mig")
                && parse_metric_f64(d.utilization_gpu.as_deref()).is_some_and(|v| v >= 0.0)
        })
        .filter_map(|d| {
            d.parent_uuid
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .map(|parent| (d.node.as_deref(), parent))
        })
        .collect();
    let mut sum = 0.0f64;
    let mut count = 0usize;
    for device in devices {
        let covered_parent = device.device_kind.as_deref() != Some("mig")
            && device.uuid.as_deref().is_some_and(|uuid| {
                mig_parents_with_util.contains(&(device.node.as_deref(), uuid))
            });
        if covered_parent {
            continue;
        }
        if let Some(util) =
            parse_metric_f64(device.utilization_gpu.as_deref()).filter(|&v| v >= 0.0)
        {
            sum += util;
            count += 1;
        }
    }
    (count > 0).then(|| sum / count as f64)
}

fn watch_terminal_summary_from_stats(
    snapshot: &StatsSnapshot,
    coverages: &[CollectorCoverageSummary],
    expected_nodes: u32,
) -> Option<WatchTerminalSummary> {
    let summary = snapshot.summary.as_ref()?;
    let duration_seconds = summary.wall_seconds.or_else(|| {
        (summary.observed_seconds > 0.0).then_some(summary.observed_seconds.round() as u64)
    });
    let uptime_pct = summary
        .coverage_ratio
        .map(|ratio| (ratio * 100.0).clamp(0.0, 100.0));
    let gap_seconds = (summary.uncovered_seconds.is_finite() && summary.uncovered_seconds > 0.0)
        .then(|| summary.uncovered_seconds.round() as u64)
        .or(uptime_pct.map(|_| 0));
    let supports_allocation_conclusions = (!coverages.is_empty()).then(|| {
        coverages.iter().all(|cov| {
            !cov.coverage.degraded
                && cov.coverage.observed_nodes >= cov.coverage.expected_nodes.max(1)
        })
    });
    let gpu_covers_allocation = coverages
        .iter()
        .filter(|cov| cov.collector == "gpu")
        .all(|cov| cov.coverage.supports_allocation_conclusions(expected_nodes));
    let (energy_evidence, idle_evidence) =
        allocation_totals_evidence(Some(summary), gpu_covers_allocation);
    Some(WatchTerminalSummary {
        duration_seconds,
        gpu_energy_wh: summary.gpu_energy_wh,
        gpu_idle_seconds: summary.idle_gpu_seconds.map(|s| s.round() as u64),
        uptime_pct,
        gap_seconds,
        supports_allocation_conclusions,
        energy_evidence: Some(energy_evidence),
        idle_evidence: Some(idle_evidence),
    })
}

/// Telemetry warnings of `summaries`: for a running job only the collectors
/// that are incomplete right now (a recovered gap is no current problem),
/// for a finished or archived run the full warning, recovered gaps included.
fn collector_warnings(summaries: &[CollectorCoverageSummary], running: bool) -> Vec<String> {
    if running {
        summaries
            .iter()
            .filter_map(|summary| summary.coverage.live_warning(&summary.collector))
            .collect()
    } else {
        telemetry_coverage_warnings(summaries)
    }
}

/// Extracts the watch telemetry from a stats snapshot, or `None` when it
/// carries nothing worth showing. `running` picks the live wording of the
/// telemetry warnings ([`collector_warnings`]).
fn watch_telemetry_from_stats(
    snapshot: &StatsSnapshot,
    now: u64,
    running: bool,
) -> Option<WatchTelemetry> {
    let mut telemetry = WatchTelemetry::default();
    let mut expected_nodes_u32 = 1u32;
    if let Some(sampler) = &snapshot.sampler {
        expected_nodes_u32 = sampler
            .collectors
            .iter()
            .filter_map(|c| c.coverage.as_ref().map(|cov| cov.expected_nodes))
            .max()
            .unwrap_or(1)
            .max(1);
        telemetry.expected_nodes = expected_nodes_u32 as usize;
        let coverage = collector_coverage_summaries(&sampler.collectors, expected_nodes_u32);
        for warning in collector_warnings(&coverage, running) {
            push_unique(&mut telemetry.warnings, warning);
        }
        telemetry.collector_coverages = coverage;
        if let Some(gpu) = &sampler.gpu {
            telemetry.gpu_nodes = gpu.nodes.clone();
            telemetry.fleet_gpu_util_pct = fleet_gpu_util_from_devices(&gpu.gpus);
        }
        telemetry.cpu_util_pct = sampler
            .cpu
            .as_ref()
            .and_then(|cpu| cpu.summary.mean_util_pct);
        let sampled_at = sampler
            .gpu
            .as_ref()
            .map(|gpu| gpu.sampled_at.as_str())
            .or_else(|| sampler.cpu.as_ref().map(|cpu| cpu.sampled_at.as_str()));
        telemetry.sampled_at = sampled_at.and_then(parse_scheduler_timestamp);
        telemetry.sample_age_seconds = telemetry
            .sampled_at
            .map(|sampled| now.saturating_sub(sampled));
        telemetry.interval_seconds =
            (sampler.interval_seconds > 0).then_some(sampler.interval_seconds);
    }
    if let Some(watchdog) = &snapshot.watchdog {
        for warning in collector_warnings(&watchdog.telemetry_coverage, running) {
            push_unique(&mut telemetry.warnings, warning);
        }
        if let Some(message) = watchdog.warning_message() {
            telemetry.watchdog_summary = Some(message.to_string());
            push_unique(&mut telemetry.warnings, format!("watchdog: {message}"));
        }
    }
    telemetry.max_rss_bytes = snapshot
        .steps
        .iter()
        .filter_map(|step| parse_slurm_memory(&step.max_rss))
        .max();
    telemetry.terminal_summary = watch_terminal_summary_from_stats(
        snapshot,
        &telemetry.collector_coverages,
        expected_nodes_u32,
    );
    (!telemetry.is_empty()).then_some(telemetry)
}

fn push_unique(values: &mut Vec<String>, value: String) {
    if !values.contains(&value) {
        values.push(value);
    }
}

/// Parses a Slurm memory figure such as `1452K`, `2.5G`, or `512M` into bytes.
fn parse_slurm_memory(value: &str) -> Option<u64> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let (number, multiplier) = match value.chars().last()? {
        'K' | 'k' => (&value[..value.len() - 1], 1024f64),
        'M' | 'm' => (&value[..value.len() - 1], 1024f64.powi(2)),
        'G' | 'g' => (&value[..value.len() - 1], 1024f64.powi(3)),
        'T' | 't' => (&value[..value.len() - 1], 1024f64.powi(4)),
        _ => (value, 1f64),
    };
    let parsed = number.trim().parse::<f64>().ok()?;
    (parsed.is_finite() && parsed >= 0.0).then_some((parsed * multiplier) as u64)
}

/// Formats bytes compactly with binary units (`41G`, `1.5G`, `512M`).
fn format_bytes_compact(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "K", "M", "G", "T"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if value >= 10.0 || unit == 0 {
        format!("{value:.0}{}", UNITS[unit])
    } else {
        format!("{value:.1}{}", UNITS[unit])
    }
}

/// Sums a sequence of optional counts, yielding `None` only when every value is
/// absent (matching the per-node `sum_optional_stats` convention in `stats.rs`).
fn sum_optional_u64(values: impl Iterator<Item = Option<u64>>) -> Option<u64> {
    values
        .flatten()
        .fold(None, |total, value| Some(total.unwrap_or(0) + value))
}

/// Sums a sequence of optional power readings, yielding `None` only when every
/// value is absent.
fn sum_optional_f64(values: impl Iterator<Item = Option<f64>>) -> Option<f64> {
    values
        .flatten()
        .fold(None, |total, value| Some(total.unwrap_or(0.0) + value))
}

/// Collapses the per-node GPU summaries into one fleet-wide summary. Device
/// counts, memory (used/total), and power are summed across nodes; utilization
/// is the mean across every device (each node's average weighted by its device
/// count). Mirrors the summing convention in `summarize_gpu_nodes`.
fn aggregate_gpu_nodes(nodes: &[GpuNodeSummary]) -> GpuNodeSummary {
    let gpu_count = nodes.iter().map(|node| node.gpu_count).sum();
    let mut util_weight = 0usize;
    let mut util_total = 0.0f64;
    for node in nodes {
        if let Some(util) = node.avg_utilization_gpu {
            util_total += util * node.gpu_count as f64;
            util_weight += node.gpu_count;
        }
    }
    let avg_utilization_gpu = (util_weight > 0).then(|| util_total / util_weight as f64);
    GpuNodeSummary {
        node: None,
        gpu_count,
        avg_utilization_gpu,
        memory_used_mib: sum_optional_u64(nodes.iter().map(|node| node.memory_used_mib)),
        memory_total_mib: sum_optional_u64(nodes.iter().map(|node| node.memory_total_mib)),
        power_draw_w: sum_optional_f64(nodes.iter().map(|node| node.power_draw_w)),
        power_limit_w: sum_optional_f64(nodes.iter().map(|node| node.power_limit_w)),
    }
}

// ---------------------------------------------------------------------------
// Probe worker
// ---------------------------------------------------------------------------

/// Progress of one scheduler probe, used for the header liveness badge.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ProbeEvent {
    Started,
    Finished { error: Option<String> },
}

/// A refresh produced by the background probe worker and handed to the UI
/// thread over an [`mpsc`] channel.
enum WatchWorkerMsg {
    /// Fresh service rows (from `state.json`) merged with the latest scheduler
    /// status. Errors are reported, never fatal.
    Snapshot(Result<Box<PsSnapshot>, String>),
    /// Scheduler probe lifecycle.
    Probe(ProbeEvent),
    /// Refreshed telemetry, or `None` when nothing is available.
    Telemetry(Option<Box<WatchTelemetry>>),
}

/// Everything drained from the worker channel in one UI tick: the freshest
/// snapshot and telemetry (last write wins, so a backlog never rewinds the
/// view) and every probe event in order.
struct DrainedWorker {
    snapshot: Option<Result<Box<PsSnapshot>, String>>,
    telemetry: Option<Option<Box<WatchTelemetry>>>,
    probes: Vec<ProbeEvent>,
}

fn drain_worker_messages<I>(messages: I) -> DrainedWorker
where
    I: IntoIterator<Item = WatchWorkerMsg>,
{
    let mut drained = DrainedWorker {
        snapshot: None,
        telemetry: None,
        probes: Vec::new(),
    };
    for message in messages {
        match message {
            WatchWorkerMsg::Snapshot(snapshot) => drained.snapshot = Some(snapshot),
            WatchWorkerMsg::Telemetry(telemetry) => drained.telemetry = Some(telemetry),
            WatchWorkerMsg::Probe(event) => drained.probes.push(event),
        }
    }
    drained
}

/// Drains pending messages from the probe worker channel and reports whether
/// the sender has disconnected (for example because the worker thread panicked).
fn drain_worker_channel(rx: &mpsc::Receiver<WatchWorkerMsg>) -> (DrainedWorker, bool) {
    let mut messages = Vec::new();
    let mut disconnected = false;
    loop {
        match rx.try_recv() {
            Ok(message) => messages.push(message),
            Err(mpsc::TryRecvError::Empty) => break,
            Err(mpsc::TryRecvError::Disconnected) => {
                disconnected = true;
                break;
            }
        }
    }
    (drain_worker_messages(messages), disconnected)
}

/// Owns the background probe worker and guarantees it is torn down when the watch
/// loop exits by any path (quit key, terminal state, error, panic). On drop it
/// signals shutdown then waits a bounded time for the worker to finish; if the
/// worker is parked mid-probe (a scheduler probe can block up to ~10s), it
/// detaches rather than joining so quit — and the terminal restore that follows —
/// is never held hostage to a hung sstat/squeue call.
struct WatchWorker {
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Drop for WatchWorker {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let Some(handle) = self.handle.take() else {
            return;
        };
        let deadline = Instant::now() + WORKER_JOIN_TIMEOUT;
        while !handle.is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        if handle.is_finished() {
            let _ = handle.join();
        }
        // Otherwise detach: dropping `handle` lets the worker keep running
        // until its in-flight probe returns and observes `shutdown`.
    }
}

struct WorkerConfig {
    record: SubmissionRecord,
    stats_options: StatsOptions,
    cadence: RefreshCadence,
    metrics_refresh: Duration,
    initial_scheduler: SchedulerStatus,
    initial_queue: Option<QueueDiagnostics>,
}

/// Returns the failure detail of a raw scheduler probe whose commands could not
/// run (missing binary, timeout), or `None` for a usable answer.
fn probe_failure(raw: &SchedulerStatus) -> Option<String> {
    (raw.source == SchedulerSource::LocalOnly)
        .then(|| raw.detail.clone())
        .flatten()
        .filter(|detail| detail.contains("not available"))
}

fn send(tx: &mpsc::Sender<WatchWorkerMsg>, message: WatchWorkerMsg) -> bool {
    tx.send(message).is_ok()
}

/// Scheduler state the probe worker threads into every snapshot.
#[derive(Debug, Clone)]
struct WorkerScheduler {
    status: SchedulerStatus,
    queue: Option<QueueDiagnostics>,
    /// Unix time the job was last visible to squeue or sacct.
    last_visible_at: Option<u64>,
    /// Start of the job's current pending stretch.
    pending_since: Option<Instant>,
}

impl WorkerScheduler {
    fn new(
        status: SchedulerStatus,
        queue: Option<QueueDiagnostics>,
        now_unix: u64,
        now: Instant,
    ) -> Self {
        Self {
            last_visible_at: (status.source != SchedulerSource::LocalOnly).then_some(now_unix),
            pending_since: (JobState::parse(&status.state) == JobState::Pending).then_some(now),
            status,
            queue,
        }
    }

    /// Folds one raw scheduler probe in and returns its failure detail, if
    /// any. A probe whose commands could not run (timeout, missing binary)
    /// keeps the last good status, pending reason, and pending clock: the
    /// failure only raises the error badge and never turns `RUNNING` or
    /// `PENDING` into `unknown`.
    fn apply_probe(
        &mut self,
        raw: SchedulerStatus,
        queue: Option<QueueDiagnostics>,
        submitted_at: u64,
        now_unix: u64,
        now: Instant,
    ) -> Option<String> {
        if let Some(error) = probe_failure(&raw) {
            return Some(error);
        }
        if raw.source != SchedulerSource::LocalOnly {
            self.last_visible_at = Some(now_unix);
        }
        // Threading `last_visible_at` keeps a job that just left squeue (and
        // is not in sacct yet) "waiting for accounting" instead of flashing an
        // unknown state.
        let status = crate::job::reconcile_scheduler_status(
            raw,
            submitted_at,
            self.last_visible_at,
            now_unix,
        );
        let pending = JobState::parse(&status.state) == JobState::Pending;
        self.pending_since = match (pending, self.pending_since) {
            (true, Some(since)) => Some(since),
            (true, None) => Some(now),
            (false, _) => None,
        };
        self.status = status;
        self.queue = queue;
        None
    }
}

/// Whether a telemetry refresh may run at `now`.
///
/// Sampler files are cheap to read at the metrics cadence or on a forced
/// refresh, but a refresh that may fall back to `sstat` is a scheduler RPC:
/// within [`SSTAT_MIN_INTERVAL`] of the last such attempt, successful or not,
/// no refresh runs, not even a forced one.
fn metrics_refresh_due(
    now: Instant,
    forced: bool,
    last_metrics: Option<Instant>,
    metrics_refresh: Duration,
    last_sstat_attempt: Option<Instant>,
) -> bool {
    if last_sstat_attempt.is_some_and(|at| now.saturating_duration_since(at) < SSTAT_MIN_INTERVAL) {
        return false;
    }
    forced || last_metrics.is_none_or(|at| now.saturating_duration_since(at) >= metrics_refresh)
}

/// Whether building `stats` may have run `sstat`: Slurm jobs fall back to it
/// whenever the sampler has no step data, and a failed build is assumed to
/// have tried.
fn stats_may_have_run_sstat(slurm: bool, stats: &Result<StatsSnapshot>) -> bool {
    slurm
        && match stats {
            Ok(stats) => stats
                .sampler
                .as_ref()
                .and_then(|sampler| sampler.slurm.as_ref())
                .is_none_or(|slurm| slurm.steps.is_empty()),
            Err(_) => true,
        }
}

/// Flags the UI thread uses to steer the probe worker.
struct WorkerSignals {
    /// Set when the watch loop exits.
    shutdown: Arc<AtomicBool>,
    /// Set by `R`: refresh now (telemetry still respects the `sstat` floor).
    refresh: Arc<AtomicBool>,
    /// Set while the pager owns the terminal: probe and send nothing.
    paused: Arc<AtomicBool>,
}

/// Background probe loop. See the module docs for the cadences.
fn run_watch_worker(
    config: WorkerConfig,
    tx: mpsc::Sender<WatchWorkerMsg>,
    signals: WorkerSignals,
) {
    let WorkerConfig {
        record,
        stats_options,
        cadence,
        metrics_refresh,
        initial_scheduler,
        initial_queue,
    } = config;
    let WorkerSignals {
        shutdown,
        refresh,
        paused,
    } = signals;
    let slurm = record.backend == SubmissionBackend::Slurm;
    let mut scheduler = WorkerScheduler::new(
        initial_scheduler,
        initial_queue,
        crate::time_util::unix_timestamp_now(),
        Instant::now(),
    );
    let mut terminal_confirmed = scheduler.status.terminal;
    // The UI thread fetched the initial snapshot synchronously, so the state
    // and scheduler timers start now; telemetry is fetched immediately.
    let mut last_scheduler = Instant::now();
    let mut last_state = Instant::now();
    let mut last_metrics: Option<Instant> = None;
    let mut last_sstat_attempt: Option<Instant> = None;
    let mut final_metrics_sent = false;
    while !shutdown.load(Ordering::Relaxed) {
        if paused.load(Ordering::SeqCst) {
            std::thread::sleep(WORKER_POLL_INTERVAL);
            continue;
        }
        let forced = refresh.swap(false, Ordering::SeqCst);
        let mut state_due = forced || last_state.elapsed() >= cadence.local_state;

        let scheduler_due = !terminal_confirmed
            && last_scheduler.elapsed()
                >= cadence.scheduler_interval(
                    &scheduler.status,
                    scheduler.pending_since.map(|at| at.elapsed()),
                );
        if slurm && (forced || scheduler_due) {
            if !send(&tx, WatchWorkerMsg::Probe(ProbeEvent::Started)) {
                return;
            }
            let (raw, queue) = probe_scheduler_status_with_queue_diagnostics(
                &record.job_id,
                &stats_options.scheduler,
            );
            if shutdown.load(Ordering::Relaxed) {
                return;
            }
            let error = scheduler.apply_probe(
                raw,
                queue,
                record.submitted_at,
                crate::time_util::unix_timestamp_now(),
                Instant::now(),
            );
            terminal_confirmed = scheduler.status.terminal;
            last_scheduler = Instant::now();
            state_due = true;
            if !send(&tx, WatchWorkerMsg::Probe(ProbeEvent::Finished { error })) {
                return;
            }
        }

        if state_due {
            let snapshot = build_ps_snapshot_with_status(
                &record.compose_file,
                Some(&record.job_id),
                &stats_options.scheduler,
                Some((scheduler.status.clone(), scheduler.queue.clone())),
            );
            if !slurm && let Ok(snapshot) = &snapshot {
                terminal_confirmed = snapshot.scheduler.terminal;
                scheduler.status = snapshot.scheduler.clone();
                scheduler.queue = None;
            }
            last_state = Instant::now();
            let message = snapshot.map(Box::new).map_err(|err| format!("{err:#}"));
            if !send(&tx, WatchWorkerMsg::Snapshot(message)) {
                return;
            }
            if shutdown.load(Ordering::Relaxed) {
                return;
            }
        }

        let queued = JobState::parse(&scheduler.status.state) == JobState::Pending;
        if !queued
            && !final_metrics_sent
            && metrics_refresh_due(
                Instant::now(),
                forced,
                last_metrics,
                metrics_refresh,
                last_sstat_attempt,
            )
        {
            let stats = build_stats_snapshot_with_status(
                &record.compose_file,
                Some(&record.job_id),
                &stats_options,
                Some(scheduler.status.clone()),
            );
            let finished = Instant::now();
            if stats_may_have_run_sstat(slurm, &stats) {
                last_sstat_attempt = Some(finished);
            }
            let running = !scheduler.status.terminal;
            let telemetry = stats.ok().and_then(|stats| {
                watch_telemetry_from_stats(&stats, crate::time_util::unix_timestamp_now(), running)
            });
            last_metrics = Some(finished);
            final_metrics_sent = terminal_confirmed;
            if !send(&tx, WatchWorkerMsg::Telemetry(telemetry.map(Box::new))) {
                return;
            }
        }
        std::thread::sleep(WORKER_POLL_INTERVAL);
    }
}

// ---------------------------------------------------------------------------
// Liveness
// ---------------------------------------------------------------------------

/// Freshness of the scheduler (or, for local jobs, runtime-state) source.
#[derive(Debug, Clone, Default)]
struct SourceLiveness {
    last_ok: Option<Instant>,
    in_flight_since: Option<Instant>,
    last_error: Option<String>,
}

impl SourceLiveness {
    fn record(&mut self, event: ProbeEvent, at: Instant) {
        match event {
            ProbeEvent::Started => self.in_flight_since = Some(at),
            ProbeEvent::Finished { error } => {
                self.in_flight_since = None;
                match error {
                    Some(error) => self.last_error = Some(error),
                    None => {
                        self.last_error = None;
                        self.last_ok = Some(at);
                    }
                }
            }
        }
    }

    fn badge(&self, label: &'static str, now: Instant) -> LivenessBadge {
        let state = match (self.in_flight_since, &self.last_error, self.last_ok) {
            (Some(since), _, _) if now.saturating_duration_since(since) >= BUSY_BADGE_AFTER => {
                LivenessState::Busy {
                    seconds: now.saturating_duration_since(since).as_secs(),
                }
            }
            (_, Some(error), _) => LivenessState::Failed {
                reason: short_probe_reason(error),
            },
            (_, None, Some(ok)) => LivenessState::Ok {
                age_seconds: now.saturating_duration_since(ok).as_secs(),
            },
            _ => LivenessState::Waiting,
        };
        LivenessBadge {
            label,
            state,
            data_age_seconds: self
                .last_ok
                .map(|ok| now.saturating_duration_since(ok).as_secs()),
        }
    }
}

/// Header badge describing how fresh the scheduler data is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LivenessBadge {
    pub(crate) label: &'static str,
    pub(crate) state: LivenessState,
    /// Seconds since the last successful refresh, if one ever succeeded.
    pub(crate) data_age_seconds: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LivenessState {
    /// Last probe succeeded this many seconds ago.
    Ok { age_seconds: u64 },
    /// A probe has been running for this many seconds.
    Busy { seconds: u64 },
    /// The last probe failed.
    Failed { reason: String },
    /// No probe has completed yet.
    Waiting,
}

fn short_probe_reason(detail: &str) -> String {
    let lower = detail.to_ascii_lowercase();
    if lower.contains("timed out") || lower.contains("timeout") {
        "timeout".to_string()
    } else if lower.contains("not found") || lower.contains("no such file") {
        "not found".to_string()
    } else {
        "unavailable".to_string()
    }
}

// ---------------------------------------------------------------------------
// Tracked jobs (jobs strip and picker)
// ---------------------------------------------------------------------------

/// Coarse state of a listed job. Other jobs are classified from their
/// runtime `state.json` (never a scheduler call); the watched job uses the
/// live snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ListedJobState {
    Running,
    Pending,
    Completed,
    Failed,
    Unknown,
}

impl ListedJobState {
    fn classify(state: &str, failed: bool) -> Self {
        let parsed = JobState::parse(state);
        if failed || (parsed.is_terminal() && !parsed.is_success()) {
            Self::Failed
        } else if parsed.is_success() {
            Self::Completed
        } else if matches!(
            parsed,
            JobState::Pending | JobState::Configuring | JobState::WaitingForScheduler
        ) {
            Self::Pending
        } else if parsed.is_live() {
            Self::Running
        } else {
            Self::Unknown
        }
    }

    fn glyph(self, g: &Glyphs) -> &'static str {
        match self {
            Self::Running => g.active,
            Self::Pending => g.starting,
            Self::Completed => g.ok,
            Self::Failed => g.warn,
            Self::Unknown => g.dot,
        }
    }

    fn styled(self, style: &StyleContext, text: &str) -> String {
        match self {
            Self::Running | Self::Completed => style.success(text),
            Self::Pending => style.warning(text),
            Self::Failed => style.danger(text),
            Self::Unknown => style.muted(text),
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Pending => "pending",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }
}

/// One tracked job offered by the jobs strip and picker.
#[derive(Debug, Clone)]
pub(crate) struct ListedJob {
    pub(crate) record: SubmissionRecord,
    /// `x-slurm.job_name`, the compose `name`, or the compose file stem.
    pub(crate) name: String,
    pub(crate) state: ListedJobState,
}

/// Display name of a job: the spec's job name, else the compose file stem.
fn job_display_name(record: &SubmissionRecord) -> String {
    build_service_graph(record, &[])
        .job_name
        .filter(|name| !name.trim().is_empty())
        .unwrap_or_else(|| {
            record
                .compose_file
                .file_stem()
                .map(|stem| stem.to_string_lossy().into_owned())
                .unwrap_or_else(|| "job".to_string())
        })
}

fn listed_job(record: SubmissionRecord, archive_root: Option<&Path>) -> ListedJob {
    let state = load_runtime_state_bounded(&record, archive_root)
        .and_then(|state| state.job_status)
        .map_or(ListedJobState::Unknown, |status| {
            ListedJobState::classify(&status, false)
        });
    ListedJob {
        name: job_display_name(&record),
        state,
        record,
    }
}

/// Dependency graph of the watched job. Every service row appears in it,
/// even when the spec cannot be read.
fn watch_service_graph(record: &SubmissionRecord, snapshot: &PsSnapshot) -> ServiceGraph {
    let names = snapshot
        .services
        .iter()
        .map(|row| row.service_name.clone())
        .collect::<Vec<_>>();
    build_service_graph(record, &names)
}

/// Maximum 1-level sibling directories inspected under the compose directory's
/// parent when populating the live jobs strip.
const MAX_SIBLING_DIRS_SCANNED: usize = 128;

/// Resolves the directory containing `current.compose_file`, handling relative
/// compose paths (where `Path::parent` can return `Some("")`) by anchoring them
/// on `current.submit_dir`, and canonicalizing symlinks when possible.
fn resolved_compose_dir(current: &SubmissionRecord) -> PathBuf {
    let raw = if current.compose_file.is_absolute() {
        current
            .compose_file
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .map(Path::to_path_buf)
    } else {
        let joined = if !current.submit_dir.as_os_str().is_empty() {
            current.submit_dir.join(&current.compose_file)
        } else {
            current.compose_file.clone()
        };
        joined
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .map(Path::to_path_buf)
    };
    let dir = raw.unwrap_or_else(|| current.submit_dir.clone());
    std::fs::canonicalize(&dir).unwrap_or(dir)
}

/// True when `parent` is a scoped workspace directory whose immediate sibling
/// directories may be scanned for tracked jobs (excluding filesystem roots,
/// `$HOME`, and shared system temp directories).
fn is_safe_sibling_parent(parent: &Path) -> bool {
    if parent.parent().is_none() {
        return false;
    }
    let canonical = std::fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf());
    if canonical.parent().is_none() {
        return false;
    }
    if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
        let canonical_home = std::fs::canonicalize(&home).unwrap_or(home);
        if canonical == canonical_home {
            return false;
        }
    }
    for tmp in [
        std::env::temp_dir(),
        PathBuf::from("/tmp"),
        PathBuf::from("/var/tmp"),
    ] {
        let canonical_tmp = std::fs::canonicalize(&tmp).unwrap_or(tmp);
        if canonical == canonical_tmp {
            return false;
        }
    }
    true
}

/// Lists the most recent tracked jobs next to `current`, newest first. Live
/// mode inspects `current`'s compose directory plus bounded 1-level sibling
/// compose directories under a scoped parent (avoiding unbounded recursive
/// walks over monorepos or network storage); archive mode reads the records
/// bundled under the archive root. Unreadable records are skipped; `current`
/// is always included.
fn discover_jobs(current: &SubmissionRecord, archive_root: Option<&Path>) -> Vec<ListedJob> {
    let mut jobs = match archive_root {
        Some(root) => archive_job_ids(root)
            .into_iter()
            .filter_map(|id| load_submission_record_from_archive_root(root, Some(&id)).ok())
            .map(|record| listed_job(record, Some(root)))
            .collect::<Vec<_>>(),
        None => {
            let compose_dir = resolved_compose_dir(current);
            let mut candidate_dirs = vec![compose_dir.clone()];
            if let Some(parent) = compose_dir.parent()
                && is_safe_sibling_parent(parent)
                && let Ok(entries) = std::fs::read_dir(parent)
            {
                let mut siblings: Vec<PathBuf> = entries
                    .flatten()
                    .take(MAX_SIBLING_DIRS_SCANNED)
                    .filter(|entry| entry.file_type().is_ok_and(|ft| ft.is_dir()))
                    .map(|entry| entry.path())
                    .filter(|dir| {
                        let canonical = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.clone());
                        canonical != compose_dir
                            && dir.join(crate::tracked_paths::METADATA_DIR_NAME).is_dir()
                    })
                    .collect();
                siblings.sort();
                candidate_dirs.extend(siblings);
            }
            let mut found = Vec::new();
            for dir in candidate_dirs {
                let probe_compose = dir.join("compose.yaml");
                for id in archive_job_ids(&dir) {
                    if let Ok(record) = load_submission_record(&probe_compose, Some(&id)) {
                        found.push(listed_job(record, None));
                    }
                }
            }
            found
        }
    };
    jobs.sort_by(|left, right| {
        right
            .record
            .submitted_at
            .cmp(&left.record.submitted_at)
            .then_with(|| right.record.job_id.cmp(&left.record.job_id))
    });
    jobs.dedup_by(|left, right| left.record.job_id == right.record.job_id);
    jobs.truncate(MAX_LISTED_JOBS);
    if !jobs.iter().any(|job| job.record.job_id == current.job_id) {
        jobs.insert(0, listed_job(current.clone(), archive_root));
        jobs.truncate(MAX_LISTED_JOBS.max(1));
    }
    jobs
}

/// Jobs offered by the jobs strip in a live session. When quitting stops
/// the watched job (dev mode), switching away would leave `q` stopping a
/// job other than the one on screen, so that session watches its job only.
fn switchable_jobs(record: &SubmissionRecord, quit_action: QuitAction) -> Vec<ListedJob> {
    match quit_action {
        QuitAction::Detach => discover_jobs(record, None),
        QuitAction::StopJob => Vec::new(),
    }
}

/// Job ids of the records bundled in an archive root (`.hpc-compose/jobs/*.json`,
/// `jobs/*.json`, and `<id>/record.json` layouts).
fn archive_job_ids(root: &Path) -> Vec<String> {
    let mut ids = Vec::new();
    let meta = root.join(crate::tracked_paths::METADATA_DIR_NAME);
    for jobs_dir in [
        meta.join(crate::tracked_paths::JOBS_DIR_NAME),
        root.join(crate::tracked_paths::JOBS_DIR_NAME),
    ] {
        if let Ok(entries) = std::fs::read_dir(&jobs_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_file()
                    && path.extension().and_then(OsStr::to_str) == Some("json")
                    && let Some(stem) = path.file_stem().and_then(OsStr::to_str)
                {
                    ids.push(stem.to_string());
                }
            }
        }
    }
    for dir in [meta.as_path(), root] {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                if entry.path().join("record.json").is_file()
                    && let Some(name) = entry.file_name().to_str()
                {
                    ids.push(name.to_string());
                }
            }
        }
    }
    ids.sort();
    ids.dedup();
    ids
}

/// The outcome to report for `status`: detached while the job runs, else
/// its terminal result.
fn outcome_for_status(status: &SchedulerStatus) -> WatchOutcome {
    let status = status.clone();
    if !status.terminal {
        WatchOutcome::Interrupted(status)
    } else if status.failed {
        WatchOutcome::Failed(status)
    } else {
        WatchOutcome::Completed(status)
    }
}

// ---------------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------------

pub(crate) fn can_use_watch_ui() -> bool {
    let term = std::env::var("TERM").ok();
    watch_ui_available(
        force_watch_ui(),
        disable_watch_ui(),
        term.as_deref(),
        io::stdin().is_terminal(),
        io::stdout().is_terminal(),
    )
}

pub(crate) fn watch_ui_disabled() -> bool {
    disable_watch_ui()
}

pub(crate) fn run_watch_ui(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    initial_service: Option<&str>,
    lines: usize,
    hold_on_exit: HoldOnExit,
    prefs: WatchPrefs,
) -> Result<WatchOutcome> {
    if disable_watch_ui() {
        bail!("watch UI disabled by {DISABLE_WATCH_UI_ENV}");
    }
    // The initial scheduler probe may block until the configured command
    // timeout. Resolve it before raw/alternate-screen entry so a slow login node
    // leaves the user's ordinary terminal visible and normally interruptible.
    let initial_snapshot = build_ps_snapshot(&record.compose_file, Some(&record.job_id), options)?;
    // Ctrl-C during that probe must not be swallowed by raw mode.
    if let Some(outcome) = startup_interrupt_outcome(&initial_snapshot.scheduler) {
        return Ok(outcome);
    }
    let style = prefs.resolved_style(StyleContext::stdout());
    let service_graph = Some(watch_service_graph(record, &initial_snapshot));
    let jobs = switchable_jobs(record, prefs.quit_action);
    let guard = TerminalGuard::enter(prefs.mouse)?;
    let mut events = TerminalEventSource;
    let result = run_watch_ui_loop(
        record,
        options,
        WatchLoopConfig {
            initial_snapshot,
            initial_telemetry: None,
            initial_service,
            lines,
            hold_on_exit,
            prefs,
            style,
            service_graph,
            jobs,
        },
        &mut events,
    );
    drop(guard);
    let result = finish_post_entry_result(result)?;
    print_exit_log_tail(result.exit_tail.as_ref(), &style);
    if let Some(command) = result.command_hint {
        println!("next command: {command}");
    }
    Ok(result.outcome)
}

/// Opens the watch TUI in offline read-only archive replay mode (`watch --archive-root`).
/// Spawns zero background scheduler probe threads and holds until `q`.
pub(crate) fn run_watch_archive_ui(
    initial_snapshot: PsSnapshot,
    initial_stats: Option<&StatsSnapshot>,
    initial_service: Option<&str>,
    lines: usize,
    mut prefs: WatchPrefs,
) -> Result<WatchOutcome> {
    if disable_watch_ui() {
        bail!("watch UI disabled by {DISABLE_WATCH_UI_ENV}");
    }
    prefs.archive_mode = true;
    prefs.readonly = true;
    let style = prefs.resolved_style(StyleContext::stdout());
    let record = initial_snapshot.record.clone();
    let initial_telemetry = initial_stats.and_then(|stats| {
        watch_telemetry_from_stats(stats, crate::time_util::unix_timestamp_now(), false)
    });
    let service_graph = Some(watch_service_graph(&record, &initial_snapshot));
    let jobs = prefs
        .archive_root
        .as_deref()
        .map(|root| discover_jobs(&record, Some(root)))
        .unwrap_or_default();
    let guard = TerminalGuard::enter(prefs.mouse)?;
    let mut events = TerminalEventSource;
    let result = run_watch_ui_loop(
        &record,
        &SchedulerOptions::default(),
        WatchLoopConfig {
            initial_snapshot,
            initial_telemetry,
            initial_service,
            lines,
            hold_on_exit: HoldOnExit::Always,
            prefs,
            style,
            service_graph,
            jobs,
        },
        &mut events,
    );
    drop(guard);
    let result = finish_post_entry_result(result)?;
    if let Some(command) = result.command_hint {
        println!("next command: {command}");
    }
    Ok(result.outcome)
}

/// Outcome for a Ctrl-C that arrived before the watch UI took the terminal
/// (typically during a slow initial scheduler probe), or `None` without one.
/// Like the line-mode watcher, it detaches from a live job and reports a job
/// that already finished with its terminal outcome; either way the alternate
/// screen is never entered.
fn startup_interrupt_outcome(status: &SchedulerStatus) -> Option<WatchOutcome> {
    crate::interrupt::is_interrupted().then(|| outcome_for_status(status))
}

/// Lines printed after leaving the alternate screen so the end of the
/// service's output is not lost with it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ExitLogTail {
    service: String,
    lines: Vec<String>,
}

fn exit_log_tail_lines(tail: &ExitLogTail, style: &StyleContext) -> Vec<String> {
    if tail.lines.is_empty() {
        return Vec::new();
    }
    let mut out = vec![style.heading(&format!(
        "Last log lines ({}):",
        sanitize_plain_text(&tail.service)
    ))];
    for line in &tail.lines {
        if style.color() && line.contains('\x1b') {
            out.push(format!("  {line}{ANSI_RESET_ALL}"));
        } else {
            out.push(format!("  {}", strip_ansi(line)));
        }
    }
    out
}

fn print_exit_log_tail(tail: Option<&ExitLogTail>, style: &StyleContext) {
    let Some(tail) = tail else {
        return;
    };
    for line in exit_log_tail_lines(tail, style) {
        println!("{line}");
    }
}

#[derive(Debug)]
struct WatchLoopResult {
    outcome: WatchOutcome,
    command_hint: Option<String>,
    exit_tail: Option<ExitLogTail>,
    /// State captured when the loop exited; tests assert on this without a TTY.
    #[cfg_attr(not(test), allow(dead_code))]
    state: WatchExitState,
}

/// UI state at loop exit (test observability).
#[derive(Debug, Clone)]
#[cfg_attr(not(test), allow(dead_code))]
struct WatchExitState {
    selected_service: Option<String>,
    filter: Option<String>,
    log_view_mode: LogViewMode,
    log_query: Option<String>,
    log_wrap: bool,
    sort_mode: ServiceSort,
    show_detail: bool,
    show_help: bool,
    show_evidence: bool,
    input_mode: InputMode,
    band_mode: BandMode,
    focus: PaneFocus,
    zoomed: bool,
    mouse_enabled: bool,
    follow_logs: bool,
    log_scroll: usize,
    log_cursor: Option<usize>,
    notice: Option<String>,
    show_dag: bool,
    show_files: bool,
    /// Job watched when the loop exited (differs after `<`, `>`, or `J`).
    job_id: String,
}

struct WatchLoopConfig<'a> {
    initial_snapshot: PsSnapshot,
    initial_telemetry: Option<WatchTelemetry>,
    initial_service: Option<&'a str>,
    lines: usize,
    hold_on_exit: HoldOnExit,
    prefs: WatchPrefs,
    style: StyleContext,
    /// Dependency graph of the watched job, when its spec is readable.
    service_graph: Option<ServiceGraph>,
    /// Tracked jobs for the jobs strip and picker (empty disables both).
    jobs: Vec<ListedJob>,
}

/// Side effects a key press asks the loop to perform with terminal access.
#[derive(Debug, Clone, PartialEq, Eq)]
enum InputEffect {
    None,
    Exit(WatchOutcome),
    Redraw,
    OpenPager(PathBuf),
    SetMouse(bool),
    /// Watch the job at this index of the jobs list instead.
    SwitchJob(usize),
}

/// Log pane geometry from the last render, used to clamp and page scrolling.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct LogViewport {
    /// Rows available for log lines.
    visible_rows: usize,
    /// Display rows of the whole buffer (after wrapping).
    total_rows: usize,
    /// Index of the first line with a visible row.
    first_line: usize,
    /// One past the index of the last line with a visible row.
    end_line: usize,
    /// Cells available for log text (used to count wrapped rows).
    text_width: usize,
}

impl LogViewport {
    fn max_scroll(&self) -> usize {
        self.total_rows.saturating_sub(self.visible_rows)
    }

    fn page_rows(&self) -> usize {
        if self.visible_rows > 0 {
            self.visible_rows
        } else {
            FALLBACK_PAGE_ROWS
        }
    }
}

struct RenderedFrame {
    text: String,
    log_view: LogViewport,
}

/// State saved when a search prompt opens, restored on `Esc`.
#[derive(Debug, Clone)]
struct SearchSaved {
    value: Option<String>,
    follow: bool,
    scroll: usize,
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
struct WatchSession<'r> {
    record: &'r SubmissionRecord,
    seed_lines: usize,
    hold_on_exit: HoldOnExit,
    quit_action: QuitAction,
    readonly: bool,
    archive_mode: bool,
    hint_context: HintContext,
    style: StyleContext,
    snapshot: PsSnapshot,
    selected_index: usize,
    filter: Option<String>,
    sort_mode: ServiceSort,
    selected_log: ServiceLog,
    all_logs: Option<AllLogs>,
    log_view_mode: LogViewMode,
    telemetry: Option<WatchTelemetry>,
    telemetry_history: Vec<TelemetryTickSample>,
    /// Raw sampler ticks of the last 15 minutes, oldest first.
    telemetry_recent: Vec<TelemetryTickSample>,
    /// Window the telemetry charts show (`t`).
    telemetry_window: TelemetryWindow,
    /// Tail reader of the sampler files; `None` in archive replay and once
    /// the finished run is loaded.
    sampler_tail: Option<SamplerTail>,
    /// The tail reader handed out a tick, so worker refreshes no longer
    /// feed the history.
    tail_has_data: bool,
    /// Shared derivation of the finished or archived run, loaded once.
    finished_run: Option<FinishedRun>,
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
    terminal_summary_loaded: bool,
    stats_options: StatsOptions,
    liveness: SourceLiveness,
    status_error: Option<String>,
    log_error: Option<String>,
    show_help: bool,
    show_detail: bool,
    show_evidence: bool,
    band_mode: BandMode,
    input_mode: InputMode,
    pending_confirm_service: Option<String>,
    search_buffer: String,
    search_saved: Option<SearchSaved>,
    follow_logs: bool,
    log_scroll: usize,
    log_query: Option<String>,
    log_wrap: bool,
    log_cursor: Option<usize>,
    unseen_while_paused: usize,
    notice: Option<String>,
    notice_until: Option<Instant>,
    focus: PaneFocus,
    zoomed: bool,
    mouse_enabled: bool,
    terminal_outcome: Option<WatchOutcome>,
    command_hint: Option<String>,
    log_view: LogViewport,
    refresh_flag: Arc<AtomicBool>,
    service_graph: Option<ServiceGraph>,
    jobs: Vec<ListedJob>,
    job_picker_index: usize,
    show_dag: bool,
    show_files: bool,
    files_inventory: Option<JobFilesInventory>,
    archive_root: Option<PathBuf>,
    /// Preferences the session started with, carried into job switches.
    prefs: WatchPrefs,
}

/// Reorders services so dependencies come before their dependents (graph
/// layer, then declaration order). Services the graph does not know keep
/// their relative order at the end.
fn order_services_topologically(services: &mut [PsServiceRow], graph: Option<&ServiceGraph>) {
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
    fn new(
        record: &'r SubmissionRecord,
        config: WatchLoopConfig<'_>,
        stats_options: StatsOptions,
        refresh_flag: Arc<AtomicBool>,
    ) -> Result<Self> {
        let WatchLoopConfig {
            initial_snapshot: mut snapshot,
            initial_telemetry,
            initial_service,
            lines,
            hold_on_exit,
            prefs,
            style,
            service_graph,
            jobs,
        } = config;
        order_services_topologically(&mut snapshot.services, service_graph.as_ref());
        let mut jobs = jobs;
        if let Some(job) = jobs
            .iter_mut()
            .find(|job| job.record.job_id == record.job_id)
        {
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
        let mut sampler_tail = None;
        let mut tail_has_data = false;
        let finished_run = if archive_mode {
            load_finished_run(record, prefs.archive_root.as_deref())
        } else {
            None
        };
        match &finished_run {
            Some(run) => (telemetry_history, telemetry_recent) = finished_run_history(run),
            None if !archive_mode => {
                // The first poll reads what the sampler wrote so far.
                let mut tail = SamplerTail::new(record.clone());
                for tick in tail.poll(snapshot.scheduler.terminal) {
                    tail_has_data = true;
                    push_telemetry_sample(&mut telemetry_history, tick.clone());
                    push_recent_sample(&mut telemetry_recent, tick);
                }
                sampler_tail = Some(tail);
            }
            None => {}
        }
        if telemetry_history.is_empty()
            && let Some(telemetry) = initial_telemetry.as_ref()
        {
            telemetry_history.push(telemetry.to_tick_sample());
        }
        let gpu_requested = spec_requests_gpu(record);
        let terminal_summary_loaded = initial_telemetry
            .as_ref()
            .and_then(|t| t.terminal_summary.as_ref())
            .is_some();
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
            selected_index,
            filter: None,
            sort_mode,
            selected_log,
            all_logs: None,
            log_view_mode: LogViewMode::Selected,
            telemetry: initial_telemetry,
            telemetry_history,
            telemetry_recent,
            telemetry_window: TelemetryWindow::default(),
            sampler_tail,
            tail_has_data,
            finished_run,
            live_findings: Vec::new(),
            live_findings_stale: true,
            live_findings_at: None,
            declared_idle: Vec::new(),
            declared_idle_at: None,
            gpu_requested,
            terminal_summary_loaded,
            stats_options,
            liveness,
            status_error: None,
            log_error: None,
            show_help: false,
            show_detail: false,
            show_evidence: false,
            band_mode: BandMode::Auto,
            input_mode: InputMode::Normal,
            pending_confirm_service: None,
            search_buffer: String::new(),
            search_saved: None,
            follow_logs: true,
            log_scroll: 0,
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
            refresh_flag,
            service_graph,
            jobs,
            job_picker_index: 0,
            show_dag: false,
            show_files: false,
            files_inventory: None,
            archive_root: prefs.archive_root.clone(),
            prefs,
        })
    }

    /// Index of the watched job in the jobs list.
    fn current_job_index(&self) -> Option<usize> {
        self.jobs
            .iter()
            .position(|job| job.record.job_id == self.record.job_id)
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
        let total = lines.len() + partials.len();
        if total == 0 {
            return Err("no log lines yet");
        }
        let index = self.log_cursor.unwrap_or(total - 1).min(total - 1);
        let line = strip_ansi(log_line_at(lines, partials, index));
        let line = skip_cells(&line, self.log_prefix_cells())
            .trim_end()
            .to_string();
        Ok((line, "log line"))
    }

    fn handle_copy_key(&mut self, key: CopyKey) {
        self.input_mode = InputMode::Normal;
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

    fn set_notice(&mut self, message: impl Into<String>) {
        self.notice = Some(message.into());
        self.notice_until = Some(Instant::now() + NOTICE_DURATION);
    }

    /// Expires the transient notice; returns whether the view changed.
    fn expire_notice(&mut self, now: Instant) -> bool {
        if self.notice_until.is_some_and(|deadline| now >= deadline) {
            self.notice = None;
            self.notice_until = None;
            return true;
        }
        false
    }

    fn reset_log_view(&mut self) {
        self.follow_logs = true;
        self.log_scroll = 0;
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
        let name = self.selected_name();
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
    fn apply_worker(&mut self, drained: DrainedWorker, now: Instant) -> bool {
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
                    self.apply_snapshot(*snapshot);
                    self.status_error = None;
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
        if let Some(telemetry) = drained.telemetry {
            let mut telemetry = telemetry.map(|boxed| *boxed);
            // Preserve a latched one-shot terminal summary across subsequent ticks.
            if let (Some(incoming), Some(existing_summary)) = (
                telemetry.as_mut(),
                self.telemetry
                    .as_ref()
                    .and_then(|t| t.terminal_summary.clone()),
            ) && incoming.terminal_summary.is_none()
            {
                incoming.terminal_summary = Some(existing_summary);
            }
            // Without sampler files (an `sstat`-only job), the refreshes are
            // the only history there is.
            if let Some(ref sample_src) = telemetry
                && !self.tail_has_data
                && self.finished_run.is_none()
            {
                push_telemetry_sample(&mut self.telemetry_history, sample_src.to_tick_sample());
                self.live_findings_stale = true;
            }
            if self.telemetry != telemetry {
                self.telemetry = telemetry;
                changed = true;
            }
        }
        changed
    }

    fn badge(&self, now: Instant) -> LivenessBadge {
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

    /// Reads new complete sampler ticks into the whole-run history and the
    /// recent window; returns whether any arrived.
    fn poll_sampler_tail(&mut self) -> bool {
        let Some(tail) = self.sampler_tail.as_mut() else {
            return false;
        };
        let ticks = tail.poll(self.snapshot.scheduler.terminal);
        if ticks.is_empty() {
            return false;
        }
        if !self.tail_has_data {
            // Refresh-built buckets carry no per-device readings; the
            // sampler's own ticks replace them.
            self.telemetry_history.clear();
            self.tail_has_data = true;
        }
        for tick in ticks {
            push_telemetry_sample(&mut self.telemetry_history, tick.clone());
            push_recent_sample(&mut self.telemetry_recent, tick);
        }
        self.live_findings_stale = true;
        true
    }

    /// Recomputes the live pattern findings when the history grew, at most
    /// every [`LIVE_FINDINGS_INTERVAL`]; returns whether they changed.
    fn refresh_live_findings(&mut self, now: Instant) -> bool {
        if self.finished_run.is_some()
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
    /// series replace the live history and the tail reader stops.
    fn adopt_finished_run(&mut self, run: FinishedRun) {
        (self.telemetry_history, self.telemetry_recent) = finished_run_history(&run);
        self.sampler_tail = None;
        self.live_findings.clear();
        self.finished_run = Some(run);
    }

    /// Tails log files; returns whether the view changed.
    fn tail_logs(&mut self) -> bool {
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
    fn check_terminal(&mut self) -> Option<WatchOutcome> {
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
            self.filter = None;
            let fallback = self.selected_index;
            self.select_service(Some(&failed), fallback);
            self.focus = PaneFocus::Services;
        }
        if should_hold_on_exit(self.hold_on_exit, &outcome) {
            self.load_terminal_summary_once();
            self.terminal_outcome = Some(outcome);
            None
        } else {
            Some(outcome)
        }
    }

    fn load_terminal_summary_once(&mut self) {
        if self.terminal_summary_loaded || self.archive_mode {
            return;
        }
        self.terminal_summary_loaded = true;
        // Pick up the last ticks before the files are read as a whole.
        self.poll_sampler_tail();
        if let Some(run) = load_finished_run(self.record, None) {
            self.adopt_finished_run(run);
            return;
        }
        let mut opts = self.stats_options.clone();
        opts.summary = true;
        if let Ok(stats) = build_stats_snapshot_with_status(
            &self.record.compose_file,
            Some(&self.record.job_id),
            &opts,
            Some(self.snapshot.scheduler.clone()),
        ) {
            let now = crate::time_util::unix_timestamp_now();
            let coverages = self
                .telemetry
                .as_ref()
                .map(|t| t.collector_coverages.as_slice())
                .unwrap_or(&[]);
            let expected_nodes = self
                .telemetry
                .as_ref()
                .map_or(1, |t| t.expected_nodes.max(1) as u32);
            if let Some(summary) =
                watch_terminal_summary_from_stats(&stats, coverages, expected_nodes)
            {
                match self.telemetry.as_mut() {
                    Some(telemetry) => telemetry.terminal_summary = Some(summary),
                    None => self.telemetry = watch_telemetry_from_stats(&stats, now, false),
                }
            }
        }
    }

    fn frame(
        &self,
        width: usize,
        height: usize,
        now: u64,
        walltime: Option<&WalltimeProgress>,
        badge: &LivenessBadge,
    ) -> RenderedFrame {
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
        let gpu_primary = gpu_is_primary(&self.telemetry_history);
        let newest_tick_ts = self
            .telemetry_history
            .last()
            .and_then(TelemetryTickSample::newest_at);
        let current_ts = (!self.snapshot.scheduler.terminal && !self.archive_mode)
            .then_some(now)
            .max(newest_tick_ts);
        let telemetry_max_node_gap_s = self.sampler_tail.as_ref().map_or(0, |tail| {
            tail.max_per_node_gap_seconds(gpu_primary, current_ts)
        });
        render_watch_frame_model(
            &WatchFrameModel {
                snapshot: &self.snapshot,
                selected_index: self.selected_index,
                walltime_progress: walltime,
                log_lines,
                log_partials,
                log_prefix_cells: self.log_prefix_cells(),
                follow_logs: self.follow_logs,
                log_scroll: self.log_scroll,
                log_view_mode: self.log_view_mode,
                hold_state,
                telemetry: self.telemetry.as_ref(),
                telemetry_history: &self.telemetry_history,
                telemetry_recent: &self.telemetry_recent,
                telemetry_window: self.telemetry_window,
                telemetry_max_node_gap_s,
                finished: self.finished_run.as_ref(),
                live_findings: &self.live_findings,
                gpu_requested: self.gpu_requested,
                show_help: self.show_help,
                show_evidence: self.show_evidence,
                band_mode: self.band_mode,
                readonly: self.readonly,
                archive_mode: self.archive_mode,
                pending_confirm_service: self.pending_confirm_service.as_deref(),
                hint_context: &self.hint_context,
                filter: self.filter.as_deref(),
                search_buffer: &self.search_buffer,
                input_mode: self.input_mode,
                log_query: self.log_query.as_deref(),
                log_wrap: self.log_wrap,
                sort_mode: self.sort_mode,
                notice: self.notice.as_deref(),
                error_banner: error_banner.as_deref(),
                show_detail: self.show_detail,
                focus: self.focus,
                zoomed: self.zoomed,
                mouse_enabled: self.mouse_enabled,
                unseen_while_paused: self.unseen_while_paused,
                log_cursor: self.log_cursor,
                liveness: Some(badge),
                quit_action: self.quit_action,
                now,
                style: self.style,
                service_graph: self.service_graph.as_ref(),
                jobs: &self.jobs,
                job_picker_index: self.job_picker_index,
                show_dag: self.show_dag,
                show_files: self.show_files,
                files: self.files_inventory.as_ref(),
            },
            width,
            height,
        )
    }

    fn after_render(&mut self, view: LogViewport) {
        self.log_view = view;
        self.log_scroll = self.log_scroll.min(view.max_scroll());
    }

    fn handle_input(&mut self, input: WatchInput) -> InputEffect {
        match input {
            WatchInput::Search(key) => {
                if matches!(self.input_mode, InputMode::Search | InputMode::LogSearch) {
                    self.handle_search_key(key);
                }
                InputEffect::None
            }
            WatchInput::Confirm(key) => {
                if let InputMode::Confirm(action) = self.input_mode {
                    self.handle_confirm_key(action, key);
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
                | WatchKey::Redraw
                | WatchKey::ScrollUp
                | WatchKey::ScrollDown),
            ) => self.handle_key(key),
            WatchInput::Normal(_) if self.input_mode != InputMode::Normal => InputEffect::None,
            WatchInput::Normal(key) => self.handle_key(key),
        }
    }

    fn handle_confirm_key(&mut self, action: ConfirmAction, key: ConfirmKey) {
        self.input_mode = InputMode::Normal;
        let target_service = self.pending_confirm_service.take();
        match key {
            ConfirmKey::Cancel => {
                self.set_notice("cancelled");
            }
            ConfirmKey::Yes => match action {
                ConfirmAction::RestartService => {
                    if self.snapshot.scheduler.terminal {
                        self.set_notice("restart: job already terminal");
                    } else {
                        match target_service {
                            Some(service) => match request_service_restart(self.record, &service) {
                                Ok(_) => self.set_notice(format!("restart requested: {service}")),
                                Err(err) => self.set_notice(format!("restart failed: {err}")),
                            },
                            None => self.set_notice("restart: no service selected"),
                        }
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
                        match crate::runtime_control::write_graceful_stop_request_with_id(
                            &control_dir,
                        ) {
                            Ok(_) => self.set_notice(
                                "graceful stop requested (SIGTERM -> artifacts -> stage-out)",
                            ),
                            Err(err) => self.set_notice(format!("graceful stop failed: {err}")),
                        }
                    }
                }
            },
        }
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

    fn handle_key(&mut self, key: WatchKey) -> InputEffect {
        match key {
            WatchKey::Quit => {
                return InputEffect::Exit(self.terminal_outcome.clone().unwrap_or_else(|| {
                    WatchOutcome::Interrupted(self.snapshot.scheduler.clone())
                }));
            }
            WatchKey::Redraw => return InputEffect::Redraw,
            WatchKey::Help => self.show_help = !self.show_help,
            WatchKey::Escape => self.escape(),
            WatchKey::ShowDetail => {
                let open = !self.show_detail;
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
                match self.log_cursor {
                    Some(cursor) if !self.follow_logs => self.focus_log_line(cursor),
                    _ => self.log_scroll = 0,
                }
            }
            WatchKey::CycleSort => {
                let current = self.selected_name();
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
                self.close_overlays();
                self.show_evidence = open;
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
                    self.after_selection_change();
                }
            }
            WatchKey::Refresh => {
                if self.archive_mode {
                    self.set_notice("archive replay: live cluster actions disabled");
                } else {
                    self.refresh_flag.store(true, Ordering::SeqCst);
                    self.set_notice("refreshing scheduler state now");
                }
            }
            WatchKey::Yank => {
                self.show_help = false;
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
                if self.jobs.is_empty() {
                    self.set_notice("no tracked jobs found");
                } else {
                    self.job_picker_index = self.current_job_index().unwrap_or(0);
                    self.input_mode = InputMode::JobPicker;
                }
            }
            WatchKey::ToggleDag => {
                let open = !self.show_dag;
                self.close_overlays();
                self.show_dag = open;
            }
            WatchKey::ToggleFiles => {
                let open = !self.show_files;
                self.close_overlays();
                self.show_files = open;
                if self.show_files {
                    self.files_inventory = Some(self.load_files_inventory());
                }
            }
            WatchKey::DebugHint
            | WatchKey::LogsHint
            | WatchKey::StatsHint
            | WatchKey::ExportHint
            | WatchKey::ShellHint => {
                self.show_help = false;
                if key == WatchKey::ShellHint && self.archive_mode {
                    self.set_notice("archive replay: live cluster actions disabled");
                } else if key == WatchKey::ShellHint && self.selected_name().is_none() {
                    self.set_notice("shell hint: no service selected");
                } else {
                    let service = self.selected_name();
                    let command = command_hint_for_key_with_context(
                        key,
                        self.record,
                        service.as_deref(),
                        &self.hint_context,
                    );
                    let notice = match copy_to_clipboard(&command) {
                        Ok(()) => format!("sent to clipboard (OSC 52): {command}"),
                        Err(err) => format!("{command}  (copy failed: {err})"),
                    };
                    self.set_notice(notice);
                    self.command_hint = Some(command);
                }
            }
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
                if self.follow_logs {
                    self.follow_logs = false;
                } else {
                    self.reset_log_view();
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
                    self.after_selection_change();
                }
            }
        }
        InputEffect::None
    }

    /// `Esc`: close the topmost overlay, then clear search/filter, then unzoom.
    fn escape(&mut self) {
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
                // Resolve the selection under the filter before clearing it.
                let name = self.selected_name();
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

    fn request_restart(&mut self) {
        self.show_help = false;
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
        match self.selected_name() {
            None => self.set_notice("restart: no service selected"),
            Some(_) if !restart_supported(self.record) => {
                self.set_notice("restart: not supported for this job");
            }
            Some(service) => {
                self.pending_confirm_service = Some(service);
                self.input_mode = InputMode::Confirm(ConfirmAction::RestartService);
            }
        }
    }

    fn request_graceful_cancel(&mut self) {
        self.show_help = false;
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
                self.apply_search_buffer();
                self.input_mode = InputMode::Normal;
                self.search_saved = None;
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
                            self.log_cursor = saved.cursor;
                        }
                        InputMode::Search => {
                            let name = self.selected_name();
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
                let name = self.selected_name();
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
        self.log_scroll = total_rows.saturating_sub(visible).saturating_sub(top);
    }

    fn scroll_older(&mut self, rows: usize) {
        let max = self.log_view.max_scroll();
        if max == 0 {
            return;
        }
        self.follow_logs = false;
        self.log_scroll = self.log_scroll.saturating_add(rows).min(max);
    }

    fn scroll_newer(&mut self, rows: usize) {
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

    fn into_result(self, outcome: WatchOutcome) -> WatchLoopResult {
        let selected_service = self.selected_name();
        let exit_tail = (!self.selected_log.service_name.is_empty()).then(|| ExitLogTail {
            service: self.selected_log.service_name.clone(),
            lines: self.exit_tail_lines(),
        });
        WatchLoopResult {
            outcome,
            command_hint: self.command_hint,
            exit_tail,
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

fn log_line_at<'a>(lines: &'a [String], partials: &'a [String], index: usize) -> &'a str {
    if index < lines.len() {
        &lines[index]
    } else {
        partials
            .get(index - lines.len())
            .map(String::as_str)
            .unwrap_or("")
    }
}

fn line_matches_query(line: &str, query: &str) -> bool {
    !query.is_empty()
        && strip_ansi(line)
            .to_ascii_lowercase()
            .contains(&query.to_ascii_lowercase())
}

/// Runs watch sessions until the user quits. `<`, `>`, and the job picker
/// end the current session and start one for the chosen job; the terminal,
/// renderer, and display preferences carry over.
fn run_watch_ui_loop(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    config: WatchLoopConfig<'_>,
    events: &mut dyn WatchEventSource,
) -> Result<WatchLoopResult> {
    let mut renderer = FrameRenderer::new();
    let original_job = record.job_id.clone();
    let mut original_status = config.initial_snapshot.scheduler.clone();
    let mut record = record.clone();
    let mut config = config;
    let mut last_hint: Option<String> = None;
    loop {
        match run_watch_session(&record, options, config, events, &mut renderer)? {
            SessionEnd::Exit(result) => {
                let mut result = *result;
                if result.command_hint.is_none() {
                    result.command_hint = last_hint;
                }
                if record.job_id != original_job {
                    // The caller reports on the job it opened, not the one
                    // the user switched to.
                    result.outcome = outcome_for_status(&original_status);
                }
                return Ok(result);
            }
            SessionEnd::Switch(switch) => {
                let SessionSwitch {
                    record: next,
                    config: next_config,
                    previous_status,
                    command_hint,
                } = *switch;
                if record.job_id == original_job {
                    original_status = previous_status;
                }
                last_hint = command_hint.or(last_hint);
                record = next;
                config = next_config;
                renderer.invalidate();
            }
        }
    }
}

/// A finished session asking to watch another job.
struct SessionSwitch<'a> {
    record: SubmissionRecord,
    config: WatchLoopConfig<'a>,
    /// Last known scheduler state of the job being left.
    previous_status: SchedulerStatus,
    command_hint: Option<String>,
}

/// How a session ended. Both payloads are large, so both are boxed.
enum SessionEnd<'a> {
    Exit(Box<WatchLoopResult>),
    Switch(Box<SessionSwitch<'a>>),
}

/// Prepares the session for `target`: a fresh snapshot (an offline rebuild
/// in archive replay, one scheduler probe live), the carried-over display
/// preferences, and the jobs list with refreshed `state.json` states.
fn switch_config<'a>(
    session: &WatchSession<'_>,
    target: &SubmissionRecord,
    options: &SchedulerOptions,
) -> Result<WatchLoopConfig<'a>> {
    let mut prefs = session.prefs.clone();
    prefs.sort = session.sort_mode;
    prefs.wrap = session.log_wrap;
    prefs.mouse = session.mouse_enabled;
    let archive_root = session
        .archive_root
        .as_deref()
        .filter(|_| session.archive_mode);
    let (snapshot, telemetry) = if session.archive_mode {
        let snapshot =
            build_ps_snapshot_from_record(target.clone(), &SchedulerOptions::default(), true)?;
        let stats = build_stats_snapshot_from_record(
            target.clone(),
            &StatsOptions {
                scheduler: SchedulerOptions::default(),
                sstat_bin: prefs.sstat_bin.clone(),
                accounting: false,
                summary: true,
                by_phase: false,
                window: None,
            },
            true,
        )
        .ok();
        let telemetry = stats.and_then(|stats| {
            watch_telemetry_from_stats(&stats, crate::time_util::unix_timestamp_now(), false)
        });
        (snapshot, telemetry)
    } else {
        (
            build_ps_snapshot(&target.compose_file, Some(&target.job_id), options)?,
            None,
        )
    };
    let jobs = session
        .jobs
        .iter()
        .cloned()
        .map(|mut job| {
            if let Some(status) =
                load_runtime_state_bounded(&job.record, archive_root).and_then(|s| s.job_status)
            {
                job.state = ListedJobState::classify(&status, false);
            }
            job
        })
        .collect();
    Ok(WatchLoopConfig {
        service_graph: Some(watch_service_graph(target, &snapshot)),
        initial_snapshot: snapshot,
        initial_telemetry: telemetry,
        initial_service: None,
        lines: session.seed_lines,
        // The user picked this job explicitly: never close it on arrival.
        hold_on_exit: HoldOnExit::Always,
        prefs,
        style: session.style,
        jobs,
    })
}

fn run_watch_session<'a>(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    config: WatchLoopConfig<'_>,
    events: &mut dyn WatchEventSource,
    renderer: &mut FrameRenderer,
) -> Result<SessionEnd<'a>> {
    let refresh_flag = Arc::new(AtomicBool::new(false));
    let cadence = RefreshCadence::from_prefs(&config.prefs);
    let metrics_refresh = config.prefs.metrics_refresh;
    let stats_options = StatsOptions {
        scheduler: options.clone(),
        sstat_bin: config.prefs.sstat_bin.clone(),
        accounting: false,
        summary: false,
        by_phase: false,
        window: None,
    };
    let archive_mode = config.prefs.archive_mode;
    let initial_scheduler = config.initial_snapshot.scheduler.clone();
    let initial_queue = config.initial_snapshot.queue_diagnostics.clone();
    let mut session = WatchSession::new(
        record,
        config,
        stats_options.clone(),
        Arc::clone(&refresh_flag),
    )?;

    // Probes run on a background worker so the UI thread never blocks on a
    // scheduler command. In offline archive replay mode, no worker is spawned.
    let (worker_tx, worker_rx) = mpsc::channel::<WatchWorkerMsg>();
    let worker_shutdown = Arc::new(AtomicBool::new(false));
    let worker_paused = Arc::new(AtomicBool::new(false));
    let _worker = WatchWorker {
        shutdown: Arc::clone(&worker_shutdown),
        handle: if archive_mode {
            drop(worker_tx);
            None
        } else {
            Some({
                let worker_config = WorkerConfig {
                    record: record.clone(),
                    stats_options,
                    cadence,
                    metrics_refresh,
                    initial_scheduler,
                    initial_queue,
                };
                let signals = WorkerSignals {
                    shutdown: worker_shutdown,
                    refresh: Arc::clone(&refresh_flag),
                    paused: Arc::clone(&worker_paused),
                };
                std::thread::Builder::new()
                    .name("hpc-watch-probe".to_string())
                    .spawn(move || run_watch_worker(worker_config, worker_tx, signals))
                    .context("failed to spawn watch probe worker")?
            })
        },
    };

    // Redraw gate: the loop wakes every input tick, but the frame only changes
    // on worker data, log growth, input, a notice or badge change, a resize, or
    // the per-second clock. Idle wake-ups skip formatting entirely.
    let mut dirty = true;
    let mut last_tail = Instant::now();
    let mut last_walltime: Option<WalltimeProgress> = None;
    let mut last_badge: Option<LivenessBadge> = None;
    let mut last_now = 0u64;
    let mut last_render_size: Option<(usize, usize)> = None;

    let outcome = loop {
        if let Some(signum) = pending_terminal_signal() {
            return Err(anyhow::Error::new(WatchTerminatedBySignal { signum }));
        }
        let (drained, worker_disconnected) = drain_worker_channel(&worker_rx);
        dirty |= session.apply_worker(drained, Instant::now());
        if !archive_mode && worker_disconnected {
            bail!("watch probe worker stopped unexpectedly");
        }
        if last_tail.elapsed() >= LOG_TAIL_INTERVAL {
            last_tail = Instant::now();
            dirty |= session.tail_logs();
            dirty |= session.poll_sampler_tail();
        }
        dirty |= session.refresh_live_findings(Instant::now());
        let now = crate::time_util::unix_timestamp_now();
        if now != last_now {
            last_now = now;
            dirty = true;
        }
        let walltime = walltime_progress(
            &session.snapshot.record,
            &session.snapshot.scheduler,
            session.snapshot.queue_diagnostics.as_ref(),
            session.snapshot.job_started_at_unix,
            now,
        );
        if walltime != last_walltime {
            dirty = true;
            last_walltime = walltime.clone();
        }
        let was_held = session.terminal_outcome.is_some();
        if let Some(outcome) = session.check_terminal() {
            break outcome;
        }
        dirty |= was_held != session.terminal_outcome.is_some();
        dirty |= session.expire_notice(Instant::now());
        let badge = session.badge(Instant::now());
        if last_badge.as_ref() != Some(&badge) {
            dirty = true;
            last_badge = Some(badge.clone());
        }
        let size = terminal_size();
        if last_render_size != Some(size) {
            dirty = true;
        }

        if dirty {
            let frame = session.frame(size.0, size.1, now, walltime.as_ref(), &badge);
            renderer.render(&frame.text, size)?;
            session.after_render(frame.log_view);
            last_render_size = Some(size);
            dirty = false;
        }

        if let Some(input) = events.poll_event(INPUT_POLL_INTERVAL, session.input_mode)? {
            dirty = true;
            match session.handle_input(input) {
                InputEffect::None => {}
                InputEffect::Exit(outcome) => break outcome,
                InputEffect::Redraw => renderer.invalidate(),
                InputEffect::OpenPager(path) => {
                    // Nothing drains the channel while the pager owns the
                    // terminal, possibly for hours: pause the worker so no
                    // backlog of snapshots builds up. Its refresh timers keep
                    // running, so data is refreshed right after the pager.
                    worker_paused.store(true, Ordering::SeqCst);
                    let pager = open_log_in_pager(&path, session.mouse_enabled);
                    worker_paused.store(false, Ordering::SeqCst);
                    // A terminal error ends the loop (`?`); a failing pager
                    // command is only a notice.
                    if let PagerOutcome::CommandFailed(message) = pager? {
                        session.set_notice(format!("pager: {message}"));
                    }
                    renderer.invalidate();
                }
                InputEffect::SetMouse(enabled) => {
                    if let Err(err) = set_mouse_capture(enabled) {
                        session.mouse_enabled = !enabled;
                        session.set_notice(format!("mouse capture: {err:#}"));
                    }
                }
                InputEffect::SwitchJob(index) => {
                    let Some(target) = session.jobs.get(index).map(|job| job.record.clone()) else {
                        continue;
                    };
                    // Say what is happening before the (possibly slow)
                    // scheduler probe for the new job.
                    session.set_notice(format!(
                        "loading job {}{}",
                        target.job_id,
                        Glyphs::for_style(&session.style).ellipsis
                    ));
                    let frame = session.frame(size.0, size.1, now, walltime.as_ref(), &badge);
                    renderer.render(&frame.text, size)?;
                    match switch_config(&session, &target, options) {
                        Ok(config) => {
                            return Ok(SessionEnd::Switch(Box::new(SessionSwitch {
                                previous_status: session.snapshot.scheduler.clone(),
                                command_hint: session.command_hint.clone(),
                                record: target,
                                config,
                            })));
                        }
                        Err(err) => session
                            .set_notice(format!("switch to job {} failed: {err:#}", target.job_id)),
                    }
                }
            }
        }
    };
    Ok(SessionEnd::Exit(Box::new(session.into_result(outcome))))
}

fn force_watch_ui() -> bool {
    force_watch_ui_from_value(std::env::var_os(FORCE_WATCH_UI_ENV).as_deref())
}

fn disable_watch_ui() -> bool {
    force_watch_ui_from_value(std::env::var_os(DISABLE_WATCH_UI_ENV).as_deref())
}

fn force_watch_ui_from_value(value: Option<&OsStr>) -> bool {
    value.is_some_and(|value| value != OsStr::new("0"))
}

fn watch_ui_available(
    force: bool,
    disabled: bool,
    term: Option<&str>,
    stdin_is_terminal: bool,
    stdout_is_terminal: bool,
) -> bool {
    !disabled
        && (force
            || (!term.is_some_and(|value| value.eq_ignore_ascii_case("dumb"))
                && stdin_is_terminal
                && stdout_is_terminal))
}

/// Moves the service selection for a navigation key.
pub(crate) fn apply_watch_key(selected_index: usize, service_count: usize, key: WatchKey) -> usize {
    if service_count == 0 {
        return 0;
    }
    match key {
        WatchKey::Up => selected_index.saturating_sub(1),
        WatchKey::Down => (selected_index + 1).min(service_count - 1),
        WatchKey::First => 0,
        WatchKey::Last => service_count - 1,
        _ => selected_index.min(service_count - 1),
    }
}

/// Source of user input for the watch loop.
///
/// Production code polls the real terminal through crossterm. Tests inject a
/// scripted source so the loop's state transitions (navigation, search,
/// scrolling) can be exercised deterministically without a TTY.
trait WatchEventSource {
    /// Returns the next input event, waiting up to `timeout` for one.
    ///
    /// `Ok(None)` means no event arrived within the timeout, which lets the
    /// loop tick its time-based refreshes.
    fn poll_event(&mut self, timeout: Duration, mode: InputMode) -> Result<Option<WatchInput>>;
}

/// Live terminal event source backed by crossterm.
struct TerminalEventSource;

impl WatchEventSource for TerminalEventSource {
    fn poll_event(&mut self, timeout: Duration, mode: InputMode) -> Result<Option<WatchInput>> {
        read_watch_event(timeout, mode)
    }
}

/// Reads one input event, waiting up to `timeout`.
///
/// The wait itself is a `poll(2)` on the terminal: crossterm is only asked to
/// read once input is waiting (or to hand out events it already parsed, such
/// as the rest of a paste), and never after the terminal hung up, because its
/// reader loops forever on end-of-file. A closed terminal ends the UI like a
/// SIGHUP.
fn read_watch_event(timeout: Duration, mode: InputMode) -> Result<Option<WatchInput>> {
    #[cfg(unix)]
    if let Some(fd) = terminal_liveness::terminal_input_fd() {
        use terminal_liveness::TerminalInput;
        let lost = || {
            signal_restore::record_terminal_lost();
            anyhow::Error::new(WatchTerminatedBySignal {
                signum: libc::SIGHUP,
            })
        };
        if terminal_liveness::wait_for_input(fd, Duration::ZERO) == TerminalInput::Lost {
            return Err(lost());
        }
        if !event::poll(Duration::ZERO).context("failed to poll watch UI input")? {
            match terminal_liveness::wait_for_input(fd, timeout) {
                TerminalInput::Lost => return Err(lost()),
                TerminalInput::Idle => return Ok(None),
                TerminalInput::Ready => {}
            }
            if !event::poll(Duration::ZERO).context("failed to poll watch UI input")? {
                // An incomplete escape sequence; the rest follows.
                return Ok(None);
            }
        }
        return map_terminal_event(
            event::read().context("failed to read watch UI input")?,
            mode,
        );
    }
    if !event::poll(timeout).context("failed to poll watch UI input")? {
        return Ok(None);
    }
    map_terminal_event(
        event::read().context("failed to read watch UI input")?,
        mode,
    )
}

fn map_terminal_event(event: Event, mode: InputMode) -> Result<Option<WatchInput>> {
    match event {
        Event::Key(key) => Ok(map_key_event(key, mode)),
        Event::Mouse(mouse) => Ok(map_mouse_event(mouse.kind)),
        _ => Ok(None),
    }
}

/// Maps a mouse event to a watch action. Only the wheel is wired (to the log
/// pane, three rows per step). Mouse events only arrive while capture is on.
fn map_mouse_event(kind: MouseEventKind) -> Option<WatchInput> {
    match kind {
        MouseEventKind::ScrollUp => Some(WatchInput::Normal(WatchKey::ScrollUp)),
        MouseEventKind::ScrollDown => Some(WatchInput::Normal(WatchKey::ScrollDown)),
        _ => None,
    }
}

fn map_key_event(key: KeyEvent, mode: InputMode) -> Option<WatchInput> {
    if key.kind == KeyEventKind::Release {
        return None;
    }
    // Control chords never fall through to their plain letters: Ctrl-L
    // redraws instead of firing `l`, and Ctrl-R does not restart a service.
    if key.modifiers.contains(KeyModifiers::CONTROL) {
        return match key.code {
            KeyCode::Char('c') => Some(WatchInput::Normal(WatchKey::Quit)),
            KeyCode::Char('l') => Some(WatchInput::Normal(WatchKey::Redraw)),
            KeyCode::Char('u') if mode != InputMode::Normal => {
                Some(WatchInput::Search(SearchKey::Clear))
            }
            _ => None,
        };
    }
    let alt = key.modifiers.contains(KeyModifiers::ALT);

    // Confirmation modal requires explicit lowercase `y` only.
    // `Enter` intentionally does nothing so reflex `r`+`Enter` never triggers.
    if matches!(mode, InputMode::Confirm(_)) {
        return match key.code {
            KeyCode::Char('y') if !alt => Some(WatchInput::Confirm(ConfirmKey::Yes)),
            KeyCode::Enter => None,
            _ => Some(WatchInput::Confirm(ConfirmKey::Cancel)),
        };
    }

    // Copy menu: one key picks what to copy; any other key cancels.
    if mode == InputMode::CopyMenu {
        let pick = match key.code {
            KeyCode::Char('l') if !alt => CopyKey::Logs,
            KeyCode::Char('a') if !alt => CopyKey::Artifacts,
            KeyCode::Char('p') if !alt => CopyKey::Pull,
            KeyCode::Char('s') if !alt => CopyKey::Stats,
            KeyCode::Char('d') if !alt => CopyKey::Debug,
            KeyCode::Char('h') if !alt => CopyKey::Shell,
            KeyCode::Char('y') if !alt => CopyKey::LogLine,
            _ => CopyKey::Cancel,
        };
        return Some(WatchInput::Copy(pick));
    }

    if mode == InputMode::JobPicker {
        return match key.code {
            KeyCode::Char('k') | KeyCode::Up => Some(WatchInput::Picker(PickerKey::Up)),
            KeyCode::Char('j') | KeyCode::Down => Some(WatchInput::Picker(PickerKey::Down)),
            KeyCode::Enter => Some(WatchInput::Picker(PickerKey::Select)),
            KeyCode::Esc | KeyCode::Char('J') | KeyCode::Char('q') => {
                Some(WatchInput::Picker(PickerKey::Close))
            }
            _ => None,
        };
    }

    // In text-entry modes every printable key is query text; only a few keys
    // act as controls. This lets a query contain action letters like `q`.
    if mode != InputMode::Normal {
        return match key.code {
            KeyCode::Enter => Some(WatchInput::Search(SearchKey::Submit)),
            KeyCode::Esc => Some(WatchInput::Search(SearchKey::Cancel)),
            KeyCode::Backspace => Some(WatchInput::Search(SearchKey::Backspace)),
            KeyCode::Char(ch) if !alt => Some(WatchInput::Search(SearchKey::Char(ch))),
            _ => None,
        };
    }
    if alt {
        return None;
    }

    let action = match key.code {
        KeyCode::Char('q') => WatchKey::Quit,
        KeyCode::Char('j') | KeyCode::Down => WatchKey::Down,
        KeyCode::Char('k') | KeyCode::Up => WatchKey::Up,
        KeyCode::Char('g') => WatchKey::First,
        KeyCode::Char('G') => WatchKey::Last,
        KeyCode::Home => WatchKey::Home,
        KeyCode::End => WatchKey::End,
        KeyCode::Tab | KeyCode::BackTab => WatchKey::FocusNext,
        KeyCode::PageUp => WatchKey::PageUp,
        KeyCode::PageDown => WatchKey::PageDown,
        KeyCode::Char(' ') | KeyCode::Char('p') => WatchKey::TogglePause,
        KeyCode::Char('P') => WatchKey::CycleBandMode,
        KeyCode::Char('t') => WatchKey::CycleTelemetryWindow,
        KeyCode::Char('a') => WatchKey::ToggleAllLogs,
        KeyCode::Char('d') => WatchKey::DebugHint,
        KeyCode::Char('l') => WatchKey::LogsHint,
        KeyCode::Char('L') => WatchKey::OpenPager,
        KeyCode::Char('s') => WatchKey::StatsHint,
        KeyCode::Char('x') => WatchKey::ExportHint,
        KeyCode::Char('X') => WatchKey::ShellHint,
        KeyCode::Char('v') => WatchKey::ToggleEvidence,
        KeyCode::Char('c') => WatchKey::GracefulCancel,
        KeyCode::Char('f') => WatchKey::LogSearch,
        KeyCode::Char('/') => WatchKey::Search,
        KeyCode::Char('n') => WatchKey::MatchOlder,
        KeyCode::Char('N') => WatchKey::MatchNewer,
        KeyCode::Char('e') => WatchKey::ErrorOlder,
        KeyCode::Char('E') => WatchKey::ErrorNewer,
        KeyCode::Char('w') => WatchKey::ToggleWrap,
        KeyCode::Char('o') => WatchKey::CycleSort,
        KeyCode::Char('r') => WatchKey::Restart,
        KeyCode::Char('R') => WatchKey::Refresh,
        KeyCode::Char('y') => WatchKey::Yank,
        KeyCode::Char('z') => WatchKey::Zoom,
        KeyCode::Char('m') => WatchKey::ToggleMouse,
        KeyCode::Char('?') => WatchKey::Help,
        KeyCode::Char('<') => WatchKey::PrevJob,
        KeyCode::Char('>') => WatchKey::NextJob,
        KeyCode::Char('J') => WatchKey::JobPicker,
        KeyCode::Char('D') => WatchKey::ToggleDag,
        KeyCode::Char('F') => WatchKey::ToggleFiles,
        KeyCode::Char(digit @ '1'..='9') => WatchKey::SelectNumber((digit as u8) - b'0'),
        KeyCode::Enter => WatchKey::ShowDetail,
        KeyCode::Esc => WatchKey::Escape,
        _ => return None,
    };
    Some(WatchInput::Normal(action))
}

// ---------------------------------------------------------------------------
// Frame model and rendering
// ---------------------------------------------------------------------------

/// Owned render input used by tests to snapshot frames without a live loop.
#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct WatchModel {
    pub(crate) snapshot: PsSnapshot,
    pub(crate) selected_index: usize,
    pub(crate) walltime_progress: Option<WalltimeProgress>,
    pub(crate) log_lines: Vec<String>,
    pub(crate) log_partials: Vec<String>,
    pub(crate) log_prefix_cells: usize,
    pub(crate) follow_logs: bool,
    pub(crate) log_scroll: usize,
    pub(crate) log_view_mode: LogViewMode,
    pub(crate) hold_state: Option<WatchHoldState>,
    pub(crate) telemetry: Option<WatchTelemetry>,
    pub(crate) telemetry_history: Vec<TelemetryTickSample>,
    pub(crate) telemetry_recent: Vec<TelemetryTickSample>,
    pub(crate) telemetry_window: TelemetryWindow,
    pub(crate) telemetry_max_node_gap_s: u64,
    pub(crate) finished: Option<FinishedRun>,
    pub(crate) live_findings: Vec<PatternFinding>,
    pub(crate) gpu_requested: Option<bool>,
    pub(crate) show_help: bool,
    pub(crate) show_evidence: bool,
    pub(crate) band_mode: BandMode,
    pub(crate) readonly: bool,
    pub(crate) archive_mode: bool,
    pub(crate) pending_confirm_service: Option<String>,
    pub(crate) hint_context: HintContext,
    pub(crate) filter: Option<String>,
    pub(crate) search_buffer: String,
    pub(crate) input_mode: InputMode,
    pub(crate) log_query: Option<String>,
    pub(crate) log_wrap: bool,
    pub(crate) sort_mode: ServiceSort,
    pub(crate) notice: Option<String>,
    pub(crate) error_banner: Option<String>,
    pub(crate) show_detail: bool,
    pub(crate) focus: PaneFocus,
    pub(crate) zoomed: bool,
    pub(crate) mouse_enabled: bool,
    pub(crate) unseen_while_paused: usize,
    pub(crate) log_cursor: Option<usize>,
    pub(crate) liveness: Option<LivenessBadge>,
    pub(crate) quit_action: QuitAction,
    pub(crate) now: u64,
    pub(crate) style: StyleContext,
    pub(crate) service_graph: Option<ServiceGraph>,
    pub(crate) jobs: Vec<ListedJob>,
    pub(crate) job_picker_index: usize,
    pub(crate) show_dag: bool,
    pub(crate) show_files: bool,
    pub(crate) files: Option<JobFilesInventory>,
}

/// Borrowed render input; the loop builds one per frame without cloning logs.
#[derive(Clone)]
struct WatchFrameModel<'a> {
    snapshot: &'a PsSnapshot,
    selected_index: usize,
    walltime_progress: Option<&'a WalltimeProgress>,
    log_lines: &'a [String],
    log_partials: &'a [String],
    /// Cells of the `[service]` prefix in the merged view (0 otherwise).
    log_prefix_cells: usize,
    follow_logs: bool,
    log_scroll: usize,
    log_view_mode: LogViewMode,
    hold_state: Option<WatchHoldState>,
    telemetry: Option<&'a WatchTelemetry>,
    telemetry_history: &'a [TelemetryTickSample],
    /// Raw sampler ticks of the last 15 minutes, oldest first.
    telemetry_recent: &'a [TelemetryTickSample],
    /// Window the telemetry charts show.
    telemetry_window: TelemetryWindow,
    /// Longest per-node telemetry silence tracked by [`SamplerTail`], in seconds.
    telemetry_max_node_gap_s: u64,
    /// Shared derivation of a finished or archived run.
    finished: Option<&'a FinishedRun>,
    /// Pattern findings of the live history.
    live_findings: &'a [PatternFinding],
    /// Whether the spec asks for GPUs; `None` when unknown.
    gpu_requested: Option<bool>,
    show_help: bool,
    show_evidence: bool,
    band_mode: BandMode,
    readonly: bool,
    archive_mode: bool,
    pending_confirm_service: Option<&'a str>,
    hint_context: &'a HintContext,
    filter: Option<&'a str>,
    search_buffer: &'a str,
    input_mode: InputMode,
    log_query: Option<&'a str>,
    log_wrap: bool,
    sort_mode: ServiceSort,
    notice: Option<&'a str>,
    error_banner: Option<&'a str>,
    show_detail: bool,
    focus: PaneFocus,
    zoomed: bool,
    mouse_enabled: bool,
    unseen_while_paused: usize,
    log_cursor: Option<usize>,
    liveness: Option<&'a LivenessBadge>,
    quit_action: QuitAction,
    now: u64,
    style: StyleContext,
    service_graph: Option<&'a ServiceGraph>,
    jobs: &'a [ListedJob],
    job_picker_index: usize,
    show_dag: bool,
    show_files: bool,
    files: Option<&'a JobFilesInventory>,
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
            show_help: model.show_help,
            show_evidence: model.show_evidence,
            band_mode: model.band_mode,
            readonly: model.readonly,
            archive_mode: model.archive_mode,
            pending_confirm_service: model.pending_confirm_service.as_deref(),
            hint_context: &model.hint_context,
            filter: model.filter.as_deref(),
            search_buffer: &model.search_buffer,
            input_mode: model.input_mode,
            log_query: model.log_query.as_deref(),
            log_wrap: model.log_wrap,
            sort_mode: model.sort_mode,
            notice: model.notice.as_deref(),
            error_banner: model.error_banner.as_deref(),
            show_detail: model.show_detail,
            focus: model.focus,
            zoomed: model.zoomed,
            mouse_enabled: model.mouse_enabled,
            unseen_while_paused: model.unseen_while_paused,
            log_cursor: model.log_cursor,
            liveness: model.liveness.as_ref(),
            quit_action: model.quit_action,
            now: model.now,
            style: model.style,
            service_graph: model.service_graph.as_ref(),
            jobs: &model.jobs,
            job_picker_index: model.job_picker_index,
            show_dag: model.show_dag,
            show_files: model.show_files,
            files: model.files.as_ref(),
        }
    }
}

#[cfg(test)]
pub(crate) fn render_watch_frame(model: &WatchModel, width: usize, height: usize) -> String {
    render_watch_frame_model(&WatchFrameModel::from(model), width, height).text
}

/// Glyph set chosen once per frame: UTF-8 on capable terminals, ASCII
/// otherwise.
#[derive(Debug, Clone, Copy)]
struct Glyphs {
    vbar: &'static str,
    hbar: &'static str,
    select: &'static str,
    ok: &'static str,
    busy: &'static str,
    fail: &'static str,
    warn: &'static str,
    starting: &'static str,
    dot: &'static str,
    dash: &'static str,
    full: &'static str,
    empty: &'static str,
    more: &'static str,
    /// Points back at items that did not fit before the shown ones.
    earlier: &'static str,
    times: &'static str,
    cursor: &'static str,
    ellipsis: &'static str,
    caret: &'static str,
    box_tl: &'static str,
    box_tr: &'static str,
    box_bl: &'static str,
    box_br: &'static str,
    active: &'static str,
    hatch: &'static str,
    ge: &'static str,
    /// A value that is not stated (unknown, never zero).
    none: &'static str,
    ramp: [&'static str; 8],
    round_tl: &'static str,
    round_tr: &'static str,
    round_bl: &'static str,
    round_br: &'static str,
    /// Partial coverage in the node track.
    shade: &'static str,
    /// Data-state badges: live, delayed, final, archive replay.
    live: &'static str,
    delayed: &'static str,
    final_state: &'static str,
    replay: &'static str,
    /// Waveforms use Braille cells; ASCII falls back to `ramp`.
    braille: bool,
}

impl Glyphs {
    fn for_style(style: &StyleContext) -> Self {
        if style.unicode() {
            Self {
                vbar: "\u{2502}",
                hbar: "\u{2500}",
                select: "\u{25b8}",
                ok: "\u{2713}",
                busy: "\u{2026}",
                fail: "\u{2717}",
                warn: "\u{25b2}",
                starting: "\u{25d0}",
                dot: "\u{00b7}",
                dash: "\u{2013}",
                full: "\u{2588}",
                empty: "\u{2591}",
                more: "\u{203a}",
                earlier: "\u{2039}",
                times: "\u{00d7}",
                cursor: "\u{25b6}",
                ellipsis: "\u{2026}",
                caret: "\u{258f}",
                box_tl: "\u{250c}",
                box_tr: "\u{2510}",
                box_bl: "\u{2514}",
                box_br: "\u{2518}",
                active: "\u{25cf}",
                hatch: "\u{2571}",
                ge: "\u{2265}",
                none: "\u{2014}",
                ramp: [
                    "\u{2581}", "\u{2582}", "\u{2583}", "\u{2584}", "\u{2585}", "\u{2586}",
                    "\u{2587}", "\u{2588}",
                ],
                round_tl: "\u{256d}",
                round_tr: "\u{256e}",
                round_bl: "\u{2570}",
                round_br: "\u{256f}",
                shade: "\u{2592}",
                live: "\u{25cf}",
                delayed: "\u{25cb}",
                final_state: "\u{25a0}",
                replay: "\u{25b6}",
                braille: true,
            }
        } else {
            Self {
                vbar: "|",
                hbar: "-",
                select: ">",
                ok: "ok",
                busy: "..",
                fail: "!!",
                warn: "!",
                starting: "~",
                dot: "-",
                dash: "-",
                full: "#",
                empty: "-",
                more: ">",
                earlier: "<",
                times: "x",
                cursor: ">",
                ellipsis: "...",
                caret: "_",
                box_tl: "+",
                box_tr: "+",
                box_bl: "+",
                box_br: "+",
                active: "*",
                hatch: "/",
                ge: ">=",
                none: "--",
                ramp: ["_", ".", ":", "-", "=", "+", "*", "#"],
                round_tl: "+",
                round_tr: "+",
                round_bl: "+",
                round_br: "+",
                shade: "=",
                live: "*",
                delayed: "o",
                final_state: "#",
                replay: ">",
                braille: false,
            }
        }
    }
}

/// Whether the job has not started yet (no logs can exist).
fn job_is_queued(scheduler: &SchedulerStatus) -> bool {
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
fn live_telemetry_view(m: &WatchFrameModel<'_>) -> Option<WatchTelemetry> {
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

fn render_watch_frame_model(m: &WatchFrameModel<'_>, width: usize, height: usize) -> RenderedFrame {
    let live = live_telemetry_view(m);
    let live_model;
    let m = match &live {
        Some(telemetry) => {
            live_model = WatchFrameModel {
                telemetry: Some(telemetry),
                ..m.clone()
            };
            &live_model
        }
        None => m,
    };
    let width = width.max(1);
    let height = height.max(1);
    if width < MIN_USABLE_WIDTH || height < MIN_USABLE_HEIGHT {
        return RenderedFrame {
            text: render_too_small_watch_frame(width, height),
            log_view: LogViewport::default(),
        };
    }
    let g = Glyphs::for_style(&m.style);
    let effective = effective_services(&m.snapshot.services, m.filter, m.sort_mode);
    let selected = effective.get(m.selected_index).copied();
    let full_chrome = height >= FULL_CHROME_MIN_HEIGHT;

    let mut rows = vec![fit_line(&header_title_row(m, &g, width, height), width)];
    // Bucket width of the charts on screen, for the quality overlay.
    let mut chart_seconds_per_column = None;
    // The keybinding help is modal: it takes the whole body so it never
    // has to cut a binding to fit beside the telemetry panel.
    if full_chrome && !m.show_help {
        rows.push(fit_line(&header_gauge_row(m, &g, width), width));
        rows.push(fit_line(&header_attention_row(m, &g, width, true), width));
        let show_phase = match m.band_mode {
            BandMode::Off => false,
            BandMode::On => height >= FULL_CHROME_MIN_HEIGHT,
            BandMode::Auto => height >= PHASE_STRIP_MIN_HEIGHT,
        };
        if show_phase {
            rows.push(fit_line(&render_phase_strip(m, &g, width), width));
        }
        if m.jobs.len() >= 2 && height >= JOBS_STRIP_MIN_HEIGHT {
            rows.push(fit_line(&render_jobs_strip(m, &g, width), width));
        }
        if show_telemetry_panel(m, width, height) {
            let panel = render_telemetry_panel(m, &g, width, live.is_some());
            chart_seconds_per_column = Some(panel.seconds_per_column);
            rows.extend(panel.rows);
        }
    } else if height >= 9 && !m.show_help {
        rows.push(fit_line(&header_attention_row(m, &g, width, false), width));
    }
    let footer = footer_rows(m, &g, width, full_chrome);
    let body_height = height.saturating_sub(rows.len() + footer.len());

    let (mut body, log_view) = if m.show_dag {
        (
            render_dag_view(m, selected, &g, width, body_height),
            LogViewport::default(),
        )
    } else {
        match selected.filter(|_| m.show_detail) {
            Some(service) => {
                let waiting = waiting_for(m, service);
                let queued = job_is_queued(&m.snapshot.scheduler);
                let detail = if full_chrome {
                    let inner = width.saturating_sub(4);
                    framed_panel(
                        &format!(
                            "Service {} {}",
                            g.dot,
                            sanitize_plain_text(&service.service_name)
                        ),
                        "",
                        render_service_detail(
                            service,
                            &waiting,
                            queued,
                            &m.style,
                            inner,
                            body_height,
                        ),
                        width,
                        body_height,
                        true,
                        &g,
                        &m.style,
                    )
                } else {
                    render_service_detail(service, &waiting, queued, &m.style, width, body_height)
                };
                (detail, LogViewport::default())
            }
            None => render_body(m, &effective, selected, &g, width, body_height, full_chrome),
        }
    };
    body.resize_with(body_height, || pad_line("", width));
    if m.show_files {
        body = overlay_files_drawer(body, m, &g, width);
    }
    if m.show_evidence {
        body = overlay_evidence(body, m, &g, width, chart_seconds_per_column);
    }
    if m.show_help {
        body = overlay_help(body, m, &g, width);
    }
    match m.input_mode {
        InputMode::Confirm(action) => body = overlay_confirm(body, m, action, &g, width),
        InputMode::CopyMenu => body = overlay_copy_menu(body, m, selected, &g, width),
        InputMode::JobPicker => body = overlay_job_picker(body, m, &g, width),
        InputMode::Normal | InputMode::Search | InputMode::LogSearch => {}
    }
    rows.extend(body);
    rows.extend(footer);
    let safe_rows: Vec<Cow<'_, str>> = rows.iter().map(|row| sanitize_rendered_row(row)).collect();
    RenderedFrame {
        text: safe_rows.join("\n"),
        log_view,
    }
}

/// Whether the framed telemetry panel fits: `P` cycles auto (wide and tall
/// terminals), on, and off. It needs telemetry to show.
fn show_telemetry_panel(m: &WatchFrameModel<'_>, width: usize, height: usize) -> bool {
    let has_data = !m.telemetry_history.is_empty() || m.telemetry.is_some();
    has_data
        && match m.band_mode {
            BandMode::Off => false,
            BandMode::On => {
                width >= TELEMETRY_PANEL_FORCED_MIN_WIDTH
                    && height >= TELEMETRY_PANEL_FORCED_MIN_HEIGHT
            }
            BandMode::Auto => {
                width >= TELEMETRY_PANEL_MIN_WIDTH && height >= TELEMETRY_PANEL_MIN_HEIGHT
            }
        }
}

/// Draws `content` inside a rounded frame of exactly `width` × `height`
/// cells, with `title` (and an optional right-aligned label) in the top
/// border. A focused panel gets a highlighted border.
#[allow(clippy::too_many_arguments)]
fn framed_panel(
    title: &str,
    right: &str,
    content: Vec<String>,
    width: usize,
    height: usize,
    focused: bool,
    g: &Glyphs,
    style: &StyleContext,
) -> Vec<String> {
    if height == 0 {
        return Vec::new();
    }
    if height < 3 || width < 8 {
        // No room for borders: a title row, then the content.
        let mut rows = vec![fit_line(title, width)];
        rows.extend(content.into_iter().map(|line| fit_line(&line, width)));
        rows.truncate(height);
        rows.resize_with(height, || pad_line("", width));
        return rows;
    }
    let paint = |text: &str| {
        if focused {
            style.info(text)
        } else {
            style.muted(text)
        }
    };
    let inner = width - 4;
    // `╭─ ` + title + ` ` + fill + ` right ` + `─╮`
    let available = width - 5;
    let mut right_part = if right.is_empty() {
        String::new()
    } else {
        format!(" {right} ")
    };
    let mut budget = available.saturating_sub(1 + visible_width(&right_part));
    if budget < 4 {
        right_part.clear();
        budget = available.saturating_sub(1);
    }
    let title = ellipsize(title, budget, g);
    let fill = available.saturating_sub(visible_width(&title) + 1 + visible_width(&right_part));
    let mut rows = Vec::with_capacity(height);
    rows.push(format!(
        "{}{title} {}{right_part}{}",
        paint(&format!("{}{} ", g.round_tl, g.hbar)),
        paint(&g.hbar.repeat(fill)),
        paint(&format!("{}{}", g.hbar, g.round_tr)),
    ));
    let side = paint(g.vbar);
    for line in content.into_iter().take(height - 2) {
        rows.push(format!("{side} {} {side}", fit_line(&line, inner)));
    }
    while rows.len() < height - 1 {
        rows.push(format!("{side} {} {side}", pad_line("", inner)));
    }
    rows.push(paint(&format!(
        "{}{}{}",
        g.round_bl,
        g.hbar.repeat(width - 2),
        g.round_br
    )));
    rows
}

fn render_too_small_watch_frame(width: usize, height: usize) -> String {
    let need = format!("need {MIN_USABLE_WIDTH}x{MIN_USABLE_HEIGHT}");
    let have = format!("have {width}x{height}");
    let mut info = vec![
        "hpc-compose watch".to_string(),
        "terminal too small".to_string(),
    ];
    let combined = format!("{need}, {have}");
    if visible_width(&combined) <= width {
        info.push(combined);
    } else {
        info.push(need);
        info.push(have);
    }
    // The recovery hint always keeps the last row.
    let mut lines = info
        .into_iter()
        .take(height.saturating_sub(1))
        .map(|line| fit_line(&line, width))
        .collect::<Vec<_>>();
    lines.push(fit_line("q quit | resize", width));
    lines.join("\n")
}

fn hairline(width: usize, g: &Glyphs, style: &StyleContext) -> String {
    style.muted(&g.hbar.repeat(width))
}

/// Places `right` flush right after `left`, truncating `left` first.
fn compose_left_right(left: &str, right: &str, width: usize) -> String {
    let right_width = visible_width(right);
    if right_width == 0 {
        return fit_line(left, width);
    }
    if right_width + 12 > width {
        return fit_line(left, width);
    }
    let left_budget = width - right_width - 1;
    let left = fit_line(left, left_budget);
    format!("{left} {right}")
}

fn compose_file_label(path: &Path) -> String {
    let file = path
        .file_name()
        .map(|name| sanitize_plain_text(&name.to_string_lossy()).into_owned())
        .unwrap_or_else(|| sanitize_plain_text(&path.display().to_string()).into_owned());
    match path
        .parent()
        .and_then(Path::file_name)
        .map(|name| sanitize_plain_text(&name.to_string_lossy()).into_owned())
    {
        Some(parent) if !parent.is_empty() => format!("{parent}/{file}"),
        _ => file,
    }
}

/// Seconds shown next to the scheduler state in the header, when meaningful.
///
/// Once the job has started this is the time since the snapshot's resolved
/// job start ([`PsSnapshot::job_started_at_unix`]), the same start the
/// walltime gauge counts from, so queue time is never included. It is never
/// clamped to the walltime limit: a job still running past its limit shows
/// how long it has really run. A job that has not started yet (queued, or
/// submitted and not visible to the scheduler or the local runtime yet)
/// shows the time since submission instead. A job in any other state whose
/// start is not known shows nothing rather than a number that silently
/// includes its queue time.
fn job_elapsed_seconds(m: &WatchFrameModel<'_>) -> Option<u64> {
    if m.snapshot.scheduler.terminal {
        return None;
    }
    let started = match m.snapshot.job_started_at_unix {
        Some(started) => started,
        // The gauge's progress counts from the same resolved start.
        None if m.walltime_progress.is_some() => {
            return m.walltime_progress.map(|progress| progress.elapsed_seconds);
        }
        None => {
            let state = JobState::parse(&m.snapshot.scheduler.state);
            let waiting_to_start = state.is_queued()
                || matches!(
                    state,
                    JobState::WaitingForScheduler | JobState::WaitingForLocalRuntime
                );
            if !waiting_to_start {
                return None;
            }
            m.snapshot.record.submitted_at
        }
    };
    (started > 0 && m.now >= started).then(|| m.now - started)
}

fn header_title_row(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize, height: usize) -> String {
    let style = &m.style;
    let sep = style.muted(g.vbar);
    let state = sanitize_plain_text(&m.snapshot.scheduler.state);
    let job_id = sanitize_plain_text(&m.snapshot.record.job_id);
    let chip = match job_elapsed_seconds(m).filter(|_| !m.archive_mode) {
        Some(seconds) => format!("[{state} {}]", format_walltime_duration(seconds)),
        None => format!("[{state}]"),
    };
    let mut tail = format!("job {job_id} {sep} {}", style.scheduler_state(&chip),);
    if m.readonly && !m.archive_mode {
        tail.push_str(&format!(" {}", style.muted("[RO]")));
    }
    if height < 9 {
        let alerts = collect_attention_alert_count(m);
        if alerts > 0 {
            tail.push_str(&format!(
                " {}",
                style.warning(&format!("{}{alerts}", g.warn))
            ));
        }
    }
    let compose_label = compose_file_label(&m.snapshot.record.compose_file);
    let full_left = format!(
        "{} {sep} {} {sep} {tail}",
        style.heading("hpc-compose"),
        compose_label,
    );
    let right = data_state_badge(m, g);
    let right_w = visible_width(&right);
    let tail_w = visible_width(&tail);
    let full_w = visible_width(&full_left);
    if right_w > 0 && full_w + 1 + right_w <= width {
        return compose_left_right(&full_left, &right, width);
    }
    if right_w > 0 && tail_w + 1 + right_w <= width {
        // Shrink compose_file / drop heading before dropping right badges or truncating job ID.
        let left_budget = width - right_w - 1;
        let compact = format!("{compose_label} {sep} {tail}");
        if visible_width(&compact) <= left_budget {
            return compose_left_right(&compact, &right, width);
        }
        return compose_left_right(&tail, &right, width);
    }
    if full_w <= width {
        return fit_line(&full_left, width);
    }
    let compact = format!("{compose_label} {sep} {tail}");
    if visible_width(&compact) <= width {
        return fit_line(&compact, width);
    }
    fit_line(&tail, width)
}

/// Plain text of a scheduler liveness badge, such as `squeue ✓ 2s`.
fn liveness_text(badge: &LivenessBadge, g: &Glyphs) -> String {
    match &badge.state {
        LivenessState::Ok { age_seconds } => format!("{} {} {age_seconds}s", badge.label, g.ok),
        LivenessState::Busy { seconds } => format!("{} {} {seconds}s", badge.label, g.busy),
        LivenessState::Failed { reason } => format!("{} {} {reason}", badge.label, g.fail),
        LivenessState::Waiting => format!("{} {}", badge.label, g.busy),
    }
}

/// Header badge saying how current the shown data is: live, delayed (with
/// the reason when a refresh failed), final once the job ended, or an
/// offline archive replay.
fn data_state_badge(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let style = &m.style;
    if m.archive_mode {
        return style.info(&format!("{} ARCHIVE {} offline replay", g.replay, g.dot));
    }
    let delayed =
        |detail: String| style.warning(&format!("{} DELAYED {} {detail}", g.delayed, g.dot));
    let age = m.liveness.and_then(|badge| badge.data_age_seconds);
    if let Some(badge) = m
        .liveness
        .filter(|badge| matches!(badge.state, LivenessState::Failed { .. }))
    {
        let mut detail = age
            .map(|age| format!("{} {} ", format_compact_duration(age), g.dot))
            .unwrap_or_default();
        detail.push_str(&liveness_text(badge, g));
        return delayed(detail);
    }
    if m.snapshot.scheduler.terminal {
        let outcome = if m.snapshot.scheduler.failed {
            "failed"
        } else {
            "completed"
        };
        return style.muted(&format!("{} FINAL {} {outcome}", g.final_state, g.dot));
    }
    let age = match m.liveness.map(|badge| &badge.state) {
        Some(LivenessState::Waiting) | None => {
            return delayed(format!(
                "waiting for {}",
                m.liveness.map_or("state", |badge| badge.label)
            ));
        }
        Some(LivenessState::Ok { age_seconds }) => Some(*age_seconds),
        // A probe in flight: judge by the age of the last good refresh.
        Some(_) => age,
    };
    match age {
        Some(age) if age < DATA_DELAYED_AFTER_SECONDS => {
            if let Some(stale) = m
                .telemetry
                .and_then(|t| t.sample_age_seconds)
                .filter(|age| *age >= METRICS_STALE_AFTER_SECONDS)
            {
                return delayed(format!("metrics {}", format_compact_duration(stale)));
            }
            style.success(&format!(
                "{} LIVE {} updated {} ago",
                g.live,
                g.dot,
                format_compact_duration(age)
            ))
        }
        Some(age) => delayed(format_compact_duration(age)),
        None => delayed(g.busy.to_string()),
    }
}

/// Threshold color for gauges where high is bad (walltime, memory).
fn gauge_tone(style: &StyleContext, percent: u64, text: &str) -> String {
    if percent >= 90 {
        style.danger(text)
    } else if percent >= 75 {
        style.warning(text)
    } else {
        style.success(text)
    }
}

/// `603/640 GiB` of GPU memory, led by a warning glyph once at least 90% is
/// in use: the glyph carries the state and its colour, the numbers stay
/// plain.
fn memory_usage_text(style: &StyleContext, percent: u64, text: &str, g: &Glyphs) -> String {
    if percent >= 90 {
        format!("{} {text}", style.danger(g.warn))
    } else {
        text.to_string()
    }
}

fn gauge_bar(percent: u64, cells: usize, g: &Glyphs) -> String {
    let filled = ((percent.min(100) as usize * cells) + 50) / 100;
    format!(
        "{}{}",
        g.full.repeat(filled.min(cells)),
        g.empty.repeat(cells - filled.min(cells))
    )
}

fn mib_to_gib(mib: u64) -> u64 {
    (mib + 512) / 1024
}

/// Joins priority-ordered segments up to `width` cells without slicing a
/// segment mid-token; appends `g.ellipsis` when lower-priority segments are dropped.
fn fit_segments(
    segments: &[String],
    sep: &str,
    width: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> String {
    if segments.is_empty() || width == 0 {
        return String::new();
    }
    let sep_w = visible_width(sep);
    let ellipsis = style.muted(g.ellipsis);
    let ellipsis_w = visible_width(&ellipsis);
    let mut out = String::new();
    let mut used = 0usize;
    let mut dropped = false;
    for (idx, seg) in segments.iter().enumerate() {
        let seg_w = visible_width(seg);
        if idx == 0 {
            if seg_w <= width {
                out.push_str(seg);
                used = seg_w;
            } else {
                return ellipsize(seg, width, g);
            }
            continue;
        }
        let remaining_after = segments.len().saturating_sub(idx + 1);
        let reserve = if remaining_after > 0 {
            sep_w + ellipsis_w
        } else {
            0
        };
        if used + sep_w + seg_w + reserve <= width {
            out.push_str(sep);
            out.push_str(seg);
            used += sep_w + seg_w;
        } else {
            dropped = true;
            break;
        }
    }
    if dropped && used + sep_w + ellipsis_w <= width {
        out.push_str(sep);
        out.push_str(&ellipsis);
    }
    out
}

fn format_energy_compact(wh: f64) -> String {
    if wh >= 1000.0 {
        format!("{:.2} kWh", wh / 1000.0)
    } else if wh >= 100.0 {
        format!("{wh:.0} Wh")
    } else if wh >= 10.0 {
        format!("{wh:.1} Wh")
    } else {
        format!("{wh:.2} Wh")
    }
}

/// An allocation-wide total in the report's words: the plain value when the
/// telemetry supports it, `≥` and the value for a lower bound, and `—` (not
/// stated) when the allocation was only partly observed.
fn evidence_value(
    value: Option<String>,
    evidence: AllocationEvidence,
    g: &Glyphs,
) -> Option<String> {
    match evidence {
        AllocationEvidence::Complete => value,
        AllocationEvidence::LowerBound => value.map(|value| format!("{}{value}", g.ge)),
        AllocationEvidence::PartialNodeScope => Some(g.none.to_string()),
    }
}

/// Why a total carries its evidence class, in the report's words.
fn evidence_note(
    evidence: AllocationEvidence,
    uptime_pct: Option<f64>,
    unobserved_seconds: f64,
    g: &Glyphs,
) -> String {
    match evidence {
        AllocationEvidence::Complete => "every node observed for the whole run".to_string(),
        AllocationEvidence::LowerBound => match uptime_pct {
            Some(pct) => format!(
                "lower bound {} telemetry uptime {}%",
                g.dot,
                floor_uptime_percent(pct, unobserved_seconds)
            ),
            None => "lower bound".to_string(),
        },
        AllocationEvidence::PartialNodeScope => {
            format!("not stated {} allocation only partly observed", g.dot)
        }
    }
}

/// `telemetry uptime 97%`, `largest gap 1m 30s`, `1m 53s unobserved`, and
/// `nodes 2/2` of a finished run, in the HTML report's forms: the percent
/// floored via [`format_uptime_pct_floor`], durations rounded to whole seconds.
fn headline_segments(headline: &RunTelemetryHeadline, g: &Glyphs) -> Vec<String> {
    let mut segments = Vec::new();
    let unobserved_raw = headline.unobserved_seconds.unwrap_or(0.0);
    match headline.telemetry_uptime_pct {
        Some(pct) => segments.push(format!(
            "telemetry uptime {}%",
            floor_uptime_percent(pct, unobserved_raw)
        )),
        None => segments.push(format!("telemetry uptime {}", g.none)),
    }
    let gap = headline.largest_gap_s.round() as u64;
    if gap > 0 {
        segments.push(format!("largest gap {}", format_duration_human(gap)));
    }
    // `no gaps` only when nothing is missing: stretches where part of the
    // fleet reported are unobserved node-time, too.
    match headline
        .unobserved_seconds
        .map(|seconds| seconds.round() as u64)
        .filter(|seconds| *seconds > 0)
    {
        Some(unobserved) => {
            segments.push(format!("{} unobserved", format_duration_human(unobserved)));
        }
        None if gap == 0 && headline.telemetry_uptime_pct.is_some() => {
            segments.push("no gaps".to_string());
        }
        None => {}
    }
    if headline.expected_nodes > 0 {
        segments.push(format!(
            "nodes {}/{}",
            headline.observed_nodes, headline.expected_nodes
        ));
    }
    segments
}

/// Derives `(energy_evidence, idle_evidence)` for a fallback
/// [`WatchTerminalSummary`] when `m.finished` is absent.
fn fallback_terminal_summary_evidence(
    summary: &WatchTerminalSummary,
    telemetry: &WatchTelemetry,
) -> (AllocationEvidence, AllocationEvidence) {
    if let (Some(energy), Some(idle)) = (summary.energy_evidence, summary.idle_evidence) {
        return (energy, idle);
    }
    let gpu_partial_scope = telemetry.collector_coverages.iter().any(|cov| {
        cov.collector == "gpu"
            && (cov.coverage.scope == CollectorCoverageScope::BatchNode
                || (cov.coverage.scope == CollectorCoverageScope::Unknown
                    && cov.coverage.expected_nodes.max(1) > 1))
    });
    let lower_bound = summary.supports_allocation_conclusions == Some(false)
        || summary.gap_seconds.is_some_and(|gap| gap > 0)
        || telemetry.has_partial_gpu_coverage_now()
        || telemetry
            .collector_coverages
            .iter()
            .any(|cov| cov.collector == "gpu" && cov.coverage.degraded);
    let default_ev = if gpu_partial_scope {
        AllocationEvidence::PartialNodeScope
    } else if lower_bound {
        AllocationEvidence::LowerBound
    } else {
        AllocationEvidence::Complete
    };
    (
        summary.energy_evidence.unwrap_or(default_ev),
        summary.idle_evidence.unwrap_or(default_ev),
    )
}

/// `mean 71% · peak 98%` of a run-level utilization summary.
fn mean_peak_text(summary: &UtilizationSummary, g: &Glyphs) -> Option<String> {
    let mean = summary.mean?;
    Some(match summary.max {
        Some(peak) => format!("mean {}% {} peak {}%", whole(mean), g.dot, whole(peak)),
        None => format!("mean {}%", whole(mean)),
    })
}

/// The header's gauge row: walltime, then GPU, power, CPU, energy, idle GPU
/// time, and peak memory. A finished or archived run states its run means
/// and peaks and its totals with their evidence class, never the last tick.
fn header_gauge_row(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> String {
    let style = &m.style;
    let mut segments = Vec::new();
    match m.walltime_progress {
        Some(progress) => {
            let percent = walltime_progress_percent(progress);
            // The progress stops at the limit; the true elapsed time does not.
            let over = job_elapsed_seconds(m)
                .filter(|elapsed| *elapsed > progress.total_seconds)
                .map(|elapsed| elapsed - progress.total_seconds);
            let tail = match over {
                Some(over) => format!("over by {}", format_duration_human(over)),
                None => format!("{} left", format_duration_human(progress.remaining_seconds)),
            };
            segments.push(format!(
                "WALL {} {percent}% {} {tail}",
                gauge_tone(style, percent, &gauge_bar(percent, 8, g)),
                g.dot,
            ));
        }
        None => {
            // A finished or replayed job has no wall clock left to watch.
            let settled = m.archive_mode || m.snapshot.scheduler.terminal;
            let label = match &m.snapshot.record.requested_walltime {
                None if settled => None,
                None => Some("WALL no limit".to_string()),
                Some(requested) if job_is_queued(&m.snapshot.scheduler) => Some(format!(
                    "WALL {} requested",
                    sanitize_plain_text(&requested.original)
                )),
                // The run's own duration is on the summary line; here only
                // the limit, so it cannot be read as the time the job took.
                Some(requested) if settled => Some(format!(
                    "WALL limit {}",
                    format_duration_human(requested.seconds)
                )),
                Some(requested) => {
                    Some(format!("WALL {}", sanitize_plain_text(&requested.original)))
                }
            };
            if let Some(label) = label {
                segments.push(style.muted(&label));
            }
        }
    }
    if let Some(run) = m.finished {
        if let Some(text) = run.gpu_util.as_ref().and_then(|gpu| {
            let mean = gpu.mean?;
            let bar = style.info(&gauge_bar(mean.round() as u64, 8, g));
            mean_peak_text(gpu, g).map(|text| format!("GPU {bar} {text}"))
        }) {
            segments.push(text);
        }
        if let Some(text) = run.cpu_util.as_ref().and_then(|cpu| mean_peak_text(cpu, g)) {
            segments.push(format!("CPU {text}"));
        }
        if !job_is_cpu_only(m) {
            if let Some(energy) = evidence_value(
                run.energy_wh.map(format_energy_compact),
                run.energy_evidence,
                g,
            ) {
                segments.push(format!("ENERGY {energy}"));
            }
            let idle = run
                .idle_gpu_seconds
                .filter(|seconds| *seconds > 0.0)
                .map(format_gpu_time);
            if let Some(idle) = evidence_value(idle, run.idle_evidence, g) {
                segments.push(format!("IDLE {idle}"));
            }
        }
        if let Some(rss) = m.telemetry.and_then(|telemetry| telemetry.max_rss_bytes) {
            segments.push(format!("RSS {}", format_bytes_compact(rss)));
        }
        let sep = format!(" {} ", style.muted(g.vbar));
        return fit_segments(&segments, &sep, width, g, style);
    }
    if let Some(telemetry) = m.telemetry {
        // Use *current* partial coverage for live instantaneous sums (VRAM and
        // POWER), never sticky historical gaps that have already recovered.
        let partial_gpu_now = telemetry.has_partial_gpu_coverage_now();
        let live_prefix = if partial_gpu_now { g.ge } else { "" };
        if let Some(fleet) = telemetry.fleet_gpu_summary() {
            let util = fleet.avg_utilization_gpu.map(|value| value.round() as u64);
            // Devices reporting / expected: never a lower bound on a count.
            let (reporting, expected) = telemetry.gpu_device_counts();
            let mut gpu = format!("GPU {reporting}/{expected}");
            if let Some(util) = util {
                gpu.push_str(&format!(" {} {util}%", style.info(&gauge_bar(util, 8, g))));
            }
            if let (Some(used), Some(total)) = (fleet.memory_used_mib, fleet.memory_total_mib) {
                let percent = (used * 100).checked_div(total).unwrap_or(0);
                gpu.push_str(&format!(
                    " {} {}",
                    g.dot,
                    memory_usage_text(
                        style,
                        percent,
                        &format!(
                            "{live_prefix}{}/{} GiB",
                            mib_to_gib(used),
                            mib_to_gib(total)
                        ),
                        g
                    )
                ));
            }
            segments.push(gpu);
            if let Some(watts) = fleet.power_draw_w {
                let power_str = match fleet.power_limit_w {
                    Some(limit) if limit > 0.0 => {
                        format!("{live_prefix}{}/{}W", whole(watts), whole(limit))
                    }
                    _ => format!("{live_prefix}{}W", whole(watts)),
                };
                segments.push(power_str);
            }
        }
        if let Some(cpu) = telemetry.cpu_util_pct {
            segments.push(format!("CPU {}%", whole(cpu)));
        }
        if !job_is_cpu_only(m)
            && let Some(summary) = telemetry.terminal_summary.as_ref()
        {
            let (energy_ev, idle_ev) = fallback_terminal_summary_evidence(summary, telemetry);
            if let Some(energy) = evidence_value(
                summary.gpu_energy_wh.map(format_energy_compact),
                energy_ev,
                g,
            ) {
                segments.push(format!("ENERGY {energy}"));
            }
            let idle = summary
                .gpu_idle_seconds
                .filter(|seconds| *seconds > 0)
                .map(|seconds| format_gpu_time(seconds as f64));
            if let Some(idle) = evidence_value(idle, idle_ev, g) {
                segments.push(format!("IDLE {idle}"));
            }
        }
        if let Some(rss) = telemetry.max_rss_bytes {
            segments.push(format!("RSS {}", format_bytes_compact(rss)));
        }
    }
    let sep = format!(" {} ", style.muted(g.vbar));
    fit_segments(&segments, &sep, width, g, style)
}

/// Compact durations for narrow columns: `45s`, `12m05`, `3h04`, `2d03`.
fn format_compact_duration(seconds: u64) -> String {
    match seconds {
        0..=59 => format!("{seconds}s"),
        60..=3_599 => format!("{}m{:02}", seconds / 60, seconds % 60),
        3_600..=86_399 => format!("{}h{:02}", seconds / 3_600, (seconds % 3_600) / 60),
        _ => format!("{}d{:02}", seconds / 86_400, (seconds % 86_400) / 3_600),
    }
}

fn join_names(names: &[&str], limit: usize) -> String {
    let mut joined = names
        .iter()
        .take(limit)
        .map(|name| sanitize_plain_text(name))
        .collect::<Vec<_>>()
        .join(", ");
    if names.len() > limit {
        joined.push_str(&format!(" +{}", names.len() - limit));
    }
    joined
}

fn collect_attention_alert_count(m: &WatchFrameModel<'_>) -> usize {
    let mut count = 0usize;
    if m.snapshot.scheduler.failed || m.snapshot.services.iter().any(service_matches_failure) {
        count += 1;
    }
    if m.error_banner.is_some() {
        count += 1;
    }
    if m.walltime_progress
        .is_some_and(|progress| walltime_progress_percent(progress) >= 90)
    {
        count += 1;
    }
    if let Some(telemetry) = m.telemetry {
        count += telemetry.warnings.len();
        if telemetry
            .sample_age_seconds
            .is_some_and(|age| age >= METRICS_STALE_AFTER_SECONDS)
        {
            count += 1;
        }
    }
    count
}

/// `✓ 1 ready · 1 running · 1 waiting`: the services counted by the state
/// label their rows show, so the header and the table always agree.
fn factual_service_counts(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let services = &m.snapshot.services;
    let total = services.len();
    if total == 0 {
        return format!("{} 0 services", g.ok);
    }
    let queued = job_is_queued(&m.snapshot.scheduler);
    // Display order of the states, and the word each is counted under.
    const WORDS: [(&str, &str); 11] = [
        ("READY", "ready"),
        ("RUN", "running"),
        ("START", "starting"),
        ("WAIT", "waiting"),
        ("RESTRT", "restarting"),
        ("DONE", "done"),
        ("STOP", "stopped"),
        ("QUEUED", "queued"),
        ("EXIT", "exited"),
        ("FAIL", "failed"),
        ("UNK", "unknown"),
    ];
    let mut counts = [0usize; WORDS.len() + 1];
    for service in services {
        let label = service_display_label(m, service, queued);
        let slot = WORDS
            .iter()
            .position(|(state, _)| *state == label)
            .unwrap_or(WORDS.len());
        counts[slot] += 1;
    }
    if counts[0] == total {
        return format!(
            "{} all {total} service{} ready",
            g.ok,
            if total == 1 { "" } else { "s" }
        );
    }
    let mut parts = WORDS
        .iter()
        .zip(counts)
        .filter(|(_, count)| *count > 0)
        .map(|((_, word), count)| format!("{count} {word}"))
        .collect::<Vec<_>>();
    if counts[WORDS.len()] > 0 {
        parts.push(format!("{} other", counts[WORDS.len()]));
    }
    format!("{} {}", g.ok, parts.join(&format!(" {} ", g.dot)))
}

/// An attention row whose lead (a glyph) carries the tone while the text
/// after it stays plain, cut to `width`: colour reinforces the shape, it
/// never fills prose.
fn toned_lead_row(
    lead: &str,
    text: &str,
    tone: fn(&StyleContext, &str) -> String,
    style: &StyleContext,
    width: usize,
    g: &Glyphs,
) -> String {
    let lead_width = visible_width(lead);
    if width <= lead_width + 1 {
        return tone(style, &ellipsize(lead, width, g));
    }
    format!(
        "{} {}",
        tone(style, lead),
        ellipsize(text, width - lead_width - 1, g)
    )
}

fn header_attention_row(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    full_chrome: bool,
) -> String {
    let style = &m.style;
    let scheduler = &m.snapshot.scheduler;
    let services = &m.snapshot.services;
    let evidence_hint = format!(" {} v quality", g.dot);

    // 1. Terminal states (with one-shot summary when available).
    if scheduler.terminal {
        let state = sanitize_plain_text(&scheduler.state);
        if scheduler.failed {
            let failed = services
                .iter()
                .find(|service| service_matches_failure(service));
            let mut text = state.into_owned();
            if let Some(service) = failed {
                text.push_str(&format!(
                    " {} {}",
                    g.dot,
                    sanitize_plain_text(&service.service_name)
                ));
                if let Some(code) = service.last_exit_code {
                    text.push_str(&format!(" exit {code}"));
                }
            }
            let exit_code = failed
                .and_then(|service| service.last_exit_code)
                .map(i64::from);
            let remediation =
                crate::terminal_state::diagnose_run(scheduler.attributed_state(), exit_code, None)
                    .map(|diagnosis| format!("{}; {}", diagnosis.likely_cause, diagnosis.fix))
                    .unwrap_or_else(|| {
                        "press L to read the failing log, d to copy the debug command".to_string()
                    });
            text.push_str(&format!(" {} {remediation}", g.dot));
            return toned_lead_row(g.fail, &text, StyleContext::danger, style, width, g);
        }
        // Colour marks the outcome glyph only; the facts stay plain text.
        let mut parts = vec![format!("{} {state}", style.success(g.ok))];
        if let Some(run) = m.finished {
            // The shared derivation: the numbers the HTML report states.
            if let Some(wall) = run.wall_seconds {
                parts.push(format_duration_human(wall));
            }
            parts.extend(headline_segments(&run.headline, g));
        } else if let Some(summary) = m
            .telemetry
            .and_then(|telemetry| telemetry.terminal_summary.as_ref())
        {
            if let Some(dur) = summary.duration_seconds {
                parts.push(format_duration_human(dur));
            }
            if let Some(uptime) = summary.uptime_pct {
                let unobserved = summary.gap_seconds.unwrap_or(0) as f64;
                parts.push(format!(
                    "telemetry uptime {}%",
                    floor_uptime_percent(uptime, unobserved)
                ));
                if let Some(gap) = summary.gap_seconds.filter(|gap| *gap > 0) {
                    parts.push(format!("largest gap {}", format_duration_human(gap)));
                }
                if let Some((reporting, expected)) =
                    m.telemetry.and_then(WatchTelemetry::node_coverage)
                {
                    parts.push(format!("nodes {reporting}/{expected}"));
                }
            }
        } else {
            parts.push("all services finished".to_string());
        }
        let sep = format!(" {} ", style.muted(g.dot));
        return fit_segments(&parts, &sep, width, g, style);
    }

    // 2. Active failing services.
    let total = services.len();
    let failing = services
        .iter()
        .filter(|service| service_matches_failure(service))
        .collect::<Vec<_>>();
    if let Some(first) = failing.first() {
        let mut detail = Vec::new();
        if let Some(code) = first.last_exit_code {
            detail.push(format!("exit {code}"));
        }
        if let (Some(count), Some(max)) = (first.restart_count, first.max_restarts) {
            detail.push(format!("restart {count}/{max}"));
        }
        let names = failing
            .iter()
            .map(|service| service.service_name.as_str())
            .collect::<Vec<_>>();
        let mut text = format!(
            "{} of {total} failing: {}",
            failing.len(),
            join_names(&names, 2)
        );
        if !detail.is_empty() {
            text.push_str(&format!(" ({})", detail.join(", ")));
        }
        return toned_lead_row(g.warn, &text, StyleContext::danger, style, width, g);
    }

    // 3. Live probe / refresh / log read errors (never hidden behind 4s notices).
    if let Some(error) = m.error_banner {
        let error = sanitize_plain_text(error);
        let text = format!("{error} {} last known state {} R retry", g.dot, g.dot);
        return toned_lead_row(g.warn, &text, StyleContext::danger, style, width, g);
    }

    // 4. Walltime >= 90% warning (compact chrome only: full chrome already
    // renders the red WALL gauge and remaining/overrun time on Row 1, so
    // repeating it here would hide telemetry warnings and service counts).
    if !full_chrome && let Some(progress) = m.walltime_progress {
        let pct = walltime_progress_percent(progress);
        if pct >= 90 {
            // Past the limit the job runs on in Slurm's grace time: say by
            // how much, never "0s left".
            let over = job_elapsed_seconds(m)
                .filter(|elapsed| *elapsed > progress.total_seconds)
                .map(|elapsed| elapsed - progress.total_seconds);
            let tail = match over {
                Some(over) => format!("over the limit by {}", format_duration_human(over)),
                None => format!("{} left", format_duration_human(progress.remaining_seconds)),
            };
            let text = format!("walltime {pct}% {} {tail}", g.dot);
            let lead = format!("{} ", style.danger(g.warn));
            let room = width.saturating_sub(visible_width(&lead));
            return format!("{lead}{}", ellipsize(&text, room, g));
        }
    }

    // 5. Watchdog & telemetry coverage / staleness warnings (dedicated never-truncated row).
    if let Some(telemetry) = m.telemetry {
        let mut warnings: Vec<String> = telemetry
            .warnings
            .iter()
            .map(|warning| sanitize_plain_text(warning).into_owned())
            .collect();
        if let Some(age) = telemetry
            .sample_age_seconds
            .filter(|age| *age >= METRICS_STALE_AFTER_SECONDS)
        {
            warnings.push(format!("metrics {} old", format_duration_human(age)));
        }
        if let Some(first) = warnings.first() {
            let extra = warnings.len().saturating_sub(1);
            let suffix = if extra > 0 {
                format!(" (+{extra} more){evidence_hint}")
            } else {
                evidence_hint
            };
            let suffix_w = visible_width(&suffix);
            let lead_w = visible_width(g.warn) + 1;
            if width > lead_w + suffix_w + 10 {
                let body = ellipsize(first, width - lead_w - suffix_w, g);
                return format!("{} {body}{suffix}", style.warning(g.warn));
            }
            return toned_lead_row(g.warn, first, StyleContext::warning, style, width, g);
        }
    }

    // 6. Queued / scheduler detail / starting.
    if job_is_queued(scheduler)
        && JobState::parse(&scheduler.state) != JobState::WaitingForScheduler
    {
        return style.warning(&ellipsize(&queued_banner(m, g), width, g));
    }
    if let Some(detail) = scheduler.detail.as_deref() {
        let detail = sanitize_plain_text(detail);
        return toned_lead_row(g.busy, &detail, StyleContext::warning, style, width, g);
    }
    // A service still waiting on a dependency counts as waiting, never also
    // as starting: the row reads `WAIT`.
    let starting = services
        .iter()
        .filter(|service| {
            service.status.as_deref() == Some("starting") && waiting_for(m, service).is_empty()
        })
        .map(|service| service.service_name.as_str())
        .collect::<Vec<_>>();
    // Services starting, then services waiting on a dependency, in one row.
    let waiting = services
        .iter()
        .map(|service| (service, waiting_for(m, service)))
        .filter(|(_, dependencies)| !dependencies.is_empty())
        .collect::<Vec<_>>();
    let mut pending = Vec::new();
    if !starting.is_empty() {
        pending.push(format!(
            "{} of {total} starting: {}",
            starting.len(),
            join_names(&starting, 3)
        ));
    }
    if let Some((first, dependencies)) = waiting.first() {
        // `1 of 3 waiting: api waiting for db` alone; after the starting
        // count just `api waiting for db`.
        let deps = dependencies
            .iter()
            .map(|dep| sanitize_plain_text(dep))
            .collect::<Vec<_>>()
            .join(", ");
        let mut text = format!(
            "{} waiting for {deps}",
            sanitize_plain_text(&first.service_name),
        );
        if starting.is_empty() {
            text = format!("{} of {total} waiting: {text}", waiting.len());
        }
        if waiting.len() > 1 {
            text.push_str(&format!(" (+{} more waiting)", waiting.len() - 1));
        }
        pending.push(text);
    }
    if !pending.is_empty() {
        let glyph = if starting.is_empty() {
            g.busy
        } else {
            g.starting
        };
        let lead = format!("{} ", style.warning(glyph));
        let room = width.saturating_sub(visible_width(&lead));
        let text = pending.join(&format!(" {} ", g.dot));
        return format!("{lead}{}", ellipsize(&text, room, g));
    }
    if total > 0
        && services
            .iter()
            .all(|service| matches!(service.status.as_deref(), Some("unknown") | None))
    {
        return style.muted(&format!("{} waiting for runtime state", g.busy));
    }
    // Colour marks the glyph only; the counts stay plain text.
    let counts = factual_service_counts(m, g);
    let (glyph, text) = counts.split_once(' ').unwrap_or((counts.as_str(), ""));
    let room = width.saturating_sub(visible_width(glyph) + 1);
    format!("{} {}", style.success(glyph), ellipsize(text, room, g))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CanonicalPhase {
    Queue,
    BootToReady,
    ActiveRun,
    Teardown,
    Done,
}

fn current_canonical_phase(m: &WatchFrameModel<'_>) -> CanonicalPhase {
    if m.snapshot.scheduler.terminal {
        return CanonicalPhase::Done;
    }
    if job_is_queued(&m.snapshot.scheduler) {
        return CanonicalPhase::Queue;
    }
    let services = &m.snapshot.services;
    let any_stopped = services
        .iter()
        .any(|s| s.status.as_deref() == Some("stopped"));
    if any_stopped {
        return CanonicalPhase::Teardown;
    }
    let any_readiness_pending = services
        .iter()
        .any(|s| s.status.as_deref() == Some("starting"));
    if any_readiness_pending {
        return CanonicalPhase::BootToReady;
    }
    CanonicalPhase::ActiveRun
}

/// How much of a declared phase's timing its chip states. The strip
/// shortens chips step by step until it fits its row, completed phases
/// first, and never cuts a number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PhaseChipDetail {
    /// Elapsed time and limit: `train 4h 15m / 5h`.
    Full,
    /// Completed phases drop their limit: `stage_weights 3m 58s`.
    CompletedElapsed,
    /// Completed phases drop their timing: `stage_weights`.
    CompletedName,
}

/// Plain text of one declared-phase chip at `detail`.
fn phase_chip_text(
    item: &hpc_compose::job::LivePhaseStripItem,
    detail: PhaseChipDetail,
    g: &Glyphs,
) -> String {
    use hpc_compose::job::LivePhaseStripItemState as State;
    let completed = matches!(item.state, State::Completed | State::CompletedOverrun);
    let mut label = sanitize_plain_text(&item.name).into_owned();
    if let Some(exp_count) = item.expected_count {
        label.push_str(&format!(" {}/{exp_count}", item.iteration));
    } else if item.iteration > 1 {
        label.push_str(&format!(" {}{}", g.times, item.iteration));
    }
    let show_elapsed = !(completed && detail >= PhaseChipDetail::CompletedName);
    let show_limit = !(completed && detail >= PhaseChipDetail::CompletedElapsed);
    if let Some(elapsed) = item.elapsed_seconds.filter(|_| show_elapsed) {
        label.push_str(&format!(" {}", format_duration_human(elapsed)));
        if let Some(limit) = item.expect_seconds.filter(|_| show_limit) {
            label.push_str(&format!(" / {}", format_duration_human(limit)));
        }
    }
    let glyph = match item.state {
        State::Completed => g.ok,
        State::Active => g.active,
        State::Overrun | State::CompletedOverrun => g.warn,
        State::Pending => g.dot,
    };
    let mut text = format!("{glyph} {label}");
    if matches!(item.state, State::Overrun | State::CompletedOverrun)
        && show_limit
        && let Some(warn) = item.warn_after_seconds
    {
        text.push_str(&format!(" (warn after {})", format_duration_human(warn)));
    }
    text
}

/// Colours a chip's leading state glyph; the label stays plain.
fn styled_phase_chip(
    style: &StyleContext,
    state: hpc_compose::job::LivePhaseStripItemState,
    text: &str,
) -> String {
    use hpc_compose::job::LivePhaseStripItemState as State;
    let (glyph, rest) = text.split_once(' ').unwrap_or((text, ""));
    let glyph = match state {
        State::Completed => style.success(glyph),
        State::Active => style.info(glyph),
        State::Overrun | State::CompletedOverrun => style.warning(glyph),
        State::Pending => style.muted(glyph),
    };
    if matches!(state, State::Pending) {
        format!("{glyph} {}", style.muted(rest))
    } else {
        format!("{glyph} {rest}")
    }
}

/// `PHASE ✓ stage_weights 3m 58s ▸ ● train 4h 15m / 5h`: the declared
/// phases (or the canonical ones), fitted to `width` cells.
fn render_phase_strip(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> String {
    let style = &m.style;
    if let Some(strip) = &m.snapshot.phase_strip
        && (!strip.main_phases.is_empty() || !strip.active_overlays.is_empty())
    {
        let overlays = strip
            .active_overlays
            .iter()
            .map(|ov| {
                let tag = format!(
                    "[{}:{} {}]",
                    sanitize_plain_text(&ov.track),
                    sanitize_plain_text(&ov.name),
                    format_duration_human(ov.elapsed_seconds)
                );
                if ov.overrun {
                    format!("{} {tag}", style.warning(g.warn))
                } else {
                    tag
                }
            })
            .collect::<Vec<_>>();
        let arrow = format!(" {} ", style.muted(g.select));
        let lead = style.muted("PHASE");
        let build = |detail: PhaseChipDetail| {
            let chips = strip
                .main_phases
                .iter()
                .map(|item| styled_phase_chip(style, item.state, &phase_chip_text(item, detail, g)))
                .collect::<Vec<_>>();
            let mut line = format!("{lead} {}", chips.join(&arrow));
            for overlay in &overlays {
                line.push(' ');
                line.push_str(overlay);
            }
            line
        };
        for detail in [
            PhaseChipDetail::Full,
            PhaseChipDetail::CompletedElapsed,
            PhaseChipDetail::CompletedName,
        ] {
            let line = build(detail);
            if visible_width(&line) <= width {
                return line;
            }
        }
        // Still too wide: count the completed phases instead of naming them,
        // then keep whole chips from the active phase on.
        let chips = strip
            .main_phases
            .iter()
            .map(|item| {
                styled_phase_chip(
                    style,
                    item.state,
                    &phase_chip_text(item, PhaseChipDetail::CompletedName, g),
                )
            })
            .collect::<Vec<_>>();
        let done = strip
            .main_phases
            .iter()
            .take_while(|item| {
                matches!(
                    item.state,
                    hpc_compose::job::LivePhaseStripItemState::Completed
                        | hpc_compose::job::LivePhaseStripItemState::CompletedOverrun
                )
            })
            .count()
            .min(chips.len().saturating_sub(1));
        let earlier = if done > 0 {
            format!("{} {done} done{arrow}", style.success(g.ok))
        } else {
            String::new()
        };
        let room = width.saturating_sub(visible_width(&lead) + 1 + visible_width(&earlier));
        let mut line = format!(
            "{lead} {earlier}{}",
            fit_segments(&chips[done..], &arrow, room, g, style)
        );
        for overlay in &overlays {
            if visible_width(&line) + 1 + visible_width(overlay) <= width {
                line.push(' ');
                line.push_str(overlay);
            }
        }
        return line;
    }

    let current = current_canonical_phase(m);
    let stages = [
        (CanonicalPhase::Queue, "queue"),
        (CanonicalPhase::BootToReady, "boot_to_ready"),
        (CanonicalPhase::ActiveRun, "active_run"),
        (CanonicalPhase::Teardown, "teardown"),
    ];
    let rank = |phase: CanonicalPhase| match phase {
        CanonicalPhase::Queue => 0u8,
        CanonicalPhase::BootToReady => 1,
        CanonicalPhase::ActiveRun => 2,
        CanonicalPhase::Teardown => 3,
        CanonicalPhase::Done => 4,
    };
    let cur_rank = rank(current);
    let mut parts = Vec::with_capacity(stages.len());
    for (phase, label) in stages {
        let r = rank(phase);
        // Done and current stages tint their glyph; the label stays plain.
        let item = if r < cur_rank {
            format!("{} {label}", style.success(g.ok))
        } else if r == cur_rank {
            format!("{} {label}", style.info(g.active))
        } else {
            style.muted(&format!("{} {label}", g.dot))
        };
        parts.push(item);
    }
    let arrow = format!(" {} ", style.muted(g.select));
    format!("{} {}", style.muted("PHASE"), parts.join(&arrow))
}

/// `JOBS  job 4 of 4 · ‹ 3 earlier  │  ● 94825 train    < > switch · J all`:
/// the tracked jobs around the watched one, with its position and how many
/// jobs did not fit on either side. Job IDs are never cut: a job that does
/// not fit whole is counted, not shown.
fn render_jobs_strip(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> String {
    let style = &m.style;
    let current = m.snapshot.record.job_id.as_str();
    // The state glyph carries the colour; IDs and names stay plain.
    let segment = |job: &ListedJob, with_name: bool| {
        let job_id = sanitize_plain_text(&job.record.job_id);
        let label = if with_name {
            format!("{job_id} {}", sanitize_plain_text(&job.name))
        } else {
            job_id.into_owned()
        };
        let glyph = job.state.glyph(g);
        if job.record.job_id == current {
            if style.color() {
                style.highlight(&format!("{glyph} {label}"))
            } else {
                format!("[{glyph} {label}]")
            }
        } else {
            format!("{} {label}", job.state.styled(style, glyph))
        }
    };
    let total = m.jobs.len();
    let current_index = m
        .jobs
        .iter()
        .position(|job| job.record.job_id == current)
        .unwrap_or(0);
    let full_hint = style.muted(&format!("< > switch {} J all", g.dot));
    let lead = format!(
        "{}  {}",
        style.heading("JOBS"),
        style.muted(&format!("job {} of {total}", current_index + 1))
    );
    let gap = format!("  {}  ", style.muted(g.dot));
    // At least three cells between the strip and the key hint.
    let budget_for = |hint: &str| {
        width.saturating_sub(visible_width(&lead) + visible_width(&gap) + visible_width(hint) + 3)
    };
    let separator = format!("  {}  ", style.muted(g.vbar));
    let sep_w = visible_width(&separator);
    let earlier_text = |count: usize| style.muted(&format!("{} {count} earlier", g.earlier));
    let later_text = |count: usize| style.muted(&format!("{} {count} later", g.more));
    let segments = m
        .jobs
        .iter()
        .map(|job| segment(job, true))
        .collect::<Vec<_>>();
    // Cells used by jobs `start..end` with their overflow markers.
    let used = |start: usize, end: usize, current_segment: &str| {
        let mut cells = 0usize;
        let mut parts = 0usize;
        if start > 0 {
            cells += visible_width(&earlier_text(start));
            parts += 1;
        }
        for (index, job_segment) in segments.iter().enumerate().take(end).skip(start) {
            cells += if index == current_index {
                visible_width(current_segment)
            } else {
                visible_width(job_segment)
            };
            parts += 1;
        }
        if end < total {
            cells += visible_width(&later_text(total - end));
            parts += 1;
        }
        cells + parts.saturating_sub(1) * sep_w
    };
    // The watched job with its name if that fits, else its ID alone; when
    // even that needs the room, the key hint shrinks to `J all`.
    let named = segments[current_index].clone();
    let id_only = segment(&m.jobs[current_index], false);
    let mut hint = full_hint;
    let mut budget = budget_for(&hint);
    if used(current_index, current_index + 1, &id_only) > budget {
        hint = style.muted("J all");
        budget = budget_for(&hint);
    }
    let current_segment = if used(current_index, current_index + 1, &named) <= budget {
        named
    } else {
        id_only
    };
    // Show as many earlier jobs as fit, then as many later ones.
    let mut start = current_index;
    while start > 0 && used(start - 1, current_index + 1, &current_segment) <= budget {
        start -= 1;
    }
    let mut end = current_index + 1;
    while end < total && used(start, end + 1, &current_segment) <= budget {
        end += 1;
    }
    let mut parts = Vec::new();
    if start > 0 {
        parts.push(earlier_text(start));
    }
    for (index, job_segment) in segments.iter().enumerate().take(end).skip(start) {
        parts.push(if index == current_index {
            current_segment.clone()
        } else {
            job_segment.clone()
        });
    }
    if end < total {
        parts.push(later_text(total - end));
    }
    let left = format!("{lead}{gap}{}", parts.join(&separator));
    compose_left_right(&left, &hint, width)
}

/// One metric row of the telemetry panel.
struct MetricSeries {
    label: String,
    values: Vec<Option<f64>>,
    /// Observed values the statistics read: the raw ticks of the window,
    /// never the chart's merged buckets when raw ticks are kept.
    raw: Vec<f64>,
    /// Run statistics of the shared derivation (mean, p95, peak), which a
    /// finished run's whole-run row states as the HTML report does.
    summary: Option<(Option<f64>, Option<f64>, Option<f64>)>,
    /// Newest raw reading of a live job (`None` when the newest tick has
    /// none: a gap, or a fleet sum broken by a partial tick).
    now: Option<f64>,
    /// Highest single-tick reading of the window, exact across merged
    /// buckets (`None` where peaks are not kept, as for per-node CPU).
    peak: Option<f64>,
    /// Full scale of the meter and waveform.
    scale: f64,
    unit: &'static str,
    /// The metric is a fleet sum, dropped where only part of the fleet
    /// reported: such stretches draw as partial, not as a gap or a dip.
    fleet_sum: bool,
}

/// Resamples bucket values onto `slots` evenly spaced points spanning
/// `0..span` seconds (`offsets` are seconds after the chart start). A slot
/// averages the buckets inside it, else holds the latest bucket within 1.5
/// intervals; anything farther is a gap (`None`).
fn resample_span(
    offsets: &[f64],
    values: &[Option<f64>],
    interval: u64,
    span: f64,
    slots: usize,
) -> Vec<Option<f64>> {
    if slots == 0 || offsets.is_empty() {
        return vec![None; slots];
    }
    let width = (span / slots as f64).max(f64::EPSILON);
    let hold = interval as f64 * 1.5;
    let mut out = Vec::with_capacity(slots);
    let mut cursor = 0usize;
    for slot in 0..slots {
        let lo = slot as f64 * width;
        let hi = lo + width;
        let mut sum = 0.0;
        let mut count = 0usize;
        let mut index = cursor;
        while index < offsets.len() && offsets[index] < hi {
            if offsets[index] >= lo
                && let Some(value) = values[index]
            {
                sum += value;
                count += 1;
            }
            index += 1;
        }
        if count > 0 {
            out.push(Some(sum / count as f64));
        } else {
            // Latest bucket at or before this slot.
            let latest = offsets[..index].partition_point(|offset| *offset <= lo);
            out.push(latest.checked_sub(1).and_then(|prev| {
                (lo - offsets[prev] <= hold)
                    .then_some(values[prev])
                    .flatten()
            }));
        }
        cursor = index;
    }
    out
}

/// Braille cell drawing two samples as bars of 1–4 dots (a reading of 0
/// still shows a baseline dot, so only gaps are blank).
fn braille_cell(left: Option<f64>, right: Option<f64>) -> char {
    const LEFT: [u32; 4] = [0x40, 0x04, 0x02, 0x01];
    const RIGHT: [u32; 4] = [0x80, 0x20, 0x10, 0x08];
    let dots = |value: Option<f64>, column: &[u32; 4]| {
        value.map_or(0, |v| {
            let height = 1 + (v.clamp(0.0, 1.0) * 3.0).round() as usize;
            column[..height].iter().sum::<u32>()
        })
    };
    char::from_u32(0x2800 + dots(left, &LEFT) + dots(right, &RIGHT)).unwrap_or(' ')
}

/// A waveform of exactly `cells` cells: Braille (two samples per cell) on
/// UTF-8 terminals, the ASCII ramp otherwise. A cell without readings draws
/// the shade where only part of the fleet reported (`partial`), else the
/// hatch (not observed).
fn render_waveform(
    slots: &[Option<f64>],
    partial: &[bool],
    scale: f64,
    cells: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> String {
    let scale = scale.max(f64::EPSILON);
    let norm = |value: Option<f64>| value.map(|v| v / scale);
    let mut out = String::new();
    for cell in 0..cells {
        let left = slots.get(cell * 2).copied().flatten();
        let right = slots.get(cell * 2 + 1).copied().flatten();
        if left.is_none() && right.is_none() {
            let partial_cell = partial.get(cell * 2).copied().unwrap_or(false)
                || partial.get(cell * 2 + 1).copied().unwrap_or(false);
            out.push_str(&if partial_cell {
                style.warning(g.shade)
            } else {
                style.muted(g.hatch)
            });
        } else if g.braille {
            out.push_str(&style.info(&braille_cell(norm(left), norm(right)).to_string()));
        } else {
            let value = merge_weighted(norm(left), 1.0, norm(right), 1.0).unwrap_or(0.0);
            let index = (value.clamp(0.0, 1.0) * 7.0).round() as usize;
            out.push_str(&style.info(g.ramp[index.min(7)]));
        }
    }
    out
}

/// A statistic such as `91%` or `2547W`; `—` when not stated, never `0`.
fn format_metric_value(value: Option<f64>, unit: &str, g: &Glyphs) -> String {
    value.map_or_else(|| g.none.to_string(), |v| format!("{}{unit}", whole(v)))
}

/// A whole number, rounded half away from zero like the header gauges'
/// `round()`. Every number a frame shows twice goes through here: `{:.0}`
/// alone rounds halves to even, so 32.5 % read 32 % in the panel and 33 % in
/// the header of the same frame, and 900.5 W read 900 W and 901 W.
fn whole(value: f64) -> String {
    // `+ 0.0` turns a rounded `-0.0` into `0`.
    format!("{:.0}", value.round() + 0.0)
}

/// `M:SS` (or `H:MM:SS`) for the time ruler, without a sign.
fn ruler_clock(seconds: f64) -> String {
    let total = seconds.max(0.0).round() as u64;
    if total >= 3_600 {
        format!(
            "{}:{:02}:{:02}",
            total / 3_600,
            (total % 3_600) / 60,
            total % 60
        )
    } else {
        format!("{}:{:02}", total / 60, total % 60)
    }
}

/// `+M:SS` (or `+H:MM:SS`) offsets for the time ruler and finding windows.
fn ruler_label(seconds: f64) -> String {
    format!("+{}", ruler_clock(seconds))
}

/// What the time ruler counts from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RulerAnchor {
    /// Offsets after the chart start (`+0:00 … +1:32:40`).
    Start,
    /// Time before the chart end, which reads `now` for a live job and
    /// `end` for a finished one (`-15:00 … now`).
    End(&'static str),
}

/// Time ruler of exactly `cells` cells counting from the chart start.
fn render_time_ruler(span_seconds: f64, cells: usize) -> String {
    render_anchored_ruler(span_seconds, cells, RulerAnchor::Start)
}

/// Time ruler of exactly `cells` cells: both ends, and quarter marks
/// wherever they fit without colliding.
fn render_anchored_ruler(span_seconds: f64, cells: usize, anchor: RulerAnchor) -> String {
    /// Writes `label` at `position` unless it would touch another label.
    fn place(row: &mut [char], position: usize, label: &str) {
        let chars = label.chars().collect::<Vec<_>>();
        let cells = row.len();
        let start = position.min(cells.saturating_sub(chars.len()));
        let end = start + chars.len();
        let free = (start.saturating_sub(2)..(end + 2).min(cells)).all(|index| row[index] == ' ');
        if end <= cells && free {
            row[start..end].copy_from_slice(&chars);
        }
    }
    let label_at = |fraction: f64| match anchor {
        RulerAnchor::Start => ruler_label(span_seconds * fraction),
        RulerAnchor::End(end) if fraction >= 1.0 => end.to_string(),
        RulerAnchor::End(_) => format!("-{}", ruler_clock(span_seconds * (1.0 - fraction))),
    };
    let mut row = vec![' '; cells];
    let start_label = label_at(0.0);
    place(&mut row, 0, &start_label);
    let end_label = label_at(1.0);
    place(
        &mut row,
        cells.saturating_sub(end_label.chars().count()),
        &end_label,
    );
    let mut previous = start_label;
    for quarter in 1..4 {
        let label = label_at(quarter as f64 / 4.0);
        // Short spans round several ticks to the same second; label it once.
        if label == previous || label == end_label {
            continue;
        }
        let center = cells * quarter / 4;
        place(
            &mut row,
            center.saturating_sub(label.chars().count() / 2),
            &label,
        );
        previous = label;
    }
    row.into_iter().collect()
}

/// The samples and time range one telemetry chart shows.
struct ChartView<'a> {
    samples: Cow<'a, [TelemetryTickSample]>,
    /// Seconds after the chart start of every sample.
    offsets: Vec<f64>,
    /// Unix timestamp of the left edge of the chart (`0.0` offset), when known.
    start_unix: Option<u64>,
    /// Seconds one sample stands for.
    interval: u64,
    /// Seconds the chart spans.
    span: f64,
    anchor: RulerAnchor,
}

/// Sampler interval in seconds: the finished run's, else the live
/// sampler's.
fn sampler_interval_seconds(m: &WatchFrameModel<'_>) -> Option<u64> {
    m.finished
        .map(|run| run.headline.interval_seconds)
        .or_else(|| m.telemetry.and_then(|t| t.interval_seconds))
        .filter(|interval| *interval > 0)
}

/// What the telemetry charts show for the selected window (`t`).
fn chart_view<'a>(m: &'a WatchFrameModel<'_>) -> ChartView<'a> {
    let history: Cow<'a, [TelemetryTickSample]> = if m.telemetry_history.is_empty() {
        Cow::Owned(
            m.telemetry
                .map(WatchTelemetry::to_tick_sample)
                .into_iter()
                .collect(),
        )
    } else {
        Cow::Borrowed(m.telemetry_history)
    };
    let sampler = sampler_interval_seconds(m);
    let origin = match m.finished {
        Some(run) => Some(run.t0_unix),
        None => live_chart_origin(m.snapshot, &history),
    };
    let newest = history
        .iter()
        .rev()
        .find_map(TelemetryTickSample::newest_at);
    let tick = sampler.unwrap_or_else(|| telemetry_history_interval(&history, None));
    let settled = m.finished.is_some() || m.archive_mode || m.snapshot.scheduler.terminal;
    let end_unix = match m.finished {
        Some(run) => Some(run.t_end_unix.max(newest.unwrap_or(0))),
        None => newest.map(|newest| {
            let end = newest + tick;
            // A stalled sampler reads as not observed up to now.
            if !settled && m.now > end + 2 * tick {
                m.now
            } else {
                end
            }
        }),
    };
    match m.telemetry_window.span_seconds() {
        None => {
            let interval = telemetry_history_interval(&history, sampler);
            let offsets = history_offsets_from(&history, interval, origin);
            let data_end = offsets.last().copied().unwrap_or(0.0) + interval as f64;
            let span = match (origin, end_unix) {
                (Some(origin), Some(end)) if end > origin => ((end - origin) as f64).max(data_end),
                _ => data_end,
            };
            ChartView {
                samples: history,
                offsets,
                start_unix: origin,
                interval,
                span,
                anchor: RulerAnchor::Start,
            }
        }
        Some(window) => {
            let end = end_unix.unwrap_or(m.now);
            let start = end.saturating_sub(window).max(origin.unwrap_or(0));
            let source: &[TelemetryTickSample] = if m.telemetry_recent.is_empty() {
                &history
            } else {
                m.telemetry_recent
            };
            let samples = source
                .iter()
                .filter(|sample| sample.at.is_some_and(|at| at >= start && at <= end))
                .cloned()
                .collect::<Vec<_>>();
            let interval = telemetry_history_interval(&samples, sampler);
            let offsets = samples
                .iter()
                .map(|sample| sample.at.unwrap_or(start).saturating_sub(start) as f64)
                .collect();
            ChartView {
                samples: Cow::Owned(samples),
                offsets,
                start_unix: Some(start),
                interval,
                span: end.saturating_sub(start).max(1) as f64,
                anchor: RulerAnchor::End(if settled { "end" } else { "now" }),
            }
        }
    }
}

/// Whether the job has no GPU to chart: no GPU reading exists anywhere and
/// the spec does not ask for GPUs (or cannot be read).
fn job_is_cpu_only(m: &WatchFrameModel<'_>) -> bool {
    if m.gpu_requested == Some(true) {
        return false;
    }
    let gpu_reading = |sample: &TelemetryTickSample| {
        sample.gpu_util_pct.is_some() || sample.vram_pct.is_some() || sample.power_w.is_some()
    };
    !(m.telemetry_history.iter().any(gpu_reading)
        || m.telemetry_recent.iter().any(gpu_reading)
        || m.telemetry.is_some_and(|t| !t.gpu_nodes.is_empty())
        || m.finished.is_some_and(|run| run.gpu_util.is_some()))
}

/// Telemetry uptime in whole percent, never rounded up (as the report
/// floors it), so `99.96` reads `99%`.
fn floor_percent(percent: f64) -> u64 {
    if percent >= 100.0 {
        100
    } else {
        percent.max(0.0).floor() as u64
    }
}

/// Telemetry uptime in whole percent routed through [`format_uptime_pct_floor`]
/// so any non-zero unobserved time never displays as `100%`.
fn floor_uptime_percent(percent: f64, unobserved_seconds: f64) -> u64 {
    floor_percent(format_uptime_pct_floor(percent, unobserved_seconds))
}

/// Computes live telemetry uptime for `m`, incorporating job start origin,
/// live wall-clock time for active stalls, and the per-node max gap tracked
/// by [`SamplerTail`].
fn live_uptime_for_model(m: &WatchFrameModel<'_>) -> Option<LiveUptime> {
    let history = m.telemetry_history;
    let interval = telemetry_history_interval(history, sampler_interval_seconds(m));
    let origin = m.snapshot.job_started_at_unix.filter(|&start| start > 0);
    let now_if_live = (!m.snapshot.scheduler.terminal && !m.archive_mode).then_some(m.now);
    live_uptime_for(
        history,
        interval,
        origin,
        now_if_live,
        m.telemetry_max_node_gap_s,
    )
}

/// `2/2 · telemetry uptime 97%`: the nodes that reported and the telemetry
/// uptime, from the shared derivation for a finished run and from the
/// history so far for a live one.
fn telemetry_nodes_text(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    if let Some(run) = m.finished {
        let unobserved = run.headline.unobserved_seconds.unwrap_or(0.0);
        let uptime = run.headline.telemetry_uptime_pct.map_or_else(
            || format!("telemetry uptime {}", g.none),
            |pct| {
                format!(
                    "telemetry uptime {}%",
                    floor_uptime_percent(pct, unobserved)
                )
            },
        );
        return format!(
            "{}/{} {} {uptime}",
            run.headline.observed_nodes, run.headline.expected_nodes, g.dot
        );
    }
    let history = m.telemetry_history;
    let (reporting, expected) = m
        .telemetry
        .and_then(WatchTelemetry::node_coverage)
        .or_else(|| {
            history
                .last()
                .filter(|sample| sample.nodes_expected > 0)
                .map(|sample| (sample.nodes_reporting, sample.nodes_expected))
        })
        .unwrap_or((0, 0));
    let uptime = live_uptime_for_model(m).map_or_else(
        || "no samples yet".to_string(),
        |uptime| {
            format!(
                "telemetry uptime {}%",
                floor_uptime_percent(uptime.percent, uptime.missing_seconds as f64)
            )
        },
    );
    if expected > 0 {
        format!("{reporting}/{expected} {} {uptime}", g.dot)
    } else {
        uptime
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LiveNowCollector {
    Gpu,
    Cpu,
}

/// Picks the newest observation for `collector` from `live_pool` within
/// `<= 2 * nominal` of `reference_ts`, skipping healthy staggered ticks from
/// the other collector while stopping on full gaps or stale readings.
fn pick_live_now_sample(
    live_pool: &[TelemetryTickSample],
    collector: LiveNowCollector,
    reference_ts: Option<u64>,
    max_age: u64,
) -> Option<&TelemetryTickSample> {
    let last = live_pool.last()?;
    let Some(ref_ts) = reference_ts else {
        // Untimed synthetic ticks: keep the newest sample verbatim.
        return (!last.is_gap()).then_some(last);
    };
    for sample in live_pool.iter().rev() {
        if sample
            .newest_at()
            .is_some_and(|at| ref_ts.saturating_sub(at) > max_age)
        {
            return None;
        }
        if sample.is_gap() {
            return None;
        }
        match collector {
            LiveNowCollector::Gpu => {
                if sample.has_gpu_reading() || sample.degraded_or_missing {
                    return Some(sample);
                }
                // Healthy standalone CPU-only tick: keep scanning within max_age.
            }
            LiveNowCollector::Cpu => {
                if sample.cpu_util_pct.is_some() {
                    return Some(sample);
                }
                // Standalone GPU-only tick: keep scanning within max_age.
            }
        }
    }
    None
}

/// Renders the finished-run NODES track directly from `run.coverage_windows`,
/// matching the HTML report's coverage timeline.
fn render_finished_nodes_track(
    run: &FinishedRun,
    start_unix: u64,
    span: f64,
    wave_cells: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> (String, bool) {
    let best = best_observed_fraction(&run.coverage_windows);
    let slots = wave_cells * 2;
    let slot_width = (span / slots as f64).max(f64::EPSILON);
    let chart_end = start_unix as f64 + span;
    let nominal = run.headline.interval_seconds.max(1) as f64;
    let last_idx = run.coverage_windows.len().saturating_sub(1);
    let mut coverage_slots = Vec::with_capacity(slots);
    for slot in 0..slots {
        let slot_lo = start_unix as f64 + slot as f64 * slot_width;
        let slot_hi = slot_lo + slot_width;
        let mut covered = 0.0f64;
        let mut has_partial = false;
        for (idx, window) in run.coverage_windows.iter().enumerate() {
            if window.observed_fraction <= 0.0 {
                continue;
            }
            let w_start = window.start_unix as f64;
            let mut w_end = window.end_unix as f64;
            // Extend the final window over <= 1 nominal interval of chart-end
            // rounding slack when it reaches `t_end_unix`, so a 100%-covered
            // run does not get a spurious trailing hatch cell.
            if idx == last_idx
                && window.end_unix >= run.t_end_unix
                && chart_end <= (window.end_unix as f64 + nominal)
            {
                w_end = w_end.max(chart_end);
            }
            if w_end <= slot_lo || w_start >= slot_hi {
                continue;
            }
            let overlap = (w_end.min(slot_hi) - w_start.max(slot_lo)).max(0.0);
            if overlap > 0.0 {
                covered += overlap;
                if window_is_partial(window, best) {
                    has_partial = true;
                }
            }
        }
        let uncovered = (slot_width - covered).max(0.0);
        let level = if covered <= 1e-6 || (uncovered > 1e-6 && uncovered >= slot_width * 0.5) {
            None
        } else if has_partial || uncovered >= nominal {
            Some(1.0)
        } else {
            Some(2.0)
        };
        coverage_slots.push(level);
    }
    let mut track = String::new();
    let mut any_partial = false;
    for cell in 0..wave_cells {
        let worst = [cell * 2, cell * 2 + 1]
            .iter()
            .map(|slot| coverage_slots.get(*slot).copied().flatten())
            .try_fold(f64::INFINITY, |worst, level| level.map(|l| worst.min(l)));
        track.push_str(&match worst {
            Some(level) if level >= 2.0 => style.success(g.full),
            Some(level) if level >= 1.0 => {
                any_partial = true;
                style.warning(g.shade)
            }
            _ => style.muted(g.hatch),
        });
    }
    (track, any_partial)
}

/// Renders the live NODES track from history samples, ignoring standalone
/// staggered CPU-only ticks on GPU-primary runs when a GPU tick exists strictly
/// closer than `nominal_interval`.
fn render_live_nodes_track(
    samples: &[TelemetryTickSample],
    view: &ChartView<'_>,
    gpu_primary: bool,
    nominal_interval: u64,
    wave_cells: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> (String, bool) {
    let nominal = nominal_interval.max(1) as f64;
    let gpu_offsets: Vec<f64> = if gpu_primary {
        samples
            .iter()
            .zip(&view.offsets)
            .filter_map(|(sample, &offset)| sample.has_gpu_reading().then_some(offset))
            .collect()
    } else {
        Vec::new()
    };
    let mut filtered_offsets = Vec::with_capacity(samples.len());
    let mut coverage = Vec::with_capacity(samples.len());
    for (sample, &offset) in samples.iter().zip(&view.offsets) {
        if gpu_primary && !sample.has_gpu_reading() && sample.cpu_util_pct.is_some() {
            // Skip staggered standalone CPU-only ticks when a GPU tick exists
            // strictly within `< nominal_interval`; real GPU outages at
            // `>= nominal_interval` remain visible as gaps.
            let pos = gpu_offsets.partition_point(|&gpu_off| gpu_off < offset);
            let near_left = pos
                .checked_sub(1)
                .is_some_and(|idx| (offset - gpu_offsets[idx]).abs() < nominal);
            let near_right = gpu_offsets
                .get(pos)
                .is_some_and(|&gpu_off| (gpu_off - offset).abs() < nominal);
            if near_left || near_right {
                continue;
            }
        }
        filtered_offsets.push(offset);
        coverage.push(Some(if sample.primary_missing(gpu_primary) {
            0.0
        } else if sample.is_partial() {
            1.0
        } else {
            2.0
        }));
    }
    let slots = wave_cells * 2;
    let resample_interval = if filtered_offsets.len() < samples.len() {
        view.interval.max(nominal_interval.max(1))
    } else {
        view.interval
    };
    let coverage_slots = resample_span(
        &filtered_offsets,
        &coverage,
        resample_interval,
        view.span,
        slots,
    );
    let mut track = String::new();
    let mut any_partial = false;
    for cell in 0..wave_cells {
        // A cell is only as observed as its worse half: a half without
        // readings makes the whole cell read not observed.
        let worst = [cell * 2, cell * 2 + 1]
            .iter()
            .map(|slot| coverage_slots.get(*slot).copied().flatten())
            .try_fold(f64::INFINITY, |worst, level| level.map(|l| worst.min(l)));
        track.push_str(&match worst {
            Some(level) if level >= 2.0 => style.success(g.full),
            Some(level) if level >= 1.0 => {
                any_partial = true;
                style.warning(g.shade)
            }
            _ => style.muted(g.hatch),
        });
    }
    (track, any_partial)
}

/// `╭─ Telemetry · last 15 min · 5s per column ─╮` with one row per metric
/// (label, meter, statistics, waveform), the node track, and a time ruler.
/// GPU jobs chart GPU %, VRAM, POWER, and CPU %; a CPU-only job charts CPU %
/// and, on several nodes, each node's CPU.
/// The framed telemetry panel and the time each chart column spans.
struct TelemetryPanel {
    rows: Vec<String>,
    seconds_per_column: u64,
}

fn render_telemetry_panel(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    used_live_tick: bool,
) -> TelemetryPanel {
    let style = &m.style;
    let view = chart_view(m);
    let samples = view.samples.as_ref();
    let settled = m.finished.is_some();
    let inner = width.saturating_sub(4);
    const METER: usize = 10;
    const LABEL_MIN: usize = 6;
    const LABEL_MAX: usize = 10;

    let cpu_only = job_is_cpu_only(m);
    // A finished run's whole-run statistics read its raw ticks and the
    // shared run summary, not the chart's merged buckets.
    let whole_finished = m
        .finished
        .filter(|_| m.telemetry_window == TelemetryWindow::WholeRun);
    let raw_samples: &[TelemetryTickSample] = whole_finished.map_or(samples, |run| &run.ticks);
    let raw = |pick: fn(&TelemetryTickSample) -> Option<f64>| {
        raw_samples.iter().filter_map(pick).collect::<Vec<_>>()
    };
    let peak = |pick: fn(&TickPeaks) -> Option<f64>| {
        raw_samples
            .iter()
            .filter_map(|sample| pick(&sample.peaks()))
            .reduce(f64::max)
    };
    // Live `now` selection:
    // - Non-whole-run windows (`last 5 min`, `last 15 min`) ONLY inspect
    //   `samples` inside that window so an empty window never shows stale data.
    // - `WholeRun` uses the raw recent buffer (falling back to `samples`) and,
    //   when the frame kept a timestamped refresh (`!used_live_tick`), aligns
    //   panel `now` with that same chosen refresh measurement.
    let nominal = sampler_interval_seconds(m)
        .or_else(|| (samples.len() >= 2).then_some(view.interval))
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1);
    let max_age = nominal.saturating_mul(2);
    let live_pool: &[TelemetryTickSample] = if settled {
        &[]
    } else if m.telemetry_window != TelemetryWindow::WholeRun {
        samples
    } else if !m.telemetry_recent.is_empty() {
        m.telemetry_recent
    } else {
        samples
    };
    let pool_newest_ts = live_pool
        .iter()
        .rev()
        .find_map(TelemetryTickSample::newest_at);
    let refresh_sample = if !settled
        && !used_live_tick
        && m.telemetry_window == TelemetryWindow::WholeRun
        && let Some(telemetry) = m.telemetry
        && let Some(sampled_at) = telemetry.sampled_at
    {
        let ref_ts = pool_newest_ts
            .map_or(sampled_at, |p| p.max(sampled_at))
            .max(m.now);
        let newer_gap = live_pool
            .last()
            .is_some_and(|s| s.is_gap() && s.newest_at().is_some_and(|at| at > sampled_at));
        let fresh = ref_ts.saturating_sub(sampled_at) <= max_age;
        let preferred =
            pool_newest_ts.is_none_or(|p| sampled_at >= p) || !m.telemetry_recent.is_empty();
        (fresh && !newer_gap && preferred).then(|| telemetry.to_tick_sample())
    } else {
        None
    };
    let reference_ts = pool_newest_ts.map(|newest| newest.max(m.now));
    let gpu_now_sample = if settled {
        None
    } else {
        refresh_sample.as_ref().or_else(|| {
            pick_live_now_sample(live_pool, LiveNowCollector::Gpu, reference_ts, max_age)
        })
    };
    let cpu_now_sample = if settled {
        None
    } else {
        refresh_sample.as_ref().or_else(|| {
            pick_live_now_sample(live_pool, LiveNowCollector::Cpu, reference_ts, max_age)
        })
    };
    let summary =
        |stats: Option<&UtilizationSummary>| stats.map(|stats| (stats.mean, stats.p95, stats.max));
    let mut series = Vec::new();
    if !cpu_only {
        let power_scale = samples
            .iter()
            .rev()
            .find_map(|sample| sample.power_limit_w)
            .filter(|limit| *limit > 0.0)
            .unwrap_or_else(|| {
                samples
                    .iter()
                    .filter_map(|sample| sample.power_w)
                    .fold(100.0, f64::max)
            });
        series.push(MetricSeries {
            label: "GPU %".to_string(),
            values: samples.iter().map(|s| s.gpu_util_pct).collect(),
            raw: raw(|s| s.gpu_util_pct),
            now: gpu_now_sample.and_then(|s| s.gpu_util_pct),
            peak: peak(|p| p.gpu_util_pct),
            summary: summary(whole_finished.and_then(|run| run.gpu_util.as_ref())),
            scale: 100.0,
            unit: "%",
            fleet_sum: false,
        });
        series.push(MetricSeries {
            label: "VRAM".to_string(),
            values: samples.iter().map(|s| s.vram_pct).collect(),
            raw: raw(|s| s.vram_pct),
            now: gpu_now_sample.and_then(|s| s.vram_pct),
            peak: peak(|p| p.vram_pct),
            summary: None,
            scale: 100.0,
            unit: "%",
            fleet_sum: true,
        });
        series.push(MetricSeries {
            label: "POWER".to_string(),
            values: samples.iter().map(|s| s.power_w).collect(),
            raw: raw(|s| s.power_w),
            now: gpu_now_sample.and_then(|s| s.power_w),
            peak: peak(|p| p.power_w),
            summary: None,
            scale: power_scale,
            unit: "W",
            fleet_sum: true,
        });
    }
    series.push(MetricSeries {
        label: "CPU %".to_string(),
        values: samples.iter().map(|s| s.cpu_util_pct).collect(),
        raw: raw(|s| s.cpu_util_pct),
        now: cpu_now_sample.and_then(|s| s.cpu_util_pct),
        peak: peak(|p| p.cpu_util_pct),
        summary: summary(whole_finished.and_then(|run| run.cpu_util.as_ref())),
        scale: 100.0,
        unit: "%",
        fleet_sum: false,
    });
    if cpu_only {
        // One row per node (up to three) when the job spans several.
        let mut nodes: Vec<&str> = Vec::new();
        for sample in samples {
            for (node, _) in &sample.cpu_nodes {
                if !nodes.contains(&node.as_str()) {
                    nodes.push(node);
                }
            }
        }
        nodes.sort_unstable();
        if nodes.len() >= 2 {
            let node_value = |sample: &TelemetryTickSample, node: &str| {
                sample
                    .cpu_nodes
                    .iter()
                    .find(|(name, _)| name == node)
                    .map(|(_, value)| *value)
            };
            for node in nodes.into_iter().take(3) {
                series.push(MetricSeries {
                    label: sanitize_plain_text(node).into_owned(),
                    values: samples
                        .iter()
                        .map(|sample| node_value(sample, node))
                        .collect(),
                    raw: raw_samples
                        .iter()
                        .filter_map(|sample| node_value(sample, node))
                        .collect(),
                    now: cpu_now_sample.and_then(|sample| node_value(sample, node)),
                    peak: None,
                    summary: None,
                    scale: 100.0,
                    unit: "%",
                    fleet_sum: false,
                });
            }
        }
    }

    // Statistics first: their column is as wide as its widest entry.
    let stats_header = if settled {
        format!("mean {} p95 {} peak", g.dot, g.dot)
    } else {
        format!("now {} p95 {} peak", g.dot, g.dot)
    };
    let stats = series
        .iter()
        .map(|metric| {
            let observed = &metric.raw;
            let (summary_mean, summary_p95, summary_peak) = metric.summary.unwrap_or_default();
            let mean = summary_mean.or_else(|| {
                (!observed.is_empty()).then(|| observed.iter().sum::<f64>() / observed.len() as f64)
            });
            // A live row leads with the newest reading; where the newest
            // tick has none (a gap, or a fleet sum broken by a partial tick)
            // it is not stated rather than an older value.
            let lead = if settled { mean } else { metric.now };
            let p95 = summary_p95.or_else(|| percentile_linear(observed, 95.0));
            // The newest reading is part of the window, so the peak is never
            // below it, even where only bucket means are kept.
            let peak = summary_peak
                .or(metric.peak)
                .or_else(|| observed.iter().copied().reduce(f64::max))
                .map(|peak| metric.now.map_or(peak, |now| peak.max(now)));
            let text = format!(
                "{} {} {} {} {}",
                format_metric_value(lead, metric.unit, g),
                g.dot,
                format_metric_value(p95, metric.unit, g),
                g.dot,
                format_metric_value(peak, metric.unit, g),
            );
            (lead, text)
        })
        .collect::<Vec<_>>();
    let stats_width = stats
        .iter()
        .map(|(_, text)| visible_width(text))
        .chain(std::iter::once(visible_width(&stats_header)))
        .max()
        .unwrap_or(0);
    let label_width = series
        .iter()
        .map(|metric| visible_width(&metric.label))
        .chain(std::iter::once(visible_width("NODES")))
        .max()
        .unwrap_or(LABEL_MIN)
        .clamp(LABEL_MIN, LABEL_MAX);
    let nodes_text = telemetry_nodes_text(m, g);
    let text_width = METER + 1 + stats_width;
    let wave_cells = inner
        .saturating_sub(label_width + 1 + text_width + 1)
        .max(1);
    let slots = wave_cells * 2;
    let partial_flags = samples
        .iter()
        .map(|sample| Some(f64::from(u8::from(!sample.is_gap() && sample.is_partial()))))
        .collect::<Vec<_>>();
    let partial_slots = resample_span(
        &view.offsets,
        &partial_flags,
        view.interval,
        view.span,
        slots,
    )
    .into_iter()
    .map(|flag| flag.is_some_and(|flag| flag > 0.0))
    .collect::<Vec<_>>();
    let no_partial = vec![false; slots];

    let mut content = Vec::with_capacity(series.len() + 2);
    for (metric, (lead, text)) in series.iter().zip(&stats) {
        let meter_percent = lead.map_or(0, |v| {
            ((v / metric.scale.max(f64::EPSILON)) * 100.0).round() as u64
        });
        let meter = if lead.is_some() {
            style.info(&gauge_bar(meter_percent, METER, g))
        } else {
            style.muted(&g.hatch.repeat(METER))
        };
        let wave = render_waveform(
            &resample_span(
                &view.offsets,
                &metric.values,
                view.interval,
                view.span,
                slots,
            ),
            if metric.fleet_sum {
                &partial_slots
            } else {
                &no_partial
            },
            metric.scale,
            wave_cells,
            g,
            style,
        );
        content.push(format!(
            "{} {meter} {} {wave}",
            style.muted(&pad_line(
                &ellipsize_start(&metric.label, label_width, g),
                label_width
            )),
            pad_line(text, stats_width),
        ));
    }

    // Node track: for finished runs derive directly from `coverage_windows`
    // (matching the HTML report); for live runs judge on the primary collector,
    // ignoring staggered standalone CPU-only ticks when a GPU tick is nearby.
    let gpu_primary = gpu_is_primary(m.finished.map_or(m.telemetry_history, |run| &run.ticks));
    let (track, any_partial) = if let Some(run) =
        m.finished.filter(|run| !run.coverage_windows.is_empty())
        && let Some(start_unix) = view.start_unix
    {
        render_finished_nodes_track(run, start_unix, view.span, wave_cells, g, style)
    } else {
        render_live_nodes_track(samples, &view, gpu_primary, nominal, wave_cells, g, style)
    };
    content.push(format!(
        "{} {} {track}",
        style.muted(&pad_line("NODES", label_width)),
        pad_line(&ellipsize(&nodes_text, text_width, g), text_width),
    ));
    content.push(format!(
        "{} {} {}",
        pad_line("", label_width + 1 + METER),
        style.muted(&pad_line(&stats_header, stats_width)),
        style.muted(&render_anchored_ruler(view.span, wave_cells, view.anchor)),
    ));
    let per_column = ((view.span / wave_cells as f64).round() as u64).max(1);
    let title = format!(
        "{} {} {} {} {} per column",
        style.heading("Telemetry"),
        g.dot,
        m.telemetry_window.label(),
        g.dot,
        format_duration_human(per_column),
    );
    let mut legend = format!("{} not observed", g.hatch);
    if any_partial {
        legend.push_str(&format!(" {} {} partial", g.dot, g.shade));
    }
    let rows = content.len() + 2;
    TelemetryPanel {
        rows: framed_panel(
            &title,
            &style.muted(&legend),
            content,
            width,
            rows,
            false,
            g,
            style,
        ),
        seconds_per_column: per_column,
    }
}

/// Service-name column of the DAG view: wide enough for the `LIFECYCLE`
/// label, ellipsized beyond the maximum.
const DAG_NAME_MIN_WIDTH: usize = 9;
const DAG_NAME_MAX_WIDTH: usize = 18;
/// Cells reserved for the note after each lifecycle track.
const LIFECYCLE_NOTE_WIDTH: usize = 18;

/// The connector for a `depends_on` condition: `─▶` started, `═▶` healthy,
/// `┄▶` completed successfully (ASCII `->`, `=>`, `..>`).
fn dependency_connector(style: &StyleContext, condition: &str) -> &'static str {
    let token = design_tokens().dependency_edges.for_condition(condition);
    if style.unicode() {
        token.unicode.as_str()
    } else {
        token.ascii.as_str()
    }
}

/// Full-screen service DAG plus lifecycle timeline, toggled with `D`.
/// Services are listed by dependency layer; each row names the services it
/// unblocks, and the timeline shows when each one started, became ready,
/// and exited.
fn render_dag_view(
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    height: usize,
) -> Vec<String> {
    if height == 0 {
        return Vec::new();
    }
    let style = &m.style;
    let inner = width.saturating_sub(4);
    let queued = job_is_queued(&m.snapshot.scheduler);
    let row_for = |name: &str| {
        m.snapshot
            .services
            .iter()
            .find(|service| service.service_name == name)
    };
    // (layer, name) in display order: graph layers first, snapshot order within.
    let order: Vec<(Option<usize>, &str)> = match m.service_graph {
        Some(graph) => {
            let mut nodes = graph.nodes.iter().collect::<Vec<_>>();
            nodes.sort_by_key(|node| node.layer);
            nodes
                .into_iter()
                .map(|node| (Some(node.layer), node.name.as_str()))
                .collect()
        }
        None => m
            .snapshot
            .services
            .iter()
            .map(|service| (None, service.service_name.as_str()))
            .collect(),
    };
    let name_width = order
        .iter()
        .map(|(_, name)| UnicodeWidthStr::width(*name))
        .max()
        .unwrap_or(DAG_NAME_MIN_WIDTH)
        .clamp(DAG_NAME_MIN_WIDTH, DAG_NAME_MAX_WIDTH);
    let node_for = |name: &str| {
        row_for(name)
            .and_then(|service| service.nodelist.as_deref())
            .or_else(|| {
                m.service_graph
                    .and_then(|graph| graph.node(name))
                    .and_then(|node| node.node_placement.as_deref())
            })
            .map(|raw| sanitize_plain_text(raw).into_owned())
            .unwrap_or_else(|| "-".to_string())
    };
    let nodes = order
        .iter()
        .map(|(_, name)| node_for(name))
        .collect::<Vec<_>>();
    let node_width = node_column_width(nodes.iter().map(String::as_str));

    let mut content = Vec::new();
    match m.service_graph {
        None => {
            content.push(style.muted(
                "dependency graph unavailable (compose file not readable); listing services",
            ))
        }
        Some(graph) if graph.cycle_broken => {
            content.push(style.warning("depends_on contains a cycle; layers are approximate"))
        }
        Some(graph) if graph.edges.is_empty() => {
            content.push(style.muted("no depends_on edges: every service starts at once"));
        }
        Some(_) => {}
    }
    content.push(style.muted(&format!(
        "  {} {} {} {} {} THEN",
        pad_line("LAYER", 5),
        pad_line("SERVICE", name_width),
        pad_line("STATE", STATE_COLUMN_WIDTH),
        pad_line("READY", READY_COLUMN_MAX_WIDTH),
        pad_line("NODE", node_width),
    )));
    let selected_name = selected.map(|service| service.service_name.as_str());
    for ((layer, name), node) in order.iter().zip(&nodes) {
        let service = row_for(name);
        let state = service.map_or("-", |service| service_display_label(m, service, queued));
        let ready = match service.and_then(|service| service_ready_label(m, service, g)) {
            Some((probe, mark)) => {
                let probe_cells =
                    READY_COLUMN_MAX_WIDTH.saturating_sub(1 + UnicodeWidthStr::width(mark));
                styled_ready_label(style, &ellipsize(&probe, probe_cells, g), mark, g)
            }
            None => "-".to_string(),
        };
        let mut then = m
            .service_graph
            .map(|graph| {
                graph
                    .edges
                    .iter()
                    .filter(|edge| edge.from == *name)
                    .map(|edge| {
                        format!(
                            "{} {}",
                            style.info(dependency_connector(style, edge.condition)),
                            sanitize_plain_text(&edge.to)
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if m.service_graph
            .and_then(|graph| graph.node(name))
            .is_some_and(|node| node.completes_job)
        {
            then.push(style.warning(ENDS_JOB_LABEL));
        }
        let marker = if selected_name == Some(*name) {
            g.select
        } else {
            " "
        };
        let safe_name = sanitize_plain_text(name);
        let row = format!(
            "{marker} {} {} {} {} {} {}",
            pad_line(&layer.map_or_else(|| "-".to_string(), |l| l.to_string()), 5),
            pad_line(&ellipsize(&safe_name, name_width, g), name_width),
            styled_state_label(style, state, &pad_line(state, STATE_COLUMN_WIDTH)),
            pad_line(&ready, READY_COLUMN_MAX_WIDTH),
            pad_line(&ellipsize_start(node, node_width, g), node_width),
            if then.is_empty() {
                style.muted("-")
            } else {
                then.join("  ")
            },
        );
        let row = fit_line(&row, inner);
        content.push(if selected_name == Some(*name) && style.color() {
            style.highlight(&row)
        } else {
            row
        });
    }

    content.push(String::new());
    content.extend(lifecycle_lines(m, &order, name_width, inner, g));

    let legend = [
        ("started", "service_started"),
        ("healthy", "service_healthy"),
        ("done", "service_completed_successfully"),
    ]
    .iter()
    .map(|(label, condition)| format!("{} {label}", dependency_connector(style, condition)))
    .collect::<Vec<_>>()
    .join("  ");
    let title = match m.service_graph.and_then(|graph| graph.job_name.as_deref()) {
        Some(job) => format!(
            "Service DAG & lifecycle {} {}",
            g.dot,
            sanitize_plain_text(job)
        ),
        None => "Service DAG & lifecycle".to_string(),
    };
    framed_panel(
        &style.heading(&title),
        &style.muted(&legend),
        content,
        width,
        height,
        true,
        g,
        style,
    )
}

/// The lifecycle timeline: one track per service from start to exit, with
/// the starting stretch (before the readiness probe passed) shaded.
fn lifecycle_lines(
    m: &WatchFrameModel<'_>,
    order: &[(Option<usize>, &str)],
    name_width: usize,
    inner: usize,
    g: &Glyphs,
) -> Vec<String> {
    let style = &m.style;
    let services = &m.snapshot.services;
    let Some(origin) = services
        .iter()
        .filter_map(|service| service.started_at)
        .min()
    else {
        return vec![style.muted("lifecycle: no service has started yet")];
    };
    let live_end = (!m.archive_mode && !m.snapshot.scheduler.terminal).then_some(m.now);
    let end = services
        .iter()
        .flat_map(|service| [service.started_at, service.ready_at, service.finished_at])
        .flatten()
        .chain(live_end)
        .max()
        .unwrap_or(origin)
        .max(origin + 1);
    let span = end - origin;
    let cells = inner
        .saturating_sub(2 + name_width + 1 + 1 + LIFECYCLE_NOTE_WIDTH)
        .max(8);
    let mut lines = vec![format!(
        "  {} {}",
        style.muted(&pad_line("LIFECYCLE", name_width)),
        style.muted(&render_time_ruler(span as f64, cells)),
    )];
    for (_, name) in order {
        let service = services
            .iter()
            .find(|service| service.service_name == *name);
        let (track, note) = match service {
            Some(service) => lifecycle_track(service, origin, end, cells, g, style),
            None => (pad_line("", cells), style.muted("not started")),
        };
        lines.push(format!(
            "  {} {track} {note}",
            pad_line(
                &ellipsize(&sanitize_plain_text(name), name_width, g),
                name_width
            )
        ));
    }
    lines.push(style.muted(&format!(
        "  {} starting (probe pending)  {} ready / running",
        g.empty, g.full
    )));
    lines
}

/// One service's lifecycle track over `[origin, end]` and its note.
fn lifecycle_track(
    service: &PsServiceRow,
    origin: u64,
    end: u64,
    cells: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> (String, String) {
    let Some(start) = service.started_at else {
        return (pad_line("", cells), style.muted("not started"));
    };
    let ready = service
        .ready_at
        .or_else(|| (service.readiness_configured != Some(true)).then_some(start));
    let stop = service.finished_at.unwrap_or(end).max(start);
    let span = (end - origin).max(1) as f64;
    let cell_of = |at: u64| ((at.saturating_sub(origin)) as f64 / span * cells as f64) as usize;
    let first = cell_of(start).min(cells - 1);
    let last = cell_of(stop).clamp(first + 1, cells);
    let ready_cell = ready.map(|at| cell_of(at).max(first));
    let failed =
        service_matches_failure(service) || service.last_exit_code.is_some_and(|code| code != 0);
    let paint_ready = |text: &str| {
        if failed {
            style.danger(text)
        } else {
            style.success(text)
        }
    };
    let starting_cells = match ready_cell {
        Some(ready_cell) => ready_cell.min(last) - first,
        None => last - first,
    };
    let ready_cells = last - first - starting_cells;
    let track = format!(
        "{}{}{}{}",
        " ".repeat(first),
        style.warning(&g.empty.repeat(starting_cells)),
        paint_ready(&g.full.repeat(ready_cells)),
        " ".repeat(cells - last),
    );
    let note = match (service.finished_at, ready) {
        (Some(finished), _) => {
            let code = service
                .last_exit_code
                .map_or_else(|| "-".to_string(), |code| code.to_string());
            let text = format!(
                "exit {code} {} {}",
                g.dot,
                format_compact_duration(finished.saturating_sub(start))
            );
            if failed {
                style.danger(&text)
            } else {
                style.muted(&text)
            }
        }
        (None, Some(ready)) if ready > start => style.muted(&format!(
            "ready after {}",
            format_compact_duration(ready - start)
        )),
        (None, Some(_)) => style.muted("running"),
        (None, None) => style.warning(&format!(
            "starting {} {}",
            g.dot,
            format_compact_duration(end.saturating_sub(start))
        )),
    };
    (track, fit_line(&note, LIFECYCLE_NOTE_WIDTH))
}

fn queued_banner(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let mut parts = vec!["QUEUED".to_string()];
    let queue = m.snapshot.queue_diagnostics.as_ref();
    if let Some(reason) = queue.and_then(|queue| queue.pending_reason.as_deref()) {
        parts.push(
            translate_pending_reason(reason)
                .map(str::to_string)
                .unwrap_or_else(|| sanitize_plain_text(reason).into_owned()),
        );
    }
    if let Some(start) = queue.and_then(|queue| queue.start_time.as_deref()) {
        parts.push(format!(
            "est. start {}",
            estimated_start_label(&sanitize_plain_text(start), m.now)
        ));
    }
    let submitted = m.snapshot.record.submitted_at;
    if submitted > 0 && m.now >= submitted {
        parts.push(format!(
            "waited {}",
            format_walltime_duration(m.now - submitted)
        ));
    }
    parts.join(&format!(" {} ", g.dot))
}

fn estimated_start_label(start: &str, now: u64) -> String {
    match parse_scheduler_timestamp(start) {
        Some(at) if at > now => format!("{start} (in {})", format_duration_human(at - now)),
        _ => start.to_string(),
    }
}

fn footer_rows(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize, full: bool) -> Vec<String> {
    let status = footer_status(m, g);
    let keys = footer_keys(m, g, width);
    if full {
        vec![
            status
                .map(|status| fit_line(&status, width))
                .unwrap_or_else(|| hairline(width, g, &m.style)),
            fit_line(&keys, width),
        ]
    } else {
        vec![fit_line(&status.unwrap_or(keys), width)]
    }
}

/// The footer status line: an open prompt, a transient notice, or an error.
fn footer_status(m: &WatchFrameModel<'_>, g: &Glyphs) -> Option<String> {
    let style = &m.style;
    match m.input_mode {
        InputMode::Confirm(action) => {
            let prompt = match action {
                ConfirmAction::RestartService => format!(
                    "confirm restart '{}'? [y] confirm  [n/Esc] cancel (Enter ignored)",
                    sanitize_plain_text(m.pending_confirm_service.unwrap_or("service"))
                ),
                ConfirmAction::GracefulCancel => format!(
                    "confirm graceful stop job {}? [y] confirm  [n/Esc] cancel (Enter ignored)",
                    sanitize_plain_text(&m.snapshot.record.job_id)
                ),
            };
            return Some(style.warning(&prompt));
        }
        InputMode::Search => {
            return Some(format!(
                "{} {}{}",
                style.heading("filter services:"),
                sanitize_plain_text(m.search_buffer),
                g.caret
            ));
        }
        InputMode::LogSearch => {
            let count = m
                .log_query
                .map(|query| {
                    count_log_matches(m.log_lines, query) + count_log_matches(m.log_partials, query)
                })
                .unwrap_or(0);
            return Some(format!(
                "{} {}{}  {}",
                style.heading("find in logs:"),
                sanitize_plain_text(m.search_buffer),
                g.caret,
                style.muted(&format!(
                    "{count} matching line{}",
                    if count == 1 { "" } else { "s" }
                ))
            ));
        }
        InputMode::Normal | InputMode::CopyMenu | InputMode::JobPicker => {}
    }
    // Only the glyph carries the tone; the text stays plain.
    if let Some(notice) = m.notice {
        return Some(sanitize_plain_text(notice).into_owned());
    }
    m.error_banner.map(|error| {
        format!(
            "{} {} {} showing last known state {} R retry",
            style.danger(g.warn),
            sanitize_plain_text(error),
            g.dot,
            g.dot
        )
    })
}

fn quit_hint(m: &WatchFrameModel<'_>) -> &'static str {
    if m.archive_mode || m.hold_state.is_some() {
        return "q exit";
    }
    match m.quit_action {
        QuitAction::Detach => "q detach (job keeps running)",
        QuitAction::StopJob => "q stop & quit",
    }
}

/// A footer keycap: the key in bold, then what it does.
fn keycap(style: &StyleContext, key: &str, action: &str) -> String {
    if action.is_empty() {
        style.heading(key)
    } else {
        format!("{} {action}", style.heading(key))
    }
}

/// Bolds the key of a `"q detach (…)"`-style hint.
fn keycap_text(style: &StyleContext, text: &str) -> String {
    let (key, action) = text.split_once(' ').unwrap_or((text, ""));
    keycap(style, key, action)
}

fn footer_keys(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> String {
    let style = &m.style;
    let quit = quit_hint(m);
    let simple = |keys: &[&str]| {
        let owned = keys
            .iter()
            .map(|text| keycap_text(style, text))
            .collect::<Vec<_>>();
        fit_segments(&owned, "  ", width, g, style)
    };
    match m.input_mode {
        InputMode::Confirm(_) => return simple(&["y confirm", "n/Esc cancel", "Ctrl-C quit"]),
        InputMode::Search | InputMode::LogSearch => {
            return simple(&[
                "Enter keep",
                "Esc cancel",
                "Ctrl-U clear",
                "Backspace delete",
            ]);
        }
        // An archive replay lists only the keys that copy something there.
        InputMode::CopyMenu if m.archive_mode => {
            return simple(&["l logs", "s stats", "d debug", "y log line", "Esc cancel"]);
        }
        InputMode::CopyMenu => {
            return simple(&[
                "l logs",
                "a artifacts",
                "p pull",
                "s stats",
                "d debug",
                "h shell",
                "y log line",
                "Esc cancel",
            ]);
        }
        InputMode::JobPicker => return simple(&["j/k move", "Enter switch", "Esc close"]),
        InputMode::Normal => {}
    }
    if m.show_help {
        return simple(&["? close help", "Esc close", quit]);
    }
    if m.show_evidence {
        return simple(&["v close quality", "Esc close", "s stats", quit]);
    }
    if m.show_files {
        return simple(&["F close files", "Esc close", "y copy menu", quit]);
    }
    if m.show_dag {
        return simple(&["D close DAG", "Esc close", "j/k service", quit]);
    }
    if m.show_detail {
        return simple(&["Esc back", "j/k service", "y copy menu", "L pager", quit]);
    }

    // Categorized keycaps; help and quit stay pinned to the right edge.
    let arrows = if style.unicode() {
        "\u{2191}\u{2193}"
    } else {
        "j/k"
    };
    let mut nav: Vec<(&str, &str)> = Vec::new();
    if m.jobs.len() >= 2 {
        nav.push(("< >", "job"));
    }
    if m.focus == PaneFocus::Logs {
        nav.extend([(arrows, "scroll"), ("f", "find"), ("e/E", "error")]);
    } else {
        nav.push((arrows, "svc"));
    }
    nav.push(("Tab", "pane"));
    let copy = format!("y{}", g.ellipsis);
    let mut copy_caps = vec![(copy.as_str(), "cmds")];
    if m.snapshot.scheduler.failed {
        copy_caps.push(("d", "debug"));
    }
    let mut groups: Vec<(&str, Vec<(&str, &str)>)> = vec![
        ("NAV", nav),
        (
            "VIEW",
            vec![
                ("D", "dag"),
                ("F", "files"),
                ("v", "quality"),
                ("t", "window"),
                ("L", "pager"),
            ],
        ),
        ("COPY", copy_caps),
    ];
    if !m.readonly
        && !m.archive_mode
        && !m.snapshot.scheduler.terminal
        && m.hold_state.is_none()
        && restart_supported(&m.snapshot.record)
    {
        groups.push(("ACT", vec![("r", "restart"), ("c", "stop")]));
    }
    let segments = |labels: bool| {
        groups
            .iter()
            .map(|(name, caps)| {
                let caps = caps
                    .iter()
                    .map(|(key, action)| keycap(style, key, action))
                    .collect::<Vec<_>>()
                    .join("  ");
                if labels {
                    format!("{} {caps}", style.muted(name))
                } else {
                    caps
                }
            })
            .collect::<Vec<_>>()
    };
    let separator = format!(" {} ", style.muted(g.vbar));
    let right_for = |quit: &str| {
        format!(
            "{}  {}",
            keycap(style, "?", "help"),
            keycap_text(style, quit)
        )
    };
    // Prefer every keycap with group labels and the full quit hint; give up
    // the labels, then the quit explanation, before dropping keycaps.
    let short_quit = quit.split(" (").next().unwrap_or(quit);
    for (labels, quit) in [
        (true, quit),
        (false, quit),
        (true, short_quit),
        (false, short_quit),
    ] {
        let left = segments(labels).join(&separator);
        let right = right_for(quit);
        if visible_width(&left) + 2 + visible_width(&right) <= width {
            return compose_left_right(&left, &right, width);
        }
    }
    let right = right_for(short_quit);
    if visible_width(&right) + 20 > width {
        // Narrow: quit first so it is never cut off.
        return simple(&[
            short_quit, "? help", "Tab pane", "D dag", "F files", "y copy",
        ]);
    }
    // Still too wide: drop labels and keep as many keycaps as fit, in
    // priority order.
    let caps = groups
        .iter()
        .flat_map(|(_, caps)| caps.iter())
        .map(|(key, action)| keycap(style, key, action))
        .collect::<Vec<_>>();
    let left = fit_segments(
        &caps,
        "  ",
        width.saturating_sub(visible_width(&right) + 2),
        g,
        style,
    );
    compose_left_right(&left, &right, width)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyLayout {
    Split,
    Stacked,
    ZoomServices,
    ZoomLogs,
}

fn body_layout(m: &WatchFrameModel<'_>, width: usize) -> BodyLayout {
    match (m.zoomed, m.focus) {
        (true, PaneFocus::Logs) => BodyLayout::ZoomLogs,
        (true, PaneFocus::Services) => BodyLayout::ZoomServices,
        _ if width >= SPLIT_LAYOUT_MIN_WIDTH => BodyLayout::Split,
        _ => BodyLayout::Stacked,
    }
}

/// Renders the services and logs panes; `framed` draws rounded panel
/// borders (full chrome) instead of plain title rows (compact terminals).
fn render_body(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    height: usize,
    framed: bool,
) -> (Vec<String>, LogViewport) {
    if height == 0 {
        return (Vec::new(), LogViewport::default());
    }
    match body_layout(m, width) {
        BodyLayout::Split => {
            let left_width = left_pane_width(m, effective, width, framed);
            let gap = if framed { 1 } else { 3 };
            let log_width = width.saturating_sub(left_width + gap);
            let left =
                render_services_column(m, effective, selected, g, left_width, height, true, framed);
            let (right, view) = render_logs_pane(m, selected, g, log_width, height, true, framed);
            let separator = if framed {
                " ".to_string()
            } else {
                format!(" {} ", m.style.muted(g.vbar))
            };
            let rows = left
                .into_iter()
                .zip(right)
                .map(|(left, right)| format!("{left}{separator}{right}"))
                .collect();
            (rows, view)
        }
        BodyLayout::Stacked => {
            let service_rows = stacked_service_rows(effective.len(), height, framed);
            let mut rows = render_services_column(
                m,
                effective,
                selected,
                g,
                width,
                service_rows,
                false,
                framed,
            );
            let (logs, view) =
                render_logs_pane(m, selected, g, width, height - service_rows, true, framed);
            rows.extend(logs);
            (rows, view)
        }
        BodyLayout::ZoomServices => (
            render_services_column(m, effective, selected, g, width, height, true, framed),
            LogViewport::default(),
        ),
        BodyLayout::ZoomLogs => render_logs_pane(m, selected, g, width, height, false, framed),
    }
}

/// Rows given to the service table when panes are stacked: enough for the
/// list (plus borders when framed), but never more than about a third of
/// the body.
fn stacked_service_rows(count: usize, height: usize, framed: bool) -> usize {
    if height < 4 {
        return 1.min(height);
    }
    if framed && height >= 9 {
        // Borders and the column header, then one row per service.
        let needed = 3 + count.max(1);
        let cap = (height * 2 / 5).max(5);
        return needed.min(cap).min(height - 3);
    }
    let header = if height >= 9 { 2 } else { 0 };
    let needed = header + count.max(1);
    let cap = (height / 3).max(header + 1);
    needed.min(cap).min(height - 2)
}

/// Column widths for the service table at a given pane width.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TableColumns {
    name: usize,
    /// Dependency column (`═▶ db`); 0 when hidden.
    after: usize,
    /// Readiness column (`http:8000 ✓`); 0 when hidden.
    ready: usize,
    /// Node-name column; 0 when hidden.
    node: usize,
    up: bool,
    /// The `ends job` marker column.
    ends: bool,
}

const ENDS_JOB_LABEL: &str = "ends job";
/// Cells every service row uses besides the name and optional columns: the
/// marker/index gutter, state, and the restart and exit columns, with their
/// separating spaces.
const TABLE_FIXED_WIDTH: usize =
    3 + STATE_COLUMN_WIDTH + 1 + 1 + RESTART_COLUMN_WIDTH + 1 + EXIT_COLUMN_WIDTH;
const AFTER_COLUMN_MAX_WIDTH: usize = 20;
/// Narrowest findings column that wraps a full summary under its title;
/// narrower ones state the one-line short summary.
const FINDING_WRAP_MIN_WIDTH: usize = 100;
const READY_COLUMN_MAX_WIDTH: usize = 14;

/// `═▶ db ─▶ cache`: one connector per upstream service, styled by the
/// `depends_on` condition.
fn service_after_label(m: &WatchFrameModel<'_>, service: &PsServiceRow) -> String {
    let Some(graph) = m.service_graph else {
        return String::new();
    };
    let tokens = &design_tokens().dependency_edges;
    graph
        .upstream_of(&service.service_name)
        .map(|edge| {
            let token = tokens.for_condition(edge.condition);
            let glyph = if m.style.unicode() {
                token.unicode.as_str()
            } else {
                token.ascii.as_str()
            };
            format!("{glyph} {}", sanitize_plain_text(&edge.from))
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Readiness probe and its state, such as `http:8000 ✓` or `tcp:5432 …`.
/// Returns `None` for services without a probe.
fn service_ready_label(
    m: &WatchFrameModel<'_>,
    service: &PsServiceRow,
    g: &Glyphs,
) -> Option<(String, &'static str)> {
    let probe = m
        .service_graph
        .and_then(|graph| graph.node(&service.service_name))
        .and_then(|node| node.readiness_label.clone())
        .or_else(|| (service.readiness_configured == Some(true)).then(|| "probe".to_string()))?;
    if service.readiness_configured == Some(false) {
        return None;
    }
    let mark = if service_matches_failure(service) {
        g.fail
    } else if service.healthy == Some(true) {
        g.ok
    } else if service_has_ended(service) {
        // Not pending: an ended service is no longer probed.
        g.none
    } else {
        g.busy
    };
    Some((sanitize_plain_text(&probe).into_owned(), mark))
}

fn styled_ready_label(style: &StyleContext, probe: &str, mark: &str, g: &Glyphs) -> String {
    let mark = if mark == g.ok {
        style.success(mark)
    } else if mark == g.fail {
        style.danger(mark)
    } else if mark == g.none {
        style.muted(mark)
    } else {
        style.warning(mark)
    };
    format!("{probe} {mark}")
}

fn service_completes_job(m: &WatchFrameModel<'_>, service: &PsServiceRow) -> bool {
    m.service_graph
        .and_then(|graph| graph.node(&service.service_name))
        .is_some_and(|node| node.completes_job)
}

/// Widths of the optional dependency and readiness columns, and whether any
/// service ends the job.
fn optional_column_widths(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    g: &Glyphs,
) -> (usize, usize, bool) {
    let after = effective
        .iter()
        .map(|service| visible_width(&service_after_label(m, service)))
        .max()
        .unwrap_or(0);
    let ready = effective
        .iter()
        .filter_map(|service| service_ready_label(m, service, g))
        .map(|(probe, mark)| visible_width(&probe) + 1 + visible_width(mark))
        .max()
        .unwrap_or(0);
    let ends = effective
        .iter()
        .any(|service| service_completes_job(m, service));
    (
        if after > 0 {
            after.clamp(5, AFTER_COLUMN_MAX_WIDTH)
        } else {
            0
        },
        if ready > 0 {
            ready.clamp(5, READY_COLUMN_MAX_WIDTH)
        } else {
            0
        },
        ends,
    )
}

/// Width of the services pane in the split layout: the table's natural
/// width (plus borders when framed), at most 55% of the terminal.
fn left_pane_width(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    width: usize,
    framed: bool,
) -> usize {
    let g = Glyphs::for_style(&m.style);
    let longest = effective
        .iter()
        .map(|service| UnicodeWidthStr::width(service.service_name.as_str()))
        .max()
        .unwrap_or(7)
        .clamp(7, 20);
    let (after, ready, ends) = optional_column_widths(m, effective, &g);
    let optional = |cells: usize| if cells > 0 { cells + 1 } else { 0 };
    let table = TABLE_FIXED_WIDTH
        + longest
        + optional(after)
        + optional(ready)
        + optional(service_node_width(effective))
        + optional(UP_COLUMN_WIDTH)
        + if ends { ENDS_JOB_LABEL.len() + 1 } else { 0 };
    let natural = table + if framed { 4 } else { 0 };
    natural
        .clamp(LEFT_PANE_TARGET_MIN_WIDTH, LEFT_PANE_MAX_WIDTH)
        .min(width * 11 / 20)
        .max(LEFT_PANE_MIN_WIDTH)
}

fn table_columns(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    width: usize,
    g: &Glyphs,
) -> TableColumns {
    let longest = effective
        .iter()
        .map(|service| UnicodeWidthStr::width(service.service_name.as_str()))
        .max()
        .unwrap_or(7)
        .max(7);
    let (after, ready, ends) = optional_column_widths(m, effective, g);
    let fixed = TABLE_FIXED_WIDTH;
    let mut columns = TableColumns {
        name: 0,
        after,
        ready,
        node: service_node_width(effective),
        up: true,
        ends,
    };
    let used = |columns: &TableColumns| {
        let optional = |cells: usize| if cells > 0 { cells + 1 } else { 0 };
        fixed
            + optional(columns.after)
            + optional(columns.ready)
            + optional(columns.node)
            + if columns.up { UP_COLUMN_WIDTH + 1 } else { 0 }
            + if columns.ends {
                ENDS_JOB_LABEL.len() + 1
            } else {
                0
            }
    };
    // Service names are what rows are told apart by: optional columns go
    // before a name of up to 16 cells is cut.
    let wanted = longest.min(16);
    // Drop the least useful columns first until the name has room.
    let drops: [fn(&mut TableColumns); 5] = [
        |c| c.ends = false,
        |c| c.up = false,
        |c| c.node = 0,
        |c| c.ready = 0,
        |c| c.after = 0,
    ];
    for drop in drops {
        if width.saturating_sub(used(&columns)) >= wanted {
            break;
        }
        drop(&mut columns);
    }
    columns.name = longest
        .min(32)
        .min(width.saturating_sub(used(&columns)))
        .max(4);
    columns
}

fn table_header(columns: TableColumns) -> String {
    let mut header = format!(
        "   {} {}",
        pad_line("STATE", STATE_COLUMN_WIDTH),
        pad_line("SERVICE", columns.name)
    );
    if columns.after > 0 {
        header.push_str(&format!(" {}", pad_line("AFTER", columns.after)));
    }
    if columns.ready > 0 {
        header.push_str(&format!(" {}", pad_line("READY", columns.ready)));
    }
    if columns.node > 0 {
        header.push_str(&format!(" {}", pad_line("NODE", columns.node)));
    }
    if columns.up {
        header.push_str(&format!(" {}", pad_line("UP", UP_COLUMN_WIDTH)));
    }
    header.push_str(&format!(
        " {} {}",
        pad_line("RST", RESTART_COLUMN_WIDTH),
        pad_line("EXT", EXIT_COLUMN_WIDTH)
    ));
    header
}

/// Truncates to `width` cells, marking the cut with an ellipsis.
fn ellipsize(value: &str, width: usize, g: &Glyphs) -> String {
    if visible_width(value) <= width {
        return value.to_string();
    }
    let marker_width = UnicodeWidthStr::width(g.ellipsis);
    if width <= marker_width {
        return truncate_cell(value, width);
    }
    format!(
        "{}{}",
        truncate_cell(value, width - marker_width),
        g.ellipsis
    )
}

/// The last `cells` terminal cells of plain `value`, never splitting a
/// grapheme.
fn tail_cells(value: &str, cells: usize) -> &str {
    let mut taken = 0usize;
    let mut start = value.len();
    for (offset, grapheme) in value.grapheme_indices(true).rev() {
        let width = UnicodeWidthStr::width(grapheme);
        if taken + width > cells {
            break;
        }
        taken += width;
        start = offset;
    }
    &value[start..]
}

/// Truncates plain `value` to `width` cells keeping its end, which is what
/// tells node names apart (`…cn0312`).
fn ellipsize_start(value: &str, width: usize, g: &Glyphs) -> String {
    if visible_width(value) <= width {
        return value.to_string();
    }
    let marker_width = UnicodeWidthStr::width(g.ellipsis);
    if width <= marker_width {
        return tail_cells(value, width).to_string();
    }
    format!("{}{}", g.ellipsis, tail_cells(value, width - marker_width))
}

/// Truncates plain `value` to `width` cells in the middle, keeping its
/// start and, with twice the room, its distinguishing end
/// (`hpc-compose logs -f …/finetune/compose.yaml --service api`).
fn ellipsize_middle(value: &str, width: usize, g: &Glyphs) -> String {
    if visible_width(value) <= width {
        return value.to_string();
    }
    let marker_width = UnicodeWidthStr::width(g.ellipsis);
    if width <= marker_width + 2 {
        return ellipsize(value, width, g);
    }
    let room = width - marker_width;
    let head = room / 3;
    let tail = room - head;
    format!(
        "{}{}{}",
        truncate_cell(value, head),
        g.ellipsis,
        tail_cells(value, tail)
    )
}

/// Shortens a shell command to `width` cells by cutting its longest word
/// (usually a path) in the middle, so options and the end of the path stay
/// readable (`hpc-compose logs -f /private/va…/finetune/compose.yaml
/// --job-id 4242137`); falls back to [`ellipsize_middle`] on the whole
/// command when that word alone cannot absorb the cut.
fn ellipsize_command(command: &str, width: usize, g: &Glyphs) -> String {
    let total = visible_width(command);
    if total <= width {
        return command.to_string();
    }
    let excess = total - width;
    let longest = command
        .split(' ')
        .enumerate()
        .max_by_key(|(_, word)| visible_width(word));
    if let Some((index, word)) = longest {
        let word_width = visible_width(word);
        let marker = UnicodeWidthStr::width(g.ellipsis);
        if word_width >= excess + marker + 8 {
            let short = ellipsize_middle(word, word_width - excess, g);
            return command
                .split(' ')
                .enumerate()
                .map(|(position, part)| {
                    if position == index {
                        short.as_str()
                    } else {
                        part
                    }
                })
                .collect::<Vec<_>>()
                .join(" ");
        }
    }
    ellipsize_middle(command, width, g)
}

/// Width of the node-name column: the longest of `names`, at least the
/// `NODE` header, at most [`NODE_COLUMN_MAX_WIDTH`].
fn node_column_width<'a>(names: impl Iterator<Item = &'a str>) -> usize {
    names
        .map(UnicodeWidthStr::width)
        .max()
        .unwrap_or(0)
        .clamp(NODE_COLUMN_MIN_WIDTH, NODE_COLUMN_MAX_WIDTH)
}

/// Node-name column width of the services table.
fn service_node_width(effective: &[&PsServiceRow]) -> usize {
    node_column_width(
        effective
            .iter()
            .map(|service| service.nodelist.as_deref().unwrap_or("-")),
    )
}

fn service_row(
    m: &WatchFrameModel<'_>,
    index: usize,
    service: &PsServiceRow,
    selected: bool,
    columns: TableColumns,
    g: &Glyphs,
    width: usize,
) -> String {
    let style = &m.style;
    let queued = job_is_queued(&m.snapshot.scheduler);
    let label = service_display_label(m, service, queued);
    let gutter = match (selected, index < 9) {
        (true, true) => format!("{}{}", g.select, index + 1),
        (true, false) => format!("{} ", g.select),
        (false, true) => format!(" {}", index + 1),
        (false, false) => "  ".to_string(),
    };
    let safe_name = sanitize_plain_text(&service.service_name);
    let mut row = format!(
        "{gutter} {} {}",
        styled_state_label(style, label, &pad_line(label, STATE_COLUMN_WIDTH)),
        pad_line(&ellipsize(&safe_name, columns.name, g), columns.name)
    );
    if columns.after > 0 {
        let after = ellipsize(&service_after_label(m, service), columns.after, g);
        // Style only the text: a styled blank cell would show as a solid
        // block inside the highlighted row.
        let styled = if after.is_empty() {
            after
        } else {
            style.info(&after)
        };
        row.push_str(&format!(" {}", pad_line(&styled, columns.after)));
    }
    if columns.ready > 0 {
        let ready = match service_ready_label(m, service, g) {
            Some((probe, mark)) => {
                let probe_cells = columns
                    .ready
                    .saturating_sub(1 + UnicodeWidthStr::width(mark));
                let probe = ellipsize(&probe, probe_cells, g);
                styled_ready_label(style, &probe, mark, g)
            }
            None => "-".to_string(),
        };
        row.push_str(&format!(" {}", pad_line(&ready, columns.ready)));
    }
    if columns.node > 0 {
        let node = service
            .nodelist
            .as_deref()
            .map(sanitize_plain_text)
            .unwrap_or(Cow::Borrowed("-"));
        row.push_str(&format!(
            " {}",
            pad_line(&ellipsize_start(&node, columns.node, g), columns.node)
        ));
    }
    if columns.up {
        let up = service
            .duration_seconds
            .filter(|_| !queued)
            .map(format_compact_duration)
            .unwrap_or_else(|| "-".to_string());
        row.push_str(&format!(" {}", pad_line(&up, UP_COLUMN_WIDTH)));
    }
    let exit = service
        .last_exit_code
        .map(|code| code.to_string())
        .unwrap_or_else(|| "-".to_string());
    row.push_str(&format!(
        " {} {}",
        pad_line(&restart_summary(service), RESTART_COLUMN_WIDTH),
        pad_line(&exit, EXIT_COLUMN_WIDTH)
    ));
    if columns.ends && service_completes_job(m, service) {
        row.push_str(&format!(" {}", style.muted(ENDS_JOB_LABEL)));
    }
    let row = fit_line(&row, width);
    if selected && style.color() {
        style.highlight(&row)
    } else {
        row
    }
}

fn pane_title(style: &StyleContext, label: &str, focused: bool) -> String {
    if focused {
        if style.color() && style.unicode() {
            style.info(&style.heading(label))
        } else {
            format!("[{label}]")
        }
    } else {
        style.heading(label)
    }
}

fn services_title(m: &WatchFrameModel<'_>, g: &Glyphs, count: usize) -> String {
    let style = &m.style;
    let mut extra = format!(" ({count})");
    if m.sort_mode == ServiceSort::Triage {
        extra.push_str(&format!(" {} triage", g.dot));
    }
    if let Some(filter) = m.filter {
        extra.push_str(&format!(
            " {} {}",
            g.dot,
            style.warning(&format!("filter: {}", sanitize_plain_text(filter)))
        ));
    }
    let title = pane_title(style, "Services", m.focus == PaneFocus::Services);
    format!("{title}{extra}")
}

#[allow(clippy::too_many_arguments)]
fn render_services_column(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    height: usize,
    with_details: bool,
    framed: bool,
) -> Vec<String> {
    if height == 0 {
        return Vec::new();
    }
    let title = services_title(m, g, effective.len());
    if framed && height >= 3 {
        let inner = width.saturating_sub(4);
        let rows = height - 2;
        let content = services_table_lines(
            m,
            effective,
            selected,
            g,
            inner,
            rows,
            with_details,
            rows >= 2,
        );
        return framed_panel(
            &title,
            "",
            content,
            width,
            height,
            m.focus == PaneFocus::Services,
            g,
            &m.style,
        );
    }
    let show_header = height >= 4;
    let mut out = Vec::with_capacity(height);
    if show_header {
        out.push(fit_line(&title, width));
    }
    out.extend(services_table_lines(
        m,
        effective,
        selected,
        g,
        width,
        height - out.len(),
        with_details,
        show_header,
    ));
    out
}

/// Exactly `height` rows: the column header (when `show_header`), the
/// service rows, then the selected service's details and per-node GPU bars.
#[allow(clippy::too_many_arguments)]
fn services_table_lines(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    height: usize,
    with_details: bool,
    show_header: bool,
) -> Vec<String> {
    let style = &m.style;
    let mut out = Vec::with_capacity(height);
    if height == 0 {
        return out;
    }
    let columns = table_columns(m, effective, width, g);
    if show_header {
        out.push(fit_line(&style.muted(&table_header(columns)), width));
    }

    let details = match selected.filter(|_| with_details) {
        Some(service) => selected_detail_lines(m, service, g, width),
        None => Vec::new(),
    };
    let gpu_probe = if with_details {
        gpu_node_lines(
            m,
            selected,
            g,
            width,
            MAX_GPU_NODE_LINES + 3,
            !details.is_empty(),
        )
    } else {
        Vec::new()
    };
    let extras = details.len() + gpu_probe.len();
    let remaining = height.saturating_sub(out.len());
    let table_needed = effective.len().max(1);
    let table_rows = if table_needed + extras < remaining || extras == 0 {
        table_needed.min(remaining)
    } else {
        table_needed.min((remaining * 2 / 3).max(3)).min(remaining)
    };

    if effective.is_empty() {
        let message = if m.filter.is_some() {
            "  no services match filter"
        } else {
            "  no services tracked"
        };
        out.push(fit_line(&style.muted(message), width));
    } else {
        let overflow = effective.len() > table_rows;
        let visible_rows = if overflow {
            table_rows.saturating_sub(1).max(1)
        } else {
            table_rows
        };
        let first = service_viewport_start(m.selected_index, effective.len(), visible_rows);
        for (index, service) in effective.iter().enumerate().skip(first).take(visible_rows) {
            out.push(service_row(
                m,
                index,
                service,
                index == m.selected_index,
                columns,
                g,
                width,
            ));
        }
        if overflow && out.len() < height {
            let hidden = effective.len() - visible_rows;
            out.push(fit_line(
                &style.muted(&format!("  (+{hidden} more)")),
                width,
            ));
        }
    }

    if (!details.is_empty() || !gpu_probe.is_empty()) && out.len() + 2 <= height {
        out.push(pad_line("", width));
        let has_details = !details.is_empty();
        for line in details {
            if out.len() >= height {
                break;
            }
            out.push(fit_line(&line, width));
        }
        if with_details {
            let gpu_budget = height.saturating_sub(out.len());
            for line in gpu_node_lines(m, selected, g, width, gpu_budget, has_details) {
                if out.len() >= height {
                    break;
                }
                out.push(fit_line(&line, width));
            }
        }
    }
    out.truncate(height);
    out.resize_with(height, || pad_line("", width));
    out
}

fn readiness_label(service: &PsServiceRow) -> &'static str {
    match (service.readiness_configured, service.healthy) {
        (Some(false), _) => "- (no probe)",
        (_, Some(true)) => "yes",
        // A service that ended is no longer probed; "not yet" would promise
        // a readiness that cannot come.
        (Some(true), Some(false)) if service_has_ended(service) => "- (ended)",
        (Some(true), Some(false)) => "not yet",
        _ => "-",
    }
}

/// Whether the service ended cleanly or was stopped by teardown, so its
/// readiness probe no longer runs. A failed service is a failure instead.
fn service_has_ended(service: &PsServiceRow) -> bool {
    use hpc_compose::job::ServiceStatus;
    matches!(
        service.parsed_status(),
        Some(ServiceStatus::Exited | ServiceStatus::Stopped)
    )
}

fn selected_detail_lines(
    m: &WatchFrameModel<'_>,
    service: &PsServiceRow,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    let style = &m.style;
    let service_name = sanitize_plain_text(&service.service_name);
    let label_width = width.saturating_sub(UnicodeWidthStr::width(service_name.as_ref()) + 3);
    let mut lines = vec![style.muted(&format!(
        "{} {} {}",
        g.hbar,
        style.heading(&service_name),
        g.hbar.repeat(label_width)
    ))];
    let waiting = waiting_for(m, service);
    let mut status = if waiting.is_empty() {
        service
            .status
            .as_deref()
            .map(|raw| sanitize_plain_text(raw).into_owned())
            .unwrap_or_else(|| "unknown".to_string())
    } else {
        let deps = waiting
            .iter()
            .map(|dep| sanitize_plain_text(dep))
            .collect::<Vec<_>>()
            .join(", ");
        format!("waiting for {deps}")
    };
    if let Some(pid) = service.launcher_pid {
        status.push_str(&format!(" {} pid {pid}", g.dot));
    }
    lines.push(format!("{} {status}", style.muted("status")));
    lines.push(format!(
        "{}  {}",
        style.muted("ready"),
        readiness_label(service)
    ));
    let mut placement = service
        .nodelist
        .as_deref()
        .map(|raw| sanitize_plain_text(raw).into_owned())
        .unwrap_or_else(|| "-".to_string());
    if let Some(nodes) = service.nodes {
        placement.push_str(&format!(
            " {} {nodes} node{}",
            g.dot,
            if nodes == 1 { "" } else { "s" }
        ));
    }
    if let Some(tasks) = service.ntasks {
        placement.push_str(&format!(
            " {} {tasks} task{}",
            g.dot,
            if tasks == 1 { "" } else { "s" }
        ));
    }
    lines.push(format!("{}   {placement}", style.muted("node")));
    if let Some(policy) = &service.failure_policy_mode {
        lines.push(format!(
            "{} {} {} {} restarts",
            style.muted("policy"),
            sanitize_plain_text(policy),
            g.dot,
            restart_summary(service)
        ));
    }
    let up = service
        .duration_seconds
        .map(format_duration_human)
        .unwrap_or_else(|| "-".to_string());
    let exit = service
        .last_exit_code
        .map(|code| code.to_string())
        .unwrap_or_else(|| "-".to_string());
    lines.push(format!(
        "{}     {up} {} exit {exit}",
        style.muted("up"),
        g.dot
    ));
    lines
}

/// Renders per-node GPU bars scoped to `selected`'s expanded `nodelist` when
/// known (titled `"GPU per node"`), or falls back to allocation-wide GPUs
/// preceded by a blank separator and titled `"Allocation GPUs"`. Reads
/// `telemetry.node_coverage()` for expected nodes and unifies silent +
/// reporting truncation under one `MAX_GPU_NODE_LINES` / `max_lines` budget.
fn gpu_node_lines(
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    max_lines: usize,
    has_preceding_details: bool,
) -> Vec<String> {
    let Some(telemetry) = m.telemetry else {
        return Vec::new();
    };
    if (telemetry.gpu_nodes.is_empty() && !telemetry.has_partial_gpu_coverage_now())
        || job_is_cpu_only(m)
    {
        return Vec::new();
    }
    let style = &m.style;
    // These are the newest readings; a finished run's means are in the
    // header and the telemetry panel.
    let settled = m.finished.is_some() || m.archive_mode || m.snapshot.scheduler.terminal;
    let bar_cells = if width >= 44 { 10 } else { 6 };

    // Read expected allocation nodes from `node_coverage()` (which prefers
    // collector coverage over raw `telemetry.expected_nodes`).
    let expected_nodes = telemetry
        .node_coverage()
        .map_or(telemetry.expected_nodes, |(_, expected)| expected)
        .max(telemetry.gpu_nodes.len());
    let missing_count = expected_nodes.saturating_sub(telemetry.gpu_nodes.len());

    // Scope to the selected service's expanded nodelist when known and it
    // matches reporting or missing allocation nodes; otherwise show the full
    // allocation under an explicit `"Allocation GPUs"` heading with a blank
    // separator below the selected service's details.
    let service_hosts: Vec<String> = selected
        .and_then(|service| service.nodelist.as_deref())
        .map(crate::redaction::expand_slurm_hostlist)
        .unwrap_or_default();
    let scoped_reporting: Vec<(usize, &GpuNodeSummary)> = if !service_hosts.is_empty() {
        telemetry
            .gpu_nodes
            .iter()
            .enumerate()
            .filter(|(_, node)| {
                node.node
                    .as_deref()
                    .is_some_and(|name| service_hosts.iter().any(|host| host == name))
            })
            .collect()
    } else {
        Vec::new()
    };
    let scoped_silent: Vec<String> = if !service_hosts.is_empty() && missing_count > 0 {
        service_hosts
            .iter()
            .filter(|host| {
                !telemetry
                    .gpu_nodes
                    .iter()
                    .any(|node| node.node.as_deref() == Some(host.as_str()))
            })
            .take(missing_count)
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    let scoped_to_service =
        !service_hosts.is_empty() && (!scoped_reporting.is_empty() || !scoped_silent.is_empty());

    let needs_separator = !scoped_to_service && has_preceding_details;
    let base_title = if scoped_to_service {
        "GPU per node"
    } else {
        "Allocation GPUs"
    };
    let title = style.muted(&if settled {
        format!("{base_title} {} last sample", g.dot)
    } else {
        base_title.to_string()
    });

    // Collect silent entries as `(sanitized_label, node_count)` and reporting
    // entries for unified formatting and truncation.
    let (silent_entries, mut ordered_nodes) = if scoped_to_service {
        let silent: Vec<(String, usize)> = scoped_silent
            .into_iter()
            .map(|host| (sanitize_plain_text(&host).into_owned(), 1))
            .collect();
        (silent, scoped_reporting)
    } else {
        let missing_names: Vec<String> = silent_allocation_nodes(m, telemetry)
            .into_iter()
            .take(missing_count)
            .collect();
        let unnamed = missing_count.saturating_sub(missing_names.len());
        let mut silent: Vec<(String, usize)> = missing_names
            .into_iter()
            .map(|host| (sanitize_plain_text(&host).into_owned(), 1))
            .collect();
        if unnamed > 0 {
            silent.push((
                format!("+{unnamed} node{}", if unnamed == 1 { "" } else { "s" }),
                unnamed,
            ));
        }
        (silent, telemetry.gpu_nodes.iter().enumerate().collect())
    };
    ordered_nodes.sort_by_key(|(_, node)| node.avg_utilization_gpu.is_some());

    let reporting_names: Vec<String> = ordered_nodes
        .iter()
        .map(|(index, node)| {
            node.node
                .as_deref()
                .map(|raw| sanitize_plain_text(raw).into_owned())
                .unwrap_or_else(|| format!("node{index}"))
        })
        .collect();
    let name_width = node_column_width(
        reporting_names
            .iter()
            .map(String::as_str)
            .chain(silent_entries.iter().map(|(label, _)| label.as_str())),
    )
    .max(8);

    // Unobserved nodes first, then reporting nodes, in one unified list.
    let mut entries: Vec<(String, usize)> =
        Vec::with_capacity(silent_entries.len() + ordered_nodes.len());
    for (label, count) in silent_entries {
        let line = format!(
            "{} {} {}",
            pad_line(&ellipsize_start(&label, name_width, g), name_width),
            style.warning(g.hatch),
            style.muted("no samples")
        );
        entries.push((line, count));
    }
    for (index, node) in ordered_nodes {
        entries.push((
            gpu_node_line(node, index, name_width, bar_cells, g, style),
            1,
        ));
    }

    let overhead = usize::from(needs_separator) + 1;
    if entries.is_empty() || max_lines <= overhead {
        return Vec::new();
    }
    let available = max_lines - overhead;
    let max_visible = MAX_GPU_NODE_LINES.min(available);
    let mut lines = Vec::with_capacity(max_lines.min(overhead + entries.len() + 1));
    if needs_separator {
        lines.push(String::new());
    }
    lines.push(title);
    if entries.len() <= max_visible {
        lines.extend(entries.into_iter().map(|(line, _)| line));
    } else {
        let shown = if available > MAX_GPU_NODE_LINES {
            MAX_GPU_NODE_LINES
        } else {
            available.saturating_sub(1)
        };
        let hidden_nodes: usize = entries[shown..].iter().map(|(_, count)| *count).sum();
        let noun = if hidden_nodes == 1 { "node" } else { "nodes" };
        lines.extend(entries.into_iter().take(shown).map(|(line, _)| line));
        lines.push(style.muted(&format!("  (+{hidden_nodes} more {noun})")));
    }
    lines
}

/// Allocation nodes, from the services' Slurm node lists, that have no GPU
/// summary in `telemetry`, in node-list order.
fn silent_allocation_nodes(m: &WatchFrameModel<'_>, telemetry: &WatchTelemetry) -> Vec<String> {
    let mut silent: Vec<String> = Vec::new();
    for service in &m.snapshot.services {
        let Some(list) = service.nodelist.as_deref() else {
            continue;
        };
        for host in crate::redaction::expand_slurm_hostlist(list) {
            let reporting = telemetry
                .gpu_nodes
                .iter()
                .any(|node| node.node.as_deref() == Some(host.as_str()));
            if !reporting && !silent.contains(&host) {
                silent.push(host);
            }
        }
    }
    silent
}

fn gpu_node_line(
    node: &GpuNodeSummary,
    index: usize,
    name_width: usize,
    bar_cells: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> String {
    let name = node
        .node
        .as_deref()
        .map(|raw| sanitize_plain_text(raw).into_owned())
        .unwrap_or_else(|| format!("node{index}"));
    let mut line = format!(
        "{} {}{}",
        pad_line(&ellipsize_start(&name, name_width, g), name_width),
        node.gpu_count,
        g.times
    );
    match node.avg_utilization_gpu {
        Some(util) => {
            let util = util.round() as u64;
            line.push_str(&format!(
                " {} {}",
                style.info(&gauge_bar(util, bar_cells, g)),
                pad_line(&format!("{util}%"), 4)
            ));
        }
        None => line.push_str(&format!(" {}", style.muted("util -"))),
    }
    if let (Some(used), Some(total)) = (node.memory_used_mib, node.memory_total_mib) {
        let percent = (used * 100).checked_div(total).unwrap_or(0);
        line.push_str(&format!(
            " {} {}",
            g.dot,
            memory_usage_text(
                style,
                percent,
                &format!("{}/{} GiB", mib_to_gib(used), mib_to_gib(total)),
                g
            )
        ));
    }
    if let Some(power) = node.power_draw_w {
        line.push_str(&format!(" {} {} W", g.dot, whole(power)));
    }
    line
}

/// One display row of the log pane.
struct DisplayRow<'a> {
    line: usize,
    text: Cow<'a, str>,
    first: bool,
    wrapped: bool,
}

/// Renders the log pane. `framed` puts the title in a rounded border;
/// otherwise the title takes the first row.
#[allow(clippy::too_many_arguments)]
fn render_logs_pane(
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    height: usize,
    rail: bool,
    framed: bool,
) -> (Vec<String>, LogViewport) {
    let style = &m.style;
    if height == 0 {
        return (Vec::new(), LogViewport::default());
    }
    let framed = framed && height >= 3 && width >= 8;
    let (content_width, rows_available) = if framed {
        (width - 4, height - 2)
    } else {
        (width, height - 1)
    };
    let total_lines = m.log_lines.len() + m.log_partials.len();
    let gutter = if rail { 2 } else { 0 };
    let text_width = content_width.saturating_sub(gutter).max(1);

    let mut body = Vec::with_capacity(rows_available);
    let mut view = LogViewport {
        visible_rows: rows_available,
        text_width,
        ..LogViewport::default()
    };
    if total_lines == 0 {
        if job_is_queued(&m.snapshot.scheduler) {
            body = queued_panel_lines(m, g)
                .into_iter()
                .map(|line| fit_line(&line, content_width))
                .collect();
        } else {
            body.push(fit_line(
                &style.muted(&empty_log_message(m.log_view_mode, selected)),
                content_width,
            ));
        }
    } else {
        let rows = log_display_rows(m, text_width);
        view.total_rows = rows.len();
        let visible = rows_available.min(rows.len());
        let scroll = if m.follow_logs {
            0
        } else {
            m.log_scroll.min(view.max_scroll())
        };
        let start = rows.len() - visible - scroll;
        if visible > 0 {
            view.first_line = rows[start].line;
            view.end_line = rows[start + visible - 1].line + 1;
        }
        let matching = |index: usize| {
            m.log_query.is_some_and(|query| {
                line_matches_query(log_line_at(m.log_lines, m.log_partials, index), query)
            })
        };
        for row in &rows[start..start + visible] {
            body.push(render_log_row(
                m,
                row,
                matching(row.line),
                rail,
                text_width,
                content_width,
                g,
            ));
        }
    }
    body.truncate(rows_available);
    body.resize_with(rows_available, || pad_line("", content_width));

    let title = log_pane_title(m, selected, g, &view, total_lines);
    if framed {
        let focused = m.focus == PaneFocus::Logs;
        return (
            framed_panel(&title, "", body, width, height, focused, g, style),
            view,
        );
    }
    let mut rows = vec![fit_line(&title, width)];
    rows.extend(body);
    (rows, view)
}

fn log_display_rows<'a>(m: &'a WatchFrameModel<'_>, text_width: usize) -> Vec<DisplayRow<'a>> {
    let mut rows = Vec::with_capacity(m.log_lines.len() + m.log_partials.len());
    for (index, line) in m.log_lines.iter().chain(m.log_partials).enumerate() {
        if m.log_wrap {
            let plain = strip_ansi(line);
            for (segment_index, segment) in wrap_cells(&plain, text_width).into_iter().enumerate() {
                rows.push(DisplayRow {
                    line: index,
                    text: Cow::Owned(segment),
                    first: segment_index == 0,
                    wrapped: true,
                });
            }
        } else {
            rows.push(DisplayRow {
                line: index,
                text: Cow::Borrowed(line.as_str()),
                first: true,
                wrapped: false,
            });
        }
    }
    rows
}

#[allow(clippy::too_many_arguments)]
fn render_log_row(
    m: &WatchFrameModel<'_>,
    row: &DisplayRow<'_>,
    is_match: bool,
    rail: bool,
    text_width: usize,
    width: usize,
    g: &Glyphs,
) -> String {
    let style = &m.style;
    let plain = strip_ansi(&row.text);
    let severity = if row.first {
        let full_line = log_line_at(m.log_lines, m.log_partials, row.line);
        log_severity(skip_cells(&strip_ansi(full_line), m.log_prefix_cells))
    } else {
        None
    };
    let is_cursor = row.first && m.log_cursor == Some(row.line);
    let query = m.log_query.filter(|query| !query.is_empty());

    let content: String = if let Some(highlighted) =
        query.and_then(|query| highlight_matches(&plain, query, style))
    {
        highlighted
    } else if row.text.contains('\x1b') && style.color() {
        format!("{}{ANSI_RESET_ALL}", row.text)
    } else if !rail {
        match severity {
            Some(LogSeverity::Error) => style.danger(&plain),
            Some(LogSeverity::Warn) => style.warning(&plain),
            None => plain.to_string(),
        }
    } else {
        plain.to_string()
    };
    let content = if !row.wrapped && visible_width(&plain) > text_width {
        let marker_width = UnicodeWidthStr::width(g.more);
        format!(
            "{}{}",
            truncate_cell(&content, text_width.saturating_sub(marker_width)),
            style.muted(g.more)
        )
    } else {
        content
    };
    if !rail {
        return fit_line(&content, width);
    }
    let marker = if is_cursor {
        style.info(g.cursor)
    } else if is_match && row.first {
        style.info("/")
    } else {
        match severity {
            Some(LogSeverity::Error) => style.danger("E"),
            Some(LogSeverity::Warn) => style.warning("W"),
            None => " ".to_string(),
        }
    };
    fit_line(&format!("{marker} {content}"), width)
}

fn log_pane_title(
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    view: &LogViewport,
    total_lines: usize,
) -> String {
    let style = &m.style;
    let name = match m.log_view_mode {
        LogViewMode::All => "all services".to_string(),
        LogViewMode::Selected => selected
            .map(|service| sanitize_plain_text(&service.service_name).into_owned())
            .unwrap_or_else(|| "-".to_string()),
    };
    let title = pane_title(
        style,
        &format!("Logs {} {name}", g.dot),
        m.focus == PaneFocus::Logs,
    );
    let mut parts = vec![title];
    parts.push(if m.follow_logs {
        style.success("FOLLOW")
    } else {
        style.warning("PAUSED")
    });
    if !m.follow_logs && m.unseen_while_paused > 0 {
        parts.push(style.warning(&format!("+{} new", m.unseen_while_paused)));
    }
    if m.log_wrap {
        parts.push("WRAP".to_string());
    }
    if total_lines > 0 && view.end_line > view.first_line {
        parts.push(style.muted(&format!(
            "lines {}{}{} of {total_lines}",
            view.first_line + 1,
            g.dash,
            view.end_line
        )));
    }
    if let Some(query) = m.log_query.filter(|query| !query.is_empty()) {
        let count =
            count_log_matches(m.log_lines, query) + count_log_matches(m.log_partials, query);
        parts.push(style.info(&format!(
            "/{} {count} match{}",
            sanitize_plain_text(query),
            if count == 1 { "" } else { "es" }
        )));
    }
    if m.mouse_enabled {
        parts.push(style.muted("MOUSE"));
    }
    parts.join("  ")
}

fn queued_panel_lines(m: &WatchFrameModel<'_>, g: &Glyphs) -> Vec<String> {
    let style = &m.style;
    let mut lines = vec![
        String::new(),
        format!(
            "  {} {} job has not started",
            style.warning(&style.heading("QUEUED")),
            g.dot
        ),
    ];
    let queue = m.snapshot.queue_diagnostics.as_ref();
    if let Some(reason) = queue.and_then(|queue| queue.pending_reason.as_deref()) {
        let explanation = translate_pending_reason(reason)
            .map(|text| format!(" {} {text}", g.dash))
            .unwrap_or_default();
        lines.push(format!(
            "  {}  {}{explanation}",
            style.muted("reason"),
            sanitize_plain_text(reason),
        ));
    }
    if let Some(start) = queue.and_then(|queue| queue.start_time.as_deref()) {
        lines.push(format!(
            "  {}    {}",
            style.muted("est."),
            estimated_start_label(&sanitize_plain_text(start), m.now)
        ));
    }
    let submitted = m.snapshot.record.submitted_at;
    if submitted > 0 && m.now >= submitted {
        lines.push(format!(
            "  {}  {}",
            style.muted("waited"),
            format_walltime_duration(m.now - submitted)
        ));
    }
    lines.push(String::new());
    lines.push(style.muted("  logs appear when the job starts"));
    lines
}

fn empty_log_message(mode: LogViewMode, selected: Option<&PsServiceRow>) -> String {
    match mode {
        LogViewMode::All => "no service log lines yet".to_string(),
        LogViewMode::Selected => match selected {
            Some(service) if !service.present => {
                format!(
                    "waiting for {} to write its log",
                    sanitize_plain_text(&service.service_name)
                )
            }
            Some(_) => "no log lines yet".to_string(),
            None => "no service selected".to_string(),
        },
    }
}

/// Keybindings the help overlay lists, in reading order; restart and stop
/// only where the job supports them, and `q` in the words of its action.
fn help_entries(m: &WatchFrameModel<'_>) -> Vec<(&'static str, &'static str)> {
    let mut entries = vec![
        ("Tab", "focus Services / Logs"),
        ("j k Up Down", "select / scroll"),
        ("1..9", "jump to service 1..9"),
        ("g G", "first / last"),
        ("Enter", "service details"),
        ("/", "filter services"),
        ("f", "find in logs (live)"),
        ("n N", "older / newer match"),
        ("e E", "older / newer error"),
        ("Space / p", "pause / follow logs"),
        ("P", "cycle telemetry panel"),
        ("t", "telemetry window"),
        ("PgUp PgDn", "page the log"),
        ("Home End", "oldest / live"),
        ("a", "this / all services"),
        ("w", "wrap long lines"),
        ("z", "zoom pane (clean copy)"),
        ("o", "sort: graph / triage"),
        ("v", "quality: gaps, patterns"),
        ("L", "open log in $PAGER"),
        ("y", "copy: l a p s d h y"),
        ("d l s x X", "copy debug, logs, stats, export, shell"),
        ("< > J", "prev / next / all jobs"),
        ("D F", "service DAG / files"),
    ];
    if !m.readonly
        && !m.archive_mode
        && !m.snapshot.scheduler.terminal
        && m.hold_state.is_none()
        && restart_supported(&m.snapshot.record)
    {
        entries.push(("r", "restart service (y confirm)"));
        entries.push(("c", "graceful stop (y confirm)"));
    }
    let quit = if m.archive_mode || m.hold_state.is_some() {
        "exit"
    } else {
        match m.quit_action {
            QuitAction::Detach => "detach (job runs on)",
            QuitAction::StopJob => "stop job & quit",
        }
    };
    if !m.archive_mode {
        entries.push(("R", "refresh scheduler now"));
    }
    entries.extend([
        ("m", "mouse wheel / select"),
        ("Ctrl-L", "redraw screen"),
        ("Esc", "close / clear / unzoom"),
        ("q", quit),
    ]);
    entries
}

/// Packs `segments` into overlay lines of at most `width` cells, joined by
/// `sep` and broken only between segments, so no statement is cut in two:
/// the first line is indented by two cells, continuation lines by four. A
/// segment wider than a line is ellipsized.
fn segment_lines(segments: &[String], sep: &str, width: usize, g: &Glyphs) -> Vec<String> {
    let mut lines = Vec::new();
    let mut line = String::new();
    for segment in segments {
        if line.is_empty() {
            line = format!("  {}", ellipsize(segment, width.saturating_sub(2), g));
        } else if visible_width(&line) + visible_width(sep) + visible_width(segment) <= width {
            line.push_str(sep);
            line.push_str(segment);
        } else {
            lines.push(std::mem::take(&mut line));
            line = format!("    {}", ellipsize(segment, width.saturating_sub(4), g));
        }
    }
    if !line.is_empty() {
        lines.push(line);
    }
    lines
}

/// Splits plain `text` into lines of at most `width` cells at spaces; a
/// word longer than a line is split by cells.
fn wrap_words(text: &str, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    let mut line = String::new();
    for word in text.split_whitespace() {
        let word_width = UnicodeWidthStr::width(word);
        let line_width = UnicodeWidthStr::width(line.as_str());
        if !line.is_empty() && line_width + 1 + word_width <= width {
            line.push(' ');
            line.push_str(word);
            continue;
        }
        if !line.is_empty() {
            lines.push(std::mem::take(&mut line));
        }
        if word_width <= width {
            line.push_str(word);
        } else {
            let mut parts = wrap_cells(word, width.max(1));
            line = parts.pop().unwrap_or_default();
            lines.extend(parts);
        }
    }
    if !line.is_empty() || lines.is_empty() {
        lines.push(line);
    }
    lines
}

/// Lays the keybindings out in `columns` columns of at most `max_inner`
/// cells in total, wrapping long actions under their own text. Returns the
/// content rows and the inner width, or `None` when an action would get
/// fewer than 12 cells.
fn help_layout(
    entries: &[(&str, &str)],
    columns: usize,
    max_inner: usize,
    style: &StyleContext,
) -> Option<(Vec<String>, usize)> {
    let key_width = entries
        .iter()
        .map(|(key, _)| UnicodeWidthStr::width(*key))
        .max()
        .unwrap_or(1);
    let longest_action = entries
        .iter()
        .map(|(_, action)| UnicodeWidthStr::width(*action))
        .max()
        .unwrap_or(1);
    let gutter = 3;
    let column = (key_width + 1 + longest_action)
        .min(max_inner.saturating_sub(gutter * (columns - 1)) / columns);
    let action_width = column.checked_sub(key_width + 1)?;
    if action_width < 12 {
        return None;
    }
    let blocks = entries
        .iter()
        .map(|(key, action)| {
            wrap_words(action, action_width)
                .into_iter()
                .enumerate()
                .map(|(index, part)| {
                    let key = if index == 0 {
                        style.heading(&pad_line(key, key_width))
                    } else {
                        " ".repeat(key_width)
                    };
                    pad_line(&format!("{key} {part}"), column)
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let total = blocks.iter().map(Vec::len).sum::<usize>();
    let per_column = total.div_ceil(columns);
    // Fill columns in reading order without splitting an entry.
    let mut filled: Vec<Vec<String>> = vec![Vec::new()];
    for block in blocks {
        let current = filled.last().map_or(0, Vec::len);
        if current > 0 && current + block.len() > per_column && filled.len() < columns {
            filled.push(Vec::new());
        }
        if let Some(last) = filled.last_mut() {
            last.extend(block);
        }
    }
    let rows = filled.iter().map(Vec::len).max().unwrap_or(0);
    let separator = " ".repeat(gutter);
    let lines = (0..rows)
        .map(|row| {
            filled
                .iter()
                .map(|lines| {
                    lines
                        .get(row)
                        .cloned()
                        .unwrap_or_else(|| pad_line("", column))
                })
                .collect::<Vec<_>>()
                .join(&separator)
        })
        .collect();
    let inner = column * filled.len() + gutter * (filled.len() - 1);
    Some((lines, inner))
}

/// Draws the keybinding help as a framed box centered over the body. The
/// box uses as many columns as the width allows (two when they fit, so it
/// reads as a table), wraps long actions instead of cutting them, and only
/// lists fewer bindings when even the narrowest layout is too tall.
fn overlay_help(
    mut body: Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    let style = &m.style;
    let height = body.len();
    let entries = help_entries(m);
    let copy_hint = "copy: m turns mouse capture off, then drag; z zooms for clean copies";
    if height < 5 || width < 30 {
        // No room for a frame: list as many bindings as fit.
        let mut lines = entries
            .iter()
            .map(|(key, action)| fit_line(&format!("{} {action}", style.heading(key)), width))
            .collect::<Vec<_>>();
        lines.truncate(height);
        lines.resize_with(height, || pad_line("", width));
        return lines;
    }
    let max_inner = width.saturating_sub(6);
    let max_rows = height - 2;
    let layouts = [2, 3, 4, 1]
        .into_iter()
        .filter_map(|columns| help_layout(&entries, columns, max_inner, style))
        .collect::<Vec<_>>();
    let (mut content, inner) = layouts
        .iter()
        .find(|(lines, _)| lines.len() <= max_rows)
        .or_else(|| layouts.iter().min_by_key(|(lines, _)| lines.len()))
        .cloned()
        .unwrap_or_else(|| {
            (
                entries
                    .iter()
                    .map(|(key, action)| format!("{} {action}", style.heading(key)))
                    .collect(),
                max_inner,
            )
        });
    // The copy hint is the first thing to go when bindings need the room.
    let hint = wrap_words(copy_hint, inner);
    if content.len() + hint.len() <= max_rows {
        content.extend(hint.iter().map(|line| style.muted(line)));
    }
    if content.len() > max_rows {
        content.truncate(max_rows.saturating_sub(1));
        content.push(style.muted(&format!("{} more: resize taller", g.ellipsis)));
    }
    let box_width = inner + 4;
    let title = " Keybindings ";
    let top_fill = box_width.saturating_sub(2 + visible_width(title) + 1);
    let mut frame = vec![format!(
        "{}{}{}{}{}",
        style.muted(g.box_tl),
        style.muted(g.hbar),
        style.heading(title),
        style.muted(&g.hbar.repeat(top_fill)),
        style.muted(g.box_tr)
    )];
    for line in content {
        frame.push(format!(
            "{} {} {}",
            style.muted(g.vbar),
            fit_line(&line, inner),
            style.muted(g.vbar)
        ));
    }
    frame.push(format!(
        "{}{}{}",
        style.muted(g.box_bl),
        style.muted(&g.hbar.repeat(box_width - 2)),
        style.muted(g.box_br)
    ));
    let top = (height - frame.len()) / 2;
    let left = width.saturating_sub(box_width) / 2;
    for (offset, line) in frame.into_iter().enumerate() {
        let row = &mut body[top + offset];
        *row = splice_row(row, left, &line, box_width, width);
    }
    body
}

/// Replaces `insert_width` cells of `row` starting at column `col`.
fn splice_row(row: &str, col: usize, insert: &str, insert_width: usize, width: usize) -> String {
    let left = pad_line(&truncate_cell(row, col), col);
    let suffix = skip_cells(&strip_ansi(row), col + insert_width).to_string();
    fit_line(&format!("{left}{ANSI_RESET_ALL}{insert}{suffix}"), width)
}

/// Returns `value` after its first `cells` terminal cells (plain text only).
fn skip_cells(value: &str, cells: usize) -> &str {
    if cells == 0 {
        return value;
    }
    let mut taken = 0usize;
    for (offset, grapheme) in value.grapheme_indices(true) {
        if taken >= cells {
            return &value[offset..];
        }
        taken += UnicodeWidthStr::width(grapheme);
    }
    ""
}

fn overlay_centered_box(
    mut body: Vec<String>,
    title: &str,
    content_lines: Vec<String>,
    g: &Glyphs,
    style: &StyleContext,
    width: usize,
) -> Vec<String> {
    let height = body.len();
    if height < 4 || width < 28 {
        let mut lines = content_lines
            .into_iter()
            .take(height)
            .map(|line| fit_line(&line, width))
            .collect::<Vec<_>>();
        lines.resize_with(height, || pad_line("", width));
        return lines;
    }
    let max_inner = width.saturating_sub(6);
    let inner = content_lines
        .iter()
        .map(|l| visible_width(l))
        .max()
        .unwrap_or(20)
        .max(visible_width(title) + 2)
        .min(max_inner);
    let box_width = inner + 4;
    let max_content = height.saturating_sub(2);
    let mut content = content_lines
        .into_iter()
        .take(max_content)
        .map(|line| fit_line(&line, inner))
        .collect::<Vec<_>>();
    if content.is_empty() {
        content.push(pad_line("", inner));
    }
    let top_fill = box_width.saturating_sub(2 + visible_width(title) + 1);
    let mut frame = vec![format!(
        "{}{}{}{}{}",
        style.muted(g.box_tl),
        style.muted(g.hbar),
        style.heading(title),
        style.muted(&g.hbar.repeat(top_fill)),
        style.muted(g.box_tr)
    )];
    for line in content {
        frame.push(format!(
            "{} {} {}",
            style.muted(g.vbar),
            line,
            style.muted(g.vbar)
        ));
    }
    frame.push(format!(
        "{}{}{}",
        style.muted(g.box_bl),
        style.muted(&g.hbar.repeat(box_width.saturating_sub(2))),
        style.muted(g.box_br)
    ));
    let top = height.saturating_sub(frame.len()) / 2;
    let left_pad = " ".repeat(width.saturating_sub(box_width) / 2);
    for (offset, row) in frame.into_iter().enumerate() {
        if let Some(slot) = body.get_mut(top + offset) {
            *slot = fit_line(&format!("{left_pad}{row}"), width);
        }
    }
    body
}

fn overlay_confirm(
    body: Vec<String>,
    m: &WatchFrameModel<'_>,
    action: ConfirmAction,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    let style = &m.style;
    let (title, lines) = match action {
        ConfirmAction::RestartService => {
            let service = sanitize_plain_text(m.pending_confirm_service.unwrap_or("service"));
            let job_id = sanitize_plain_text(&m.snapshot.record.job_id);
            (
                " Confirm Restart ",
                vec![
                    format!("Restart service '{service}' inside live job {job_id}?"),
                    style.muted("Writes a control/restart request; does not cancel the job."),
                    String::new(),
                    style.warning("[y] confirm   [n / Esc] cancel   (Enter is ignored)"),
                ],
            )
        }
        ConfirmAction::GracefulCancel => (
            " Confirm Graceful Stop ",
            vec![
                format!(
                    "Gracefully stop job {} (SIGTERM -> artifacts -> stage-out)?",
                    sanitize_plain_text(&m.snapshot.record.job_id)
                ),
                style.muted("Keeps tracked metadata and logs (does not call scancel)."),
                String::new(),
                style.warning("[y] confirm   [n / Esc] cancel   (Enter is ignored)"),
            ],
        ),
    };
    overlay_centered_box(body, title, lines, g, style, width)
}

/// `gpu  ▲ gaps · nodes 2/2 · 27 degraded ticks · reason`: one collector's
/// status in plain words, the reason wrapped under it (at most two lines)
/// when the row is wider than `inner`. A running job says whether the
/// collector is incomplete right now, so a gap that has recovered does not
/// read as a current fault.
fn collector_status_lines(
    summary: &CollectorCoverageSummary,
    running: bool,
    g: &Glyphs,
    style: &StyleContext,
    inner: usize,
) -> Vec<String> {
    let coverage = &summary.coverage;
    let incomplete_now = coverage.is_incomplete_now();
    let (mark, word) = if running {
        match (incomplete_now, coverage.degraded) {
            (true, _) => (style.warning(g.warn), "incomplete now"),
            (false, true) => (style.success(g.ok), "complete now, gaps earlier"),
            (false, false) => (style.success(g.ok), "complete"),
        }
    } else if coverage.degraded || incomplete_now {
        (style.warning(g.warn), "gaps")
    } else {
        (style.success(g.ok), "complete")
    };
    let mut parts = vec![format!("{mark} {word}")];
    parts.push(format!(
        "nodes {}/{}",
        coverage.observed_nodes, coverage.expected_nodes
    ));
    if coverage.scope == CollectorCoverageScope::BatchNode {
        parts.push("batch node only".to_string());
    }
    if let Some(ticks) = coverage.degraded_ticks.filter(|ticks| *ticks > 0) {
        parts.push(format!(
            "{ticks} degraded tick{}",
            if ticks == 1 { "" } else { "s" }
        ));
    }
    let collector = sanitize_plain_text(&summary.collector);
    let lead = format!("  {} ", pad_line(&collector, 5));
    let sep = format!(" {} ", g.dot);
    let line = format!("{lead}{}", parts.join(&sep));
    let Some(reason) = coverage.reason.as_deref().filter(|r| !r.trim().is_empty()) else {
        return vec![line];
    };
    let reason = sanitize_plain_text(reason);
    let one_line = format!("{line}{sep}{reason}");
    if visible_width(&one_line) <= inner {
        return vec![one_line];
    }
    // The reason wraps under the status rather than running off the box.
    let indent = visible_width(&lead);
    let mut lines = vec![line];
    let mut wrapped = wrap_words(&reason, inner.saturating_sub(indent).max(12));
    if wrapped.len() > 2 {
        wrapped.truncate(2);
        if let Some(last) = wrapped.last_mut() {
            last.push_str(g.ellipsis);
        }
    }
    lines.extend(
        wrapped
            .into_iter()
            .map(|part| format!("{}{}", " ".repeat(indent), style.muted(&part))),
    );
    lines
}

/// The quality overlay (`v`): telemetry uptime, sampling interval and chart
/// resolution, partial stretches, totals with their evidence class,
/// collector status, and the heuristic findings. A finished or archived run
/// states the shared derivation's numbers (the HTML report's); a live run
/// states its history so far in the same words.
fn overlay_evidence(
    body: Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    chart_seconds_per_column: Option<u64>,
) -> Vec<String> {
    let style = &m.style;
    let inner = width.saturating_sub(6);
    let sep = format!(" {} ", g.dot);
    let running = !m.snapshot.scheduler.terminal && !m.archive_mode;
    let mut lines = Vec::new();
    lines.push(format!(
        "Job {}{sep}{}{}",
        sanitize_plain_text(&m.snapshot.record.job_id),
        sanitize_plain_text(&m.snapshot.scheduler.state),
        if m.archive_mode {
            format!("{sep}archive replay")
        } else {
            String::new()
        }
    ));
    lines.push(String::new());
    lines.push(style.heading("Telemetry"));
    let history = m.telemetry_history;
    let mut sampling = match m.finished {
        Some(run) => {
            lines.extend(segment_lines(
                &headline_segments(&run.headline, g),
                &sep,
                inner,
                g,
            ));
            Some(vec![format!(
                "sampled every {} ({} samples)",
                format_duration_human(run.headline.interval_seconds.max(1)),
                run.headline.sample_count
            )])
        }
        None => {
            let sampler = sampler_interval_seconds(m);
            match live_uptime_for_model(m) {
                Some(uptime) => {
                    let mut segments = vec![format!(
                        "telemetry uptime {}%",
                        floor_uptime_percent(uptime.percent, uptime.missing_seconds as f64)
                    )];
                    if uptime.largest_gap_seconds > 0 {
                        segments.push(format!(
                            "largest gap {}",
                            format_duration_human(uptime.largest_gap_seconds)
                        ));
                    }
                    // `no gaps` only when nothing is missing: ticks where
                    // part of the fleet reported are unobserved node-time.
                    if uptime.missing_seconds > 0 {
                        segments.push(format!(
                            "{} unobserved",
                            format_duration_human(uptime.missing_seconds)
                        ));
                    } else if uptime.largest_gap_seconds == 0 {
                        segments.push("no gaps".to_string());
                    }
                    if let Some((reporting, expected)) =
                        m.telemetry.and_then(WatchTelemetry::node_coverage)
                    {
                        segments.push(format!("nodes {reporting}/{expected}"));
                    }
                    lines.extend(segment_lines(&segments, &sep, inner, g));
                }
                None => lines.push(style.muted("  no telemetry samples yet")),
            }
            sampler
                .map(|interval| vec![format!("sampled every {}", format_duration_human(interval))])
        }
    };
    if let Some(per_column) = chart_seconds_per_column {
        sampling.get_or_insert_with(Vec::new).push(format!(
            "charts: {} per column ({})",
            format_duration_human(per_column),
            m.telemetry_window.label()
        ));
    }
    if let Some(segments) = sampling {
        lines.extend(segment_lines(&segments, &sep, inner, g));
    }
    if let Some(run) = m.finished {
        const SHOWN_STRETCHES: usize = 3;
        for stretch in run.partial_stretches.iter().take(SHOWN_STRETCHES) {
            lines.push(format!(
                "  {} Partial telemetry ({} of {} nodes){sep}{}{}{}",
                style.warning(g.shade),
                stretch.observed_nodes,
                stretch.expected_nodes,
                ruler_label(stretch.start_rel_s),
                g.dash,
                ruler_label(stretch.end_rel_s),
            ));
        }
        if run.partial_stretches.len() > SHOWN_STRETCHES {
            lines.push(style.muted(&format!(
                "  +{} more partial stretches",
                run.partial_stretches.len() - SHOWN_STRETCHES
            )));
        }
        if !job_is_cpu_only(m) {
            let uptime = run.headline.telemetry_uptime_pct;
            let unobserved = run.headline.unobserved_seconds.unwrap_or(0.0);
            let total = |label: &str, value: Option<String>, evidence: AllocationEvidence| {
                let value =
                    evidence_value(value, evidence, g).unwrap_or_else(|| g.none.to_string());
                let mut segments = vec![format!("{label} {value}")];
                if evidence != AllocationEvidence::Complete {
                    segments.push(evidence_note(evidence, uptime, unobserved, g));
                }
                segment_lines(&segments, &sep, inner, g)
            };
            lines.extend(total(
                "GPU energy",
                run.energy_wh.map(format_energy_compact),
                run.energy_evidence,
            ));
            lines.extend(total(
                "Idle GPU time",
                run.idle_gpu_seconds.map(format_gpu_time),
                run.idle_evidence,
            ));
        }
    } else if !job_is_cpu_only(m)
        && let Some(telemetry) = m.telemetry
        && let Some(summary) = telemetry.terminal_summary.as_ref()
    {
        let (energy_ev, idle_ev) = fallback_terminal_summary_evidence(summary, telemetry);
        let unobserved = summary.gap_seconds.unwrap_or(0) as f64;
        let total = |label: &str, value: Option<String>, evidence: AllocationEvidence| {
            let value = evidence_value(value, evidence, g)?;
            let mut segments = vec![format!("{label} {value}")];
            if evidence != AllocationEvidence::Complete {
                segments.push(evidence_note(evidence, summary.uptime_pct, unobserved, g));
            }
            Some(segment_lines(&segments, &sep, inner, g))
        };
        if let Some(rows) = total(
            "GPU energy",
            summary.gpu_energy_wh.map(format_energy_compact),
            energy_ev,
        ) {
            lines.extend(rows);
        }
        if let Some(rows) = total(
            "Idle GPU time",
            summary
                .gpu_idle_seconds
                .map(|idle| format_gpu_time(idle as f64)),
            idle_ev,
        ) {
            lines.extend(rows);
        }
    }

    lines.push(String::new());
    lines.push(style.heading("Collectors"));
    match m.telemetry {
        Some(telemetry) if !telemetry.collector_coverages.is_empty() => {
            for summary in &telemetry.collector_coverages {
                lines.extend(collector_status_lines(summary, running, g, style, inner));
            }
            if let Some(watchdog) = telemetry.watchdog_summary.as_deref() {
                lines.push(format!(
                    "  {} watchdog: {}",
                    style.warning(g.warn),
                    sanitize_plain_text(watchdog)
                ));
            }
        }
        Some(_) => lines.push(style.muted("  no collector status recorded yet")),
        None => lines.push(style.muted("  no telemetry recorded for this run")),
    }

    lines.push(String::new());
    lines.push(style.heading(if m.finished.is_some() || !running {
        "Patterns (heuristic, whole run)"
    } else {
        "Patterns (heuristic, run so far)"
    }));
    let findings = shown_findings(m);
    let pattern_lines = |wrap: bool| {
        let mut out = Vec::new();
        if findings.is_empty() {
            out.push(style.muted(if m.finished.is_none() && history.len() < 3 {
                "  needs at least 3 telemetry samples"
            } else {
                "  none detected"
            }));
            return out;
        }
        // Without room to wrap, each finding takes its one-line form.
        let width = if wrap {
            inner
        } else {
            inner.min(FINDING_WRAP_MIN_WIDTH - 1)
        };
        out.extend(pattern_finding_lines(findings, g, style, width));
        let interval = m.finished.map_or_else(
            || telemetry_history_interval(history, sampler_interval_seconds(m)),
            |run| run.pattern_interval_seconds,
        );
        out.push(style.muted(&format!(
            "  read at {} resolution: dips shorter than {} do not show",
            format_duration_human(interval.max(1)),
            format_duration_human(interval.max(1) * 2)
        )));
        out
    };
    // Commands keep their distinguishing end when they have to be cut.
    let command_room = inner.saturating_sub(8);
    let commands = [
        String::new(),
        style.muted(&format!(
            "Stats:  {}",
            ellipsize_command(
                &sanitize_plain_text(&m.hint_context.format_command(
                    "stats",
                    Some(&m.snapshot.record.job_id),
                    &[]
                )),
                command_room,
                g
            )
        )),
        style.muted(&format!(
            "Export: {}",
            ellipsize_command(
                &sanitize_plain_text(&command_hint_for_key_with_context(
                    WatchKey::ExportHint,
                    &m.snapshot.record,
                    None,
                    m.hint_context,
                )),
                command_room,
                g
            )
        )),
    ];
    let close = style.muted("Press v or Esc to close.");
    // The box shrinks to its height: wrapped summaries give way to their
    // one-line forms, then the commands go, before anything is cut.
    let rows = body.len().saturating_sub(2);
    let mut assembled = Vec::new();
    for (wrap, with_commands) in [(true, true), (false, true), (false, false)] {
        assembled = lines.clone();
        assembled.extend(pattern_lines(wrap));
        if with_commands {
            assembled.extend(commands.iter().cloned());
        }
        assembled.push(close.clone());
        if assembled.len() <= rows {
            break;
        }
    }
    if assembled.len() > rows {
        assembled.truncate(rows.saturating_sub(1));
        assembled.push(style.muted(&format!("{} more: resize taller", g.ellipsis)));
    }
    overlay_centered_box(
        body,
        " Data Quality & Patterns ",
        assembled,
        g,
        style,
        width,
    )
}

/// One group of the files drawer: logs, one artifact bundle, artifact files
/// no bundle names, telemetry, or the batch script.
struct FileGroup<'a> {
    title: String,
    entries: Vec<&'a JobFileEntry>,
    /// Files of the group the inventory counted but did not list.
    unlisted: usize,
}

/// Groups the inventory in its own order: logs, each artifact bundle with
/// its files, artifact files no bundle names, telemetry, the batch script.
fn file_groups<'a>(inventory: &'a JobFilesInventory, g: &Glyphs) -> Vec<FileGroup<'a>> {
    fn push<'a>(groups: &mut Vec<FileGroup<'a>>, title: String, entry: Option<&'a JobFileEntry>) {
        if groups.last().is_none_or(|group| group.title != title) {
            groups.push(FileGroup {
                title,
                entries: Vec::new(),
                unlisted: 0,
            });
        }
        if let (Some(entry), Some(group)) = (entry, groups.last_mut()) {
            group.entries.push(entry);
        }
    }
    let mut groups: Vec<FileGroup<'a>> = Vec::new();
    // The bundle whose files follow, while they do.
    let mut open_bundle: Option<String> = None;
    for entry in &inventory.entries {
        match entry.kind {
            "log" => push(&mut groups, "Logs".to_string(), Some(entry)),
            "bundle" => {
                let name = entry.bundle.as_deref().unwrap_or(entry.label.as_str());
                let safe_name = sanitize_plain_text(name);
                let mut title = format!("Artifacts {} {safe_name}", g.dot);
                if let Some(size) = entry.size_bytes {
                    title.push_str(&format!(" {} {}", g.dot, format_bytes_compact(size)));
                }
                open_bundle = Some(name.to_string());
                push(&mut groups, title, None);
            }
            "artifact" => match entry.bundle.as_deref() {
                Some(name) if open_bundle.as_deref() == Some(name) => {
                    if let Some(group) = groups.last_mut() {
                        group.entries.push(entry);
                    }
                }
                Some(name) => {
                    open_bundle = None;
                    push(
                        &mut groups,
                        format!("Artifacts {} {}", g.dot, sanitize_plain_text(name)),
                        Some(entry),
                    );
                }
                None => {
                    open_bundle = None;
                    push(
                        &mut groups,
                        format!("Artifacts {} not in a bundle", g.dot),
                        Some(entry),
                    );
                }
            },
            "telemetry" => push(&mut groups, "Telemetry".to_string(), Some(entry)),
            "script" => push(&mut groups, "Batch script".to_string(), Some(entry)),
            _ => push(&mut groups, "Other".to_string(), Some(entry)),
        }
        if !matches!(entry.kind, "bundle" | "artifact") {
            open_bundle = None;
        }
    }
    // Artifact files beyond the listing cap come after the listed ones.
    if inventory.omitted_artifact_files > 0 {
        let last_artifacts = groups
            .iter()
            .rposition(|group| group.title.starts_with("Artifacts"));
        match last_artifacts {
            Some(index) => groups[index].unlisted += inventory.omitted_artifact_files,
            None => groups.push(FileGroup {
                title: "Artifacts".to_string(),
                entries: Vec::new(),
                unlisted: inventory.omitted_artifact_files,
            }),
        }
    }
    groups
}

/// `✗ 2 · ▲ 14`: error and warning lines of a log; `none` when both were
/// counted and are zero (a dash would read as unknown), blank when nothing
/// was counted.
fn log_line_counts(entry: &JobFileEntry, g: &Glyphs, style: &StyleContext) -> String {
    let errors = entry.error_lines.unwrap_or(0);
    let warnings = entry.warning_lines.unwrap_or(0);
    if entry.error_lines.is_none() && entry.warning_lines.is_none() {
        return String::new();
    }
    if errors == 0 && warnings == 0 {
        return style.muted("none");
    }
    let mut parts = Vec::new();
    if errors > 0 {
        parts.push(format!("{} {errors}", style.danger(g.fail)));
    }
    if warnings > 0 {
        parts.push(format!("{} {warnings}", style.warning(g.warn)));
    }
    parts.join(&format!(" {} ", style.muted(g.dot)))
}

/// Bottom drawer listing the job's files grouped as logs, artifacts by
/// bundle, telemetry, and the batch script, with sizes, SHA-256 prefixes,
/// error and warning counts of logs, `+N more` per group, and
/// ready-to-copy commands (`F`).
fn overlay_files_drawer(
    mut body: Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    const SIZE: usize = 9;
    const DIGEST: usize = 12;
    let style = &m.style;
    let height = body.len();
    if height < 4 {
        return body;
    }
    let inner = width.saturating_sub(4);
    let drawer_height = height.min((height * 3 / 5).max(8));
    let rows = drawer_height.saturating_sub(2);

    let mut commands = Vec::new();
    let mut content = Vec::new();
    let mut right = String::new();
    match m.files {
        None => content.push(style.muted("no file inventory loaded")),
        Some(inventory) => {
            let total = inventory.entries.len() + inventory.omitted_artifact_files;
            right = format!("{total} entr{}", if total == 1 { "y" } else { "ies" });
            let label_width = inventory
                .quick_commands
                .iter()
                .map(|(label, _)| visible_width(label))
                .max()
                .unwrap_or(0);
            // Commands keep their distinguishing end when they have to be cut.
            let command_width = inner.saturating_sub(label_width + 1);
            commands = inventory
                .quick_commands
                .iter()
                .map(|(label, command)| {
                    format!(
                        "{} {}",
                        style.muted(&pad_line(&sanitize_plain_text(label), label_width)),
                        ellipsize_command(&sanitize_plain_text(command), command_width, g)
                    )
                })
                .collect();
            if inventory.entries.is_empty() && inventory.omitted_artifact_files == 0 {
                content.push(style.muted("no files recorded for this job yet"));
            } else {
                let groups = file_groups(inventory, g);
                // Keep room for the commands section below the file list
                // when every group still gets a file and its `+N more` row;
                // the copy menu (`y`) has the same commands.
                let command_rows = commands.len().min(4) + 1;
                let reserved =
                    if !commands.is_empty() && rows >= 1 + groups.len() * 3 + command_rows {
                        command_rows
                    } else {
                        0
                    };
                let budget = rows.saturating_sub(reserved + 1).max(groups.len());
                // Hand out rows one at a time across the groups, so every
                // group shows its first files before any shows its tenth.
                let need = groups
                    .iter()
                    .map(|group| group.entries.len() + usize::from(group.unlisted > 0))
                    .collect::<Vec<_>>();
                let mut alloc = vec![0usize; groups.len()];
                let mut left = budget.saturating_sub(groups.len());
                while left > 0 {
                    let mut progressed = false;
                    for (index, needed) in need.iter().enumerate() {
                        if left > 0 && alloc[index] < *needed {
                            alloc[index] += 1;
                            left -= 1;
                            progressed = true;
                        }
                    }
                    if !progressed {
                        break;
                    }
                }
                // Logs carry error and warning counts in a column of their
                // own, headed `✗ · ▲`.
                let counts_label = format!("{} {} {}", g.fail, g.dot, g.warn);
                let counts = groups
                    .iter()
                    .flat_map(|group| group.entries.iter())
                    .map(|entry| visible_width(&log_line_counts(entry, g, style)))
                    .max()
                    .unwrap_or(0);
                let counts = if counts > 0 {
                    counts.max(visible_width(&counts_label))
                } else {
                    0
                };
                // As wide as the longest path, so sizes sit next to names.
                let longest_path = groups
                    .iter()
                    .flat_map(|group| group.entries.iter())
                    .map(|entry| visible_width(&sanitize_plain_text(&entry.relative_path)))
                    .max()
                    .unwrap_or(4)
                    .max(4);
                let path_width = inner
                    .saturating_sub(
                        2 + 1 + SIZE + 1 + DIGEST + if counts > 0 { counts + 1 } else { 0 },
                    )
                    .min(longest_path)
                    .max(8);
                let counts_header = if counts > 0 {
                    format!(" {counts_label}")
                } else {
                    String::new()
                };
                content.push(style.muted(&format!(
                    "  {} {} {}{counts_header}",
                    pad_line("PATH", path_width),
                    pad_line("SIZE", SIZE),
                    pad_line("SHA-256", DIGEST),
                )));
                for (group, rows) in groups.iter().zip(alloc) {
                    let files = group.entries.len() + group.unlisted;
                    content.push(format!(
                        "{} {}",
                        style.heading(&group.title),
                        style.muted(&format!("({files})"))
                    ));
                    let overflow = rows < group.entries.len() + usize::from(group.unlisted > 0);
                    let shown = if overflow {
                        rows.saturating_sub(1)
                    } else {
                        group.entries.len()
                    };
                    for entry in group.entries.iter().take(shown) {
                        let size = entry
                            .size_bytes
                            .map_or_else(|| "-".to_string(), format_bytes_compact);
                        let digest = entry.sha256.as_deref().map_or_else(
                            || "-".to_string(),
                            |sha| truncate_cell(&sanitize_plain_text(sha), DIGEST),
                        );
                        let safe_path = sanitize_plain_text(&entry.relative_path);
                        let mut row = format!(
                            "  {} {} {}",
                            pad_line(&ellipsize_middle(&safe_path, path_width, g), path_width),
                            pad_line(&size, SIZE),
                            style.muted(&pad_line(&digest, DIGEST)),
                        );
                        let counts = log_line_counts(entry, g, style);
                        if !counts.is_empty() {
                            row.push(' ');
                            row.push_str(&counts);
                        }
                        content.push(row);
                    }
                    let hidden = files - shown.min(group.entries.len());
                    if hidden > 0 && (overflow || group.unlisted > 0) && rows > 0 {
                        content.push(style.muted(&format!("  +{hidden} more")));
                    }
                }
                if content.len() > rows.saturating_sub(reserved) {
                    content.truncate(rows.saturating_sub(reserved));
                }
            }
        }
    }
    if !commands.is_empty() && content.len() + 2 <= rows {
        content.push(style.heading("Commands (y opens the copy menu)"));
        let room = rows - content.len();
        content.extend(commands.into_iter().take(room));
    }
    let title = style.heading(&format!(
        "Files, Artifacts & Logs {} job {}",
        g.dot,
        sanitize_plain_text(&m.snapshot.record.job_id)
    ));
    let right = if right.is_empty() {
        "F close".to_string()
    } else {
        format!("{right} {} F close", g.dot)
    };
    let drawer = framed_panel(
        &title,
        &style.muted(&right),
        content,
        width,
        drawer_height,
        true,
        g,
        style,
    );
    let top = height - drawer_height;
    body.truncate(top);
    body.extend(drawer);
    body
}

fn overlay_copy_menu(
    body: Vec<String>,
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    const LABEL: usize = 10;
    let style = &m.style;
    const LIVE_ONLY: &str = "(live only)";
    let service = selected.map(|service| service.service_name.as_str());
    let preview_width = width.saturating_sub(6 + 2 + LABEL + 1).clamp(16, 96);
    let mut lines = Vec::new();
    for (key, label, copy_key) in [
        ("l", "logs", CopyKey::Logs),
        ("a", "artifacts", CopyKey::Artifacts),
        ("p", "pull", CopyKey::Pull),
        ("s", "stats", CopyKey::Stats),
        ("d", "debug", CopyKey::Debug),
        ("h", "shell", CopyKey::Shell),
    ] {
        // An archive replay shows what a live job would copy, dimmed and
        // marked; the key does nothing there (`copy_menu_command`).
        let disabled = m.archive_mode && copy_key_is_live_only(copy_key);
        let command =
            copy_menu_command(copy_key, &m.snapshot.record, service, m.hint_context, false);
        let row = match (command, disabled) {
            (Ok((command, _)), true) => style.muted(&format!(
                "{key} {} {LIVE_ONLY} {}",
                pad_line(label, LABEL),
                ellipsize_command(
                    &sanitize_plain_text(&command),
                    preview_width.saturating_sub(LIVE_ONLY.len() + 1),
                    g
                )
            )),
            (Ok((command, _)), false) => format!(
                "{} {} {}",
                style.heading(key),
                pad_line(label, LABEL),
                ellipsize_command(&sanitize_plain_text(&command), preview_width, g)
            ),
            (Err(reason), _) => format!(
                "{} {} {}",
                style.muted(key),
                style.muted(&pad_line(label, LABEL)),
                style.muted(&ellipsize(reason, preview_width, g))
            ),
        };
        lines.push(row);
    }
    let total = m.log_lines.len() + m.log_partials.len();
    let log_preview = if total == 0 {
        style.muted("no log lines yet")
    } else {
        let index = m.log_cursor.unwrap_or(total - 1).min(total - 1);
        let line = strip_ansi(log_line_at(m.log_lines, m.log_partials, index));
        let line = skip_cells(&line, m.log_prefix_cells).trim_end().to_string();
        style.muted(&ellipsize(&line, preview_width, g))
    };
    lines.push(format!(
        "{} {} {log_preview}",
        style.heading("y"),
        pad_line("log line", LABEL)
    ));
    lines.push(String::new());
    lines.push(style.muted(&format!("copies via OSC 52 {} Esc cancels", g.dot)));
    overlay_centered_box(body, " Copy to clipboard ", lines, g, style, width)
}

/// The `J` job picker: every tracked job with its state; the cursor row is
/// highlighted and the watched job is marked.
fn overlay_job_picker(
    body: Vec<String>,
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    let style = &m.style;
    let current = m.snapshot.record.job_id.as_str();
    let id_width = m
        .jobs
        .iter()
        .map(|job| visible_width(&sanitize_plain_text(&job.record.job_id)))
        .max()
        .unwrap_or(5);
    let name_width = m
        .jobs
        .iter()
        .map(|job| visible_width(&sanitize_plain_text(&job.name)))
        .max()
        .unwrap_or(4)
        .min(24);
    // Two frame rows plus the blank and hint rows below the list.
    let visible = body.len().saturating_sub(4).max(1);
    let first = service_viewport_start(m.job_picker_index, m.jobs.len(), visible);
    let mut lines = Vec::new();
    if m.jobs.is_empty() {
        lines.push(style.muted("no tracked jobs found"));
    }
    for (index, job) in m.jobs.iter().enumerate().skip(first).take(visible) {
        let cursor = if index == m.job_picker_index {
            g.select
        } else {
            " "
        };
        let safe_id = sanitize_plain_text(&job.record.job_id);
        let safe_name = sanitize_plain_text(&job.name);
        let row = |glyph: String| {
            format!(
                "{cursor} {glyph} {} {} {}{}",
                pad_line(&safe_id, id_width),
                pad_line(&ellipsize(&safe_name, name_width, g), name_width),
                pad_line(job.state.label(), 9),
                if job.record.job_id == current {
                    " watching"
                } else {
                    ""
                }
            )
        };
        // The state glyph carries the colour; the row's text stays plain.
        lines.push(if index == m.job_picker_index && style.color() {
            style.highlight(&row(job.state.glyph(g).to_string()))
        } else {
            row(job.state.styled(style, job.state.glyph(g)))
        });
    }
    lines.push(String::new());
    lines.push(style.muted(&format!(
        "j/k move {} Enter switch {} Esc close",
        g.dot, g.dot
    )));
    overlay_centered_box(
        body,
        &format!(" Jobs ({}) ", m.jobs.len()),
        lines,
        g,
        style,
        width,
    )
}

/// Chart history of a finished run: the whole run merged into the bounded
/// history, and its last 15 minutes at sampler resolution.
fn finished_run_history(run: &FinishedRun) -> (Vec<TelemetryTickSample>, Vec<TelemetryTickSample>) {
    let mut history = Vec::with_capacity(TELEMETRY_RING_CAPACITY);
    for tick in &run.ticks {
        push_telemetry_sample(&mut history, tick.clone());
    }
    let cutoff = run.t_end_unix.saturating_sub(TELEMETRY_RECENT_SECONDS);
    let recent = run
        .ticks
        .iter()
        .filter(|tick| tick.at.is_some_and(|at| at >= cutoff))
        .cloned()
        .collect();
    (history, recent)
}

/// Unix time the live charts start at: the resolved job start when it lies
/// before the first sample (the stretch before it reads as not observed),
/// else the first sample.
fn live_chart_origin(snapshot: &PsSnapshot, history: &[TelemetryTickSample]) -> Option<u64> {
    let first = history.iter().find_map(|sample| sample.at);
    match (
        snapshot.job_started_at_unix.filter(|start| *start > 0),
        first,
    ) {
        (Some(start), Some(first)) => Some(start.min(first)),
        (start, first) => first.or(start),
    }
}

/// Seconds after `origin` of every history bucket (see
/// [`telemetry_history_offsets`]); without an origin, after the first bucket.
fn history_offsets_from(
    history: &[TelemetryTickSample],
    interval: u64,
    origin: Option<u64>,
) -> Vec<f64> {
    let shift = match (origin, history.iter().find_map(|sample| sample.at)) {
        (Some(origin), Some(first)) => first.saturating_sub(origin) as f64,
        _ => 0.0,
    };
    telemetry_history_offsets(history, interval)
        .into_iter()
        .map(|offset| offset + shift)
        .collect()
}

/// Heuristic telemetry findings of a live run over its whole-run history:
/// the job layer's idle threshold ([`DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT`]),
/// the phases that declared an idle GPU, and per-device readings only (the
/// per-node means of `sstat`-era refreshes are never devices). Windows are
/// in seconds after `origin`.
fn live_pattern_findings(
    history: &[TelemetryTickSample],
    fallback_interval: Option<u64>,
    origin: Option<u64>,
    declared_idle: &[PhaseInterval],
) -> Vec<PatternFinding> {
    if history.len() < 3 {
        return Vec::new();
    }
    let interval = telemetry_history_interval(history, fallback_interval);
    let offsets = history_offsets_from(history, interval, origin);
    let ticks = history
        .iter()
        .zip(&offsets)
        .map(|(sample, &rel_s)| PatternTick {
            rel_s,
            gpu_util_pct: sample.gpu_util_pct,
            vram_used_mib: sample.vram_used_mib,
            vram_total_mib: sample.vram_total_mib,
            power_w: sample.power_w,
            power_limit_w: sample.power_limit_w,
            is_gap: sample.is_gap(),
            partial_coverage: !sample.is_gap() && sample.is_partial(),
        })
        .collect::<Vec<_>>();
    let devices = history
        .iter()
        .zip(&offsets)
        .flat_map(|(sample, &rel_s)| {
            sample.devices.iter().map(move |device| DevicePoint {
                rel_s,
                node: device.node.clone(),
                device: device.device.clone(),
                name: device.name.clone(),
                index: device.index,
                util_pct: device.util_pct,
            })
        })
        .collect::<Vec<_>>();
    let origin = origin
        .or_else(|| history.iter().find_map(|sample| sample.at))
        .unwrap_or(0);
    let declared_idle_windows = declared_idle
        .iter()
        .filter(|phase| phase.expect_idle_gpu)
        .map(|phase| phase.rel_window(origin))
        .collect::<Vec<_>>();
    analyze_telemetry_patterns(
        &ticks,
        &devices,
        interval,
        DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        &declared_idle_windows,
    )
}

/// The findings the screen shows: the finished run's from the shared
/// derivation, else the live ones.
fn shown_findings<'a>(m: &'a WatchFrameModel<'_>) -> &'a [PatternFinding] {
    match m.finished {
        Some(run) => &run.findings,
        None => m.live_findings,
    }
}

/// Overlay rows of the findings: a finding whose full summary fits in
/// `width` cells takes one row; with room for a wrapped paragraph (at least
/// [`FINDING_WRAP_MIN_WIDTH`] cells) the full summary wraps under its title;
/// narrower, the row shows the one-line short summary
/// ([`PatternFinding::short_summary`]), then drops the window, and only then
/// cuts with an ellipsis.
fn pattern_finding_lines(
    findings: &[PatternFinding],
    g: &Glyphs,
    style: &StyleContext,
    width: usize,
) -> Vec<String> {
    let mut lines = Vec::new();
    for finding in findings {
        let mark = match finding.severity {
            PatternSeverity::Critical => style.danger(g.fail),
            PatternSeverity::Warn => style.warning(g.warn),
            PatternSeverity::Info => style.info(g.dot),
        };
        let window = finding
            .window_rel_s
            .map(|(start, end)| {
                format!(
                    " {} {}{}{}",
                    g.dot,
                    ruler_label(start),
                    g.dash,
                    ruler_label(end)
                )
            })
            .unwrap_or_default();
        let title = sanitize_plain_text(&finding.title);
        let summary = sanitize_plain_text(&finding.summary);
        let short_summary = sanitize_plain_text(&finding.short_summary);
        let head = format!("  {mark} {title}{}", style.muted(&window));
        let full = format!("{head} {} {summary}", g.dot);
        if visible_width(&full) <= width {
            lines.push(full);
        } else if width >= FINDING_WRAP_MIN_WIDTH {
            lines.push(head);
            let indent = "      ";
            lines.extend(
                wrap_words(&summary, width - indent.len())
                    .into_iter()
                    .map(|line| format!("{indent}{line}")),
            );
        } else {
            // The one-line form, without the window when that is what it
            // takes to keep the facts whole.
            let short = format!("{head} {} {short_summary}", g.dot);
            let bare = format!("  {mark} {title} {} {short_summary}", g.dot);
            lines.push(if visible_width(&short) <= width {
                short
            } else {
                ellipsize(&bare, width, g)
            });
        }
    }
    lines
}

fn service_viewport_start(selected: usize, count: usize, rows: usize) -> usize {
    selected
        .saturating_sub(rows.saturating_sub(1))
        .min(count.saturating_sub(rows))
}

/// Dependencies `service` is still waiting for: the unmet `depends_on`
/// conditions ([`unmet_dependencies`]) of a service the supervisor has not
/// launched yet, in a running job. Empty otherwise.
fn waiting_for<'a>(m: &'a WatchFrameModel<'_>, service: &PsServiceRow) -> Vec<&'a str> {
    let scheduler = &m.snapshot.scheduler;
    let Some(graph) = m.service_graph else {
        return Vec::new();
    };
    if scheduler.terminal
        || job_is_queued(scheduler)
        || service_was_launched(service)
        || service_matches_failure(service)
    {
        return Vec::new();
    }
    unmet_dependencies(graph, &service.service_name, &m.snapshot.services)
        .into_iter()
        .map(|edge| edge.from.as_str())
        .collect()
}

/// State label of a row as the services table shows it: `WAIT` for a
/// service still waiting on a dependency, else [`service_state_label`].
fn service_display_label(
    m: &WatchFrameModel<'_>,
    service: &PsServiceRow,
    queued: bool,
) -> &'static str {
    if !waiting_for(m, service).is_empty() {
        return "WAIT";
    }
    service_state_label(service, queued)
}

fn service_state_label(service: &PsServiceRow, queued: bool) -> &'static str {
    if service_matches_failure(service) {
        return "FAIL";
    }
    if queued {
        return "QUEUED";
    }
    match service.status.as_deref() {
        Some("ready") => "READY",
        Some("running") => "RUN",
        Some("starting") => "START",
        Some("restarting") => "RESTRT",
        Some("stopped") => "STOP",
        Some("exited") => {
            if service.completed_successfully == Some(true) || service.last_exit_code == Some(0) {
                "DONE"
            } else {
                "EXIT"
            }
        }
        Some("failed") => "FAIL",
        Some("unknown") | None => "UNK",
        Some(_) => "STATE",
    }
}

fn styled_state_label(style: &StyleContext, label: &str, padded: &str) -> String {
    match label {
        "READY" | "RUN" | "DONE" => style.success(padded),
        "STOP" => style.info(padded),
        "START" | "QUEUED" | "RESTRT" | "WAIT" => style.warning(padded),
        "FAIL" | "EXIT" => style.danger(padded),
        "UNK" => style.muted(padded),
        _ => padded.to_string(),
    }
}

fn restart_summary(service: &PsServiceRow) -> String {
    match (service.restart_count, service.max_restarts) {
        (Some(count), Some(max)) => format!("{count}/{max}"),
        (Some(count), None) => count.to_string(),
        _ => "-".to_string(),
    }
}

/// Wraps each case-insensitive `query` occurrence in plain `row` with
/// reverse-video highlighting. Returns `None` when the row has no match or
/// styling is disabled (the `/` rail still marks the line).
fn highlight_matches(row: &str, query: &str, style: &StyleContext) -> Option<String> {
    if query.is_empty() || !style.color() {
        return None;
    }
    let row_lower = row.to_ascii_lowercase();
    let query_lower = query.to_ascii_lowercase();
    if !row_lower.contains(&query_lower) {
        return None;
    }
    let mut out = String::with_capacity(row.len());
    let mut from = 0;
    while let Some(offset) = row_lower[from..].find(&query_lower) {
        let start = from + offset;
        let end = start + query_lower.len();
        out.push_str(&row[from..start]);
        out.push_str(&style.highlight(&row[start..end]));
        from = end;
    }
    out.push_str(&row[from..]);
    Some(out)
}

/// Splits plain text into rows of at most `width` cells without breaking
/// grapheme clusters (combining sequences, joined emoji).
fn wrap_cells(line: &str, width: usize) -> Vec<String> {
    if line.is_empty() || width == 0 {
        return vec![line.to_string()];
    }
    let mut out = Vec::new();
    let mut row = String::new();
    let mut row_width = 0usize;
    for grapheme in line.graphemes(true) {
        let grapheme_width = UnicodeWidthStr::width(grapheme);
        if !row.is_empty() && row_width + grapheme_width > width {
            out.push(std::mem::take(&mut row));
            row_width = 0;
        }
        row.push_str(grapheme);
        row_width += grapheme_width;
    }
    if !row.is_empty() {
        out.push(row);
    }
    out
}

fn wrapped_row_count(line: &str, width: usize) -> usize {
    wrap_cells(line, width).len().max(1)
}

/// Counts log lines containing `query` (case-insensitive, ignoring colors).
fn count_log_matches(lines: &[String], query: &str) -> usize {
    if query.is_empty() {
        return 0;
    }
    lines
        .iter()
        .filter(|line| line_matches_query(line, query))
        .count()
}

/// Filters services by name and applies the requested ordering. Selection and
/// rendering both go through this so `selected_index` always lines up with what
/// is shown.
fn effective_services<'a>(
    services: &'a [PsServiceRow],
    filter: Option<&str>,
    sort: ServiceSort,
) -> Vec<&'a PsServiceRow> {
    let mut effective = filtered_services(services, filter);
    if sort == ServiceSort::Triage {
        // Stable sort keeps spec order within each triage rank.
        effective.sort_by_key(|service| service_triage_rank(service));
    }
    effective
}

fn selected_effective_service<'a>(
    services: &'a [PsServiceRow],
    filter: Option<&str>,
    sort: ServiceSort,
    selected_index: usize,
) -> Option<&'a PsServiceRow> {
    effective_services(services, filter, sort)
        .get(selected_index)
        .copied()
}

fn preserve_selected_index(
    services: &[PsServiceRow],
    filter: Option<&str>,
    sort: ServiceSort,
    selected_service: Option<&str>,
    fallback_index: usize,
) -> usize {
    let effective = effective_services(services, filter, sort);
    preserve_selected_index_raw(&effective, selected_service, fallback_index)
}

fn preserve_selected_index_raw(
    services: &[&PsServiceRow],
    selected_service: Option<&str>,
    fallback_index: usize,
) -> usize {
    if let Some(name) = selected_service
        && let Some(index) = services.iter().position(|row| row.service_name == name)
    {
        return index;
    }
    clamp_selected_index_raw(services, fallback_index)
}

/// Triage rank: failures first, then services whose configured readiness probe
/// is failing, then everything else. Services without a probe are neutral.
fn service_triage_rank(service: &PsServiceRow) -> u8 {
    if service_matches_failure(service) {
        0
    } else if service.healthy == Some(false)
        && service.readiness_configured != Some(false)
        && !service_has_ended(service)
    {
        1
    } else {
        2
    }
}

/// True when the record's backend runs a file-based control consumer
/// (both live Slurm batch jobs and local supervisors poll `$CONTROL_DIR`).
fn restart_supported(_record: &SubmissionRecord) -> bool {
    true
}

/// Writes a file-based restart request for `service` under the job's shared
/// control directory (`<job_root>/control`, or `dev-control` for `hpc-compose dev`).
fn request_service_restart(record: &SubmissionRecord, service: &str) -> Result<PathBuf> {
    let job_root = runtime_job_root_for_record(record);
    let control_dir = crate::runtime_control::control_dir_for_job_root(
        &job_root,
        record.backend == SubmissionBackend::Local,
    );
    crate::runtime_control::write_restart_request(&control_dir, [service])
}

fn service_matches_failure(service: &PsServiceRow) -> bool {
    crate::output::service_row_is_failed(service)
}

fn first_failed_service_name(services: &[PsServiceRow]) -> Option<&str> {
    services
        .iter()
        .find(|service| service_matches_failure(service))
        .map(|service| service.service_name.as_str())
}

fn should_hold_on_exit(policy: HoldOnExit, outcome: &WatchOutcome) -> bool {
    match policy {
        HoldOnExit::Never => false,
        HoldOnExit::Failure => matches!(outcome, WatchOutcome::Failed(_)),
        HoldOnExit::Always => matches!(
            outcome,
            WatchOutcome::Completed(_) | WatchOutcome::Failed(_)
        ),
    }
}

/// The command a copy-menu key puts on the clipboard, with a short label
/// for the notice. Log lines are copied by the session, not here.
/// Whether a copy-menu command only works against a live job (it reads
/// from the cluster or opens a shell in the allocation).
fn copy_key_is_live_only(key: CopyKey) -> bool {
    matches!(key, CopyKey::Artifacts | CopyKey::Pull | CopyKey::Shell)
}

fn copy_menu_command(
    key: CopyKey,
    record: &SubmissionRecord,
    service: Option<&str>,
    hint_context: &HintContext,
    archive_mode: bool,
) -> Result<(String, &'static str), &'static str> {
    let job_id = Some(record.job_id.as_str());
    let live_only = |text: String, label| {
        if archive_mode {
            Err("archive replay: live cluster actions disabled")
        } else {
            Ok((text, label))
        }
    };
    let hint = |key| command_hint_for_key_with_context(key, record, service, hint_context);
    match key {
        CopyKey::Logs => Ok((hint(WatchKey::LogsHint), "logs command")),
        CopyKey::Stats => Ok((hint(WatchKey::StatsHint), "stats command")),
        CopyKey::Debug => Ok((hint(WatchKey::DebugHint), "debug command")),
        CopyKey::Artifacts => live_only(
            hint_context.format_command("artifacts", job_id, &["--tarball".to_string()]),
            "artifacts command",
        ),
        CopyKey::Pull => live_only(
            hint_context.format_command("pull", job_id, &[]),
            "pull command",
        ),
        CopyKey::Shell => match service {
            None => Err("shell: no service selected"),
            Some(_) => live_only(hint(WatchKey::ShellHint), "shell command"),
        },
        CopyKey::LogLine => Err("log lines are copied from the log pane"),
        CopyKey::Cancel => Err("cancelled"),
    }
}

fn command_hint_for_key_with_context(
    key: WatchKey,
    record: &SubmissionRecord,
    selected_service: Option<&str>,
    hint_context: &HintContext,
) -> String {
    match key {
        WatchKey::DebugHint => hint_context.format_command("debug", Some(&record.job_id), &[]),
        WatchKey::LogsHint => {
            let mut extra = Vec::new();
            if let Some(service) = selected_service {
                extra.push("--service".to_string());
                extra.push(quote_if_needed_for_display(service));
            }
            extra.push("--lines".to_string());
            extra.push("200".to_string());
            hint_context.format_command("logs", Some(&record.job_id), &extra)
        }
        WatchKey::StatsHint => hint_context.format_command("stats", Some(&record.job_id), &[]),
        WatchKey::ExportHint => {
            if hint_context.archive_root.is_some() {
                hint_context.format_command(
                    "status",
                    Some(&record.job_id),
                    &["--verify".to_string()],
                )
            } else {
                let mut extra = vec![
                    "--jobs".to_string(),
                    quote_if_needed_for_display(&record.job_id),
                    "--out".to_string(),
                    quote_if_needed_for_display(&format!("./export-{}", record.job_id)),
                ];
                if let Some(remote) = hint_context.remote.as_deref() {
                    let mut parts = vec![
                        "hpc-compose".to_string(),
                        "jobs".to_string(),
                        "export".to_string(),
                        format!("--remote={}", quote_if_needed_for_display(remote)),
                    ];
                    parts.append(&mut extra);
                    parts.join(" ")
                } else {
                    let mut parts = vec![
                        "hpc-compose".to_string(),
                        "jobs".to_string(),
                        "export".to_string(),
                    ];
                    parts.append(&mut extra);
                    parts.join(" ")
                }
            }
        }
        WatchKey::ShellHint => {
            let mut extra = Vec::new();
            if let Some(service) = selected_service {
                extra.push("--service".to_string());
                extra.push(quote_if_needed_for_display(service));
            }
            hint_context.format_command("shell", Some(&record.job_id), &extra)
        }
        _ => String::new(),
    }
}

#[cfg(test)]
fn command_hint_for_key(
    key: WatchKey,
    record: &SubmissionRecord,
    selected_service: Option<&str>,
) -> String {
    let ctx = HintContext::from_record(record);
    command_hint_for_key_with_context(key, record, selected_service, &ctx)
}

/// Standard base64 encoding with padding. Inlined to avoid a dependency for the
/// single OSC 52 use site.
fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Builds an OSC 52 "set clipboard" escape sequence. Modern terminals (and tmux
/// with `set-clipboard on`) honor this even over SSH, so it needs no host-side
/// clipboard tool.
fn osc52_sequence(text: &str) -> String {
    format!("\u{1b}]52;c;{}\u{7}", base64_encode(text.as_bytes()))
}

/// Copies `text` to the system clipboard via OSC 52. The escape is out-of-band
/// (no cursor movement or visible output), so it is safe to emit mid-frame.
#[cfg(not(test))]
fn copy_to_clipboard(text: &str) -> Result<()> {
    let mut stdout = io::stdout();
    write!(stdout, "{}", osc52_sequence(text)).context("failed to write clipboard sequence")?;
    stdout.flush().context("failed to flush clipboard sequence")
}

#[cfg(test)]
fn copy_to_clipboard(text: &str) -> Result<()> {
    let _ = osc52_sequence(text);
    Ok(())
}

/// Incremental terminal renderer.
///
/// The watch loop repaints whenever state changes, but most rows are identical
/// between frames. This renderer keeps the previously drawn rows, queues only
/// the rows that changed into one buffered write wrapped in a synchronized
/// update (so terminals that support it swap the frame atomically), and
/// flushes once. Every frame row is padded to the full width, so overwriting a
/// row fully covers its prior content without per-row clears.
struct FrameRenderer {
    previous_lines: Vec<String>,
    last_size: Option<(usize, usize)>,
    needs_full_redraw: bool,
}

impl FrameRenderer {
    fn new() -> Self {
        Self {
            previous_lines: Vec::new(),
            last_size: None,
            needs_full_redraw: true,
        }
    }

    /// Forces the next frame to clear the screen and repaint every row
    /// (`Ctrl-L`, returning from the pager).
    fn invalidate(&mut self) {
        self.needs_full_redraw = true;
    }

    fn render(&mut self, frame: &str, size: (usize, usize)) -> Result<()> {
        let lines: Vec<Cow<'_, str>> = frame.split('\n').map(sanitize_rendered_row).collect();
        #[cfg(test)]
        if tests::capture_watch_test_frame(&lines.join("\n")) {
            self.previous_lines = lines.into_iter().map(Cow::into_owned).collect();
            self.last_size = Some(size);
            self.needs_full_redraw = false;
            return Ok(());
        }

        // A resize invalidates every cached row (and the terminal may reflow).
        if self.last_size != Some(size) {
            self.needs_full_redraw = true;
            self.last_size = Some(size);
        }
        let full = self.needs_full_redraw;
        let changed = lines
            .iter()
            .enumerate()
            .filter(|(row, line)| {
                full || self.previous_lines.get(*row).map(String::as_str) != Some(line.as_ref())
            })
            .map(|(row, _)| row)
            .collect::<Vec<_>>();
        let shrank = self.previous_lines.len() > lines.len();
        if !full && changed.is_empty() && !shrank {
            return Ok(());
        }

        let stdout = io::stdout();
        let mut out = BufWriter::with_capacity(64 * 1024, stdout.lock());
        queue!(out, BeginSynchronizedUpdate).context("failed to begin watch UI frame")?;
        if full {
            queue!(out, Clear(ClearType::All)).context("failed to clear watch UI frame")?;
        }
        for row in changed {
            let line = lines[row].as_ref();
            queue!(out, MoveTo(0, row as u16), Print(line))
                .context("failed to write watch UI row")?;
            if line.contains('\x1b') {
                queue!(out, Print(ANSI_RESET_ALL)).context("failed to reset watch UI style")?;
            }
        }
        // Wipe rows left over from a previously taller frame.
        if shrank && !full {
            queue!(
                out,
                MoveTo(0, lines.len() as u16),
                Clear(ClearType::FromCursorDown)
            )
            .context("failed to clear stale watch UI rows")?;
        }
        queue!(out, EndSynchronizedUpdate).context("failed to end watch UI frame")?;
        out.flush().context("failed to flush watch UI frame")?;
        self.previous_lines = lines.into_iter().map(Cow::into_owned).collect();
        self.needs_full_redraw = false;
        Ok(())
    }
}

fn initial_selected_index(snapshot: &PsSnapshot, initial_service: Option<&str>) -> Result<usize> {
    match initial_service {
        Some(service_name) => snapshot
            .services
            .iter()
            .position(|service| service.service_name == service_name)
            .with_context(|| {
                let candidates = snapshot
                    .services
                    .iter()
                    .map(|service| service.service_name.as_str())
                    .collect::<Vec<_>>();
                crate::suggest::unknown_name_in(
                    "service",
                    service_name,
                    &format!("tracked job {}", snapshot.record.job_id),
                    &candidates,
                )
            }),
        // Without `--service`, open on the service that most needs a look: the
        // first failing one, then the first with a failing readiness probe,
        // so its log is what the logs pane shows first.
        None => Ok(snapshot
            .services
            .iter()
            .enumerate()
            .min_by_key(|(index, service)| (service_triage_rank(service), *index))
            .map_or(0, |(index, _)| index)),
    }
}

fn clamp_selected_index_raw(services: &[&PsServiceRow], selected_index: usize) -> usize {
    if services.is_empty() {
        0
    } else {
        selected_index.min(services.len() - 1)
    }
}

fn filtered_services<'a>(
    services: &'a [PsServiceRow],
    filter: Option<&str>,
) -> Vec<&'a PsServiceRow> {
    match filter {
        Some(pattern) if !pattern.is_empty() => services
            .iter()
            .filter(|s| s.service_name.contains(pattern))
            .collect(),
        _ => services.iter().collect(),
    }
}

/// Builds the full-body detail panel for one service: everything the compact
/// table cannot show. Lines are fit to `width`; at most `height` rows return.
/// Full-screen detail of one service. `waiting` lists the dependencies it
/// still waits for ([`waiting_for`]): such a service reads `WAIT`, as its row
/// does.
fn render_service_detail(
    service: &PsServiceRow,
    waiting: &[&str],
    queued: bool,
    style: &StyleContext,
    width: usize,
    height: usize,
) -> Vec<String> {
    let yes_no = |value: Option<bool>| value.map(yes_no_short).unwrap_or("-").to_string();
    let text = |value: &Option<String>| {
        value
            .as_deref()
            .map(|raw| sanitize_plain_text(raw).into_owned())
            .unwrap_or_else(|| "-".to_string())
    };
    let num = |value: Option<i64>| {
        value
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".to_string())
    };

    let mut rows: Vec<String> = Vec::new();
    rows.push(style.heading(&format!(
        "[ {} ]  {}",
        sanitize_plain_text(&service.service_name),
        if waiting.is_empty() {
            service_state_label(service, queued)
        } else {
            "WAIT"
        }
    )));
    rows.push(format!("step        {}", text(&service.step_name)));
    rows.push(format!(
        "pid         {}    ready {}",
        num(service.launcher_pid.map(i64::from)),
        readiness_label(service)
    ));
    if waiting.is_empty() {
        rows.push(format!("status      {}", text(&service.status)));
    } else {
        let waiting_list = waiting
            .iter()
            .map(|dep| sanitize_plain_text(dep))
            .collect::<Vec<_>>()
            .join(", ");
        rows.push(format!("status      waiting for {waiting_list}"));
    }
    rows.push(format!(
        "exit        {}    completed {}",
        num(service.last_exit_code.map(i64::from)),
        yes_no(service.completed_successfully)
    ));
    rows.push(format!(
        "placement   {}   nodes {}   ntasks {} ({}/node)",
        text(&service.placement_mode),
        num(service.nodes.map(i64::from)),
        num(service.ntasks.map(i64::from)),
        num(service.ntasks_per_node.map(i64::from))
    ));
    rows.push(format!("nodelist    {}", text(&service.nodelist)));
    rows.push(format!(
        "policy      {}   ready-cfg {}",
        text(&service.failure_policy_mode),
        yes_no(service.readiness_configured)
    ));
    rows.push(format!(
        "restarts    {}/{}   window {}s ({} max, {} failed)",
        num(service.restart_count.map(i64::from)),
        num(service.max_restarts.map(i64::from)),
        num(service.window_seconds.map(|v| v as i64)),
        num(service.max_restarts_in_window.map(i64::from)),
        num(service.restart_failures_in_window.map(i64::from))
    ));
    if let Some(duration) = service.duration_seconds {
        rows.push(format!("duration    {}", format_duration_human(duration)));
    }
    if let Some(assertions) = &service.assertions {
        let summary = if !assertions.failures.is_empty() {
            let joined = assertions
                .failures
                .iter()
                .map(|failure| sanitize_plain_text(failure))
                .collect::<Vec<_>>()
                .join("; ");
            format!("{} failed: {joined}", assertions.failures.len())
        } else {
            assertions
                .status
                .as_deref()
                .map(|status| sanitize_plain_text(status).into_owned())
                .unwrap_or_else(|| {
                    if assertions.configured {
                        "configured".to_string()
                    } else {
                        "-".to_string()
                    }
                })
        };
        rows.push(format!("assertions  {summary}"));
    }
    rows.push(format!(
        "log         {}",
        sanitize_plain_text(&service.path.display().to_string())
    ));
    rows.push(String::new());
    rows.push(style.muted("Esc/Enter back   j/k change service   L open log in pager"));

    rows.into_iter()
        .take(height)
        .map(|line| fit_line(&line, width))
        .collect()
}

fn terminal_size() -> (usize, usize) {
    #[cfg(test)]
    if let Some(size) = tests::watch_test_terminal_size() {
        return size;
    }
    if let Ok((cols, rows)) = terminal::size() {
        return (usize::from(cols), usize::from(rows));
    }
    let columns = std::env::var("COLUMNS").ok();
    let rows = std::env::var("LINES").ok();
    fallback_terminal_size(columns.as_deref(), rows.as_deref())
}

fn fallback_terminal_size(columns: Option<&str>, rows: Option<&str>) -> (usize, usize) {
    (
        parse_terminal_env_size(columns, DEFAULT_WIDTH),
        parse_terminal_env_size(rows, DEFAULT_HEIGHT),
    )
}

fn parse_terminal_env_size(value: Option<&str>, default: usize) -> usize {
    value
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(default)
}

fn yes_no_short(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

/// Returns the byte length of a strict SGR color sequence
/// (`ESC [ <digits;:>* m`) starting at `start`, or `None` for any other escape.
fn sgr_escape_len(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start) != Some(&b'\x1b') || bytes.get(start + 1) != Some(&b'[') {
        return None;
    }
    let mut index = start + 2;
    while let Some(&byte) = bytes.get(index) {
        if byte == b'm' {
            return Some(index - start + 1);
        }
        if !(byte.is_ascii_digit() || byte == b';' || byte == b':') {
            return None;
        }
        index += 1;
    }
    None
}

/// Defense-in-depth sanitizer for one rendered terminal row: keeps only strict
/// SGR color escapes, strips all other escape forms (OSC, DCS, APC, cursor
/// moves, bare `ESC`), replaces `\r`/`\n`/`\t` with spaces, and drops remaining
/// control and Unicode `Bidi_Control` characters.
fn sanitize_rendered_row(line: &str) -> Cow<'_, str> {
    let bytes = line.as_bytes();
    let needs_scrub = bytes
        .iter()
        .enumerate()
        .any(|(idx, &byte)| byte == b'\x1b' && sgr_escape_len(bytes, idx).is_none())
        || line
            .chars()
            .any(|ch| (ch != '\x1b' && ch.is_control()) || is_bidi_control(ch));
    if !needs_scrub {
        return Cow::Borrowed(line);
    }
    let mut out = String::with_capacity(line.len());
    let mut index = 0;
    while index < line.len() {
        if let Some(len) = sgr_escape_len(bytes, index) {
            out.push_str(&line[index..index + len]);
            index += len;
            continue;
        }
        if let Some(len) = ansi_escape_len(bytes, index) {
            index += len;
            continue;
        }
        if bytes[index] == b'\x1b' {
            index += 1;
            continue;
        }
        let ch = line[index..].chars().next().expect("valid utf-8 boundary");
        index += ch.len_utf8();
        match ch {
            '\r' | '\n' | '\t' => out.push(' '),
            ch if ch.is_control() || is_bidi_control(ch) => {}
            ch => out.push(ch),
        }
    }
    Cow::Owned(out)
}

fn ansi_escape_len(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start) != Some(&b'\x1b') {
        return None;
    }
    match bytes.get(start + 1).copied() {
        Some(b'[') => {
            let mut index = start + 2;
            while let Some(&byte) = bytes.get(index) {
                if (0x40..=0x7e).contains(&byte) {
                    return Some(index - start + 1);
                }
                index += 1;
            }
            Some(bytes.len() - start)
        }
        Some(b']' | b'P' | b'X' | b'^' | b'_') => {
            let mut index = start + 2;
            while let Some(&byte) = bytes.get(index) {
                if byte == 0x07 {
                    return Some(index - start + 1);
                }
                if byte == b'\x1b' && bytes.get(index + 1) == Some(&b'\\') {
                    return Some(index - start + 2);
                }
                // UTF-8 C1 ST (U+009C = 0xC2 0x9C).
                if byte == 0xC2 && bytes.get(index + 1) == Some(&0x9C) {
                    return Some(index - start + 2);
                }
                index += 1;
            }
            Some(bytes.len() - start)
        }
        Some(0x20..=0x2f) => {
            let mut index = start + 2;
            while bytes
                .get(index)
                .is_some_and(|byte| (0x20..=0x2f).contains(byte))
            {
                index += 1;
            }
            if bytes
                .get(index)
                .is_some_and(|byte| (0x30..=0x7e).contains(byte))
            {
                index += 1;
            }
            Some(index - start)
        }
        Some(0x30..=0x7e) => Some(2),
        _ => None,
    }
}

fn visible_width(value: &str) -> usize {
    let bytes = value.as_bytes();
    let mut width = 0;
    let mut index = 0;
    while index < value.len() {
        if let Some(len) = ansi_escape_len(bytes, index) {
            index += len;
            continue;
        }
        let run_end = value[index..]
            .find('\x1b')
            .map_or(value.len(), |offset| index + offset);
        if run_end == index {
            // Preserve forward progress for an escape form outside the CSI/OSC
            // sequences recognized above. ESC itself occupies no terminal cell.
            index += 1;
            continue;
        }
        width += UnicodeWidthStr::width(&value[index..run_end]);
        index = run_end;
    }
    width
}

fn truncate_cell(value: &str, width: usize) -> String {
    if width == 0 {
        return String::new();
    }

    let bytes = value.as_bytes();
    let mut out = String::new();
    let mut index = 0;
    let mut visible: usize = 0;
    let mut copied_ansi = false;
    let mut truncated = false;
    while index < value.len() {
        if let Some(len) = sgr_escape_len(bytes, index) {
            out.push_str(&value[index..index + len]);
            copied_ansi = true;
            index += len;
            continue;
        }
        if let Some(len) = ansi_escape_len(bytes, index) {
            // Drop non-SGR escapes (OSC, DCS, cursor moves, etc.) rather than
            // copying them through to the terminal.
            index += len;
            continue;
        }
        if bytes[index] == b'\x1b' {
            // Drop bare ESC rather than emitting it raw.
            index += 1;
            continue;
        }
        let run_end = value[index..]
            .find('\x1b')
            .map_or(value.len(), |offset| index + offset);
        for grapheme in value[index..run_end].graphemes(true) {
            if grapheme == "\r" || grapheme == "\n" || grapheme == "\r\n" || grapheme == "\t" {
                if visible.saturating_add(1) > width {
                    truncated = true;
                    break;
                }
                out.push(' ');
                visible = visible.saturating_add(1);
                index += grapheme.len();
                continue;
            }
            if grapheme
                .chars()
                .all(|ch| ch.is_control() || is_bidi_control(ch))
            {
                index += grapheme.len();
                continue;
            }
            let clean: Cow<'_, str> = if grapheme
                .chars()
                .any(|ch| ch.is_control() || is_bidi_control(ch))
            {
                Cow::Owned(
                    grapheme
                        .chars()
                        .filter(|ch| !ch.is_control() && !is_bidi_control(*ch))
                        .collect(),
                )
            } else {
                Cow::Borrowed(grapheme)
            };
            let grapheme_width = UnicodeWidthStr::width(clean.as_ref());
            if grapheme_width > 0 && visible.saturating_add(grapheme_width) > width {
                truncated = true;
                break;
            }
            out.push_str(&clean);
            visible = visible.saturating_add(grapheme_width);
            index += grapheme.len();
        }
        if truncated {
            break;
        }
        index = run_end;
    }
    if index < value.len() {
        truncated = true;
    }
    if truncated && copied_ansi {
        out.push_str(ANSI_RESET_ALL);
    }
    out
}

fn fit_line(value: &str, width: usize) -> String {
    pad_line(&truncate_cell(value, width), width)
}

fn pad_line(value: &str, width: usize) -> String {
    let fitted = truncate_cell(value, width);
    let padding = width.saturating_sub(visible_width(&fitted));
    format!("{fitted}{}", " ".repeat(padding))
}

#[cfg(test)]
mod tests;
