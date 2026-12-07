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

use crate::shell_quote::quote_if_needed_for_display;
use crate::term::StyleContext;

use std::borrow::Cow;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, BufWriter, IsTerminal, Read, Seek, SeekFrom, Write};
use std::panic::PanicHookInfo;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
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
use hpc_compose::cli::HoldOnExit;
use hpc_compose::job::{
    GpuNodeSummary, JobState, PsServiceRow, PsSnapshot, QueueDiagnostics, SchedulerOptions,
    SchedulerSource, SchedulerStatus, StatsOptions, StatsSnapshot, SubmissionBackend,
    SubmissionRecord, WalltimeProgress, WatchOutcome, build_ps_snapshot,
    build_ps_snapshot_with_status, build_stats_snapshot_with_status, collector_coverage_summaries,
    format_walltime_duration, parse_scheduler_timestamp,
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
const LEFT_PANE_MAX_WIDTH: usize = 48;
/// Below this height the header and footer collapse to one row each.
const FULL_CHROME_MIN_HEIGHT: usize = 12;
const MIN_USABLE_WIDTH: usize = 20;
// Seven rows are the smallest compact view that can show a title, scheduler
// state, service context, log context, and a persistent recovery footer. Below
// that, a dedicated resize/quit view is more honest than partially rendering an
// interaction whose controls or selected content may be invisible.
const MIN_USABLE_HEIGHT: usize = 7;
const STATE_COLUMN_WIDTH: usize = 6;
const NODE_COLUMN_WIDTH: usize = 8;
const UP_COLUMN_WIDTH: usize = 5;
const RESTART_COLUMN_WIDTH: usize = 5;
const EXIT_COLUMN_WIDTH: usize = 3;
const EXIT_LOG_TAIL_LINES: usize = 20;
const MOUSE_SCROLL_ROWS: usize = 3;
const FALLBACK_PAGE_ROWS: usize = 10;
const MAX_GPU_NODE_LINES: usize = 8;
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
        }
    }

    /// Resolves prefs from a full [`ResolvedContext`](hpc_compose::context::ResolvedContext),
    /// threading its configured `sstat` binary override into the background metrics probe.
    pub(crate) fn from_context(context: &hpc_compose::context::ResolvedContext) -> Self {
        let mut prefs = Self::resolve(&context.watch);
        prefs.sstat_bin = context.binaries.sstat.value.clone();
        prefs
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InputMode {
    Normal,
    /// Typing a service-name filter.
    Search,
    /// Typing a query to find within log content.
    LogSearch,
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

/// Armed while a `TerminalGuard` holds the terminal in raw / alternate-screen
/// mode. The panic hook and `Drop` each try to claim the restore with
/// `swap(false)`; the first to win performs it, so the terminal is restored
/// exactly once. Signal handlers do not touch terminal APIs: they only publish
/// the signal for the normal UI loop to observe, after which `Drop` restores the
/// terminal and re-raises the signal.
static TERMINAL_RESTORE_ARMED: AtomicBool = AtomicBool::new(false);

/// First externally delivered terminal signal awaiting normal-flow handling.
/// Zero means none. A word-sized atomic is safe to update from the signal
/// handler and avoids terminal IO, allocation, and locking in signal context.
static PENDING_TERMINAL_SIGNAL: AtomicUsize = AtomicUsize::new(0);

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
        if self.entered_terminal {
            signal_restore::reraise_pending();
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

/// SIGINT/SIGTERM/SIGHUP handling that requests a normal-flow terminal exit.
///
/// The async handler only records the first signal. The UI loop notices it on
/// its next bounded input tick and returns, `TerminalGuard::drop` performs all
/// terminal IO in normal Rust flow, and only then is the signal re-raised with
/// its default disposition so process-status semantics remain intact.
#[cfg(all(unix, not(test)))]
mod signal_restore {
    use super::{Ordering, PENDING_TERMINAL_SIGNAL};
    use std::sync::atomic::AtomicUsize;

    // Previous dispositions, restored when the guard drops so normal exit does
    // not leave our handler installed for the next command.
    static PREV_SIGINT: AtomicUsize = AtomicUsize::new(0);
    static PREV_SIGTERM: AtomicUsize = AtomicUsize::new(0);
    static PREV_SIGHUP: AtomicUsize = AtomicUsize::new(0);

    extern "C" fn handle_terminal_signal(signum: libc::c_int) {
        let _ = PENDING_TERMINAL_SIGNAL.compare_exchange(
            0,
            signum as usize,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
    }

    pub(super) fn install() {
        PENDING_TERMINAL_SIGNAL.store(0, Ordering::SeqCst);
        let handler = handle_terminal_signal as *const () as usize;
        unsafe {
            PREV_SIGINT.store(libc::signal(libc::SIGINT, handler), Ordering::SeqCst);
            PREV_SIGTERM.store(libc::signal(libc::SIGTERM, handler), Ordering::SeqCst);
            PREV_SIGHUP.store(libc::signal(libc::SIGHUP, handler), Ordering::SeqCst);
        }
    }

    pub(super) fn remove() {
        unsafe {
            libc::signal(libc::SIGINT, PREV_SIGINT.load(Ordering::SeqCst));
            libc::signal(libc::SIGTERM, PREV_SIGTERM.load(Ordering::SeqCst));
            libc::signal(libc::SIGHUP, PREV_SIGHUP.load(Ordering::SeqCst));
        }
    }

    /// Forgets a SIGINT delivered while a foreground child (the pager) owned
    /// the terminal: Ctrl-C there is aimed at the child, not at the watch UI.
    pub(super) fn clear_pending_interrupt() {
        let _ = PENDING_TERMINAL_SIGNAL.compare_exchange(
            libc::SIGINT as usize,
            0,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
    }

    pub(super) fn reraise_pending() {
        let signum = PENDING_TERMINAL_SIGNAL.swap(0, Ordering::SeqCst) as libc::c_int;
        if signum == 0 {
            return;
        }
        unsafe {
            libc::signal(signum, libc::SIG_DFL);
            libc::raise(signum);
        }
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
    pub(super) fn reraise_pending() {}
}

fn terminal_signal_pending() -> bool {
    PENDING_TERMINAL_SIGNAL.load(Ordering::SeqCst) != 0
}

#[cfg(not(test))]
fn restore_previous_panic_hook(previous_hook: SharedPanicHook) {
    if let Ok(mut guard) = previous_hook.lock()
        && let Some(previous_hook) = guard.take()
    {
        std::panic::set_hook(previous_hook);
    }
}

#[cfg(test)]
fn restore_previous_panic_hook(_previous_hook: SharedPanicHook) {}

fn restore_terminal_best_effort() {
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
    if let Err(err) = terminal::disable_raw_mode() {
        crate::diagnostics::warn(format!("failed to disable raw terminal mode: {err}"));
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
fn hand_terminal_to_pager(
    leave: impl FnOnce() -> Result<()>,
    run_pager: impl FnOnce() -> PagerOutcome,
    enable_raw: impl FnOnce() -> Result<()>,
    enter_screen: impl FnOnce() -> Result<()>,
) -> Result<PagerOutcome> {
    leave()?;
    let outcome = run_pager();
    let raw = enable_raw();
    let screen = enter_screen();
    raw.and(screen)?;
    Ok(outcome)
}

/// Shows `path` in the user's pager (`$PAGER`, default `less -R +G`) with the
/// watch UI suspended. See [`hand_terminal_to_pager`] for error handling.
#[cfg(not(test))]
fn open_log_in_pager(path: &Path, mouse: bool) -> Result<PagerOutcome> {
    let (program, args) = pager_command(std::env::var("PAGER").ok().as_deref());
    hand_terminal_to_pager(
        || {
            execute!(
                io::stdout(),
                DisableMouseCapture,
                crossterm::cursor::Show,
                crossterm::terminal::LeaveAlternateScreen
            )
            .context("failed to leave the watch UI for the pager")?;
            terminal::disable_raw_mode().context("failed to disable raw mode for the pager")
        },
        || {
            let status = std::process::Command::new(&program)
                .args(&args)
                .arg(path)
                .status();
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

/// Sanitizes one carriage-return segment (see [`sanitize_log_line`]).
fn sanitize_log_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len().min(MAX_LOG_LINE_CHARS + 16));
    let mut visible = 0usize;
    let mut chars = segment.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            consume_escape(&mut chars, &mut out);
            continue;
        }
        if ch != '\t' && ch.is_control() {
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

/// Consumes one escape sequence after `ESC`, appending it to `out` only when
/// it is a plain SGR color sequence.
fn consume_escape(chars: &mut std::iter::Peekable<std::str::Chars<'_>>, out: &mut String) {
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
            if is_sgr {
                out.push_str("\x1b[");
                out.push_str(&params);
                out.push('m');
            }
        }
        // OSC: terminated by BEL or ST (ESC \).
        Some(']') => {
            chars.next();
            while let Some(ch) = chars.next() {
                if ch == '\u{7}' {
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
        // DCS, SOS, PM, APC: string controls terminated by ST.
        Some('P' | 'X' | '^' | '_') => {
            chars.next();
            while let Some(ch) = chars.next() {
                if ch == '\u{7}' {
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
    format!(
        "{} {line}",
        pad_line(&style.service_log_prefix(service), width + 2)
    )
}

// ---------------------------------------------------------------------------
// Telemetry
// ---------------------------------------------------------------------------

/// Structured telemetry shown in the header gauges and per-node GPU bars.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct WatchTelemetry {
    pub(crate) gpu_nodes: Vec<GpuNodeSummary>,
    pub(crate) cpu_util_pct: Option<f64>,
    /// Largest per-step peak resident memory reported by Slurm, in bytes.
    pub(crate) max_rss_bytes: Option<u64>,
    /// Age of the newest sampler row, when the sampler reports a timestamp.
    pub(crate) sample_age_seconds: Option<u64>,
    /// Plain-text telemetry warnings (coverage gaps, watchdog findings).
    pub(crate) warnings: Vec<String>,
}

impl WatchTelemetry {
    fn is_empty(&self) -> bool {
        self.gpu_nodes.is_empty()
            && self.cpu_util_pct.is_none()
            && self.max_rss_bytes.is_none()
            && self.warnings.is_empty()
    }
}

/// Extracts the watch telemetry from a stats snapshot, or `None` when it
/// carries nothing worth showing.
fn watch_telemetry_from_stats(snapshot: &StatsSnapshot, now: u64) -> Option<WatchTelemetry> {
    let mut telemetry = WatchTelemetry::default();
    if let Some(sampler) = &snapshot.sampler {
        let coverage = collector_coverage_summaries(&sampler.collectors, 1);
        for warning in telemetry_coverage_warnings(&coverage) {
            push_unique(&mut telemetry.warnings, warning);
        }
        if let Some(gpu) = &sampler.gpu {
            telemetry.gpu_nodes = gpu.nodes.clone();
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
        telemetry.sample_age_seconds = sampled_at
            .and_then(parse_scheduler_timestamp)
            .map(|sampled| now.saturating_sub(sampled));
    }
    if let Some(watchdog) = &snapshot.watchdog {
        for warning in telemetry_coverage_warnings(&watchdog.telemetry_coverage) {
            push_unique(&mut telemetry.warnings, warning);
        }
        if let Some(message) = watchdog.warning_message() {
            push_unique(&mut telemetry.warnings, format!("watchdog: {message}"));
        }
    }
    telemetry.max_rss_bytes = snapshot
        .steps
        .iter()
        .filter_map(|step| parse_slurm_memory(&step.max_rss))
        .max();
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
            let telemetry = stats.ok().and_then(|stats| {
                watch_telemetry_from_stats(&stats, crate::time_util::unix_timestamp_now())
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
        LivenessBadge { label, state }
    }
}

/// Header badge describing how fresh the scheduler data is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LivenessBadge {
    pub(crate) label: &'static str,
    pub(crate) state: LivenessState,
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
    let guard = TerminalGuard::enter(prefs.mouse)?;
    let mut events = TerminalEventSource;
    let result = run_watch_ui_loop(
        record,
        options,
        WatchLoopConfig {
            initial_snapshot,
            initial_service,
            lines,
            hold_on_exit,
            prefs,
            style: StyleContext::stdout(),
        },
        &mut events,
    );
    drop(guard);
    let result = result?;
    print_exit_log_tail(result.exit_tail.as_ref(), &StyleContext::stdout());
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
    if !crate::interrupt::is_interrupted() {
        return None;
    }
    let status = status.clone();
    Some(if !status.terminal {
        WatchOutcome::Interrupted(status)
    } else if status.failed {
        WatchOutcome::Failed(status)
    } else {
        WatchOutcome::Completed(status)
    })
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
    let mut out = vec![style.heading(&format!("Last log lines ({}):", tail.service))];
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
    focus: PaneFocus,
    zoomed: bool,
    mouse_enabled: bool,
    follow_logs: bool,
    log_scroll: usize,
    log_cursor: Option<usize>,
    notice: Option<String>,
}

struct WatchLoopConfig<'a> {
    initial_snapshot: PsSnapshot,
    initial_service: Option<&'a str>,
    lines: usize,
    hold_on_exit: HoldOnExit,
    prefs: WatchPrefs,
    style: StyleContext,
}

/// Side effects a key press asks the loop to perform with terminal access.
#[derive(Debug, Clone, PartialEq, Eq)]
enum InputEffect {
    None,
    Exit(WatchOutcome),
    Redraw,
    OpenPager(PathBuf),
    SetMouse(bool),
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
    style: StyleContext,
    snapshot: PsSnapshot,
    selected_index: usize,
    filter: Option<String>,
    sort_mode: ServiceSort,
    selected_log: ServiceLog,
    all_logs: Option<AllLogs>,
    log_view_mode: LogViewMode,
    telemetry: Option<WatchTelemetry>,
    liveness: SourceLiveness,
    status_error: Option<String>,
    log_error: Option<String>,
    show_help: bool,
    show_detail: bool,
    input_mode: InputMode,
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
}

impl<'r> WatchSession<'r> {
    fn new(
        record: &'r SubmissionRecord,
        config: WatchLoopConfig<'_>,
        refresh_flag: Arc<AtomicBool>,
    ) -> Result<Self> {
        let WatchLoopConfig {
            initial_snapshot: snapshot,
            initial_service,
            lines,
            hold_on_exit,
            prefs,
            style,
        } = config;
        let sort_mode = prefs.sort;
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
        if record.backend == SubmissionBackend::Local
            || snapshot.scheduler.source != SchedulerSource::LocalOnly
        {
            liveness.last_ok = Some(Instant::now());
        } else if let Some(error) = probe_failure(&snapshot.scheduler) {
            liveness.last_error = Some(error);
        }
        Ok(Self {
            record,
            seed_lines: lines,
            hold_on_exit,
            quit_action: prefs.quit_action,
            style,
            snapshot,
            selected_index,
            filter: None,
            sort_mode,
            selected_log,
            all_logs: None,
            log_view_mode: LogViewMode::Selected,
            telemetry: None,
            liveness,
            status_error: None,
            log_error: None,
            show_help: false,
            show_detail: false,
            input_mode: InputMode::Normal,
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
        })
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

    fn apply_snapshot(&mut self, snapshot: PsSnapshot) {
        let name = self.selected_name();
        self.snapshot = snapshot;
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
            let telemetry = telemetry.map(|boxed| *boxed);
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
            self.terminal_outcome = Some(outcome);
            None
        } else {
            Some(outcome)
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
                show_help: self.show_help,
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
                if self.input_mode != InputMode::Normal {
                    self.handle_search_key(key);
                }
                InputEffect::None
            }
            // While typing, only Ctrl-C (quit), Ctrl-L (redraw), and the mouse
            // wheel act; everything else is query text or ignored.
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
                self.show_help = false;
                self.show_detail = !self.show_detail;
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
                let mode = if self.focus == PaneFocus::Logs && !self.show_detail {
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
            WatchKey::Refresh => {
                self.refresh_flag.store(true, Ordering::SeqCst);
                self.set_notice("refreshing scheduler state now");
            }
            WatchKey::Yank => {
                self.show_help = false;
                let notice = match self.selected_name() {
                    None => "yank: no service selected".to_string(),
                    Some(service) => {
                        let command =
                            command_hint_for_key(WatchKey::LogsHint, self.record, Some(&service));
                        match copy_to_clipboard(&command) {
                            Ok(()) => format!("copied logs command for {service}"),
                            Err(err) => format!("yank failed: {err}"),
                        }
                    }
                };
                self.set_notice(notice);
            }
            WatchKey::DebugHint | WatchKey::LogsHint | WatchKey::StatsHint => {
                self.show_help = false;
                let service = self.selected_name();
                let command = command_hint_for_key(key, self.record, service.as_deref());
                let notice = match copy_to_clipboard(&command) {
                    Ok(()) => format!("copied: {command}"),
                    Err(err) => format!("{command}  (copy failed: {err})"),
                };
                self.set_notice(notice);
                self.command_hint = Some(command);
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
                if self.focus == PaneFocus::Logs && !self.show_detail {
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
        let notice = match self.selected_name() {
            None => "restart: no service selected".to_string(),
            Some(_) if !restart_supported(self.record) => {
                "restart: only supported for local supervised jobs".to_string()
            }
            Some(service) => match request_service_restart(self.record, &service) {
                Ok(_) => format!("restart requested: {service}"),
                Err(err) => format!("restart failed: {err}"),
            },
        };
        self.set_notice(notice);
    }

    fn begin_search(&mut self, mode: InputMode) {
        self.show_help = false;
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
                        InputMode::Normal => {}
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
            InputMode::Normal => {}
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
                focus: self.focus,
                zoomed: self.zoomed,
                mouse_enabled: self.mouse_enabled,
                follow_logs: self.follow_logs,
                log_scroll: self.log_scroll,
                log_cursor: self.log_cursor,
                notice: self.notice,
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

fn run_watch_ui_loop(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    config: WatchLoopConfig<'_>,
    events: &mut dyn WatchEventSource,
) -> Result<WatchLoopResult> {
    let refresh_flag = Arc::new(AtomicBool::new(false));
    let cadence = RefreshCadence::from_prefs(&config.prefs);
    let metrics_refresh = config.prefs.metrics_refresh;
    let stats_options = StatsOptions {
        scheduler: options.clone(),
        sstat_bin: config.prefs.sstat_bin.clone(),
        accounting: false,
        summary: false,
    };
    let initial_scheduler = config.initial_snapshot.scheduler.clone();
    let initial_queue = config.initial_snapshot.queue_diagnostics.clone();
    let mut session = WatchSession::new(record, config, Arc::clone(&refresh_flag))?;

    // Probes run on a background worker so the UI thread never blocks on a
    // scheduler command. `worker_rx` is declared before `_worker` so the
    // guard's drop (which joins/detaches the thread) runs first.
    let (worker_tx, worker_rx) = mpsc::channel::<WatchWorkerMsg>();
    let worker_shutdown = Arc::new(AtomicBool::new(false));
    let worker_paused = Arc::new(AtomicBool::new(false));
    let _worker = WatchWorker {
        shutdown: Arc::clone(&worker_shutdown),
        handle: Some({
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
        }),
    };

    let mut renderer = FrameRenderer::new();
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
        if terminal_signal_pending() {
            bail!("watch UI interrupted by external signal");
        }
        let drained = drain_worker_messages(worker_rx.try_iter());
        dirty |= session.apply_worker(drained, Instant::now());
        if last_tail.elapsed() >= LOG_TAIL_INTERVAL {
            last_tail = Instant::now();
            dirty |= session.tail_logs();
        }
        let now = crate::time_util::unix_timestamp_now();
        if now != last_now {
            last_now = now;
            dirty = true;
        }
        let walltime = walltime_progress(
            &session.snapshot.record,
            &session.snapshot.scheduler,
            session.snapshot.queue_diagnostics.as_ref(),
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
            }
        }
    };
    Ok(session.into_result(outcome))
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

fn read_watch_event(timeout: Duration, mode: InputMode) -> Result<Option<WatchInput>> {
    if !event::poll(timeout).context("failed to poll watch UI input")? {
        return Ok(None);
    }
    match event::read().context("failed to read watch UI input")? {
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
        KeyCode::Char(' ') => WatchKey::TogglePause,
        KeyCode::Char('a') => WatchKey::ToggleAllLogs,
        KeyCode::Char('d') => WatchKey::DebugHint,
        KeyCode::Char('l') => WatchKey::LogsHint,
        KeyCode::Char('L') => WatchKey::OpenPager,
        KeyCode::Char('s') => WatchKey::StatsHint,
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
    pub(crate) show_help: bool,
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
}

/// Borrowed render input; the loop builds one per frame without cloning logs.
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
    show_help: bool,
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
            show_help: model.show_help,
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
    times: &'static str,
    cursor: &'static str,
    ellipsis: &'static str,
    caret: &'static str,
    box_tl: &'static str,
    box_tr: &'static str,
    box_bl: &'static str,
    box_br: &'static str,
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
                times: "\u{00d7}",
                cursor: "\u{25b6}",
                ellipsis: "\u{2026}",
                caret: "\u{258f}",
                box_tl: "\u{250c}",
                box_tr: "\u{2510}",
                box_bl: "\u{2514}",
                box_br: "\u{2518}",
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
                times: "x",
                cursor: ">",
                ellipsis: "...",
                caret: "_",
                box_tl: "+",
                box_tr: "+",
                box_bl: "+",
                box_br: "+",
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

fn render_watch_frame_model(m: &WatchFrameModel<'_>, width: usize, height: usize) -> RenderedFrame {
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

    let mut rows = vec![fit_line(&header_title_row(m, &g, width), width)];
    if full_chrome {
        rows.push(fit_line(&header_gauge_row(m, &g), width));
        rows.push(fit_line(&header_banner_row(m, &g), width));
        rows.push(hairline(width, &g, &m.style));
    } else if height >= 9 {
        rows.push(fit_line(&header_banner_row(m, &g), width));
    }
    let footer = footer_rows(m, &g, width, full_chrome);
    let body_height = height.saturating_sub(rows.len() + footer.len());

    let (mut body, log_view) = match selected.filter(|_| m.show_detail) {
        Some(service) => {
            let detail = render_service_detail(service, &m.style, width, body_height);
            (detail, LogViewport::default())
        }
        None => render_body(m, &effective, selected, &g, width, body_height),
    };
    body.resize_with(body_height, || pad_line("", width));
    if m.show_help {
        body = overlay_help(body, m, &g, width);
    }
    rows.extend(body);
    rows.extend(footer);
    RenderedFrame {
        text: rows.join("\n"),
        log_view,
    }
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
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| path.display().to_string());
    match path
        .parent()
        .and_then(Path::file_name)
        .map(|name| name.to_string_lossy().into_owned())
    {
        Some(parent) if !parent.is_empty() => format!("{parent}/{file}"),
        _ => file,
    }
}

/// Seconds the job has been running (or waiting), when meaningful.
fn job_elapsed_seconds(m: &WatchFrameModel<'_>) -> Option<u64> {
    if m.snapshot.scheduler.terminal {
        return None;
    }
    if let Some(progress) = m.walltime_progress {
        return Some(progress.elapsed_seconds);
    }
    let started = m
        .snapshot
        .queue_diagnostics
        .as_ref()
        .and_then(|queue| queue.start_time.as_deref())
        .and_then(parse_scheduler_timestamp)
        .filter(|_| JobState::parse(&m.snapshot.scheduler.state) == JobState::Running)
        .unwrap_or(m.snapshot.record.submitted_at);
    (started > 0 && m.now >= started).then(|| m.now - started)
}

fn header_title_row(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> String {
    let style = &m.style;
    let sep = style.muted(g.vbar);
    let state = &m.snapshot.scheduler.state;
    let chip = match job_elapsed_seconds(m) {
        Some(seconds) => format!("[{state} {}]", format_walltime_duration(seconds)),
        None => format!("[{state}]"),
    };
    let left = format!(
        "{} {sep} {} {sep} job {} {sep} {}",
        style.heading("hpc-compose"),
        compose_file_label(&m.snapshot.record.compose_file),
        m.snapshot.record.job_id,
        style.scheduler_state(&chip),
    );
    let right = m
        .liveness
        .map(|badge| render_liveness_badge(badge, g, style))
        .unwrap_or_default();
    compose_left_right(&left, &right, width)
}

fn render_liveness_badge(badge: &LivenessBadge, g: &Glyphs, style: &StyleContext) -> String {
    match &badge.state {
        LivenessState::Ok { age_seconds } => {
            style.success(&format!("{} {} {age_seconds}s", badge.label, g.ok))
        }
        LivenessState::Busy { seconds } => {
            style.warning(&format!("{} {} {seconds}s", badge.label, g.busy))
        }
        LivenessState::Failed { reason } => {
            style.danger(&format!("{} {} {reason}", badge.label, g.fail))
        }
        LivenessState::Waiting => style.muted(&format!("{} {}", badge.label, g.busy)),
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

fn header_gauge_row(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let style = &m.style;
    let mut segments = Vec::new();
    match m.walltime_progress {
        Some(progress) => {
            let percent = walltime_progress_percent(progress);
            segments.push(format!(
                "WALL {} {percent}% {} {} left",
                gauge_tone(style, percent, &gauge_bar(percent, 8, g)),
                g.dot,
                format_walltime_duration(progress.remaining_seconds)
            ));
        }
        None => {
            let label = match &m.snapshot.record.requested_walltime {
                None => "WALL no limit".to_string(),
                Some(requested) if job_is_queued(&m.snapshot.scheduler) => {
                    format!("WALL {} requested", requested.original)
                }
                Some(requested) => format!("WALL {}", requested.original),
            };
            segments.push(style.muted(&label));
        }
    }
    if let Some(telemetry) = m.telemetry {
        if !telemetry.gpu_nodes.is_empty() {
            let fleet = aggregate_gpu_nodes(&telemetry.gpu_nodes);
            let util = fleet.avg_utilization_gpu.map(|value| value.round() as u64);
            let mut gpu = format!("GPU {}{}", fleet.gpu_count, g.times);
            if let Some(util) = util {
                gpu.push_str(&format!(" {} {util}%", style.info(&gauge_bar(util, 8, g))));
            }
            if let (Some(used), Some(total)) = (fleet.memory_used_mib, fleet.memory_total_mib) {
                let percent = (used * 100).checked_div(total).unwrap_or(0);
                gpu.push_str(&format!(
                    " {} {}",
                    g.dot,
                    gauge_tone(
                        style,
                        percent,
                        &format!("{}/{} GiB", mib_to_gib(used), mib_to_gib(total))
                    )
                ));
            }
            segments.push(gpu);
        }
        if let Some(cpu) = telemetry.cpu_util_pct {
            segments.push(format!("CPU {cpu:.0}%"));
        }
        if let Some(rss) = telemetry.max_rss_bytes {
            segments.push(format!("RSS {}", format_bytes_compact(rss)));
        }
        if let Some(age) = telemetry.sample_age_seconds.filter(|age| *age >= 60) {
            segments.push(style.warning(&format!("metrics {} old", format_compact_duration(age))));
        }
        for warning in &telemetry.warnings {
            segments.push(style.warning(warning));
        }
    }
    segments.join(&format!(" {} ", style.muted(g.vbar)))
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
        .copied()
        .collect::<Vec<_>>()
        .join(", ");
    if names.len() > limit {
        joined.push_str(&format!(" +{}", names.len() - limit));
    }
    joined
}

fn header_banner_row(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let style = &m.style;
    let scheduler = &m.snapshot.scheduler;
    let services = &m.snapshot.services;
    if scheduler.terminal {
        let state = &scheduler.state;
        if scheduler.failed {
            let failed = services
                .iter()
                .find(|service| service_matches_failure(service));
            let mut text = format!("{} {state}", g.fail);
            if let Some(service) = failed {
                text.push_str(&format!(" {} {}", g.dot, service.service_name));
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
            return style.danger(&text);
        }
        return style.info(&format!("{} {state} {} all services finished", g.ok, g.dot));
    }
    if job_is_queued(scheduler)
        && JobState::parse(&scheduler.state) != JobState::WaitingForScheduler
    {
        return style.warning(&queued_banner(m, g));
    }
    if let Some(detail) = scheduler.detail.as_deref() {
        return style.warning(&format!("{} {detail}", g.busy));
    }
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
            "{} {} of {total} failing: {}",
            g.warn,
            failing.len(),
            join_names(&names, 2)
        );
        if !detail.is_empty() {
            text.push_str(&format!(" ({})", detail.join(", ")));
        }
        return style.danger(&text);
    }
    let starting = services
        .iter()
        .filter(|service| service.status.as_deref() == Some("starting"))
        .map(|service| service.service_name.as_str())
        .collect::<Vec<_>>();
    if !starting.is_empty() {
        return style.warning(&format!(
            "{} {} of {total} starting: {}",
            g.starting,
            starting.len(),
            join_names(&starting, 3)
        ));
    }
    if total > 0
        && services
            .iter()
            .all(|service| matches!(service.status.as_deref(), Some("unknown") | None))
    {
        return style.muted(&format!("{} waiting for runtime state", g.busy));
    }
    style.success(&format!(
        "{} all {total} service{} healthy",
        g.ok,
        if total == 1 { "" } else { "s" }
    ))
}

fn queued_banner(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let mut parts = vec!["QUEUED".to_string()];
    let queue = m.snapshot.queue_diagnostics.as_ref();
    if let Some(reason) = queue.and_then(|queue| queue.pending_reason.as_deref()) {
        parts.push(
            translate_pending_reason(reason)
                .map(str::to_string)
                .unwrap_or_else(|| reason.to_string()),
        );
    }
    if let Some(start) = queue.and_then(|queue| queue.start_time.as_deref()) {
        parts.push(format!(
            "est. start {}",
            estimated_start_label(start, m.now)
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
        Some(at) if at > now => format!("{start} (in {})", format_compact_duration(at - now)),
        _ => start.to_string(),
    }
}

fn footer_rows(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize, full: bool) -> Vec<String> {
    let status = footer_status(m, g);
    let keys = footer_keys(m);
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
        InputMode::Search => {
            return Some(format!(
                "{} {}{}",
                style.heading("filter services:"),
                m.search_buffer,
                g.caret
            ));
        }
        InputMode::LogSearch => {
            let count = m
                .log_query
                .map(|query| count_log_matches(m.log_lines, query))
                .unwrap_or(0);
            return Some(format!(
                "{} {}{}  {}",
                style.heading("find in logs:"),
                m.search_buffer,
                g.caret,
                style.muted(&format!(
                    "{count} matching line{}",
                    if count == 1 { "" } else { "s" }
                ))
            ));
        }
        InputMode::Normal => {}
    }
    if let Some(notice) = m.notice {
        return Some(style.info(notice));
    }
    m.error_banner.map(|error| {
        style.danger(&format!(
            "{} {error} {} showing last known state {} R retry",
            g.warn, g.dot, g.dot
        ))
    })
}

fn quit_hint(m: &WatchFrameModel<'_>) -> &'static str {
    if m.hold_state.is_some() {
        return "q exit";
    }
    match m.quit_action {
        QuitAction::Detach => "q detach (job keeps running)",
        QuitAction::StopJob => "q stop & quit",
    }
}

fn footer_keys(m: &WatchFrameModel<'_>) -> String {
    let quit = quit_hint(m);
    let keys: Vec<&str> = match m.input_mode {
        InputMode::Search | InputMode::LogSearch => {
            vec![
                "Enter keep",
                "Esc cancel",
                "Ctrl-U clear",
                "Backspace delete",
            ]
        }
        InputMode::Normal if m.show_help => vec!["? close help", "Esc close", quit],
        InputMode::Normal if m.show_detail => {
            vec![
                "Esc back",
                "j/k service",
                "y copy logs cmd",
                "L pager",
                quit,
            ]
        }
        InputMode::Normal if m.hold_state.is_some() => vec![
            quit,
            "d debug",
            "l logs",
            "s stats",
            "L pager",
            "e/E errors",
            "Tab focus",
            "? help",
        ],
        InputMode::Normal if m.focus == PaneFocus::Logs => vec![
            quit,
            "? help",
            "Tab services",
            "j/k scroll",
            "PgUp/PgDn",
            "Home/End",
            "f find",
            "n/N match",
            "e/E error",
            "z zoom",
        ],
        InputMode::Normal => {
            let mut keys = vec![
                quit,
                "? help",
                "Tab logs",
                "Enter details",
                "/ filter",
                "f find",
                "a all",
                "z zoom",
            ];
            if m.snapshot.record.backend == SubmissionBackend::Local {
                keys.push("r restart");
            }
            keys.push("y copy");
            keys
        }
    };
    keys.join("  ")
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

fn render_body(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    height: usize,
) -> (Vec<String>, LogViewport) {
    if height == 0 {
        return (Vec::new(), LogViewport::default());
    }
    match body_layout(m, width) {
        BodyLayout::Split => {
            let left_width = left_pane_width(effective, width);
            let log_width = width.saturating_sub(left_width + 3);
            let left = render_services_column(m, effective, selected, g, left_width, height, true);
            let (right, view) = render_logs_pane(m, selected, g, log_width, height, true);
            let separator = m.style.muted(g.vbar);
            let rows = left
                .into_iter()
                .zip(right)
                .map(|(left, right)| format!("{left} {separator} {right}"))
                .collect();
            (rows, view)
        }
        BodyLayout::Stacked => {
            let service_rows = stacked_service_rows(effective.len(), height);
            let mut rows =
                render_services_column(m, effective, selected, g, width, service_rows, false);
            let (logs, view) = render_logs_pane(m, selected, g, width, height - service_rows, true);
            rows.extend(logs);
            (rows, view)
        }
        BodyLayout::ZoomServices => (
            render_services_column(m, effective, selected, g, width, height, true),
            LogViewport::default(),
        ),
        BodyLayout::ZoomLogs => render_logs_pane(m, selected, g, width, height, false),
    }
}

/// Rows given to the service table when panes are stacked: enough for the
/// list, but never more than about a third of the body.
fn stacked_service_rows(count: usize, height: usize) -> usize {
    if height < 4 {
        return 1.min(height);
    }
    let header = if height >= 9 { 2 } else { 0 };
    let needed = header + count.max(1);
    let cap = (height / 3).max(header + 1);
    needed.min(cap).min(height - 2)
}

fn left_pane_width(effective: &[&PsServiceRow], width: usize) -> usize {
    let longest = effective
        .iter()
        .map(|service| UnicodeWidthStr::width(service.service_name.as_str()))
        .max()
        .unwrap_or(7)
        .clamp(7, 20);
    let natural = 2
        + STATE_COLUMN_WIDTH
        + 1
        + longest
        + 1
        + NODE_COLUMN_WIDTH
        + 1
        + UP_COLUMN_WIDTH
        + 1
        + RESTART_COLUMN_WIDTH
        + 1
        + EXIT_COLUMN_WIDTH;
    natural
        .clamp(LEFT_PANE_TARGET_MIN_WIDTH, LEFT_PANE_MAX_WIDTH)
        .min(width * 2 / 5)
        .max(LEFT_PANE_MIN_WIDTH)
}

/// Column widths for the service table at a given pane width.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TableColumns {
    name: usize,
    node: bool,
    up: bool,
}

fn table_columns(effective: &[&PsServiceRow], width: usize) -> TableColumns {
    let longest = effective
        .iter()
        .map(|service| UnicodeWidthStr::width(service.service_name.as_str()))
        .max()
        .unwrap_or(7)
        .max(7);
    // marker, state, and the restart/exit columns are always present.
    let fixed = 2 + STATE_COLUMN_WIDTH + 1 + 1 + RESTART_COLUMN_WIDTH + 1 + EXIT_COLUMN_WIDTH;
    let mut columns = TableColumns {
        name: 0,
        node: true,
        up: true,
    };
    let available = |columns: &TableColumns| {
        width
            .saturating_sub(fixed)
            .saturating_sub(if columns.node {
                NODE_COLUMN_WIDTH + 1
            } else {
                0
            })
            .saturating_sub(if columns.up { UP_COLUMN_WIDTH + 1 } else { 0 })
    };
    if available(&columns) < 10.min(longest) {
        columns.node = false;
    }
    if available(&columns) < 8.min(longest) {
        columns.up = false;
    }
    columns.name = longest.min(32).min(available(&columns)).max(4);
    columns
}

fn table_header(columns: TableColumns) -> String {
    let mut header = format!(
        "  {} {}",
        pad_line("STATE", STATE_COLUMN_WIDTH),
        pad_line("SERVICE", columns.name)
    );
    if columns.node {
        header.push_str(&format!(" {}", pad_line("NODE", NODE_COLUMN_WIDTH)));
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

fn service_row(
    m: &WatchFrameModel<'_>,
    service: &PsServiceRow,
    selected: bool,
    columns: TableColumns,
    g: &Glyphs,
    width: usize,
) -> String {
    let style = &m.style;
    let queued = job_is_queued(&m.snapshot.scheduler);
    let label = service_state_label(service, queued);
    let marker = if selected { g.select } else { " " };
    let mut row = format!(
        "{marker} {} {}",
        styled_state_label(style, label, &pad_line(label, STATE_COLUMN_WIDTH)),
        pad_line(
            &ellipsize(&service.service_name, columns.name, g),
            columns.name
        )
    );
    if columns.node {
        let node = service.nodelist.as_deref().unwrap_or("-");
        row.push_str(&format!(
            " {}",
            pad_line(&ellipsize(node, NODE_COLUMN_WIDTH, g), NODE_COLUMN_WIDTH)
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

#[allow(clippy::too_many_arguments)]
fn render_services_column(
    m: &WatchFrameModel<'_>,
    effective: &[&PsServiceRow],
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    height: usize,
    with_details: bool,
) -> Vec<String> {
    let style = &m.style;
    let mut out = Vec::with_capacity(height);
    if height == 0 {
        return out;
    }
    let columns = table_columns(effective, width);
    let show_header = height >= 4;
    if show_header {
        let mut extra = format!(" ({})", effective.len());
        if m.sort_mode == ServiceSort::Triage {
            extra.push_str(&format!(" {} triage", g.dot));
        }
        if let Some(filter) = m.filter {
            extra.push_str(&format!(
                " {} {}",
                g.dot,
                style.warning(&format!("filter: {filter}"))
            ));
        }
        let title = pane_title(style, "Services", m.focus == PaneFocus::Services);
        out.push(fit_line(&format!("{title}{extra}"), width));
        out.push(fit_line(&style.muted(&table_header(columns)), width));
    }

    let details = match selected.filter(|_| with_details) {
        Some(service) => selected_detail_lines(m, service, g, width),
        None => Vec::new(),
    };
    let gpu = if with_details {
        gpu_node_lines(m, g, width)
    } else {
        Vec::new()
    };
    let extras = details.len() + gpu.len();
    let remaining = height - out.len();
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

    let mut extra_lines = details.into_iter().chain(gpu).peekable();
    if extra_lines.peek().is_some() && out.len() + 2 <= height {
        out.push(pad_line("", width));
        for line in extra_lines {
            if out.len() >= height {
                break;
            }
            out.push(fit_line(&line, width));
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
        (Some(true), Some(false)) => "not yet",
        _ => "-",
    }
}

fn selected_detail_lines(
    m: &WatchFrameModel<'_>,
    service: &PsServiceRow,
    g: &Glyphs,
    width: usize,
) -> Vec<String> {
    let style = &m.style;
    let label_width =
        width.saturating_sub(UnicodeWidthStr::width(service.service_name.as_str()) + 3);
    let mut lines = vec![style.muted(&format!(
        "{} {} {}",
        g.hbar,
        style.heading(&service.service_name),
        g.hbar.repeat(label_width)
    ))];
    let mut status = service
        .status
        .clone()
        .unwrap_or_else(|| "unknown".to_string());
    if let Some(pid) = service.launcher_pid {
        status.push_str(&format!(" {} pid {pid}", g.dot));
    }
    lines.push(format!("{} {status}", style.muted("status")));
    lines.push(format!(
        "{}  {}",
        style.muted("ready"),
        readiness_label(service)
    ));
    let mut placement = service.nodelist.clone().unwrap_or_else(|| "-".to_string());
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
            "{} {policy} {} {} restarts",
            style.muted("policy"),
            g.dot,
            restart_summary(service)
        ));
    }
    let up = service
        .duration_seconds
        .map(format_compact_duration)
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

fn gpu_node_lines(m: &WatchFrameModel<'_>, g: &Glyphs, width: usize) -> Vec<String> {
    let Some(telemetry) = m.telemetry else {
        return Vec::new();
    };
    if telemetry.gpu_nodes.is_empty() {
        return Vec::new();
    }
    let style = &m.style;
    let mut lines = vec![style.muted("GPU per node")];
    let bar_cells = if width >= 44 { 10 } else { 6 };
    for (index, node) in telemetry.gpu_nodes.iter().enumerate() {
        if index >= MAX_GPU_NODE_LINES {
            lines.push(style.muted(&format!(
                "  (+{} more nodes)",
                telemetry.gpu_nodes.len() - MAX_GPU_NODE_LINES
            )));
            break;
        }
        lines.push(gpu_node_line(node, index, bar_cells, g, style));
    }
    lines
}

fn gpu_node_line(
    node: &GpuNodeSummary,
    index: usize,
    bar_cells: usize,
    g: &Glyphs,
    style: &StyleContext,
) -> String {
    let name = node.node.clone().unwrap_or_else(|| format!("node{index}"));
    let mut line = format!(
        "{} {}{}",
        pad_line(&ellipsize(&name, 8, g), 8),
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
            gauge_tone(
                style,
                percent,
                &format!("{}/{} GiB", mib_to_gib(used), mib_to_gib(total))
            )
        ));
    }
    if let Some(power) = node.power_draw_w {
        line.push_str(&format!(" {} {power:.0} W", g.dot));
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

fn render_logs_pane(
    m: &WatchFrameModel<'_>,
    selected: Option<&PsServiceRow>,
    g: &Glyphs,
    width: usize,
    height: usize,
    rail: bool,
) -> (Vec<String>, LogViewport) {
    let style = &m.style;
    if height == 0 {
        return (Vec::new(), LogViewport::default());
    }
    let rows_available = height - 1;
    let total_lines = m.log_lines.len() + m.log_partials.len();
    let gutter = if rail { 2 } else { 0 };
    let text_width = width.saturating_sub(gutter).max(1);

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
                .map(|line| fit_line(&line, width))
                .collect();
        } else {
            body.push(fit_line(
                &style.muted(&empty_log_message(m.log_view_mode, selected)),
                width,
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
                width,
                g,
            ));
        }
    }
    body.truncate(rows_available);
    body.resize_with(rows_available, || pad_line("", width));

    let mut rows = vec![fit_line(
        &log_pane_title(m, selected, g, &view, total_lines),
        width,
    )];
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
            .map(|service| service.service_name.clone())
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
            "/{query} {count} match{}",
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
            "  {}  {reason}{explanation}",
            style.muted("reason")
        ));
    }
    if let Some(start) = queue.and_then(|queue| queue.start_time.as_deref()) {
        lines.push(format!(
            "  {}    {}",
            style.muted("est."),
            estimated_start_label(start, m.now)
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
                format!("waiting for {} to write its log", service.service_name)
            }
            Some(_) => "no log lines yet".to_string(),
            None => "no service selected".to_string(),
        },
    }
}

/// Help action labels stay within [`HELP_ACTION_WIDTH`] cells so the overlay
/// fits two columns on an 80-column terminal.
const HELP_KEY_WIDTH: usize = 11;
const HELP_ACTION_WIDTH: usize = 23;

fn help_entries(m: &WatchFrameModel<'_>) -> Vec<(&'static str, &'static str)> {
    let mut entries = vec![
        ("Tab", "focus Services / Logs"),
        ("j k Up Down", "select / scroll"),
        ("g G", "first / last"),
        ("Enter", "service details"),
        ("/", "filter services"),
        ("f", "find in logs (live)"),
        ("n N", "older / newer match"),
        ("e E", "older / newer error"),
        ("Space", "pause / follow logs"),
        ("PgUp PgDn", "page the log"),
        ("Home End", "oldest / live"),
        ("a", "this / all services"),
        ("w", "wrap long lines"),
        ("z", "zoom pane (clean copy)"),
        ("o", "sort: spec / triage"),
        ("L", "open log in $PAGER"),
        ("y", "copy logs command"),
        ("d l s", "copy debug/logs/stats"),
    ];
    if m.snapshot.record.backend == SubmissionBackend::Local {
        entries.push(("r", "restart service"));
    }
    let quit = if m.hold_state.is_some() {
        "exit"
    } else {
        match m.quit_action {
            QuitAction::Detach => "detach (job runs on)",
            QuitAction::StopJob => "stop job & quit",
        }
    };
    entries.extend([
        ("R", "refresh scheduler now"),
        ("m", "mouse wheel / select"),
        ("Ctrl-L", "redraw screen"),
        ("Esc", "close / clear / unzoom"),
        ("q", quit),
    ]);
    entries
}

/// Draws the keybinding help as a framed box centered over the body.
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
    let key_width = HELP_KEY_WIDTH;
    let column_width = key_width + 1 + HELP_ACTION_WIDTH;
    let two_column_inner = column_width * 2 + 2;
    // Size the box to its content: two columns when they fit, else one.
    let max_inner = width.saturating_sub(8);
    let two_columns = max_inner >= two_column_inner;
    let inner = if two_columns {
        two_column_inner
    } else {
        max_inner.min(column_width.max(visible_width(copy_hint)))
    };
    let box_width = inner + 4;
    let entry_text = |(key, action): &(&str, &str), cells: usize| {
        fit_line(
            &format!("{} {action}", style.heading(&pad_line(key, key_width))),
            cells,
        )
    };
    let mut content = Vec::new();
    if two_columns {
        let half = entries.len().div_ceil(2);
        let column = inner.saturating_sub(2) / 2;
        for index in 0..half {
            let left = entry_text(&entries[index], column);
            let right = entries
                .get(index + half)
                .map(|entry| entry_text(entry, column))
                .unwrap_or_else(|| pad_line("", column));
            content.push(format!("{left}  {right}"));
        }
    } else {
        content.extend(entries.iter().map(|entry| entry_text(entry, inner)));
    }
    content.push(fit_line(&style.muted(copy_hint), inner));
    let max_content = height - 2;
    if content.len() > max_content {
        content.truncate(max_content.saturating_sub(1));
        content.push(fit_line(
            &style.muted(&format!("{} more: resize taller", g.ellipsis)),
            inner,
        ));
    }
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
    let left = (width - box_width) / 2;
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

fn service_viewport_start(selected: usize, count: usize, rows: usize) -> usize {
    selected
        .saturating_sub(rows.saturating_sub(1))
        .min(count.saturating_sub(rows))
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
        "START" | "QUEUED" => style.warning(padded),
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

/// Severity inferred from a log line, used for the severity rail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogSeverity {
    Error,
    Warn,
}

/// Heuristically classifies a log line by severity. Level tokens are matched as
/// whole words so substrings like `errored` or `forewarn` don't trip it.
fn log_severity(line: &str) -> Option<LogSeverity> {
    let lower = line.to_ascii_lowercase();
    if ["error", "fatal", "panic", "traceback"]
        .iter()
        .any(|word| contains_word(&lower, word))
    {
        Some(LogSeverity::Error)
    } else if ["warn", "warning"]
        .iter()
        .any(|word| contains_word(&lower, word))
    {
        Some(LogSeverity::Warn)
    } else {
        None
    }
}

/// Returns true if `needle` starts a word in `haystack` (the preceding
/// character is non-alphanumeric). `haystack` is assumed already lowercased.
///
/// Only the prefix boundary is checked, so inflected forms like `panicked`,
/// `errored`, and `warnings` are still detected while embedded matches such as
/// `terror` (containing `error`) are rejected.
fn contains_word(haystack: &str, needle: &str) -> bool {
    let bytes = haystack.as_bytes();
    let mut from = 0;
    while let Some(offset) = haystack[from..].find(needle) {
        let start = from + offset;
        let before_ok = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        if before_ok {
            return true;
        }
        from = start + 1;
    }
    false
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
    } else if service.healthy == Some(false) && service.readiness_configured != Some(false) {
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
    if matches!(
        service.stop_reason.as_deref(),
        Some("completed_trigger" | "graceful_stop")
    ) && service.status.as_deref() != Some("failed")
    {
        return false;
    }
    service.status.as_deref() == Some("failed")
        || service.last_exit_code.is_some_and(|code| code != 0)
        || service.completed_successfully == Some(false)
            && service
                .status
                .as_deref()
                .is_some_and(|status| status == "exited")
            && service.last_exit_code != Some(0)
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

fn command_hint_for_key(
    key: WatchKey,
    record: &SubmissionRecord,
    selected_service: Option<&str>,
) -> String {
    let compose = quote_if_needed_for_display(&record.compose_file.display().to_string());
    let job = quote_if_needed_for_display(&record.job_id);
    match key {
        WatchKey::DebugHint => format!("hpc-compose debug -f {compose} --job-id {job}"),
        WatchKey::LogsHint => match selected_service {
            Some(service) => format!(
                "hpc-compose logs -f {compose} --job-id {job} --service {} --lines 200",
                quote_if_needed_for_display(service)
            ),
            None => format!("hpc-compose logs -f {compose} --job-id {job} --lines 200"),
        },
        WatchKey::StatsHint => format!("hpc-compose stats -f {compose} --job-id {job}"),
        _ => String::new(),
    }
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
        #[cfg(test)]
        if tests::capture_watch_test_frame(frame) {
            self.previous_lines = frame.split('\n').map(str::to_string).collect();
            self.last_size = Some(size);
            self.needs_full_redraw = false;
            return Ok(());
        }

        // A resize invalidates every cached row (and the terminal may reflow).
        if self.last_size != Some(size) {
            self.needs_full_redraw = true;
            self.last_size = Some(size);
        }
        let lines: Vec<&str> = frame.split('\n').collect();
        let full = self.needs_full_redraw;
        let changed = lines
            .iter()
            .enumerate()
            .filter(|(row, line)| {
                full || self.previous_lines.get(*row).map(String::as_str) != Some(**line)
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
            let line = lines[row];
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
        self.previous_lines = lines.into_iter().map(str::to_string).collect();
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
        None => Ok(0),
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
fn render_service_detail(
    service: &PsServiceRow,
    style: &StyleContext,
    width: usize,
    height: usize,
) -> Vec<String> {
    let yes_no = |value: Option<bool>| value.map(yes_no_short).unwrap_or("-").to_string();
    let text = |value: &Option<String>| value.clone().unwrap_or_else(|| "-".to_string());
    let num = |value: Option<i64>| {
        value
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".to_string())
    };

    let mut rows: Vec<String> = Vec::new();
    rows.push(style.heading(&format!(
        "[ {} ]  {}",
        service.service_name,
        service_state_label(service, false)
    )));
    rows.push(format!("step        {}", text(&service.step_name)));
    rows.push(format!(
        "pid         {}    ready {}",
        num(service.launcher_pid.map(i64::from)),
        readiness_label(service)
    ));
    rows.push(format!("status      {}", text(&service.status)));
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
        rows.push(format!("duration    {}", format_duration_secs(duration)));
    }
    if let Some(assertions) = &service.assertions {
        let summary = if !assertions.failures.is_empty() {
            format!(
                "{} failed: {}",
                assertions.failures.len(),
                assertions.failures.join("; ")
            )
        } else {
            assertions.status.clone().unwrap_or_else(|| {
                if assertions.configured {
                    "configured".to_string()
                } else {
                    "-".to_string()
                }
            })
        };
        rows.push(format!("assertions  {summary}"));
    }
    rows.push(format!("log         {}", service.path.display()));
    rows.push(String::new());
    rows.push(style.muted("Esc/Enter back   j/k change service   L open log in pager"));

    rows.into_iter()
        .take(height)
        .map(|line| fit_line(&line, width))
        .collect()
}

fn format_duration_secs(secs: u64) -> String {
    let (minutes, seconds) = (secs / 60, secs % 60);
    if minutes > 0 {
        format!("{minutes}m {seconds}s")
    } else {
        format!("{seconds}s")
    }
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
        Some(b']') => {
            let mut index = start + 2;
            while let Some(&byte) = bytes.get(index) {
                if byte == 0x07 {
                    return Some(index - start + 1);
                }
                if byte == b'\x1b' && bytes.get(index + 1) == Some(&b'\\') {
                    return Some(index - start + 2);
                }
                index += 1;
            }
            Some(bytes.len() - start)
        }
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
        if let Some(len) = ansi_escape_len(bytes, index) {
            out.push_str(&value[index..index + len]);
            copied_ansi = true;
            index += len;
            continue;
        }
        let run_end = value[index..]
            .find('\x1b')
            .map_or(value.len(), |offset| index + offset);
        if run_end == index {
            out.push('\x1b');
            copied_ansi = true;
            index += 1;
            continue;
        }
        for grapheme in value[index..run_end].graphemes(true) {
            let grapheme_width = UnicodeWidthStr::width(grapheme);
            if grapheme_width > 0 && visible.saturating_add(grapheme_width) > width {
                truncated = true;
                break;
            }
            out.push_str(grapheme);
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
