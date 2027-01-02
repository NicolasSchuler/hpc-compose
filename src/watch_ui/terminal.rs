//! Alternate screen, signal restoration, pager handoff and terminal capabilities.

use anyhow::{Context, Result};
#[cfg(not(test))]
use crossterm::event::EnableMouseCapture;
use crossterm::event::{DisableMouseCapture, Event};
use crossterm::{event, execute, terminal};
use std::ffi::OsStr;
use std::io;
use std::io::{IsTerminal, Write};
use std::panic::PanicHookInfo;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(super) const DEFAULT_WIDTH: usize = 120;
pub(super) const DEFAULT_HEIGHT: usize = 30;

const FORCE_WATCH_UI_ENV: &str = "HPC_COMPOSE_FORCE_WATCH_UI";
pub(super) const DISABLE_WATCH_UI_ENV: &str = "HPC_COMPOSE_DISABLE_WATCH_UI";

type PanicHook = Box<dyn Fn(&PanicHookInfo<'_>) + Sync + Send + 'static>;
type SharedPanicHook = Arc<Mutex<Option<PanicHook>>>;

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
pub(super) fn finish_post_entry_result<T>(result: Result<T>) -> Result<T> {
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
pub(super) static TERMINAL_RESTORE_ARMED: AtomicBool = AtomicBool::new(false);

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
pub(super) fn signal_bit(signum: libc::c_int) -> u8 {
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
pub(super) fn signal_from_mask(mask: u8) -> Option<libc::c_int> {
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
pub(super) fn clear_interrupt_bit(mask: u8) -> u8 {
    mask & !SIGINT_BIT
}

pub(super) struct TerminalGuard {
    entered_terminal: bool,
    previous_hook: Option<SharedPanicHook>,
}

impl TerminalGuard {
    pub(super) fn enter(mouse: bool) -> Result<Self> {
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
    pub(super) fn panic_restore_armed(&self) -> bool {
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
pub(super) fn exit_status_for_signal(signum: libc::c_int) -> Option<i32> {
    (signum == libc::SIGHUP || signum == libc::SIGTERM).then_some(128 + signum)
}

/// What the exit watcher acts on: a pending SIGHUP or SIGTERM bit, or a
/// terminal that hung up, which counts as SIGHUP (the kernel's own signal for
/// it may never reach a process outside the terminal's session). SIGINT is
/// left to the UI loop, because Ctrl-C while the pager owns the terminal is
/// aimed at the pager and is forgotten afterwards.
#[cfg(unix)]
pub(super) fn exit_request(pending_mask: u8, terminal_hung_up: bool) -> Option<libc::c_int> {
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
    #[cfg(not(test))]
    pub(super) fn clear_pending_interrupt() {}
    #[cfg(not(test))]
    pub(super) fn set_pager_pid(_pid: u32) {}
    #[cfg(unix)]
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
    #[cfg(not(test))]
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

pub(super) fn pending_terminal_signal() -> Option<i32> {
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
    restore_terminal(io::stdout(), terminal::disable_raw_mode);
}

fn restore_terminal(mut stdout: impl Write, disable_raw_mode: impl FnOnce() -> io::Result<()>) {
    // Disable raw mode BEFORE writing escape sequences to stdout so a blocked
    // stdout queue hitting the forced-exit deadline never leaves the terminal
    // stuck in raw mode.
    if let Err(err) = disable_raw_mode() {
        crate::diagnostics::warn(format!("failed to disable raw terminal mode: {err}"));
    }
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
pub(super) fn set_mouse_capture(enabled: bool) -> Result<()> {
    let mut stdout = io::stdout();
    if enabled {
        execute!(stdout, EnableMouseCapture).context("failed to enable mouse capture")
    } else {
        execute!(stdout, DisableMouseCapture).context("failed to disable mouse capture")
    }
}

#[cfg(test)]
pub(super) fn set_mouse_capture(_enabled: bool) -> Result<()> {
    Ok(())
}

/// Splits `$PAGER` into a program and its arguments, defaulting to
/// `less -R +G` so colored logs render and the pager opens at the newest line.
pub(super) fn pager_command(pager_env: Option<&str>) -> (String, Vec<String>) {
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
pub(super) enum PagerOutcome {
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
pub(super) fn hand_terminal_to_pager(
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
pub(super) fn hand_terminal_to_pager_with_signal_check(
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
pub(super) fn open_log_in_pager(path: &Path, mouse: bool) -> Result<PagerOutcome> {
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
pub(super) fn open_log_in_pager(path: &Path, _mouse: bool) -> Result<PagerOutcome> {
    test_hooks::record_pager_request(path)
}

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

fn force_watch_ui() -> bool {
    force_watch_ui_from_value(std::env::var_os(FORCE_WATCH_UI_ENV).as_deref())
}

pub(super) fn disable_watch_ui() -> bool {
    force_watch_ui_from_value(std::env::var_os(DISABLE_WATCH_UI_ENV).as_deref())
}

pub(super) fn force_watch_ui_from_value(value: Option<&OsStr>) -> bool {
    value.is_some_and(|value| value != OsStr::new("0"))
}

pub(super) fn watch_ui_available(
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

pub(super) fn terminal_size() -> (usize, usize) {
    #[cfg(test)]
    if let Some(size) = test_hooks::terminal_size() {
        return size;
    }
    if let Ok((cols, rows)) = terminal::size() {
        return (usize::from(cols), usize::from(rows));
    }
    let columns = std::env::var("COLUMNS").ok();
    let rows = std::env::var("LINES").ok();
    fallback_terminal_size(columns.as_deref(), rows.as_deref())
}

pub(super) fn fallback_terminal_size(columns: Option<&str>, rows: Option<&str>) -> (usize, usize) {
    (
        parse_terminal_env_size(columns, DEFAULT_WIDTH),
        parse_terminal_env_size(rows, DEFAULT_HEIGHT),
    )
}

pub(super) fn parse_terminal_env_size(value: Option<&str>, default: usize) -> usize {
    value
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(default)
}

/// Reads one input event, waiting up to `timeout`.
///
/// The wait itself is a `poll(2)` on the terminal: crossterm is only asked to
/// read once input is waiting (or to hand out events it already parsed, such
/// as the rest of a paste), and never after the terminal hung up, because its
/// reader loops forever on end-of-file. A closed terminal ends the UI like a
/// SIGHUP.
pub(super) fn read_terminal_event(timeout: Duration) -> Result<Option<Event>> {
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
        return event::read()
            .context("failed to read watch UI input")
            .map(Some);
    }
    if !event::poll(timeout).context("failed to poll watch UI input")? {
        return Ok(None);
    }
    event::read()
        .context("failed to read watch UI input")
        .map(Some)
}

#[cfg(test)]
pub(super) mod test_hooks {
    use super::PagerOutcome;
    use anyhow::Result;
    use std::cell::{Cell, RefCell};
    use std::path::{Path, PathBuf};

    /// What the test pager reports back to the watch loop.
    #[derive(Debug, Clone)]
    pub(in super::super) enum ScriptedPager {
        Outcome(PagerOutcome),
        TerminalError(&'static str),
    }

    thread_local! {
        static TEST_TERMINAL_SIZE: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
        static PAGER_REQUESTS: RefCell<Vec<PathBuf>> = const { RefCell::new(Vec::new()) };
        static PAGER_SCRIPT: RefCell<Option<ScriptedPager>> = const { RefCell::new(None) };
    }

    pub(super) fn terminal_size() -> Option<(usize, usize)> {
        TEST_TERMINAL_SIZE.with(Cell::get)
    }

    pub(in super::super) fn set_terminal_size(size: Option<(usize, usize)>) {
        TEST_TERMINAL_SIZE.with(|slot| slot.set(size));
    }

    /// Records the pager request and returns the scripted result (by default
    /// the pager closes normally).
    pub(super) fn record_pager_request(path: &Path) -> Result<PagerOutcome> {
        PAGER_REQUESTS.with(|requests| requests.borrow_mut().push(path.to_path_buf()));
        match PAGER_SCRIPT.with(|script| script.borrow().clone()) {
            None => Ok(PagerOutcome::Closed),
            Some(ScriptedPager::Outcome(outcome)) => Ok(outcome),
            Some(ScriptedPager::TerminalError(message)) => Err(anyhow::anyhow!(message)),
        }
    }

    pub(in super::super) fn take_pager_requests() -> Vec<PathBuf> {
        PAGER_REQUESTS.with(|requests| std::mem::take(&mut *requests.borrow_mut()))
    }

    /// Scripts the test pager for the duration of `action`.
    pub(in super::super) fn with_scripted_pager<T>(
        script: ScriptedPager,
        action: impl FnOnce() -> T,
    ) -> T {
        struct ResetScript;
        impl Drop for ResetScript {
            fn drop(&mut self) {
                PAGER_SCRIPT.with(|script| *script.borrow_mut() = None);
            }
        }

        PAGER_SCRIPT.with(|slot| *slot.borrow_mut() = Some(script));
        let _reset = ResetScript;
        action()
    }
}

#[cfg(test)]
mod restoration_tests {
    use super::restore_terminal;

    #[test]
    fn restoring_twice_restores_both_modes_each_time() {
        let mut output = Vec::new();
        let mut raw_mode_restores = 0;
        for _ in 0..2 {
            restore_terminal(&mut output, || {
                raw_mode_restores += 1;
                Ok(())
            });
        }
        assert_eq!(raw_mode_restores, 2);
        let output = String::from_utf8(output).expect("terminal sequences");
        assert_eq!(output.matches("\x1b[?25h").count(), 2, "show cursor");
        assert_eq!(
            output.matches("\x1b[?1049l").count(),
            2,
            "leave alternate screen"
        );
    }
}
