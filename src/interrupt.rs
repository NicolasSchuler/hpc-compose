//! Process-wide Ctrl-C (`SIGINT`) handling for long-running CLI phases.
//!
//! This is a leaf utility: it depends only on `std` and `libc`, never on other
//! crate modules, so any layer (prepare, job tracking, preflight probes, command
//! orchestration) can poll [`is_interrupted`] without creating a dependency
//! cycle.
//!
//! The model is cooperative. While an [`InterruptGuard`] is alive, the first
//! Ctrl-C only records a flag; blocking loops poll [`is_interrupted`], unwind
//! normally (so `Drop` releases build locks and removes staging files), and the
//! command returns an [`InterruptedError`], which `main.rs` maps to exit code
//! 130 with phase-aware guidance. The handler is installed with
//! `SA_RESETHAND`, so the kernel restores the default disposition atomically on
//! delivery and a second Ctrl-C terminates the process immediately even if a
//! loop never polls the flag. `SA_RESTART` is deliberately omitted so blocking
//! system calls return `EINTR` promptly instead of resuming silently.
//!
//! A process that inherited `SIGINT` as ignored (for example a job started with
//! `nohup` or from a shell's background list) keeps ignoring it: the guard
//! never replaces an inherited `SIG_IGN`.

use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

/// Conventional shell exit status for a process stopped by `SIGINT` (128 + 2).
pub(crate) const INTERRUPTED_EXIT_CODE: i32 = 130;

static INTERRUPTED: AtomicBool = AtomicBool::new(false);

/// Install/restore bookkeeping. A mutex (not bare atomics) serializes the
/// outermost install against the final restore, so concurrent guards can never
/// leave the handler removed while one of them still expects it.
struct GuardState {
    depth: usize,
    /// The complete disposition captured when the outermost guard installed
    /// the handler; `None` when no handler was installed (inherited `SIG_IGN`,
    /// a failed `sigaction`, or a unit-test build).
    #[cfg(unix)]
    #[cfg_attr(test, allow(dead_code))]
    previous: Option<libc::sigaction>,
}

static GUARD_STATE: Mutex<GuardState> = Mutex::new(GuardState {
    depth: 0,
    #[cfg(unix)]
    previous: None,
});

/// True once Ctrl-C was pressed while an [`InterruptGuard`] was installed.
#[must_use]
pub(crate) fn is_interrupted() -> bool {
    #[cfg(test)]
    if test_support::thread_interrupted() {
        return true;
    }
    INTERRUPTED.load(Ordering::SeqCst)
}

/// Clears a recorded interrupt (for example after a nested phase handled it).
pub(crate) fn reset() {
    INTERRUPTED.store(false, Ordering::SeqCst);
}

/// Records the interrupt and nothing else: an atomic store is the only work
/// that is async-signal-safe here. `SA_RESETHAND` (set at install time) has
/// already restored `SIG_DFL` before this runs.
#[cfg(unix)]
extern "C" fn handle_sigint(_signum: libc::c_int) {
    INTERRUPTED.store(true, Ordering::SeqCst);
}

/// Reads the current `SIGINT` disposition without changing it.
#[cfg(unix)]
fn current_sigint_action() -> Option<libc::sigaction> {
    // SAFETY: a zeroed `sigaction` is a valid out-parameter, and a null `act`
    // makes sigaction(2) a pure query.
    unsafe {
        let mut current: libc::sigaction = std::mem::zeroed();
        (libc::sigaction(libc::SIGINT, std::ptr::null(), &mut current) == 0).then_some(current)
    }
}

/// Installs [`handle_sigint`] as a one-shot (`SA_RESETHAND`) handler without
/// `SA_RESTART`, returning the disposition it replaced. Returns `None` and
/// leaves the disposition untouched when `SIGINT` is inherited as ignored, or
/// when the kernel rejects the change.
#[cfg(unix)]
fn install_sigint_handler() -> Option<libc::sigaction> {
    let previous = current_sigint_action()?;
    if previous.sa_sigaction == libc::SIG_IGN {
        // An inherited SIG_IGN (nohup, background job) is the caller's choice;
        // never turn it back into an interruptible process.
        return None;
    }
    // SAFETY: the handler only performs an atomic store; `action` is fully
    // initialized (empty mask, explicit flags) before being passed in.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = handle_sigint as *const () as libc::sighandler_t;
        action.sa_flags = libc::SA_RESETHAND;
        libc::sigemptyset(&mut action.sa_mask);
        let mut replaced: libc::sigaction = std::mem::zeroed();
        if libc::sigaction(libc::SIGINT, &action, &mut replaced) != 0 {
            return None;
        }
        if replaced.sa_sigaction == libc::SIG_IGN {
            // Raced with another thread setting SIG_IGN: put it back.
            libc::sigaction(libc::SIGINT, &replaced, std::ptr::null_mut());
            return None;
        }
        Some(replaced)
    }
}

/// RAII guard that routes `SIGINT` into the cooperative interrupt flag.
///
/// Guards nest: only the outermost install resets the flag and installs the
/// handler, and only the outermost drop restores the previous disposition.
/// Unit-test builds track nesting but never touch the process signal table.
#[derive(Debug)]
#[must_use = "the SIGINT handler is removed when the guard drops"]
pub(crate) struct InterruptGuard {
    _private: (),
}

impl InterruptGuard {
    /// Installs the cooperative handler (or joins an already-installed one).
    pub(crate) fn install() -> Self {
        let mut state = GUARD_STATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.depth == 0 {
            reset();
            #[cfg(all(unix, not(test)))]
            {
                state.previous = install_sigint_handler();
            }
        }
        state.depth += 1;
        Self { _private: () }
    }
}

impl Drop for InterruptGuard {
    fn drop(&mut self) {
        let mut state = GUARD_STATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.depth = state.depth.saturating_sub(1);
        if state.depth == 0 {
            #[cfg(all(unix, not(test)))]
            if let Some(previous) = state.previous.take() {
                // SAFETY: restores the complete disposition (handler, mask, and
                // flags) captured at install time.
                unsafe {
                    libc::sigaction(libc::SIGINT, &previous, std::ptr::null_mut());
                }
            }
        }
    }
}

/// A command stopped because the user pressed Ctrl-C. `main.rs` maps it to
/// exit code [`INTERRUPTED_EXIT_CODE`]; `phase` names where the command was and
/// `detail` carries the follow-up guidance (reattach/cancel commands when a job
/// was already submitted, or a "no job was submitted" note before that).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InterruptedError {
    /// The pipeline phase that was running when Ctrl-C arrived.
    pub phase: &'static str,
    /// Human guidance appended to the message; may be empty.
    pub detail: String,
}

impl InterruptedError {
    /// Builds an interrupted error for `phase` with follow-up guidance.
    pub(crate) fn new(phase: &'static str, detail: impl Into<String>) -> Self {
        Self {
            phase,
            detail: detail.into(),
        }
    }
}

impl fmt::Display for InterruptedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "interrupted during {}", self.phase)?;
        if !self.detail.is_empty() {
            write!(f, "; {}", self.detail)?;
        }
        Ok(())
    }
}

impl std::error::Error for InterruptedError {}

/// Test-only helpers that simulate Ctrl-C on the current thread without
/// touching the process-wide flag other tests observe concurrently.
#[cfg(test)]
pub(crate) mod test_support {
    use std::cell::Cell;

    thread_local! {
        static THREAD_INTERRUPTED: Cell<bool> = const { Cell::new(false) };
    }

    pub(super) fn thread_interrupted() -> bool {
        THREAD_INTERRUPTED.with(Cell::get)
    }

    /// Marks the current thread as interrupted until the guard drops.
    pub(crate) struct SimulatedInterrupt;

    impl SimulatedInterrupt {
        pub(crate) fn start() -> Self {
            THREAD_INTERRUPTED.with(|flag| flag.set(true));
            Self
        }
    }

    impl Drop for SimulatedInterrupt {
        fn drop(&mut self) {
            THREAD_INTERRUPTED.with(|flag| flag.set(false));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_error_names_phase_and_guidance() {
        let err = InterruptedError::new("queue wait", "job 42 keeps running");
        assert_eq!(
            err.to_string(),
            "interrupted during queue wait; job 42 keeps running"
        );
        assert_eq!(
            InterruptedError::new("prepare", "").to_string(),
            "interrupted during prepare"
        );
    }

    #[test]
    fn simulated_interrupt_is_thread_local_and_scoped() {
        assert!(!test_support::thread_interrupted());
        {
            let _interrupt = test_support::SimulatedInterrupt::start();
            assert!(is_interrupted());
            let other = std::thread::spawn(test_support::thread_interrupted)
                .join()
                .expect("join");
            assert!(!other, "other threads must not observe a simulated Ctrl-C");
        }
        assert!(!test_support::thread_interrupted());
    }

    #[test]
    fn nested_guards_track_depth_and_restore_on_outermost_drop() {
        let outer = InterruptGuard::install();
        let inner = InterruptGuard::install();
        let depth = || {
            GUARD_STATE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .depth
        };
        assert!(depth() >= 2);
        drop(inner);
        assert!(depth() >= 1);
        drop(outer);
    }

    /// The only unit test that touches the process signal table: it never
    /// raises SIGINT, so other tests never observe the interrupt flag.
    #[cfg(unix)]
    #[test]
    fn sigint_handler_is_one_shot_without_restart_and_respects_inherited_ignore() {
        let set = |handler: libc::sighandler_t| {
            // SAFETY: installs a plain disposition with an empty mask.
            unsafe {
                let mut action: libc::sigaction = std::mem::zeroed();
                action.sa_sigaction = handler;
                libc::sigemptyset(&mut action.sa_mask);
                assert_eq!(
                    libc::sigaction(libc::SIGINT, &action, std::ptr::null_mut()),
                    0
                );
            }
        };
        let original = current_sigint_action().expect("query SIGINT");

        // Inherited SIG_IGN stays ignored and no handler is installed.
        set(libc::SIG_IGN);
        assert!(install_sigint_handler().is_none());
        let after = current_sigint_action().expect("query SIGINT");
        assert_eq!(after.sa_sigaction, libc::SIG_IGN);

        // A default disposition is replaced by a one-shot handler that lets
        // blocking syscalls fail with EINTR, and the old action is returned.
        set(libc::SIG_DFL);
        let previous = install_sigint_handler().expect("install over SIG_DFL");
        assert_eq!(previous.sa_sigaction, libc::SIG_DFL);
        let installed = current_sigint_action().expect("query SIGINT");
        assert_eq!(
            installed.sa_sigaction,
            handle_sigint as *const () as libc::sighandler_t
        );
        // XNU does not report SA_RESETHAND back through a sigaction(2) query,
        // so the one-shot flag is only observable on Linux.
        #[cfg(target_os = "linux")]
        assert_ne!(installed.sa_flags & libc::SA_RESETHAND, 0);
        assert_eq!(installed.sa_flags & libc::SA_RESTART, 0);

        // SAFETY: restores the disposition captured at the start of the test.
        unsafe {
            libc::sigaction(libc::SIGINT, &original, std::ptr::null_mut());
        }
    }
}
