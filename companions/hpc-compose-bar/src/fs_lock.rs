//! Owner-private filesystem primitives, atomic persistence, and advisory
//! `flock(2)` file locks shared across `hpc-compose-bar`.

use std::ffi::c_int;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};

/// Lock file serializing `poll`, alert recording, `ack`, and `snooze` updates
/// to `snapshot.json` and `brain-state.json`.
pub const STATE_LOCK_FILE: &str = "state.lock";

static ATOMIC_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Ensures `dir` exists and restricts its permissions to owner-only (`0o700`)
/// on Unix so state, ledger, and audit files are never world-readable.
pub(crate) fn ensure_private_dir(dir: &Path) -> Result<()> {
    fs::create_dir_all(dir)
        .with_context(|| format!("failed to create state dir {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
            .with_context(|| format!("failed to set 0700 permissions on {}", dir.display()))?;
    }
    Ok(())
}

/// Opens (creating if absent) a file for appending with mode `0o600` on Unix.
pub(crate) fn open_private_append(path: &Path) -> io::Result<fs::File> {
    let mut opts = OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}

/// Atomically replaces `dir/<file_name>` using a unique PID+counter temp file
/// created with mode `0o600`, fsynced via `sync_all()` before rename.
pub(crate) fn write_private_atomic(dir: &Path, file_name: &str, bytes: &[u8]) -> Result<()> {
    ensure_private_dir(dir)?;
    let target = dir.join(file_name);
    let seq = ATOMIC_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!("{file_name}.tmp.{}.{seq}", std::process::id()));
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let write_res = (|| -> Result<()> {
        let mut file = opts
            .open(&tmp)
            .with_context(|| format!("failed to create {}", tmp.display()))?;
        file.write_all(bytes)
            .with_context(|| format!("failed to write {}", tmp.display()))?;
        file.sync_all()
            .with_context(|| format!("failed to sync {}", tmp.display()))?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = fs::rename(&tmp, &target) {
        let _ = fs::remove_file(&tmp);
        return Err(err).with_context(|| {
            format!(
                "failed to atomically replace {} from {}",
                target.display(),
                tmp.display()
            )
        });
    }
    Ok(())
}

unsafe extern "C" {
    fn flock(fd: c_int, operation: c_int) -> c_int;
}

/// `LOCK_EX` of `flock(2)`; the same value on Linux, macOS, and the BSDs.
const LOCK_EX: c_int = 2;

/// Returns `true` when an `flock(2)` failure indicates that the underlying
/// filesystem does not support advisory locking (`EOPNOTSUPP`, `ENOTSUP`, or
/// `ENOSYS`).
pub(crate) fn is_flock_unsupported(err: &io::Error) -> bool {
    if err.kind() == io::ErrorKind::Unsupported {
        return true;
    }
    #[cfg(target_os = "macos")]
    const UNSUPPORTED_ERRNOS: &[i32] = &[
        45,  /* ENOTSUP */
        78,  /* ENOSYS */
        102, /* EOPNOTSUPP */
    ];
    #[cfg(target_os = "linux")]
    const UNSUPPORTED_ERRNOS: &[i32] = &[38 /* ENOSYS */, 95 /* EOPNOTSUPP */];
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    const UNSUPPORTED_ERRNOS: &[i32] = &[];
    err.raw_os_error()
        .is_some_and(|code| UNSUPPORTED_ERRNOS.contains(&code))
}

/// Acquires an exclusive advisory `flock` on an already-open file descriptor,
/// retrying `EINTR` and falling back with a warning on filesystems that do not
/// support `flock(2)`.
pub(crate) fn lock_file_exclusive(file: &fs::File, path: &Path, label: &str) -> Result<()> {
    loop {
        // SAFETY: `flock` only reads the descriptor of `file`, which is
        // open for the whole call.
        if unsafe { flock(file.as_raw_fd(), LOCK_EX) } == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if is_flock_unsupported(&err) {
            eprintln!(
                "hpc-compose-bar: warning: advisory flock unsupported on {} ({err}); continuing without {label}",
                path.display()
            );
            return Ok(());
        }
        return Err(err).with_context(|| format!("failed to lock {}", path.display()));
    }
}

/// Exclusive advisory `flock` lock on `<state_dir>/state.lock` serializing
/// overlapping `poll` + alert recording, `ack`, and `snooze` updates so
/// concurrent processes can never rewind `snapshot.json`, drop `banner_alerts`,
/// or erase acks/snoozes.
pub struct StateLock {
    _file: fs::File,
}

impl StateLock {
    /// Acquires the exclusive state-directory lock, blocking until held.
    ///
    /// On filesystems that do not support `flock(2)` (`EOPNOTSUPP` / `ENOSYS`),
    /// logs a warning to stderr and continues unlocked rather than disabling
    /// polling altogether; all other `flock` errors are returned as `Err`.
    pub fn acquire(state_dir: &Path) -> Result<Self> {
        ensure_private_dir(state_dir)?;
        let path = state_dir.join(STATE_LOCK_FILE);
        let file = open_private_append(&path)
            .with_context(|| format!("failed to open {}", path.display()))?;
        lock_file_exclusive(&file, &path, "state lock")?;
        Ok(Self { _file: file })
    }
}
