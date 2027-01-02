//! Filesystem writes with restricted permissions and atomic replacement.
//!
//! Two concerns motivate this module:
//!
//! * Artifacts that may embed resolved secret values (the rendered sbatch
//!   script and the persisted job-state snapshot) must not be left
//!   group/world readable on shared HPC filesystems. [`write`] with
//!   `restricted = true` forces owner-only `0o600` on Unix.
//! * State files written from concurrent runs on a shared filesystem must not
//!   be observable in a torn, half-written state. [`write_atomic`] writes to a
//!   unique temporary file in the same directory and renames it into place.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Disambiguates concurrent temp files from the same process.
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Writes `contents` to `path`, truncating any existing file.
///
/// When `restricted` is true the file is created (and re-forced) with
/// owner-only `0o600` permissions on Unix, so secret-bearing artifacts are not
/// readable by other users on shared filesystems. On non-Unix targets
/// `restricted` has no effect.
pub(crate) fn write(
    path: impl AsRef<Path>,
    contents: impl AsRef<[u8]>,
    restricted: bool,
) -> io::Result<()> {
    let path = path.as_ref();
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

        let mut opts = fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        if restricted {
            opts.mode(0o600);
        }
        let mut file = opts.open(path)?;
        if restricted {
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        file.write_all(contents.as_ref())?;
        // Force the mode even if the file pre-existed with looser permissions,
        // since OpenOptions::mode only applies on creation.
        if restricted {
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = restricted;
        fs::write(path, contents)
    }
}

/// Opens `path` for appending (`O_CREAT | O_APPEND`), creating it with
/// owner-only `0o600` permissions and tightening any pre-existing file to
/// `0o600` on Unix.
///
/// Use this for append-only logs or JSONL records that may carry private
/// notes on shared filesystems. On non-Unix targets this opens with
/// `create(true).append(true)`.
pub(crate) fn open_append_owner_only(path: impl AsRef<Path>) -> io::Result<fs::File> {
    let path = path.as_ref();
    let mut opts = fs::OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // Force owner-only permissions even if the file pre-existed with looser
        // mode bits, since OpenOptions::mode only applies on creation.
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

/// Creates a new file at `path` and writes `contents`, refusing to replace or
/// follow any pre-existing entry.
///
/// This is the non-atomic counterpart to [`write_atomic`] for callers that
/// deliberately choose a unique destination path. `create_new` provides the
/// security boundary: a pre-planted regular file or symlink is rejected. When
/// `restricted` is true, the created file is forced to owner-only `0o600` on
/// Unix. A short write removes the newly created file before returning.
pub(crate) fn write_exclusive(
    path: impl AsRef<Path>,
    contents: impl AsRef<[u8]>,
    restricted: bool,
) -> io::Result<()> {
    use std::io::Write;

    let path = path.as_ref();
    let mut file = create_exclusive(path, AtomicFileMode::Restricted(restricted))?;
    if let Err(error) = file.write_all(contents.as_ref()) {
        drop(file);
        let _ = fs::remove_file(path);
        return Err(error);
    }
    Ok(())
}

/// Atomically writes `contents` to `path`.
///
/// Writes to a unique temporary file in the same directory and renames it over
/// the destination (rename within a directory is atomic on POSIX), so a
/// concurrent reader never observes a partially written file. When `restricted`
/// is true the temporary file — and therefore the destination — is `0o600`.
pub(crate) fn write_atomic(
    path: impl AsRef<Path>,
    contents: impl AsRef<[u8]>,
    restricted: bool,
) -> io::Result<()> {
    write_atomic_with_mode(
        path.as_ref(),
        contents,
        AtomicFileMode::Restricted(restricted),
    )
}

/// Atomically writes `contents` to `path`, preserving the existing file mode
/// when replacing a regular file on Unix.
///
/// This is useful for user-authored inputs such as compose files: a private
/// `0600` file must stay private after an atomic rewrite, while normal files
/// should keep their original readability. When `path` is a symlink, the
/// canonical target is updated atomically so the symlink itself and the
/// target's permissions are preserved (a dangling symlink returns an error
/// rather than silently replacing the link). If no destination exists,
/// `restricted_if_new` controls the creation mode just like [`write_atomic`].
pub(crate) fn write_atomic_preserving_mode(
    path: impl AsRef<Path>,
    contents: impl AsRef<[u8]>,
    restricted_if_new: bool,
) -> io::Result<()> {
    let path = path.as_ref();
    let target = match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => fs::canonicalize(path).map_err(|err| {
            io::Error::new(
                err.kind(),
                format!(
                    "cannot resolve symlink destination '{}': {err}",
                    path.display()
                ),
            )
        })?,
        _ => path.to_path_buf(),
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        if let Ok(meta) = fs::symlink_metadata(&target)
            && meta.file_type().is_file()
        {
            ensure_existing_destination_writable(&target)?;
            return write_atomic_with_mode(
                &target,
                contents,
                AtomicFileMode::Unix(meta.permissions().mode() & 0o777),
            );
        }
    }
    write_atomic(&target, contents, restricted_if_new)
}

/// Creates a new file at `dest` exclusively (`O_CREAT | O_EXCL`, refusing to
/// overwrite an existing file or follow a symlink), sets its Unix permissions
/// to match `source`'s mode (`mode & 0o777`, following symlinks on `source`
/// and falling back to `0o600`), writes `contents`, and syncs to disk.
pub(crate) fn write_new_file_matching_source_mode(
    source: &Path,
    dest: &Path,
    contents: &[u8],
) -> io::Result<()> {
    use std::io::Write;

    #[cfg(unix)]
    let mode = {
        use std::os::unix::fs::PermissionsExt;
        let unix_mode = fs::metadata(source)
            .map(|meta| meta.permissions().mode() & 0o777)
            .unwrap_or(0o600);
        AtomicFileMode::Unix(unix_mode)
    };
    #[cfg(not(unix))]
    let mode = {
        let _ = source;
        AtomicFileMode::Restricted(true)
    };

    let mut file = create_exclusive(dest, mode)?;
    if let Err(err) = file.write_all(contents).and_then(|()| file.sync_all()) {
        drop(file);
        let _ = fs::remove_file(dest);
        return Err(err);
    }
    Ok(())
}

#[cfg(unix)]
fn ensure_existing_destination_writable(path: &Path) -> io::Result<()> {
    // Atomic replacement checks writability on the parent directory, while the
    // old truncate-in-place path checked the destination file itself. Open the
    // destination for write without truncating so read-only modes or ACLs are
    // rejected before the rename swaps in a new inode.
    fs::OpenOptions::new().write(true).open(path).map(|_| ())
}

#[derive(Clone, Copy)]
enum AtomicFileMode {
    Restricted(bool),
    #[cfg(unix)]
    Unix(u32),
}

fn write_atomic_with_mode(
    path: &Path,
    contents: impl AsRef<[u8]>,
    mode: AtomicFileMode,
) -> io::Result<()> {
    // Create the temp file with O_EXCL semantics (`create_new`) so a symlink or
    // entry pre-planted at the temp path by another user on a shared filesystem
    // fails loudly instead of being followed/reused. Retry with a fresh suffix
    // on the rare collision.
    let mut last_err = None;
    for attempt in 0..16 {
        let tmp = unique_temp_path(path, attempt);
        match create_exclusive(&tmp, mode) {
            Ok(mut file) => {
                use std::io::Write;
                if let Err(err) = file
                    .write_all(contents.as_ref())
                    .and_then(|()| file.sync_all())
                {
                    drop(file);
                    let _ = fs::remove_file(&tmp);
                    return Err(err);
                }
                drop(file);
                return fs::rename(&tmp, path).inspect_err(|_| {
                    let _ = fs::remove_file(&tmp);
                });
            }
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                last_err = Some(err);
            }
            Err(err) => return Err(err),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            "could not create a unique temporary file",
        )
    }))
}

/// Creates `path` with O_CREAT|O_EXCL (refuses to follow a symlink or reuse an
/// existing entry), at `0o600` when `restricted` and `0o666` (umask-governed)
/// otherwise.
fn create_exclusive(path: &Path, mode: AtomicFileMode) -> io::Result<fs::File> {
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(match mode {
            AtomicFileMode::Restricted(true) => 0o600,
            AtomicFileMode::Restricted(false) => 0o666,
            AtomicFileMode::Unix(mode) => mode,
        });
    }
    #[cfg(not(unix))]
    {
        let AtomicFileMode::Restricted(_) = mode;
    }
    let file = opts.open(path)?;
    force_created_mode(&file, mode)?;
    Ok(file)
}

fn force_created_mode(file: &fs::File, mode: AtomicFileMode) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        match mode {
            AtomicFileMode::Restricted(true) => {
                file.set_permissions(fs::Permissions::from_mode(0o600))
            }
            AtomicFileMode::Restricted(false) => Ok(()),
            AtomicFileMode::Unix(mode) => file.set_permissions(fs::Permissions::from_mode(mode)),
        }
    }
    #[cfg(not(unix))]
    {
        let AtomicFileMode::Restricted(_) = mode;
        let _ = file;
        Ok(())
    }
}

/// Builds a unique temp path next to `path` (same directory, so the subsequent
/// rename is atomic rather than a cross-device copy). Combines the process id, a
/// per-process atomic counter, a sub-second time component, and the retry
/// attempt for collision resistance; the actual safety against symlink attacks
/// comes from the O_EXCL create in [`create_exclusive`].
fn unique_temp_path(path: &Path, attempt: u32) -> PathBuf {
    let pid = std::process::id();
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let mut name = path
        .file_name()
        .map(std::ffi::OsStr::to_os_string)
        .unwrap_or_default();
    name.push(format!(".tmp.{pid}.{n}.{nanos}.{attempt}"));
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(name),
        _ => PathBuf::from(name),
    }
}

/// Creates a unique, owner-only (`0o700` on Unix) temporary directory beneath
/// [`std::env::temp_dir`] using atomic `mkdir` semantics so pre-planted
/// symlinks or directories cannot be reused by another user.
pub(crate) fn create_private_temp_dir(prefix: &str) -> io::Result<PathBuf> {
    let base = std::env::temp_dir();
    let pid = std::process::id();
    let mut last_err = None;
    for attempt in 0..32u32 {
        let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        let candidate = base.join(format!("{prefix}{pid}-{n}-{nanos}-{attempt}"));
        let mut builder = fs::DirBuilder::new();
        builder.recursive(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&candidate) {
            Ok(()) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    fs::set_permissions(&candidate, fs::Permissions::from_mode(0o700))?;
                }
                return Ok(candidate);
            }
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                last_err = Some(err);
            }
            Err(err) => return Err(err),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        io::Error::new(
            io::ErrorKind::AlreadyExists,
            "could not create a unique private temporary directory",
        )
    }))
}

/// Advisory-lock mode for [`with_flock`] and [`acquire_flock_strict`].
#[derive(Clone, Copy, Debug)]
pub(crate) enum LockKind {
    /// Exclusive (write) lock — at most one holder.
    Exclusive,
}

/// RAII guard for a strictly acquired advisory file lock.
///
/// Unlike [`with_flock`], strict acquisition never proceeds unlocked: opening,
/// unsupported-lock, and timeout failures are returned to the caller. The lock
/// file is intentionally retained after the guard drops so every process keeps
/// locking the same inode.
#[derive(Debug)]
pub(crate) struct StrictFlockGuard {
    file: fs::File,
    #[cfg(not(unix))]
    _process_guard: std::sync::MutexGuard<'static, ()>,
}

/// Acquires a strict advisory lock, retrying until `timeout` expires.
///
/// On Unix this uses `flock(2)`. Other targets retain the stable lock file and
/// serialize callers within the current process; hpc-compose's shared-cluster
/// artifact export path runs on Unix, where the lock is process-wide.
pub(crate) fn acquire_flock_strict(
    lock_path: &Path,
    kind: LockKind,
    timeout: std::time::Duration,
) -> io::Result<StrictFlockGuard> {
    acquire_flock_strict_with_wait_notice(lock_path, kind, timeout, None)
}

/// Callback fired once when strict lock acquisition has been blocked for at
/// least `after`, so callers can explain an otherwise silent wait.
pub(crate) struct LockWaitNotice<'a> {
    pub(crate) after: std::time::Duration,
    pub(crate) notify: &'a dyn Fn(),
}

/// [`acquire_flock_strict`] with an optional one-shot notice once the lock has
/// been contended for `notice.after`. The wait also aborts early with
/// [`io::ErrorKind::Interrupted`] when the user presses Ctrl-C (see
/// [`crate::interrupt`]), so a 30-minute build-lock wait never traps the CLI.
pub(crate) fn acquire_flock_strict_with_wait_notice(
    lock_path: &Path,
    kind: LockKind,
    timeout: std::time::Duration,
    notice: Option<LockWaitNotice<'_>>,
) -> io::Result<StrictFlockGuard> {
    let mut opts = fs::OpenOptions::new();
    opts.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(lock_path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::io::AsRawFd;

        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        let operation = match kind {
            LockKind::Exclusive => libc::LOCK_EX,
        };
        let start = std::time::Instant::now();
        let mut notice = notice;
        loop {
            // SAFETY: `file` owns this valid descriptor for the guard lifetime.
            let result = unsafe { libc::flock(file.as_raw_fd(), operation | libc::LOCK_NB) };
            if result == 0 {
                return Ok(StrictFlockGuard { file });
            }
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            if error.raw_os_error() != Some(libc::EWOULDBLOCK) {
                return Err(error);
            }
            if crate::interrupt::is_interrupted() {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    format!("interrupted while waiting for lock {}", lock_path.display()),
                ));
            }
            let waited = start.elapsed();
            if waited >= timeout {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("timed out waiting for lock {}", lock_path.display()),
                ));
            }
            if notice.as_ref().is_some_and(|notice| waited >= notice.after)
                && let Some(notice) = notice.take()
            {
                (notice.notify)();
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    }
    #[cfg(not(unix))]
    {
        static PROCESS_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _ = (kind, timeout, notice);
        let process_guard = PROCESS_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        Ok(StrictFlockGuard {
            file,
            _process_guard: process_guard,
        })
    }
}

impl Drop for StrictFlockGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: the descriptor remains valid until this guard is dropped.
            unsafe {
                libc::flock(self.file.as_raw_fd(), libc::LOCK_UN);
            }
        }
    }
}

/// Runs `f` while holding an advisory `flock(2)` lock on the sidecar file
/// `lock_path`, then releases the lock.
///
/// `lock_path` must be a dedicated lock file (e.g. `<manifest>.json.lock`),
/// never the data file itself: callers that replace their data file via atomic
/// rename would otherwise lock a soon-discarded inode. The lock file is created
/// if absent and is intentionally **never removed** — unlinking it would let a
/// concurrent process lock a different inode and defeat the mutual exclusion.
///
/// The lock is **advisory and best-effort**:
/// * Acquisition is non-blocking with bounded retry up to `timeout`. If the
///   lock cannot be taken in time, `f` runs anyway *without* the lock rather
///   than hanging — a dead holder on a misbehaving filesystem must not wedge
///   the CLI.
/// * On platforms or filesystems where `flock` is unsupported (`ENOTSUP`,
///   `EOPNOTSUPP`, `ENOLCK` — common on some NFS/Lustre mounts) the lock is
///   skipped and `f` runs lock-free.
/// * The lock is released when the descriptor is dropped, including on panic or
///   process death, so it never leaks a stale lock.
///
/// Because `flock` is local-only on many network filesystems, this NARROWS but
/// does not eliminate a cross-node lost-update window; treat it as best effort,
/// not a cross-node guarantee.
///
/// `f` may return any error type; `with_flock` never substitutes an error of its
/// own (every lock failure degrades to running `f` directly), so the closure's
/// `Result` flows straight through.
/// Emits a one-line note when a lock could not be acquired, gated by
/// `HPC_COMPOSE_DEBUG_LOCKS` so the best-effort degradation is observable while
/// debugging without adding noise to normal runs (mirrors the
/// `HPC_COMPOSE_DEBUG_STAGING` convention used by the source-snapshot path).
fn debug_lock_note(lock_path: &Path, detail: &str) {
    if std::env::var_os("HPC_COMPOSE_DEBUG_LOCKS").is_some() {
        eprintln!("hpc-compose: lock {}: {detail}", lock_path.display());
    }
}

#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FlockErrorAction {
    RetryImmediate,
    RetryBackoff,
    DegradeUnlocked,
}

#[cfg(unix)]
fn classify_flock_errno(errno: Option<i32>) -> FlockErrorAction {
    match errno {
        Some(code) if code == libc::EINTR => FlockErrorAction::RetryImmediate,
        Some(code) if code == libc::EWOULDBLOCK => FlockErrorAction::RetryBackoff,
        _ => FlockErrorAction::DegradeUnlocked,
    }
}

pub(crate) fn with_flock<T, E>(
    lock_path: &Path,
    kind: LockKind,
    timeout: std::time::Duration,
    f: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;

        let mut opts = fs::OpenOptions::new();
        opts.read(true).write(true).create(true);
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        // If we cannot even open the lock file (e.g. an unwritable directory),
        // degrade to a lock-free run rather than failing the caller's work.
        let file = match opts.open(lock_path) {
            Ok(file) => file,
            Err(_) => return f(),
        };

        let op = match kind {
            LockKind::Exclusive => libc::LOCK_EX,
        };
        let fd = file.as_raw_fd();
        let start = std::time::Instant::now();
        let mut locked = false;
        loop {
            // SAFETY: `fd` is a valid descriptor owned by `file` for the whole
            // duration of this call.
            let rc = unsafe { libc::flock(fd, op | libc::LOCK_NB) };
            if rc == 0 {
                locked = true;
                break;
            }
            match classify_flock_errno(io::Error::last_os_error().raw_os_error()) {
                // Interrupted by a signal: retry immediately without degrading
                // to an unlocked critical section.
                FlockErrorAction::RetryImmediate => continue,
                // Held by someone else: retry with backoff until the deadline,
                // then degrade to a lock-free run.
                FlockErrorAction::RetryBackoff => {
                    if start.elapsed() >= timeout {
                        debug_lock_note(
                            lock_path,
                            "timed out waiting for the lock; proceeding unlocked (best-effort, may race a concurrent writer on a shared filesystem)",
                        );
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(25));
                }
                // flock unsupported on this filesystem/platform, or any other
                // error: skip locking entirely rather than fail the operation.
                FlockErrorAction::DegradeUnlocked => break,
            }
        }

        let result = f();

        if locked {
            // SAFETY: same valid descriptor. Best-effort explicit unlock; the
            // drop below would release it regardless.
            unsafe { libc::flock(fd, libc::LOCK_UN) };
        }
        drop(file);
        result
    }
    #[cfg(not(unix))]
    {
        let _ = (lock_path, kind, timeout);
        f()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_atomic_round_trips_contents() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("state.json");
        write_atomic(&path, b"{\"a\":1}", false).expect("write");
        assert_eq!(fs::read_to_string(&path).expect("read"), "{\"a\":1}");
        // Overwrite is also atomic and leaves no temp residue.
        write_atomic(&path, b"{\"a\":2}", false).expect("rewrite");
        assert_eq!(fs::read_to_string(&path).expect("read"), "{\"a\":2}");
        let leftover = fs::read_dir(dir.path())
            .expect("read_dir")
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .count();
        assert_eq!(leftover, 0, "no temp files should remain");
    }

    #[cfg(unix)]
    #[test]
    fn restricted_write_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("secret.sh");
        // Pre-create world-readable to prove the mode is forced down.
        fs::write(&path, b"old").expect("seed");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("seed mode");
        write(&path, b"secret", true).expect("write");
        let mode = fs::metadata(&path).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "restricted write must be owner-only");
    }

    #[cfg(unix)]
    #[test]
    fn open_append_owner_only_creates_and_tightens_to_0600() {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let created = dir.path().join("notes.jsonl");
        let mut file = open_append_owner_only(&created).expect("create append file");
        writeln!(file, "first").expect("write first");
        drop(file);
        let mode = fs::metadata(&created).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "newly created append file must be owner-only");

        let mut file = open_append_owner_only(&created).expect("reopen append file");
        writeln!(file, "second").expect("write second");
        drop(file);
        assert_eq!(
            fs::read_to_string(&created).expect("read"),
            "first\nsecond\n"
        );

        let preexisting = dir.path().join("loose.jsonl");
        fs::write(&preexisting, "existing\n").expect("seed");
        fs::set_permissions(&preexisting, fs::Permissions::from_mode(0o644)).expect("seed mode");
        let mut file = open_append_owner_only(&preexisting).expect("tighten append file");
        writeln!(file, "appended").expect("write appended");
        drop(file);
        let mode = fs::metadata(&preexisting)
            .expect("meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            mode, 0o600,
            "pre-existing append file must be tightened to 0o600"
        );
        assert_eq!(
            fs::read_to_string(&preexisting).expect("read"),
            "existing\nappended\n"
        );
    }

    #[cfg(unix)]
    #[test]
    fn restricted_exclusive_write_is_owner_only_and_refuses_existing_entries() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("secret.sh");
        write_exclusive(&path, b"secret", true).expect("exclusive write");
        let mode = fs::metadata(&path).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "restricted write must be owner-only");
        assert_eq!(
            write_exclusive(&path, b"replacement", true)
                .expect_err("existing file must be refused")
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(&path).expect("read original"), b"secret");

        let outside = dir.path().join("outside");
        fs::write(&outside, b"outside").expect("outside");
        let link = dir.path().join("planted-link");
        symlink(&outside, &link).expect("symlink");
        assert_eq!(
            write_exclusive(&link, b"replacement", true)
                .expect_err("symlink must be refused")
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(&outside).expect("read outside"), b"outside");
    }

    #[cfg(unix)]
    #[test]
    fn write_atomic_preserving_mode_keeps_private_destination_private() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("compose.yaml");
        fs::write(&path, b"old").expect("seed");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("seed mode");

        write_atomic_preserving_mode(&path, b"new", false).expect("rewrite");

        assert_eq!(fs::read(&path).expect("read"), b"new");
        let mode = fs::metadata(&path).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "existing private mode must survive rewrite");
    }

    #[cfg(unix)]
    #[test]
    fn write_atomic_preserving_mode_rejects_read_only_destination() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("compose.yaml");
        fs::write(&path, b"old").expect("seed");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).expect("read-only mode");

        let err =
            write_atomic_preserving_mode(&path, b"new", false).expect_err("read-only rejected");

        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(fs::read(&path).expect("read"), b"old");
        let mode = fs::metadata(&path).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o400, "rejected rewrite must leave mode unchanged");
    }

    #[test]
    fn with_flock_runs_closure_and_retains_lock_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let lock = dir.path().join("x.lock");
        let value = with_flock(
            &lock,
            LockKind::Exclusive,
            std::time::Duration::from_secs(1),
            || Ok::<_, std::io::Error>(42),
        )
        .expect("with_flock");
        assert_eq!(value, 42);
        assert!(
            lock.exists(),
            "lock file is created and intentionally retained"
        );
    }

    #[cfg(unix)]
    #[test]
    fn strict_flock_times_out_and_reuses_the_stable_inode() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let lock = dir.path().join("strict.lock");
        let first = acquire_flock_strict(
            &lock,
            LockKind::Exclusive,
            std::time::Duration::from_secs(1),
        )
        .expect("first lock");
        let inode = fs::metadata(&lock).expect("lock metadata").ino();

        let error = acquire_flock_strict(
            &lock,
            LockKind::Exclusive,
            std::time::Duration::from_millis(50),
        )
        .expect_err("second lock must time out");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        drop(first);

        let second = acquire_flock_strict(
            &lock,
            LockKind::Exclusive,
            std::time::Duration::from_secs(1),
        )
        .expect("lock after release");
        assert_eq!(fs::metadata(&lock).expect("lock metadata").ino(), inode);
        drop(second);
        assert!(lock.exists(), "stable lock inode must never be unlinked");
    }

    // Proves the exclusive lock serializes a concurrent read-modify-write on the
    // LOCAL filesystem. It deliberately proves nothing about NFS/Lustre, where
    // flock may be local-only or unsupported (see `with_flock` docs).
    #[cfg(unix)]
    #[test]
    fn with_flock_serializes_concurrent_writers() {
        use std::sync::Arc;

        let dir = tempfile::tempdir().expect("tempdir");
        let counter = Arc::new(dir.path().join("counter"));
        let lock = Arc::new(dir.path().join("counter.lock"));
        fs::write(&*counter, "0").expect("seed");

        let threads: Vec<_> = (0..8)
            .map(|_| {
                let counter = Arc::clone(&counter);
                let lock = Arc::clone(&lock);
                std::thread::spawn(move || {
                    with_flock(
                        &lock,
                        LockKind::Exclusive,
                        std::time::Duration::from_secs(10),
                        || {
                            let current: u64 = fs::read_to_string(&*counter)?
                                .trim()
                                .parse()
                                .expect("parse counter");
                            // Widen the race window so a missing lock corrupts it.
                            std::thread::yield_now();
                            fs::write(&*counter, (current + 1).to_string())?;
                            Ok::<(), std::io::Error>(())
                        },
                    )
                    .expect("with_flock");
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("join");
        }

        let total: u64 = fs::read_to_string(&*counter)
            .expect("read")
            .trim()
            .parse()
            .expect("parse");
        assert_eq!(total, 8, "exclusive flock must serialize read-modify-write");
    }

    #[test]
    #[cfg(unix)]
    fn write_atomic_replaces_symlinked_destination_without_clobbering_target() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().expect("tempdir");
        let outside = dir.path().join("outside");
        fs::write(&outside, b"old").expect("seed outside target");
        let dest = dir.path().join("state.json");
        symlink(&outside, &dest).expect("plant a symlink at the destination");

        write_atomic(&dest, b"new", false).expect("atomic write over a symlinked destination");

        // The rename replaced the symlink itself with a regular file ...
        let meta = fs::symlink_metadata(&dest).expect("dest metadata");
        assert!(
            !meta.file_type().is_symlink(),
            "destination must no longer be a symlink after write_atomic"
        );
        assert_eq!(fs::read(&dest).expect("read dest"), b"new");
        // ... and the symlink's former target was never followed/overwritten.
        assert_eq!(fs::read(&outside).expect("read outside"), b"old");
    }

    #[cfg(unix)]
    #[test]
    fn write_atomic_preserving_mode_follows_symlink_target_and_rejects_dangling_link() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let dir = tempfile::tempdir().expect("tempdir");
        let real_target = dir.path().join("real-compose.yaml");
        fs::write(&real_target, b"old").expect("seed target");
        fs::set_permissions(&real_target, fs::Permissions::from_mode(0o600)).expect("mode 0600");
        let link = dir.path().join("compose.yaml");
        symlink(&real_target, &link).expect("create symlink");

        write_atomic_preserving_mode(&link, b"updated", false).expect("update symlink target");

        assert!(
            fs::symlink_metadata(&link)
                .expect("link meta")
                .file_type()
                .is_symlink(),
            "symlink itself must be preserved"
        );
        assert_eq!(fs::read(&real_target).expect("read target"), b"updated");
        assert_eq!(
            fs::metadata(&real_target)
                .expect("target meta")
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "target file permissions must be preserved"
        );

        let dangling = dir.path().join("dangling.yaml");
        symlink(dir.path().join("does-not-exist.yaml"), &dangling).expect("dangling link");
        let err = write_atomic_preserving_mode(&dangling, b"nope", false)
            .expect_err("dangling symlink must error");
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        assert!(
            fs::symlink_metadata(&dangling)
                .expect("dangling meta")
                .file_type()
                .is_symlink(),
            "dangling symlink must not be silently replaced"
        );
    }

    #[cfg(unix)]
    #[test]
    fn write_new_file_matching_source_mode_copies_mode_follows_source_symlink_and_refuses_clobber()
    {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let dir = tempfile::tempdir().expect("tempdir");
        let source = dir.path().join("source.yaml");
        fs::write(&source, b"orig").expect("write source");
        fs::set_permissions(&source, fs::Permissions::from_mode(0o640)).expect("mode 0640");
        let source_link = dir.path().join("source-link.yaml");
        symlink(&source, &source_link).expect("symlink source");

        let dest = dir.path().join("backup.yaml");
        write_new_file_matching_source_mode(&source_link, &dest, b"copied")
            .expect("create new file matching source mode");
        assert_eq!(fs::read(&dest).expect("read dest"), b"copied");
        assert_eq!(
            fs::metadata(&dest).expect("dest meta").permissions().mode() & 0o777,
            0o640
        );

        // Must refuse to clobber an existing destination file.
        let clobber = write_new_file_matching_source_mode(&source, &dest, b"overwrite")
            .expect_err("existing dest must fail");
        assert_eq!(clobber.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&dest).expect("unchanged dest"), b"copied");

        // Missing source falls back to owner-only 0o600.
        let fallback_dest = dir.path().join("fallback.yaml");
        write_new_file_matching_source_mode(
            &dir.path().join("missing-source"),
            &fallback_dest,
            b"safe",
        )
        .expect("fallback mode write");
        assert_eq!(
            fs::metadata(&fallback_dest)
                .expect("fallback meta")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }

    #[cfg(unix)]
    #[test]
    fn with_flock_retries_on_eintr_instead_of_degrading_unlocked() {
        assert_eq!(
            classify_flock_errno(Some(libc::EINTR)),
            FlockErrorAction::RetryImmediate
        );
        assert_eq!(
            classify_flock_errno(Some(libc::EWOULDBLOCK)),
            FlockErrorAction::RetryBackoff
        );
        assert_eq!(
            classify_flock_errno(Some(libc::ENOTSUP)),
            FlockErrorAction::DegradeUnlocked
        );
    }

    #[cfg(unix)]
    #[test]
    fn acquire_flock_strict_with_wait_notice_notifies_once_before_timing_out() {
        use std::os::unix::io::AsRawFd;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().expect("tempdir");
        let lock_path = dir.path().join("contended.lock");
        let holder = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .expect("open lock holder");
        let rc = unsafe { libc::flock(holder.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        assert_eq!(rc, 0, "holder should acquire exclusive flock");

        let notices = AtomicUsize::new(0);
        let notify = || {
            notices.fetch_add(1, Ordering::SeqCst);
        };
        let err = acquire_flock_strict_with_wait_notice(
            &lock_path,
            LockKind::Exclusive,
            std::time::Duration::from_millis(80),
            Some(LockWaitNotice {
                after: std::time::Duration::from_millis(10),
                notify: &notify,
            }),
        )
        .expect_err("contended strict lock must time out");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(
            notices.load(Ordering::SeqCst),
            1,
            "wait notice must fire exactly once before timeout"
        );
        drop(holder);
    }

    #[cfg(unix)]
    #[test]
    fn with_flock_degrades_unlocked_on_contention_timeout_and_unopenable_lock() {
        use std::os::unix::io::AsRawFd;

        let dir = tempfile::tempdir().expect("tempdir");
        let lock_path = dir.path().join("best-effort.lock");
        let holder = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .expect("open lock holder");
        let rc = unsafe { libc::flock(holder.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        assert_eq!(rc, 0, "holder should acquire exclusive flock");

        let value = with_flock(
            &lock_path,
            LockKind::Exclusive,
            std::time::Duration::from_millis(20),
            || Ok::<_, io::Error>("degraded-unlocked"),
        )
        .expect("with_flock must degrade unlocked on timeout");
        assert_eq!(value, "degraded-unlocked");
        drop(holder);

        // Unopenable lock path (missing parent directory) also degrades unlocked.
        let unopenable = dir.path().join("no-such-dir/x.lock");
        let degraded = with_flock(
            &unopenable,
            LockKind::Exclusive,
            std::time::Duration::from_millis(20),
            || Ok::<_, io::Error>(99),
        )
        .expect("with_flock degrades when lock file cannot be opened");
        assert_eq!(degraded, 99);
    }

    #[cfg(unix)]
    #[test]
    fn write_atomic_preserving_mode_handles_0o640_new_file_and_private_temp_dir() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");

        // Existing 0o640 regular file retains 0o640 after atomic rewrite.
        let group_file = dir.path().join("group.yaml");
        fs::write(&group_file, b"v1").expect("seed");
        fs::set_permissions(&group_file, fs::Permissions::from_mode(0o640)).expect("mode 0640");
        write_atomic_preserving_mode(&group_file, b"v2", false).expect("rewrite 0640");
        assert_eq!(fs::read(&group_file).expect("read"), b"v2");
        assert_eq!(
            fs::metadata(&group_file)
                .expect("meta")
                .permissions()
                .mode()
                & 0o777,
            0o640
        );

        // Non-existent destination uses restricted_if_new=true -> 0o600.
        let fresh = dir.path().join("fresh.yaml");
        write_atomic_preserving_mode(&fresh, b"secret", true).expect("write fresh");
        assert_eq!(
            fs::metadata(&fresh).expect("meta").permissions().mode() & 0o777,
            0o600
        );

        // create_private_temp_dir produces distinct owner-only 0o700 directories.
        let d1 = create_private_temp_dir("hpc-compose-sec-test-").expect("private dir 1");
        let d2 = create_private_temp_dir("hpc-compose-sec-test-").expect("private dir 2");
        assert_ne!(d1, d2);
        assert!(d1.is_dir());
        assert_eq!(
            fs::metadata(&d1).expect("d1 meta").permissions().mode() & 0o777,
            0o700
        );
        let _ = fs::remove_dir_all(&d1);
        let _ = fs::remove_dir_all(&d2);

        // Relative filename-only path exercises unique_temp_path fallback parent branch.
        let tmp_name = unique_temp_path(Path::new("state.json"), 0);
        assert!(tmp_name.to_string_lossy().starts_with("state.json.tmp."));
    }

    #[test]
    fn write_atomic_and_private_temp_dir_report_errors_and_clean_up_temp_files() {
        let dir = tempfile::tempdir().expect("tempdir");

        // Renaming a regular temp file over an existing directory fails and removes the temp file.
        let existing_dir = dir.path().join("existing-dir");
        fs::create_dir(&existing_dir).expect("create dir");
        fs::write(existing_dir.join("keep"), b"x").expect("seed dir");
        assert!(write_atomic(&existing_dir, b"data", false).is_err());
        let leftover = fs::read_dir(dir.path())
            .expect("read_dir")
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .count();
        assert_eq!(leftover, 0, "failed rename must clean up temp file");

        // Missing parent directory surfaces NotFound without colliding/retrying.
        let missing = dir.path().join("no-such-parent/state.json");
        let err = write_atomic(&missing, b"data", true).expect_err("missing parent must fail");
        assert_eq!(err.kind(), io::ErrorKind::NotFound);

        // Non-restricted write and write_exclusive succeed cleanly.
        let plain = dir.path().join("plain.txt");
        write(&plain, b"plain", false).expect("plain write");
        assert_eq!(fs::read(&plain).expect("read plain"), b"plain");
        let excl = dir.path().join("excl.txt");
        write_exclusive(&excl, b"excl", false).expect("plain exclusive write");
        assert_eq!(fs::read(&excl).expect("read excl"), b"excl");

        // Prefix containing a nonexistent parent segment surfaces an immediate mkdir error.
        let dir_err = create_private_temp_dir("hpc-compose-missing-parent-dir/prefix-")
            .expect_err("missing parent segment must fail");
        assert_eq!(dir_err.kind(), io::ErrorKind::NotFound);
    }

    #[cfg(unix)]
    #[test]
    fn acquire_flock_strict_with_wait_notice_aborts_when_interrupted() {
        use std::os::unix::io::AsRawFd;

        let dir = tempfile::tempdir().expect("tempdir");
        let lock_path = dir.path().join("interrupted.lock");
        let holder = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .expect("open lock holder");
        let rc = unsafe { libc::flock(holder.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        assert_eq!(rc, 0, "holder should acquire exclusive flock");

        let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();
        let err = acquire_flock_strict_with_wait_notice(
            &lock_path,
            LockKind::Exclusive,
            std::time::Duration::from_secs(5),
            None,
        )
        .expect_err("interrupted wait must abort");
        assert_eq!(err.kind(), io::ErrorKind::Interrupted);
        assert!(
            err.to_string()
                .contains("interrupted while waiting for lock"),
            "{err}"
        );
        drop(holder);
    }

    #[cfg(unix)]
    #[test]
    fn with_flock_emits_debug_note_when_env_is_set() {
        use std::os::unix::io::AsRawFd;

        struct EnvRestore {
            previous: Option<std::ffi::OsString>,
        }
        impl Drop for EnvRestore {
            fn drop(&mut self) {
                // SAFETY: caller holds `crate::test_support::env_lock()`.
                unsafe {
                    match self.previous.take() {
                        Some(val) => std::env::set_var("HPC_COMPOSE_DEBUG_LOCKS", val),
                        None => std::env::remove_var("HPC_COMPOSE_DEBUG_LOCKS"),
                    }
                }
            }
        }

        let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = EnvRestore {
            previous: std::env::var_os("HPC_COMPOSE_DEBUG_LOCKS"),
        };
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var("HPC_COMPOSE_DEBUG_LOCKS", "1");
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let lock_path = dir.path().join("debug-note.lock");
        let holder = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .expect("open lock holder");
        let rc = unsafe { libc::flock(holder.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        assert_eq!(rc, 0, "holder should acquire exclusive flock");

        let value = with_flock(
            &lock_path,
            LockKind::Exclusive,
            std::time::Duration::from_millis(15),
            || Ok::<_, io::Error>(7),
        )
        .expect("with_flock degrades unlocked with debug note");
        assert_eq!(value, 7);
        drop(holder);
    }
}
