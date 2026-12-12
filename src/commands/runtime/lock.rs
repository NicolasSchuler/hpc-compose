use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::job::{lifecycle::pid_is_running, repository::metadata_root_for};
use sha2::{Digest, Sha256};

#[derive(Debug)]
pub(super) struct UpInvocationLock {
    path: Option<PathBuf>,
}

pub(super) struct UpInvocationReclaimLock {
    path: PathBuf,
}

impl Drop for UpInvocationLock {
    fn drop(&mut self) {
        if let Some(path) = &self.path {
            let _ = fs::remove_file(path);
        }
    }
}

impl Drop for UpInvocationReclaimLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Computes the deterministic lock-file path for a compose file's `up`
/// invocation lock. The name is the SHA-256 of the canonical compose path so
/// distinct specs never collide on the same lock.
pub(super) fn up_invocation_lock_path(compose_file: &Path) -> PathBuf {
    let canonical = fs::canonicalize(compose_file).unwrap_or_else(|_| compose_file.to_path_buf());
    let mut digest = Sha256::new();
    digest.update(canonical.to_string_lossy().as_bytes());
    let hash = hex::encode(digest.finalize());
    metadata_root_for(compose_file)
        .join("locks")
        .join(format!("{hash}.up.lock"))
}

pub(super) fn up_invocation_reclaim_lock_path(lock_path: &Path) -> PathBuf {
    let file_name = lock_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "up.lock".to_string());
    lock_path.with_file_name(format!("{file_name}.reclaim"))
}

pub(super) fn normalize_up_invocation_host(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('.');
    if trimmed.is_empty()
        || trimmed == "127.0.0.1"
        || trimmed == "::1"
        || trimmed.eq_ignore_ascii_case("localhost")
    {
        return None;
    }
    Some(trimmed.to_ascii_lowercase())
}

pub(super) fn current_up_invocation_host() -> Option<String> {
    #[cfg(unix)]
    {
        let mut buffer = [0u8; 256];
        let rc =
            unsafe { libc::gethostname(buffer.as_mut_ptr().cast::<libc::c_char>(), buffer.len()) };
        if rc == 0 {
            let len = buffer
                .iter()
                .position(|byte| *byte == 0)
                .unwrap_or(buffer.len());
            if let Ok(name) = std::str::from_utf8(&buffer[..len])
                && let Some(host) = normalize_up_invocation_host(name)
            {
                return Some(host);
            }
        }
    }

    env::var("HOSTNAME")
        .ok()
        .and_then(|name| normalize_up_invocation_host(&name))
}

/// Returns `true` when an existing lock file's recorded process is provably no
/// longer running on this host, meaning a previous local `up` crashed or was
/// interrupted before its [`Drop`] could remove the lock. Returns `false` when
/// the holder is alive, belongs to a different host, or liveness cannot be
/// determined (missing/unparseable pid or host), so an undecidable lock is never
/// reclaimed out from under a live process.
pub(super) fn up_invocation_lock_is_stale(existing: &str) -> bool {
    let Some(current_host) = current_up_invocation_host() else {
        return false;
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(existing) else {
        return false;
    };
    let Some(lock_host) = value
        .get("host")
        .and_then(serde_json::Value::as_str)
        .and_then(normalize_up_invocation_host)
    else {
        return false;
    };
    if lock_host != current_host {
        return false;
    }
    value
        .get("pid")
        .and_then(serde_json::Value::as_u64)
        .and_then(|pid| u32::try_from(pid).ok())
        .is_some_and(|pid| !pid_is_running(pid))
}

pub(super) fn try_acquire_up_invocation_reclaim_lock(
    lock_path: &Path,
) -> Result<Option<UpInvocationReclaimLock>> {
    let reclaim_path = up_invocation_reclaim_lock_path(lock_path);
    match OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&reclaim_path)
    {
        Ok(_) => Ok(Some(UpInvocationReclaimLock { path: reclaim_path })),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(None),
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => Ok(None),
        Err(err) => {
            Err(err).with_context(|| format!("failed to create {}", reclaim_path.display()))
        }
    }
}

pub(super) fn reclaim_stale_up_invocation_lock(lock_path: &Path, expected: &str) -> Result<bool> {
    let Some(_guard) = try_acquire_up_invocation_reclaim_lock(lock_path)? else {
        return Ok(false);
    };
    let current = match fs::read_to_string(lock_path) {
        Ok(current) => current,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(_) => return Ok(false),
    };
    if current != expected || !up_invocation_lock_is_stale(&current) {
        return Ok(false);
    }
    fs::remove_file(lock_path).with_context(|| {
        format!(
            "failed to remove stale up invocation lock {}",
            lock_path.display()
        )
    })?;
    Ok(true)
}

pub(super) fn acquire_up_invocation_lock(compose_file: &Path) -> Result<UpInvocationLock> {
    let canonical = fs::canonicalize(compose_file).unwrap_or_else(|_| compose_file.to_path_buf());
    let lock_dir = metadata_root_for(compose_file).join("locks");
    if let Err(err) = fs::create_dir_all(&lock_dir) {
        hpc_compose::diagnostics::warn(format!(
            "concurrent up protection unavailable because {} could not be created: {err}",
            lock_dir.display()
        ));
        return Ok(UpInvocationLock { path: None });
    }
    let path = up_invocation_lock_path(compose_file);
    let command = env::args_os()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join(" ");
    let content = serde_json::json!({
        "pid": std::process::id(),
        "host": current_up_invocation_host(),
        "command": command,
        "compose_path": canonical,
        "created_at_unix": crate::time_util::unix_timestamp_now(),
    });
    // Try once; if a lock already exists for a dead process, reclaim it and try
    // again exactly once. A second `AlreadyExists` means a live competitor won
    // the race after we reclaimed, so we bail rather than loop.
    for attempt in 0..2 {
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(mut file) => {
                writeln!(
                    file,
                    "{}",
                    crate::output::to_pretty_json(&content)
                        .context("failed to serialize lock file")?
                )
                .with_context(|| format!("failed to write {}", path.display()))?;
                return Ok(UpInvocationLock { path: Some(path) });
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                let existing =
                    fs::read_to_string(&path).unwrap_or_else(|_| "<unreadable>".to_string());
                if attempt == 0 && up_invocation_lock_is_stale(&existing) {
                    // Stale lock from a crashed/interrupted local `up`: remove
                    // it only if we win the reclaim sidecar and the file still
                    // contains the same owner record we inspected above.
                    if reclaim_stale_up_invocation_lock(&path, &existing)? {
                        continue;
                    }
                }
                bail!(
                    "another hpc-compose up appears to be running for {}; lock file: {}; existing lock: {}; if this process is gone, remove the lock file and retry",
                    compose_file.display(),
                    path.display(),
                    existing.trim()
                );
            }
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                hpc_compose::diagnostics::warn(format!(
                    "concurrent up protection unavailable because {} could not be created: {err}",
                    path.display()
                ));
                return Ok(UpInvocationLock { path: None });
            }
            Err(err) => {
                return Err(err).with_context(|| format!("failed to create {}", path.display()));
            }
        }
    }
    unreachable!("up invocation lock acquisition retries at most once");
}
