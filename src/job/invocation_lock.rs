//! `O_CREAT|O_EXCL` invocation locking preventing concurrent `up` / `dev` /
//! `test` submissions against the same Compose spec, with safe stale-lock
//! reclamation gated by same-host PID liveness and a reclaim sidecar.

use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};

use crate::platform::{current_hostname_normalized, normalize_hostname};
use crate::process_probe::pid_is_running;

use super::record::metadata_root_for;

/// RAII guard for a per-spec `up` invocation lock file.
#[derive(Debug)]
pub(crate) struct UpInvocationLock {
    path: Option<PathBuf>,
}

struct UpInvocationReclaimLock {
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
#[must_use]
pub(crate) fn up_invocation_lock_path(compose_file: &Path) -> PathBuf {
    let canonical = fs::canonicalize(compose_file).unwrap_or_else(|_| compose_file.to_path_buf());
    let mut digest = Sha256::new();
    digest.update(canonical.to_string_lossy().as_bytes());
    let hash = hex::encode(digest.finalize());
    metadata_root_for(compose_file)
        .join("locks")
        .join(format!("{hash}.up.lock"))
}

/// Companion sidecar path serializing stale-lock reclamation attempts.
#[must_use]
pub(crate) fn up_invocation_reclaim_lock_path(lock_path: &Path) -> PathBuf {
    let file_name = lock_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "up.lock".to_string());
    lock_path.with_file_name(format!("{file_name}.reclaim"))
}

/// Returns `true` when an existing lock file's recorded process is provably no
/// longer running on this host, meaning a previous local `up` crashed or was
/// interrupted before its [`Drop`] could remove the lock. Returns `false` when
/// the holder is alive, belongs to a different host, or liveness cannot be
/// determined (missing/unparseable pid or host), so an undecidable lock is never
/// reclaimed out from under a live process.
#[must_use]
pub(crate) fn up_invocation_lock_is_stale(existing: &str) -> bool {
    let Some(current_host) = current_hostname_normalized() else {
        return false;
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(existing) else {
        return false;
    };
    let Some(lock_host) = value
        .get("host")
        .and_then(serde_json::Value::as_str)
        .and_then(normalize_hostname)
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

fn try_acquire_up_invocation_reclaim_lock(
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

/// Atomically removes a stale lock file only after winning the reclaim sidecar
/// and re-verifying that the file still matches `expected` and remains stale.
pub(crate) fn reclaim_stale_up_invocation_lock(lock_path: &Path, expected: &str) -> Result<bool> {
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

/// Acquires an exclusive invocation lock for `compose_file`, reclaiming a
/// provably stale same-host lock at most once.
pub(crate) fn acquire_up_invocation_lock(compose_file: &Path) -> Result<UpInvocationLock> {
    let canonical = fs::canonicalize(compose_file).unwrap_or_else(|_| compose_file.to_path_buf());
    let lock_dir = metadata_root_for(compose_file).join("locks");
    if let Err(err) = fs::create_dir_all(&lock_dir) {
        crate::diagnostics::warn(format!(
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
        "host": current_hostname_normalized(),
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
                    serde_json::to_string_pretty(&content)
                        .context("failed to serialize lock file")?
                )
                .with_context(|| format!("failed to write {}", path.display()))?;
                return Ok(UpInvocationLock { path: Some(path) });
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                let existing =
                    fs::read_to_string(&path).unwrap_or_else(|_| "<unreadable>".to_string());
                if attempt == 0
                    && up_invocation_lock_is_stale(&existing)
                    && reclaim_stale_up_invocation_lock(&path, &existing)?
                {
                    continue;
                }
                bail!(
                    "another hpc-compose up appears to be running for {}; lock file: {}; existing lock: {}; if this process is gone, remove the lock file and retry",
                    compose_file.display(),
                    path.display(),
                    existing.trim()
                );
            }
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                crate::diagnostics::warn(format!(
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

#[cfg(test)]
mod tests {
    use super::*;

    fn plant_lock(compose: &Path, pid: u32, host: Option<&str>) -> PathBuf {
        let path = up_invocation_lock_path(compose);
        fs::create_dir_all(path.parent().expect("lock parent")).expect("create lock dir");
        let content = serde_json::json!({
            "pid": pid,
            "host": host,
            "command": "hpc-compose up",
            "compose_path": compose,
            "created_at_unix": 0,
        });
        fs::write(
            &path,
            serde_json::to_string_pretty(&content).expect("serialize lock"),
        )
        .expect("write lock");
        path
    }

    #[test]
    fn invocation_lock_reclaims_stale_same_host_pid_and_blocks_live_holder() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        fs::write(&compose, "name: lock-test\n").expect("compose");
        let host = current_hostname_normalized().expect("test host");

        assert!(up_invocation_lock_is_stale(
            &serde_json::json!({ "pid": u32::MAX, "host": &host }).to_string()
        ));
        assert!(!up_invocation_lock_is_stale(
            &serde_json::json!({ "pid": u32::MAX, "host": format!("{host}-foreign") }).to_string()
        ));
        assert!(!up_invocation_lock_is_stale(
            &serde_json::json!({ "pid": std::process::id(), "host": &host }).to_string()
        ));
        assert!(!up_invocation_lock_is_stale("not json"));

        let lock_path = plant_lock(&compose, u32::MAX, Some(&host));
        let guard = acquire_up_invocation_lock(&compose).expect("reclaim stale lock");
        assert!(lock_path.exists());
        assert!(
            acquire_up_invocation_lock(&compose)
                .expect_err("live holder must block")
                .to_string()
                .contains("another hpc-compose up appears to be running")
        );
        drop(guard);
        assert!(!lock_path.exists());

        // Competitor replacing owner before reclaim prevents removing live owner.
        let lock_path = plant_lock(&compose, u32::MAX, Some(&host));
        let stale_body = fs::read_to_string(&lock_path).expect("stale body");
        plant_lock(&compose, std::process::id(), Some(&host));
        assert!(!reclaim_stale_up_invocation_lock(&lock_path, &stale_body).expect("reclaim"));
        assert!(lock_path.exists());
        assert!(!up_invocation_reclaim_lock_path(&lock_path).exists());

        // Missing file during reclaim counts as already cleared.
        let missing = tmp.path().join("missing.up.lock");
        assert!(reclaim_stale_up_invocation_lock(&missing, &stale_body).expect("missing reclaim"));
    }
}
