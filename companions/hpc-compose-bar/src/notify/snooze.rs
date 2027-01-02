//! Private, locked, symlink-safe snooze annotation writer for local job
//! directories (`<job_root>/annotations.jsonl`).

use std::fs;
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};

use crate::fs_lock::{ensure_private_dir, lock_file_exclusive, open_private_append};
use crate::sanitize::validate_job_id;

/// Validates that `job_root` is a safe directory path for writing
/// `annotations.jsonl`: non-empty, free of control characters and `..`
/// traversal components, and (if already present) a real directory rather than
/// a symlink or non-directory entry. Returns `true` if `job_root` already
/// exists on disk.
fn validate_snooze_job_root(job_root: &Path) -> Result<bool> {
    if job_root.as_os_str().is_empty() {
        bail!("job_root must not be empty");
    }
    if job_root.to_string_lossy().chars().any(char::is_control) {
        bail!("job_root contains control characters");
    }
    if job_root
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        bail!(
            "job_root {} must not contain '..' path traversal components",
            job_root.display()
        );
    }
    let normalized: PathBuf = job_root.components().collect();
    match fs::symlink_metadata(&normalized) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                bail!("refusing to follow symlink job_root {}", job_root.display());
            }
            if !meta.file_type().is_dir() {
                bail!("job_root {} is not a directory", job_root.display());
            }
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => {
            Err(err).with_context(|| format!("failed to inspect job_root {}", job_root.display()))
        }
    }
}

/// Appends a non-authoritative `snooze` record to `<job_root>/annotations.jsonl`
/// matching `schema/annotations.schema.json` (version 1).
///
/// Validates `job_id` and `job_root`, refuses symlinks and non-regular files,
/// creates/tightens `annotations.jsonl` to owner-only `0o600` permissions, and
/// serializes appends under an exclusive advisory `flock`.
pub fn record_snooze_annotation(
    job_root: &Path,
    job_id: &str,
    now_unix: u64,
    snooze_until_unix: u64,
) -> Result<()> {
    validate_job_id(job_id)?;
    let job_root_exists = validate_snooze_job_root(job_root)?;
    if !job_root_exists {
        ensure_private_dir(job_root)?;
    }

    let ann_path = job_root.join("annotations.jsonl");
    match fs::symlink_metadata(&ann_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                bail!(
                    "refusing to append snooze annotation through symlink {}",
                    ann_path.display()
                );
            }
            if !meta.file_type().is_file() {
                bail!(
                    "refusing to append snooze annotation to non-regular path {}",
                    ann_path.display()
                );
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err).with_context(|| format!("failed to inspect {}", ann_path.display()));
        }
    }

    let rec = serde_json::json!({
        "schema_version": 1,
        "id": format!("snooze-{job_id}-{now_unix}"),
        "created_at_unix": now_unix,
        "author": "hpc-compose-bar",
        "kind": "snooze",
        "summary": "Operator snoozed ambient alerts for this job.",
        "provenance": "declared",
        "snooze_until_unix": snooze_until_unix,
    });
    let mut line = serde_json::to_string(&rec)?;
    line.push('\n');

    let mut f = open_private_append(&ann_path)
        .with_context(|| format!("failed to open {}", ann_path.display()))?;
    lock_file_exclusive(&f, &ann_path, "annotations lock")?;
    let meta = f
        .metadata()
        .with_context(|| format!("failed to inspect open {}", ann_path.display()))?;
    if !meta.file_type().is_file() {
        bail!(
            "refusing to append snooze annotation to non-regular file {}",
            ann_path.display()
        );
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        f.set_permissions(fs::Permissions::from_mode(0o600))
            .with_context(|| format!("failed to set 0600 permissions on {}", ann_path.display()))?;
    }
    f.write_all(line.as_bytes()).with_context(|| {
        format!(
            "failed to append snooze annotation to {}",
            ann_path.display()
        )
    })?;
    f.sync_data()
        .with_context(|| format!("failed to sync {}", ann_path.display()))?;
    Ok(())
}
