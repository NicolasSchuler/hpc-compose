//! Mutable login-node staged-input CAS publication and completion protocol.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use super::{
    STAGED_COMPLETE_MARKER, StagedInputAction, StagedInputKind, StagedInputProof, StagedInputSpec,
    dataset_cache_key, manifest, staged_input_dir, staged_input_manifest_kind,
};

const STAGED_COMPLETION_VERSION: u32 = 1;
static STAGING_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(in crate::cache) struct StagedInputCompletion {
    format_version: u32,
    pub(in crate::cache) kind: StagedInputKind,
    pub(in crate::cache) cache_key: String,
    pub(in crate::cache) uri: String,
    pub(in crate::cache) revision: Option<String>,
    pub(in crate::cache) content_digest: Option<String>,
}

impl StagedInputCompletion {
    fn new(spec: &StagedInputSpec, cache_key: &str, proof: &StagedInputProof) -> Self {
        Self {
            format_version: STAGED_COMPLETION_VERSION,
            kind: spec.kind,
            cache_key: cache_key.to_string(),
            uri: spec.uri.clone(),
            revision: spec.revision.clone(),
            content_digest: proof.content_digest.clone(),
        }
    }

    fn matches(&self, spec: &StagedInputSpec, cache_key: &str) -> bool {
        self.format_version == STAGED_COMPLETION_VERSION
            && self.kind == spec.kind
            && self.cache_key == cache_key
            && self.uri == spec.uri
            && self.revision == spec.revision
    }
}

fn completion_marker_path(staged_dir: &Path) -> PathBuf {
    staged_dir.join(STAGED_COMPLETE_MARKER)
}

pub(super) fn read_staged_completion(staged_dir: &Path) -> Result<Option<StagedInputCompletion>> {
    let marker = completion_marker_path(staged_dir);
    let raw = match fs::read_to_string(&marker) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err).context(format!("failed to read {}", marker.display())),
    };
    serde_json::from_str(&raw)
        .map(Some)
        .context(format!("failed to parse {}", marker.display()))
}

fn write_staged_completion(staged_dir: &Path, completion: &StagedInputCompletion) -> Result<()> {
    let marker = completion_marker_path(staged_dir);
    let raw = serde_json::to_vec_pretty(completion)
        .context("failed to serialize staged-input completion record")?;
    crate::secure_io::write_atomic(&marker, raw, false)
        .context(format!("failed to write {}", marker.display()))
}

fn refresh_tracking_manifest(staged_dir: &Path, completion: &StagedInputCompletion) -> Result<()> {
    manifest::upsert(
        staged_dir,
        staged_input_manifest_kind(completion.kind),
        &completion.cache_key,
        &completion.uri,
        completion.revision.as_deref(),
        completion.content_digest.as_deref(),
    )
    .context("failed to refresh staged-input manifest")?;
    Ok(())
}

fn load_valid_completion(
    staged_dir: &Path,
    spec: &StagedInputSpec,
    key: &str,
) -> Result<Option<StagedInputCompletion>> {
    let Some(completion) = read_staged_completion(staged_dir)? else {
        return Ok(None);
    };
    if !completion.matches(spec, key) {
        anyhow::bail!(
            "staged directory {} has completion metadata for a different input",
            staged_dir.display()
        );
    }
    Ok(Some(completion))
}

/// Migrates a pre-completion-record entry whose sibling manifest is still
/// present. This keeps existing caches reusable while ensuring subsequent
/// reuse no longer depends on the sibling sidecar's presence.
fn migrate_legacy_completion(
    staged_dir: &Path,
    spec: &StagedInputSpec,
    key: &str,
) -> Result<Option<StagedInputCompletion>> {
    let sidecar = manifest::sidecar_path_for_staged_kind(staged_dir, spec.kind);
    let Some(manifest) = manifest::read_if_exists(&sidecar)? else {
        return Ok(None);
    };
    if manifest.kind != staged_input_manifest_kind(spec.kind)
        || manifest.cache_key != key
        || manifest.uri.as_deref() != Some(spec.uri.as_str())
        || manifest.revision != spec.revision
    {
        anyhow::bail!(
            "legacy staged-input manifest {} does not match its expected cache key",
            sidecar.display()
        );
    }
    let completion = StagedInputCompletion {
        format_version: STAGED_COMPLETION_VERSION,
        kind: spec.kind,
        cache_key: key.to_string(),
        uri: spec.uri.clone(),
        revision: spec.revision.clone(),
        content_digest: manifest.content_digest,
    };
    write_staged_completion(staged_dir, &completion)?;
    Ok(Some(completion))
}

pub(super) fn ensure_staged_input(
    cache_dir: &Path,
    spec: &StagedInputSpec,
    materialize: impl FnOnce(&Path) -> Result<StagedInputProof>,
) -> Result<(PathBuf, StagedInputAction)> {
    let kind = spec.kind;
    let key = dataset_cache_key(spec);
    let dir = staged_input_dir(cache_dir, kind, &key);

    let existing = match load_valid_completion(&dir, spec, &key)? {
        Some(completion) => Some(completion),
        None => migrate_legacy_completion(&dir, spec, &key)?,
    };
    if let Some(completion) = existing {
        refresh_tracking_manifest(&dir, &completion)?;
        return Ok((dir, StagedInputAction::Reused));
    }

    // A final directory without completion metadata may belong to a legacy
    // writer between its directory rename and sidecar write. Never delete or
    // replace it based only on the sibling sidecar being absent.
    if dir.exists() {
        anyhow::bail!(
            "staged directory {} exists without valid completion metadata; refusing to replace a possibly concurrent publication",
            dir.display()
        );
    }

    let parent = dir
        .parent()
        .context("staged-input directory has no parent")?;
    fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;

    let temp = unique_temp_dir(&dir);
    fs::create_dir(&temp).context(format!("failed to create temp dir {}", temp.display()))?;

    // Materialize into the temp dir; on any failure, clean it up so a retry
    // starts fresh.
    let proof = match materialize(&temp) {
        Ok(proof) => proof,
        Err(err) => {
            let _ = fs::remove_dir_all(&temp);
            return Err(err.context("staged-input materialization failed"));
        }
    };
    let completion = StagedInputCompletion::new(spec, &key, &proof);
    if let Err(err) = write_staged_completion(&temp, &completion) {
        let _ = fs::remove_dir_all(&temp);
        return Err(err);
    }

    // Atomic publish. Any rename failure caused by a concurrent winner is a
    // benign reuse only after validating the winner's in-directory record.
    match rename_dir_noreplace(&temp, &dir) {
        Ok(()) => {}
        Err(err) if dir.exists() => {
            let _ = fs::remove_dir_all(&temp);
            if let Some(winner) = load_valid_completion(&dir, spec, &key)? {
                refresh_tracking_manifest(&dir, &winner)?;
                return Ok((dir, StagedInputAction::Reused));
            }
            return Err(err).context(format!(
                "failed to publish staged dir {}; destination exists without valid completion metadata",
                dir.display()
            ));
        }
        Err(err) => {
            let _ = fs::remove_dir_all(&temp);
            return Err(err).context(format!("failed to publish staged dir {}", dir.display()));
        }
    }

    // Always derive the rebuildable sidecar from the generation that actually
    // won publication, never from a losing builder's local proof.
    let published = load_valid_completion(&dir, spec, &key)?
        .context("published staged-input directory has no completion record")?;
    refresh_tracking_manifest(&dir, &published)?;

    Ok((dir, StagedInputAction::Built))
}

/// Atomically publishes a staged directory without replacing an existing path.
///
/// hpc-compose runs on macOS login clients and Linux compute environments. Both
/// provide an atomic no-replace rename operation; failing that operation is
/// safer than falling back to a check-then-rename sequence that can clobber a
/// concurrent publication.
#[cfg(target_vendor = "apple")]
fn rename_dir_noreplace(source: &Path, destination: &Path) -> std::io::Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let source = CString::new(source.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
    let destination = CString::new(destination.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
    // SAFETY: both paths are valid NUL-terminated C strings for the duration of
    // the call. RENAME_EXCL makes publication fail when any destination exists.
    let result =
        unsafe { libc::renamex_np(source.as_ptr(), destination.as_ptr(), libc::RENAME_EXCL) };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(target_os = "linux")]
fn rename_dir_noreplace(source: &Path, destination: &Path) -> std::io::Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let source = CString::new(source.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
    let destination = CString::new(destination.as_os_str().as_bytes())
        .map_err(|_| std::io::Error::from(std::io::ErrorKind::InvalidInput))?;
    // SAFETY: both paths are valid NUL-terminated C strings for the duration of
    // the call. renameat2 with RENAME_NOREPLACE atomically refuses any existing
    // destination rather than replacing an empty directory.
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            source.as_ptr(),
            libc::AT_FDCWD,
            destination.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux")))]
fn rename_dir_noreplace(_source: &Path, _destination: &Path) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "atomic no-replace directory publication is unsupported on this platform",
    ))
}

/// Builds a unique sibling temp-dir path for atomic publish. Same parent as the
/// destination so the subsequent rename is atomic (not a cross-device copy).
fn unique_temp_dir(dir: &Path) -> PathBuf {
    let pid = std::process::id();
    let counter = STAGING_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = crate::time_util::unix_timestamp_nanos();
    let mut name = dir
        .file_name()
        .map(std::ffi::OsStr::to_os_string)
        .unwrap_or_default();
    name.push(format!(".staging.{pid}.{counter}.{nanos}"));
    dir.with_file_name(name)
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
