//! Locking and atomic staging/publication transactions for image artifacts.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use super::options::{ArtifactAction, ArtifactStatus};
use crate::cache::{
    CacheEntryKind, acquire_image_artifact_build_lock, image_artifact_is_committed, touch_manifest,
    upsert_base_manifest, upsert_prepared_manifest,
};
use crate::planner::PreparedImageSpec;
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::time_util::unix_timestamp_nanos;

pub(super) fn create_cache_dirs(plan: &RuntimePlan) -> Result<()> {
    for path in [
        plan.cache_dir.join("base"),
        plan.cache_dir.join("prepared"),
        plan.cache_dir.join("datasets"),
        plan.cache_dir.join("models"),
        plan.cache_dir.join("enroot/cache"),
        plan.cache_dir.join("enroot/data"),
        plan.cache_dir.join("enroot/tmp"),
    ] {
        fs::create_dir_all(&path).context(format!(
            "failed to create cache directory {}",
            path.display()
        ))?;
    }
    Ok(())
}

/// Creates a directory (and parents), used for an overridable enroot temp dir
/// that may live outside the cache tree.
pub(super) fn ensure_dir(path: &Path) -> Result<()> {
    fs::create_dir_all(path).context(format!("failed to create {}", path.display()))
}

pub(super) fn ensure_parent_dir(path: &Path) -> Result<()> {
    let parent = path.parent().context(format!(
        "path '{}' does not have a parent directory",
        path.display()
    ))?;
    fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    Ok(())
}

pub(super) fn run_base_artifact_transaction(
    target: &Path,
    service: &RuntimeService,
    cache_key: &str,
    force_rebuild: bool,
    refreshed: &mut HashSet<PathBuf>,
    build: impl FnOnce(&Path) -> Result<()>,
) -> Result<ArtifactAction> {
    ensure_parent_dir(target)?;
    let _build_lock = acquire_image_artifact_build_lock(target)?;
    let committed = image_artifact_is_committed(target, CacheEntryKind::Base, cache_key);
    let needs_build = !committed || (force_rebuild && !refreshed.contains(target));
    let action = if needs_build {
        build_and_publish_artifact(target, build)?;
        refreshed.insert(target.to_path_buf());
        ArtifactAction::Built
    } else {
        ArtifactAction::Reused
    };
    upsert_base_manifest(target, &service.name, &service.source, cache_key)?;
    Ok(action)
}

pub(super) fn run_prepared_artifact_transaction(
    service: &RuntimeService,
    prepare: &PreparedImageSpec,
    cache_key: &str,
    force_rebuild: bool,
    build: impl FnOnce(&Path) -> Result<()>,
) -> Result<ArtifactStatus> {
    let forced_by_mounts = prepare.force_rebuild;
    ensure_parent_dir(&service.runtime_image)?;
    let _build_lock = acquire_image_artifact_build_lock(&service.runtime_image)?;
    let committed =
        image_artifact_is_committed(&service.runtime_image, CacheEntryKind::Prepared, cache_key);
    let should_rebuild = force_rebuild || forced_by_mounts || !committed;
    if should_rebuild {
        build_and_publish_artifact(&service.runtime_image, build)?;
        let note = if force_rebuild {
            Some("rebuilt because --force/--force-rebuild was requested".to_string())
        } else if forced_by_mounts {
            Some("rebuilt because prepare.mounts are present".to_string())
        } else {
            None
        };
        upsert_prepared_manifest(
            &service.runtime_image,
            &service.name,
            &service.source,
            cache_key,
            prepare,
        )?;
        Ok(ArtifactStatus {
            path: service.runtime_image.clone(),
            action: ArtifactAction::Built,
            note,
        })
    } else {
        touch_manifest(&service.runtime_image)?;
        Ok(ArtifactStatus {
            path: service.runtime_image.clone(),
            action: ArtifactAction::Reused,
            note: None,
        })
    }
}

/// Runs an external image build against a unique sibling staging path and only
/// exposes its output at `target` after the tool exits successfully.
fn build_and_publish_artifact(
    target: &Path,
    build: impl FnOnce(&Path) -> Result<()>,
) -> Result<()> {
    ensure_parent_dir(target)?;
    let staging = temporary_artifact_staging_path(target);
    if fs::symlink_metadata(&staging).is_ok() {
        bail!(
            "refusing to reuse pre-existing image staging path {}",
            staging.display()
        );
    }
    let build_result = build(&staging);
    if let Err(error) = build_result {
        let _ = fs::remove_file(&staging);
        return Err(error);
    }

    let metadata = fs::symlink_metadata(&staging).with_context(|| {
        format!(
            "image build succeeded but did not produce staging artifact {}",
            staging.display()
        )
    })?;
    if !metadata.file_type().is_file() {
        let _ = fs::remove_file(&staging);
        bail!(
            "image build staging output '{}' is not a regular file",
            staging.display()
        );
    }
    if let Err(error) = fs::rename(&staging, target) {
        let _ = fs::remove_file(&staging);
        return Err(error).with_context(|| {
            format!(
                "failed to atomically publish image artifact {} to {}",
                staging.display(),
                target.display()
            )
        });
    }
    Ok(())
}

/// Collision-resistant sibling path that preserves the final extension because
/// some image tools infer their output format from `.sqsh`/`.sif`.
pub(super) fn temporary_artifact_staging_path(target: &Path) -> PathBuf {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = unix_timestamp_nanos();
    let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let stem = target
        .file_stem()
        .and_then(|value| value.to_str())
        .unwrap_or("artifact");
    let extension = target
        .extension()
        .and_then(|value| value.to_str())
        .map(|value| format!(".{value}"))
        .unwrap_or_default();
    target.with_file_name(format!(
        ".{stem}.hpc-compose-stage-{}-{nanos}-{seq}{extension}",
        std::process::id()
    ))
}
