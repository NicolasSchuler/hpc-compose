//! Cache manifest management for imported, prepared, and staged artifacts.

pub mod dataset;
mod manifest;
pub(crate) mod observation;
mod prune;
pub mod source;

use std::path::Path;

use anyhow::Result;

pub use manifest::{
    CacheEntryKind, CacheEntryManifest, cache_key_for_service, load_manifest_if_exists,
    manifest_path_for, parse_remote_registry, read_manifest, touch_manifest, upsert_base_manifest,
    upsert_prepared_manifest,
};
pub(crate) use manifest::{acquire_image_artifact_build_lock, image_artifact_is_committed};
pub use prune::{
    CachePruneResult, plan_prune_all_unused, prune_all_unused, prune_by_age, referenced_artifacts,
    scan_cache,
};

/// Creates or refreshes the sidecar manifest for a staged dataset/model.
///
/// The `staged_dir` is the materialized content-addressed directory; the
/// manifest lands at the `<staged_dir>.{dataset,model}.json` sidecar. Like the
/// image upserts this serializes its read-modify-write under a manifest lock so
/// concurrent sweeps of the same key do not lose an update, and an existing
/// manifest's `created_at`/`service_names` survive.
///
/// # Errors
///
/// Returns an error when an existing manifest cannot be read or the refreshed
/// manifest cannot be written.
pub fn upsert_dataset_manifest(
    staged_dir: &Path,
    kind: CacheEntryKind,
    cache_key: &str,
    uri: &str,
    revision: Option<&str>,
    content_digest: Option<&str>,
) -> Result<CacheEntryManifest> {
    dataset::upsert_manifest(staged_dir, kind, cache_key, uri, revision, content_digest)
}

/// Refreshes the `last_used_at` timestamp on a staged-input sidecar manifest.
///
/// Mirrors [`touch_manifest`] for the `<staged_dir>.{dataset,model}.json`
/// sidecar layout. A missing manifest is a no-op.
///
/// # Errors
///
/// Returns an error when an existing manifest cannot be read or written back.
pub fn touch_dataset_manifest(staged_dir: &Path, kind: CacheEntryKind) -> Result<()> {
    dataset::touch_manifest(staged_dir, kind)
}

#[cfg(test)]
use std::collections::HashSet;
#[cfg(test)]
use std::path::PathBuf;

#[cfg(test)]
use crate::runtime_plan::RuntimePlan;
#[cfg(test)]
use crate::time_util::unix_timestamp_now;
#[cfg(test)]
use manifest::{
    manifest_lock_path_for, new_base_manifest, upsert_base_manifest_locked, with_manifest_lock,
    write_manifest,
};
#[cfg(test)]
use prune::{prune_by_age_with_hook, prune_empty_parents};

#[cfg(test)]
mod tests;
