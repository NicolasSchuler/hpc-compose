//! Cache manifest management for imported, prepared, and staged artifacts.

pub mod dataset;
mod manifest;
pub(crate) mod observation;
mod prune;
pub mod source;

#[cfg(test)]
use std::path::Path;

#[cfg(test)]
use anyhow::Result;

#[cfg(test)]
pub(crate) use manifest::acquire_image_artifact_build_lock;
pub use manifest::{
    CacheEntryKind, CacheEntryManifest, cache_key_for_service, load_manifest_if_exists,
    manifest_path_for, parse_remote_registry, touch_manifest, upsert_base_manifest,
    upsert_prepared_manifest,
};
pub(crate) use manifest::{
    acquire_image_artifact_build_lock_with_wait_notice, compute_prepare_recipe_sha256,
    extract_inline_registry_digest, image_artifact_is_committed, read_manifest_verification,
    read_or_compute_artifact_sha256, record_manifest_verification,
    remove_artifact_digest_cache_if_exists, remove_manifest_if_exists, sha256_artifact_file,
    touch_manifest_returning_digests, upsert_base_manifest_with_digest,
    upsert_prepared_manifest_with_digest, write_artifact_digest_cache,
};
pub(crate) use prune::TrackedImagePurge;
pub use prune::{
    CachePrunePlan, CachePruneResult, execute_prune_plan, plan_prune_all_unused, plan_prune_by_age,
    prune_all_unused, prune_by_age, scan_cache,
};

#[cfg(test)]
pub(crate) fn upsert_dataset_manifest(
    staged_dir: &Path,
    kind: CacheEntryKind,
    cache_key: &str,
    uri: &str,
    revision: Option<&str>,
    content_digest: Option<&str>,
) -> Result<CacheEntryManifest> {
    dataset::upsert_manifest(staged_dir, kind, cache_key, uri, revision, content_digest)
}

#[cfg(test)]
pub(crate) fn touch_dataset_manifest(staged_dir: &Path, kind: CacheEntryKind) -> Result<()> {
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
pub(crate) use manifest::read_manifest;
#[cfg(test)]
use manifest::{
    manifest_lock_path_for, new_base_manifest, upsert_base_manifest_locked, with_manifest_lock,
    write_manifest,
};
#[cfg(test)]
use prune::{prune_by_age_with_hook, prune_empty_parents, referenced_artifacts};

#[cfg(test)]
mod tests;
