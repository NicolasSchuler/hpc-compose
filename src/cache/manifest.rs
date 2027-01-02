//! Artifact manifest sidecar storage, locking, and compatibility helpers.

use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::planner::{ImageSource, PreparedImageSpec};
use crate::runtime_plan::RuntimeService;
use crate::time_util::unix_timestamp_now;

/// The kind of artifact tracked in the cache manifest.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CacheEntryKind {
    /// A base image imported directly from a remote reference.
    Base,
    /// A prepared runtime image derived from a base image.
    Prepared,
    /// A staged dataset materialized into the content-addressed store.
    Dataset,
    /// A staged model materialized into the content-addressed store.
    Model,
    /// A content-addressed snapshot of a project's working-tree source.
    Source,
    /// A kind produced by a newer (or older) tool version. Kept so that
    /// [`crate::cache::scan_cache`] never fails on a manifest it does not
    /// recognize and the entry still round-trips through deserialize/serialize.
    #[serde(other)]
    Unknown,
}

/// Metadata stored next to a cached artifact.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct CacheEntryManifest {
    /// Category of cached artifact tracked by this sidecar manifest.
    pub kind: CacheEntryKind,
    /// On-disk path of the cached artifact file or staged directory.
    pub artifact_path: String,
    /// Names of services that reference this cached artifact.
    pub service_names: Vec<String>,
    /// Deterministic content-addressed cache key for the artifact.
    pub cache_key: String,
    /// Original image reference, local image path, or staged input descriptor.
    pub source_image: String,
    /// Registry hostname extracted from a remote OCI source image, if any.
    pub registry: Option<String>,
    /// Legacy placeholder kept in the wire format; always cleared on read so
    /// older sidecars cannot replay plaintext prepare commands.
    #[serde(deserialize_with = "discard_prepare_values")]
    pub prepare_commands: Vec<String>,
    /// Legacy placeholder kept in the wire format; always cleared on read so
    /// older sidecars cannot replay resolved prepare environment values.
    #[serde(deserialize_with = "discard_prepare_values")]
    pub prepare_env: Vec<String>,
    /// Whether the prepare recipe ran as root inside the build container.
    pub prepare_root: Option<bool>,
    /// Legacy placeholder kept in the wire format; always cleared on read so
    /// older sidecars cannot replay plaintext prepare mount specs.
    #[serde(deserialize_with = "discard_prepare_values")]
    pub prepare_mounts: Vec<String>,
    /// Whether unhashable `prepare.mounts` required rebuilding on every prepare.
    pub force_rebuild_due_to_mounts: bool,
    /// Unix epoch timestamp (seconds) when the manifest was first written.
    pub created_at: u64,
    /// Unix epoch timestamp (seconds) when the artifact was most recently used.
    pub last_used_at: u64,
    /// Version of `hpc-compose` that created or last updated this manifest.
    pub tool_version: String,
    /// Source URI of a staged input (e.g. `hf://org/model`). Only set for
    /// `Dataset`/`Model` entries; omitted from image-manifest JSON so existing
    /// `Base`/`Prepared` manifests serialize byte-identically.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    /// Pinned revision of a staged input (e.g. a git tag or commit). Only set
    /// for `Dataset`/`Model` entries; omitted when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    /// Content digest recorded after an artifact or staged input is
    /// materialized (`sha256` lowercase hex). Populated for container image
    /// artifacts (`Base`/`Prepared`) during `prepare` as well as staged inputs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_digest: Option<String>,
    /// Upstream OCI registry manifest digest (`sha256:...`) when pinned in the
    /// spec reference or resolved from the backend during import.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry_digest: Option<String>,
    /// Lowercase hex SHA-256 of the base image artifact from which a
    /// `Prepared` entry was derived, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_content_digest: Option<String>,
    /// Lowercase hex SHA-256 of the canonical `services.<svc>.prepare` recipe
    /// (root flag, commands, sorted env, mounts), persisted without exposing
    /// plaintext commands or env values in the shared cache sidecar.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepare_recipe_sha256: Option<String>,
    /// Container image cryptographic verification receipt recorded at import
    /// or prepare time under `runtime.verify`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<crate::trust::ContainerVerificationReceipt>,
}

/// Digest fields returned when touching or refreshing a cached artifact sidecar.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ManifestDigests {
    pub(crate) content_digest: Option<String>,
    pub(crate) registry_digest: Option<String>,
    pub(crate) base_content_digest: Option<String>,
    pub(crate) prepare_recipe_sha256: Option<String>,
    pub(crate) verification: Option<crate::trust::ContainerVerificationReceipt>,
}

/// Computes a deterministic lowercase hex SHA-256 digest of a canonicalized
/// [`PreparedImageSpec`] without persisting plaintext commands or env values.
#[must_use]
pub(crate) fn compute_prepare_recipe_sha256(prepare: &PreparedImageSpec) -> String {
    use sha2::{Digest, Sha256};

    fn update_len_prefixed(hasher: &mut Sha256, bytes: &[u8]) {
        hasher.update((bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
    }

    let mut hasher = Sha256::new();
    hasher.update(b"hpc-compose:prepare-recipe:v1\0");
    hasher.update([u8::from(prepare.root)]);
    hasher.update((prepare.commands.len() as u64).to_be_bytes());
    for cmd in &prepare.commands {
        update_len_prefixed(&mut hasher, cmd.as_bytes());
    }
    let mut env_sorted = prepare.env.clone();
    env_sorted.sort();
    hasher.update((env_sorted.len() as u64).to_be_bytes());
    for (k, v) in &env_sorted {
        update_len_prefixed(&mut hasher, k.as_bytes());
        update_len_prefixed(&mut hasher, v.as_bytes());
    }
    hasher.update((prepare.mounts.len() as u64).to_be_bytes());
    for mount in &prepare.mounts {
        update_len_prefixed(&mut hasher, mount.as_bytes());
    }
    hex::encode(hasher.finalize())
}

fn discard_prepare_values<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<String>, D::Error> {
    // Keep validating the legacy field type before trusting a commit marker.
    Vec::<String>::deserialize(deserializer)?;
    Ok(Vec::new())
}

const MAX_ARTIFACT_DIGEST_CACHE_BYTES: u64 = 4096;
const MAX_ARTIFACT_MANIFEST_BYTES: u64 = 256 * 1024;

#[derive(Deserialize)]
struct ArtifactManifestDigest {
    #[serde(default)]
    content_digest: Option<String>,
}

/// Persisted `(path, size, mtime, dev, ino, ctime) -> sha256` sidecar written
/// alongside cached container artifacts so launch-time verification can reuse
/// unchanged image digests without re-hashing multi-GB files on every render.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ArtifactDigestCacheEntry {
    path: String,
    size_bytes: u64,
    mtime_secs: u64,
    mtime_nanos: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dev: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ino: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ctime_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ctime_nanos: Option<i64>,
    sha256: String,
}

fn artifact_mtime(meta: &fs::Metadata) -> Option<(u64, u32)> {
    let modified = meta.modified().ok()?;
    let dur = modified.duration_since(std::time::UNIX_EPOCH).ok()?;
    Some((dur.as_secs(), dur.subsec_nanos()))
}

fn artifact_unix_identity(
    meta: &fs::Metadata,
) -> (Option<u64>, Option<u64>, Option<i64>, Option<i64>) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (
            Some(meta.dev()),
            Some(meta.ino()),
            Some(meta.ctime()),
            Some(meta.ctime_nsec()),
        )
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        (None, None, None, None)
    }
}

fn canonical_or_display_path(path: &Path) -> String {
    fs::canonicalize(path)
        .unwrap_or_else(|_| path.to_path_buf())
        .display()
        .to_string()
}

fn read_regular_bounded_file(path: &Path, max_bytes: u64) -> Option<Vec<u8>> {
    use std::io::Read;

    let meta = fs::symlink_metadata(path).ok()?;
    if !meta.file_type().is_file() || meta.len() > max_bytes {
        return None;
    }
    let file = fs::File::open(path).ok()?;
    let opened_meta = file.metadata().ok()?;
    if !opened_meta.is_file() || opened_meta.len() > max_bytes {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if opened_meta.dev() != meta.dev() || opened_meta.ino() != meta.ino() {
            return None;
        }
    }
    let capacity = usize::try_from(opened_meta.len()).unwrap_or(0);
    let mut raw = Vec::with_capacity(capacity);
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut raw)
        .ok()?;
    if raw.len() as u64 > max_bytes {
        return None;
    }
    Some(raw)
}

fn normalize_sha256_hex(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let hex_part = trimmed.strip_prefix("sha256:").unwrap_or(trimmed);
    if hex_part.len() == 64 && hex_part.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(hex_part.to_ascii_lowercase())
    } else {
        None
    }
}

fn read_manifest_content_digest(path: &Path) -> Option<String> {
    let manifest_path = manifest_path_for(path);
    let raw = read_regular_bounded_file(&manifest_path, MAX_ARTIFACT_MANIFEST_BYTES)?;
    let manifest: ArtifactManifestDigest = serde_json::from_slice(&raw).ok()?;
    manifest
        .content_digest
        .as_deref()
        .and_then(normalize_sha256_hex)
}

fn read_cached_artifact_sha256(path: &Path, meta: &fs::Metadata) -> Option<String> {
    let (mtime_secs, mtime_nanos) = artifact_mtime(meta)?;
    let cache_path = crate::tracked_paths::artifact_digest_cache_path(path);
    let raw = read_regular_bounded_file(&cache_path, MAX_ARTIFACT_DIGEST_CACHE_BYTES)?;
    let entry: ArtifactDigestCacheEntry = serde_json::from_slice(&raw).ok()?;
    if entry.size_bytes != meta.len()
        || entry.mtime_secs != mtime_secs
        || entry.mtime_nanos != mtime_nanos
    {
        return None;
    }
    #[cfg(unix)]
    {
        let (dev, ino, ctime_secs, ctime_nanos) = artifact_unix_identity(meta);
        if entry.dev != dev
            || entry.ino != ino
            || entry.ctime_secs != ctime_secs
            || entry.ctime_nanos != ctime_nanos
        {
            return None;
        }
    }
    let canonical = canonical_or_display_path(path);
    let display = path.display().to_string();
    if entry.path != canonical && entry.path != display {
        return None;
    }
    normalize_sha256_hex(&entry.sha256)
}

/// Persists an owner-only (`0600`) `.sha256-cache` sidecar recording the
/// artifact's file identity and verified SHA-256 digest.
pub(crate) fn write_artifact_digest_cache(target: &Path, sha256: &str) {
    let Some(sha256) = normalize_sha256_hex(sha256) else {
        return;
    };
    let Ok(meta) = fs::metadata(target) else {
        return;
    };
    if !meta.is_file() {
        return;
    }
    let Some((mtime_secs, mtime_nanos)) = artifact_mtime(&meta) else {
        return;
    };
    let (dev, ino, ctime_secs, ctime_nanos) = artifact_unix_identity(&meta);
    let entry = ArtifactDigestCacheEntry {
        path: canonical_or_display_path(target),
        size_bytes: meta.len(),
        mtime_secs,
        mtime_nanos,
        dev,
        ino,
        ctime_secs,
        ctime_nanos,
        sha256,
    };
    if let Ok(bytes) = serde_json::to_vec(&entry) {
        let cache_path = crate::tracked_paths::artifact_digest_cache_path(target);
        let _ = crate::secure_io::write_atomic(&cache_path, &bytes, true);
    }
}

/// Removes the sibling `.sha256-cache` sidecar for `artifact` when present.
pub(crate) fn remove_artifact_digest_cache_if_exists(artifact: &Path) -> Result<()> {
    let digest_cache = crate::tracked_paths::artifact_digest_cache_path(artifact);
    match fs::remove_file(&digest_cache) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).context(format!("failed to remove {}", digest_cache.display())),
    }
}

/// Returns an artifact's lowercase hex SHA-256 digest by consulting the
/// committed sidecar manifest, then the validated `.sha256-cache` entry, and
/// falling back to streaming the regular file on disk.
pub(crate) fn read_or_compute_artifact_sha256(path: &Path) -> Option<String> {
    if let Some(manifest_digest) = read_manifest_content_digest(path) {
        return Some(manifest_digest);
    }
    let meta = fs::metadata(path).ok()?;
    if !meta.is_file() {
        return None;
    }
    if let Some(cached) = read_cached_artifact_sha256(path, &meta) {
        return Some(cached);
    }
    sha256_artifact_file(path)
}

/// Computes the streaming lowercase hex SHA-256 digest of a regular artifact
/// file on disk, returning `None` if the path is not a readable regular file.
pub(crate) fn sha256_artifact_file(path: &Path) -> Option<String> {
    use sha2::{Digest, Sha256};
    use std::io::Read;

    let metadata = fs::metadata(path).ok()?;
    if !metadata.is_file() {
        return None;
    }
    let mut file = fs::File::open(path).ok()?;
    let mut hasher = Sha256::new();
    let mut buf = [0_u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Some(hex::encode(hasher.finalize()))
}

/// Extracts an inline `@sha256:<64-hex>` registry digest from a remote image
/// reference, if pinned.
#[must_use]
pub(crate) fn extract_inline_registry_digest(source: &ImageSource) -> Option<String> {
    let ImageSource::Remote(raw) = source else {
        return None;
    };
    let (_, digest) = raw.split_once("@sha256:")?;
    let hex_part = digest.trim();
    if hex_part.len() == 64 && hex_part.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(format!("sha256:{}", hex_part.to_ascii_lowercase()))
    } else {
        None
    }
}

/// How long [`with_manifest_lock`] waits for the advisory lock before degrading
/// to a lock-free read-modify-write (so a dead holder can never wedge the CLI).
const MANIFEST_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Maximum time a second prepare waits for the process currently materializing
/// the same image artifact. Image imports/builds can legitimately take several
/// minutes; a crashed process releases `flock` automatically.
const ARTIFACT_BUILD_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// Returns the JSON manifest path stored next to an artifact file.
#[must_use]
pub fn manifest_path_for(artifact_path: &Path) -> PathBuf {
    let filename = artifact_path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("artifact.sqsh");
    artifact_path.with_file_name(format!("{filename}.json"))
}

/// Path of the sidecar advisory-lock file for an artifact's manifest
/// (`<manifest>.lock`). Kept separate from the manifest so the manifest itself
/// is still replaced via atomic rename, and excluded from cache scans by its
/// non-`.json` extension.
pub(super) fn manifest_lock_path_for(artifact_path: &Path) -> PathBuf {
    let manifest_path = manifest_path_for(artifact_path);
    let mut name = manifest_path
        .file_name()
        .map(OsStr::to_os_string)
        .unwrap_or_default();
    name.push(".lock");
    manifest_path.with_file_name(name)
}

/// Path of the persistent, per-artifact build lock. This is intentionally
/// distinct from the short-lived manifest read-modify-write lock: prepare holds
/// it across the external image build and the subsequent manifest commit.
fn artifact_build_lock_path_for(artifact_path: &Path) -> PathBuf {
    let mut name = artifact_path
        .file_name()
        .map(OsStr::to_os_string)
        .unwrap_or_default();
    name.push(".build.lock");
    artifact_path.with_file_name(name)
}

/// Strictly serializes builders of one concrete image artifact.
///
/// Unlike manifest timestamp/service-name refreshes, image publication must not
/// degrade to an unlocked operation: an unlocked second writer could expose or
/// overwrite the first writer's in-flight output.
pub(crate) fn acquire_image_artifact_build_lock(
    artifact_path: &Path,
) -> Result<crate::secure_io::StrictFlockGuard> {
    acquire_image_artifact_build_lock_with_wait_notice(artifact_path, None)
}

/// [`acquire_image_artifact_build_lock`] that fires `notice` once when another
/// process has held the build lock for longer than `notice.after`, so prepare
/// can explain the wait.
pub(crate) fn acquire_image_artifact_build_lock_with_wait_notice(
    artifact_path: &Path,
    notice: Option<crate::secure_io::LockWaitNotice<'_>>,
) -> Result<crate::secure_io::StrictFlockGuard> {
    let lock_path = artifact_build_lock_path_for(artifact_path);
    if let Some(parent) = lock_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    crate::secure_io::acquire_flock_strict_with_wait_notice(
        &lock_path,
        crate::secure_io::LockKind::Exclusive,
        ARTIFACT_BUILD_LOCK_TIMEOUT,
        notice,
    )
    .with_context(|| format!("failed to acquire image build lock {}", lock_path.display()))
}

/// Removes any existing sidecar manifest for `artifact_path` so an interrupted
/// rebuild cannot leave a stale commit marker and old `content_digest` paired
/// with newly published image bytes.
pub(crate) fn remove_manifest_if_exists(artifact_path: &Path) -> Result<()> {
    let manifest_path = manifest_path_for(artifact_path);
    with_manifest_lock(artifact_path, || match fs::remove_file(&manifest_path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| {
            format!(
                "failed to invalidate stale image manifest {}",
                manifest_path.display()
            )
        }),
    })
}

/// A bare file can be a leftover from a failed build. Only a regular image and
/// its matching, regular sidecar constitute a committed cache entry.
pub(crate) fn image_artifact_is_committed(
    artifact_path: &Path,
    kind: CacheEntryKind,
    cache_key: &str,
) -> bool {
    if !fs::symlink_metadata(artifact_path).is_ok_and(|metadata| metadata.is_file())
        || !fs::symlink_metadata(manifest_path_for(artifact_path))
            .is_ok_and(|metadata| metadata.is_file())
    {
        return false;
    }
    matches!(
        read_manifest(artifact_path),
        Ok(manifest) if image_manifest_matches(&manifest, artifact_path, &kind, cache_key)
    )
}

fn image_manifest_matches(
    manifest: &CacheEntryManifest,
    artifact_path: &Path,
    kind: &CacheEntryKind,
    cache_key: &str,
) -> bool {
    manifest.kind == *kind
        && manifest.cache_key == cache_key
        && Path::new(&manifest.artifact_path) == artifact_path
}

/// Loads metadata that can safely be refreshed for the just-committed image.
///
/// A malformed or incompatible sidecar is not a committed cache entry. Once the
/// external image build has succeeded, its manifest upsert is the recovery
/// boundary: start fresh instead of letting stale metadata wedge every retry.
fn load_compatible_image_manifest(
    artifact_path: &Path,
    kind: &CacheEntryKind,
    cache_key: &str,
) -> Option<CacheEntryManifest> {
    let manifest = load_manifest_if_exists(artifact_path).ok().flatten()?;
    image_manifest_matches(&manifest, artifact_path, kind, cache_key).then_some(manifest)
}

/// Runs a manifest read-modify-write `f` under an exclusive advisory lock on the
/// manifest's sidecar `.lock` file.
///
/// The cache dir is a shared cluster filesystem where multiple jobs may upsert
/// the same manifest concurrently. [`write_manifest`] already makes each
/// individual write atomic, but the surrounding load-modify-write can still lose
/// an update (two writers both load `N` service names, each appends one, the
/// later write clobbers the earlier). Serializing the whole sequence under the
/// lock closes that window on filesystems where `flock` works. It is
/// best-effort: see [`crate::secure_io::with_flock`] for the
/// degrade-on-unsupported / degrade-on-timeout semantics (no cross-node
/// guarantee on NFS-without-lockd or Lustre-without-`-o flock`).
pub(in crate::cache) fn with_manifest_lock<T>(
    artifact_path: &Path,
    f: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let lock_path = manifest_lock_path_for(artifact_path);
    if let Some(parent) = lock_path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    crate::secure_io::with_flock(
        &lock_path,
        crate::secure_io::LockKind::Exclusive,
        MANIFEST_LOCK_TIMEOUT,
        f,
    )
}

/// Creates or updates the manifest for an imported base image.
///
/// # Errors
///
/// Returns an error when the updated manifest cannot be serialized or written.
/// A corrupt or incompatible existing sidecar is replaced because it does not
/// represent committed cache state.
pub fn upsert_base_manifest(
    artifact_path: &Path,
    service_name: &str,
    source: &ImageSource,
    cache_key: &str,
) -> Result<CacheEntryManifest> {
    upsert_base_manifest_with_digest(artifact_path, service_name, source, cache_key, false)
}

/// Creates or updates a base-image manifest, recomputing `content_digest` when
/// `recompute_digest` is true or no digest was previously persisted.
pub(crate) fn upsert_base_manifest_with_digest(
    artifact_path: &Path,
    service_name: &str,
    source: &ImageSource,
    cache_key: &str,
    recompute_digest: bool,
) -> Result<CacheEntryManifest> {
    with_manifest_lock(artifact_path, || {
        upsert_base_manifest_locked_with_digest(
            artifact_path,
            service_name,
            source,
            cache_key,
            recompute_digest,
        )
    })
}

#[cfg(test)]
pub(super) fn upsert_base_manifest_locked(
    artifact_path: &Path,
    service_name: &str,
    source: &ImageSource,
    cache_key: &str,
) -> Result<CacheEntryManifest> {
    upsert_base_manifest_locked_with_digest(artifact_path, service_name, source, cache_key, false)
}

fn upsert_base_manifest_locked_with_digest(
    artifact_path: &Path,
    service_name: &str,
    source: &ImageSource,
    cache_key: &str,
    recompute_digest: bool,
) -> Result<CacheEntryManifest> {
    let mut manifest =
        load_compatible_image_manifest(artifact_path, &CacheEntryKind::Base, cache_key)
            .unwrap_or_else(|| new_base_manifest(artifact_path, source, cache_key));
    manifest.kind = CacheEntryKind::Base;
    refresh_manifest_common(
        &mut manifest,
        artifact_path,
        service_name,
        source,
        cache_key,
        recompute_digest,
    );
    write_manifest(&manifest)?;
    Ok(manifest)
}

/// Creates or updates the manifest for a prepared runtime image.
///
/// # Errors
///
/// Returns an error when the updated manifest cannot be serialized or written.
/// A corrupt or incompatible existing sidecar is replaced because it does not
/// represent committed cache state.
pub fn upsert_prepared_manifest(
    artifact_path: &Path,
    service_name: &str,
    source: &ImageSource,
    cache_key: &str,
    prepare: &PreparedImageSpec,
) -> Result<CacheEntryManifest> {
    upsert_prepared_manifest_with_digest(
        artifact_path,
        service_name,
        source,
        cache_key,
        prepare,
        None,
        true,
    )
}

/// Creates or updates a prepared-image manifest with explicit digest refresh control.
pub(crate) fn upsert_prepared_manifest_with_digest(
    artifact_path: &Path,
    service_name: &str,
    source: &ImageSource,
    cache_key: &str,
    prepare: &PreparedImageSpec,
    base_content_digest: Option<&str>,
    recompute_digest: bool,
) -> Result<CacheEntryManifest> {
    with_manifest_lock(artifact_path, || {
        let mut manifest =
            load_compatible_image_manifest(artifact_path, &CacheEntryKind::Prepared, cache_key)
                .unwrap_or_else(|| {
                    new_prepared_manifest(artifact_path, source, cache_key, prepare)
                });
        manifest.kind = CacheEntryKind::Prepared;
        refresh_manifest_common(
            &mut manifest,
            artifact_path,
            service_name,
            source,
            cache_key,
            recompute_digest,
        );
        refresh_prepare_metadata(&mut manifest, prepare);
        if recompute_digest {
            manifest.base_content_digest = base_content_digest.map(str::to_string);
        } else if let Some(base_sha) = base_content_digest {
            manifest.base_content_digest = Some(base_sha.to_string());
        }
        write_manifest(&manifest)?;
        Ok(manifest)
    })
}

/// Touches an existing manifest and ensures its `content_digest` is populated
/// if the backing regular artifact exists (backfilling legacy sidecars once).
pub(crate) fn touch_manifest_returning_digests(artifact_path: &Path) -> Result<ManifestDigests> {
    with_manifest_lock(artifact_path, || {
        let Some(mut manifest) = load_manifest_if_exists(artifact_path)? else {
            return Ok(ManifestDigests {
                content_digest: sha256_artifact_file(artifact_path),
                ..ManifestDigests::default()
            });
        };
        manifest.last_used_at = unix_timestamp_now();
        if manifest.content_digest.is_none() {
            manifest.content_digest = sha256_artifact_file(artifact_path);
        }
        write_manifest(&manifest)?;
        Ok(ManifestDigests {
            content_digest: manifest.content_digest,
            registry_digest: manifest.registry_digest,
            base_content_digest: manifest.base_content_digest,
            prepare_recipe_sha256: manifest.prepare_recipe_sha256,
            verification: manifest.verification,
        })
    })
}

/// Persists a [`crate::trust::ContainerVerificationReceipt`] onto an existing
/// artifact sidecar manifest atomically under the manifest lock.
pub(crate) fn record_manifest_verification(
    artifact_path: &Path,
    receipt: crate::trust::ContainerVerificationReceipt,
) -> Result<()> {
    with_manifest_lock(artifact_path, || {
        let Some(mut manifest) = load_manifest_if_exists(artifact_path)? else {
            return Ok(());
        };
        manifest.verification = Some(receipt);
        manifest.last_used_at = unix_timestamp_now();
        write_manifest(&manifest)
    })
}

/// Reads the persisted [`crate::trust::ContainerVerificationReceipt`] from an
/// artifact sidecar manifest, if present.
#[must_use]
pub(crate) fn read_manifest_verification(
    artifact_path: &Path,
) -> Option<crate::trust::ContainerVerificationReceipt> {
    load_manifest_if_exists(artifact_path)
        .ok()
        .flatten()
        .and_then(|manifest| manifest.verification)
}

/// Refreshes the `last_used_at` timestamp for an existing manifest.
///
/// # Errors
///
/// Returns an error when an existing manifest cannot be read or the refreshed
/// manifest cannot be written back to disk.
pub fn touch_manifest(artifact_path: &Path) -> Result<()> {
    with_manifest_lock(artifact_path, || {
        let Some(mut manifest) = load_manifest_if_exists(artifact_path)? else {
            return Ok(());
        };
        manifest.last_used_at = unix_timestamp_now();
        write_manifest(&manifest)
    })
}

/// Test-only: read a staged-input sidecar manifest at an explicit path.
#[cfg(test)]
pub(in crate::cache) fn read_staged_manifest_for_test(manifest_path: &Path) -> CacheEntryManifest {
    let raw = fs::read_to_string(manifest_path).expect("read staged manifest");
    serde_json::from_str(&raw).expect("parse staged manifest")
}

pub(in crate::cache) fn read_manifest_file_if_exists(
    manifest_path: &Path,
) -> Result<Option<CacheEntryManifest>> {
    if !manifest_path.exists() {
        return Ok(None);
    }
    let raw = fs::read_to_string(manifest_path)
        .context(format!("failed to read {}", manifest_path.display()))?;
    serde_json::from_str(&raw)
        .map(Some)
        .context(format!("failed to parse {}", manifest_path.display()))
}

/// Reads the manifest stored next to an artifact path.
///
/// # Errors
///
/// Returns an error when the manifest file cannot be read or parsed as JSON.
pub(crate) fn read_manifest(artifact_path: &Path) -> Result<CacheEntryManifest> {
    let manifest_path = manifest_path_for(artifact_path);
    let raw = fs::read_to_string(&manifest_path)
        .context(format!("failed to read {}", manifest_path.display()))?;
    serde_json::from_str(&raw).context(format!("failed to parse {}", manifest_path.display()))
}

/// Reads a manifest when it exists and returns `None` when it does not.
///
/// # Errors
///
/// Returns an error when the manifest exists but cannot be read or parsed.
pub fn load_manifest_if_exists(artifact_path: &Path) -> Result<Option<CacheEntryManifest>> {
    let manifest_path = manifest_path_for(artifact_path);
    if !manifest_path.exists() {
        return Ok(None);
    }
    read_manifest(artifact_path).map(Some)
}

/// Returns the legacy descriptive cache-key representation for one service.
///
/// This compatibility helper does not return the hashed keys used by current
/// runtime-plan paths or cache manifests. Those keys are derived by the
/// runtime-plan and prepare pipelines from their complete backend-specific
/// inputs. Unsupported entry kinds, and prepared services without a prepare
/// specification, retain the historical empty-string result.
#[must_use]
pub fn cache_key_for_service(service: &RuntimeService, kind: CacheEntryKind) -> String {
    match kind {
        CacheEntryKind::Base => {
            let source = image_source_string(&service.source);
            format!("base:{}:{}", source, env!("CARGO_PKG_VERSION"))
        }
        CacheEntryKind::Prepared => {
            let Some(prepare) = &service.prepare else {
                return String::new();
            };
            let mut parts = vec![
                "prepared".to_string(),
                env!("CARGO_PKG_VERSION").to_string(),
                image_source_string(&service.source),
            ];
            parts.extend(prepare.commands.iter().cloned());
            parts.extend(prepare.mounts.iter().cloned());
            parts.extend(prepare.env.iter().map(format_env_entry));
            parts.push(format!("root={}", prepare.root));
            parts.join("|")
        }
        // Staged inputs are keyed by `dataset::dataset_cache_key`, not by a
        // service; there is no image cache key for them.
        CacheEntryKind::Dataset
        | CacheEntryKind::Model
        | CacheEntryKind::Source
        | CacheEntryKind::Unknown => String::new(),
    }
}

/// Returns the remote registry hostname associated with an image source.
#[must_use]
pub fn parse_remote_registry(source: &ImageSource) -> Option<String> {
    let ImageSource::Remote(remote) = source else {
        return None;
    };
    Some(crate::domain::registry_host_for_remote(remote))
}

fn image_source_string(source: &ImageSource) -> String {
    match source {
        ImageSource::LocalSqsh(path) => path.display().to_string(),
        ImageSource::LocalSif(path) => path.display().to_string(),
        ImageSource::Remote(remote) => remote.clone(),
        ImageSource::Host => "host".to_string(),
    }
}

/// Writes the cache manifest atomically.
///
/// The `cache_dir` lives on a shared cluster filesystem where multiple jobs may
/// write the same manifest concurrently. A plain `fs::write` truncates then
/// rewrites in place, so a crash or a concurrent reader can observe a torn,
/// half-written JSON file that then fails to parse and breaks later runs. We
/// delegate to [`crate::secure_io::write_atomic`], which writes to a unique,
/// `O_EXCL` temp file in the same directory and renames it over the destination
/// (atomic on POSIX, and resistant to symlink/pre-existing-entry attacks in the
/// shared directory).
///
/// Note: this makes each individual write atomic. The surrounding
/// read-modify-write in the `upsert_*`/`touch_manifest` path is serialized
/// separately by [`with_manifest_lock`] to also close the lost-update window
/// (best-effort where `flock` is supported); the manifest that lands is always a
/// complete, valid one regardless.
pub(super) fn write_manifest(manifest: &CacheEntryManifest) -> Result<()> {
    let artifact = Path::new(&manifest.artifact_path);
    write_manifest_to(&manifest_path_for(artifact), manifest)
}

/// Atomically writes `manifest` to an explicit sidecar path. Used directly for
/// staged-input sidecars whose path (`<dir>.{dataset,model}.json`) does not
/// follow the `<artifact>.json` derivation [`write_manifest`] uses.
pub(in crate::cache) fn write_manifest_to(
    manifest_path: &Path,
    manifest: &CacheEntryManifest,
) -> Result<()> {
    if let Some(parent) = manifest_path.parent() {
        fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    }
    let raw =
        serde_json::to_string_pretty(manifest).context("failed to serialize cache manifest")?;
    crate::secure_io::write_atomic(manifest_path, raw.as_bytes(), false)
        .context(format!("failed to write {}", manifest_path.display()))
}

fn format_env_entry((key, value): &(String, String)) -> String {
    format!("{key}={value}")
}

pub(super) fn new_base_manifest(
    artifact_path: &Path,
    source: &ImageSource,
    cache_key: &str,
) -> CacheEntryManifest {
    CacheEntryManifest {
        kind: CacheEntryKind::Base,
        artifact_path: artifact_path.display().to_string(),
        service_names: Vec::new(),
        cache_key: cache_key.to_string(),
        source_image: image_source_string(source),
        registry: parse_remote_registry(source),
        prepare_commands: Vec::new(),
        prepare_env: Vec::new(),
        prepare_root: None,
        prepare_mounts: Vec::new(),
        force_rebuild_due_to_mounts: false,
        created_at: unix_timestamp_now(),
        last_used_at: unix_timestamp_now(),
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        uri: None,
        revision: None,
        content_digest: None,
        registry_digest: extract_inline_registry_digest(source),
        base_content_digest: None,
        prepare_recipe_sha256: None,
        verification: None,
    }
}

fn new_prepared_manifest(
    artifact_path: &Path,
    source: &ImageSource,
    cache_key: &str,
    prepare: &PreparedImageSpec,
) -> CacheEntryManifest {
    let mut manifest = new_base_manifest(artifact_path, source, cache_key);
    manifest.kind = CacheEntryKind::Prepared;
    refresh_prepare_metadata(&mut manifest, prepare);
    manifest
}

fn refresh_manifest_common(
    manifest: &mut CacheEntryManifest,
    artifact_path: &Path,
    service_name: &str,
    source: &ImageSource,
    cache_key: &str,
    recompute_digest: bool,
) {
    merge_service_name(&mut manifest.service_names, service_name);
    manifest.last_used_at = unix_timestamp_now();
    manifest.artifact_path = artifact_path.display().to_string();
    manifest.cache_key = cache_key.to_string();
    manifest.source_image = image_source_string(source);
    manifest.registry = parse_remote_registry(source);
    manifest.tool_version = env!("CARGO_PKG_VERSION").to_string();
    if let Some(inline_digest) = extract_inline_registry_digest(source) {
        manifest.registry_digest = Some(inline_digest);
    }
    if recompute_digest || manifest.content_digest.is_none() {
        manifest.content_digest = sha256_artifact_file(artifact_path);
    }
}

fn refresh_prepare_metadata(manifest: &mut CacheEntryManifest, prepare: &PreparedImageSpec) {
    // The recipe belongs to execution. Only its digest and these flags belong
    // in the shared sidecar.
    manifest.prepare_commands.clear();
    manifest.prepare_env.clear();
    manifest.prepare_root = Some(prepare.root);
    manifest.prepare_mounts.clear();
    manifest.force_rebuild_due_to_mounts = prepare.force_rebuild;
    manifest.prepare_recipe_sha256 = Some(compute_prepare_recipe_sha256(prepare));
}

fn merge_service_name(service_names: &mut Vec<String>, service_name: &str) {
    if service_names
        .iter()
        .any(|existing| existing == service_name)
    {
        return;
    }
    service_names.push(service_name.to_string());
    service_names.sort();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn artifact_digest_cache_round_trips_invalidates_on_change_and_removes_cleanly() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let artifact = tmp.path().join("image.sqsh");
        fs::write(&artifact, b"initial-artifact-bytes").expect("write artifact");

        let computed = sha256_artifact_file(&artifact).expect("computed sha");
        assert_eq!(
            read_or_compute_artifact_sha256(&artifact).as_deref(),
            Some(computed.as_str())
        );

        // Stamp a synthetic 64-hex value into the cache sidecar to prove the
        // validated sidecar is consulted before re-hashing the backing file.
        let synthetic = "b".repeat(64);
        write_artifact_digest_cache(&artifact, &synthetic);
        let cache_path = crate::tracked_paths::artifact_digest_cache_path(&artifact);
        assert!(cache_path.is_file());
        assert_eq!(
            read_or_compute_artifact_sha256(&artifact).as_deref(),
            Some(synthetic.as_str())
        );

        // Modifying the backing file invalidates the sidecar and falls back to re-hashing.
        fs::write(&artifact, b"modified-artifact-bytes-different-length").expect("rewrite");
        let updated = sha256_artifact_file(&artifact).expect("updated sha");
        assert_ne!(updated, synthetic);
        assert_eq!(
            read_or_compute_artifact_sha256(&artifact).as_deref(),
            Some(updated.as_str())
        );

        // Manifest digest takes precedence over both sidecar and disk hashing.
        let manifest_sha = "c".repeat(64);
        fs::write(
            manifest_path_for(&artifact),
            format!(r#"{{"content_digest":"sha256:{manifest_sha}"}}"#),
        )
        .expect("write manifest");
        assert_eq!(
            read_or_compute_artifact_sha256(&artifact).as_deref(),
            Some(manifest_sha.as_str())
        );

        // Removal deletes the sidecar and is idempotent when already absent.
        remove_artifact_digest_cache_if_exists(&artifact).expect("remove existing");
        assert!(!cache_path.exists());
        remove_artifact_digest_cache_if_exists(&artifact).expect("remove missing is ok");

        // Non-existent target returns None.
        assert_eq!(
            read_or_compute_artifact_sha256(&tmp.path().join("missing.sqsh")),
            None
        );
    }
}
