//! Cache scanning, reference calculation, and pruning operations.

use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use super::dataset;
use super::manifest::{
    CacheEntryKind, CacheEntryManifest, acquire_image_artifact_build_lock, manifest_path_for,
    read_manifest_file_if_exists, with_manifest_lock,
};
use crate::planner::ImageSource;
use crate::runtime_plan::{RuntimePlan, base_image_path_for_backend};
use crate::time_util::{SECONDS_PER_DAY, unix_timestamp_now};

/// Result returned by cache-pruning operations.
#[derive(Debug, Clone)]
pub struct CachePruneResult {
    /// Paths removed during cache pruning.
    pub removed: Vec<PathBuf>,
}

/// Scans a cache directory recursively for tracked artifact manifests.
///
/// # Errors
///
/// Returns an error when cache directories cannot be traversed or a discovered
/// manifest cannot be read or parsed.
pub fn scan_cache(cache_dir: &Path) -> Result<Vec<CacheEntryManifest>> {
    let mut manifests = Vec::new();
    if !cache_dir.exists() {
        return Ok(manifests);
    }
    let mut stack = vec![cache_dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).context(format!("failed to read {}", dir.display()));
            }
        };
        for entry in entries {
            let entry = entry.context(format!("failed to read entry in {}", dir.display()))?;
            let path = entry.path();
            if entry
                .file_type()
                .context(format!("failed to read file type for {}", path.display()))?
                .is_dir()
            {
                // Never recurse into a staged-input directory: its tracking
                // sidecar is a SIBLING (`<dir>.{dataset,model}.json`), and its
                // contents may include unrelated `*.json` (e.g. a model
                // snapshot's `config.json`, or even a data file literally named
                // `x.dataset.json`) that must not be parsed as a manifest.
                if is_staged_input_dir(&path) {
                    // A cluster-side hf:// download leaves only an in-dir
                    // completion marker (no sibling sidecar); synthesize its
                    // manifest so `cache list`/`prune` see it. A dir WITH a
                    // sidecar is listed via that sidecar file below instead.
                    if let Some(manifest) = staged_input_manifest_from_marker(&path)? {
                        manifests.push(manifest);
                    }
                    continue;
                }
                stack.push(path);
                continue;
            }
            let is_manifest = path.extension() == Some(OsStr::new("json"));
            if !is_manifest {
                continue;
            }
            if !looks_like_manifest_path(&path) {
                continue;
            }
            let artifact = artifact_path_from_manifest_path(&path);
            // A staged-input sidecar is only valid when its reconstructed
            // artifact directory actually exists as a sibling: this rejects a
            // stray `<x>.dataset.json` data file inside an unrelated tree.
            if is_staged_input_sidecar(&path) && !artifact.is_dir() {
                continue;
            }
            let raw =
                fs::read_to_string(&path).context(format!("failed to read {}", path.display()))?;
            let mut manifest: CacheEntryManifest = serde_json::from_str(&raw)
                .context(format!("failed to parse {}", path.display()))?;
            manifest.artifact_path = artifact.display().to_string();
            manifests.push(manifest);
        }
    }
    manifests.sort_by(|a, b| a.artifact_path.cmp(&b.artifact_path));
    Ok(manifests)
}

/// The exact cache entries a prune selected at preview time, plus the rule
/// that selected them.
///
/// Executing a plan ([`execute_prune_plan`]) only ever touches these entries:
/// an artifact created, or one that crossed the age cutoff, after the preview
/// is left alone. Each candidate is re-checked under its locks right before
/// removal and skipped when it disappeared, was rebuilt (different kind or
/// cache key), was used again, or became referenced.
#[derive(Debug, Clone)]
pub struct CachePrunePlan {
    cache_dir: PathBuf,
    candidates: Vec<CacheEntryManifest>,
    criterion: PruneCriterion,
}

#[derive(Debug, Clone)]
enum PruneCriterion {
    /// Last use (or creation) at or before this Unix timestamp.
    Age { cutoff: u64 },
    /// Not among these comparable (absolute, symlink-resolved) artifact paths.
    Unused { referenced: HashSet<PathBuf> },
}

impl PruneCriterion {
    fn selects(&self, manifest: &CacheEntryManifest) -> bool {
        match self {
            Self::Age { cutoff } => manifest.last_used_at.max(manifest.created_at) <= *cutoff,
            Self::Unused { referenced } => {
                !referenced.contains(&comparable_path(Path::new(&manifest.artifact_path)))
            }
        }
    }
}

impl CachePrunePlan {
    /// Artifact paths selected for removal, as they were found in the cache.
    #[must_use]
    pub fn artifact_paths(&self) -> Vec<PathBuf> {
        self.candidates
            .iter()
            .map(|manifest| PathBuf::from(&manifest.artifact_path))
            .collect()
    }

    fn select(cache_dir: &Path, criterion: PruneCriterion) -> Result<Self> {
        let candidates = scan_cache(cache_dir)?
            .into_iter()
            .filter(|manifest| criterion.selects(manifest))
            .collect();
        Ok(Self {
            cache_dir: cache_dir.to_path_buf(),
            candidates,
            criterion,
        })
    }
}

/// Removes the entries selected by `plan` and nothing else.
///
/// # Errors
///
/// Returns an error when a selected manifest or artifact cannot be removed.
pub fn execute_prune_plan(plan: &CachePrunePlan) -> Result<CachePruneResult> {
    execute_prune_plan_with_hook(plan, |_| {})
}

fn execute_prune_plan_with_hook(
    plan: &CachePrunePlan,
    mut before_remove: impl FnMut(&CacheEntryManifest),
) -> Result<CachePruneResult> {
    let mut removed = Vec::new();
    for manifest in &plan.candidates {
        before_remove(manifest);
        if remove_manifest_and_artifact_if(&plan.cache_dir, manifest, |current| {
            plan.criterion.selects(current)
        })? {
            removed.push(PathBuf::from(&manifest.artifact_path));
        }
    }
    reap_empty_transient_scratch_dirs(&plan.cache_dir);
    Ok(CachePruneResult { removed })
}

/// A teardown can only remove committed image files named by the approved
/// submission. Staged datasets and arbitrary user paths are never candidates.
#[derive(Debug, Clone)]
pub(crate) struct TrackedImagePurge {
    cache_dir: PathBuf,
    resolved_cache_dir: PathBuf,
    candidates: Vec<CacheEntryManifest>,
}

impl TrackedImagePurge {
    pub(crate) fn plan(cache_dir: &Path, paths: &[PathBuf], protected: &[PathBuf]) -> Result<Self> {
        let protected: HashSet<_> = protected.iter().map(|p| comparable_path(p)).collect();
        let mut candidates = Vec::new();
        for path in paths {
            if !protected.contains(&comparable_path(path))
                && let Some(manifest) = managed_image(cache_dir, path)?
            {
                candidates.push(manifest);
            }
        }
        Ok(Self {
            cache_dir: cache_dir.to_owned(),
            resolved_cache_dir: comparable_path(cache_dir),
            candidates,
        })
    }

    pub(crate) fn paths(&self) -> Vec<PathBuf> {
        self.candidates
            .iter()
            .map(|m| PathBuf::from(&m.artifact_path))
            .collect()
    }

    /// Revalidate the original selection under prepare's locks. A subsequent
    /// submission or rebuild can only narrow the approved deletion set.
    pub(crate) fn execute(&self, protected: &[PathBuf]) -> Result<Vec<PathBuf>> {
        let protected: HashSet<_> = protected.iter().map(|p| comparable_path(p)).collect();
        let mut removed = Vec::new();
        for selected in &self.candidates {
            let path = Path::new(&selected.artifact_path);
            if protected.contains(&comparable_path(path))
                || !is_image_file(&self.cache_dir, path)
                || comparable_path(&self.cache_dir) != self.resolved_cache_dir
            {
                continue;
            }
            let _build = acquire_image_artifact_build_lock(path)?;
            with_manifest_lock(path, || -> Result<()> {
                if comparable_path(&self.cache_dir) != self.resolved_cache_dir {
                    return Ok(());
                }
                let Some(current) = managed_image(&self.cache_dir, path)? else {
                    return Ok(());
                };
                if current.cache_key != selected.cache_key
                    || current.created_at != selected.created_at
                    || current.last_used_at != selected.last_used_at
                    || current.content_digest != selected.content_digest
                    || current.content_digest.is_none()
                    || current.content_digest != super::manifest::sha256_artifact_file(path)
                {
                    return Ok(());
                }
                // Never recurse, even if a directory replaced the image.
                fs::remove_file(path)
                    .with_context(|| format!("failed to purge {}", path.display()))?;
                let sidecar = manifest_path_for(path);
                fs::remove_file(&sidecar)
                    .with_context(|| format!("failed to remove {}", sidecar.display()))?;
                remove_artifact_digest_cache_if_exists(path)?;
                removed.push(path.to_owned());
                Ok(())
            })?;
        }
        Ok(removed)
    }
}

fn is_image_file(cache_dir: &Path, path: &Path) -> bool {
    let Some(parent) = path.parent() else {
        return false;
    };
    cache_dir.is_absolute()
        && (parent == cache_dir.join("base") || parent == cache_dir.join("prepared"))
        && matches!(
            path.extension().and_then(OsStr::to_str),
            Some("sqsh" | "sif")
        )
        && fs::symlink_metadata(parent).is_ok_and(|m| m.is_dir())
        && fs::symlink_metadata(path).is_ok_and(|m| m.is_file())
        && fs::symlink_metadata(manifest_path_for(path)).is_ok_and(|m| m.is_file())
}

fn managed_image(cache_dir: &Path, path: &Path) -> Result<Option<CacheEntryManifest>> {
    if !is_image_file(cache_dir, path) {
        return Ok(None);
    }
    let Some(entry) = read_manifest_file_if_exists(&manifest_path_for(path))? else {
        return Ok(None);
    };
    let expected_kind = if path.parent() == Some(cache_dir.join("base").as_path()) {
        CacheEntryKind::Base
    } else {
        CacheEntryKind::Prepared
    };
    let key = &entry.cache_key;
    let valid = entry.kind == expected_kind
        && Path::new(&entry.artifact_path) == path
        && entry.content_digest.is_some()
        && key.len() == 64
        && key.bytes().all(|b| b.is_ascii_hexdigit())
        && path
            .file_name()
            .and_then(OsStr::to_str)
            .and_then(|name| name.split_once('-'))
            .is_some_and(|(prefix, _)| prefix == crate::domain::short_digest_prefix(key));
    Ok(valid.then_some(entry))
}

/// Removes cached artifacts whose last-use time is older than the cutoff.
///
/// # Errors
///
/// Returns an error when cache manifests cannot be scanned or when a stale
/// manifest or artifact cannot be removed.
pub fn prune_by_age(cache_dir: &Path, age_days: u64) -> Result<CachePruneResult> {
    prune_by_age_with_hook(cache_dir, age_days, |_| {})
}

/// Plans age-based cache pruning without deleting anything: the artifacts
/// whose last use is at or before the age cutoff at the time of the scan.
///
/// # Errors
///
/// Returns an error when cache manifests cannot be scanned.
pub fn plan_prune_by_age(cache_dir: &Path, age_days: u64) -> Result<CachePrunePlan> {
    CachePrunePlan::select(
        cache_dir,
        PruneCriterion::Age {
            cutoff: age_cutoff(age_days),
        },
    )
}

fn age_cutoff(age_days: u64) -> u64 {
    unix_timestamp_now().saturating_sub(age_days.saturating_mul(SECONDS_PER_DAY))
}

pub(super) fn prune_by_age_with_hook(
    cache_dir: &Path,
    age_days: u64,
    before_remove: impl FnMut(&CacheEntryManifest),
) -> Result<CachePruneResult> {
    execute_prune_plan_with_hook(&plan_prune_by_age(cache_dir, age_days)?, before_remove)
}

/// Removes cached artifacts that are not referenced by the given runtime plan.
///
/// # Errors
///
/// Returns an error when cache manifests cannot be scanned or when an unused
/// manifest or artifact cannot be removed.
pub fn prune_all_unused(cache_dir: &Path, plan: &RuntimePlan) -> Result<CachePruneResult> {
    execute_prune_plan(&plan_prune_all_unused(cache_dir, plan)?)
}

/// Reap empty legacy scratch directories named only by PID. Current builds
/// reserve a unique directory that can be empty while they wait on an image
/// lock. Only the owning prepare may remove those directories.
fn reap_empty_transient_scratch_dirs(cache_dir: &Path) {
    let scratch_parent = cache_dir.join("enroot/tmp");
    let Ok(entries) = fs::read_dir(&scratch_parent) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let legacy = [
            "hpc-compose-enroot-",
            "hpc-compose-enroot-data-",
            "hpc-compose-sif-sandbox-",
        ]
        .iter()
        .any(|prefix| {
            name_str
                .strip_prefix(prefix)
                .is_some_and(|pid| !pid.is_empty() && pid.bytes().all(|byte| byte.is_ascii_digit()))
        });
        if legacy {
            let _ = fs::remove_dir(entry.path());
        }
    }
}

/// Plans cached artifact removal for artifacts not referenced by the runtime
/// plan, without deleting anything.
///
/// Scanned and referenced paths are both made absolute and symlink-resolved
/// before comparison, so a relative or symlinked `--cache-dir` spelling never
/// misclassifies an artifact the plan still uses.
///
/// # Errors
///
/// Returns an error when cache manifests cannot be scanned.
pub fn plan_prune_all_unused(cache_dir: &Path, plan: &RuntimePlan) -> Result<CachePrunePlan> {
    let referenced = referenced_artifacts(plan)
        .iter()
        .map(|path| comparable_path(path))
        .collect();
    CachePrunePlan::select(cache_dir, PruneCriterion::Unused { referenced })
}

/// An absolute, symlink-resolved spelling of `path` for equality checks. The
/// path itself is canonicalized when it exists; otherwise its deepest existing
/// ancestor is, and the missing tail is appended lexically.
fn comparable_path(path: &Path) -> PathBuf {
    crate::path_util::comparable_path(path)
}

/// Returns the artifact paths referenced by a runtime plan.
#[must_use]
pub(super) fn referenced_artifacts(plan: &RuntimePlan) -> HashSet<PathBuf> {
    let mut referenced = HashSet::new();
    for service in &plan.ordered_services {
        if !matches!(service.source, ImageSource::Host)
            && !service.runtime_image.as_os_str().is_empty()
        {
            referenced.insert(service.runtime_image.clone());
        }
        if matches!(service.source, ImageSource::Remote(_)) {
            referenced.insert(base_image_path_for_backend(
                &plan.cache_dir,
                service,
                plan.runtime.backend,
            ));
        }
    }
    // Staged inputs referenced by an hf:// stage_in must not be reclaimed by
    // `prune --unused` while a tracked spec still references them. Mirror the
    // key/dir derivation the renderer uses (render/stage.rs).
    for entry in &plan.slurm.stage_in {
        if let Some(hf) = &entry.hf {
            let kind = hf.as_staged_input_kind();
            let spec = dataset::StagedInputSpec::new(kind, hf.uri(), Some(hf.revision.clone()));
            let key = dataset::dataset_cache_key(&spec);
            referenced.insert(dataset::staged_input_dir(&plan.cache_dir, kind, &key));
        }
    }
    referenced
}

fn remove_manifest_and_artifact_if(
    cache_dir: &Path,
    selected: &CacheEntryManifest,
    should_remove: impl FnOnce(&CacheEntryManifest) -> bool,
) -> Result<bool> {
    let artifact = PathBuf::from(&selected.artifact_path);
    // Image prepare publishes under the strict build lock and then commits its
    // sidecar under the manifest lock. Destructive cache operations must take
    // those locks in the same order so prune cannot remove the freshly renamed
    // artifact in the short artifact->manifest commit window.
    let _build_lock = matches!(
        &selected.kind,
        CacheEntryKind::Base | CacheEntryKind::Prepared | CacheEntryKind::Unknown
    )
    .then(|| acquire_image_artifact_build_lock(&artifact))
    .transpose()?;
    with_manifest_lock(&artifact, || {
        let manifest_path = sidecar_manifest_path_for_kind(&artifact, &selected.kind);
        let mut current = match read_manifest_file_if_exists(&manifest_path)? {
            Some(current) => current,
            None => match staged_input_manifest_from_marker(&artifact)? {
                Some(current) => current,
                None => return Ok(false),
            },
        };
        current.artifact_path = artifact.display().to_string();
        if current.kind != selected.kind
            || current.cache_key != selected.cache_key
            || !should_remove(&current)
        {
            return Ok(false);
        }
        remove_manifest_and_artifact_unlocked(cache_dir, &current)?;
        Ok(true)
    })
}

fn remove_manifest_and_artifact_unlocked(
    cache_dir: &Path,
    manifest: &CacheEntryManifest,
) -> Result<()> {
    let artifact = Path::new(&manifest.artifact_path);
    let manifest_path = sidecar_manifest_path_for_kind(artifact, &manifest.kind);
    // Staged inputs (`Dataset`/`Model`) are directories; image artifacts are
    // single files. `symlink_metadata` avoids following a dangling symlink.
    match fs::symlink_metadata(artifact) {
        Ok(meta) if meta.is_dir() => {
            fs::remove_dir_all(artifact)
                .context(format!("failed to remove {}", artifact.display()))?;
        }
        Ok(_) => {
            fs::remove_file(artifact)
                .context(format!("failed to remove {}", artifact.display()))?;
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err).context(format!("failed to stat {}", artifact.display()));
        }
    }
    if manifest_path.exists() {
        fs::remove_file(&manifest_path)
            .context(format!("failed to remove {}", manifest_path.display()))?;
    }
    remove_artifact_digest_cache_if_exists(artifact)?;
    // Advisory lock sidecars are permanent by contract. Unlinking one while a
    // writer holds it lets another process lock a different inode and defeats
    // mutual exclusion. The empty file is harmless after its entry is pruned.
    prune_empty_parents(cache_dir, artifact.parent());
    Ok(())
}

fn remove_artifact_digest_cache_if_exists(artifact: &Path) -> Result<()> {
    let digest_cache = crate::tracked_paths::artifact_digest_cache_path(artifact);
    match fs::remove_file(&digest_cache) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).context(format!("failed to remove {}", digest_cache.display())),
    }
}

/// Resolves the sidecar-manifest path for an artifact given its kind. Image
/// entries (`Base`/`Prepared`/`Unknown`) use the `<artifact>.json` sibling;
/// staged inputs use the `<staged_dir>.{dataset,model}.json` sidecar so the
/// directory artifact itself stays free of metadata.
fn sidecar_manifest_path_for_kind(artifact: &Path, kind: &CacheEntryKind) -> PathBuf {
    dataset::sidecar_path_for_cache_kind(artifact, kind)
        .unwrap_or_else(|| manifest_path_for(artifact))
}

/// Collision-safe removal of now-empty parent dirs after an artifact entry is
/// reaped. Walks upward from `start` calling `rmdir` (never recursive), stops at
/// (and never removes) `cache_dir`, and swallows `DirectoryNotEmpty`/`NotFound`
/// so a concurrent writer repopulating a dir, or a racing reaper, is benign
/// (TOCTOU-safe: we rely on rmdir's atomic empty-check, not a prior is_empty).
pub(super) fn prune_empty_parents(cache_dir: &Path, start: Option<&Path>) {
    let cache_dir = crate::path_util::normalize_path(cache_dir.to_path_buf());
    let mut current = match start {
        Some(path) => crate::path_util::normalize_path(path.to_path_buf()),
        None => return,
    };
    loop {
        if current == cache_dir || !current.starts_with(&cache_dir) {
            return;
        }
        match fs::remove_dir(&current) {
            Ok(()) => {}
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::DirectoryNotEmpty | std::io::ErrorKind::NotFound
                ) =>
            {
                return;
            }
            Err(_) => return,
        }
        match current.parent() {
            Some(parent) => current = parent.to_path_buf(),
            None => return,
        }
    }
}

fn looks_like_manifest_path(path: &Path) -> bool {
    dataset::is_sidecar_path(path)
        || path
            .file_name()
            .and_then(|name| name.to_str())
            .map(|name| {
                name.ends_with(".sqsh.json")
                    || name.ends_with(".squashfs.json")
                    || name.ends_with(".sif.json")
            })
            .unwrap_or(false)
}

/// Whether `path`'s file name is a staged-input sidecar
/// (`<dir>.dataset.json`/`<dir>.model.json`/`<dir>.source.json`).
fn is_staged_input_sidecar(path: &Path) -> bool {
    dataset::is_sidecar_path(path)
}

/// Whether `dir` is a staged-input store directory, detected by either a
/// sibling `<dir>.{dataset,model}.json` tracking sidecar, the atomic in-dir CAS
/// completion record, or the cluster-side hf:// completion marker.
fn is_staged_input_dir(dir: &Path) -> bool {
    dataset::has_sidecar(dir)
        || dir.join(dataset::STAGED_COMPLETE_MARKER).is_file()
        || dir.join(dataset::HF_COMPLETE_MARKER).is_file()
}

/// Synthesizes a cache manifest for a cluster-staged hf:// directory that has
/// only the in-dir completion marker (no sibling sidecar), so `cache list` and
/// `prune` track it. Returns `None` for a dir that has a sidecar (it is listed
/// via that sidecar file instead, avoiding a double count) or that is not a
/// recognized `datasets`/`models` staged dir.
fn staged_input_manifest_from_marker(dir: &Path) -> Result<Option<CacheEntryManifest>> {
    let completion = dataset::read_staged_completion(dir)?;
    if dataset::has_sidecar(dir) {
        return Ok(None);
    }
    if let Some(completion) = completion {
        let marker = dir.join(dataset::STAGED_COMPLETE_MARKER);
        let used = fs::metadata(&marker)
            .and_then(|meta| meta.modified())
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_secs());
        return Ok(Some(CacheEntryManifest {
            kind: dataset::staged_input_manifest_kind(completion.kind),
            artifact_path: dir.display().to_string(),
            service_names: Vec::new(),
            cache_key: completion.cache_key,
            source_image: completion.uri.clone(),
            registry: None,
            prepare_commands: Vec::new(),
            prepare_env: Vec::new(),
            prepare_root: None,
            prepare_mounts: Vec::new(),
            force_rebuild_due_to_mounts: false,
            created_at: used,
            last_used_at: used,
            tool_version: env!("CARGO_PKG_VERSION").to_string(),
            uri: Some(completion.uri),
            revision: completion.revision,
            content_digest: completion.content_digest,
            registry_digest: None,
            base_content_digest: None,
            prepare_recipe_sha256: None,
            verification: None,
        }));
    }

    let marker = dir.join(dataset::HF_COMPLETE_MARKER);
    if !marker.is_file() {
        return Ok(None);
    }
    let kind = match dir.parent().and_then(|p| p.file_name()?.to_str()) {
        Some("datasets") => CacheEntryKind::Dataset,
        Some("models") => CacheEntryKind::Model,
        _ => return Ok(None),
    };
    let used = fs::metadata(&marker)
        .and_then(|meta| meta.modified())
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_secs());
    Ok(Some(CacheEntryManifest {
        kind,
        artifact_path: dir.display().to_string(),
        service_names: Vec::new(),
        cache_key: dir
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string(),
        source_image: String::new(),
        registry: None,
        prepare_commands: Vec::new(),
        prepare_env: Vec::new(),
        prepare_root: None,
        prepare_mounts: Vec::new(),
        force_rebuild_due_to_mounts: false,
        created_at: used,
        last_used_at: used,
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        uri: None,
        revision: None,
        content_digest: None,
        registry_digest: None,
        base_content_digest: None,
        prepare_recipe_sha256: None,
        verification: None,
    }))
}

fn artifact_path_from_manifest_path(path: &Path) -> PathBuf {
    if let Some(artifact) = dataset::artifact_path_from_sidecar(path) {
        return artifact;
    }
    let filename = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    // Staged-input sidecars are `<staged_dir>.{dataset,model}.json` siblings of
    // the staged DIRECTORY: stripping the full suffix reconstructs that
    // directory, not a phantom `<staged_dir>.dataset` file. Image manifests are
    // `<artifact>.json` and strip only the trailing `.json`.
    let artifact_filename = filename.strip_suffix(".json").unwrap_or(filename);
    path.with_file_name(artifact_filename)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prune_and_tracked_purge_remove_artifact_digest_cache_sidecars() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let cache_dir = tmpdir.path().join("cache");
        let key = "a".repeat(64);
        let prefix = crate::domain::short_digest_prefix(&key);

        // 1. `remove_manifest_and_artifact_unlocked` deletes the digest cache
        //    sidecar so `prune_empty_parents` can remove now-empty subdirs.
        let nested_dir = cache_dir.join("base/sub");
        fs::create_dir_all(&nested_dir).expect("nested dir");
        let pruned_img = nested_dir.join(format!("{prefix}-app.sqsh"));
        fs::write(&pruned_img, b"pruned-image").expect("write pruned img");
        let pruned_manifest = manifest_path_for(&pruned_img);
        fs::write(&pruned_manifest, "{}").expect("write manifest");
        let pruned_digest_cache = crate::tracked_paths::artifact_digest_cache_path(&pruned_img);
        fs::write(&pruned_digest_cache, "{}").expect("write digest cache");

        let entry = CacheEntryManifest {
            kind: CacheEntryKind::Base,
            artifact_path: pruned_img.display().to_string(),
            service_names: vec!["app".to_string()],
            cache_key: key.clone(),
            source_image: "docker://alpine:3.20".to_string(),
            registry: None,
            prepare_commands: Vec::new(),
            prepare_env: Vec::new(),
            prepare_root: None,
            prepare_mounts: Vec::new(),
            force_rebuild_due_to_mounts: false,
            created_at: 1,
            last_used_at: 1,
            tool_version: env!("CARGO_PKG_VERSION").to_string(),
            uri: None,
            revision: None,
            content_digest: None,
            registry_digest: None,
            base_content_digest: None,
            prepare_recipe_sha256: None,
            verification: None,
        };
        remove_manifest_and_artifact_unlocked(&cache_dir, &entry).expect("remove unlocked");
        assert!(!pruned_img.exists());
        assert!(!pruned_manifest.exists());
        assert!(
            !pruned_digest_cache.exists(),
            "prune must delete artifact digest cache sidecar"
        );
        assert!(
            !nested_dir.exists(),
            "empty parent dir should be removed once digest cache sidecar is deleted"
        );

        // 2. `TrackedImagePurge::execute` also deletes the digest cache sidecar.
        let base_dir = cache_dir.join("base");
        fs::create_dir_all(&base_dir).expect("base dir");
        let purged_img = base_dir.join(format!("{prefix}-purged.sqsh"));
        fs::write(&purged_img, b"purged-image").expect("write purged img");
        let _manifest = super::super::manifest::upsert_base_manifest_with_digest(
            &purged_img,
            "app",
            &ImageSource::Remote("docker://alpine:3.20".to_string()),
            &key,
            true,
        )
        .expect("upsert manifest");
        let purged_digest_cache = crate::tracked_paths::artifact_digest_cache_path(&purged_img);
        fs::write(&purged_digest_cache, "{}").expect("write digest cache");

        let purge = TrackedImagePurge::plan(&cache_dir, std::slice::from_ref(&purged_img), &[])
            .expect("plan purge");
        assert_eq!(purge.paths(), vec![purged_img.clone()]);
        let removed = purge.execute(&[]).expect("execute purge");
        assert_eq!(removed, vec![purged_img.clone()]);
        assert!(!purged_img.exists());
        assert!(!manifest_path_for(&purged_img).exists());
        assert!(
            !purged_digest_cache.exists(),
            "tracked purge must delete artifact digest cache sidecar"
        );
    }
}
