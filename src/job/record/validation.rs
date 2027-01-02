//! Submission record validation, filesystem locking, and bounded path resolution.

use std::cmp::Ordering;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use thiserror::Error;

use crate::job::model::{SUBMISSION_SCHEMA_VERSION, SubmissionRecord};
use crate::tracked_paths;

use super::index::LATEST_INDEX_FILE_NAME;
use super::{jobs_dir_for, metadata_root_for};

pub(super) const SUBMISSION_RECORD_LOCK_TIMEOUT: Duration = Duration::from_secs(30);

/// Typed location-validation error returned when a persisted submission record
/// references a different metadata root or a non-local/non-direct runtime path
/// (for example, portable relative paths inside an unpacked read-only archive).
#[derive(Debug, Error)]
pub enum SubmissionRecordLocationError {
    /// The record's `compose_file` resolves to a different metadata root than
    /// the directory currently being inspected.
    #[error(
        "submission record {} belongs to metadata root {}, not {}",
        record_path.display(),
        record_metadata_root.display(),
        expected_metadata_root.display()
    )]
    MetadataRootMismatch {
        /// Path to the offending submission record file.
        record_path: PathBuf,
        /// Metadata root derived from the record's own `compose_file`.
        record_metadata_root: PathBuf,
        /// Metadata root expected by the active project directory.
        expected_metadata_root: PathBuf,
    },
    /// A runtime/cache path stored in the record is not an absolute direct
    /// child named `<job_id>` beneath its expected parent root.
    #[error(
        "submission record {} has unsafe {label} {}; expected a direct per-job child named {:?} under {}",
        record_path.display(),
        candidate.display(),
        job_id,
        parent.display()
    )]
    UnsafeDirectJobChild {
        /// Path to the offending submission record file.
        record_path: PathBuf,
        /// Human-readable role of the invalid path (for example `"runtime root"`).
        label: &'static str,
        /// Candidate path extracted from the submission record.
        candidate: PathBuf,
        /// Expected direct child directory name (`job_id`).
        job_id: String,
        /// Expected parent directory for per-job subdirectories.
        parent: PathBuf,
    },
}

#[cfg(test)]
pub(super) fn validate_submission_record(
    record: SubmissionRecord,
    path: &Path,
) -> Result<SubmissionRecord> {
    validate_submission_record_fields(&record, path)?;
    Ok(record)
}

pub(super) fn validate_submission_record_fields(
    record: &SubmissionRecord,
    path: &Path,
) -> Result<()> {
    // Guard teardown/cleanup against a corrupt or hand-tampered record: an empty
    // job id would collapse the per-job runtime/enroot paths to their shared
    // parents (e.g. `<cache_dir>/runtime/`), so refuse to use such a record.
    if record.job_id.trim().is_empty() {
        bail!(
            "submission record {} has an empty job id; refusing to use it for tracking/cleanup",
            path.display()
        );
    }
    validate_job_id_component(&record.job_id, path)?;
    if record.schema_version > SUBMISSION_SCHEMA_VERSION {
        bail!(
            "submission record {} uses schema version {} but this version of hpc-compose only supports up to {}; please upgrade hpc-compose",
            path.display(),
            record.schema_version,
            SUBMISSION_SCHEMA_VERSION
        );
    }
    if let Some(sha) = record.script_sha256.as_deref()
        && (sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        bail!(
            "submission record {} has invalid script_sha256 {:?}; expected 64 ASCII hex characters",
            path.display(),
            sha
        );
    }
    Ok(())
}

pub(in crate::job) fn validate_job_id_component(job_id: &str, path: &Path) -> Result<()> {
    let mut components = Path::new(job_id).components();
    let is_one_normal_component = matches!(
        (components.next(), components.next()),
        (Some(std::path::Component::Normal(component)), None)
            if component == std::ffi::OsStr::new(job_id)
    );
    let has_control_char = job_id.chars().any(char::is_control);
    if job_id.trim() != job_id || has_control_char || !is_one_normal_component {
        bail!(
            "submission record {} has job id {:?}, which is not a safe path component; refusing to use it for tracking/cleanup",
            path.display(),
            job_id
        );
    }
    Ok(())
}

pub(in crate::job) fn checked_record_path_for_job_id(
    compose_file: &Path,
    job_id: &str,
) -> Result<PathBuf> {
    let jobs_dir = jobs_dir_for(compose_file);
    validate_job_id_component(job_id, &jobs_dir)?;
    Ok(jobs_dir.join(format!("{job_id}.json")))
}

pub(super) fn managed_directory_exists(path: &Path, label: &str) -> Result<bool> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to inspect {label} {}", path.display()));
        }
    };
    ensure!(
        metadata.file_type().is_dir() && !metadata.file_type().is_symlink(),
        "managed {label} {} must be a real directory, not a symlink or another file type",
        path.display()
    );
    Ok(true)
}

fn create_managed_directory(path: &Path, label: &str) -> Result<()> {
    if managed_directory_exists(path, label)? {
        return Ok(());
    }
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to create managed {label} {}", path.display()));
        }
    }
    ensure!(
        managed_directory_exists(path, label)?,
        "managed {label} {} disappeared after creation",
        path.display()
    );
    Ok(())
}

pub(super) fn ensure_managed_record_directories(compose_file: &Path) -> Result<()> {
    let metadata_root = metadata_root_for(compose_file);
    create_managed_directory(&metadata_root, "metadata directory")?;
    create_managed_directory(
        &metadata_root.join(tracked_paths::JOBS_DIR_NAME),
        "jobs directory",
    )
}

pub(in crate::job) fn validate_managed_record_directories(compose_file: &Path) -> Result<()> {
    ensure!(
        managed_record_directories_exist(compose_file)?,
        "managed record directories for {} do not exist",
        compose_file.display()
    );
    Ok(())
}

pub(super) fn managed_record_directories_exist(compose_file: &Path) -> Result<bool> {
    let metadata_root = metadata_root_for(compose_file);
    if !managed_directory_exists(&metadata_root, "metadata directory")? {
        return Ok(false);
    }
    let jobs_dir = metadata_root.join(tracked_paths::JOBS_DIR_NAME);
    managed_directory_exists(&jobs_dir, "jobs directory")
}

pub(super) fn path_is_regular_file(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            ensure!(
                metadata.file_type().is_file() && !metadata.file_type().is_symlink(),
                "managed record {} is not a regular file",
                path.display()
            );
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error)
            .with_context(|| format!("failed to inspect managed record {}", path.display())),
    }
}

pub(super) fn submission_records_equal(
    left: &SubmissionRecord,
    right: &SubmissionRecord,
) -> Result<bool> {
    let left =
        serde_json::to_value(left).context("failed to compare canonical submission record")?;
    let right =
        serde_json::to_value(right).context("failed to compare candidate submission record")?;
    Ok(left == right)
}

fn submission_record_lock_path(record_path: &Path) -> PathBuf {
    record_path.with_extension("json.lock")
}

pub(in crate::job) fn lock_submission_record(
    record_path: &Path,
) -> Result<crate::secure_io::StrictFlockGuard> {
    let lock_path = submission_record_lock_path(record_path);
    crate::secure_io::acquire_flock_strict(
        &lock_path,
        crate::secure_io::LockKind::Exclusive,
        SUBMISSION_RECORD_LOCK_TIMEOUT,
    )
    .with_context(|| format!("failed to lock submission record {}", record_path.display()))
}

pub(super) fn latest_pointer_lock_path(latest_path: &Path) -> PathBuf {
    latest_path.with_extension("json.lock")
}

pub(super) fn lock_latest_pointer(
    latest_path: &Path,
) -> Result<crate::secure_io::StrictFlockGuard> {
    let lock_path = latest_pointer_lock_path(latest_path);
    if let Ok(metadata) = fs::symlink_metadata(&lock_path) {
        ensure!(
            metadata.file_type().is_file() && !metadata.file_type().is_symlink(),
            "latest-pointer lock {} is not a regular file",
            lock_path.display()
        );
    }
    crate::secure_io::acquire_flock_strict(
        &lock_path,
        crate::secure_io::LockKind::Exclusive,
        SUBMISSION_RECORD_LOCK_TIMEOUT,
    )
    .with_context(|| format!("failed to lock latest pointer {}", latest_path.display()))
}

fn latest_index_lock_path(metadata_root: &Path) -> PathBuf {
    metadata_root.join(format!("{LATEST_INDEX_FILE_NAME}.lock"))
}

pub(super) fn lock_latest_index(
    metadata_root: &Path,
) -> Result<crate::secure_io::StrictFlockGuard> {
    let lock_path = latest_index_lock_path(metadata_root);
    if let Ok(metadata) = fs::symlink_metadata(&lock_path) {
        ensure!(
            metadata.file_type().is_file() && !metadata.file_type().is_symlink(),
            "latest-index lock {} is not a regular file",
            lock_path.display()
        );
    }
    crate::secure_io::acquire_flock_strict(
        &lock_path,
        crate::secure_io::LockKind::Exclusive,
        SUBMISSION_RECORD_LOCK_TIMEOUT,
    )
    .with_context(|| {
        format!(
            "failed to lock latest index under {}",
            metadata_root.display()
        )
    })
}

pub(in crate::job) fn normalized(path: &Path) -> PathBuf {
    crate::path_util::normalize_path(path.to_path_buf())
}

pub(super) fn paths_equivalent(left: &Path, right: &Path) -> bool {
    normalized(left) == normalized(right)
        || match (fs::canonicalize(left), fs::canonicalize(right)) {
            (Ok(left), Ok(right)) => left == right,
            _ => false,
        }
}

/// Compare primary file names inside equivalent parent directories, even if a
/// submitted file has been removed. Distinct sibling names stay distinct.
pub(in crate::job) fn same_primary_file(left: &Path, right: &Path) -> bool {
    left.file_name() == right.file_name()
        && paths_equivalent(&metadata_root_for(left), &metadata_root_for(right))
}

pub(super) fn compare_submission_records(
    left: &SubmissionRecord,
    right: &SubmissionRecord,
) -> Ordering {
    left.submitted_at
        .cmp(&right.submitted_at)
        .then_with(|| left.job_id.cmp(&right.job_id))
}

pub(in crate::job) fn owned_archived_script_path(record: &SubmissionRecord) -> Option<PathBuf> {
    let archive_path = record.archived_script_path.as_deref()?;
    let expected =
        tracked_paths::submitted_script_archive_path_for(&record.compose_file, &record.job_id);
    (normalized(archive_path) == normalized(&expected)).then_some(expected)
}

pub(in crate::job) fn validate_direct_job_child(
    label: &'static str,
    candidate: &Path,
    parent: &Path,
    job_id: &str,
    record_path: &Path,
) -> Result<()> {
    let parent = normalized(parent);
    let candidate = normalized(candidate);
    if !parent.is_absolute()
        || !candidate.is_absolute()
        || candidate.parent() != Some(parent.as_path())
        || candidate.file_name() != Some(std::ffi::OsStr::new(job_id))
    {
        return Err(SubmissionRecordLocationError::UnsafeDirectJobChild {
            record_path: record_path.to_path_buf(),
            label,
            candidate,
            job_id: job_id.to_string(),
            parent,
        }
        .into());
    }
    Ok(())
}

pub(super) fn runtime_root_parent_for_record(record: &SubmissionRecord) -> PathBuf {
    record
        .runtime_root
        .clone()
        .unwrap_or_else(|| tracked_paths::runtime_root_for(&record.submit_dir))
}

fn expected_managed_batch_log(record: &SubmissionRecord) -> PathBuf {
    let filename = tracked_paths::DEFAULT_BATCH_LOG_FILE_PATTERN.replace("%j", &record.job_id);
    runtime_root_parent_for_record(record)
        .join(tracked_paths::LOGS_DIR_NAME)
        .join(filename)
}

pub(super) fn validate_submission_record_location(
    record: &SubmissionRecord,
    record_path: &Path,
    metadata_root: &Path,
    require_job_filename: bool,
) -> Result<()> {
    validate_submission_record_fields(record, record_path)?;
    let metadata_root = normalized(metadata_root);
    let record_metadata_root = normalized(&metadata_root_for(&record.compose_file));
    if !paths_equivalent(&record_metadata_root, &metadata_root) {
        return Err(SubmissionRecordLocationError::MetadataRootMismatch {
            record_path: record_path.to_path_buf(),
            record_metadata_root,
            expected_metadata_root: metadata_root,
        }
        .into());
    }
    if require_job_filename {
        let expected_record_path = metadata_root
            .join(tracked_paths::JOBS_DIR_NAME)
            .join(format!("{}.json", record.job_id));
        if normalized(record_path) != expected_record_path {
            bail!(
                "submission record {} names job {:?}, but its tracked filename must be {}",
                record_path.display(),
                record.job_id,
                expected_record_path.display()
            );
        }
    }

    let runtime_parent = runtime_root_parent_for_record(record);
    validate_direct_job_child(
        "runtime root",
        &live_runtime_job_root_for_record(record),
        &runtime_parent,
        &record.job_id,
        record_path,
    )?;
    validate_direct_job_child(
        "legacy runtime root",
        &metadata_root.join(&record.job_id),
        &metadata_root,
        &record.job_id,
        record_path,
    )?;
    let runtime_cache_parent = record
        .cache_dir
        .join(tracked_paths::ENROOT_RUNTIME_DIR_NAME);
    validate_direct_job_child(
        "runtime cache directory",
        &tracked_paths::enroot_runtime_job_dir(&record.cache_dir, &record.job_id),
        &runtime_cache_parent,
        &record.job_id,
        record_path,
    )?;
    if record.batch_log_managed {
        let expected = normalized(&expected_managed_batch_log(record));
        if normalized(&record.batch_log) != expected {
            bail!(
                "submission record {} marks batch log {} as managed, but the owned path is {}",
                record_path.display(),
                record.batch_log.display(),
                expected.display()
            );
        }
    }
    Ok(())
}

pub(in crate::job) fn validate_submission_record_for_metadata_root(
    record: SubmissionRecord,
    record_path: &Path,
    metadata_root: &Path,
    require_job_filename: bool,
) -> Result<SubmissionRecord> {
    validate_submission_record_location(&record, record_path, metadata_root, require_job_filename)?;
    Ok(record)
}

fn validate_managed_removal_parent(label: &str, parent: &Path) -> Result<()> {
    match fs::symlink_metadata(parent) {
        Ok(metadata) => {
            ensure!(
                metadata.file_type().is_dir() && !metadata.file_type().is_symlink(),
                "managed {label} parent {} must be a real directory; refusing destructive removal through a symlink or another file type",
                parent.display()
            );
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| {
            format!(
                "failed to inspect managed {label} parent {}",
                parent.display()
            )
        }),
    }
}

pub(in crate::job) fn validate_owned_removal_parents(
    record: &SubmissionRecord,
    record_path: &Path,
) -> Result<()> {
    let record_parent = record_path
        .parent()
        .context("canonical submission record has no parent")?;
    validate_managed_removal_parent("record", record_parent)?;

    let runtime_parent = runtime_root_parent_for_record(record);
    validate_managed_removal_parent("runtime", &runtime_parent)?;

    let metadata_root = metadata_root_for(&record.compose_file);
    validate_managed_removal_parent("legacy runtime", &metadata_root)?;

    let runtime_cache_parent = record
        .cache_dir
        .join(tracked_paths::ENROOT_RUNTIME_DIR_NAME);
    validate_managed_removal_parent("runtime cache", &runtime_cache_parent)?;

    if record.batch_log_managed {
        let batch_parent = record
            .batch_log
            .parent()
            .context("managed batch log has no parent")?;
        validate_managed_removal_parent("batch log", batch_parent)?;
    }
    Ok(())
}

/// Returns the tracked log directory for a submission record.
pub fn log_dir_for_record(record: &SubmissionRecord) -> PathBuf {
    record
        .service_logs
        .values()
        .next()
        .and_then(|path| path.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| tracked_paths::latest_logs_dir(&runtime_job_root_for_record(record)))
}

/// Returns true when `path` is safe to open under an optional canonical archive boundary.
pub(crate) fn path_within_boundary(path: &Path, archive_boundary: Option<&Path>) -> bool {
    let Some(boundary) = archive_boundary else {
        return true;
    };
    let Ok(canonical) = fs::canonicalize(path) else {
        return false;
    };
    canonical.starts_with(boundary)
        || fs::canonicalize(boundary)
            .is_ok_and(|canon_boundary| canonical.starts_with(&canon_boundary))
}

/// Returns `true` when `path` resolves to an existing regular file (never a
/// FIFO, socket, device, or directory) and, when `archive_boundary` is set,
/// its canonical path stays within that boundary.
#[must_use]
pub fn is_regular_file_within_boundary(path: &Path, archive_boundary: Option<&Path>) -> bool {
    let Ok(canonical) = fs::canonicalize(path) else {
        return false;
    };
    if let Some(boundary) = archive_boundary {
        let contained = canonical.starts_with(boundary)
            || fs::canonicalize(boundary)
                .is_ok_and(|canon_boundary| canonical.starts_with(&canon_boundary));
        if !contained {
            return false;
        }
    }
    fs::metadata(&canonical).is_ok_and(|meta| meta.is_file())
}

pub(super) fn latest_attempt_dir(
    job_root: &Path,
    archive_boundary: Option<&Path>,
) -> Option<PathBuf> {
    let attempts_dir = tracked_paths::attempts_dir(job_root);
    if !path_within_boundary(&attempts_dir, archive_boundary) {
        return None;
    }
    let entries = fs::read_dir(&attempts_dir).ok()?;
    let mut best: Option<(u32, PathBuf)> = None;
    for entry in entries.flatten() {
        let Some(attempt_num) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        let path = entry.path();
        if path.is_dir()
            && path_within_boundary(&path, archive_boundary)
            && best.as_ref().is_none_or(|(prev, _)| attempt_num > *prev)
        {
            best = Some((attempt_num, path));
        }
    }
    best.map(|(_, path)| path)
}

/// Resolves `<job_root>/<child>` directly when readable (and contained within
/// `archive_boundary` when set), resolving validated resume-layout latest
/// symlinks (`<job_root>/<child> -> attempts/<n>/<child>`) to their real target
/// under `attempts/` and falling back read-only to the single highest numeric
/// `<job_root>/attempts/<latest>/<child>` directory when a moved archive has a
/// broken or out-of-archive latest symlink.
pub(crate) fn latest_or_attempt_child_bounded(
    job_root: &Path,
    archive_boundary: Option<&Path>,
    child_name: &str,
) -> PathBuf {
    let direct = job_root.join(child_name);
    if let Ok(meta) = fs::symlink_metadata(&direct) {
        if !meta.file_type().is_symlink() {
            if path_within_boundary(&direct, archive_boundary) {
                return direct;
            }
        } else if let (Ok(canon_root), Ok(canon_target)) =
            (fs::canonicalize(job_root), fs::canonicalize(&direct))
        {
            let attempts_dir = tracked_paths::attempts_dir(&canon_root);
            if let Ok(rel) = canon_target.strip_prefix(&attempts_dir) {
                let mut comps = rel.components();
                let valid_attempt_child = matches!(
                    (comps.next(), comps.next(), comps.next()),
                    (
                        Some(std::path::Component::Normal(att)),
                        Some(std::path::Component::Normal(child)),
                        None
                    ) if att.to_str().is_some_and(|s| s.parse::<u32>().is_ok())
                        && child == std::ffi::OsStr::new(child_name)
                );
                if valid_attempt_child && path_within_boundary(&canon_target, archive_boundary) {
                    return canon_target;
                }
            }
        }
    }
    if let Some(attempt_dir) = latest_attempt_dir(job_root, archive_boundary) {
        let candidate = attempt_dir.join(child_name);
        if archive_boundary.is_some()
            && fs::symlink_metadata(&candidate).is_ok()
            && !path_within_boundary(&candidate, archive_boundary)
        {
            return attempt_dir.join(format!(".outside-archive-{child_name}"));
        }
        // When an attempt directory exists, stay consistent with that single
        // latest attempt rather than inheriting older attempts' files.
        return candidate;
    }
    if archive_boundary.is_some() && fs::symlink_metadata(&direct).is_ok() {
        // Direct link resolved outside the archive boundary and no contained
        // attempt exists: return a guaranteed-absent sentinel path inside job_root.
        return job_root.join(format!(".outside-archive-{child_name}"));
    }
    direct
}

/// Resolves `<job_root>/<child>` directly when readable, falling back read-only
/// to the latest `<job_root>/attempts/<attempt>/<child>` directory.
pub(super) fn latest_or_attempt_child(job_root: &Path, child_name: &str) -> PathBuf {
    latest_or_attempt_child_bounded(job_root, None, child_name)
}

/// Unconditional per-job runtime directory for live tracked submissions
/// (`<runtime_root_parent>/<job_id>`). Never falls back to bare `runtime_root`
/// so live persistence, validation, and destructive cleanup always stay scoped
/// to a single direct `<job_id>` child.
pub(super) fn live_runtime_job_root_for_record(record: &SubmissionRecord) -> PathBuf {
    runtime_root_parent_for_record(record).join(&record.job_id)
}

pub(super) fn is_flat_single_job_archive_dir(runtime_root: &Path) -> bool {
    runtime_root.join("record.json").is_file()
        && (runtime_root.join(tracked_paths::STATE_FILE_NAME).exists()
            || runtime_root.join(tracked_paths::EVENTS_FILE_NAME).exists()
            || runtime_root
                .join(tracked_paths::HOST_FACTS_FILE_NAME)
                .exists()
            || runtime_root.join(tracked_paths::LOGS_DIR_NAME).exists()
            || runtime_root.join(tracked_paths::METRICS_DIR_NAME).exists()
            || runtime_root.join(tracked_paths::ATTEMPTS_DIR_NAME).exists())
}

/// Returns the tracked runtime root for a submission record.
///
/// Records that carry an explicit `runtime_root` override (schema v3+) address
/// `<runtime_root>/<job_id>` (falling back to `<runtime_root>` directly only
/// for flat single-job unpacked archives carrying `record.json` alongside
/// per-job runtime files at the root); older records and default-layout
/// records fall back to `<submit_dir>/.hpc-compose/<job_id>`.
pub fn runtime_job_root_for_record(record: &SubmissionRecord) -> PathBuf {
    match &record.runtime_root {
        Some(runtime_root) => {
            let joined = runtime_root.join(&record.job_id);
            if !joined.exists() && is_flat_single_job_archive_dir(runtime_root) {
                runtime_root.clone()
            } else {
                joined
            }
        }
        None => tracked_paths::runtime_job_root(&record.submit_dir, &record.job_id),
    }
}

/// Returns the active host directory mounted at `/hpc-compose/job` for a
/// tracked submission.
///
/// For resume-enabled jobs whose latest attempt lives under
/// `<job_root>/attempts/<attempt>`, returns that attempt directory so sibling
/// steps (such as `shell --service`) observe the exact same `/hpc-compose/job`
/// mount as the live service. Otherwise returns [`runtime_job_root_for_record`].
#[must_use]
pub fn active_job_runtime_dir_for_record(record: &SubmissionRecord) -> PathBuf {
    let job_root = runtime_job_root_for_record(record);
    if let Some(attempt_dir) = latest_attempt_dir(&job_root, None) {
        return attempt_dir;
    }
    job_root
}

/// Returns the tracked runtime state path for a submission record.
pub fn state_path_for_record(record: &SubmissionRecord) -> PathBuf {
    latest_or_attempt_child(
        &runtime_job_root_for_record(record),
        tracked_paths::STATE_FILE_NAME,
    )
}

/// Returns the tracked runtime state path bounded by an optional archive root.
pub(crate) fn state_path_for_record_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> PathBuf {
    latest_or_attempt_child_bounded(
        &runtime_job_root_for_record(record),
        archive_boundary,
        tracked_paths::STATE_FILE_NAME,
    )
}

/// Returns the tracked supervisor event log (`events.jsonl`) path for a submission record.
pub fn events_path_for_record(record: &SubmissionRecord) -> PathBuf {
    latest_or_attempt_child(
        &runtime_job_root_for_record(record),
        tracked_paths::EVENTS_FILE_NAME,
    )
}

/// Returns the tracked supervisor event log (`events.jsonl`) path bounded by an
/// optional archive root.
pub(crate) fn events_path_for_record_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> PathBuf {
    latest_or_attempt_child_bounded(
        &runtime_job_root_for_record(record),
        archive_boundary,
        tracked_paths::EVENTS_FILE_NAME,
    )
}

/// Returns the tracked application-metrics file (`app_metrics.jsonl`) path
/// bounded by an optional archive root.
pub(crate) fn app_metrics_path_for_record_bounded(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> PathBuf {
    latest_or_attempt_child_bounded(
        &runtime_job_root_for_record(record),
        archive_boundary,
        tracked_paths::APP_METRICS_FILE_NAME,
    )
}

/// Returns `<job_root>/attempts/<attempt>/events.jsonl` bounded by an optional
/// archive root when that attempt directory exists within the boundary.
pub(crate) fn attempt_events_path_for_record_bounded(
    record: &SubmissionRecord,
    attempt: u32,
    archive_boundary: Option<&Path>,
) -> Option<PathBuf> {
    let attempt_dir = tracked_paths::attempt_root(&runtime_job_root_for_record(record), attempt);
    let candidate = tracked_paths::attempt_events_path(&attempt_dir);
    if candidate.exists() && path_within_boundary(&candidate, archive_boundary) {
        Some(candidate)
    } else {
        None
    }
}
