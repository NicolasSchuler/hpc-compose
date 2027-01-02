//! Unified cleanup planning for tracked jobs and shared-cache residue.

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result, bail};
use serde::Serialize;

use crate::path_util::absolute_path_cwd;
use crate::time_util::{SECONDS_PER_DAY, unix_timestamp_now};
use crate::tracked_paths;

use super::metadata_io::read_json;
use super::model::SubmissionKind;
use super::record::{
    JobInventoryEntry, PRUNED_SCAN_DIR_NAMES, build_inventory_entries_for_metadata_root,
    checked_record_path_for_job_id, compare_records, lock_submission_record, metadata_root_for,
    normalized, owned_archived_script_path, read_latest_pointer_job_id, removable_paths_from_paths,
    remove_path_if_present, remove_regular_file_if_present, repair_latest_records,
    runtime_job_root_for_record, same_primary_file, scan_job_inventory_from_root, size_of_path,
    validate_direct_job_child, validate_job_id_component, validate_managed_record_directories,
    validate_owned_removal_parents, validate_submission_record_for_metadata_root,
};

/// Planned or executed tracked-job cleanup report.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct CleanupReport {
    /// Primary Compose specification file scoped by this cleanup run.
    pub compose_file: PathBuf,
    /// Selection mode label (`older_than_days` or `all_except_latest`).
    pub mode: String,
    /// `true` when cleanup ran in dry-run preview mode without deleting files.
    pub dry_run: bool,
    /// Job IDs selected for (or deleted by) cleanup.
    pub removed_job_ids: Vec<String>,
    /// Job IDs retained by the cleanup policy.
    pub kept_job_ids: Vec<String>,
    /// Job ID recorded in the `latest.json` pointer before cleanup, if any.
    pub latest_pointer_job_id_before: Option<String>,
    /// Newest canonical main job ID before cleanup, if any.
    pub latest_job_id_before: Option<String>,
    /// Newest canonical main job ID remaining after cleanup, if any.
    pub latest_job_id_after: Option<String>,
    /// Total bytes reclaimed (or reclaimable) across selected jobs when disk usage is measured.
    pub total_bytes_reclaimed: Option<u64>,
    /// Per-job cleanup planning entries.
    pub jobs: Vec<CleanupJobReport>,
    /// Optional orphan runtime-cache cleanup details produced by `clean --deep`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deep: Option<DeepCleanupDetails>,
}

/// Cleanup planning details for one tracked job.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct CleanupJobReport {
    /// Flattened tracked-job inventory metadata.
    #[serde(flatten)]
    pub inventory: JobInventoryEntry,
    /// `true` when this job is selected for removal.
    pub selected: bool,
    /// Reclaimed (or reclaimable) byte count for this job when disk usage is measured.
    pub bytes_reclaimed: Option<u64>,
    /// Owned filesystem paths eligible for removal for this job (not serialized).
    #[serde(skip)]
    pub removable_paths: Vec<PathBuf>,
}

/// Cleanup selection strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanupMode {
    /// Remove tracked records older than `age_days`.
    Age {
        /// Minimum record age in whole days required for removal.
        age_days: u64,
    },
    /// Remove every tracked record except the newest entry per submission kind.
    AllExceptLatest,
}

/// Extra cleanup details included by `clean --deep`.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct DeepCleanupDetails {
    /// Shared cache directory scanned for orphaned per-job runtime directories.
    pub cache_dir: PathBuf,
    /// Per-job orphan runtime directories inspected under `cache_dir/runtime/`.
    pub orphan_runtime_dirs: Vec<OrphanRuntimeDirReport>,
}

/// One per-job enroot runtime directory found under `cache_dir/runtime/`.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct OrphanRuntimeDirReport {
    /// Directory basename corresponding to a job identifier.
    pub job_id: String,
    /// Full path to the orphaned runtime directory.
    pub path: PathBuf,
    /// `true` when this directory is selected for removal.
    pub selected: bool,
    /// Human-readable reason the directory was selected or kept.
    pub reason: String,
    /// Last modification Unix timestamp (seconds) of the directory, when readable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified_at: Option<u64>,
    /// Bytes reclaimed (or reclaimable) when disk usage is measured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_reclaimed: Option<u64>,
}

/// Builds the tracked-job cleanup report for a compose context.
pub fn build_cleanup_report(
    spec_path: &Path,
    mode: CleanupMode,
    include_disk_usage: bool,
    dry_run: bool,
) -> Result<CleanupReport> {
    let compose_file = absolute_path_cwd(spec_path)?;
    let metadata_root = metadata_root_for(&compose_file);
    let now = unix_timestamp_now();
    let latest_pointer_job_id_before =
        read_latest_pointer_job_id(&metadata_root, SubmissionKind::Main)?;
    let inventory = build_inventory_entries_for_metadata_root(
        &metadata_root,
        Some(&compose_file),
        include_disk_usage,
        now,
    )?;
    let latest_job_id_before = inventory
        .iter()
        .find(|entry| entry.kind == SubmissionKind::Main && entry.is_latest)
        .map(|entry| entry.job_id.clone());
    let cutoff = match mode {
        CleanupMode::Age { age_days } => {
            Some(now.saturating_sub(age_days.saturating_mul(SECONDS_PER_DAY)))
        }
        CleanupMode::AllExceptLatest => None,
    };

    let jobs = inventory
        .into_iter()
        .map(|entry| {
            let selected = match mode {
                CleanupMode::Age { .. } => entry.submitted_at < cutoff.unwrap_or(0),
                CleanupMode::AllExceptLatest => !entry.is_latest,
            };
            let removable_paths = removable_paths_for_job(&entry);
            let bytes_reclaimed = if selected && include_disk_usage {
                entry.disk_usage_bytes
            } else {
                None
            };
            CleanupJobReport {
                inventory: entry,
                selected,
                bytes_reclaimed,
                removable_paths,
            }
        })
        .collect::<Vec<_>>();

    let removed_job_ids = jobs
        .iter()
        .filter(|job| job.selected)
        .map(|job| job.inventory.job_id.clone())
        .collect::<Vec<_>>();
    let kept_job_ids = jobs
        .iter()
        .filter(|job| !job.selected)
        .map(|job| job.inventory.job_id.clone())
        .collect::<Vec<_>>();
    let latest_job_id_after = jobs
        .iter()
        .filter(|job| !job.selected && job.inventory.kind == SubmissionKind::Main)
        .max_by(|left, right| compare_records(&left.inventory, &right.inventory))
        .map(|job| job.inventory.job_id.clone());
    let total_bytes_reclaimed = if include_disk_usage {
        Some(
            jobs.iter()
                .filter_map(|job| job.bytes_reclaimed)
                .fold(0_u64, u64::saturating_add),
        )
    } else {
        None
    };

    Ok(CleanupReport {
        compose_file,
        mode: cleanup_mode_label(mode).to_string(),
        dry_run,
        removed_job_ids,
        kept_job_ids,
        latest_pointer_job_id_before,
        latest_job_id_before,
        latest_job_id_after,
        total_bytes_reclaimed,
        jobs,
        deep: None,
    })
}

/// Executes the tracked-job cleanup report generated by [`build_cleanup_report`].
pub fn run_cleanup_report(report: &CleanupReport) -> Result<()> {
    if report.jobs.iter().any(|job| job.selected) {
        validate_managed_record_directories(&report.compose_file)?;
    }
    // Validate the entire destructive plan before removing its first path. The
    // skipped serde field is intentionally not trusted here: library callers
    // can still construct or mutate a report in memory.
    let mut plans = Vec::new();
    for job in report.jobs.iter().filter(|job| job.selected) {
        let claimed_paths = validate_cleanup_job(report, job)?;
        let record_path = job.inventory.record_path.clone();
        let record_lock = lock_submission_record(&record_path)?;
        let metadata = fs::symlink_metadata(&record_path).with_context(|| {
            format!("failed to inspect cleanup record {}", record_path.display())
        })?;
        if !metadata.file_type().is_file() {
            bail!(
                "unsafe cleanup plan for job {:?}: record {} is not a regular file",
                job.inventory.job_id,
                record_path.display()
            );
        }
        let metadata_root = metadata_root_for(&report.compose_file);
        let record = validate_submission_record_for_metadata_root(
            read_json(&record_path)?,
            &record_path,
            &metadata_root,
            true,
        )?;
        validate_owned_removal_parents(&record, &record_path)?;
        let archived_script_path = owned_archived_script_path(&record);
        let persisted_paths = removable_paths_from_paths(
            &record_path,
            archived_script_path.as_deref(),
            &runtime_job_root_for_record(&record),
            &metadata_root.join(&record.job_id),
            &tracked_paths::enroot_runtime_job_dir(&record.cache_dir, &record.job_id),
            record
                .batch_log_managed
                .then_some(record.batch_log.as_path()),
        );
        if claimed_paths != persisted_paths {
            bail!(
                "unsafe cleanup plan for job {:?}: inventory paths do not match the persisted submission record",
                job.inventory.job_id
            );
        }
        plans.push((record_lock, record, persisted_paths));
    }
    // Phase one removes only owned payload paths. Keep every canonical record
    // and record lock alive until all payload removals succeed, so any failure
    // remains retryable and pointer repair follows record -> latest lock order.
    for (_record_lock, record, paths) in &plans {
        let record_path = checked_record_path_for_job_id(&record.compose_file, &record.job_id)?;
        validate_owned_removal_parents(record, &record_path)?;
        let normalized_record_path = normalized(&record_path);
        let normalized_archive_path = owned_archived_script_path(record).map(|p| normalized(&p));
        for path in paths {
            let norm = normalized(path);
            if norm == normalized_record_path || normalized_archive_path.as_ref() == Some(&norm) {
                continue;
            }
            remove_path_if_present(path)?;
        }
    }
    // Phase two commits canonical-record deletion only after every selected
    // job's owned paths are gone. The guards in `plans` intentionally remain
    // live through latest-pointer repair.
    for (_record_lock, record, _paths) in &plans {
        let record_path = checked_record_path_for_job_id(&record.compose_file, &record.job_id)?;
        if let Some(archive_path) = owned_archived_script_path(record) {
            remove_regular_file_if_present(&archive_path)?;
        }
        remove_regular_file_if_present(&record_path)?;
    }
    repair_latest_records(&report.compose_file)
}

/// Builds a unified cleanup report without deleting anything.
///
/// The base tracked-job fields match [`build_cleanup_report`]. The optional
/// `deep` section adds orphaned per-job enroot runtime directories, but never
/// broadens into content-addressed cache artifacts.
pub fn build_deep_cleanup_report(
    spec_path: &Path,
    cache_dir: &Path,
    mode: CleanupMode,
    include_disk_usage: bool,
    dry_run: bool,
) -> Result<CleanupReport> {
    let mut report = build_cleanup_report(spec_path, mode, include_disk_usage, dry_run)?;
    let now = unix_timestamp_now();
    let protected_job_ids = protected_runtime_job_ids(spec_path, cache_dir, include_disk_usage)?;
    let orphan_runtime_dirs = build_orphan_runtime_dir_report(
        cache_dir,
        &report,
        &protected_job_ids,
        mode,
        include_disk_usage,
        now,
    )?;
    if include_disk_usage {
        let tracked_bytes = report.total_bytes_reclaimed.unwrap_or(0);
        let orphan_bytes = orphan_runtime_dirs
            .iter()
            .filter(|entry| entry.selected)
            .filter_map(|entry| entry.bytes_reclaimed)
            .fold(0_u64, u64::saturating_add);
        report.total_bytes_reclaimed = Some(tracked_bytes.saturating_add(orphan_bytes));
    }
    report.deep = Some(DeepCleanupDetails {
        cache_dir: cache_dir.to_path_buf(),
        orphan_runtime_dirs,
    });
    Ok(report)
}

/// Executes a unified cleanup report generated by [`build_deep_cleanup_report`].
///
/// Missing paths are tolerated so a report remains safe to execute after a
/// dry-run inspection or a concurrent teardown.
pub fn run_deep_cleanup_report(report: &CleanupReport) -> Result<()> {
    // Validate orphan runtime targets before deleting any tracked jobs or cache
    // residue so tampered in-memory reports cannot escape `<cache_dir>/runtime`.
    if let Some(deep) = &report.deep {
        validate_deep_cleanup_targets(deep)?;
    }
    run_cleanup_report(report)?;
    if let Some(deep) = &report.deep {
        for entry in deep
            .orphan_runtime_dirs
            .iter()
            .filter(|entry| entry.selected)
        {
            remove_path_if_present(&entry.path)?;
        }
    }
    Ok(())
}

fn validate_deep_cleanup_targets(deep: &DeepCleanupDetails) -> Result<()> {
    let selected = deep
        .orphan_runtime_dirs
        .iter()
        .filter(|entry| entry.selected)
        .collect::<Vec<_>>();
    if selected.is_empty() {
        return Ok(());
    }
    let runtime_root = deep.cache_dir.join(tracked_paths::ENROOT_RUNTIME_DIR_NAME);
    match fs::symlink_metadata(&runtime_root) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            bail!(
                "unsafe deep cleanup plan: runtime root {} must not be a symlink",
                runtime_root.display()
            );
        }
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to inspect {}", runtime_root.display()));
        }
    }
    let normalized_root = normalized(&runtime_root);
    for entry in selected {
        validate_job_id_component(&entry.job_id, &entry.path)?;
        let expected = normalized(&normalized_root.join(&entry.job_id));
        let candidate = normalized(&entry.path);
        if candidate != expected {
            bail!(
                "unsafe deep cleanup plan for orphan {:?}: path {} must match {}",
                entry.job_id,
                candidate.display(),
                expected.display()
            );
        }
    }
    Ok(())
}

fn cleanup_mode_label(mode: CleanupMode) -> &'static str {
    match mode {
        CleanupMode::Age { .. } => "age",
        CleanupMode::AllExceptLatest => "all_except_latest",
    }
}

fn removable_paths_for_job(job: &JobInventoryEntry) -> Vec<PathBuf> {
    removable_paths_from_paths(
        &job.record_path,
        job.archived_script_path.as_deref(),
        &job.runtime_job_root,
        &job.legacy_runtime_job_root,
        &job.runtime_cache_dir,
        job.batch_log_managed.then_some(job.batch_log.as_path()),
    )
}

fn validate_cleanup_job(report: &CleanupReport, job: &CleanupJobReport) -> Result<Vec<PathBuf>> {
    let inventory = &job.inventory;
    let fail = |message: String| {
        anyhow::anyhow!(
            "unsafe cleanup plan for job {:?}: {message}",
            inventory.job_id
        )
    };
    validate_job_id_component(&inventory.job_id, &inventory.record_path)
        .map_err(|err| fail(err.to_string()))?;

    let compose_file = normalized(&report.compose_file);
    if !same_primary_file(&inventory.compose_file, &compose_file) {
        return Err(fail(format!(
            "record compose file {} does not match report compose file {}",
            inventory.compose_file.display(),
            report.compose_file.display()
        )));
    }
    let metadata_root = normalized(&metadata_root_for(&compose_file));
    if normalized(&inventory.compose_metadata_root) != metadata_root {
        return Err(fail(format!(
            "metadata root {} does not match {}",
            inventory.compose_metadata_root.display(),
            metadata_root.display()
        )));
    }
    let expected_record_path = metadata_root
        .join(tracked_paths::JOBS_DIR_NAME)
        .join(format!("{}.json", inventory.job_id));
    if normalized(&inventory.record_path) != expected_record_path {
        return Err(fail(format!(
            "record path {} does not match {}",
            inventory.record_path.display(),
            expected_record_path.display()
        )));
    }
    if let Some(archived_script_path) = inventory.archived_script_path.as_deref() {
        let expected_archive_path = metadata_root
            .join(tracked_paths::JOBS_DIR_NAME)
            .join(format!("{}.sbatch", inventory.job_id));
        if normalized(archived_script_path) != expected_archive_path {
            return Err(fail(format!(
                "archived script path {} does not match {}",
                archived_script_path.display(),
                expected_archive_path.display()
            )));
        }
    }

    let runtime_parent = inventory.runtime_job_root.parent().ok_or_else(|| {
        fail(format!(
            "runtime root {} has no parent",
            inventory.runtime_job_root.display()
        ))
    })?;
    validate_direct_job_child(
        "runtime root",
        &inventory.runtime_job_root,
        runtime_parent,
        &inventory.job_id,
        &inventory.record_path,
    )
    .map_err(|err| fail(err.to_string()))?;
    let expected_legacy_root = metadata_root.join(&inventory.job_id);
    if normalized(&inventory.legacy_runtime_job_root) != expected_legacy_root {
        return Err(fail(format!(
            "legacy runtime root {} does not match {}",
            inventory.legacy_runtime_job_root.display(),
            expected_legacy_root.display()
        )));
    }
    let runtime_cache_parent = inventory.runtime_cache_dir.parent().ok_or_else(|| {
        fail(format!(
            "runtime cache directory {} has no parent",
            inventory.runtime_cache_dir.display()
        ))
    })?;
    if runtime_cache_parent.file_name()
        != Some(std::ffi::OsStr::new(tracked_paths::ENROOT_RUNTIME_DIR_NAME))
    {
        return Err(fail(format!(
            "runtime cache directory {} is not under a managed '{}' directory",
            inventory.runtime_cache_dir.display(),
            tracked_paths::ENROOT_RUNTIME_DIR_NAME
        )));
    }
    validate_direct_job_child(
        "runtime cache directory",
        &inventory.runtime_cache_dir,
        runtime_cache_parent,
        &inventory.job_id,
        &inventory.record_path,
    )
    .map_err(|err| fail(err.to_string()))?;
    if inventory.batch_log_managed {
        let filename =
            tracked_paths::DEFAULT_BATCH_LOG_FILE_PATTERN.replace("%j", &inventory.job_id);
        let expected_batch_log = normalized(
            &runtime_parent
                .join(tracked_paths::LOGS_DIR_NAME)
                .join(filename),
        );
        if normalized(&inventory.batch_log) != expected_batch_log {
            return Err(fail(format!(
                "managed batch log {} does not match {}",
                inventory.batch_log.display(),
                expected_batch_log.display()
            )));
        }
    }

    let expected_paths = removable_paths_for_job(inventory);
    if job.removable_paths != expected_paths {
        return Err(fail(
            "removable paths differ from the paths derived from validated inventory".into(),
        ));
    }
    Ok(expected_paths)
}

fn build_orphan_runtime_dir_report(
    cache_dir: &Path,
    cleanup_report: &CleanupReport,
    protected_job_ids: &BTreeSet<String>,
    mode: CleanupMode,
    include_disk_usage: bool,
    now: u64,
) -> Result<Vec<OrphanRuntimeDirReport>> {
    let runtime_root = cache_dir.join(tracked_paths::ENROOT_RUNTIME_DIR_NAME);
    if !runtime_root.is_dir() {
        return Ok(Vec::new());
    }
    let referenced_job_ids = cleanup_report
        .jobs
        .iter()
        .map(|job| job.inventory.job_id.clone())
        .chain(protected_job_ids.iter().cloned())
        .collect::<BTreeSet<_>>();
    let cutoff = match mode {
        CleanupMode::Age { age_days } => {
            Some(now.saturating_sub(age_days.saturating_mul(SECONDS_PER_DAY)))
        }
        CleanupMode::AllExceptLatest => None,
    };

    let mut entries = Vec::new();
    for entry in fs::read_dir(&runtime_root)
        .with_context(|| format!("failed to read {}", runtime_root.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if !entry
            .file_type()
            .with_context(|| format!("failed to stat {}", path.display()))?
            .is_dir()
        {
            continue;
        }
        let Some(job_id) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if referenced_job_ids.contains(job_id) {
            continue;
        }
        let modified_at = modified_unix_seconds(&path);
        let selected = match cutoff {
            Some(cutoff) => modified_at.is_none_or(|modified| modified < cutoff),
            None => true,
        };
        let reason = if selected {
            "unreferenced per-job enroot runtime dir".to_string()
        } else {
            "unreferenced per-job enroot runtime dir newer than age cutoff".to_string()
        };
        let bytes_reclaimed = if selected && include_disk_usage {
            Some(size_of_path(&path)?)
        } else {
            None
        };
        entries.push(OrphanRuntimeDirReport {
            job_id: job_id.to_string(),
            path,
            selected,
            reason,
            modified_at,
            bytes_reclaimed,
        });
    }
    entries.sort_by(|left, right| left.job_id.cmp(&right.job_id));
    Ok(entries)
}

fn protected_runtime_job_ids(
    spec_path: &Path,
    cache_dir: &Path,
    include_disk_usage: bool,
) -> Result<BTreeSet<String>> {
    let compose_file = absolute_path_cwd(spec_path)?;
    let scan_root =
        crate::path_util::repo_root_or_cwd(compose_file.parent().unwrap_or_else(|| Path::new(".")));
    let mut protected = BTreeSet::new();
    let inventory = scan_job_inventory_from_root(&scan_root, include_disk_usage)?;
    for entry in inventory.jobs.into_iter().filter(|entry| {
        entry.runtime_cache_dir == tracked_paths::enroot_runtime_job_dir(cache_dir, &entry.job_id)
    }) {
        protected.insert(entry.job_id);
    }
    collect_job_record_stems(&scan_root, &mut protected)?;
    Ok(protected)
}

fn collect_job_record_stems(root: &Path, protected: &mut BTreeSet<String>) -> Result<()> {
    if !root.is_dir() {
        return Ok(());
    }
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err).context(format!("failed to read {}", root.display())),
    };
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        let file_type = entry
            .file_type()
            .with_context(|| format!("failed to stat {}", path.display()))?;
        if !file_type.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name == tracked_paths::METADATA_DIR_NAME {
            collect_job_ids_from_jobs_dir(&path.join(tracked_paths::JOBS_DIR_NAME), protected)?;
            continue;
        }
        if PRUNED_SCAN_DIR_NAMES.contains(&name.as_ref()) {
            continue;
        }
        collect_job_record_stems(&path, protected)?;
    }
    Ok(())
}

fn collect_job_ids_from_jobs_dir(jobs_dir: &Path, protected: &mut BTreeSet<String>) -> Result<()> {
    if !jobs_dir.is_dir() {
        return Ok(());
    }
    for entry in
        fs::read_dir(jobs_dir).with_context(|| format!("failed to read {}", jobs_dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
            continue;
        }
        if let Some(job_id) = path.file_stem().and_then(|stem| stem.to_str())
            && !job_id.trim().is_empty()
        {
            protected.insert(job_id.to_string());
        }
    }
    Ok(())
}

fn modified_unix_seconds(path: &Path) -> Option<u64> {
    fs::metadata(path)
        .ok()
        .and_then(|metadata| metadata.modified().ok())
        .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs())
}

#[cfg(test)]
#[path = "cleanup_tests.rs"]
mod tests;
