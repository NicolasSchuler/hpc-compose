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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct CleanupReport {
    pub compose_file: PathBuf,
    pub mode: String,
    pub dry_run: bool,
    pub removed_job_ids: Vec<String>,
    pub kept_job_ids: Vec<String>,
    pub latest_pointer_job_id_before: Option<String>,
    pub latest_job_id_before: Option<String>,
    pub latest_job_id_after: Option<String>,
    pub total_bytes_reclaimed: Option<u64>,
    pub jobs: Vec<CleanupJobReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deep: Option<DeepCleanupDetails>,
}

/// Cleanup planning details for one tracked job.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct CleanupJobReport {
    #[serde(flatten)]
    pub inventory: JobInventoryEntry,
    pub selected: bool,
    pub bytes_reclaimed: Option<u64>,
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct DeepCleanupDetails {
    pub cache_dir: PathBuf,
    pub orphan_runtime_dirs: Vec<OrphanRuntimeDirReport>,
}

/// One per-job enroot runtime directory found under `cache_dir/runtime/`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct OrphanRuntimeDirReport {
    pub job_id: String,
    pub path: PathBuf,
    pub selected: bool,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified_at: Option<u64>,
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
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::job::metadata_io::write_json;
    use crate::job::model::SubmissionRecord;
    use crate::job::record::{
        build_submission_record, jobs_dir_for, metadata_root_for, tracked_record,
        write_submission_record,
    };

    fn write_compose(root: &Path, cache_dir: &Path) -> PathBuf {
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: deep-clean-test\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: docker://python:3.12\n    command: ['true']\n",
                cache_dir.display()
            ),
        )
        .expect("write compose");
        compose
    }

    #[test]
    fn cleanup_mode_label_matches_variants() {
        assert_eq!(cleanup_mode_label(CleanupMode::Age { age_days: 7 }), "age");
        assert_eq!(
            cleanup_mode_label(CleanupMode::AllExceptLatest),
            "all_except_latest"
        );
    }

    #[test]
    fn cleanup_skips_unsafe_records_without_touching_outside_sentinels() {
        struct Case {
            name: &'static str,
            file_id: &'static str,
            record_id: &'static str,
            configure: fn(&mut SubmissionRecord, &Path) -> PathBuf,
        }

        let cases = [
            Case {
                name: "empty id",
                file_id: "empty",
                record_id: "",
                configure: |record, root| {
                    record.submit_dir = root.to_path_buf();
                    metadata_root_for(&record.compose_file).join("sentinel-empty")
                },
            },
            Case {
                name: "traversal id",
                file_id: "escape",
                record_id: "../outside",
                configure: |record, root| {
                    record.submit_dir = root.to_path_buf();
                    root.join("outside/sentinel-traversal")
                },
            },
            Case {
                name: "mismatched file id",
                file_id: "alias",
                record_id: "victim",
                configure: |record, root| {
                    record.submit_dir = root.to_path_buf();
                    metadata_root_for(&record.compose_file).join("victim/sentinel-mismatch")
                },
            },
            Case {
                name: "unowned managed batch log",
                file_id: "owned",
                record_id: "owned",
                configure: |record, root| {
                    record.batch_log_managed = true;
                    record.batch_log = root.join("sentinel-batch.log");
                    record.batch_log.clone()
                },
            },
        ];

        for case in cases {
            let tmpdir = tempdir().expect("tmpdir");
            let compose = tmpdir.path().join("compose.yaml");
            fs::write(&compose, "").expect("compose");
            let mut record = tracked_record(&compose, case.record_id, 0, "main");
            let sentinel = (case.configure)(&mut record, tmpdir.path());
            if let Some(parent) = sentinel.parent() {
                fs::create_dir_all(parent).expect("sentinel parent");
            }
            fs::write(&sentinel, case.name).expect("sentinel");

            let jobs_dir = jobs_dir_for(&compose);
            fs::create_dir_all(&jobs_dir).expect("jobs dir");
            let record_path = jobs_dir.join(format!("{}.json", case.file_id));
            write_json(&record_path, &record).expect("unsafe record fixture");

            let report =
                build_cleanup_report(&compose, CleanupMode::Age { age_days: 0 }, false, false)
                    .expect("cleanup planning should degrade past an unsafe record");
            run_cleanup_report(&report).expect("unsafe records must not break cleanup");
            assert!(
                sentinel.exists(),
                "{} must not remove {}",
                case.name,
                sentinel.display()
            );
            assert!(
                report.jobs.is_empty(),
                "{} should not enter a destructive cleanup plan",
                case.name
            );
            assert!(
                record_path.exists(),
                "the skipped record should remain available for diagnosis"
            );
        }
    }

    #[test]
    fn cleanup_rejects_a_tampered_plan_before_removing_anything() {
        let tmpdir = tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "").expect("compose");
        write_submission_record(&tracked_record(&compose, "11111", 10, "main")).expect("older");
        write_submission_record(&tracked_record(&compose, "22222", 20, "main")).expect("newer");

        let outside = tmpdir.path().join("outside/sentinel");
        fs::create_dir_all(outside.parent().expect("outside parent")).expect("outside parent");
        fs::write(&outside, "keep").expect("outside sentinel");

        let mut report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, false, false)
            .expect("cleanup report");
        let selected = report
            .jobs
            .iter_mut()
            .find(|job| job.selected)
            .expect("selected old job");
        selected.removable_paths.push(outside.clone());

        let err = run_cleanup_report(&report).expect_err("tampered cleanup plan must be rejected");
        assert!(err.to_string().contains("cleanup plan"), "got: {err}");
        assert!(outside.exists(), "outside sentinel must survive");
        assert!(
            jobs_dir_for(&compose).join("11111.json").exists(),
            "validation must happen before the first removal"
        );
    }

    #[test]
    fn cleanup_rejects_tampered_inventory_even_when_removal_paths_match_it() {
        let tmpdir = tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "").expect("compose");
        let mut older = tracked_record(&compose, "11111", 10, "main");
        older.runtime_root = Some(tmpdir.path().join("owned-runtime"));
        write_submission_record(&older).expect("older");
        write_submission_record(&tracked_record(&compose, "22222", 20, "main")).expect("newer");

        let outside_root = tmpdir.path().join("unowned/11111");
        fs::create_dir_all(&outside_root).expect("outside root");
        let sentinel = outside_root.join("sentinel");
        fs::write(&sentinel, "keep").expect("outside sentinel");

        let mut report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, false, false)
            .expect("cleanup report");
        let selected = report
            .jobs
            .iter_mut()
            .find(|job| job.selected)
            .expect("selected old job");
        let original_runtime_root = selected.inventory.runtime_job_root.clone();
        selected.inventory.runtime_job_root = outside_root.clone();
        selected.removable_paths = selected
            .removable_paths
            .iter()
            .map(|path| {
                if *path == original_runtime_root {
                    outside_root.clone()
                } else {
                    path.clone()
                }
            })
            .collect();

        let err = run_cleanup_report(&report)
            .expect_err("cleanup inventory must be checked against the persisted record");
        assert!(err.to_string().contains("cleanup plan"), "got: {err}");
        assert!(
            sentinel.exists(),
            "unowned job-shaped directory must survive"
        );
        assert!(
            jobs_dir_for(&compose).join("11111.json").exists(),
            "all selected records must be validated before any removal"
        );
    }

    #[cfg(unix)]
    #[test]
    fn cleanup_keeps_the_canonical_record_when_owned_path_removal_fails() {
        use std::os::unix::fs::PermissionsExt;

        let tmpdir = tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let mut older = tracked_record(&compose, "11111", 10, "main");
        older.cache_dir = tmpdir.path().join("cache");
        write_submission_record(&older).expect("older");
        write_submission_record(&tracked_record(&compose, "22222", 20, "main")).expect("newer");
        let runtime_cache_job =
            crate::tracked_paths::enroot_runtime_job_dir(&older.cache_dir, "11111");
        fs::create_dir_all(&runtime_cache_job).expect("runtime cache job");
        let report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, false, false)
            .expect("cleanup report");
        let runtime_cache_parent = older.cache_dir.join(tracked_paths::ENROOT_RUNTIME_DIR_NAME);
        fs::set_permissions(&runtime_cache_parent, fs::Permissions::from_mode(0o500))
            .expect("make runtime cache parent read-only");

        let error = run_cleanup_report(&report).expect_err("owned path removal must fail");
        let record_survived = jobs_dir_for(&compose).join("11111.json").exists();
        fs::set_permissions(&runtime_cache_parent, fs::Permissions::from_mode(0o700))
            .expect("restore runtime cache parent");
        assert!(error.to_string().contains("remove"), "got: {error:#}");
        assert!(
            record_survived,
            "cleanup must retain the canonical record as its retry authority"
        );
    }

    #[test]
    fn deep_report_selects_only_unreferenced_runtime_dirs() {
        let root = tempdir().expect("root");
        let cache = tempdir().expect("cache");
        let compose = write_compose(root.path(), cache.path());
        let spec = crate::spec::ComposeSpec::load(&compose).expect("load spec");
        let plan = crate::planner::build_plan(&compose, spec).expect("build plan");
        let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
        let record = build_submission_record(
            &compose,
            root.path(),
            &root.path().join("submit.sbatch"),
            &runtime_plan,
            "12345",
        )
        .expect("record");
        write_submission_record(&record).expect("write record");

        let referenced = tracked_paths::enroot_runtime_job_dir(cache.path(), "12345");
        let orphan = tracked_paths::enroot_runtime_job_dir(cache.path(), "99999");
        fs::create_dir_all(referenced.join("cache")).expect("referenced runtime");
        fs::create_dir_all(orphan.join("cache")).expect("orphan runtime");
        fs::write(orphan.join("cache/blob"), "payload").expect("orphan payload");

        let report = build_deep_cleanup_report(
            &compose,
            cache.path(),
            CleanupMode::AllExceptLatest,
            true,
            true,
        )
        .expect("deep report");
        let deep = report.deep.expect("deep section");
        assert_eq!(deep.orphan_runtime_dirs.len(), 1);
        assert_eq!(deep.orphan_runtime_dirs[0].job_id, "99999");
        assert!(deep.orphan_runtime_dirs[0].selected);
        assert!(
            deep.orphan_runtime_dirs[0]
                .bytes_reclaimed
                .expect("orphan bytes")
                > 0
        );
    }

    #[test]
    fn deep_report_preserves_runtime_dirs_referenced_by_other_compose_contexts() {
        let repo = tempdir().expect("repo");
        fs::create_dir(repo.path().join(".git")).expect("git marker");
        let cache = tempdir().expect("cache");
        let first = repo.path().join("first");
        let second = repo.path().join("second");
        fs::create_dir_all(&first).expect("first dir");
        fs::create_dir_all(&second).expect("second dir");
        let first_compose = write_compose(&first, cache.path());
        let second_compose = write_compose(&second, cache.path());
        let second_spec = crate::spec::ComposeSpec::load(&second_compose).expect("load spec");
        let second_plan =
            crate::planner::build_plan(&second_compose, second_spec).expect("build plan");
        let runtime_plan = crate::runtime_plan::build_runtime_plan(&second_plan);
        let record = build_submission_record(
            &second_compose,
            &second,
            &second.join("submit.sbatch"),
            &runtime_plan,
            "22222",
        )
        .expect("record");
        write_submission_record(&record).expect("write record");

        let referenced_elsewhere = tracked_paths::enroot_runtime_job_dir(cache.path(), "22222");
        let corrupt_record_runtime = tracked_paths::enroot_runtime_job_dir(cache.path(), "33333");
        let orphan = tracked_paths::enroot_runtime_job_dir(cache.path(), "99999");
        fs::create_dir_all(referenced_elsewhere.join("cache")).expect("referenced runtime");
        fs::create_dir_all(corrupt_record_runtime.join("cache")).expect("corrupt runtime");
        fs::create_dir_all(orphan.join("cache")).expect("orphan runtime");
        let corrupt_jobs = second.join(tracked_paths::METADATA_DIR_NAME).join("jobs");
        fs::create_dir_all(&corrupt_jobs).expect("corrupt jobs dir");
        fs::write(corrupt_jobs.join("33333.json"), "{not json").expect("corrupt record");

        let report = build_deep_cleanup_report(
            &first_compose,
            cache.path(),
            CleanupMode::AllExceptLatest,
            false,
            true,
        )
        .expect("deep report");
        let deep = report.deep.expect("deep section");
        let job_ids = deep
            .orphan_runtime_dirs
            .iter()
            .map(|entry| entry.job_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(job_ids, vec!["99999"]);
    }

    #[test]
    fn deep_dry_run_does_not_remove_orphan_runtime_dirs() {
        let root = tempdir().expect("root");
        let cache = tempdir().expect("cache");
        let compose = write_compose(root.path(), cache.path());
        let orphan = tracked_paths::enroot_runtime_job_dir(cache.path(), "99999");
        fs::create_dir_all(&orphan).expect("orphan runtime");

        let report = build_deep_cleanup_report(
            &compose,
            cache.path(),
            CleanupMode::AllExceptLatest,
            false,
            true,
        )
        .expect("deep report");
        assert!(orphan.exists());
        assert!(report.deep.expect("deep").orphan_runtime_dirs[0].selected);
    }

    #[test]
    fn run_deep_cleanup_removes_orphan_runtime_dirs() {
        let root = tempdir().expect("root");
        let cache = tempdir().expect("cache");
        let compose = write_compose(root.path(), cache.path());
        let orphan = tracked_paths::enroot_runtime_job_dir(cache.path(), "99999");
        fs::create_dir_all(&orphan).expect("orphan runtime");

        let report = build_deep_cleanup_report(
            &compose,
            cache.path(),
            CleanupMode::AllExceptLatest,
            false,
            false,
        )
        .expect("deep report");
        run_deep_cleanup_report(&report).expect("run deep cleanup");
        assert!(!orphan.exists());
    }

    #[test]
    fn run_deep_cleanup_rejects_out_of_bounds_or_symlinked_targets() {
        let root = tempdir().expect("root");
        let cache = tempdir().expect("cache");
        let outside = tempdir().expect("outside");
        let compose = write_compose(root.path(), cache.path());
        let orphan = tracked_paths::enroot_runtime_job_dir(cache.path(), "99999");
        fs::create_dir_all(&orphan).expect("orphan runtime");

        let mut tampered = build_deep_cleanup_report(
            &compose,
            cache.path(),
            CleanupMode::AllExceptLatest,
            false,
            false,
        )
        .expect("deep report");
        tampered.deep.as_mut().expect("deep").orphan_runtime_dirs[0].path =
            outside.path().to_path_buf();
        let err = run_deep_cleanup_report(&tampered).expect_err("must reject outside path");
        assert!(
            err.to_string().contains("unsafe deep cleanup plan"),
            "unexpected error: {err:#}"
        );
        assert!(outside.path().exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            let symlink_cache = tempdir().expect("symlink cache");
            let real_target = tempdir().expect("real target");
            fs::create_dir_all(real_target.path().join("88888")).expect("target job dir");
            symlink(
                real_target.path(),
                symlink_cache
                    .path()
                    .join(tracked_paths::ENROOT_RUNTIME_DIR_NAME),
            )
            .expect("symlink runtime root");
            let mut symlink_report = build_deep_cleanup_report(
                &compose,
                symlink_cache.path(),
                CleanupMode::AllExceptLatest,
                false,
                false,
            )
            .expect("report");
            symlink_report.deep = Some(DeepCleanupDetails {
                cache_dir: symlink_cache.path().to_path_buf(),
                orphan_runtime_dirs: vec![OrphanRuntimeDirReport {
                    job_id: "88888".into(),
                    path: tracked_paths::enroot_runtime_job_dir(symlink_cache.path(), "88888"),
                    selected: true,
                    reason: "orphan".into(),
                    modified_at: None,
                    bytes_reclaimed: None,
                }],
            });
            let err = run_deep_cleanup_report(&symlink_report)
                .expect_err("must reject symlinked runtime root");
            assert!(
                err.to_string().contains("symlink"),
                "unexpected error: {err:#}"
            );
            assert!(real_target.path().join("88888").exists());

            // Symlink inside orphan directory must not inflate size by following targets outside.
            let payload_dir = tempdir().expect("payload");
            fs::write(payload_dir.path().join("big.bin"), vec![b'x'; 4096]).expect("big file");
            let orphan_with_link = tempdir().expect("orphan with link");
            let link = orphan_with_link.path().join("escape");
            symlink(payload_dir.path(), &link).expect("symlink");
            // Expect exactly the directory entry plus the link itself. A fixed
            // byte threshold does not hold across filesystems: an empty
            // directory is already 4096 bytes on ext4.
            let own_size = fs::symlink_metadata(orphan_with_link.path())
                .expect("directory metadata")
                .len()
                + fs::symlink_metadata(&link).expect("link metadata").len();
            assert_eq!(
                crate::job::record::size_of_path(orphan_with_link.path()).expect("size"),
                own_size,
                "size_of_path must not follow symlinks"
            );
        }
    }

    #[test]
    fn cleanup_preserves_unclaimed_directory_named_like_archived_script_for_legacy_record() {
        let tmpdir = tempdir().expect("tmpdir");
        let cache_dir = tmpdir.path().join("cache");
        let compose = write_compose(tmpdir.path(), &cache_dir);
        let old = tracked_record(&compose, "1001", 10, "main");
        let latest = tracked_record(&compose, "1002", 20, "main");
        write_submission_record(&old).expect("old record");
        write_submission_record(&latest).expect("latest record");

        // Legacy record has `archived_script_path: None`, while an unrelated
        // directory happens to sit at `.hpc-compose/jobs/1001.sbatch`.
        let unclaimed_dir = jobs_dir_for(&compose).join("1001.sbatch");
        fs::create_dir_all(&unclaimed_dir).expect("unclaimed dir");
        let sentinel = unclaimed_dir.join("keep.txt");
        fs::write(&sentinel, "do not delete").expect("sentinel");

        let report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, false, false)
            .expect("report");
        run_cleanup_report(&report).expect("run cleanup");
        assert!(
            sentinel.exists(),
            "cleanup must not delete an unclaimed directory at <id>.sbatch on legacy records"
        );
        assert!(
            !jobs_dir_for(&compose).join("1001.json").exists(),
            "old record json should be removed"
        );
    }

    #[test]
    fn validate_cleanup_job_rejects_every_tampered_inventory_field() {
        let tmpdir = tempdir().expect("tmpdir");
        let cache_dir = tmpdir.path().join("cache");
        let compose = write_compose(tmpdir.path(), &cache_dir);
        let mut old = tracked_record(&compose, "1001", 10, "main");
        old.batch_log_managed = true;
        old.batch_log = tmpdir.path().join(".hpc-compose/logs/hpc-compose-1001.out");
        old.archived_script_path = Some(jobs_dir_for(&compose).join("1001.sbatch"));
        let latest = tracked_record(&compose, "1002", 20, "main");
        write_submission_record(&old).expect("old record");
        write_submission_record(&latest).expect("latest record");

        let base = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, true, false)
            .expect("base report");
        let base_job = base
            .jobs
            .iter()
            .find(|job| job.selected)
            .expect("selected job")
            .clone();

        // 1. Invalid job_id component.
        let mut bad_id = base_job.clone();
        bad_id.inventory.job_id = "../escape".into();
        assert!(validate_cleanup_job(&base, &bad_id).is_err());

        // 2. Mismatched compose_file.
        let mut bad_compose = base_job.clone();
        bad_compose.inventory.compose_file = tmpdir.path().join("other.yaml");
        assert!(
            validate_cleanup_job(&base, &bad_compose)
                .unwrap_err()
                .to_string()
                .contains("does not match report compose file")
        );

        // 3. Mismatched metadata_root.
        let mut bad_meta = base_job.clone();
        bad_meta.inventory.compose_metadata_root = tmpdir.path().join("other-meta");
        assert!(
            validate_cleanup_job(&base, &bad_meta)
                .unwrap_err()
                .to_string()
                .contains("metadata root")
        );

        // 4. Mismatched record_path.
        let mut bad_record = base_job.clone();
        bad_record.inventory.record_path = jobs_dir_for(&compose).join("9999.json");
        assert!(
            validate_cleanup_job(&base, &bad_record)
                .unwrap_err()
                .to_string()
                .contains("record path")
        );

        // 5. Mismatched archived_script_path.
        let mut bad_archive = base_job.clone();
        bad_archive.inventory.archived_script_path =
            Some(jobs_dir_for(&compose).join("other.sbatch"));
        assert!(
            validate_cleanup_job(&base, &bad_archive)
                .unwrap_err()
                .to_string()
                .contains("archived script path")
        );

        // 6. runtime_job_root has no parent ("/").
        let mut bad_rt_parent = base_job.clone();
        bad_rt_parent.inventory.runtime_job_root = PathBuf::from("/");
        assert!(
            validate_cleanup_job(&base, &bad_rt_parent)
                .unwrap_err()
                .to_string()
                .contains("has no parent")
        );

        // 7. Mismatched legacy_runtime_job_root.
        let mut bad_legacy = base_job.clone();
        bad_legacy.inventory.legacy_runtime_job_root = tmpdir.path().join("wrong-legacy");
        assert!(
            validate_cleanup_job(&base, &bad_legacy)
                .unwrap_err()
                .to_string()
                .contains("legacy runtime root")
        );

        // 8. runtime_cache_dir has no parent ("/").
        let mut bad_cache_root = base_job.clone();
        bad_cache_root.inventory.runtime_cache_dir = PathBuf::from("/");
        assert!(
            validate_cleanup_job(&base, &bad_cache_root)
                .unwrap_err()
                .to_string()
                .contains("runtime cache directory")
        );

        // 9. runtime_cache_dir not under managed enroot runtime directory.
        let mut bad_cache_parent = base_job.clone();
        bad_cache_parent.inventory.runtime_cache_dir = tmpdir.path().join("other/1001");
        assert!(
            validate_cleanup_job(&base, &bad_cache_parent)
                .unwrap_err()
                .to_string()
                .contains("is not under a managed")
        );

        // 10. runtime_cache_dir under managed dir but wrong child name.
        let mut bad_cache_child = base_job.clone();
        bad_cache_child.inventory.runtime_cache_dir = cache_dir
            .join(tracked_paths::ENROOT_RUNTIME_DIR_NAME)
            .join("wrong-child");
        assert!(validate_cleanup_job(&base, &bad_cache_child).is_err());

        // 11. Managed batch_log mismatch.
        let mut bad_log = base_job.clone();
        bad_log.inventory.batch_log = tmpdir.path().join("unowned.log");
        assert!(
            validate_cleanup_job(&base, &bad_log)
                .unwrap_err()
                .to_string()
                .contains("managed batch log")
        );
    }

    #[test]
    fn deep_cleanup_age_filter_pruned_dirs_non_file_records_and_target_validation() {
        let tmpdir = tempdir().expect("tmpdir");
        let cache_dir = tmpdir.path().join("cache");
        let compose = write_compose(tmpdir.path(), &cache_dir);
        write_submission_record(&tracked_record(&compose, "1001", 10, "main")).expect("old");
        write_submission_record(&tracked_record(&compose, "1002", 20, "main")).expect("latest");

        // Create extra non-json file in jobs dir, a regular file and a pruned dir in project root,
        // and a non-dir entry + fresh orphan dir in runtime root.
        fs::write(jobs_dir_for(&compose).join("notes.txt"), "ignore").expect("non-json");
        fs::create_dir_all(tmpdir.path().join("target/nested")).expect("pruned dir");
        fs::create_dir_all(tmpdir.path().join("subproject")).expect("subdir");
        let runtime_root = cache_dir.join(tracked_paths::ENROOT_RUNTIME_DIR_NAME);
        fs::create_dir_all(runtime_root.join("orphan-fresh")).expect("fresh orphan");
        fs::write(runtime_root.join("orphan-fresh/data.bin"), vec![0_u8; 64]).expect("data");
        fs::write(runtime_root.join("stray-file.txt"), "skip").expect("stray file");

        // Age cutoff = 7 days -> fresh orphan is kept (selected = false) and total_bytes_reclaimed computed.
        let age_report = build_deep_cleanup_report(
            &compose,
            &cache_dir,
            CleanupMode::Age { age_days: 7 },
            true,
            true,
        )
        .expect("age deep report");
        let deep = age_report.deep.as_ref().expect("deep details");
        let fresh = deep
            .orphan_runtime_dirs
            .iter()
            .find(|e| e.job_id == "orphan-fresh")
            .expect("fresh orphan entry");
        assert!(!fresh.selected);
        assert!(fresh.reason.contains("newer than age cutoff"));
        assert_eq!(fresh.bytes_reclaimed, None);
        // Running deep cleanup with no selected orphans hits selected.is_empty() cleanly.
        run_deep_cleanup_report(&age_report).expect("run with no selected orphans");

        // Missing runtime root + mismatched orphan path in validate_deep_cleanup_targets.
        let missing_cache = tmpdir.path().join("no-such-cache");
        let bad_deep = DeepCleanupDetails {
            cache_dir: missing_cache.clone(),
            orphan_runtime_dirs: vec![OrphanRuntimeDirReport {
                job_id: "9999".into(),
                path: tmpdir.path().join("escaped/9999"),
                selected: true,
                reason: "tampered".into(),
                modified_at: None,
                bytes_reclaimed: None,
            }],
        };
        assert!(
            validate_deep_cleanup_targets(&bad_deep)
                .unwrap_err()
                .to_string()
                .contains("unsafe deep cleanup plan for orphan")
        );

        // collect_job_record_stems on non-existent root returns Ok(()).
        let mut protected = BTreeSet::new();
        collect_job_record_stems(&tmpdir.path().join("does-not-exist"), &mut protected)
            .expect("missing root ok");

        // Replace record_path with a symlink before run_cleanup_report -> rejected as non-regular file.
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            write_submission_record(&tracked_record(&compose, "1001", 10, "main"))
                .expect("rewrite old record for symlink test");
            write_submission_record(&tracked_record(&compose, "1002", 20, "main"))
                .expect("rewrite latest record for symlink test");
            let report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, false, false)
                .expect("report");
            let rec_path = jobs_dir_for(&compose).join("1001.json");
            let moved = tmpdir.path().join("moved.json");
            fs::rename(&rec_path, &moved).expect("move record");
            symlink(&moved, &rec_path).expect("symlink record");
            let err = run_cleanup_report(&report).expect_err("symlinked record must be rejected");
            assert!(
                err.to_string().contains("not a regular file"),
                "unexpected error: {err:#}"
            );
        }
    }
}
