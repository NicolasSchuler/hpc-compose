//! Tracked submission-record persistence, lookup, archive rebasing, and inventory coordination.

mod archive;
mod fs_ops;
mod index;
mod inventory;
mod validation;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};

use crate::path_util::absolute_path_cwd;
use crate::runtime_plan::RuntimePlan;
use crate::spec::ComposeSpec;
use crate::time_util::unix_timestamp_now;
use crate::tracked_paths;

use super::batch_log::batch_log_path_for_backend;
use super::file_digest::sha256_file;
use super::metadata_io::{read_json, write_json};
use super::model::{
    SUBMISSION_SCHEMA_VERSION, SubmissionBackend, SubmissionKind, SubmissionRecord,
    SubmissionRecordBuildOptions,
};

pub use archive::{
    load_submission_record_from_archive_root, load_submission_records_from_archive_root,
    scan_job_inventory_from_archive_root, scan_submission_records_from_archive_root,
};
pub(super) use fs_ops::{
    PRUNED_SCAN_DIR_NAMES, removable_paths_from_paths, remove_path_if_present,
    remove_regular_file_if_present, size_of_path,
};
pub(super) use index::{read_latest_pointer_job_id, repair_latest_records};
pub(crate) use inventory::scan_job_inventory_from_root;
pub use inventory::{
    InventoryFailureBrief, InventoryPatternFindingBrief, InventoryServiceBrief,
    InventoryTelemetryBrief, JobInventoryEntry, JobInventoryScan, scan_job_inventory,
};
pub(super) use inventory::{build_inventory_entries_for_metadata_root, compare_records};
pub use validation::{
    SubmissionRecordLocationError, active_job_runtime_dir_for_record, events_path_for_record,
    is_regular_file_within_boundary, log_dir_for_record, runtime_job_root_for_record,
    state_path_for_record,
};
pub(crate) use validation::{
    app_metrics_path_for_record_bounded, attempt_events_path_for_record_bounded,
    events_path_for_record_bounded, latest_or_attempt_child_bounded, path_within_boundary,
    state_path_for_record_bounded,
};
pub(super) use validation::{
    checked_record_path_for_job_id, lock_submission_record, normalized, owned_archived_script_path,
    same_primary_file, validate_direct_job_child, validate_job_id_component,
    validate_managed_record_directories, validate_owned_removal_parents,
    validate_submission_record_for_metadata_root,
};

use archive::is_portable_archive_record;
use fs_ops::{ScanMode, visit_ancestor_metadata_roots, visit_metadata_roots};
use index::{
    latest_pointer_path_for_kind, latest_record_for_primary, path_mtime_stamp,
    repair_latest_record_for_kind_locked, update_latest_index_for_written_record,
};
use inventory::{scan_job_records_with_paths, warn_about_unreadable_records};
use validation::{
    ensure_managed_record_directories, live_runtime_job_root_for_record, lock_latest_index,
    lock_latest_pointer, managed_directory_exists, path_is_regular_file, paths_equivalent,
    submission_records_equal, validate_submission_record_fields,
    validate_submission_record_location,
};

/// Returns the `.hpc-compose` metadata directory for a compose file.
pub fn metadata_root_for(spec_path: &Path) -> PathBuf {
    tracked_paths::metadata_root_for(spec_path)
}

/// Returns the tracked job-record directory for a compose file.
pub fn jobs_dir_for(spec_path: &Path) -> PathBuf {
    tracked_paths::jobs_dir_for(spec_path)
}

/// Returns the path to the "latest tracked job" record file.
pub fn latest_record_path_for(spec_path: &Path) -> PathBuf {
    tracked_paths::latest_record_path_for(spec_path)
}

/// Returns the path to the "latest tracked run job" record file.
pub fn latest_run_record_path_for(spec_path: &Path) -> PathBuf {
    tracked_paths::latest_run_record_path_for(spec_path)
}

/// Returns the path to the "latest tracked notebook job" record file.
pub fn latest_notebook_record_path_for(spec_path: &Path) -> PathBuf {
    tracked_paths::latest_notebook_record_path_for(spec_path)
}

/// Builds and persists a new submission record for a submitted job.
pub fn persist_submission_record(
    spec_path: &Path,
    submit_dir: &Path,
    script_path: &Path,
    plan: &RuntimePlan,
    job_id: &str,
) -> Result<SubmissionRecord> {
    let record = build_submission_record_with_backend_and_options(
        spec_path,
        submit_dir,
        script_path,
        plan,
        job_id,
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions::default(),
    )?;
    write_submission_record(&record)?;
    Ok(record)
}

/// Builds the submission record structure for a job without writing it.
pub fn build_submission_record(
    spec_path: &Path,
    submit_dir: &Path,
    script_path: &Path,
    plan: &RuntimePlan,
    job_id: &str,
) -> Result<SubmissionRecord> {
    build_submission_record_with_backend_and_options(
        spec_path,
        submit_dir,
        script_path,
        plan,
        job_id,
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions::default(),
    )
}

/// Builds the submission record structure for a job without writing it, with
/// extra tracked metadata.
pub fn build_submission_record_with_options(
    spec_path: &Path,
    submit_dir: &Path,
    script_path: &Path,
    plan: &RuntimePlan,
    job_id: &str,
    options: &SubmissionRecordBuildOptions,
) -> Result<SubmissionRecord> {
    build_submission_record_with_backend_and_options(
        spec_path,
        submit_dir,
        script_path,
        plan,
        job_id,
        SubmissionBackend::Slurm,
        options,
    )
}

/// Builds the submission record structure for a job without writing it.
pub fn build_submission_record_with_backend(
    spec_path: &Path,
    submit_dir: &Path,
    script_path: &Path,
    plan: &RuntimePlan,
    job_id: &str,
    backend: SubmissionBackend,
) -> Result<SubmissionRecord> {
    build_submission_record_with_backend_and_options(
        spec_path,
        submit_dir,
        script_path,
        plan,
        job_id,
        backend,
        &SubmissionRecordBuildOptions::default(),
    )
}

/// Builds the submission record structure for a job without writing it, with
/// an explicit backend and extra tracked metadata.
pub fn build_submission_record_with_backend_and_options(
    spec_path: &Path,
    submit_dir: &Path,
    script_path: &Path,
    plan: &RuntimePlan,
    job_id: &str,
    backend: SubmissionBackend,
    options: &SubmissionRecordBuildOptions,
) -> Result<SubmissionRecord> {
    let compose_file = absolute_path_cwd(spec_path)?;
    let overlay_files = options
        .overlay_files
        .iter()
        .map(|path| absolute_path_cwd(path))
        .collect::<Result<Vec<_>>>()?;
    let submit_dir = absolute_path_cwd(submit_dir)?;
    let script_path = absolute_path_cwd(script_path)?;
    // Persist only an explicit `slurm.runtime_root` override (resolved
    // absolute); `None` means the default `<submit_dir>/.hpc-compose` layout,
    // which `runtime_job_root_for_record` reconstructs from `submit_dir`.
    let runtime_root = plan
        .slurm
        .runtime_root
        .as_deref()
        .map(|raw| crate::path_util::absolute_path(Path::new(raw), &submit_dir));
    let job_root = match &runtime_root {
        Some(root) => root.join(job_id),
        None => tracked_paths::runtime_job_root(&submit_dir, job_id),
    };
    let log_dir = tracked_paths::latest_logs_dir(&job_root);
    let service_logs = plan
        .ordered_services
        .iter()
        .map(|service| {
            (
                service.name.clone(),
                log_dir.join(tracked_paths::log_file_name_for_service(&service.name)),
            )
        })
        .collect::<BTreeMap<_, _>>();

    let script_sha256 = options.script_sha256.clone().or_else(|| {
        script_path
            .is_file()
            .then(|| sha256_file(&script_path).ok())
            .flatten()
    });
    let archived_script_path = (options.script_sha256.is_some() || script_path.is_file())
        .then(|| tracked_paths::submitted_script_archive_path_for(&compose_file, job_id));

    Ok(SubmissionRecord {
        schema_version: SUBMISSION_SCHEMA_VERSION,
        backend,
        kind: options.kind,
        job_id: job_id.to_string(),
        submitted_at: unix_timestamp_now(),
        compose_file,
        overlay_files,
        submit_dir: submit_dir.clone(),
        script_path,
        cache_dir: plan.cache_dir.clone(),
        runtime_root,
        batch_log: batch_log_path_for_backend(plan, &submit_dir, job_id, backend),
        batch_log_managed: plan.slurm.output.is_none(),
        service_logs,
        artifact_export_dir: plan
            .slurm
            .artifacts
            .as_ref()
            .and_then(|artifacts| artifacts.export_dir.clone()),
        resume_dir: plan.slurm.resume_dir().map(PathBuf::from),
        service_name: options.service_name.clone(),
        command_override: options.command_override.clone(),
        requested_walltime: options.requested_walltime.clone(),
        slurm_array: options
            .slurm_array
            .clone()
            .or_else(|| plan.slurm.array.clone()),
        config_snapshot_yaml: options.config_snapshot_yaml.clone(),
        cached_artifacts: options.cached_artifacts.clone(),
        provenance: options.provenance.clone(),
        script_sha256,
        archived_script_path,
        lineage: options.lineage.clone(),
        cluster_profile: options.cluster_profile.clone(),
    })
}

/// Writes a submission record to the jobs directory and latest pointer.
pub fn write_submission_record(record: &SubmissionRecord) -> Result<()> {
    write_submission_record_with_script_bytes(record, None)
}

/// Writes a submission record to the jobs directory and latest pointer, sealing
/// the per-job archived `.sbatch` copy from `script_bytes` when supplied (so
/// concurrent rewrites of `record.script_path` cannot desync the sealed copy
/// from what was submitted) with owner-only (`0600`) permissions.
pub fn write_submission_record_with_script_bytes(
    record: &SubmissionRecord,
    script_bytes: Option<&[u8]>,
) -> Result<()> {
    let metadata_root = metadata_root_for(&record.compose_file);
    let record_path = checked_record_path_for_job_id(&record.compose_file, &record.job_id)?;
    validate_submission_record_location(record, &record_path, &metadata_root, true)?;
    ensure_managed_record_directories(&record.compose_file)?;
    let _record_lock = lock_submission_record(&record_path)?;

    match fs::symlink_metadata(&record_path) {
        Ok(metadata) => {
            ensure!(
                metadata.file_type().is_file() && !metadata.file_type().is_symlink(),
                "canonical submission record {} is not a regular file",
                record_path.display()
            );
            let existing = validate_submission_record_for_metadata_root(
                read_json(&record_path)?,
                &record_path,
                &metadata_root,
                true,
            )?;
            ensure!(
                submission_records_equal(&existing, record)?,
                "scheduler job id {} is already tracked by a different canonical submission record; refusing to overwrite it",
                record.job_id
            );
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to inspect {}", record_path.display()));
        }
    }

    if let Some(expected_archive) = owned_archived_script_path(record)
        && !expected_archive.exists()
    {
        let owned_bytes;
        let bytes: Option<&[u8]> = if let Some(explicit) = script_bytes {
            Some(explicit)
        } else if record.script_path.is_file() {
            owned_bytes = fs::read(&record.script_path).with_context(|| {
                format!(
                    "failed to read submitted script {} for per-job archive",
                    record.script_path.display()
                )
            })?;
            Some(owned_bytes.as_slice())
        } else {
            None
        };
        if let Some(bytes) = bytes {
            crate::secure_io::write_atomic(&expected_archive, bytes, true).with_context(|| {
                format!(
                    "failed to seal per-job submitted script {}",
                    expected_archive.display()
                )
            })?;
        }
    }

    {
        let latest_path = latest_pointer_path_for_kind(&record.compose_file, record.kind);
        let _latest_lock = lock_latest_pointer(&latest_path)?;
        let _index_lock = lock_latest_index(&metadata_root)?;
        let pre_write_jobs_mtime =
            path_mtime_stamp(&metadata_root.join(tracked_paths::JOBS_DIR_NAME));
        write_json(&record_path, record)?;
        write_json(&latest_path, record)?;
        update_latest_index_for_written_record(&metadata_root, record, pre_write_jobs_mtime);
    }
    Ok(())
}

/// Removes one tracked submission record and repairs the latest pointer.
///
/// Also reaps host-side per-job state that the batch teardown trap cannot
/// (cancelled/crashed jobs never run it): the per-job enroot runtime cache.
pub fn remove_submission_record(record: &SubmissionRecord) -> Result<()> {
    let record_path = checked_record_path_for_job_id(&record.compose_file, &record.job_id)?;
    let metadata_root = metadata_root_for(&record.compose_file);
    validate_submission_record_location(record, &record_path, &metadata_root, true)?;
    validate_managed_record_directories(&record.compose_file)?;
    let _record_lock = lock_submission_record(&record_path)?;
    ensure!(
        path_is_regular_file(&record_path)?,
        "canonical submission record {} is missing or is not a regular file",
        record_path.display()
    );
    let canonical = validate_submission_record_for_metadata_root(
        read_json(&record_path)?,
        &record_path,
        &metadata_root,
        true,
    )?;
    ensure!(
        submission_records_equal(&canonical, record)?,
        "the supplied submission record does not match the canonical record {}; refusing destructive removal",
        record_path.display()
    );
    validate_owned_removal_parents(&canonical, &record_path)?;
    remove_path_if_present(&live_runtime_job_root_for_record(&canonical))?;
    remove_path_if_present(&tracked_paths::enroot_runtime_job_dir(
        &canonical.cache_dir,
        &canonical.job_id,
    ))?;
    if canonical.batch_log_managed {
        remove_path_if_present(&canonical.batch_log)?;
    }
    // The canonical record is the retry authority for every owned path above.
    // Commit its deletion, and the matching pointer repair, only after those
    // removals succeed. Lock order matches `write_submission_record`:
    // record lock -> per-kind latest lock -> shared latest-index lock.
    let latest_path = latest_pointer_path_for_kind(&canonical.compose_file, canonical.kind);
    let _latest_lock = lock_latest_pointer(&latest_path)?;
    let _index_lock = lock_latest_index(&metadata_root)?;
    if let Some(archive_path) = owned_archived_script_path(&canonical) {
        remove_regular_file_if_present(&archive_path)?;
    }
    remove_regular_file_if_present(&record_path)?;
    repair_latest_record_for_kind_locked(&canonical.compose_file, canonical.kind, &latest_path)?;
    Ok(())
}

/// Loads the entire metadata directory shared by sibling Compose files. Resume
/// history can span files and pointer repair must see every submission.
pub fn scan_job_records(spec_path: &Path) -> Result<Vec<SubmissionRecord>> {
    let compose_file = absolute_path_cwd(spec_path)?;
    let scan = scan_job_records_with_paths(&metadata_root_for(&compose_file), ScanMode::Inventory)?;
    warn_about_unreadable_records(&scan.unreadable);
    Ok(scan.records.into_iter().map(|(_, record)| record).collect())
}

/// Load all tracked submissions before releasing a workspace or cache entry.
/// Incomplete scans cannot establish that a shared resource is unused.
pub(crate) fn scan_project_records(spec_path: &Path) -> Result<Vec<SubmissionRecord>> {
    let compose_file = absolute_path_cwd(spec_path)?;
    let parent = compose_file
        .parent()
        .context("Compose file has no parent")?;
    let root = crate::path_util::repo_root_or_cwd(parent);
    let mut records = Vec::new();
    let mut seen_roots = BTreeSet::new();
    visit_ancestor_metadata_roots(parent, &root, &mut |metadata_root| {
        let key = crate::path_util::comparable_path(metadata_root);
        if !seen_roots.insert(key) {
            return Ok(());
        }
        records.extend(
            scan_job_records_with_paths(metadata_root, ScanMode::Protection)?
                .records
                .into_iter()
                .map(|(_, record)| record),
        );
        Ok(())
    })?;
    visit_metadata_roots(&root, ScanMode::Protection, &mut |metadata_root| {
        let key = crate::path_util::comparable_path(metadata_root);
        if !seen_roots.insert(key) {
            return Ok(());
        }
        records.extend(
            scan_job_records_with_paths(metadata_root, ScanMode::Protection)?
                .records
                .into_iter()
                .map(|(_, record)| record),
        );
        Ok(())
    })?;
    Ok(records)
}

/// Other jobs' runtime images and every local source (even a legacy snapshot
/// of the current job) stay protected. Validate the target before any purge.
pub(crate) fn protected_image_paths(record: &SubmissionRecord) -> Result<Vec<PathBuf>> {
    let mut found = false;
    let mut protected = Vec::new();
    for other in scan_project_records(&record.compose_file)? {
        if other.job_id == record.job_id && other.compose_file == record.compose_file {
            ensure!(
                submission_records_equal(&other, record)?,
                "job {} changed during teardown, refusing cache purge",
                record.job_id
            );
            found = true;
        } else {
            protected.extend(other.cached_artifacts);
        }
        if let Some(provenance) = other.provenance {
            protected.extend(
                provenance
                    .image_refs
                    .values()
                    .map(PathBuf::from)
                    .filter(|p| p.is_absolute()),
            );
        } else if paths_equivalent(&other.cache_dir, &record.cache_dir) {
            // Legacy records do not distinguish a local source from a managed image.
            protected.extend_from_slice(&record.cached_artifacts);
        }
    }
    ensure!(
        found,
        "job {} is no longer tracked, refusing cache purge",
        record.job_id
    );
    Ok(protected)
}

/// Resolves one tracked record by job id by scanning from the nearest repo
/// root or current directory.
pub fn find_submission_record_in_repo(scan_start: &Path, job_id: &str) -> Result<SubmissionRecord> {
    let root = crate::path_util::repo_root_or_cwd(scan_start);
    find_record_in_tree(&root, job_id)?.with_context(|| untracked_job_message(job_id, &root))
}

/// What to say when `job_id` has no record at or below `root`.
fn untracked_job_message(job_id: &str, root: &Path) -> String {
    format!(
        "no tracked job '{job_id}' in {}; `hpc-compose jobs list` shows the tracked jobs",
        root.display()
    )
}

fn find_record_in_tree(root: &Path, job_id: &str) -> Result<Option<SubmissionRecord>> {
    validate_job_id_component(job_id, root)?;
    let mut found = None;
    visit_metadata_roots(root, ScanMode::Inventory, &mut |metadata_root| {
        if let Some(record) = record_by_id_skipping_archives(metadata_root, job_id)? {
            ensure!(
                found.is_none(),
                "multiple tracked submissions with job id '{}' were found under {}; pass -f/--file to disambiguate",
                job_id,
                root.display()
            );
            found = Some(record);
        }
        Ok(())
    })?;
    Ok(found)
}

fn record_by_id_skipping_archives(
    metadata_root: &Path,
    job_id: &str,
) -> Result<Option<SubmissionRecord>> {
    validate_job_id_component(job_id, metadata_root)?;
    let jobs = metadata_root.join(tracked_paths::JOBS_DIR_NAME);
    if !managed_directory_exists(metadata_root, "metadata directory")?
        || !managed_directory_exists(&jobs, "jobs directory")?
    {
        return Ok(None);
    }
    let path = jobs.join(format!("{job_id}.json"));
    if !path_is_regular_file(&path)? {
        return Ok(None);
    }
    let record: SubmissionRecord = read_json(&path)?;
    if validate_submission_record_fields(&record, &path).is_ok()
        && is_portable_archive_record(&record, metadata_root)
    {
        return Ok(None);
    }
    validate_submission_record_for_metadata_root(record, &path, metadata_root, true).map(Some)
}

fn record_by_id(metadata_root: &Path, job_id: &str) -> Result<Option<SubmissionRecord>> {
    validate_job_id_component(job_id, metadata_root)?;
    let jobs = metadata_root.join(tracked_paths::JOBS_DIR_NAME);
    if !managed_directory_exists(metadata_root, "metadata directory")?
        || !managed_directory_exists(&jobs, "jobs directory")?
    {
        return Ok(None);
    }
    let path = jobs.join(format!("{job_id}.json"));
    if !path_is_regular_file(&path)? {
        return Ok(None);
    }
    validate_submission_record_for_metadata_root(read_json(&path)?, &path, metadata_root, true)
        .map(Some)
}

/// Live fallback for records that predate effective configuration snapshots.
/// Preserve the original overlay order and the primary file as path anchor.
/// Archive callers must skip this fallback.
pub(super) fn load_recorded_spec(
    spec_path: &Path,
    record: &SubmissionRecord,
) -> Result<ComposeSpec> {
    let paths = std::iter::once(spec_path.to_owned())
        .chain(record.overlay_files.iter().cloned())
        .collect::<Vec<_>>();
    ComposeSpec::load_many(&paths)
}

/// Explicit IDs take precedence over submission kind. Prefer the selected
/// directory, then require a unique repository match. An untracked ID can
/// still be passed to scheduler-only commands.
pub(crate) fn find_submission_record_by_id(
    spec_path: &Path,
    scan_start: &Path,
    job_id: &str,
) -> Result<Option<SubmissionRecord>> {
    let compose_file = absolute_path_cwd(spec_path)?;
    if let Some(record) = record_by_id(&metadata_root_for(&compose_file), job_id)? {
        return Ok(Some(record));
    }
    find_record_in_tree(&crate::path_util::repo_root_or_cwd(scan_start), job_id)
}

/// Implicit selection is scoped to the primary file. Overlays belong to the
/// selected record. The directory-wide latest pointers cannot establish this
/// scope or prove a job still exists, so only canonical records can win.
pub(crate) fn load_latest_submission_record(
    spec_path: &Path,
    kind: Option<SubmissionKind>,
) -> Result<SubmissionRecord> {
    let compose_file = absolute_path_cwd(spec_path)?;
    latest_record_for_primary(&compose_file, kind)?
        .with_context(|| no_tracked_job_message(&compose_file))
}

/// Says that `compose_file` has no tracked job yet, and what to do about it.
pub(crate) fn no_tracked_job_message(compose_file: &Path) -> String {
    let file = std::env::current_dir().map_or_else(
        |_| compose_file.display().to_string(),
        |cwd| crate::path_util::relative_display_path(compose_file, &cwd),
    );
    if compose_file.exists() {
        format!(
            "no tracked job for {file} yet; preview one with `hpc-compose plan`, submit it with `hpc-compose up`"
        )
    } else {
        format!(
            "no tracked job and no compose file at {file}; pass -f <file> or change to your project folder"
        )
    }
}

/// Loads a specific job in the local metadata directory or the newest main
/// submission for this primary Compose file.
pub fn load_submission_record(spec_path: &Path, job_id: Option<&str>) -> Result<SubmissionRecord> {
    let Some(job_id) = job_id else {
        return load_latest_submission_record(spec_path, Some(SubmissionKind::Main));
    };
    let compose_file = absolute_path_cwd(spec_path)?;
    let root = metadata_root_for(&compose_file);
    record_by_id(&root, job_id)?.with_context(|| {
        let project = root.parent().unwrap_or(&root);
        untracked_job_message(job_id, project)
    })
}

/// Like [`load_submission_record`], but a legitimately absent record is a silent
/// `None` while a present-but-broken record (corrupt JSON or failed validation) is
/// a *degraded* `None`: one `WARN` line to stderr naming the path, then `None`.
///
/// Read-only callers (e.g. `stats`) use this so a truncated record no longer makes
/// a tracked job silently vanish, without turning an ordinary "no such job yet" into
/// a hard error.
pub fn load_submission_record_optional(
    spec_path: &Path,
    job_id: Option<&str>,
) -> Option<SubmissionRecord> {
    let compose_file = absolute_path_cwd(spec_path).ok()?;
    let root = metadata_root_for(&compose_file);
    let lookup = match job_id {
        Some(job_id) => record_by_id(&root, job_id),
        None => latest_record_for_primary(&compose_file, Some(SubmissionKind::Main)),
    };
    match lookup {
        Ok(record) => record,
        Err(err) => {
            crate::diagnostics::warn_with_code(
                "corrupt_submission_record",
                format!("{}: {err:#}", root.display()),
            );
            None
        }
    }
}

#[cfg(test)]
pub(super) fn tracked_record(
    compose: &Path,
    job_id: &str,
    submitted_at: u64,
    kind: &str,
) -> SubmissionRecord {
    let submit_dir = compose.parent().expect("compose parent");
    serde_json::from_value(serde_json::json!({
        "schema_version": SUBMISSION_SCHEMA_VERSION,
        "backend": "slurm",
        "kind": kind,
        "job_id": job_id,
        "submitted_at": submitted_at,
        "compose_file": compose,
        "submit_dir": submit_dir,
        "script_path": submit_dir.join("run.sbatch"),
        "cache_dir": submit_dir.join("cache"),
        "batch_log": submit_dir.join("logs/x.out"),
        "service_logs": {}
    }))
    .expect("tracked record")
}
