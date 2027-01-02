//! Read-only `--archive-root` record discovery, boundary containment, and in-memory path rebasing.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};

use crate::job::metadata_io::read_json;
use crate::job::model::SubmissionRecord;
use crate::time_util::unix_timestamp_now;
use crate::tracked_paths;

use super::inventory::{JobInventoryScan, build_inventory_entry, resolved_latest_job_ids};
use super::validation::{
    latest_or_attempt_child_bounded, validate_job_id_component, validate_submission_record_fields,
};

/// Scans all archived job records under an unpacked read-only `--archive-root`
/// directory into a [`JobInventoryScan`] without contacting Slurm.
pub fn scan_job_inventory_from_archive_root(
    archive_root: &Path,
    include_disk_usage: bool,
) -> Result<JobInventoryScan> {
    let canonical_root = canonical_archive_root(archive_root)?;
    let records = scan_submission_records_from_archive_root(&canonical_root)?;
    let now = unix_timestamp_now();
    let meta_root = {
        let candidate = canonical_root.join(tracked_paths::METADATA_DIR_NAME);
        if candidate.is_dir() {
            candidate
        } else {
            canonical_root.clone()
        }
    };
    let paired: Vec<(PathBuf, SubmissionRecord)> = records
        .into_iter()
        .map(|record| {
            let record_path = archive_record_path_for_entry(&canonical_root, &record.job_id);
            (record_path, record)
        })
        .collect();
    let latest_job_ids = resolved_latest_job_ids(&paired);
    let mut jobs = Vec::with_capacity(paired.len());
    for (record_path, record) in paired {
        jobs.push(build_inventory_entry(
            &meta_root,
            record_path,
            record,
            &latest_job_ids,
            include_disk_usage,
            now,
            Some(&canonical_root),
        )?);
    }
    jobs.sort_by(|left, right| {
        right
            .submitted_at
            .cmp(&left.submitted_at)
            .then_with(|| left.compose_file.cmp(&right.compose_file))
            .then_with(|| left.job_id.cmp(&right.job_id))
    });
    Ok(JobInventoryScan {
        scan_root: canonical_root,
        jobs,
    })
}

pub(super) fn archive_record_path_for_entry(canonical_root: &Path, job_id: &str) -> PathBuf {
    let meta_subdir = canonical_root.join(tracked_paths::METADATA_DIR_NAME);
    let candidates = [
        meta_subdir
            .join(tracked_paths::JOBS_DIR_NAME)
            .join(format!("{job_id}.json")),
        canonical_root
            .join(tracked_paths::JOBS_DIR_NAME)
            .join(format!("{job_id}.json")),
        meta_subdir.join(job_id).join("record.json"),
        canonical_root.join(job_id).join("record.json"),
        canonical_root.join("record.json"),
    ];
    candidates
        .into_iter()
        .find(|p| p.is_file())
        .unwrap_or_else(|| {
            meta_subdir
                .join(tracked_paths::JOBS_DIR_NAME)
                .join(format!("{job_id}.json"))
        })
}

/// Loads one tracked submission record from an unpacked read-only archive root,
/// rebasing all tracked runtime paths strictly beneath `archive_root` in memory
/// without touching disk.
pub fn load_submission_record_from_archive_root(
    archive_root: &Path,
    job_id: Option<&str>,
) -> Result<SubmissionRecord> {
    let canonical_root = canonical_archive_root(archive_root)?;
    if let Some(job_id) = job_id {
        validate_job_id_component(job_id, &canonical_root)?;
    }
    let (record_path, record) = find_archive_record(&canonical_root, job_id)?;
    rebase_archive_record(&canonical_root, &record_path, record)
}

/// Loads multiple tracked submission records from an unpacked read-only archive root.
pub fn load_submission_records_from_archive_root(
    archive_root: &Path,
    job_ids: &[String],
) -> Result<Vec<SubmissionRecord>> {
    let canonical_root = canonical_archive_root(archive_root)?;
    let mut records = Vec::with_capacity(job_ids.len());
    for job_id in job_ids {
        validate_job_id_component(job_id, &canonical_root)?;
        let (record_path, record) = find_archive_record(&canonical_root, Some(job_id))?;
        records.push(rebase_archive_record(
            &canonical_root,
            &record_path,
            record,
        )?);
    }
    Ok(records)
}

/// Scans all archived submission records stored under an unpacked read-only
/// archive root (`.hpc-compose/jobs/*.json`, `jobs/*.json`, or `<subdir>/record.json`,
/// falling back to the single primary archive record), rebasing all paths strictly
/// beneath `archive_root`.
pub fn scan_submission_records_from_archive_root(
    archive_root: &Path,
) -> Result<Vec<SubmissionRecord>> {
    let canonical_root = canonical_archive_root(archive_root)?;
    let meta_jobs = canonical_root
        .join(tracked_paths::METADATA_DIR_NAME)
        .join(tracked_paths::JOBS_DIR_NAME);
    let direct_jobs = canonical_root.join(tracked_paths::JOBS_DIR_NAME);
    let mut records = Vec::new();
    let mut seen = BTreeSet::new();

    for jobs_dir in [meta_jobs, direct_jobs] {
        if !jobs_dir.exists() {
            continue;
        }
        let bounded_dir = match ensure_within_archive_root(&canonical_root, &jobs_dir) {
            Ok(dir) if dir.is_dir() => dir,
            Ok(_) => continue,
            Err(err) => {
                crate::diagnostics::warn_with_code(
                    "archive_record_skipped",
                    format!(
                        "skipping archive jobs directory {}: {err}",
                        jobs_dir.display()
                    ),
                );
                continue;
            }
        };
        let Ok(entries) = fs::read_dir(&bounded_dir) else {
            continue;
        };
        let mut paths: Vec<PathBuf> = entries
            .filter_map(|e| e.ok().map(|entry| entry.path()))
            .filter(|p| p.extension().and_then(|ext| ext.to_str()) == Some("json"))
            .collect();
        paths.sort();
        for path in paths {
            let (record_path, record) =
                match read_validated_archive_record(&canonical_root, &path, None) {
                    Ok(pair) => pair,
                    Err(err) => {
                        crate::diagnostics::warn_with_code(
                            "archive_record_skipped",
                            format!("skipping archived record {}: {err}", path.display()),
                        );
                        continue;
                    }
                };
            if !seen.insert(record.job_id.clone()) {
                continue;
            }
            match rebase_archive_record(&canonical_root, &record_path, record) {
                Ok(rebased) => records.push(rebased),
                Err(err) => crate::diagnostics::warn_with_code(
                    "archive_record_skipped",
                    format!("skipping archived record {}: {err}", record_path.display()),
                ),
            }
        }
    }

    if let Ok(entries) = fs::read_dir(&canonical_root) {
        let mut subdirs: Vec<PathBuf> = entries.filter_map(|e| e.ok().map(|e| e.path())).collect();
        subdirs.sort();
        for subdir in subdirs {
            let candidate = subdir.join("record.json");
            if !candidate.exists() {
                continue;
            }
            if ensure_within_archive_root(&canonical_root, &subdir).is_err() {
                crate::diagnostics::warn_with_code(
                    "archive_record_skipped",
                    format!(
                        "skipping archive subdirectory {} outside archive root",
                        subdir.display()
                    ),
                );
                continue;
            }
            let (record_path, record) =
                match read_validated_archive_record(&canonical_root, &candidate, None) {
                    Ok(pair) => pair,
                    Err(err) => {
                        crate::diagnostics::warn_with_code(
                            "archive_record_skipped",
                            format!("skipping archived record {}: {err}", candidate.display()),
                        );
                        continue;
                    }
                };
            if !seen.insert(record.job_id.clone()) {
                continue;
            }
            match rebase_archive_record(&canonical_root, &record_path, record) {
                Ok(rebased) => records.push(rebased),
                Err(err) => crate::diagnostics::warn_with_code(
                    "archive_record_skipped",
                    format!("skipping archived record {}: {err}", record_path.display()),
                ),
            }
        }
    }

    if records.is_empty() {
        let single = load_submission_record_from_archive_root(&canonical_root, None)?;
        records.push(single);
    }
    Ok(records)
}

pub(super) fn canonical_archive_root(archive_root: &Path) -> Result<PathBuf> {
    ensure!(
        archive_root.exists(),
        "archive root {} does not exist",
        archive_root.display()
    );
    ensure!(
        archive_root.is_dir(),
        "archive root {} must be a directory",
        archive_root.display()
    );
    archive_root.canonicalize().with_context(|| {
        format!(
            "failed to canonicalize archive root {}",
            archive_root.display()
        )
    })
}

fn ensure_within_archive_root(canonical_root: &Path, candidate: &Path) -> Result<PathBuf> {
    let canonical = candidate
        .canonicalize()
        .with_context(|| format!("failed to resolve archive path {}", candidate.display()))?;
    ensure!(
        canonical.starts_with(canonical_root),
        "archive path {} escapes archive root {}",
        candidate.display(),
        canonical_root.display()
    );
    Ok(canonical)
}

pub(super) fn read_validated_archive_record(
    canonical_root: &Path,
    path: &Path,
    expected_job_id: Option<&str>,
) -> Result<(PathBuf, SubmissionRecord)> {
    let canonical_path = ensure_within_archive_root(canonical_root, path)?;
    ensure!(
        canonical_path.is_file(),
        "archive record {} is not a regular file",
        canonical_path.display()
    );
    let record: SubmissionRecord = read_json(&canonical_path)?;
    validate_submission_record_fields(&record, &canonical_path)?;
    if let Some(expected) = expected_job_id {
        ensure!(
            record.job_id == expected,
            "archive record {} belongs to job '{}', not requested job '{}'",
            canonical_path.display(),
            record.job_id,
            expected
        );
    }
    Ok((canonical_path, record))
}

pub(super) fn find_archive_record(
    canonical_root: &Path,
    job_id: Option<&str>,
) -> Result<(PathBuf, SubmissionRecord)> {
    let meta_subdir = canonical_root.join(tracked_paths::METADATA_DIR_NAME);
    if let Some(job_id) = job_id {
        let candidates = [
            meta_subdir
                .join(tracked_paths::JOBS_DIR_NAME)
                .join(format!("{job_id}.json")),
            canonical_root
                .join(tracked_paths::JOBS_DIR_NAME)
                .join(format!("{job_id}.json")),
            meta_subdir.join(job_id).join("record.json"),
            canonical_root.join(job_id).join("record.json"),
            canonical_root.join("record.json"),
        ];
        for candidate in candidates {
            if candidate.exists() {
                if candidate == canonical_root.join("record.json") {
                    let (path, record) =
                        read_validated_archive_record(canonical_root, &candidate, None)?;
                    if record.job_id == job_id {
                        return Ok((path, record));
                    }
                    continue;
                }
                return read_validated_archive_record(canonical_root, &candidate, Some(job_id));
            }
        }
        bail!(
            "no archived submission record found for job '{}' under {}",
            job_id,
            canonical_root.display()
        );
    }

    let latest_candidates = [
        meta_subdir.join(tracked_paths::LATEST_RECORD_FILE_NAME),
        canonical_root.join(tracked_paths::LATEST_RECORD_FILE_NAME),
        canonical_root.join("record.json"),
    ];
    for candidate in latest_candidates {
        if candidate.exists() {
            return read_validated_archive_record(canonical_root, &candidate, None);
        }
    }

    let mut discovered = Vec::new();
    for jobs_dir in [
        meta_subdir.join(tracked_paths::JOBS_DIR_NAME),
        canonical_root.join(tracked_paths::JOBS_DIR_NAME),
    ] {
        if let Ok(entries) = fs::read_dir(&jobs_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|ext| ext.to_str()) == Some("json")
                    && let Ok(pair) = read_validated_archive_record(canonical_root, &path, None)
                {
                    discovered.push(pair);
                }
            }
        }
    }
    if let Ok(entries) = fs::read_dir(canonical_root) {
        for entry in entries.flatten() {
            let candidate = entry.path().join("record.json");
            if candidate.exists()
                && let Ok(pair) = read_validated_archive_record(canonical_root, &candidate, None)
            {
                discovered.push(pair);
            }
        }
    }
    discovered.sort_by(|left, right| {
        right
            .1
            .submitted_at
            .cmp(&left.1.submitted_at)
            .then_with(|| right.1.job_id.cmp(&left.1.job_id))
    });
    discovered.into_iter().next().with_context(|| {
        format!(
            "no archived submission record found under {}",
            canonical_root.display()
        )
    })
}

pub(super) fn rebase_archive_record(
    canonical_root: &Path,
    record_path: &Path,
    mut record: SubmissionRecord,
) -> Result<SubmissionRecord> {
    let meta_subdir = canonical_root.join(tracked_paths::METADATA_DIR_NAME);
    let record_dir = record_path.parent().unwrap_or(canonical_root);
    let runtime_candidates = [
        meta_subdir.join(&record.job_id),
        canonical_root.join(&record.job_id),
        record_dir.to_path_buf(),
    ];
    let mut rebased_job_root = None;
    for candidate in runtime_candidates {
        if candidate.is_dir() {
            let canonical_dir = ensure_within_archive_root(canonical_root, &candidate)?;
            let is_named_job =
                canonical_dir.file_name().and_then(|n| n.to_str()) == Some(record.job_id.as_str());
            let has_runtime_files = canonical_dir.join(tracked_paths::STATE_FILE_NAME).exists()
                || canonical_dir.join(tracked_paths::EVENTS_FILE_NAME).exists()
                || canonical_dir
                    .join(tracked_paths::HOST_FACTS_FILE_NAME)
                    .exists()
                || canonical_dir.join(tracked_paths::LOGS_DIR_NAME).exists()
                || canonical_dir.join(tracked_paths::METRICS_DIR_NAME).exists()
                || canonical_dir
                    .join(tracked_paths::ATTEMPTS_DIR_NAME)
                    .exists();
            if is_named_job || has_runtime_files {
                rebased_job_root = Some(canonical_dir);
                break;
            }
        }
    }
    let rebased_job_root = rebased_job_root.unwrap_or_else(|| {
        if meta_subdir.is_dir() {
            meta_subdir.join(&record.job_id)
        } else {
            canonical_root.join(&record.job_id)
        }
    });

    let rebased_runtime_root = if rebased_job_root.file_name().and_then(|n| n.to_str())
        == Some(record.job_id.as_str())
        && let Some(parent) = rebased_job_root.parent()
        && parent.starts_with(canonical_root)
    {
        parent.to_path_buf()
    } else {
        rebased_job_root.clone()
    };

    let rebased_submit_dir = canonical_root.to_path_buf();
    let compose_name = record
        .compose_file
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|n| !n.is_empty() && !n.contains('/') && !n.contains('\\') && *n != "..")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("compose.yaml"));
    let rebased_compose = rebased_submit_dir.join(&compose_name);
    if rebased_compose.exists() {
        ensure_within_archive_root(canonical_root, &rebased_compose)?;
    }
    let rebased_logs_dir = latest_or_attempt_child_bounded(
        &rebased_job_root,
        Some(canonical_root),
        tracked_paths::LOGS_DIR_NAME,
    );
    if rebased_logs_dir.exists() {
        ensure_within_archive_root(canonical_root, &rebased_logs_dir)?;
    }

    let mut rebased_service_logs = BTreeMap::new();
    for (service_name, old_path) in &record.service_logs {
        let file_name = old_path
            .file_name()
            .and_then(|n| n.to_str())
            .filter(|n| !n.is_empty() && !n.contains('/') && !n.contains('\\') && *n != "..")
            .map(String::from)
            .unwrap_or_else(|| tracked_paths::log_file_name_for_service(service_name));
        let candidate = rebased_logs_dir.join(&file_name);
        if candidate.exists() {
            ensure_within_archive_root(canonical_root, &candidate)?;
        }
        rebased_service_logs.insert(service_name.clone(), candidate);
    }

    let batch_log_name = record
        .batch_log
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|n| !n.is_empty() && !n.contains('/') && !n.contains('\\') && *n != "..")
        .map(String::from)
        .unwrap_or_else(|| format!("hpc-compose-{}.out", record.job_id));
    let batch_candidates = [
        rebased_runtime_root
            .join(tracked_paths::LOGS_DIR_NAME)
            .join(&batch_log_name),
        meta_subdir
            .join(tracked_paths::LOGS_DIR_NAME)
            .join(&batch_log_name),
        rebased_logs_dir.join(&batch_log_name),
        rebased_job_root.join(&batch_log_name),
        meta_subdir.join(&batch_log_name),
        rebased_submit_dir.join(&batch_log_name),
    ];
    let rebased_batch_log = batch_candidates
        .iter()
        .find(|p| p.exists())
        .cloned()
        .unwrap_or_else(|| rebased_job_root.join(&batch_log_name));
    if rebased_batch_log.exists() {
        ensure_within_archive_root(canonical_root, &rebased_batch_log)?;
    }

    let original_submit_dir = record.submit_dir.clone();
    let rebase_under_submit_dir = |recorded: &Path| -> Option<PathBuf> {
        let rel = recorded.strip_prefix(&original_submit_dir).ok()?;
        if rel.as_os_str().is_empty()
            || !rel
                .components()
                .all(|c| matches!(c, std::path::Component::Normal(_)))
        {
            return None;
        }
        let candidate = canonical_root.join(rel);
        if candidate.exists() && ensure_within_archive_root(canonical_root, &candidate).is_err() {
            return None;
        }
        Some(candidate)
    };
    let rebased_cache_dir =
        rebase_under_submit_dir(&record.cache_dir).unwrap_or_else(|| canonical_root.join(".cache"));
    let rebased_resume_dir = record
        .resume_dir
        .as_deref()
        .and_then(rebase_under_submit_dir);

    record.submit_dir = rebased_submit_dir;
    record.compose_file = rebased_compose;
    record.runtime_root = Some(rebased_runtime_root);
    record.service_logs = rebased_service_logs;
    record.batch_log = rebased_batch_log;
    record.cache_dir = rebased_cache_dir;
    record.resume_dir = rebased_resume_dir;
    let rebased_artifacts_payload = rebased_job_root
        .join(tracked_paths::ARTIFACTS_DIR_NAME)
        .join(tracked_paths::ARTIFACT_PAYLOAD_DIR_NAME);
    if rebased_artifacts_payload.is_dir() {
        ensure_within_archive_root(canonical_root, &rebased_artifacts_payload)?;
        record.artifact_export_dir = Some(rebased_artifacts_payload.to_string_lossy().into_owned());
    } else if record.artifact_export_dir.is_some() {
        record.artifact_export_dir = None;
    }
    let archived_candidates = [
        canonical_root
            .join(tracked_paths::METADATA_DIR_NAME)
            .join(tracked_paths::JOBS_DIR_NAME)
            .join(format!("{}.sbatch", record.job_id)),
        canonical_root
            .join(tracked_paths::JOBS_DIR_NAME)
            .join(format!("{}.sbatch", record.job_id)),
        rebased_job_root.join(format!("{}.sbatch", record.job_id)),
    ];
    if let Some(archived) = archived_candidates.into_iter().find(|p| p.is_file()) {
        ensure_within_archive_root(canonical_root, &archived)?;
        record.archived_script_path = Some(archived.clone());
        record.script_path = archived;
    } else {
        record.archived_script_path = None;
        record.script_path = rebased_job_root.join(
            record
                .script_path
                .file_name()
                .unwrap_or_else(|| std::ffi::OsStr::new("hpc-compose-run.sbatch")),
        );
    }
    Ok(record)
}

/// Returns `true` when `record` is a portable exported archive record (using
/// relative submit/compose/runtime paths or stored inside a bundle containing
/// `bundle-receipt.json`) rather than a live host-local submission record.
pub(super) fn is_portable_archive_record(record: &SubmissionRecord, metadata_root: &Path) -> bool {
    !record.compose_file.is_absolute()
        || !record.submit_dir.is_absolute()
        || record
            .runtime_root
            .as_deref()
            .is_some_and(|root| !root.is_absolute())
        || metadata_root
            .parent()
            .is_some_and(|parent| parent.join("bundle-receipt.json").is_file())
}
