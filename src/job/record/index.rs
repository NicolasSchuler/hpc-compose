//! Per-file latest-submission index maintenance, pointer reads, and transactional repair.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::job::metadata_io::{read_json, write_json};
use crate::job::model::{SubmissionKind, SubmissionRecord};
use crate::tracked_paths;

use super::fs_ops::ScanMode;
use super::inventory::{scan_job_records_with_paths, warn_about_unreadable_records};
use super::validation::{
    compare_submission_records, lock_latest_index, lock_latest_pointer,
    managed_record_directories_exist, path_is_regular_file, same_primary_file,
    validate_submission_record_for_metadata_root,
};
use super::{
    latest_notebook_record_path_for, latest_record_path_for, latest_run_record_path_for,
    metadata_root_for, record_by_id, scan_job_records,
};

pub(super) const LATEST_INDEX_FILE_NAME: &str = "latest-index.json";
pub(super) const LATEST_INDEX_SCHEMA_VERSION: u32 = 1;
const MAX_LATEST_INDEX_BYTES: u64 = 256 * 1024;

/// Advisory O(1) index mapping `(kind, primary_compose_file_name)` to the
/// newest canonical `job_id`, guarded by `latest-index.json.lock` and the
/// `jobs/` directory mtime so any out-of-band modification falls back
/// transparently to a full scan.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LatestByFileIndex {
    schema_version: u32,
    jobs_dir_mtime_secs: u64,
    jobs_dir_mtime_nanos: u32,
    /// True only when `entries` was built across every submission kind
    /// (`Main`, `Run`, `Notebook`) and maintained under `latest-index.json.lock`.
    #[serde(default)]
    complete: bool,
    entries: BTreeMap<String, String>,
}

fn latest_index_key(kind: SubmissionKind, compose_file: &Path) -> Option<String> {
    let file_name = compose_file.file_name()?.to_str()?;
    let tag = match kind {
        SubmissionKind::Main => "main",
        SubmissionKind::Run => "run",
        SubmissionKind::Notebook => "notebook",
    };
    Some(format!("{tag}:{file_name}"))
}

pub(super) fn path_mtime_stamp(path: &Path) -> Option<(u64, u32)> {
    let modified = fs::metadata(path).ok()?.modified().ok()?;
    let duration = modified.duration_since(std::time::UNIX_EPOCH).ok()?;
    Some((duration.as_secs(), duration.subsec_nanos()))
}

fn read_latest_index(metadata_root: &Path) -> Option<LatestByFileIndex> {
    let path = metadata_root.join(LATEST_INDEX_FILE_NAME);
    let meta = fs::symlink_metadata(&path).ok()?;
    if !meta.file_type().is_file() || meta.len() > MAX_LATEST_INDEX_BYTES {
        return None;
    }
    let raw = fs::read_to_string(&path).ok()?;
    let index: LatestByFileIndex = serde_json::from_str(&raw).ok()?;
    (index.schema_version == LATEST_INDEX_SCHEMA_VERSION).then_some(index)
}

pub(super) fn update_latest_index_for_written_record(
    metadata_root: &Path,
    record: &SubmissionRecord,
    pre_write_jobs_mtime: Option<(u64, u32)>,
) {
    let index_path = metadata_root.join(LATEST_INDEX_FILE_NAME);
    let Some(key) = latest_index_key(record.kind, &record.compose_file) else {
        let _ = fs::remove_file(&index_path);
        return;
    };
    let jobs_dir = metadata_root.join(tracked_paths::JOBS_DIR_NAME);
    let Some((post_secs, post_nanos)) = path_mtime_stamp(&jobs_dir) else {
        let _ = fs::remove_file(&index_path);
        return;
    };
    if let (Some(pre_mtime), Some(mut index)) =
        (pre_write_jobs_mtime, read_latest_index(metadata_root))
        && index.complete
        && (index.jobs_dir_mtime_secs, index.jobs_dir_mtime_nanos) == pre_mtime
    {
        let replace = match index.entries.get(&key) {
            Some(existing_id) => match record_by_id(metadata_root, existing_id) {
                Ok(Some(existing)) => {
                    compare_submission_records(record, &existing) != Ordering::Less
                }
                _ => true,
            },
            None => true,
        };
        if replace {
            index.entries.insert(key, record.job_id.clone());
        }
        index.jobs_dir_mtime_secs = post_secs;
        index.jobs_dir_mtime_nanos = post_nanos;
        if write_json(&index_path, &index).is_err() {
            let _ = fs::remove_file(&index_path);
        }
        return;
    }

    // Index was absent, incomplete, or modified out-of-band before this write:
    // rebuild completely across all submission kinds (`Main`, `Run`, `Notebook`)
    // so kind-agnostic lookups never miss pre-existing records of another kind.
    match scan_job_records_with_paths(metadata_root, ScanMode::Inventory) {
        Ok(scan) => {
            warn_about_unreadable_records(&scan.unreadable);
            let records: Vec<SubmissionRecord> =
                scan.records.into_iter().map(|(_, rec)| rec).collect();
            rebuild_complete_latest_index_locked(metadata_root, &records);
        }
        Err(_) => {
            let _ = fs::remove_file(&index_path);
        }
    }
}

pub(super) fn rebuild_complete_latest_index_locked(
    metadata_root: &Path,
    records: &[SubmissionRecord],
) {
    let jobs_dir = metadata_root.join(tracked_paths::JOBS_DIR_NAME);
    let index_path = metadata_root.join(LATEST_INDEX_FILE_NAME);
    let Some((secs, nanos)) = path_mtime_stamp(&jobs_dir) else {
        let _ = fs::remove_file(&index_path);
        return;
    };
    let mut newest_by_key: BTreeMap<String, &SubmissionRecord> = BTreeMap::new();
    for record in records {
        let Some(key) = latest_index_key(record.kind, &record.compose_file) else {
            continue;
        };
        newest_by_key
            .entry(key)
            .and_modify(|current| {
                if compare_submission_records(record, current) == Ordering::Greater {
                    *current = record;
                }
            })
            .or_insert(record);
    }
    let entries: BTreeMap<String, String> = newest_by_key
        .into_iter()
        .map(|(key, record)| (key, record.job_id.clone()))
        .collect();
    if entries.is_empty() {
        let _ = fs::remove_file(&index_path);
        return;
    }
    let index = LatestByFileIndex {
        schema_version: LATEST_INDEX_SCHEMA_VERSION,
        jobs_dir_mtime_secs: secs,
        jobs_dir_mtime_nanos: nanos,
        complete: true,
        entries,
    };
    if write_json(&index_path, &index).is_err() {
        let _ = fs::remove_file(&index_path);
    }
}

/// Returns the per-kind latest pointer file under `metadata_root`.
pub(super) fn latest_pointer_path_in_metadata_root(
    metadata_root: &Path,
    kind: SubmissionKind,
) -> PathBuf {
    match kind {
        SubmissionKind::Main => metadata_root.join(tracked_paths::LATEST_RECORD_FILE_NAME),
        SubmissionKind::Run => metadata_root.join(tracked_paths::RUN_LATEST_RECORD_FILE_NAME),
        SubmissionKind::Notebook => {
            metadata_root.join(tracked_paths::NOTEBOOK_LATEST_RECORD_FILE_NAME)
        }
    }
}

/// Returns the per-kind latest pointer file for a compose file.
pub(super) fn latest_pointer_path_for_kind(compose_file: &Path, kind: SubmissionKind) -> PathBuf {
    match kind {
        SubmissionKind::Main => latest_record_path_for(compose_file),
        SubmissionKind::Run => latest_run_record_path_for(compose_file),
        SubmissionKind::Notebook => latest_notebook_record_path_for(compose_file),
    }
}

pub(in crate::job) fn read_latest_pointer_job_id(
    metadata_root: &Path,
    kind: SubmissionKind,
) -> Result<Option<String>> {
    let latest_path = latest_pointer_path_in_metadata_root(metadata_root, kind);
    if !path_is_regular_file(&latest_path)? {
        return Ok(None);
    }
    let record = validate_submission_record_for_metadata_root(
        read_json(&latest_path)?,
        &latest_path,
        metadata_root,
        false,
    )?;
    if record.kind != kind {
        return Ok(None);
    }
    Ok(Some(record.job_id))
}

pub(super) fn fast_latest_record_for_primary(
    metadata_root: &Path,
    compose_file: &Path,
    kind: Option<SubmissionKind>,
) -> Option<SubmissionRecord> {
    let jobs_dir = metadata_root.join(tracked_paths::JOBS_DIR_NAME);

    // Fast path 1: per-file index written alongside `latest*.json`, valid when
    // complete and `jobs/` has not been modified out-of-band.
    let index_path = metadata_root.join(LATEST_INDEX_FILE_NAME);
    if fs::symlink_metadata(&index_path).is_ok()
        && let Ok(_index_lock) = lock_latest_index(metadata_root)
    {
        let jobs_mtime = path_mtime_stamp(&jobs_dir)?;
        if let Some(index) = read_latest_index(metadata_root)
            && index.complete
            && (index.jobs_dir_mtime_secs, index.jobs_dir_mtime_nanos) == jobs_mtime
        {
            let kinds: &[SubmissionKind] = match kind {
                Some(SubmissionKind::Main) => &[SubmissionKind::Main],
                Some(SubmissionKind::Run) => &[SubmissionKind::Run],
                Some(SubmissionKind::Notebook) => &[SubmissionKind::Notebook],
                None => &[
                    SubmissionKind::Main,
                    SubmissionKind::Run,
                    SubmissionKind::Notebook,
                ],
            };
            let mut candidates = Vec::new();
            let mut all_valid = true;
            for &candidate_kind in kinds {
                let Some(key) = latest_index_key(candidate_kind, compose_file) else {
                    all_valid = false;
                    break;
                };
                let Some(job_id) = index.entries.get(&key) else {
                    continue;
                };
                match record_by_id(metadata_root, job_id) {
                    Ok(Some(record))
                        if same_primary_file(&record.compose_file, compose_file)
                            && record.kind == candidate_kind =>
                    {
                        candidates.push(record);
                    }
                    _ => {
                        all_valid = false;
                        break;
                    }
                }
            }
            if all_valid && !candidates.is_empty() {
                return candidates.into_iter().max_by(compare_submission_records);
            }
        }
    }

    // Fast path 2: for pre-existing `.hpc-compose/` directories without an
    // index, verify the directory-wide `latest*.json` pointer against its
    // canonical `jobs/<id>.json` record when the pointer is at least as fresh
    // as `jobs/`.
    let jobs_mtime = path_mtime_stamp(&jobs_dir)?;
    if let Some(target_kind) = kind {
        let latest_path = latest_pointer_path_in_metadata_root(metadata_root, target_kind);
        let latest_mtime = path_mtime_stamp(&latest_path)?;
        if latest_mtime >= jobs_mtime
            && let Ok(Some(job_id)) = read_latest_pointer_job_id(metadata_root, target_kind)
            && let Ok(Some(record)) = record_by_id(metadata_root, &job_id)
            && same_primary_file(&record.compose_file, compose_file)
            && record.kind == target_kind
        {
            return Some(record);
        }
    }
    None
}

pub(super) fn latest_record_for_primary(
    compose_file: &Path,
    kind: Option<SubmissionKind>,
) -> Result<Option<SubmissionRecord>> {
    let metadata_root = metadata_root_for(compose_file);
    if let Some(record) = fast_latest_record_for_primary(&metadata_root, compose_file, kind) {
        return Ok(Some(record));
    }
    let latest = scan_job_records(compose_file)?
        .into_iter()
        .filter(|record| same_primary_file(&record.compose_file, compose_file))
        .filter(|record| kind.is_none_or(|kind| record.kind == kind))
        .max_by(compare_submission_records);
    if latest.is_none() {
        // Preserve the malformed-pointer diagnostic when no canonical record
        // can recover the lookup. Never resurrect a removed job from a pointer.
        read_latest_pointer_job_id(&metadata_root, kind.unwrap_or_default())?;
    }
    Ok(latest)
}

pub(in crate::job) fn repair_latest_records(compose_file: &Path) -> Result<()> {
    if !managed_record_directories_exist(compose_file)? {
        return Ok(());
    }
    repair_latest_record_for_kind(compose_file, SubmissionKind::Main)?;
    repair_latest_record_for_kind(compose_file, SubmissionKind::Run)?;
    repair_latest_record_for_kind(compose_file, SubmissionKind::Notebook)
}

fn repair_latest_record_for_kind(compose_file: &Path, kind: SubmissionKind) -> Result<()> {
    let latest_path = latest_pointer_path_for_kind(compose_file, kind);
    let _latest_lock = lock_latest_pointer(&latest_path)?;
    let _index_lock = lock_latest_index(&metadata_root_for(compose_file))?;
    repair_latest_record_for_kind_locked(compose_file, kind, &latest_path)
}

pub(super) fn repair_latest_record_for_kind_locked(
    compose_file: &Path,
    kind: SubmissionKind,
    latest_path: &Path,
) -> Result<()> {
    // The scan belongs inside the stable pointer transaction. Otherwise a
    // concurrent submission can publish a newer record after the scan and be
    // overwritten by a repair based on stale input.
    let metadata_root = metadata_root_for(compose_file);
    let records = scan_job_records(compose_file)?;
    rebuild_complete_latest_index_locked(&metadata_root, &records);
    if let Some(latest) = records
        .iter()
        .filter(|record| record.kind == kind)
        .max_by(|left, right| compare_submission_records(left, right))
    {
        write_json(latest_path, latest)
    } else if latest_path.exists() {
        fs::remove_file(latest_path).context(format!("failed to remove {}", latest_path.display()))
    } else {
        Ok(())
    }
}
