//! Local attempt-history layout audit used by `status --verify`.
//!
//! Reads per-attempt `state.json` files under `.hpc-compose/<job>/attempts/<n>/`
//! (written when `slurm.resume` is configured and the job is requeued) or
//! falls back to the single latest `state.json` when no attempt directories
//! exist. Never contacts the scheduler or reads remote cluster state: missing
//! or unreadable files are surfaced as typed non-fatal audit issues.

use std::fs;
use std::path::Path;

use crate::tracked_paths;

use super::metadata_io::read_json;
use super::model::SubmissionRecord;
use super::record::{
    is_regular_file_within_boundary, path_within_boundary, runtime_job_root_for_record,
};
use super::runtime_state::{RuntimeStateRead, ServiceRuntimeStateFile};

/// Typed non-fatal issue encountered while auditing local attempt state files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum AttemptHistoryIssue {
    /// Non-resume single-state fallback file was missing or unreadable.
    /// Expected before a queued job begins running.
    MissingFallbackState(String),
    /// Any other structural or parse degradation in attempt state files.
    Degraded(String),
}

impl AttemptHistoryIssue {
    pub(super) fn message(&self) -> &str {
        match self {
            Self::MissingFallbackState(message) | Self::Degraded(message) => message,
        }
    }

    pub(super) fn is_missing_fallback_state(&self) -> bool {
        matches!(self, Self::MissingFallbackState(_))
    }
}

/// Summary of local attempt-directory consistency for one tracked job.
#[derive(Debug, Clone, Default)]
pub(super) struct AttemptHistoryAudit {
    pub(super) entry_count: usize,
    pub(super) issues: Vec<AttemptHistoryIssue>,
}

/// Reads numeric attempt subdirectories of `attempts_dir`, sorted ascending,
/// ignoring non-numeric entries (and recording them in `issues`).
fn list_attempt_numbers(attempts_dir: &Path, issues: &mut Vec<AttemptHistoryIssue>) -> Vec<u32> {
    let entries = match fs::read_dir(attempts_dir) {
        Ok(entries) => entries,
        Err(err) => {
            issues.push(AttemptHistoryIssue::Degraded(format!(
                "could not read attempts directory {}: {err}",
                attempts_dir.display()
            )));
            return Vec::new();
        }
    };
    let mut numbers = Vec::new();
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                issues.push(AttemptHistoryIssue::Degraded(format!(
                    "could not read an entry in {}: {error}",
                    attempts_dir.display()
                )));
                continue;
            }
        };
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(err) => {
                issues.push(AttemptHistoryIssue::Degraded(format!(
                    "could not stat {}: {err}",
                    entry.path().display()
                )));
                continue;
            }
        };
        if !file_type.is_dir() {
            if file_type.is_symlink() && entry.file_name().to_string_lossy().parse::<u32>().is_ok()
            {
                issues.push(AttemptHistoryIssue::Degraded(format!(
                    "ignoring symlinked attempt directory {}",
                    entry.path().display()
                )));
            }
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        match name.parse::<u32>() {
            Ok(number) => numbers.push(number),
            Err(_) => issues.push(AttemptHistoryIssue::Degraded(format!(
                "ignoring non-numeric attempt directory {}",
                entry.path().display()
            ))),
        }
    }
    numbers.sort_unstable();
    numbers
}

/// Audits the local attempt/requeue layout for `record`.
///
/// Never contacts the scheduler or reads remote state. Missing or unreadable
/// state files are recorded in [`AttemptHistoryAudit::issues`].
#[cfg(test)]
pub(super) fn audit_attempt_history(record: &SubmissionRecord) -> AttemptHistoryAudit {
    audit_attempt_history_bounded(record, &RuntimeStateRead::load(record, None), None)
}

pub(super) fn audit_attempt_history_bounded(
    record: &SubmissionRecord,
    latest: &RuntimeStateRead,
    boundary: Option<&Path>,
) -> AttemptHistoryAudit {
    let job_root = runtime_job_root_for_record(record);
    let attempts_dir = tracked_paths::attempts_dir(&job_root);
    let mut issues = Vec::new();
    let mut entry_count = 0usize;
    let mut latest_state_attempt: Option<u32> = None;
    let mut max_dir_index: Option<u32> = None;

    if attempts_dir.symlink_metadata().is_ok() && !path_within_boundary(&attempts_dir, boundary) {
        issues.push(AttemptHistoryIssue::Degraded(format!(
            "attempts directory is unavailable within the archive: {}",
            attempts_dir.display()
        )));
    } else if attempts_dir.is_dir() {
        let numbers = list_attempt_numbers(&attempts_dir, &mut issues);
        max_dir_index = numbers.last().copied();
        // Flag a gap in 0-based indices (e.g. attempt 0 reaped by GC while a
        // higher index survives) so truncated attempt histories are surfaced.
        if let Some(max) = max_dir_index {
            let expected = max as usize + 1;
            if numbers.len() < expected {
                issues.push(AttemptHistoryIssue::Degraded(format!(
                    "truncated attempt history: found {} of {} expected 0-based attempt directories",
                    numbers.len(),
                    expected
                )));
            }
        }
        for number in numbers {
            let attempt_root = tracked_paths::attempt_root(&job_root, number);
            let state_path = tracked_paths::attempt_state_path(&attempt_root);
            let attempt = if state_path == latest.path()
                || state_path
                    .canonicalize()
                    .is_ok_and(|path| path == latest.path())
            {
                latest.state().map(|state| state.attempt)
            } else if is_regular_file_within_boundary(&state_path, boundary) {
                read_json::<ServiceRuntimeStateFile>(&state_path)
                    .ok()
                    .map(|state| state.attempt)
            } else {
                None
            };
            match attempt {
                Some(attempt) => {
                    latest_state_attempt = attempt.or(latest_state_attempt);
                    entry_count += 1;
                }
                None => issues.push(AttemptHistoryIssue::Degraded(format!(
                    "could not read attempt state at {}",
                    state_path.display()
                ))),
            }
        }
    } else {
        // Single-state fallback: a non-resume job writes one state.json at the
        // job root with no attempt subdirectories.
        match latest.state() {
            Some(state) => {
                latest_state_attempt = state.attempt;
                entry_count = 1;
            }
            None => issues.push(AttemptHistoryIssue::MissingFallbackState(format!(
                "could not read state at {}",
                latest.path().display()
            ))),
        }
    }

    // Cross-check the highest 0-based directory index against the latest state's
    // own `attempt` field to detect an in-flight or inconsistent attempt.
    if let (Some(dir_index), Some(state_attempt)) = (max_dir_index, latest_state_attempt)
        && dir_index != state_attempt
    {
        issues.push(AttemptHistoryIssue::Degraded(format!(
            "attempt index disagreement: highest directory index {dir_index} vs latest state attempt {state_attempt}"
        )));
    }

    AttemptHistoryAudit {
        entry_count,
        issues,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use super::super::model::{
        SUBMISSION_SCHEMA_VERSION, SubmissionBackend, SubmissionKind, SubmissionRecord,
    };
    use super::*;

    fn test_record(root: &Path, job_id: &str) -> SubmissionRecord {
        let compose_file = root.join("compose.yaml");
        SubmissionRecord {
            schema_version: SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: job_id.to_string(),
            submitted_at: 1_700_000_000,
            compose_file,
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("job.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: None,
            batch_log: root.join(format!(".hpc-compose/logs/hpc-compose-{job_id}.out")),
            batch_log_managed: true,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        }
    }

    fn write_attempt_state(attempt_dir: &Path, attempt: u32) {
        fs::create_dir_all(attempt_dir).expect("create attempt dir");
        fs::write(
            tracked_paths::attempt_state_path(attempt_dir),
            format!(r#"{{"attempt":{attempt},"job_status":"COMPLETED","services":[]}}"#),
        )
        .expect("write state.json");
    }

    #[test]
    fn list_attempt_numbers_handles_missing_dir_files_non_numeric_and_symlinks() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let missing = tmp.path().join("does-not-exist");
        let mut missing_issues = Vec::new();
        assert!(list_attempt_numbers(&missing, &mut missing_issues).is_empty());
        assert_eq!(missing_issues.len(), 1);
        assert!(!missing_issues[0].is_missing_fallback_state());
        assert!(
            missing_issues[0]
                .message()
                .contains("could not read attempts directory")
        );

        let attempts_dir = tmp.path().join("attempts");
        fs::create_dir_all(attempts_dir.join("2")).expect("dir 2");
        fs::create_dir_all(attempts_dir.join("0")).expect("dir 0");
        fs::create_dir_all(attempts_dir.join("notes")).expect("non-numeric dir");
        fs::write(attempts_dir.join("1"), "regular file named like number").expect("regular file");
        fs::write(attempts_dir.join("readme.txt"), "regular file").expect("readme");

        #[cfg(unix)]
        {
            let target = tmp.path().join("external");
            fs::create_dir_all(&target).expect("external target");
            std::os::unix::fs::symlink(&target, attempts_dir.join("3")).expect("numeric symlink");
            std::os::unix::fs::symlink(&target, attempts_dir.join("latest"))
                .expect("non-numeric symlink");
        }

        let mut issues = Vec::new();
        let numbers = list_attempt_numbers(&attempts_dir, &mut issues);
        assert_eq!(numbers, vec![0, 2]);
        assert!(
            issues.iter().any(|i| i
                .message()
                .contains("ignoring non-numeric attempt directory")),
            "expected non-numeric directory warning: {issues:?}"
        );
        #[cfg(unix)]
        assert!(
            issues
                .iter()
                .any(|i| i.message().contains("ignoring symlinked attempt directory")),
            "expected numeric symlink warning: {issues:?}"
        );
    }

    #[test]
    fn audit_attempt_history_bounded_detects_missing_zero_gap_unreadable_and_disagreement() {
        // Case 1: missing attempt 0 (only attempt 1 present) + unreadable state in attempt 1
        let tmp = tempfile::tempdir().expect("tmpdir");
        let record = test_record(tmp.path(), "501");
        let job_root = runtime_job_root_for_record(&record);
        let attempts_dir = tracked_paths::attempts_dir(&job_root);
        fs::create_dir_all(attempts_dir.join("1")).expect("attempt 1 dir");
        fs::write(attempts_dir.join("1/state.json"), "{corrupt").expect("corrupt state");

        let audit = audit_attempt_history(&record);
        assert_eq!(audit.entry_count, 0);
        assert!(
            audit.issues.iter().any(|i| i
                .message()
                .contains("truncated attempt history: found 1 of 2")),
            "expected missing-0 truncation issue: {:?}",
            audit.issues
        );
        assert!(
            audit
                .issues
                .iter()
                .any(|i| i.message().contains("could not read attempt state at")),
            "expected unreadable state issue: {:?}",
            audit.issues
        );

        // Case 2: gap (0 and 2 present, 1 missing) + attempt index disagreement (state says 0)
        let tmp2 = tempfile::tempdir().expect("tmpdir2");
        let record2 = test_record(tmp2.path(), "502");
        let job_root2 = runtime_job_root_for_record(&record2);
        let attempts_dir2 = tracked_paths::attempts_dir(&job_root2);
        write_attempt_state(&attempts_dir2.join("0"), 0);
        write_attempt_state(&attempts_dir2.join("2"), 0);

        let audit2 = audit_attempt_history(&record2);
        assert_eq!(audit2.entry_count, 2);
        assert!(
            audit2.issues.iter().any(|i| i
                .message()
                .contains("truncated attempt history: found 2 of 3")),
            "expected gap truncation issue: {:?}",
            audit2.issues
        );
        assert!(
            audit2.issues.iter().any(|i| i.message().contains(
                "attempt index disagreement: highest directory index 2 vs latest state attempt 0"
            )),
            "expected index disagreement issue: {:?}",
            audit2.issues
        );

        // Case 3: single-state fallback missing vs readable
        let tmp3 = tempfile::tempdir().expect("tmpdir3");
        let record3 = test_record(tmp3.path(), "503");
        let missing_audit = audit_attempt_history(&record3);
        assert_eq!(missing_audit.entry_count, 0);
        assert_eq!(missing_audit.issues.len(), 1);
        assert!(missing_audit.issues[0].is_missing_fallback_state());
        assert!(
            missing_audit.issues[0]
                .message()
                .contains("could not read state at")
        );

        let job_root3 = runtime_job_root_for_record(&record3);
        fs::create_dir_all(&job_root3).expect("job root");
        fs::write(
            job_root3.join(tracked_paths::STATE_FILE_NAME),
            r#"{"job_status":"RUNNING","services":[]}"#,
        )
        .expect("single state");
        let ok_audit = audit_attempt_history(&record3);
        assert_eq!(ok_audit.entry_count, 1);
        assert!(ok_audit.issues.is_empty(), "{:?}", ok_audit.issues);
    }

    #[cfg(unix)]
    #[test]
    fn audit_attempt_history_bounded_flags_attempts_symlink_escaping_archive_boundary() {
        let archive = tempfile::tempdir().expect("archive");
        let outside = tempfile::tempdir().expect("outside");
        let record = test_record(archive.path(), "504");
        let job_root = runtime_job_root_for_record(&record);
        fs::create_dir_all(&job_root).expect("job root");
        let attempts_dir = tracked_paths::attempts_dir(&job_root);
        std::os::unix::fs::symlink(outside.path(), &attempts_dir).expect("escaping symlink");

        let latest = RuntimeStateRead::load(&record, Some(archive.path()));
        let audit = audit_attempt_history_bounded(&record, &latest, Some(archive.path()));
        assert_eq!(audit.entry_count, 0);
        assert!(
            audit.issues.iter().any(|i| i
                .message()
                .contains("attempts directory is unavailable within the archive")),
            "expected boundary escape issue: {:?}",
            audit.issues
        );
    }
}
