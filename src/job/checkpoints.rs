//! Local attempt-history layout audit used by `status --verify`.
//!
//! Reads per-attempt `state.json` files under `.hpc-compose/<job>/attempts/<n>/`
//! (written when `x-slurm.resume` is configured and the job is requeued) or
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
