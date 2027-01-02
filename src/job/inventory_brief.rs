//! Immutable terminal `brief.json` cache, local-terminal shortcuts, wall-time
//! calculation, and compact event-chain formatting for `jobs list --with-status`.

use std::fs;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::attention::{AttentionSummary, FreshnessSummary};
use super::config_snapshot::TypedConfigSnapshot;
use super::events::JobEvent;
use super::model::{JobState, SchedulerSource, SubmissionBackend, SubmissionRecord};
use super::record::{
    InventoryFailureBrief, InventoryServiceBrief, InventoryTelemetryBrief, JobInventoryEntry,
};
use super::runtime_state::ServiceRuntimeStateFile;
use super::scheduler::runtime_state_is_terminal;
use super::status::StatusSnapshot;

/// Immutable cached `--with-status` brief written once a job reaches a
/// confirmed terminal state (`.hpc-compose/<job_id>/brief.json`), letting later
/// `jobs list --with-status` polls skip `squeue`/`sacct` and snapshot re-parses
/// for finished jobs.
pub(crate) const BRIEF_CACHE_FILE_NAME: &str = "brief.json";
pub(crate) const BRIEF_CACHE_SCHEMA_VERSION: u32 = 1;
const MAX_BRIEF_CACHE_BYTES: u64 = 512 * 1024;

/// Serialized terminal summary stored in `<job_root>/brief.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct CachedInventoryBrief {
    pub(crate) schema_version: u32,
    pub(crate) job_id: String,
    pub(crate) scheduler_state: String,
    pub(crate) scheduler_terminal: bool,
    pub(crate) attention: AttentionSummary,
    pub(crate) freshness: FreshnessSummary,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) active_phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) wall_elapsed_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) wall_limit_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) services: Vec<InventoryServiceBrief>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) telemetry: Option<InventoryTelemetryBrief>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) failure: Option<InventoryFailureBrief>,
}

/// Returns whether `record`'s snapshot explicitly enables `slurm.requeue`.
#[must_use]
pub(crate) fn snapshot_enables_requeue(record: &SubmissionRecord) -> bool {
    record.config_snapshot_yaml.as_deref().is_some_and(|raw| {
        TypedConfigSnapshot::from_yaml_str(raw)
            .ok()
            .is_some_and(|snap| snap.requeue_enabled())
    })
}

/// Returns `true` when a Slurm record can legitimately re-enter the queue
/// (resume, array, or requeue), so local terminal caches must never bypass the
/// live scheduler.
#[must_use]
pub(crate) fn record_may_reenter_scheduler(record: &SubmissionRecord) -> bool {
    record.backend == SubmissionBackend::Slurm
        && (record.resume_dir.is_some()
            || record.slurm_array.is_some()
            || snapshot_enables_requeue(record))
}

/// Returns `true` when a scheduler state (`CANCELLED`, `PREEMPTED`) may precede
/// a scheduler requeue.
#[must_use]
pub(crate) fn scheduler_state_may_requeue(state: &str) -> bool {
    matches!(
        JobState::parse(state),
        JobState::Cancelled | JobState::Preempted
    )
}

fn load_record_from_entry(entry: &JobInventoryEntry) -> Option<SubmissionRecord> {
    let raw = fs::read_to_string(&entry.record_path).ok()?;
    serde_json::from_str(&raw).ok()
}

/// Path to `<job_root>/brief.json` for an inventory entry.
#[must_use]
pub(crate) fn brief_cache_path(entry: &JobInventoryEntry) -> PathBuf {
    entry.runtime_job_root.join(BRIEF_CACHE_FILE_NAME)
}

/// Loads a fresh, validated cached terminal brief for `entry` if present.
#[must_use]
pub(crate) fn try_load_cached_terminal_brief(
    entry: &JobInventoryEntry,
) -> Option<CachedInventoryBrief> {
    if !entry.runtime_job_root_present {
        return None;
    }
    if load_record_from_entry(entry).is_some_and(|rec| record_may_reenter_scheduler(&rec)) {
        return None;
    }
    let path = brief_cache_path(entry);
    let meta = fs::symlink_metadata(&path).ok()?;
    if !meta.file_type().is_file() || meta.len() > MAX_BRIEF_CACHE_BYTES {
        return None;
    }
    let brief_mtime = meta.modified().ok()?;
    // Invalidate if the canonical record or local runtime state was updated
    // after the brief was cached.
    for dependency in [
        entry.record_path.as_path(),
        entry
            .runtime_job_root
            .join(crate::tracked_paths::STATE_FILE_NAME)
            .as_path(),
    ] {
        if let Ok(dep_meta) = fs::metadata(dependency)
            && let Ok(dep_mtime) = dep_meta.modified()
            && dep_mtime > brief_mtime
        {
            return None;
        }
    }
    let raw = fs::read_to_string(&path).ok()?;
    let brief: CachedInventoryBrief = serde_json::from_str(&raw).ok()?;
    if brief.schema_version != BRIEF_CACHE_SCHEMA_VERSION
        || brief.job_id != entry.job_id
        || !brief.scheduler_terminal
        || scheduler_state_may_requeue(&brief.scheduler_state)
    {
        return None;
    }
    Some(brief)
}

/// Copies a cached terminal brief onto `entry`.
pub(crate) fn apply_cached_brief(entry: &mut JobInventoryEntry, brief: CachedInventoryBrief) {
    entry.scheduler_state = Some(brief.scheduler_state);
    entry.scheduler_terminal = Some(brief.scheduler_terminal);
    entry.attention = Some(brief.attention);
    entry.freshness = Some(brief.freshness);
    entry.display_name = brief.display_name;
    entry.active_phase = brief.active_phase;
    entry.wall_elapsed_seconds = brief.wall_elapsed_seconds;
    entry.wall_limit_seconds = brief.wall_limit_seconds;
    entry.services = brief.services;
    entry.telemetry = brief.telemetry;
    entry.failure = brief.failure;
}

/// Persists `brief.json` atomically once `entry` has a confirmed non-requeueable
/// terminal state.
pub(crate) fn try_write_cached_terminal_brief(
    entry: &JobInventoryEntry,
    record: &SubmissionRecord,
    source: SchedulerSource,
) {
    if entry.scheduler_terminal != Some(true)
        || !entry.runtime_job_root_present
        || record_may_reenter_scheduler(record)
    {
        return;
    }
    // Only freeze a Slurm job's brief once the scheduler (squeue/sacct) has
    // confirmed the terminal state; local jobs confirm directly via state.json.
    if record.backend == SubmissionBackend::Slurm && source == SchedulerSource::LocalOnly {
        return;
    }
    let (Some(scheduler_state), Some(attention), Some(freshness)) = (
        entry.scheduler_state.clone(),
        entry.attention.clone(),
        entry.freshness.clone(),
    ) else {
        return;
    };
    if scheduler_state_may_requeue(&scheduler_state) {
        return;
    }
    if !entry.runtime_job_root.is_dir() {
        return;
    }
    let brief = CachedInventoryBrief {
        schema_version: BRIEF_CACHE_SCHEMA_VERSION,
        job_id: entry.job_id.clone(),
        scheduler_state,
        scheduler_terminal: true,
        attention,
        freshness,
        display_name: entry.display_name.clone(),
        active_phase: entry.active_phase.clone(),
        wall_elapsed_seconds: entry.wall_elapsed_seconds,
        wall_limit_seconds: entry.wall_limit_seconds,
        services: entry.services.clone(),
        telemetry: entry.telemetry.clone(),
        failure: entry.failure.clone(),
    };
    if let Ok(bytes) = serde_json::to_vec(&brief) {
        let _ = crate::secure_io::write_atomic(brief_cache_path(entry), &bytes, false);
    }
}

/// Returns `true` when `entry` is locally known to be in a non-requeueable
/// terminal state without querying Slurm.
#[must_use]
pub(crate) fn entry_is_locally_known_terminal(entry: &JobInventoryEntry) -> bool {
    if load_record_from_entry(entry).is_some_and(|rec| record_may_reenter_scheduler(&rec)) {
        return false;
    }
    if try_load_cached_terminal_brief(entry).is_some() {
        return true;
    }
    if !entry.runtime_job_root_present {
        return false;
    }
    let state_path = entry
        .runtime_job_root
        .join(crate::tracked_paths::STATE_FILE_NAME);
    let Ok(raw) = fs::read_to_string(&state_path) else {
        return false;
    };
    serde_json::from_str::<ServiceRuntimeStateFile>(&raw)
        .ok()
        .is_some_and(|state| {
            !state
                .job_status
                .as_deref()
                .is_some_and(scheduler_state_may_requeue)
                && runtime_state_is_terminal(&state)
        })
}

/// Returns `true` when `entry` is terminal after status enrichment.
#[must_use]
pub(crate) fn entry_is_terminal_after_enrichment(entry: &JobInventoryEntry) -> bool {
    if entry.scheduler_terminal == Some(true) {
        return true;
    }
    entry
        .scheduler_state
        .as_deref()
        .is_some_and(|state| JobState::parse(state).is_terminal())
}

/// Seconds the job has been (or was) running. Returns `None` while the job is
/// queued or when no start timestamp is known.
#[must_use]
pub(crate) fn wall_elapsed_seconds(
    snapshot: &StatusSnapshot,
    runtime: Option<&ServiceRuntimeStateFile>,
    now: u64,
) -> Option<u64> {
    if JobState::parse(&snapshot.scheduler.state).is_queued() {
        return None;
    }
    let started = snapshot.job_started_at_unix.or_else(|| {
        snapshot
            .services
            .iter()
            .filter_map(|row| row.started_at)
            .min()
    })?;
    let end = if snapshot.scheduler.terminal {
        runtime
            .and_then(|state| state.job_finished_at)
            .or_else(|| {
                snapshot
                    .services
                    .iter()
                    .filter_map(|row| row.finished_at)
                    .max()
            })?
    } else {
        now
    };
    Some(end.saturating_sub(started))
}

/// Formats one compact event-chain link such as
/// `+6m 12s service.exited api exit=137 on node02`.
#[must_use]
pub(crate) fn format_event_link(event: &JobEvent, job_started_at: Option<u64>) -> String {
    let mut parts = Vec::new();
    if let Some(start) = job_started_at {
        parts.push(format!(
            "+{}",
            crate::time_util::format_duration_human(event.ts_unix.saturating_sub(start))
        ));
    }
    parts.push(event.kind.clone());
    parts.extend(event.service.clone());
    parts.extend(event.phase.clone());
    parts.extend(event.exit_code.map(|code| format!("exit={code}")));
    parts.extend(event.signal.clone());
    parts.extend(
        event
            .stop_reason
            .as_ref()
            .map(|reason| format!("reason={reason}")),
    );
    parts.extend(event.node.as_ref().map(|node| format!("on {node}")));
    parts.join(" ")
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::job::attention::{AttentionLevel, FreshnessLevel};
    use crate::job::model::{SUBMISSION_SCHEMA_VERSION, SubmissionKind};

    fn sample_record(root: &Path, job_id: &str) -> SubmissionRecord {
        SubmissionRecord {
            schema_version: SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: job_id.to_string(),
            submitted_at: 100,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("hpc-compose.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: Some(root.join(".hpc-compose")),
            batch_log: root.join("batch.log"),
            batch_log_managed: true,
            service_logs: std::collections::BTreeMap::new(),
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

    fn sample_entry(root: &Path, job_id: &str) -> JobInventoryEntry {
        let runtime_job_root = root.join(".hpc-compose").join(job_id);
        let record_path = root
            .join(".hpc-compose/jobs")
            .join(format!("{job_id}.json"));
        JobInventoryEntry {
            compose_file: root.join("compose.yaml"),
            compose_metadata_root: root.join(".hpc-compose"),
            job_id: job_id.to_string(),
            kind: SubmissionKind::Main,
            is_latest: true,
            submitted_at: 100,
            age_seconds: 10,
            submit_dir: root.to_path_buf(),
            record_path,
            runtime_job_root: runtime_job_root.clone(),
            runtime_job_root_present: true,
            legacy_runtime_job_root: runtime_job_root,
            legacy_runtime_job_root_present: false,
            runtime_cache_dir: root.join("cache"),
            runtime_cache_dir_present: false,
            batch_log: root.join("batch.log"),
            batch_log_managed: true,
            disk_usage_bytes: None,
            archived_script_path: None,
            lineage: None,
            scheduler_state: Some("COMPLETED".to_string()),
            scheduler_terminal: Some(true),
            attention: Some(AttentionSummary {
                level: AttentionLevel::Ok,
                headline: "ok".to_string(),
                reasons: Vec::new(),
                first_failure: None,
            }),
            freshness: Some(FreshnessSummary {
                state: FreshnessLevel::Live,
                observed_at_unix: 110,
                state_age_seconds: Some(0),
                cursor: None,
            }),
            display_name: Some("demo".to_string()),
            active_phase: None,
            wall_elapsed_seconds: Some(42),
            wall_limit_seconds: Some(3600),
            services: Vec::new(),
            telemetry: None,
            failure: None,
        }
    }

    #[test]
    fn brief_cache_roundtrip_and_requeue_guards_behave_correctly() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let mut record = sample_record(tmp.path(), "7001");
        let mut entry = sample_entry(tmp.path(), "7001");
        fs::create_dir_all(&entry.runtime_job_root).expect("mkdir job root");
        fs::create_dir_all(entry.record_path.parent().expect("jobs dir")).expect("mkdir jobs");
        fs::write(
            &entry.record_path,
            serde_json::to_vec(&record).expect("json"),
        )
        .expect("record");

        // LocalOnly Slurm does not write brief.json; Sacct confirms and writes.
        try_write_cached_terminal_brief(&entry, &record, SchedulerSource::LocalOnly);
        assert!(!brief_cache_path(&entry).exists());
        try_write_cached_terminal_brief(&entry, &record, SchedulerSource::Sacct);
        assert!(brief_cache_path(&entry).is_file());

        let loaded = try_load_cached_terminal_brief(&entry).expect("cached brief");
        assert_eq!(loaded.job_id, "7001");
        assert_eq!(loaded.wall_elapsed_seconds, Some(42));
        assert!(entry_is_locally_known_terminal(&entry));
        assert!(entry_is_terminal_after_enrichment(&entry));

        let mut target = sample_entry(tmp.path(), "7001");
        target.scheduler_state = None;
        target.scheduler_terminal = None;
        apply_cached_brief(&mut target, loaded);
        assert_eq!(target.scheduler_state.as_deref(), Some("COMPLETED"));

        // Requeueable records never hit local terminal shortcuts.
        record.config_snapshot_yaml = Some("slurm:\n  requeue: true\n".to_string());
        assert!(snapshot_enables_requeue(&record));
        assert!(record_may_reenter_scheduler(&record));
        assert!(scheduler_state_may_requeue("PREEMPTED"));
        assert!(!scheduler_state_may_requeue("COMPLETED"));
        fs::write(
            &entry.record_path,
            serde_json::to_vec(&record).expect("json"),
        )
        .expect("record");
        assert!(try_load_cached_terminal_brief(&entry).is_none());
        assert!(!entry_is_locally_known_terminal(&entry));
        entry.scheduler_terminal = None;
        entry.scheduler_state = Some("FAILED".to_string());
        assert!(entry_is_terminal_after_enrichment(&entry));
    }

    #[test]
    fn format_event_link_includes_offset_and_optional_fields() {
        let ev = JobEvent {
            seq: 1,
            ts_unix: 1_700_000_090,
            attempt: 0,
            kind: "service.exited".to_string(),
            service: Some("worker".to_string()),
            log_offset: None,
            exit_code: Some(137),
            signal: Some("SIGKILL".to_string()),
            stop_reason: Some("oom".to_string()),
            job_status: None,
            node: Some("gpu02".to_string()),
            phase: Some("train".to_string()),
            track: None,
            phase_iteration: None,
            not_before_unix: None,
            trigger_type: None,
            elapsed_seconds: None,
            warn_after_seconds: None,
            min_seconds: None,
            request_id: None,
            restart_count: None,
            failure_restart_count: None,
            backoff_seconds: None,
            backoff_until_unix: None,
            is_resume: None,
        };
        assert_eq!(
            format_event_link(&ev, Some(1_700_000_000)),
            "+1m 30s service.exited worker train exit=137 SIGKILL reason=oom on gpu02"
        );
    }
}
