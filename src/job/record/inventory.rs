//! Tracked-job inventory DTOs, local runtime state summaries, and repo-tree inventory scanning.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::job::attention::{AttentionSummary, FreshnessSummary};
use crate::job::metadata_io::read_json;
use crate::job::model::{JobLineage, JobState, SubmissionKind, SubmissionRecord};
use crate::time_util::unix_timestamp_now;
use crate::tracked_paths;

use super::archive::is_portable_archive_record;
use super::fs_ops::{
    ScanMode, removable_paths_from_paths, size_of_paths, visit_ancestor_metadata_roots,
    visit_metadata_roots,
};
use super::validation::{
    compare_submission_records, is_regular_file_within_boundary, managed_directory_exists,
    owned_archived_script_path, runtime_job_root_for_record, same_primary_file,
    state_path_for_record_bounded, validate_submission_record_fields,
    validate_submission_record_for_metadata_root,
};

/// Compact per-service state attached to `jobs list --with-status` entries.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct InventoryServiceBrief {
    /// Service name as declared in the Compose specification.
    pub name: String,
    /// Runtime status such as `ready`, `running`, `starting`, `exited`, or `failed`.
    pub status: String,
    /// Whether the service passed its configured readiness check, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healthy: Option<bool>,
    /// Execution node hosting the service, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Readiness probe summary such as `http:8000` or `tcp:6379`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness_label: Option<String>,
    /// Upstream services from `depends_on`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    /// Number of supervisor-driven restarts recorded for this service.
    #[serde(default)]
    pub restarts: u32,
    /// Final process exit code recorded when the service exited, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// True when the service is listed in `slurm.complete_on`.
    #[serde(default)]
    pub completes_job: bool,
    /// Mean utilization in percent of the GPUs the sampler attributes to this
    /// service in its latest sample. Present only when that attribution was
    /// measured (every process on the device belongs to the service); never
    /// estimated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<f64>,
    /// Number of GPUs the sampler attributes to this service in its latest
    /// sample. Present only when measured, like `gpu_util_pct`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_count: Option<u32>,
    /// Upstream services whose `depends_on` condition is not met yet. Only
    /// for a service that has not been launched in a running job: what it is
    /// waiting for.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiting_on: Vec<String>,
}

/// One telemetry pattern finding attached to the telemetry brief of a running
/// `jobs list --with-status` entry.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct InventoryPatternFindingBrief {
    /// Stable detector id such as `startup_idle`, `periodic_dips`,
    /// `gpu_imbalance`, `vram_growth`, or `telemetry_gaps`.
    #[serde(default)]
    pub id: String,
    /// `info`, `warn`, or `critical`.
    #[serde(default)]
    pub severity: String,
    /// Title of the pattern, such as `Periodic GPU utilization dips`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,
    /// One phrase of at most 40 characters with the key numbers, for a
    /// one-line row.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub short_summary: String,
    /// Full description with the evidence and what it usually means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub summary: String,
}

/// Latest sampler telemetry attached to `jobs list --with-status` entries, read
/// from bounded tails of the local metrics files.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct InventoryTelemetryBrief {
    /// Mean GPU utilization across devices at the latest sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<f64>,
    /// Aggregate GPU memory used in MiB at the latest sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_used_mib: Option<u64>,
    /// Aggregate GPU memory capacity in MiB at the latest sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_total_mib: Option<u64>,
    /// Aggregate GPU power draw in watts at the latest sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub power_w: Option<f64>,
    /// Aggregate GPU power limit in watts at the latest sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub power_limit_w: Option<f64>,
    /// Mean host CPU utilization in percent at the latest sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_util_pct: Option<f64>,
    /// Mean GPU utilization in up to 30 slots of `history_interval_seconds`
    /// each, oldest first; the newest slot ends at `history_end_unix`. A
    /// slot holds the mean over the sampler ticks inside it. `null` marks a
    /// slot without a utilization reading and must not be drawn as 0 %: the
    /// sampler wrote none, or the bounded read of the metrics file did not
    /// reach back that far (a job with more than about 56 GPUs, or a
    /// finished job, whose files are read only for the latest values). A job
    /// younger than 30 slots sends fewer.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpu_util_history: Vec<Option<u8>>,
    /// Nodes that reported in the latest sample.
    #[serde(default)]
    pub observed_nodes: usize,
    /// Nodes in the allocation.
    #[serde(default)]
    pub expected_nodes: usize,
    /// Share of recent sampler ticks (those in the metrics tail that was
    /// read) with complete node coverage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry_uptime_pct: Option<f64>,
    /// Distinct physical GPUs that reported in the latest sample. A
    /// MIG-enabled board counts once, however many slices it has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_count: Option<u32>,
    /// Width of one slot of `gpu_util_history` and `cpu_util_history` in
    /// seconds: the sampler interval when it is at least 30 s, else its
    /// smallest multiple that is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_interval_seconds: Option<u64>,
    /// Unix time of the newest sampler tick, where the newest slot of both
    /// histories ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_end_unix: Option<u64>,
    /// Mean host CPU utilization per slot, oldest first, with the slot width
    /// and end of `gpu_util_history` so the two line up. `null` marks a slot
    /// without a CPU reading.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cpu_util_history: Vec<Option<u8>>,
    /// Telemetry patterns detected in the last `pattern_window_seconds`,
    /// most severe first, at most six. Running jobs only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pattern_findings: Vec<InventoryPatternFindingBrief>,
    /// Seconds of telemetry the pattern detectors ran over. Present whenever
    /// they ran, also when they found nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern_window_seconds: Option<u64>,
    /// Unix time of the newest GPU sample tick, the one `gpu_util_pct`,
    /// `vram_used_mib`, `vram_total_mib`, `power_w`, `power_limit_w`, and
    /// `gpu_count` were read from. Each collector is dated on its own: a
    /// newer CPU sample never makes these GPU readings more recent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_sampled_at_unix: Option<u64>,
    /// Unix time of the newest CPU sample tick that carried a utilization
    /// reading, the one `cpu_util_pct` was read from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_sampled_at_unix: Option<u64>,
}

/// Post-mortem summary attached to failed `jobs list --with-status` entries.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct InventoryFailureBrief {
    /// Normalized terminal scheduler state token (for example `FAILED` or `TIMEOUT`).
    pub scheduler_state: String,
    /// Non-zero exit code recorded for the failed job or first failing service.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// Signal recorded by the supervisor, such as `SIGTERM`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<String>,
    /// Name of the chronologically first service that failed, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_service: Option<String>,
    /// Node where the first failing service ran, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_node: Option<String>,
    /// Last main-track phase that started before the job ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_at_failure: Option<String>,
    /// Last error-looking line from the failing service log tail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_log_line: Option<String>,
    /// Heuristic cause such as `out of memory (exit 137)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub likely_cause: Option<String>,
    /// Read-only command to investigate further.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_command: Option<String>,
    /// Up to eight most recent supervisor events, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub event_chain: Vec<String>,
}

/// One tracked job discovered from recorded submission metadata.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct JobInventoryEntry {
    /// Primary Compose specification file recorded for this submission.
    pub compose_file: PathBuf,
    /// Project `.hpc-compose` metadata directory containing this job record.
    pub compose_metadata_root: PathBuf,
    /// Scheduler job identifier.
    pub job_id: String,
    /// Submission kind (`main`, `run`, or `notebook`).
    pub kind: SubmissionKind,
    /// True when this record is the latest submission for its Compose file and kind.
    pub is_latest: bool,
    /// Unix timestamp (seconds) when the job was submitted.
    pub submitted_at: u64,
    /// Elapsed wall-clock seconds between submission and the inventory scan.
    pub age_seconds: u64,
    /// Working directory from which the job was submitted.
    pub submit_dir: PathBuf,
    /// Path to the canonical JSON submission record file.
    pub record_path: PathBuf,
    /// Active per-job runtime directory holding state, logs, and metrics.
    pub runtime_job_root: PathBuf,
    /// Whether `runtime_job_root` currently exists on disk.
    pub runtime_job_root_present: bool,
    /// Legacy per-job runtime directory under `.hpc-compose/<job_id>`.
    pub legacy_runtime_job_root: PathBuf,
    /// Whether `legacy_runtime_job_root` currently exists on disk.
    pub legacy_runtime_job_root_present: bool,
    /// Per-job container runtime cache directory under `cache_dir`.
    #[serde(default)]
    pub runtime_cache_dir: PathBuf,
    /// Whether `runtime_cache_dir` currently exists on disk.
    #[serde(default)]
    pub runtime_cache_dir_present: bool,
    /// Path to the Slurm batch stdout/stderr log file.
    #[serde(default)]
    pub batch_log: PathBuf,
    /// True when `batch_log` is owned by `hpc-compose` and eligible for cleanup.
    #[serde(default)]
    pub batch_log_managed: bool,
    /// Total byte size across tracked files owned by this job when disk usage is requested.
    #[serde(default)]
    pub disk_usage_bytes: Option<u64>,
    /// Sealed per-job copy of the submitted batch script, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_script_path: Option<PathBuf>,
    /// Recorded job lineage linking restarts or follow-up runs to parent submissions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<JobLineage>,
    /// Normalized scheduler or local runtime state token when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduler_state: Option<String>,
    /// Whether `scheduler_state` represents a terminal job state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduler_terminal: Option<bool>,
    /// Deterministic attention summary attached when status enrichment runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attention: Option<AttentionSummary>,
    /// Transport freshness summary attached when status enrichment runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub freshness: Option<FreshnessSummary>,
    /// `slurm.job_name` or the Compose project name (`--with-status` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// Main-track phase currently in progress (`--with-status` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_phase: Option<String>,
    /// Seconds since the job started running (`--with-status` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_elapsed_seconds: Option<u64>,
    /// Requested walltime in seconds (`--with-status` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_limit_seconds: Option<u64>,
    /// Per-service state in dependency order (`--with-status` only).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub services: Vec<InventoryServiceBrief>,
    /// Latest local sampler telemetry (`--with-status` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry: Option<InventoryTelemetryBrief>,
    /// Post-mortem summary for failed jobs (`--with-status` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<InventoryFailureBrief>,
}

/// Repo-tree scan result returned by `jobs list`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct JobInventoryScan {
    /// Root directory where the inventory scan started.
    pub scan_root: PathBuf,
    /// Discovered tracked job entries sorted newest-first.
    pub jobs: Vec<JobInventoryEntry>,
}

#[derive(Default)]
pub(super) struct MetadataRootScan {
    pub(super) records: Vec<(PathBuf, SubmissionRecord)>,
    pub(super) skipped_portable_archives: usize,
    pub(super) unreadable: Vec<UnreadableRecord>,
}

struct InventoryBuildOutcome {
    entries: Vec<JobInventoryEntry>,
    skipped_portable_archives: usize,
    unreadable: Vec<UnreadableRecord>,
}

/// A record an inventory scan had to leave out, and why.
pub(super) struct UnreadableRecord {
    path: PathBuf,
    reason: String,
}

/// One warning however many records are unreadable: a copied or moved project
/// can have dozens, all for the same reason.
pub(super) fn warn_about_unreadable_records(unreadable: &[UnreadableRecord]) {
    let Some(first) = unreadable.iter().min_by_key(|record| &record.path) else {
        return;
    };
    let example = format!("{} ({})", first.path.display(), first.reason);
    let message = match unreadable.len() {
        1 => format!("ignoring corrupt job record {example}"),
        count => format!("ignoring {count} job records that cannot be read, such as {example}"),
    };
    crate::diagnostics::warn_with_code("corrupt_job_record", message);
}

#[derive(Debug, Deserialize)]
pub(super) struct LocalStateBrief {
    #[serde(default)]
    pub(super) job_status: Option<String>,
    #[serde(default)]
    pub(super) lifecycle: Option<String>,
    #[serde(default)]
    pub(super) job_exit_code: Option<i32>,
    #[serde(default)]
    pub(super) job_started_at: Option<u64>,
    #[serde(default)]
    pub(super) job_finished_at: Option<u64>,
}

fn read_local_state_brief(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> Option<LocalStateBrief> {
    let path = state_path_for_record_bounded(record, archive_boundary);
    if !is_regular_file_within_boundary(&path, archive_boundary) {
        return None;
    }
    let raw = fs::read(&path).ok()?;
    serde_json::from_slice(&raw).ok()
}

pub(super) fn derive_local_inventory_status(
    state: Option<&LocalStateBrief>,
) -> (Option<String>, Option<bool>, Option<u64>) {
    let Some(state) = state else {
        return (None, None, None);
    };
    let normalized_status = state
        .job_status
        .as_deref()
        .and_then(|raw| raw.split_whitespace().next())
        .map(|token| token.trim_end_matches('+').to_ascii_uppercase())
        .filter(|token| !token.is_empty());
    let scheduler_state = normalized_status.or_else(|| {
        state.job_exit_code.map(|code| {
            if code == 0 {
                "COMPLETED".to_string()
            } else {
                "FAILED".to_string()
            }
        })
    });
    let terminal = state
        .lifecycle
        .as_deref()
        .is_some_and(|stage| stage.eq_ignore_ascii_case("terminal"))
        || state.job_exit_code.is_some()
        || scheduler_state
            .as_deref()
            .is_some_and(|token| JobState::parse(token).is_terminal());
    let scheduler_terminal = scheduler_state.as_ref().map(|_| terminal);
    let wall_elapsed_seconds = match (state.job_started_at, state.job_finished_at) {
        (Some(started), Some(finished)) => Some(finished.saturating_sub(started)),
        _ => None,
    };
    (scheduler_state, scheduler_terminal, wall_elapsed_seconds)
}

/// Extracts `slurm.job_name` (preferred) or top-level `name:` from a persisted
/// effective config snapshot without paying for a full YAML parse.
pub(super) fn extract_display_name_from_snapshot(snapshot_yaml: Option<&str>) -> Option<String> {
    let yaml = snapshot_yaml?;
    let mut top_name: Option<String> = None;
    let mut in_slurm = false;
    let mut slurm_indent: Option<usize> = None;
    for raw_line in yaml.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let indent = raw_line.len() - raw_line.trim_start_matches(' ').len();
        if indent == 0 {
            in_slurm = trimmed == "slurm:" || trimmed.starts_with("slurm: ");
            slurm_indent = None;
            if let Some(rest) = trimmed.strip_prefix("name:")
                && let Some(val) = unquote_yaml_scalar(rest)
            {
                top_name = Some(val);
            }
            continue;
        }
        if in_slurm {
            match slurm_indent {
                None => slurm_indent = Some(indent),
                Some(expected) if indent < expected => {
                    in_slurm = false;
                    continue;
                }
                Some(expected) if indent > expected => continue,
                Some(_) => {}
            }
            if let Some(rest) = trimmed.strip_prefix("job_name:")
                && let Some(val) = unquote_yaml_scalar(rest)
            {
                return Some(val);
            }
        }
    }
    top_name
}

pub(super) fn unquote_yaml_scalar(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "null" || trimmed == "~" {
        return None;
    }
    let stripped = trimmed
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .or_else(|| {
            trimmed
                .strip_prefix('\'')
                .and_then(|s| s.strip_suffix('\''))
        })
        .unwrap_or(trimmed)
        .trim();
    (!stripped.is_empty()).then(|| stripped.to_string())
}

/// Scans the repo tree for tracked job records.
pub fn scan_job_inventory(scan_start: &Path, include_disk_usage: bool) -> Result<JobInventoryScan> {
    let scan_root = crate::path_util::repo_root_or_cwd(scan_start);
    scan_job_inventory_inner(scan_start, &scan_root, include_disk_usage)
}

pub(crate) fn scan_job_inventory_from_root(
    scan_root: &Path,
    include_disk_usage: bool,
) -> Result<JobInventoryScan> {
    scan_job_inventory_inner(scan_root, scan_root, include_disk_usage)
}

fn scan_job_inventory_inner(
    scan_start: &Path,
    scan_root: &Path,
    include_disk_usage: bool,
) -> Result<JobInventoryScan> {
    let now = unix_timestamp_now();
    let mut jobs = Vec::new();
    let mut seen_roots = BTreeSet::new();
    let mut skipped_archive_records = 0usize;
    let mut skipped_archive_dirs = 0usize;
    let mut unreadable = Vec::new();

    let mut scan_one_root = |metadata_root: &Path| -> Result<()> {
        let key = crate::path_util::comparable_path(metadata_root);
        if !seen_roots.insert(key) {
            return Ok(());
        }
        let outcome =
            build_inventory_entries_with_stats(metadata_root, None, include_disk_usage, now)?;
        if outcome.skipped_portable_archives > 0 {
            skipped_archive_records += outcome.skipped_portable_archives;
            skipped_archive_dirs += 1;
        }
        jobs.extend(outcome.entries);
        unreadable.extend(outcome.unreadable);
        Ok(())
    };

    // Always inspect the caller's own directory (and ancestors up to scan_root)
    // even when scan_start lives under a pruned or deeper subdirectory.
    visit_ancestor_metadata_roots(scan_start, scan_root, &mut scan_one_root)?;
    visit_metadata_roots(scan_root, ScanMode::Inventory, &mut scan_one_root)?;

    warn_about_unreadable_records(&unreadable);
    if skipped_archive_records > 0 {
        crate::diagnostics::notice_with_code(
            "exported_archives_skipped",
            format!(
                "skipped {skipped_archive_records} record(s) in {skipped_archive_dirs} exported archive(s); use --archive-root DIR to inspect"
            ),
        );
    }

    jobs.sort_by(|left, right| {
        right
            .submitted_at
            .cmp(&left.submitted_at)
            .then_with(|| left.compose_file.cmp(&right.compose_file))
            .then_with(|| left.job_id.cmp(&right.job_id))
    });
    Ok(JobInventoryScan {
        scan_root: scan_root.to_path_buf(),
        jobs,
    })
}

pub(in crate::job) fn build_inventory_entries_for_metadata_root(
    metadata_root: &Path,
    primary_file: Option<&Path>,
    include_disk_usage: bool,
    now: u64,
) -> Result<Vec<JobInventoryEntry>> {
    let outcome =
        build_inventory_entries_with_stats(metadata_root, primary_file, include_disk_usage, now)?;
    warn_about_unreadable_records(&outcome.unreadable);
    Ok(outcome.entries)
}

fn build_inventory_entries_with_stats(
    metadata_root: &Path,
    primary_file: Option<&Path>,
    include_disk_usage: bool,
    now: u64,
) -> Result<InventoryBuildOutcome> {
    let scan = scan_job_records_with_paths(metadata_root, ScanMode::Inventory)?;
    let mut records = scan.records;
    if let Some(primary_file) = primary_file {
        records.retain(|(_, record)| same_primary_file(&record.compose_file, primary_file));
    }
    if records.is_empty() {
        return Ok(InventoryBuildOutcome {
            entries: Vec::new(),
            skipped_portable_archives: scan.skipped_portable_archives,
            unreadable: scan.unreadable,
        });
    }

    let latest_job_ids = resolved_latest_job_ids(&records);
    let mut entries = Vec::with_capacity(records.len());
    for (record_path, record) in records {
        entries.push(build_inventory_entry(
            metadata_root,
            record_path,
            record,
            &latest_job_ids,
            include_disk_usage,
            now,
            None,
        )?);
    }

    Ok(InventoryBuildOutcome {
        entries,
        skipped_portable_archives: scan.skipped_portable_archives,
        unreadable: scan.unreadable,
    })
}

pub(super) fn build_inventory_entry(
    metadata_root: &Path,
    record_path: PathBuf,
    record: SubmissionRecord,
    latest_job_ids: &BTreeMap<(Option<std::ffi::OsString>, u8), String>,
    include_disk_usage: bool,
    now: u64,
    archive_boundary: Option<&Path>,
) -> Result<JobInventoryEntry> {
    let runtime_job_root = runtime_job_root_for_record(&record);
    let legacy_runtime_job_root = metadata_root.join(&record.job_id);
    let runtime_cache_dir =
        tracked_paths::enroot_runtime_job_dir(&record.cache_dir, &record.job_id);
    let batch_log = record.batch_log.clone();
    let archived_script_path = owned_archived_script_path(&record);
    let removable_paths = removable_paths_from_paths(
        &record_path,
        archived_script_path.as_deref(),
        &runtime_job_root,
        &legacy_runtime_job_root,
        &runtime_cache_dir,
        record.batch_log_managed.then_some(batch_log.as_path()),
    );
    let disk_usage_bytes = if include_disk_usage {
        Some(size_of_paths(&removable_paths)?)
    } else {
        None
    };
    let latest_key = (
        primary_compose_file_key(&record.compose_file),
        submission_kind_key(record.kind),
    );
    let runtime_job_root_present = runtime_job_root.exists();
    let local_state = runtime_job_root_present
        .then(|| read_local_state_brief(&record, archive_boundary))
        .flatten();
    let (scheduler_state, scheduler_terminal, wall_elapsed_seconds) =
        derive_local_inventory_status(local_state.as_ref());
    let display_name = extract_display_name_from_snapshot(record.config_snapshot_yaml.as_deref());
    let wall_limit_seconds = record.requested_walltime.as_ref().map(|w| w.seconds);

    Ok(JobInventoryEntry {
        compose_file: record.compose_file.clone(),
        compose_metadata_root: metadata_root.to_path_buf(),
        job_id: record.job_id.clone(),
        kind: record.kind,
        is_latest: latest_job_ids
            .get(&latest_key)
            .is_some_and(|job_id| job_id.as_str() == record.job_id.as_str()),
        submitted_at: record.submitted_at,
        age_seconds: now.saturating_sub(record.submitted_at),
        submit_dir: record.submit_dir.clone(),
        record_path,
        runtime_job_root_present,
        runtime_job_root,
        legacy_runtime_job_root_present: legacy_runtime_job_root.exists(),
        legacy_runtime_job_root,
        runtime_cache_dir_present: runtime_cache_dir.exists(),
        runtime_cache_dir,
        batch_log,
        batch_log_managed: record.batch_log_managed,
        disk_usage_bytes,
        archived_script_path,
        lineage: record.lineage.clone(),
        scheduler_state,
        scheduler_terminal,
        attention: None,
        freshness: None,
        display_name,
        active_phase: None,
        wall_elapsed_seconds,
        wall_limit_seconds,
        services: Vec::new(),
        telemetry: None,
        failure: None,
    })
}

pub(super) fn scan_job_records_with_paths(
    metadata_root: &Path,
    mode: ScanMode,
) -> Result<MetadataRootScan> {
    if !managed_directory_exists(metadata_root, "metadata directory")? {
        return Ok(MetadataRootScan::default());
    }
    let jobs_dir = metadata_root.join(tracked_paths::JOBS_DIR_NAME);
    if !managed_directory_exists(&jobs_dir, "jobs directory")? {
        return Ok(MetadataRootScan::default());
    }

    let mut records = Vec::new();
    let mut skipped_portable_archives = 0usize;
    let mut unreadable = Vec::new();
    for entry in
        fs::read_dir(&jobs_dir).context(format!("failed to read {}", jobs_dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
            continue;
        }
        if !entry.file_type()?.is_file() {
            if mode == ScanMode::Protection {
                bail!("managed record {} is not a regular file", path.display());
            }
            unreadable.push(UnreadableRecord {
                path,
                reason: "not a regular file".to_string(),
            });
            continue;
        }
        let parsed = read_json::<SubmissionRecord>(&path);
        match parsed {
            Ok(record) => {
                if validate_submission_record_fields(&record, &path).is_ok()
                    && is_portable_archive_record(&record, metadata_root)
                {
                    skipped_portable_archives += 1;
                    continue;
                }
                match validate_submission_record_for_metadata_root(
                    record,
                    &path,
                    metadata_root,
                    true,
                ) {
                    Ok(valid) => records.push((path, valid)),
                    Err(err) if mode == ScanMode::Protection => return Err(err),
                    Err(err) => unreadable.push(UnreadableRecord {
                        path,
                        reason: err.to_string(),
                    }),
                }
            }
            Err(err) if mode == ScanMode::Protection => return Err(err),
            Err(err) => unreadable.push(UnreadableRecord {
                path,
                reason: err.to_string(),
            }),
        }
    }
    Ok(MetadataRootScan {
        records,
        skipped_portable_archives,
        unreadable,
    })
}

fn primary_compose_file_key(compose_file: &Path) -> Option<std::ffi::OsString> {
    compose_file.file_name().map(std::ffi::OsStr::to_os_string)
}

fn submission_kind_key(kind: SubmissionKind) -> u8 {
    match kind {
        SubmissionKind::Main => 0,
        SubmissionKind::Run => 1,
        SubmissionKind::Notebook => 2,
    }
}

pub(super) fn resolved_latest_job_ids(
    records: &[(PathBuf, SubmissionRecord)],
) -> BTreeMap<(Option<std::ffi::OsString>, u8), String> {
    let mut latest: BTreeMap<(Option<std::ffi::OsString>, u8), &SubmissionRecord> = BTreeMap::new();
    for (_, record) in records {
        let key = (
            primary_compose_file_key(&record.compose_file),
            submission_kind_key(record.kind),
        );
        latest
            .entry(key)
            .and_modify(|current| {
                if compare_submission_records(record, current) == Ordering::Greater {
                    *current = record;
                }
            })
            .or_insert(record);
    }
    latest
        .into_iter()
        .map(|(key, record)| (key, record.job_id.clone()))
        .collect()
}

pub(in crate::job) fn compare_records(
    left: &JobInventoryEntry,
    right: &JobInventoryEntry,
) -> Ordering {
    left.submitted_at
        .cmp(&right.submitted_at)
        .then_with(|| left.job_id.cmp(&right.job_id))
}
