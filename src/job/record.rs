use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use thiserror::Error;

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

use crate::path_util::absolute_path_cwd;
use crate::runtime_plan::RuntimePlan;
use crate::spec::ComposeSpec;
use crate::time_util::unix_timestamp_now;
use crate::tracked_paths;

use super::attention::{AttentionSummary, FreshnessSummary};
use super::batch_log::batch_log_path_for_backend;
use super::metadata_io::{read_json, write_json};
use super::model::{
    JobState, SUBMISSION_SCHEMA_VERSION, SubmissionBackend, SubmissionKind, SubmissionRecord,
    SubmissionRecordBuildOptions,
};

/// Maximum directory depth walked below `scan_root` during workspace discovery.
/// Depth 0 inspects `<scan_root>/.hpc-compose`; depth 4 reaches up to
/// `<scan_root>/a/b/c/d/.hpc-compose`, keeping scans bounded even on deep or
/// unrooted trees.
pub(super) const MAX_SCAN_DEPTH: usize = 4;

/// Directory names skipped during both protection and inventory scans (VCS and
/// dependency/build-tool caches that never hold user Compose metadata).
pub(super) const PRUNED_SCAN_DIR_NAMES: &[&str] = &[
    ".git",
    ".hg",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".svn",
    ".tox",
    ".venv",
    "__pycache__",
    "node_modules",
    "target",
    "venv",
];

/// Exact (case-insensitive) heavy data/artifact directory names pruned during
/// non-destructive inventory discovery only. Protection scans never skip these,
/// and exact matching avoids pruning legitimate project directories such as
/// `data-pipeline` or `database`.
const PRUNED_INVENTORY_ONLY_DIR_NAMES: &[&str] = &[
    ".build",
    ".cache",
    "checkpoint",
    "checkpoints",
    "data",
    "dataset",
    "datasets",
    "outputs",
    "paper",
    "wandb",
];

const MAX_GITIGNORE_BYTES: u64 = 128 * 1024;

fn should_prune_scan_dir(name: &str, mode: ScanMode) -> bool {
    if PRUNED_SCAN_DIR_NAMES.contains(&name) {
        return true;
    }
    if mode == ScanMode::Inventory {
        let lower = name.to_ascii_lowercase();
        if PRUNED_INVENTORY_ONLY_DIR_NAMES.contains(&lower.as_str()) {
            return true;
        }
    }
    false
}

#[derive(Debug, Default)]
struct ScanIgnoreRules {
    rules: Vec<GitignoreRule>,
}

#[derive(Debug)]
struct GitignoreRule {
    negated: bool,
    anchored: bool,
    pattern: String,
}

impl ScanIgnoreRules {
    fn load(root: &Path) -> Self {
        let path = root.join(".gitignore");
        let Ok(meta) = fs::metadata(&path) else {
            return Self::default();
        };
        if !meta.is_file() || meta.len() > MAX_GITIGNORE_BYTES {
            return Self::default();
        }
        let Ok(raw) = fs::read_to_string(&path) else {
            return Self::default();
        };
        let mut rules = Vec::new();
        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let (negated, rest) = match trimmed.strip_prefix('!') {
                Some(rest) => (true, rest.trim()),
                None => (false, trimmed),
            };
            let rest = rest.trim_end_matches('/');
            if rest.is_empty() {
                continue;
            }
            let (anchored, pattern) = match rest.strip_prefix('/') {
                Some(stripped) => (true, stripped),
                None => (rest.contains('/'), rest),
            };
            if pattern.is_empty() || pattern == tracked_paths::METADATA_DIR_NAME {
                continue;
            }
            rules.push(GitignoreRule {
                negated,
                anchored,
                pattern: pattern.to_string(),
            });
        }
        Self { rules }
    }

    fn is_dir_ignored(&self, rel_path: &str, name: &str) -> bool {
        if name == tracked_paths::METADATA_DIR_NAME {
            return false;
        }
        let mut ignored = false;
        for rule in &self.rules {
            let matched = if rule.anchored {
                wildcard_path_matches(&rule.pattern, rel_path)
            } else {
                wildcard_segment_matches(&rule.pattern, name)
            };
            if matched {
                ignored = !rule.negated;
            }
        }
        ignored
    }
}

fn wildcard_path_matches(pattern: &str, rel_path: &str) -> bool {
    let pat_parts: Vec<&str> = pattern.split('/').collect();
    let path_parts: Vec<&str> = rel_path.split('/').collect();
    if pat_parts.len() != path_parts.len() {
        return false;
    }
    pat_parts
        .iter()
        .zip(path_parts.iter())
        .all(|(pat, seg)| wildcard_segment_matches(pat, seg))
}

fn wildcard_segment_matches(pattern: &str, text: &str) -> bool {
    if !pattern.contains('*') {
        return pattern == text;
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    let mut rest = text;
    if !parts[0].is_empty() {
        let Some(after) = rest.strip_prefix(parts[0]) else {
            return false;
        };
        rest = after;
    }
    if parts.len() == 1 {
        return rest.is_empty();
    }
    let last = parts[parts.len() - 1];
    if !last.is_empty() {
        let Some(before) = rest.strip_suffix(last) else {
            return false;
        };
        rest = before;
    }
    for middle in &parts[1..parts.len() - 1] {
        if middle.is_empty() {
            continue;
        }
        let Some(idx) = rest.find(middle) else {
            return false;
        };
        rest = &rest[idx + middle.len()..];
    }
    true
}

/// Compact per-service state attached to `jobs list --with-status` entries.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct InventoryServiceBrief {
    pub name: String,
    /// Runtime status such as `ready`, `running`, `starting`, `exited`, or `failed`.
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healthy: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Readiness probe summary such as `http:8000` or `tcp:6379`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness_label: Option<String>,
    /// Upstream services from `depends_on`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub restarts: u32,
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
#[allow(missing_docs)]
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct InventoryTelemetryBrief {
    /// Mean GPU utilization across devices at the latest sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_used_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_total_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub power_w: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub power_limit_w: Option<f64>,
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct InventoryFailureBrief {
    pub scheduler_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// Signal recorded by the supervisor, such as `SIGTERM`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure_service: Option<String>,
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct JobInventoryEntry {
    pub compose_file: PathBuf,
    pub compose_metadata_root: PathBuf,
    pub job_id: String,
    pub kind: SubmissionKind,
    pub is_latest: bool,
    pub submitted_at: u64,
    pub age_seconds: u64,
    pub submit_dir: PathBuf,
    pub record_path: PathBuf,
    pub runtime_job_root: PathBuf,
    pub runtime_job_root_present: bool,
    pub legacy_runtime_job_root: PathBuf,
    pub legacy_runtime_job_root_present: bool,
    #[serde(default)]
    pub runtime_cache_dir: PathBuf,
    #[serde(default)]
    pub runtime_cache_dir_present: bool,
    #[serde(default)]
    pub batch_log: PathBuf,
    #[serde(default)]
    pub batch_log_managed: bool,
    #[serde(default)]
    pub disk_usage_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_script_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<super::model::JobLineage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduler_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduler_terminal: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attention: Option<AttentionSummary>,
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct JobInventoryScan {
    pub scan_root: PathBuf,
    pub jobs: Vec<JobInventoryEntry>,
}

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
            .then(|| super::file_digest::sha256_file(&script_path).ok())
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

const LATEST_INDEX_FILE_NAME: &str = "latest-index.json";
const LATEST_INDEX_SCHEMA_VERSION: u32 = 1;
const MAX_LATEST_INDEX_BYTES: u64 = 256 * 1024;

/// Advisory O(1) index mapping `(kind, primary_compose_file_name)` to the
/// newest canonical `job_id`, guarded by `latest-index.json.lock` and the
/// `jobs/` directory mtime so any out-of-band modification falls back
/// transparently to a full scan (`PERF-05`).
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

fn path_mtime_stamp(path: &Path) -> Option<(u64, u32)> {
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

fn update_latest_index_for_written_record(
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

fn rebuild_complete_latest_index_locked(metadata_root: &Path, records: &[SubmissionRecord]) {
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

const SUBMISSION_RECORD_LOCK_TIMEOUT: Duration = Duration::from_secs(30);

/// Returns the per-kind latest pointer file under `metadata_root`.
fn latest_pointer_path_in_metadata_root(metadata_root: &Path, kind: SubmissionKind) -> PathBuf {
    match kind {
        SubmissionKind::Main => metadata_root.join(tracked_paths::LATEST_RECORD_FILE_NAME),
        SubmissionKind::Run => metadata_root.join(tracked_paths::RUN_LATEST_RECORD_FILE_NAME),
        SubmissionKind::Notebook => {
            metadata_root.join(tracked_paths::NOTEBOOK_LATEST_RECORD_FILE_NAME)
        }
    }
}

/// Returns the per-kind latest pointer file for a compose file.
fn latest_pointer_path_for_kind(compose_file: &Path, kind: SubmissionKind) -> PathBuf {
    match kind {
        SubmissionKind::Main => latest_record_path_for(compose_file),
        SubmissionKind::Run => latest_run_record_path_for(compose_file),
        SubmissionKind::Notebook => latest_notebook_record_path_for(compose_file),
    }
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

fn archive_record_path_for_entry(canonical_root: &Path, job_id: &str) -> PathBuf {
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

/// Compare primary file names inside equivalent parent directories, even if a
/// submitted file has been removed. Distinct sibling names stay distinct.
pub(super) fn same_primary_file(left: &Path, right: &Path) -> bool {
    left.file_name() == right.file_name()
        && paths_equivalent(&metadata_root_for(left), &metadata_root_for(right))
}

fn fast_latest_record_for_primary(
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

fn latest_record_for_primary(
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

fn canonical_archive_root(archive_root: &Path) -> Result<PathBuf> {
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

fn read_validated_archive_record(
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

fn find_archive_record(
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

fn rebase_archive_record(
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

#[cfg(test)]
fn validate_submission_record(record: SubmissionRecord, path: &Path) -> Result<SubmissionRecord> {
    validate_submission_record_fields(&record, path)?;
    Ok(record)
}

fn validate_submission_record_fields(record: &SubmissionRecord, path: &Path) -> Result<()> {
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

pub(super) fn validate_job_id_component(job_id: &str, path: &Path) -> Result<()> {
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

pub(super) fn checked_record_path_for_job_id(compose_file: &Path, job_id: &str) -> Result<PathBuf> {
    let jobs_dir = jobs_dir_for(compose_file);
    validate_job_id_component(job_id, &jobs_dir)?;
    Ok(jobs_dir.join(format!("{job_id}.json")))
}

fn managed_directory_exists(path: &Path, label: &str) -> Result<bool> {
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

fn ensure_managed_record_directories(compose_file: &Path) -> Result<()> {
    let metadata_root = metadata_root_for(compose_file);
    create_managed_directory(&metadata_root, "metadata directory")?;
    create_managed_directory(
        &metadata_root.join(tracked_paths::JOBS_DIR_NAME),
        "jobs directory",
    )
}

pub(super) fn validate_managed_record_directories(compose_file: &Path) -> Result<()> {
    ensure!(
        managed_record_directories_exist(compose_file)?,
        "managed record directories for {} do not exist",
        compose_file.display()
    );
    Ok(())
}

fn managed_record_directories_exist(compose_file: &Path) -> Result<bool> {
    let metadata_root = metadata_root_for(compose_file);
    if !managed_directory_exists(&metadata_root, "metadata directory")? {
        return Ok(false);
    }
    let jobs_dir = metadata_root.join(tracked_paths::JOBS_DIR_NAME);
    managed_directory_exists(&jobs_dir, "jobs directory")
}

fn path_is_regular_file(path: &Path) -> Result<bool> {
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

fn submission_records_equal(left: &SubmissionRecord, right: &SubmissionRecord) -> Result<bool> {
    let left =
        serde_json::to_value(left).context("failed to compare canonical submission record")?;
    let right =
        serde_json::to_value(right).context("failed to compare candidate submission record")?;
    Ok(left == right)
}

fn submission_record_lock_path(record_path: &Path) -> PathBuf {
    record_path.with_extension("json.lock")
}

pub(super) fn lock_submission_record(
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

fn latest_pointer_lock_path(latest_path: &Path) -> PathBuf {
    latest_path.with_extension("json.lock")
}

fn lock_latest_pointer(latest_path: &Path) -> Result<crate::secure_io::StrictFlockGuard> {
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

fn lock_latest_index(metadata_root: &Path) -> Result<crate::secure_io::StrictFlockGuard> {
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

pub(super) fn normalized(path: &Path) -> PathBuf {
    crate::path_util::normalize_path(path.to_path_buf())
}

fn paths_equivalent(left: &Path, right: &Path) -> bool {
    normalized(left) == normalized(right)
        || match (fs::canonicalize(left), fs::canonicalize(right)) {
            (Ok(left), Ok(right)) => left == right,
            _ => false,
        }
}

pub(super) fn validate_direct_job_child(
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

fn runtime_root_parent_for_record(record: &SubmissionRecord) -> PathBuf {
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

fn validate_submission_record_location(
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

pub(super) fn validate_submission_record_for_metadata_root(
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

pub(super) fn validate_owned_removal_parents(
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

fn latest_attempt_dir(job_root: &Path, archive_boundary: Option<&Path>) -> Option<PathBuf> {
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
pub(crate) fn latest_or_attempt_child(job_root: &Path, child_name: &str) -> PathBuf {
    latest_or_attempt_child_bounded(job_root, None, child_name)
}

/// Unconditional per-job runtime directory for live tracked submissions
/// (`<runtime_root_parent>/<job_id>`). Never falls back to bare `runtime_root`
/// so live persistence, validation, and destructive cleanup always stay scoped
/// to a single direct `<job_id>` child.
fn live_runtime_job_root_for_record(record: &SubmissionRecord) -> PathBuf {
    runtime_root_parent_for_record(record).join(&record.job_id)
}

fn is_flat_single_job_archive_dir(runtime_root: &Path) -> bool {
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScanMode {
    Inventory,
    Protection,
}

impl ScanMode {
    fn can_skip(self, error: &io::Error) -> bool {
        self == Self::Inventory
            && matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
            )
    }
}

fn visit_ancestor_metadata_roots(
    start: &Path,
    stop_at: &Path,
    visit: &mut impl FnMut(&Path) -> Result<()>,
) -> Result<()> {
    let comparable_stop = crate::path_util::comparable_path(stop_at);
    let comparable_start = crate::path_util::comparable_path(start);
    if !comparable_start.starts_with(&comparable_stop) {
        return Ok(());
    }
    for dir in start.ancestors() {
        let candidate = dir.join(tracked_paths::METADATA_DIR_NAME);
        if fs::symlink_metadata(&candidate)
            .is_ok_and(|meta| meta.file_type().is_dir() && !meta.file_type().is_symlink())
        {
            visit(&candidate)?;
        }
        if crate::path_util::comparable_path(dir) == comparable_stop {
            break;
        }
    }
    Ok(())
}

fn visit_metadata_roots(
    root: &Path,
    mode: ScanMode,
    visit: &mut impl FnMut(&Path) -> Result<()>,
) -> Result<()> {
    let ignore = if mode == ScanMode::Inventory {
        ScanIgnoreRules::load(root)
    } else {
        ScanIgnoreRules::default()
    };
    visit_metadata_roots_depth(root, root, 0, mode, &ignore, visit)
}

fn visit_metadata_roots_depth(
    scan_root: &Path,
    dir: &Path,
    depth: usize,
    mode: ScanMode,
    ignore: &ScanIgnoreRules,
    visit: &mut impl FnMut(&Path) -> Result<()>,
) -> Result<()> {
    if mode == ScanMode::Inventory && !dir.is_dir() {
        return Ok(());
    }

    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if mode.can_skip(&err) => return Ok(()),
        Err(err) => return Err(err).context(format!("failed to read {}", dir.display())),
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) if mode.can_skip(&err) => continue,
            Err(err) => {
                return Err(err).context(format!("failed to read entry under {}", dir.display()));
            }
        };
        let path = entry.path();
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(err) if mode.can_skip(&err) => continue,
            Err(err) => return Err(err).context(format!("failed to stat {}", path.display())),
        };
        if !file_type.is_dir() {
            if mode == ScanMode::Protection && entry.file_name() == tracked_paths::METADATA_DIR_NAME
            {
                bail!(
                    "managed metadata directory {} must be a real directory",
                    path.display()
                );
            }
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name == tracked_paths::METADATA_DIR_NAME {
            visit(&path)?;
            continue;
        }
        if should_prune_scan_dir(name.as_ref(), mode) {
            continue;
        }
        if mode == ScanMode::Inventory
            && let Ok(rel) = path.strip_prefix(scan_root)
        {
            let rel_posix = rel.to_string_lossy().replace('\\', "/");
            if ignore.is_dir_ignored(&rel_posix, name.as_ref()) {
                continue;
            }
        }
        if depth >= MAX_SCAN_DEPTH {
            if mode == ScanMode::Protection {
                bail!(
                    "protection scan reached maximum directory depth ({MAX_SCAN_DEPTH}) at {}; refusing to assume deeper directories contain no tracked submissions",
                    path.display()
                );
            }
            continue;
        }
        visit_metadata_roots_depth(scan_root, &path, depth + 1, mode, ignore, visit)?;
    }

    Ok(())
}

#[derive(Default)]
struct MetadataRootScan {
    records: Vec<(PathBuf, SubmissionRecord)>,
    skipped_portable_archives: usize,
    unreadable: Vec<UnreadableRecord>,
}

struct InventoryBuildOutcome {
    entries: Vec<JobInventoryEntry>,
    skipped_portable_archives: usize,
    unreadable: Vec<UnreadableRecord>,
}

/// A record an inventory scan had to leave out, and why.
struct UnreadableRecord {
    path: PathBuf,
    reason: String,
}

/// One warning however many records are unreadable: a copied or moved project
/// can have dozens, all for the same reason.
fn warn_about_unreadable_records(unreadable: &[UnreadableRecord]) {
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
struct LocalStateBrief {
    #[serde(default)]
    job_status: Option<String>,
    #[serde(default)]
    lifecycle: Option<String>,
    #[serde(default)]
    job_exit_code: Option<i32>,
    #[serde(default)]
    job_started_at: Option<u64>,
    #[serde(default)]
    job_finished_at: Option<u64>,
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

fn derive_local_inventory_status(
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
fn extract_display_name_from_snapshot(snapshot_yaml: Option<&str>) -> Option<String> {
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

fn unquote_yaml_scalar(raw: &str) -> Option<String> {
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

/// Returns `true` when `record` is a portable exported archive record (using
/// relative submit/compose/runtime paths or stored inside a bundle containing
/// `bundle-receipt.json`) rather than a live host-local submission record.
fn is_portable_archive_record(record: &SubmissionRecord, metadata_root: &Path) -> bool {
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

pub(super) fn build_inventory_entries_for_metadata_root(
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

fn build_inventory_entry(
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

fn scan_job_records_with_paths(metadata_root: &Path, mode: ScanMode) -> Result<MetadataRootScan> {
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

pub(super) fn read_latest_pointer_job_id(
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

fn resolved_latest_job_ids(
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

pub(super) fn compare_records(left: &JobInventoryEntry, right: &JobInventoryEntry) -> Ordering {
    left.submitted_at
        .cmp(&right.submitted_at)
        .then_with(|| left.job_id.cmp(&right.job_id))
}

fn compare_submission_records(left: &SubmissionRecord, right: &SubmissionRecord) -> Ordering {
    left.submitted_at
        .cmp(&right.submitted_at)
        .then_with(|| left.job_id.cmp(&right.job_id))
}

pub(super) fn owned_archived_script_path(record: &SubmissionRecord) -> Option<PathBuf> {
    let archive_path = record.archived_script_path.as_deref()?;
    let expected =
        tracked_paths::submitted_script_archive_path_for(&record.compose_file, &record.job_id);
    (normalized(archive_path) == normalized(&expected)).then_some(expected)
}

pub(super) fn removable_paths_from_paths(
    record_path: &Path,
    archived_script_path: Option<&Path>,
    runtime_job_root: &Path,
    legacy_runtime_job_root: &Path,
    runtime_cache_dir: &Path,
    managed_batch_log: Option<&Path>,
) -> Vec<PathBuf> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for path in [runtime_job_root, legacy_runtime_job_root, runtime_cache_dir]
        .into_iter()
        .chain(managed_batch_log)
        .chain(archived_script_path)
        .chain(std::iter::once(record_path))
    {
        // Tolerate an empty path (e.g. the serde default for an inventory entry
        // persisted before this field existed) so we never `rm` a bare/relative path.
        if path.as_os_str().is_empty() {
            continue;
        }
        let normalized = crate::path_util::normalize_path(path.to_path_buf());
        if seen.insert(normalized.clone()) {
            out.push(normalized);
        }
    }
    out
}

fn size_of_paths(paths: &[PathBuf]) -> Result<u64> {
    paths.iter().try_fold(0_u64, |total, path| {
        Ok(total.saturating_add(size_of_path(path)?))
    })
}

pub(super) fn size_of_path(path: &Path) -> Result<u64> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err).context(format!("failed to stat {}", path.display())),
    };
    let file_type = metadata.file_type();
    if file_type.is_symlink() || file_type.is_file() {
        return Ok(metadata.len());
    }
    if !file_type.is_dir() {
        return Ok(0);
    }

    let mut total = metadata.len();
    for entry in fs::read_dir(path).context(format!("failed to read {}", path.display()))? {
        let entry = entry?;
        total = total.saturating_add(size_of_path(&entry.path())?);
    }
    Ok(total)
}

pub(super) fn remove_regular_file_if_present(path: &Path) -> Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err).context(format!("failed to stat {}", path.display())),
    };
    let file_type = metadata.file_type();
    ensure!(
        file_type.is_file() && !file_type.is_symlink(),
        "refusing to remove non-regular file {}",
        path.display()
    );
    fs::remove_file(path).context(format!("failed to remove {}", path.display()))
}

pub(super) fn remove_path_if_present(path: &Path) -> Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err).context(format!("failed to stat {}", path.display())),
    };

    let file_type = metadata.file_type();
    if file_type.is_dir() && !file_type.is_symlink() {
        let mut attempts = 0;
        loop {
            match fs::remove_dir_all(path) {
                Ok(()) => break,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => break,
                Err(err)
                    if err.kind() == std::io::ErrorKind::DirectoryNotEmpty && attempts < 20 =>
                {
                    attempts += 1;
                    thread::sleep(Duration::from_millis(50));
                }
                Err(err) => {
                    return Err(err).context(format!("failed to remove {}", path.display()));
                }
            }
        }
    } else {
        fs::remove_file(path).context(format!("failed to remove {}", path.display()))?;
    }
    Ok(())
}

pub(super) fn repair_latest_records(compose_file: &Path) -> Result<()> {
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

fn repair_latest_record_for_kind_locked(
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

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn removable_paths_deduplicates_identical_paths() {
        let record = PathBuf::from("/tmp/job/42.json");
        let runtime = PathBuf::from("/tmp/job/42");
        let legacy = PathBuf::from("/tmp/job/42");
        let cache = PathBuf::from("/tmp/job/42");
        let paths =
            removable_paths_from_paths(&record, None, &runtime, &legacy, &cache, Some(&cache));
        assert_eq!(paths.len(), 2);
    }

    #[test]
    fn removable_paths_keeps_distinct_paths() {
        let record = PathBuf::from("/tmp/a/42.json");
        let runtime = PathBuf::from("/tmp/b/42");
        let legacy = PathBuf::from("/tmp/c/42");
        let cache = PathBuf::from("/tmp/d/42");
        let batch = PathBuf::from("/tmp/f/42.out");
        let paths =
            removable_paths_from_paths(&record, None, &runtime, &legacy, &cache, Some(&batch));
        assert_eq!(paths.len(), 5);
    }

    #[test]
    fn removable_paths_skips_empty_runtime_cache_dir() {
        let record = PathBuf::from("/tmp/a/42.json");
        let runtime = PathBuf::from("/tmp/b/42");
        let legacy = PathBuf::from("/tmp/c/42");
        let cache = PathBuf::new();
        let paths = removable_paths_from_paths(&record, None, &runtime, &legacy, &cache, None);
        assert_eq!(paths.len(), 3);
    }

    #[test]
    fn size_of_path_returns_zero_for_missing() {
        let missing = PathBuf::from("/definitely/does/not/exist/xyz");
        assert_eq!(size_of_path(&missing).expect("size"), 0);
    }

    #[test]
    fn size_of_path_measures_file_and_directory() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let file = tmpdir.path().join("data.bin");
        fs::write(&file, [0u8; 100]).expect("write");
        assert!(size_of_path(&file).expect("file size") >= 100);

        let sub = tmpdir.path().join("sub");
        fs::create_dir_all(&sub).expect("dir");
        fs::write(sub.join("inner.txt"), "hi").expect("inner");
        let dir_size = size_of_path(tmpdir.path()).expect("dir size");
        assert!(dir_size > 0);
    }

    #[test]
    fn remove_path_if_present_is_ok_for_missing() {
        let missing = PathBuf::from("/definitely/does/not/exist/xyz");
        remove_path_if_present(&missing).expect("no error for missing");
    }

    #[test]
    fn remove_path_if_present_removes_file_and_dir() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let file = tmpdir.path().join("f.txt");
        fs::write(&file, "x").expect("write");
        remove_path_if_present(&file).expect("remove file");
        assert!(!file.exists());

        let dir = tmpdir.path().join("d");
        fs::create_dir_all(&dir).expect("dir");
        fs::write(dir.join("inner.txt"), "x").expect("write");
        remove_path_if_present(&dir).expect("remove dir");
        assert!(!dir.exists());
    }

    #[test]
    fn load_submission_record_optional_missing_is_none() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let spec = tmpdir.path().join("compose.yaml");
        // No job records written at all: absent, so a silent None.
        assert!(load_submission_record_optional(&spec, Some("42")).is_none());
    }

    #[test]
    fn load_submission_record_optional_corrupt_is_none() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let spec = tmpdir.path().join("compose.yaml");
        let jobs_dir = jobs_dir_for(&spec);
        fs::create_dir_all(&jobs_dir).expect("jobs dir");
        fs::write(jobs_dir.join("42.json"), b"{ truncated").expect("write corrupt record");
        // Present-but-broken: degrades to None (warns) rather than vanishing silently
        // or hard-failing.
        assert!(load_submission_record_optional(&spec, Some("42")).is_none());
    }

    #[test]
    fn scoped_selection_recovers_from_stale_pointers_and_keeps_the_overlay_stack() {
        let tmp = tempfile::tempdir().expect("project");
        let compose = tmp.path().join("primary.yaml");
        let other = tmp.path().join("other.yaml");
        let older = tracked_record(&compose, "201", 1, "main");
        let mut newer = tracked_record(&compose, "202", 2, "main");
        newer.overlay_files = vec![
            tmp.path().join("resources.yaml"),
            tmp.path().join("local.yaml"),
        ];
        let sibling = tracked_record(&other, "203", 3, "main");
        let run = tracked_record(&compose, "204", 4, "run");
        for record in [&older, &newer, &sibling, &run] {
            write_submission_record(record).expect("record");
        }
        let pointer = latest_record_path_for(&compose);
        for stale in [&sibling, &older, &run] {
            write_json(&pointer, stale).expect("replace pointer");
            let selected = load_submission_record(&compose, None).expect("main job");
            assert_eq!(selected.job_id, newer.job_id);
            assert_eq!(selected.compose_files(), newer.compose_files());
            assert_eq!(
                load_submission_record_optional(&compose, None)
                    .unwrap()
                    .job_id,
                newer.job_id
            );
            assert_eq!(
                load_latest_submission_record(&compose, None)
                    .unwrap()
                    .job_id,
                run.job_id
            );
            assert_eq!(
                read_json::<SubmissionRecord>(&pointer).unwrap().job_id,
                stale.job_id
            );
        }
        fs::write(&pointer, "{").expect("corrupt pointer");
        assert_eq!(
            load_submission_record(&compose, None).unwrap().job_id,
            newer.job_id
        );
        fs::remove_file(&pointer).expect("missing pointer");
        assert_eq!(
            load_submission_record(&compose, None).unwrap().job_id,
            newer.job_id
        );

        remove_submission_record(&newer).expect("remove latest");
        assert_eq!(
            read_json::<SubmissionRecord>(&pointer).unwrap().job_id,
            sibling.job_id
        );
        assert_eq!(
            load_submission_record(&compose, None).unwrap().job_id,
            older.job_id
        );
        remove_submission_record(&older).expect("remove previous");
        write_json(&pointer, &newer).expect("dangling pointer");
        assert!(load_submission_record(&compose, None).is_err());
        assert!(load_submission_record_optional(&compose, None).is_none());
        assert_eq!(
            load_submission_record(&compose, Some("204"))
                .unwrap()
                .job_id,
            run.job_id
        );
    }

    #[test]
    fn scoped_selection_project_protection_includes_siblings_and_fails_on_incomplete_records() {
        let tmp = tempfile::tempdir().expect("project");
        let root = tmp.path();
        fs::create_dir(root.join(".git")).expect("git root");
        let spec = root.join("first/compose.yaml");
        let sibling = root.join("first/sibling.yaml");
        let remote = root.join("second/compose.yaml");
        for path in [&spec, &remote] {
            fs::create_dir_all(path.parent().unwrap()).expect("spec dir");
        }
        for record in [
            tracked_record(&spec, "501", 10, "main"),
            tracked_record(&sibling, "502", 11, "run"),
            tracked_record(&remote, "503", 12, "notebook"),
        ] {
            write_submission_record(&record).expect("write record");
        }
        let ids = scan_project_records(&spec)
            .unwrap()
            .into_iter()
            .map(|record| record.job_id)
            .collect::<BTreeSet<_>>();
        assert_eq!(
            ids,
            BTreeSet::from(["501".into(), "502".into(), "503".into()])
        );
        assert!(
            find_submission_record_by_id(&spec, root, "504")
                .unwrap()
                .is_none()
        );
        assert_eq!(
            find_submission_record_by_id(&spec, root, "503")
                .unwrap()
                .unwrap()
                .kind,
            SubmissionKind::Notebook
        );
        write_json(
            &jobs_dir_for(&remote).join("504.json"),
            &tracked_record(&remote, "505", 13, "main"),
        )
        .expect("record with mismatched id");
        assert!(scan_project_records(&spec).is_err());
        assert!(find_submission_record_by_id(&spec, root, "504").is_err());
        assert_eq!(scan_job_inventory(root, false).unwrap().jobs.len(), 3);
    }

    #[test]
    fn scan_inventory_recursive_skips_git_and_target() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        fs::create_dir_all(tmpdir.path().join(".git/objects")).expect("git");
        fs::create_dir_all(tmpdir.path().join("target/debug")).expect("target");
        fs::create_dir_all(
            tmpdir
                .path()
                .join(format!("{}/jobs", tracked_paths::METADATA_DIR_NAME)),
        )
        .expect("meta");
        let mut roots = Vec::new();
        visit_metadata_roots(tmpdir.path(), ScanMode::Inventory, &mut |root| {
            roots.push(root.to_path_buf());
            Ok(())
        })
        .expect("scan");
        assert_eq!(
            roots,
            [tmpdir.path().join(tracked_paths::METADATA_DIR_NAME)]
        );
    }

    fn record_json(job_id: &str, schema_version: u32) -> serde_json::Value {
        serde_json::json!({
            "schema_version": schema_version,
            "backend": "slurm",
            "kind": "main",
            "job_id": job_id,
            "submitted_at": 0,
            "compose_file": "/tmp/p/compose.yaml",
            "submit_dir": "/tmp/p",
            "script_path": "/tmp/p/run.sbatch",
            "cache_dir": "/tmp/cache",
            "batch_log": "/tmp/p/logs/x.out",
            "service_logs": {}
        })
    }

    #[test]
    fn validate_submission_record_rejects_empty_job_id() {
        let record: SubmissionRecord =
            serde_json::from_value(record_json("   ", SUBMISSION_SCHEMA_VERSION))
                .expect("deserialize record");
        let err = validate_submission_record(record, Path::new("/tmp/p/x.json")).unwrap_err();
        assert!(
            err.to_string().contains("has an empty job id"),
            "got: {err}"
        );
    }

    #[test]
    fn validate_submission_record_rejects_non_component_job_ids() {
        for job_id in ["../outside", "nested/job", ".", ".."] {
            let record: SubmissionRecord =
                serde_json::from_value(record_json(job_id, SUBMISSION_SCHEMA_VERSION))
                    .expect("deserialize record");
            let err = validate_submission_record(record, Path::new("/tmp/p/x.json"))
                .expect_err("unsafe job id must be rejected");
            assert!(
                err.to_string().contains("safe path component"),
                "job id {job_id:?}: {err}"
            );
        }
    }

    #[test]
    fn validate_submission_record_rejects_future_schema_version() {
        let record: SubmissionRecord =
            serde_json::from_value(record_json("12345", SUBMISSION_SCHEMA_VERSION + 1))
                .expect("deserialize record");
        let err = validate_submission_record(record, Path::new("/tmp/p/x.json")).unwrap_err();
        assert!(
            err.to_string().contains("uses schema version"),
            "got: {err}"
        );
        assert!(
            err.to_string().contains("please upgrade hpc-compose"),
            "got: {err}"
        );
    }

    #[test]
    fn validate_submission_record_accepts_current_schema_and_nonempty_job_id() {
        let record: SubmissionRecord =
            serde_json::from_value(record_json("12345", SUBMISSION_SCHEMA_VERSION))
                .expect("deserialize record");
        let ok = validate_submission_record(record, Path::new("/tmp/p/x.json"))
            .expect("valid record accepted");
        assert_eq!(ok.job_id, "12345");
    }

    #[test]
    fn scheduler_job_id_reuse_never_replaces_a_different_canonical_record() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let original = tracked_record(&compose, "11111", 10, "main");
        write_submission_record(&original).expect("original record");

        let record_path = jobs_dir_for(&compose).join("11111.json");
        let record_before = fs::read(&record_path).expect("record before");

        let mut reused = original.clone();
        reused.submitted_at = 20;
        reused.config_snapshot_yaml = Some("services:\n  changed: {}\n".to_string());
        let error = write_submission_record(&reused)
            .expect_err("a reused scheduler id must not overwrite its canonical record");
        assert!(
            error.to_string().contains("already tracked"),
            "unexpected error: {error:#}"
        );
        assert_eq!(fs::read(&record_path).expect("record after"), record_before);

        let canonical = load_submission_record(&compose, Some("11111")).expect("canonical record");
        assert_eq!(canonical.submitted_at, 10);
    }

    #[test]
    fn latest_pointer_repair_and_direct_removal_share_the_stable_lock() {
        use std::sync::mpsc;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        write_submission_record(&tracked_record(&compose, "11111", 10, "main")).expect("older");
        let newer = tracked_record(&compose, "22222", 20, "main");
        write_submission_record(&newer).expect("newer");
        let latest_path = latest_record_path_for(&compose);
        let latest_lock_path = latest_pointer_lock_path(&latest_path);

        let repair_guard = crate::secure_io::acquire_flock_strict(
            &latest_lock_path,
            crate::secure_io::LockKind::Exclusive,
            Duration::from_secs(1),
        )
        .expect("hold repair lock");
        let (repair_tx, repair_rx) = mpsc::channel();
        let repair_compose = compose.clone();
        let repair = std::thread::spawn(move || {
            repair_tx
                .send(repair_latest_records(&repair_compose))
                .expect("repair result");
        });
        assert!(
            repair_rx.recv_timeout(Duration::from_millis(200)).is_err(),
            "latest-pointer repair must wait for the stable lock"
        );
        drop(repair_guard);
        repair_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("repair completed")
            .expect("repair result");
        repair.join().expect("repair thread");

        let removal_guard = crate::secure_io::acquire_flock_strict(
            &latest_lock_path,
            crate::secure_io::LockKind::Exclusive,
            Duration::from_secs(1),
        )
        .expect("hold removal lock");
        let (remove_tx, remove_rx) = mpsc::channel();
        let remove = std::thread::spawn(move || {
            remove_tx
                .send(remove_submission_record(&newer))
                .expect("remove result");
        });
        assert!(
            remove_rx.recv_timeout(Duration::from_millis(200)).is_err(),
            "direct removal must wait for the stable latest-pointer lock"
        );
        assert!(
            jobs_dir_for(&compose).join("22222.json").exists(),
            "the canonical record must remain until pointer repair can commit"
        );
        drop(removal_guard);
        remove_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("remove completed")
            .expect("remove result");
        remove.join().expect("remove thread");
        let latest = load_submission_record(&compose, None).expect("repaired latest");
        assert_eq!(latest.job_id, "11111");
    }

    #[test]
    fn write_and_direct_remove_reject_unsafe_job_identity() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        let mut record = tracked_record(&compose, "../outside", 10, "main");
        record.submit_dir = tmpdir.path().to_path_buf();

        let err = write_submission_record(&record).expect_err("unsafe id must not be written");
        assert!(
            err.to_string().contains("safe path component"),
            "got: {err}"
        );
        assert!(
            !metadata_root_for(&compose).join("outside.json").exists(),
            "an unsafe id must not escape the jobs directory"
        );

        let sentinel = tmpdir.path().join("outside/sentinel");
        fs::create_dir_all(sentinel.parent().expect("sentinel parent")).expect("sentinel parent");
        fs::write(&sentinel, "keep").expect("sentinel");
        let err = remove_submission_record(&record)
            .expect_err("unsafe id must be rejected at the destructive boundary");
        assert!(
            err.to_string().contains("safe path component"),
            "got: {err}"
        );
        assert!(sentinel.exists(), "outside sentinel must survive");
    }

    #[test]
    fn direct_remove_rejects_a_stale_or_fabricated_record_before_deleting_anything() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let canonical = tracked_record(&compose, "11111", 10, "main");
        write_submission_record(&canonical).expect("record");

        let runtime_root = runtime_job_root_for_record(&canonical);
        fs::create_dir_all(&runtime_root).expect("runtime root");
        let runtime_sentinel = runtime_root.join("keep");
        fs::write(&runtime_sentinel, "keep").expect("runtime sentinel");
        let record_path = jobs_dir_for(&compose).join("11111.json");

        let mut stale = canonical.clone();
        stale.submitted_at += 1;
        let error = remove_submission_record(&stale)
            .expect_err("a stale caller snapshot must not authorize deletion");
        assert!(error.to_string().contains("canonical"), "got: {error:#}");
        assert!(record_path.exists());
        assert!(runtime_sentinel.exists());

        let mut fabricated = canonical.clone();
        fabricated.cache_dir = tmpdir.path().join("fabricated-cache");
        let fabricated_runtime =
            crate::tracked_paths::enroot_runtime_job_dir(&fabricated.cache_dir, "11111");
        fs::create_dir_all(&fabricated_runtime).expect("fabricated runtime");
        let fabricated_sentinel = fabricated_runtime.join("keep");
        fs::write(&fabricated_sentinel, "keep").expect("fabricated sentinel");
        let error = remove_submission_record(&fabricated)
            .expect_err("a fabricated caller snapshot must not authorize deletion");
        assert!(error.to_string().contains("canonical"), "got: {error:#}");
        assert!(record_path.exists());
        assert!(runtime_sentinel.exists());
        assert!(fabricated_sentinel.exists());
    }

    #[cfg(unix)]
    #[test]
    fn direct_remove_commits_the_record_only_after_owned_paths_are_removed() {
        use std::os::unix::fs::PermissionsExt;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let mut record = tracked_record(&compose, "11111", 10, "main");
        record.cache_dir = tmpdir.path().join("cache");
        write_submission_record(&record).expect("record");
        let record_path = jobs_dir_for(&compose).join("11111.json");
        let runtime_cache_job =
            crate::tracked_paths::enroot_runtime_job_dir(&record.cache_dir, "11111");
        fs::create_dir_all(&runtime_cache_job).expect("runtime cache job");
        let runtime_cache_parent = record
            .cache_dir
            .join(tracked_paths::ENROOT_RUNTIME_DIR_NAME);
        fs::set_permissions(&runtime_cache_parent, fs::Permissions::from_mode(0o500))
            .expect("make runtime cache parent read-only");

        let error = remove_submission_record(&record).expect_err("owned path removal must fail");
        let record_survived = record_path.exists();
        let latest_survived = latest_record_path_for(&compose).exists();
        fs::set_permissions(&runtime_cache_parent, fs::Permissions::from_mode(0o700))
            .expect("restore runtime cache parent");
        assert!(error.to_string().contains("remove"), "got: {error:#}");
        assert!(record_survived, "canonical record must remain retryable");
        assert!(latest_survived, "latest pointer must remain retryable");
    }

    #[cfg(unix)]
    #[test]
    fn direct_remove_rejects_a_symlinked_cache_runtime_parent() {
        use std::os::unix::fs::symlink;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let mut record = tracked_record(&compose, "11111", 10, "main");
        record.cache_dir = tmpdir.path().join("cache");
        write_submission_record(&record).expect("record");

        fs::create_dir(&record.cache_dir).expect("cache root");
        let outside_runtime = tmpdir.path().join("outside-runtime");
        let outside_job = outside_runtime.join("11111");
        fs::create_dir_all(&outside_job).expect("outside job");
        let sentinel = outside_job.join("keep");
        fs::write(&sentinel, "keep").expect("outside sentinel");
        symlink(
            &outside_runtime,
            record
                .cache_dir
                .join(tracked_paths::ENROOT_RUNTIME_DIR_NAME),
        )
        .expect("runtime parent symlink");

        let error = remove_submission_record(&record)
            .expect_err("a managed runtime-parent symlink must fail closed");
        assert!(error.to_string().contains("runtime"), "got: {error:#}");
        assert!(
            sentinel.exists(),
            "removal must not follow the parent symlink"
        );
        assert!(jobs_dir_for(&compose).join("11111.json").exists());
    }

    #[cfg(unix)]
    #[test]
    fn managed_metadata_and_jobs_directory_symlinks_fail_closed() {
        use std::os::unix::fs::symlink;

        let metadata_case = tempfile::tempdir().expect("metadata case");
        let compose = metadata_case.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let outside_metadata = metadata_case.path().join("outside-metadata");
        fs::create_dir(&outside_metadata).expect("outside metadata");
        symlink(&outside_metadata, metadata_root_for(&compose)).expect("metadata symlink");
        let error = write_submission_record(&tracked_record(&compose, "11111", 10, "main"))
            .expect_err("metadata symlink must be rejected");
        assert!(
            error.to_string().contains("real directory"),
            "got: {error:#}"
        );
        assert!(!outside_metadata.join("jobs/11111.json").exists());

        let jobs_case = tempfile::tempdir().expect("jobs case");
        let compose = jobs_case.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let metadata_root = metadata_root_for(&compose);
        fs::create_dir(&metadata_root).expect("metadata root");
        let outside_jobs = jobs_case.path().join("outside-jobs");
        fs::create_dir(&outside_jobs).expect("outside jobs");
        symlink(&outside_jobs, jobs_dir_for(&compose)).expect("jobs symlink");
        let error = write_submission_record(&tracked_record(&compose, "22222", 20, "main"))
            .expect_err("jobs symlink must be rejected");
        assert!(
            error.to_string().contains("real directory"),
            "got: {error:#}"
        );
        assert!(!outside_jobs.join("22222.json").exists());
    }

    #[test]
    fn write_submission_record_with_script_bytes_seals_0600_and_validates_script_sha256() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let mut record = tracked_record(&compose, "33333", 30, "main");
        let script_bytes = b"#!/bin/bash\nexport SECRET_TOKEN=topsecret\n";
        record.script_sha256 = Some(super::super::file_digest::sha256_bytes(script_bytes));
        record.archived_script_path = Some(jobs_dir_for(&compose).join("33333.sbatch"));

        write_submission_record_with_script_bytes(&record, Some(script_bytes))
            .expect("write record with bytes");
        let loaded = load_submission_record(&compose, Some("33333")).expect("reload record");
        let archived = loaded
            .archived_script_path
            .as_ref()
            .expect("archived_script_path populated");
        assert_eq!(fs::read(archived).expect("read archived"), script_bytes);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(archived).expect("meta").permissions().mode() & 0o777;
            assert_eq!(
                mode, 0o600,
                "archived script must be mode 0600, got {mode:o}"
            );
        }

        // Malformed / non-ASCII script_sha256 must be rejected on load.
        let mut bad = loaded;
        bad.job_id = "bad-sha".to_string();
        bad.script_sha256 = Some("éééééééééééé".to_string());
        let bad_path = jobs_dir_for(&compose).join("bad-sha.json");
        crate::job::metadata_io::write_json(&bad_path, &bad).expect("write bad json");
        let err = load_submission_record(&compose, Some("bad-sha"))
            .expect_err("invalid sha256 must fail");
        assert!(
            err.to_string().contains("script_sha256"),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn validate_job_id_component_rejects_control_characters() {
        let dummy = Path::new("/tmp/jobs");
        assert!(validate_job_id_component("12345", dummy).is_ok());
        assert!(validate_job_id_component("job_12-34.5", dummy).is_ok());
        for bad in ["123\x1b[31m", "123\n456", "123\r456", "123\t456", "123\x00"] {
            assert!(
                validate_job_id_component(bad, dummy).is_err(),
                "control-char job_id {bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn is_regular_file_within_boundary_rejects_dirs_outside_and_fifos() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("archive");
        let outside = tmpdir.path().join("outside");
        fs::create_dir_all(&root).expect("archive");
        fs::create_dir_all(&outside).expect("outside");
        let regular = root.join("ok.json");
        let external = outside.join("secret.json");
        fs::write(&regular, "{}").expect("regular");
        fs::write(&external, "{}").expect("external");

        assert!(is_regular_file_within_boundary(&regular, Some(&root)));
        assert!(is_regular_file_within_boundary(&regular, None));
        assert!(!is_regular_file_within_boundary(&root, Some(&root)));
        assert!(!is_regular_file_within_boundary(&external, Some(&root)));

        #[cfg(unix)]
        {
            use std::ffi::CString;
            use std::os::unix::ffi::OsStrExt;
            use std::os::unix::fs::symlink;

            let escape = root.join("escape.json");
            symlink(&external, &escape).expect("escape symlink");
            assert!(!is_regular_file_within_boundary(&escape, Some(&root)));

            let fifo = root.join("pipe.jsonl");
            let c_path = CString::new(fifo.as_os_str().as_bytes()).expect("cstring");
            let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
            assert_eq!(rc, 0, "mkfifo");
            assert!(
                !is_regular_file_within_boundary(&fifo, Some(&root)),
                "FIFO must be rejected without opening"
            );
            assert!(!is_regular_file_within_boundary(&fifo, None));
        }
    }

    #[cfg(unix)]
    #[test]
    fn rebase_archive_record_rejects_escaping_compose_symlink_and_resolves_resume_symlinks() {
        use std::os::unix::fs::symlink;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let archive = tmpdir.path().join("archive");
        let outside = tmpdir.path().join("outside.yaml");
        fs::create_dir_all(archive.join(".hpc-compose/jobs")).expect("jobs");
        fs::write(&outside, "secret: true\n").expect("outside");
        symlink(&outside, archive.join("compose.yaml")).expect("escaping compose");
        let rec = tracked_record(&archive.join("compose.yaml"), "7001", 100, "main");
        crate::job::metadata_io::write_json(&archive.join(".hpc-compose/jobs/7001.json"), &rec)
            .expect("write rec");
        let err = load_submission_record_from_archive_root(&archive, Some("7001"))
            .expect_err("escaping compose.yaml symlink must fail archive load");
        assert!(
            err.to_string().contains("escapes archive root"),
            "unexpected err: {err:#}"
        );

        // Valid resume-layout symlink resolves directly to the real file under attempts/1/.
        let job_root = tmpdir.path().join("resumed-job");
        let attempt1 = job_root.join("attempts/1");
        fs::create_dir_all(&attempt1).expect("attempt1");
        let real_events = attempt1.join("events.jsonl");
        fs::write(
            &real_events,
            "{\"seq\":1,\"ts_unix\":1,\"kind\":\"job.started\"}\n",
        )
        .expect("events");
        symlink("attempts/1/events.jsonl", job_root.join("events.jsonl")).expect("latest link");
        let resolved = latest_or_attempt_child_bounded(&job_root, None, "events.jsonl");
        assert_eq!(
            resolved,
            fs::canonicalize(&real_events).expect("canon real events")
        );
        assert!(
            !fs::symlink_metadata(&resolved)
                .expect("meta")
                .file_type()
                .is_symlink()
        );
    }

    #[cfg(unix)]
    #[test]
    fn scan_inventory_recursive_skips_unreadable_directories() {
        use std::os::unix::fs::PermissionsExt;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let readable = tmpdir.path().join("readable");
        let blocked = tmpdir.path().join("blocked");
        fs::create_dir_all(&readable).expect("readable");
        fs::create_dir_all(&blocked).expect("blocked");
        let compose = readable.join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let rec = tracked_record(&compose, "7002", 100, "main");
        write_submission_record(&rec).expect("write rec");

        fs::set_permissions(&blocked, fs::Permissions::from_mode(0o000)).expect("chmod 000");
        let result = scan_job_inventory(tmpdir.path(), false);
        // Restore permissions so tempdir cleanup always succeeds.
        let _ = fs::set_permissions(&blocked, fs::Permissions::from_mode(0o755));

        let scan = result.expect("scan must skip unreadable dirs instead of failing");
        assert!(
            scan.jobs.iter().any(|entry| entry.job_id == "7002"),
            "readable job must still be discovered: {:?}",
            scan.jobs
        );
    }

    #[test]
    fn inventory_marks_latest_independently_for_sibling_compose_files_sharing_metadata_root() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let train = tmpdir.path().join("train.yaml");
        let eval = tmpdir.path().join("eval.yaml");
        fs::write(&train, "services: {}\n").expect("train.yaml");
        fs::write(&eval, "services: {}\n").expect("eval.yaml");

        for rec in [
            tracked_record(&train, "100", 10, "main"),
            tracked_record(&train, "101", 20, "main"),
            tracked_record(&eval, "200", 15, "main"),
            tracked_record(&eval, "201", 25, "main"),
            tracked_record(&train, "300", 12, "run"),
        ] {
            write_submission_record(&rec).expect("write rec");
        }

        let metadata_root = metadata_root_for(&train);
        let entries = build_inventory_entries_for_metadata_root(&metadata_root, None, false, 100)
            .expect("inventory entries");
        let is_latest = |job_id: &str| {
            entries
                .iter()
                .find(|entry| entry.job_id == job_id)
                .unwrap_or_else(|| panic!("missing job {job_id}"))
                .is_latest
        };

        assert!(!is_latest("100"));
        assert!(is_latest("101"));
        assert!(!is_latest("200"));
        assert!(is_latest("201"));
        assert!(is_latest("300"));
    }

    #[cfg(unix)]
    #[test]
    fn latest_or_attempt_child_bounded_returns_outside_sentinel_for_escaping_attempt_symlink() {
        use std::os::unix::fs::symlink;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let archive = tmpdir.path().join("archive");
        let outside = tmpdir.path().join("outside-secret.json");
        fs::write(&outside, "{\"job_status\":\"COMPLETED\"}\n").expect("outside");

        let job_root = archive.join(".hpc-compose/8001");
        let attempt_dir = job_root.join("attempts/2");
        fs::create_dir_all(&attempt_dir).expect("attempt dir");
        symlink(&outside, attempt_dir.join("state.json")).expect("escaping attempt state");

        let resolved = latest_or_attempt_child_bounded(&job_root, Some(&archive), "state.json");
        assert_eq!(resolved, attempt_dir.join(".outside-archive-state.json"));
    }

    #[test]
    fn portable_archive_records_are_skipped_by_workspace_scan_and_loaded_by_archive_root() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

        // Real workspace tracked job.
        let project = tmpdir.path().join("project");
        fs::create_dir_all(&project).expect("project");
        let compose = project.join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let live = tracked_record(&compose, "1001", 100, "main");
        write_submission_record(&live).expect("write live");

        // Portable exported archive with relative paths + bundle-receipt.json + state.json.
        let archive = tmpdir.path().join("exported-bundle");
        let archive_jobs = archive.join(".hpc-compose/jobs");
        let archive_runtime = archive.join(".hpc-compose/9001");
        fs::create_dir_all(&archive_jobs).expect("archive jobs");
        fs::create_dir_all(&archive_runtime).expect("archive runtime");
        fs::write(archive.join("bundle-receipt.json"), "{}\n").expect("receipt");
        let mut portable = tracked_record(&compose, "9001", 200, "main");
        portable.compose_file = PathBuf::from("compose.yaml");
        portable.submit_dir = PathBuf::from(".");
        portable.script_path = PathBuf::from("hpc-compose.sbatch");
        portable.batch_log = PathBuf::from(".hpc-compose/logs/hpc-compose-9001.out");
        portable.config_snapshot_yaml =
            Some("name: portable-train\nslurm:\n  job_name: train-9001\n".into());
        portable.requested_walltime = Some(crate::job::model::RequestedWalltime {
            original: "01:00:00".into(),
            seconds: 3_600,
        });
        fs::write(
            archive_jobs.join("9001.json"),
            serde_json::to_string_pretty(&portable).expect("serialize portable"),
        )
        .expect("write portable");
        fs::write(
            archive_runtime.join("state.json"),
            r#"{"job_status":"COMPLETED","job_started_at":1000,"job_finished_at":1240}"#,
        )
        .expect("write archive state");

        // Workspace scan must discover only the real tracked job (skipping portable archive).
        let workspace = scan_job_inventory(tmpdir.path(), false).expect("workspace scan");
        let workspace_ids: Vec<&str> = workspace.jobs.iter().map(|j| j.job_id.as_str()).collect();
        assert_eq!(workspace_ids, vec!["1001"]);

        // Explicit archive scan reads the portable archive cleanly with local metadata.
        let archived =
            scan_job_inventory_from_archive_root(&archive, false).expect("archive root scan");
        assert_eq!(archived.jobs.len(), 1);
        let entry = &archived.jobs[0];
        assert_eq!(entry.job_id, "9001");
        assert_eq!(entry.display_name.as_deref(), Some("train-9001"));
        assert_eq!(entry.scheduler_state.as_deref(), Some("COMPLETED"));
        assert_eq!(entry.scheduler_terminal, Some(true));
        assert_eq!(entry.wall_elapsed_seconds, Some(240));
        assert_eq!(entry.wall_limit_seconds, Some(3_600));
    }

    #[test]
    fn workspace_scan_enforces_depth_cap_prunes_heavy_dirs_and_honors_gitignore() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
        fs::write(tmpdir.path().join(".gitignore"), "ignored_runs/\n").expect("gitignore");

        let seed = |rel_dir: &str, job_id: &str| {
            let dir = tmpdir.path().join(rel_dir);
            fs::create_dir_all(&dir).expect("mkdir");
            let compose = dir.join("compose.yaml");
            fs::write(&compose, "services: {}\n").expect("compose");
            let rec = tracked_record(&compose, job_id, 50, "main");
            write_submission_record(&rec).expect("write rec");
        };

        // Shallow normal project (depth 1) -> discovered.
        seed("project-ok", "100");
        // Depth 4 boundary -> discovered.
        seed("d1/d2/d3/d4", "104");
        // Deeper than MAX_SCAN_DEPTH (depth 5) -> pruned.
        seed("d1/d2/d3/d4/d5", "105");
        // Heavy data/artifact/output directories -> pruned.
        seed("datasets/exp", "201");
        seed("checkpoints/run1", "202");
        seed("outputs/exp", "203");
        seed("wandb/run1", "204");
        seed(".cache/exp", "205");
        seed(".build/exp", "206");
        seed("paper/figs", "207");
        // .gitignore'd directory -> pruned.
        seed("ignored_runs/exp", "208");

        let scan = scan_job_inventory(tmpdir.path(), false).expect("scan");
        let ids: BTreeSet<&str> = scan.jobs.iter().map(|j| j.job_id.as_str()).collect();
        assert!(
            ids.contains("100"),
            "shallow project must be found: {ids:?}"
        );
        assert!(
            ids.contains("104"),
            "depth-4 project must be found: {ids:?}"
        );
        for pruned in [
            "105", "201", "202", "203", "204", "205", "206", "207", "208",
        ] {
            assert!(
                !ids.contains(pruned),
                "job {pruned} in pruned/deep dir must not be scanned: {ids:?}"
            );
        }

        // Unrooted cwd (no .git ancestor) also caps traversal depth.
        let unrooted = tempfile::tempdir().expect("unrooted");
        let deep_dir = unrooted.path().join("a/b/c/d/e/f");
        fs::create_dir_all(&deep_dir).expect("deep");
        let deep_compose = deep_dir.join("compose.yaml");
        fs::write(&deep_compose, "services: {}\n").expect("compose");
        write_submission_record(&tracked_record(&deep_compose, "999", 50, "main"))
            .expect("write deep");
        let unrooted_scan = scan_job_inventory(unrooted.path(), false).expect("unrooted scan");
        assert!(
            unrooted_scan.jobs.is_empty(),
            "unrooted scan must respect depth cap: {:?}",
            unrooted_scan.jobs
        );
    }

    #[test]
    fn fast_latest_record_uses_index_and_latest_pointer_and_explains_missing_compose() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        let sibling = tmp.path().join("other.yaml");
        let missing = tmp.path().join("nonexistent.yaml");

        // CLI-22: when no compose file exists and no metadata exists, do not
        // misadvise running `hpc-compose up`.
        let missing_err = load_latest_submission_record(&missing, Some(SubmissionKind::Main))
            .expect_err("missing compose");
        assert!(
            missing_err.to_string().contains("no compose file at "),
            "{missing_err:#}"
        );
        assert!(
            !missing_err.to_string().contains("hpc-compose up"),
            "{missing_err:#}"
        );

        fs::write(&compose, "services: {}\n").expect("compose");
        fs::write(&sibling, "services: {}\n").expect("sibling");
        for i in 1..=25u64 {
            let rec = tracked_record(&compose, &format!("{}", 1000 + i), i, "main");
            write_submission_record(&rec).expect("write record");
        }
        let sib = tracked_record(&sibling, "2001", 30, "main");
        write_submission_record(&sib).expect("write sibling");

        let meta_root = metadata_root_for(&compose);
        // Fast path 1: per-file index finds compose's newest even after sibling
        // overwrote directory-wide `latest.json`.
        let fast = fast_latest_record_for_primary(&meta_root, &compose, Some(SubmissionKind::Main))
            .expect("fast index hit for compose");
        assert_eq!(fast.job_id, "1025");

        // Fast path 2: deleting `latest-index.json` falls back to `latest.json`
        // for the sibling compose file without scanning all records.
        fs::remove_file(meta_root.join(LATEST_INDEX_FILE_NAME)).expect("remove index");
        let fast_sib =
            fast_latest_record_for_primary(&meta_root, &sibling, Some(SubmissionKind::Main))
                .expect("fast latest.json hit for sibling");
        assert_eq!(fast_sib.job_id, "2001");

        // And `latest_record_for_primary` still finds compose's newest via scan fallback.
        let via_fallback = load_submission_record(&compose, None).expect("fallback scan");
        assert_eq!(via_fallback.job_id, "1025");
    }

    #[test]
    fn protection_scan_walks_heuristic_and_gitignored_dirs_and_errors_at_depth_cap() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        fs::create_dir_all(tmp.path().join(".git")).expect("git root");
        fs::write(tmp.path().join(".gitignore"), "ignored_runs/\n").expect("gitignore");

        let seed = |rel_dir: &str, job_id: &str| {
            let dir = tmp.path().join(rel_dir);
            fs::create_dir_all(&dir).expect("mkdir");
            let compose = dir.join("compose.yaml");
            fs::write(&compose, "services: {}\n").expect("compose");
            let rec = tracked_record(&compose, job_id, 50, "main");
            write_submission_record(&rec).expect("write rec");
            compose
        };

        let main_spec = seed("project", "100");
        seed("outputs/exp", "201");
        seed("paper/exp", "202");
        seed("wandb/exp", "203");
        seed("datasets/exp", "204");
        seed("checkpoints/exp", "205");
        seed("ignored_runs/exp", "206");
        seed("data-pipeline", "207");
        seed("database", "208");

        // Inventory scan keeps pruning exact heavy/ignored dirs, while
        // preserving legitimate project names such as `data-pipeline`/`database`.
        let inv = scan_job_inventory(tmp.path(), false).expect("inventory scan");
        let inv_ids: BTreeSet<&str> = inv.jobs.iter().map(|j| j.job_id.as_str()).collect();
        assert!(inv_ids.contains("100"));
        assert!(inv_ids.contains("207"), "data-pipeline must not be pruned");
        assert!(inv_ids.contains("208"), "database must not be pruned");
        for pruned in ["201", "202", "203", "204", "205", "206"] {
            assert!(
                !inv_ids.contains(pruned),
                "inventory should still prune {pruned}: {inv_ids:?}"
            );
        }

        // Protection scan must discover every tracked submission, including
        // those under heuristic and .gitignore'd directories.
        let protected_ids: BTreeSet<String> = scan_project_records(&main_spec)
            .expect("protection scan")
            .into_iter()
            .map(|rec| rec.job_id)
            .collect();
        for id in [
            "100", "201", "202", "203", "204", "205", "206", "207", "208",
        ] {
            assert!(
                protected_ids.contains(id),
                "protection scan missed {id}: {protected_ids:?}"
            );
        }

        // Reaching MAX_SCAN_DEPTH with a non-pruned deeper directory must fail
        // explicitly in Protection mode rather than silently truncating.
        fs::create_dir_all(tmp.path().join("d1/d2/d3/d4/d5")).expect("deep tree");
        let err = scan_project_records(&main_spec)
            .expect_err("protection scan must error instead of truncating at MAX_SCAN_DEPTH");
        assert!(
            err.to_string().contains("maximum directory depth"),
            "unexpected err: {err:#}"
        );
    }

    #[test]
    fn latest_index_rebuilds_all_kinds_so_kind_agnostic_lookup_never_returns_older_run() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");

        // Seed a newer Main record, then delete `latest-index.json` to simulate
        // a pre-existing `.hpc-compose/` directory created before the index.
        let main_rec = tracked_record(&compose, "5001", 200, "main");
        write_submission_record(&main_rec).expect("write main");
        let meta_root = metadata_root_for(&compose);
        fs::remove_file(meta_root.join(LATEST_INDEX_FILE_NAME)).expect("remove index");

        // Writing an older Run record must rebuild a complete index spanning
        // Main + Run + Notebook instead of seeding a Run-only partial index.
        let run_rec = tracked_record(&compose, "5002", 100, "run");
        write_submission_record(&run_rec).expect("write run");

        let fast_any =
            fast_latest_record_for_primary(&meta_root, &compose, None).expect("complete index hit");
        assert_eq!(fast_any.job_id, "5001");
        assert_eq!(fast_any.kind, SubmissionKind::Main);

        let loaded = load_submission_record(&compose, None).expect("load latest");
        assert_eq!(loaded.job_id, "5001");

        // A hand-written legacy/incomplete index without `complete: true` must
        // never fool `fast_latest_record_for_primary(..., None)`.
        let jobs_dir = meta_root.join(tracked_paths::JOBS_DIR_NAME);
        let (secs, nanos) = path_mtime_stamp(&jobs_dir).expect("mtime");
        write_json(
            &meta_root.join(LATEST_INDEX_FILE_NAME),
            &serde_json::json!({
                "schema_version": LATEST_INDEX_SCHEMA_VERSION,
                "jobs_dir_mtime_secs": secs,
                "jobs_dir_mtime_nanos": nanos,
                "entries": { "run:compose.yaml": "5002" }
            }),
        )
        .expect("write partial legacy index");
        assert!(
            fast_latest_record_for_primary(&meta_root, &compose, None).is_none(),
            "incomplete legacy index must be ignored"
        );
        assert_eq!(
            load_submission_record(&compose, None)
                .expect("scan fallback")
                .job_id,
            "5001"
        );
    }

    #[test]
    fn custom_runtime_root_with_stray_state_file_persists_under_per_job_child_and_preserves_flat_archives()
     {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let custom_runtime = tmp.path().join("shared-runtime");
        fs::create_dir_all(&custom_runtime).expect("runtime root");
        // Stray state.json/metrics directly in custom runtime_root (no record.json).
        fs::write(
            custom_runtime.join(tracked_paths::STATE_FILE_NAME),
            "{\"job_status\":\"COMPLETED\"}\n",
        )
        .expect("stray state");
        fs::create_dir_all(custom_runtime.join(tracked_paths::METRICS_DIR_NAME))
            .expect("stray metrics");

        let mut live = tracked_record(&compose, "77701", 300, "main");
        live.runtime_root = Some(custom_runtime.clone());
        assert_eq!(
            runtime_job_root_for_record(&live),
            custom_runtime.join("77701")
        );
        write_submission_record(&live)
            .expect("live write with stray files in custom runtime_root must succeed");
        remove_submission_record(&live).expect("live removal must not delete custom runtime_root");
        assert!(
            custom_runtime.is_dir(),
            "removal must never delete the shared runtime_root directory"
        );

        // Flat single-job archive (with `record.json` + `state.json`) still resolves flat.
        let archive_dir = tmp.path().join("flat-archive");
        fs::create_dir_all(&archive_dir).expect("archive");
        let mut archived = tracked_record(&archive_dir.join("compose.yaml"), "77702", 400, "main");
        archived.runtime_root = Some(archive_dir.clone());
        write_json(&archive_dir.join("record.json"), &archived).expect("archive record");
        fs::write(
            archive_dir.join(tracked_paths::STATE_FILE_NAME),
            "{\"job_status\":\"COMPLETED\"}\n",
        )
        .expect("archive state");
        assert_eq!(runtime_job_root_for_record(&archived), archive_dir);
    }

    #[test]
    fn archive_root_scan_find_rebase_and_validation_cover_corrupt_duplicates_symlinks_and_flat_dirs()
     {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let outside = tempfile::tempdir().expect("outside");

        // canonical_archive_root: missing path & regular file rejected; dir accepted
        assert!(canonical_archive_root(&tmp.path().join("missing")).is_err());
        let plain_file = tmp.path().join("file.txt");
        fs::write(&plain_file, b"hi").expect("file");
        assert!(canonical_archive_root(&plain_file).is_err());

        // Build multi-layout archive root with:
        // - .hpc-compose/jobs/101.json (valid, submitted_at=100)
        // - .hpc-compose/jobs/corrupt.json (corrupt JSON -> skipped)
        // - jobs/101.json (duplicate job_id -> deduped)
        // - jobs/102.json (valid, submitted_at=300)
        // - sub103/record.json (valid, submitted_at=200)
        // - sub_bad/record.json (corrupt JSON -> skipped)
        let archive = tmp.path().join("archive");
        let meta_jobs = archive.join(".hpc-compose/jobs");
        let direct_jobs = archive.join("jobs");
        let sub103 = archive.join("sub103");
        let sub_bad = archive.join("sub_bad");
        fs::create_dir_all(&meta_jobs).expect("meta_jobs");
        fs::create_dir_all(&direct_jobs).expect("direct_jobs");
        fs::create_dir_all(&sub103).expect("sub103");
        fs::create_dir_all(&sub_bad).expect("sub_bad");

        let r101 = tracked_record(&archive.join("compose.yaml"), "101", 100, "main");
        let r102 = tracked_record(&archive.join("compose.yaml"), "102", 300, "main");
        let mut r103 = tracked_record(&archive.join("compose.yaml"), "103", 200, "main");
        r103.service_logs
            .insert("api".into(), PathBuf::from("/orig/logs/api.log"));
        r103.batch_log = PathBuf::from("/orig/hpc-compose-103.out");

        write_json(&meta_jobs.join("101.json"), &r101).expect("w101");
        fs::write(meta_jobs.join("corrupt.json"), "{bad json").expect("corrupt");
        write_json(&direct_jobs.join("101.json"), &r101).expect("dup101");
        write_json(&direct_jobs.join("102.json"), &r102).expect("w102");
        write_json(&sub103.join("record.json"), &r103).expect("w103");
        fs::write(sub_bad.join("record.json"), "{bad json").expect("corrupt sub");

        #[cfg(unix)]
        {
            let outside_sub = outside.path().join("escaped");
            fs::create_dir_all(&outside_sub).expect("outside_sub");
            write_json(&outside_sub.join("record.json"), &r101).expect("outside rec");
            std::os::unix::fs::symlink(&outside_sub, archive.join("escaped_sub"))
                .expect("symlink sub");
        }

        let canonical = canonical_archive_root(&archive).expect("canonical");

        // read_validated_archive_record: mismatched expected_job_id, dir instead of file, escaping symlink
        let err =
            read_validated_archive_record(&canonical, &meta_jobs.join("101.json"), Some("999"))
                .expect_err("mismatched job_id must fail");
        assert!(
            format!("{err:#}").contains("not requested job '999'"),
            "{err:#}"
        );
        assert!(read_validated_archive_record(&canonical, &sub103, None).is_err());
        #[cfg(unix)]
        {
            let outside_rec = outside.path().join("escape.json");
            write_json(&outside_rec, &r101).expect("outside rec");
            let sym_rec = meta_jobs.join("escape_sym.json");
            std::os::unix::fs::symlink(&outside_rec, &sym_rec).expect("sym rec");
            assert!(read_validated_archive_record(&canonical, &sym_rec, None).is_err());
        }

        // scan_submission_records_from_archive_root skips corrupt, escaping symlinks, and dedupes 101
        let scanned = scan_submission_records_from_archive_root(&archive).expect("scan archive");
        let ids: BTreeSet<String> = scanned.iter().map(|r| r.job_id.clone()).collect();
        assert_eq!(
            ids,
            BTreeSet::from(["101".to_string(), "102".to_string(), "103".to_string()])
        );

        // find_archive_record(None) sorts by submitted_at descending -> picks 102 (submitted_at=300)
        let (_, newest) = find_archive_record(&canonical, None).expect("find newest");
        assert_eq!(newest.job_id, "102");

        // find_archive_record(Some("missing")) fails
        assert!(find_archive_record(&canonical, Some("missing")).is_err());

        // load_submission_records_from_archive_root loads multiple requested IDs
        let multi = load_submission_records_from_archive_root(
            &archive,
            &["101".to_string(), "102".to_string()],
        )
        .expect("load multi");
        assert_eq!(multi.len(), 2);

        // archive_record_path_for_entry resolves each layout and falls back to .hpc-compose/jobs/<id>.json
        assert_eq!(
            archive_record_path_for_entry(&canonical, "101"),
            canonical.join(".hpc-compose/jobs/101.json")
        );
        assert_eq!(
            archive_record_path_for_entry(&canonical, "102"),
            canonical.join("jobs/102.json")
        );
        assert_eq!(
            archive_record_path_for_entry(&canonical, "999"),
            canonical.join(".hpc-compose/jobs/999.json")
        );

        // Flat single-job archive dir (record.json + state.json at root)
        let flat = tmp.path().join("flat");
        fs::create_dir_all(&flat).expect("mkdir flat");
        assert!(!is_flat_single_job_archive_dir(&flat));
        let r_flat = tracked_record(&flat.join("compose.yaml"), "201", 500, "main");
        write_json(&flat.join("record.json"), &r_flat).expect("flat record");
        assert!(!is_flat_single_job_archive_dir(&flat));
        fs::write(flat.join(tracked_paths::STATE_FILE_NAME), "{}").expect("flat state");
        assert!(is_flat_single_job_archive_dir(&flat));

        let flat_canon = canonical_archive_root(&flat).expect("flat canon");
        assert_eq!(
            archive_record_path_for_entry(&flat_canon, "201"),
            flat_canon.join("record.json")
        );
        // find_archive_record with non-matching job_id against flat record.json fails
        assert!(find_archive_record(&flat_canon, Some("other")).is_err());
        let (flat_rec_path, flat_rec) =
            find_archive_record(&flat_canon, Some("201")).expect("find flat 201");
        let rebased_flat =
            rebase_archive_record(&flat_canon, &flat_rec_path, flat_rec).expect("rebase flat");
        assert_eq!(
            rebased_flat.runtime_root.as_deref(),
            Some(flat_canon.as_path())
        );

        // scan_submission_records_from_archive_root falls back to flat single record
        let flat_scanned = scan_submission_records_from_archive_root(&flat).expect("scan flat");
        assert_eq!(flat_scanned.len(), 1);
        assert_eq!(flat_scanned[0].job_id, "201");

        // Empty archive dir fails find_archive_record
        let empty_arch = tmp.path().join("empty-arch");
        fs::create_dir_all(&empty_arch).expect("empty arch");
        let empty_canon = canonical_archive_root(&empty_arch).expect("empty canon");
        assert!(find_archive_record(&empty_canon, None).is_err());
    }

    #[test]
    fn latest_index_handles_corrupt_index_run_notebook_fast_paths_stale_fallback_and_older_writes()
    {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let meta = metadata_root_for(&compose);

        // Write newer main (200), then older main (100): older write must NOT clobber newer in index
        let newer = tracked_record(&compose, "302", 200, "main");
        let older = tracked_record(&compose, "301", 100, "main");
        write_submission_record(&newer).expect("write newer");
        write_submission_record(&older).expect("write older");
        let fast_main = fast_latest_record_for_primary(&meta, &compose, Some(SubmissionKind::Main))
            .expect("fast main");
        assert_eq!(fast_main.job_id, "302");

        // Run and Notebook fast paths via index
        let run_rec = tracked_record(&compose, "303", 250, "run");
        let nb_rec = tracked_record(&compose, "304", 260, "notebook");
        write_submission_record(&run_rec).expect("write run");
        write_submission_record(&nb_rec).expect("write nb");
        assert_eq!(
            fast_latest_record_for_primary(&meta, &compose, Some(SubmissionKind::Run))
                .expect("fast run")
                .job_id,
            "303"
        );
        assert_eq!(
            fast_latest_record_for_primary(&meta, &compose, Some(SubmissionKind::Notebook))
                .expect("fast notebook")
                .job_id,
            "304"
        );
        assert_eq!(
            fast_latest_record_for_primary(&meta, &compose, None)
                .expect("fast any")
                .job_id,
            "304"
        );

        // Corrupt index file falls back to latest*.json pointer on read when fresh,
        // and returns None (falling back to full scan) when latest*.json is older than jobs/
        let index_path = meta.join(LATEST_INDEX_FILE_NAME);
        fs::write(&index_path, "{corrupt json").expect("corrupt index");
        let recovered_nb =
            fast_latest_record_for_primary(&meta, &compose, Some(SubmissionKind::Notebook));
        assert_eq!(recovered_nb.map(|r| r.job_id), Some("304".to_string()));
        // latest-run.json was written before 304.json updated jobs/ mtime, so fast-path skips it
        // and latest_record_for_primary recovers via full scan.
        let scanned_run = latest_record_for_primary(&compose, Some(SubmissionKind::Run))
            .expect("scan run")
            .expect("some run");
        assert_eq!(scanned_run.job_id, "303");
        // update_latest_index_for_written_record with mismatched pre_write mtime rebuilds index completely
        let newer_run = tracked_record(&compose, "305", 300, "run");
        write_json(&meta.join("jobs/305.json"), &newer_run).expect("raw write 305");
        update_latest_index_for_written_record(&meta, &newer_run, Some((0, 0)));
        assert_eq!(
            fast_latest_record_for_primary(&meta, &compose, Some(SubmissionKind::Run))
                .expect("rebuilt run")
                .job_id,
            "305"
        );

        // rebuild_complete_latest_index_locked with empty slice removes stale index file
        assert!(index_path.is_file());
        rebuild_complete_latest_index_locked(&meta, &[]);
        assert!(!index_path.exists());
    }

    #[test]
    fn wildcard_segment_matches_and_scan_mode_and_validate_direct_job_child_cover_edge_cases() {
        // wildcard_segment_matches: exact, prefix, suffix, a**b, multi-wildcard
        assert!(wildcard_segment_matches("exact", "exact"));
        assert!(!wildcard_segment_matches("exact", "other"));
        assert!(wildcard_segment_matches("pre*", "prefix_ok"));
        assert!(!wildcard_segment_matches("pre*", "nope"));
        assert!(wildcard_segment_matches("*suf", "my_suf"));
        assert!(!wildcard_segment_matches("*suf", "my_suf_x"));
        assert!(wildcard_segment_matches("a**b", "ab"));
        assert!(wildcard_segment_matches("a**b", "a_mid_b"));
        assert!(!wildcard_segment_matches("a**b", "a_mid_c"));
        assert!(wildcard_segment_matches("a*b*c*d", "a1b2c3d"));
        assert!(!wildcard_segment_matches("a*b*c*d", "a1x2c3d"));

        // scan_job_records_with_paths: dir & symlink under Protection vs Inventory
        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let meta = metadata_root_for(&compose);
        let jobs = meta.join(tracked_paths::JOBS_DIR_NAME);
        fs::create_dir_all(&jobs).expect("mkdir jobs");
        fs::create_dir_all(jobs.join("dir_as_record.json")).expect("dir.json");
        #[cfg(unix)]
        {
            let target = tmp.path().join("real.json");
            fs::write(&target, "{}").expect("target");
            std::os::unix::fs::symlink(&target, jobs.join("sym_as_record.json")).expect("sym.json");
        }
        let inv = scan_job_records_with_paths(&meta, ScanMode::Inventory).expect("inv ok");
        assert!(inv.records.is_empty());
        assert!(!inv.unreadable.is_empty());
        assert!(scan_job_records_with_paths(&meta, ScanMode::Protection).is_err());

        // validate_direct_job_child
        let rec_path = tmp.path().join("record.json");
        let parent = tmp.path().join("runtime");
        validate_direct_job_child("runtime", &parent.join("42"), &parent, "42", &rec_path)
            .expect("direct child ok");
        assert!(
            validate_direct_job_child("runtime", Path::new("rel/42"), &parent, "42", &rec_path)
                .is_err()
        );
        assert!(
            validate_direct_job_child(
                "runtime",
                &parent.join("42"),
                Path::new("rel"),
                "42",
                &rec_path
            )
            .is_err()
        );
        assert!(
            validate_direct_job_child("runtime", &parent.join("sub/42"), &parent, "42", &rec_path)
                .is_err()
        );
        assert!(
            validate_direct_job_child("runtime", &parent.join("99"), &parent, "42", &rec_path)
                .is_err()
        );
    }

    #[test]
    fn inventory_helpers_protected_images_repo_lookup_and_display_name_extraction() {
        // derive_local_inventory_status
        assert_eq!(derive_local_inventory_status(None), (None, None, None));
        let completed = LocalStateBrief {
            job_status: Some("completed+ extra".into()),
            lifecycle: None,
            job_exit_code: None,
            job_started_at: Some(100),
            job_finished_at: Some(145),
        };
        assert_eq!(
            derive_local_inventory_status(Some(&completed)),
            (Some("COMPLETED".into()), Some(true), Some(45))
        );
        let exit_zero = LocalStateBrief {
            job_status: None,
            lifecycle: None,
            job_exit_code: Some(0),
            job_started_at: None,
            job_finished_at: None,
        };
        assert_eq!(
            derive_local_inventory_status(Some(&exit_zero)),
            (Some("COMPLETED".into()), Some(true), None)
        );
        let exit_fail = LocalStateBrief {
            job_status: None,
            lifecycle: None,
            job_exit_code: Some(2),
            job_started_at: None,
            job_finished_at: None,
        };
        assert_eq!(
            derive_local_inventory_status(Some(&exit_fail)),
            (Some("FAILED".into()), Some(true), None)
        );
        let running = LocalStateBrief {
            job_status: Some("running".into()),
            lifecycle: Some("active".into()),
            job_exit_code: None,
            job_started_at: Some(100),
            job_finished_at: None,
        };
        assert_eq!(
            derive_local_inventory_status(Some(&running)),
            (Some("RUNNING".into()), Some(false), None)
        );
        for (raw, expected_token) in [
            ("OOM", "OOM"),
            ("LAUNCH_FAILED", "LAUNCH_FAILED"),
            ("RECONFIG_FAIL", "RECONFIG_FAIL"),
            ("REVOKED", "REVOKED"),
            ("CANCELLED+ by 42", "CANCELLED"),
        ] {
            let terminal_brief = LocalStateBrief {
                job_status: Some(raw.into()),
                lifecycle: None,
                job_exit_code: None,
                job_started_at: None,
                job_finished_at: None,
            };
            assert_eq!(
                derive_local_inventory_status(Some(&terminal_brief)),
                (Some(expected_token.into()), Some(true), None),
                "expected {raw:?} to classify as terminal via JobState::parse"
            );
        }

        // compare_records: orders by submitted_at then job_id
        let mk_inv = |job_id: &str, submitted_at: u64| JobInventoryEntry {
            compose_file: PathBuf::from("/tmp/compose.yaml"),
            compose_metadata_root: PathBuf::from("/tmp/.hpc-compose"),
            job_id: job_id.to_string(),
            kind: SubmissionKind::Main,
            is_latest: false,
            submitted_at,
            age_seconds: 0,
            submit_dir: PathBuf::from("/tmp"),
            record_path: PathBuf::from("/tmp/.hpc-compose/jobs/1.json"),
            runtime_job_root: PathBuf::from("/tmp/.hpc-compose/1"),
            runtime_job_root_present: false,
            legacy_runtime_job_root: PathBuf::from("/tmp/.hpc-compose/1"),
            legacy_runtime_job_root_present: false,
            runtime_cache_dir: PathBuf::from("/tmp/cache"),
            runtime_cache_dir_present: false,
            batch_log: PathBuf::from("/tmp/out"),
            batch_log_managed: false,
            disk_usage_bytes: None,
            archived_script_path: None,
            lineage: None,
            scheduler_state: None,
            scheduler_terminal: None,
            attention: None,
            freshness: None,
            display_name: None,
            active_phase: None,
            wall_elapsed_seconds: None,
            wall_limit_seconds: None,
            services: Vec::new(),
            telemetry: None,
            failure: None,
        };
        assert_eq!(
            compare_records(&mk_inv("1", 100), &mk_inv("2", 200)),
            Ordering::Less
        );
        assert_eq!(
            compare_records(&mk_inv("10", 100), &mk_inv("20", 100)),
            Ordering::Less
        );
        assert_eq!(
            compare_records(&mk_inv("20", 100), &mk_inv("20", 100)),
            Ordering::Equal
        );

        // protected_image_paths: sibling artifacts + absolute provenance image_refs + legacy cache_dir protection + errors
        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let mut r1 = tracked_record(&compose, "401", 100, "main");
        r1.cached_artifacts = vec![tmp.path().join("cache/r1.sqsh")];
        r1.provenance = Some(
            serde_json::from_value(serde_json::json!({
                "tool_version": "0.5.4",
                "image_refs": {
                    "local": "/shared/base.sqsh",
                    "remote": "docker://pytorch:latest"
                }
            }))
            .expect("provenance"),
        );
        let mut r2 = tracked_record(&compose, "402", 200, "main");
        r2.cached_artifacts = vec![tmp.path().join("cache/r2.sqsh")];
        r2.provenance = None; // legacy record sharing cache_dir
        write_submission_record(&r1).expect("w r1");
        write_submission_record(&r2).expect("w r2");

        let protected = protected_image_paths(&r1).expect("protected");
        assert!(protected.contains(&PathBuf::from("/shared/base.sqsh")));
        assert!(!protected.contains(&PathBuf::from("docker://pytorch:latest")));
        assert!(protected.contains(&tmp.path().join("cache/r2.sqsh")));
        assert!(protected.contains(&tmp.path().join("cache/r1.sqsh")));

        // Modified record fails teardown protection check
        let mut modified_r1 = r1.clone();
        modified_r1.submitted_at = 999;
        assert!(
            protected_image_paths(&modified_r1)
                .expect_err("modified must fail")
                .to_string()
                .contains("changed during teardown")
        );

        // Untracked record fails teardown protection check
        let untracked = tracked_record(&compose, "499", 300, "main");
        assert!(
            protected_image_paths(&untracked)
                .expect_err("untracked must fail")
                .to_string()
                .contains("no longer tracked")
        );

        // find_submission_record_in_repo: unique found, missing error, duplicate error
        let repo = tempfile::tempdir().expect("repo");
        fs::create_dir_all(repo.path().join(".git")).expect("git");
        let sub_a = repo.path().join("a");
        let sub_b = repo.path().join("b");
        fs::create_dir_all(&sub_a).expect("sub_a");
        fs::create_dir_all(&sub_b).expect("sub_b");
        let compose_a = sub_a.join("compose.yaml");
        let compose_b = sub_b.join("compose.yaml");
        fs::write(&compose_a, "services: {}\n").expect("ca");
        fs::write(&compose_b, "services: {}\n").expect("cb");
        write_submission_record(&tracked_record(&compose_a, "801", 100, "main")).expect("w801");
        let found = find_submission_record_in_repo(&sub_b, "801").expect("found in repo");
        assert_eq!(found.job_id, "801");
        assert!(
            find_submission_record_in_repo(&sub_b, "999")
                .expect_err("missing")
                .to_string()
                .contains("no tracked job '999'")
        );
        write_submission_record(&tracked_record(&compose_b, "801", 150, "main")).expect("dup 801");
        assert!(
            find_submission_record_in_repo(&sub_a, "801")
                .expect_err("duplicate")
                .to_string()
                .contains("multiple tracked submissions")
        );

        // extract_display_name_from_snapshot & unquote_yaml_scalar
        assert_eq!(unquote_yaml_scalar(""), None);
        assert_eq!(unquote_yaml_scalar("   "), None);
        assert_eq!(unquote_yaml_scalar("null"), None);
        assert_eq!(unquote_yaml_scalar("~"), None);
        assert_eq!(unquote_yaml_scalar("\"   \""), None);
        assert_eq!(unquote_yaml_scalar("\"train-v1\""), Some("train-v1".into()));
        assert_eq!(unquote_yaml_scalar("'eval-v2'"), Some("eval-v2".into()));
        assert_eq!(unquote_yaml_scalar("plain-name"), Some("plain-name".into()));

        assert_eq!(extract_display_name_from_snapshot(None), None);
        assert_eq!(
            extract_display_name_from_snapshot(Some(
                "# comment\nname: \"top-name\"\nslurm:\n  nested:\n    job_name: ignored-nested\n  job_name: 'preferred-job'\n"
            )),
            Some("preferred-job".into())
        );
        assert_eq!(
            extract_display_name_from_snapshot(Some(
                "name: top-only\nslurm:\n  nodes: 2\nservices:\n  app:\n    job_name: not-slurm\n"
            )),
            Some("top-only".into())
        );
    }
}
