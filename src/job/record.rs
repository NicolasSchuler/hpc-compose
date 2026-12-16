use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::path_util::absolute_path_cwd;
use crate::runtime_plan::RuntimePlan;
use crate::spec::ComposeSpec;
use crate::time_util::unix_timestamp_now;
use crate::tracked_paths;

use super::attention::{AttentionSummary, FreshnessSummary};
use super::batch_log::batch_log_path_for_backend;
use super::metadata_io::{read_json, write_json};
use super::model::{
    SUBMISSION_SCHEMA_VERSION, SubmissionBackend, SubmissionKind, SubmissionRecord,
    SubmissionRecordBuildOptions,
};

pub(super) const PRUNED_SCAN_DIR_NAMES: &[&str] = &[
    ".git",
    ".hg",
    ".svn",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".tox",
    ".venv",
    "target",
    "node_modules",
    "__pycache__",
    "venv",
];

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
    /// True when the service is listed in `x-slurm.complete_on`.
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
    /// `x-slurm.job_name` or the Compose project name (`--with-status` only).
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
    // Persist only an explicit `x-slurm.runtime_root` override (resolved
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
        write_json(&record_path, record)?;
        write_json(&latest_path, record)?;
    }
    Ok(())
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
    remove_path_if_present(&runtime_job_root_for_record(&canonical))?;
    remove_path_if_present(&tracked_paths::enroot_runtime_job_dir(
        &canonical.cache_dir,
        &canonical.job_id,
    ))?;
    if canonical.batch_log_managed {
        remove_path_if_present(&canonical.batch_log)?;
    }
    // The canonical record is the retry authority for every owned path above.
    // Commit its deletion, and the matching pointer repair, only after those
    // removals succeed.
    let latest_path = latest_pointer_path_for_kind(&canonical.compose_file, canonical.kind);
    let _latest_lock = lock_latest_pointer(&latest_path)?;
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
    Ok(
        scan_job_records_with_paths(&metadata_root_for(&compose_file), ScanMode::Inventory)?
            .into_iter()
            .map(|(_, record)| record)
            .collect(),
    )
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
    visit_metadata_roots(&root, ScanMode::Protection, &mut |metadata_root| {
        records.extend(
            scan_job_records_with_paths(metadata_root, ScanMode::Protection)?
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
    scan_job_inventory_from_root(&scan_root, include_disk_usage)
}

pub(crate) fn scan_job_inventory_from_root(
    scan_root: &Path,
    include_disk_usage: bool,
) -> Result<JobInventoryScan> {
    let now = unix_timestamp_now();
    let mut jobs = Vec::new();
    visit_metadata_roots(scan_root, ScanMode::Inventory, &mut |metadata_root| {
        jobs.extend(build_inventory_entries_for_metadata_root(
            metadata_root,
            None,
            include_disk_usage,
            now,
        )?);
        Ok(())
    })?;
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

/// Resolves one tracked record by job id by scanning from the nearest repo
/// root or current directory.
pub fn find_submission_record_in_repo(scan_start: &Path, job_id: &str) -> Result<SubmissionRecord> {
    let root = crate::path_util::repo_root_or_cwd(scan_start);
    find_record_in_tree(&root, job_id)?.with_context(|| {
        format!(
            "no tracked submission metadata exists for job '{}' under {}",
            job_id,
            root.display()
        )
    })
}

fn find_record_in_tree(root: &Path, job_id: &str) -> Result<Option<SubmissionRecord>> {
    validate_job_id_component(job_id, root)?;
    let mut found = None;
    visit_metadata_roots(root, ScanMode::Inventory, &mut |metadata_root| {
        if let Some(record) = record_by_id(metadata_root, job_id)? {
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
    latest_record_for_primary(&compose_file, kind)?.with_context(|| {
        format!(
            "no tracked submission metadata exists for {}; run 'hpc-compose up' first",
            compose_file.display()
        )
    })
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
        format!(
            "no tracked submission metadata exists for job '{}' under {}; run 'hpc-compose up' for {} first",
            job_id, root.display(), compose_file.display()
        )
    })
}

/// Compare primary file names inside equivalent parent directories, even if a
/// submitted file has been removed. Distinct sibling names stay distinct.
pub(super) fn same_primary_file(left: &Path, right: &Path) -> bool {
    left.file_name() == right.file_name()
        && paths_equivalent(&metadata_root_for(left), &metadata_root_for(right))
}

fn latest_record_for_primary(
    compose_file: &Path,
    kind: Option<SubmissionKind>,
) -> Result<Option<SubmissionRecord>> {
    let latest = scan_job_records(compose_file)?
        .into_iter()
        .filter(|record| same_primary_file(&record.compose_file, compose_file))
        .filter(|record| kind.is_none_or(|kind| record.kind == kind))
        .max_by(compare_submission_records);
    if latest.is_none() {
        // Preserve the malformed-pointer diagnostic when no canonical record
        // can recover the lookup. Never resurrect a removed job from a pointer.
        read_latest_pointer_job_id(&metadata_root_for(compose_file), kind.unwrap_or_default())?;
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
    label: &str,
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
        bail!(
            "submission record {} has unsafe {label} {}; expected a direct per-job child named {:?} under {}",
            record_path.display(),
            candidate.display(),
            job_id,
            parent.display()
        );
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
        bail!(
            "submission record {} belongs to metadata root {}, not {}",
            record_path.display(),
            record_metadata_root.display(),
            metadata_root.display()
        );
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
        &runtime_job_root_for_record(record),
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

/// Returns the tracked runtime root for a submission record.
///
/// Records that carry an explicit `runtime_root` override (schema v3+) address
/// `<runtime_root>/<job_id>` (or `<runtime_root>` directly for single-job
/// unpacked archives that contain per-job runtime files directly at the root);
/// older records and default-layout records fall back to
/// `<submit_dir>/.hpc-compose/<job_id>`.
pub fn runtime_job_root_for_record(record: &SubmissionRecord) -> PathBuf {
    match &record.runtime_root {
        Some(runtime_root) => {
            let joined = runtime_root.join(&record.job_id);
            // Note: do NOT probe `logs/` here — `ensure_default_batch_log_dir`
            // pre-creates `<runtime_root>/logs` before sbatch for live jobs.
            if !joined.exists()
                && (runtime_root.join(tracked_paths::STATE_FILE_NAME).exists()
                    || runtime_root.join(tracked_paths::EVENTS_FILE_NAME).exists()
                    || runtime_root
                        .join(tracked_paths::HOST_FACTS_FILE_NAME)
                        .exists()
                    || runtime_root.join(tracked_paths::METRICS_DIR_NAME).exists()
                    || runtime_root.join(tracked_paths::ATTEMPTS_DIR_NAME).exists())
            {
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

fn visit_metadata_roots(
    root: &Path,
    mode: ScanMode,
    visit: &mut impl FnMut(&Path) -> Result<()>,
) -> Result<()> {
    if mode == ScanMode::Inventory && !root.is_dir() {
        return Ok(());
    }

    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(err) if mode.can_skip(&err) => return Ok(()),
        Err(err) => return Err(err).context(format!("failed to read {}", root.display())),
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) if mode.can_skip(&err) => continue,
            Err(err) => {
                return Err(err).context(format!("failed to read entry under {}", root.display()));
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
        // Prune directories that never hold tracked job metadata so the scan stays
        // bounded on large working trees. Do not skip every hidden directory:
        // gitignored work dirs such as `.tmp/...` can contain compose-local
        // `.hpc-compose` metadata from real smoke runs.
        if PRUNED_SCAN_DIR_NAMES.contains(&name.as_ref()) {
            continue;
        }
        visit_metadata_roots(&path, mode, visit)?;
    }

    Ok(())
}

pub(super) fn build_inventory_entries_for_metadata_root(
    metadata_root: &Path,
    primary_file: Option<&Path>,
    include_disk_usage: bool,
    now: u64,
) -> Result<Vec<JobInventoryEntry>> {
    let mut records = scan_job_records_with_paths(metadata_root, ScanMode::Inventory)?;
    if let Some(primary_file) = primary_file {
        records.retain(|(_, record)| same_primary_file(&record.compose_file, primary_file));
    }
    if records.is_empty() {
        return Ok(Vec::new());
    }

    let latest_job_ids = resolved_latest_job_ids(&records);
    let mut inventory = Vec::with_capacity(records.len());
    for (record_path, record) in records {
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
        inventory.push(JobInventoryEntry {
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
            runtime_job_root_present: runtime_job_root.exists(),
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
        });
    }

    Ok(inventory)
}

fn scan_job_records_with_paths(
    metadata_root: &Path,
    mode: ScanMode,
) -> Result<Vec<(PathBuf, SubmissionRecord)>> {
    if !managed_directory_exists(metadata_root, "metadata directory")? {
        return Ok(Vec::new());
    }
    let jobs_dir = metadata_root.join(tracked_paths::JOBS_DIR_NAME);
    if !managed_directory_exists(&jobs_dir, "jobs directory")? {
        return Ok(Vec::new());
    }

    let mut records = Vec::new();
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
            crate::diagnostics::warn_with_code(
                "corrupt_job_record",
                format!(
                    "ignoring job record {} because it is not a regular file",
                    path.display()
                ),
            );
            continue;
        }
        match read_json::<SubmissionRecord>(&path).and_then(|record| {
            validate_submission_record_for_metadata_root(record, &path, metadata_root, true)
        }) {
            Ok(record) => records.push((path, record)),
            Err(err) if mode == ScanMode::Protection => return Err(err),
            Err(err) => crate::diagnostics::warn_with_code(
                "corrupt_job_record",
                format!("ignoring corrupt job record {} ({err})", path.display()),
            ),
        }
    }
    Ok(records)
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
    let records = scan_job_records(compose_file)?;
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
}
