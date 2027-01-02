//! Core tracked-job data model, schema versions, public observation projections, and resource-field metadata.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::provenance::JobProvenance;

pub(super) const SUBMISSION_SCHEMA_VERSION: u32 = 3;

/// Metadata persisted for a submitted job tracked under `.hpc-compose/`.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SubmissionRecord {
    /// On-disk submission record schema version.
    pub schema_version: u32,
    /// Execution backend that launched this submission (`slurm` or `local`).
    #[serde(default = "default_submission_backend")]
    pub backend: SubmissionBackend,
    /// Submission flow kind (`main`, `run`, or `notebook`).
    #[serde(default = "default_submission_kind")]
    pub kind: SubmissionKind,
    /// Scheduler or local supervisor job identifier.
    pub job_id: String,
    /// Unix timestamp (seconds) when the job was submitted.
    pub submitted_at: u64,
    /// Primary Compose specification file path for this submission.
    pub compose_file: PathBuf,
    /// Ordered overlay Compose files merged on top of `compose_file`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub overlay_files: Vec<PathBuf>,
    /// Working directory from which the job was submitted.
    pub submit_dir: PathBuf,
    /// Rendered batch script path submitted to the backend.
    pub script_path: PathBuf,
    /// Shared cache directory configured for container images and staged assets.
    pub cache_dir: PathBuf,
    /// Resolved `slurm.runtime_root` override (the parent of `<job_id>/`).
    /// `None` when the default `<submit_dir>/.hpc-compose` layout is used;
    /// readers fall back to that default via `runtime_job_root_for_record`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_root: Option<PathBuf>,
    /// Path to the Slurm batch stdout/stderr output file.
    pub batch_log: PathBuf,
    /// True when `batch_log` is the hpc-compose-owned default path and can be
    /// removed by tracked-job cleanup. False for user-pinned `slurm.output`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub batch_log_managed: bool,
    /// Per-service runtime log paths keyed by service name.
    pub service_logs: BTreeMap<String, PathBuf>,
    /// Configured `slurm.artifacts.export_dir` destination, when enabled.
    #[serde(default)]
    pub artifact_export_dir: Option<String>,
    /// Shared checkpoint/resume directory configured via `slurm.resume`, if any.
    #[serde(default)]
    pub resume_dir: Option<PathBuf>,
    /// Target service name for single-service `run` submissions.
    #[serde(default)]
    pub service_name: Option<String>,
    /// Explicit command override supplied for single-service `run` submissions.
    #[serde(default)]
    pub command_override: Option<Vec<String>>,
    /// Requested walltime parsed from the spec at submit time.
    #[serde(default)]
    pub requested_walltime: Option<RequestedWalltime>,
    /// Slurm `--array` specification when submitted as a job array.
    #[serde(default)]
    pub slurm_array: Option<String>,
    /// Redacted effective Compose YAML snapshot persisted at submit time.
    #[serde(default)]
    pub config_snapshot_yaml: Option<String>,
    /// Cache artifact paths recorded during `prepare` for GC protection.
    #[serde(default)]
    pub cached_artifacts: Vec<PathBuf>,
    /// Best-effort provenance pinned at submit time (tool version, git state,
    /// per-service image refs, resolved image digests). Optional and additive;
    /// legacy records load with `None`. Descriptive only — capturing it contacts
    /// no scheduler.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<JobProvenance>,
    /// Lowercase hex SHA-256 of the exact rendered script bytes submitted to
    /// Slurm (or launched locally). Optional and additive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script_sha256: Option<String>,
    /// Path to the immutable per-job archived copy of the submitted script
    /// (`.hpc-compose/jobs/<job_id>.sbatch`), preserved across subsequent `up`
    /// runs that overwrite `script_path`. Optional and additive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_script_path: Option<PathBuf>,
    /// Optional parent-child lineage linking a resumed, rerun, or derived job
    /// to its predecessor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<JobLineage>,
    /// Selected settings/cluster profile name when the job was submitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_profile: Option<String>,
}

/// Top-level resource fields shared by `diff` and `jobs trends`.
pub(super) const RESOURCE_FIELDS: &[&[&str]] = &[
    &["runtime", "backend"],
    &["slurm", "resources"],
    &["slurm", "partition"],
    &["slurm", "account"],
    &["slurm", "qos"],
    &["slurm", "reservation"],
    &["slurm", "licenses"],
    &["slurm", "time"],
    &["slurm", "nodes"],
    &["slurm", "ntasks"],
    &["slurm", "ntasks_per_node"],
    &["slurm", "cpus_per_task"],
    &["slurm", "mem"],
    &["slurm", "gres"],
    &["slurm", "gpus"],
    &["slurm", "gpus_per_node"],
    &["slurm", "gpus_per_task"],
    &["slurm", "cpus_per_gpu"],
    &["slurm", "mem_per_gpu"],
    &["slurm", "constraint"],
    &["slurm", "requeue"],
    &["slurm", "signal"],
];

/// Per-service resource fields shared by `diff` and `jobs trends`.
pub(super) const SERVICE_RESOURCE_FIELDS: &[&[&str]] = &[
    &["image"],
    &["command"],
    &["slurm", "nodes"],
    &["slurm", "ntasks"],
    &["slurm", "ntasks_per_node"],
    &["slurm", "cpus_per_task"],
    &["slurm", "mem"],
    &["slurm", "gres"],
    &["slurm", "gpus"],
    &["slurm", "gpus_per_node"],
    &["slurm", "gpus_per_task"],
    &["slurm", "cpus_per_gpu"],
    &["slurm", "mem_per_gpu"],
    &["slurm", "placement"],
];

/// Expose resource settings and numeric experiment controls while keeping
/// credentials, commands, local paths, and freeform environment strings private.
pub(super) fn public_config_value(path: &[&str], value: &str) -> bool {
    match path {
        ["services", _, "environment", key] => public_numeric_setting(key, value),
        ["services", _, "image"] => public_image_reference(value),
        ["services", _, "command"] => false,
        ["services", _, "x-slurm" | "slurm", "placement", ..] => true,
        ["services", _, "x-slurm", key] => {
            SERVICE_RESOURCE_FIELDS.contains(&["slurm", key].as_slice())
        }
        ["services", _, tail @ ..] => SERVICE_RESOURCE_FIELDS.contains(&tail),
        ["name"] | ["runtime", "gpu"] | ["x-slurm" | "slurm", "job_name"] => true,
        [
            "x-slurm" | "slurm",
            "metrics" | "watchdog" | "signal",
            _,
            ..,
        ] => true,
        ["x-slurm", key] => RESOURCE_FIELDS.contains(&["slurm", key].as_slice()),
        _ => RESOURCE_FIELDS.contains(&path),
    }
}

/// Numeric tuning parameters that can be compared across archived runs.
/// Legacy snapshots do not mark which values originated from secrets.
pub(super) fn public_numeric_setting(name: &str, value: &str) -> bool {
    match name {
        "TP_SIZE" | "BATCH_SIZE" | "OMP_NUM_THREADS" => value.parse::<u32>().is_ok_and(|n| n > 0),
        "LEARNING_RATE" => value
            .parse::<f64>()
            .is_ok_and(|n| n.is_finite() && n >= 0.0),
        _ => false,
    }
}

/// Ordinary names and pinned images are useful comparison evidence. Keep
/// remote credentials, query strings and local machine paths private.
pub(super) fn public_image_reference(value: &str) -> bool {
    crate::redaction::is_public_image_ref(value)
}

/// Submission metadata for CLI observations and embedded reports. Adding a
/// field to the private record never expands a public response or schema.
#[derive(Serialize, schemars::JsonSchema)]
pub(super) struct PublicSubmission<'a> {
    schema_version: u32,
    backend: SubmissionBackend,
    kind: SubmissionKind,
    job_id: &'a str,
    submitted_at: u64,
    compose_file: &'a Path,
    #[serde(default, skip_serializing_if = "<[PathBuf]>::is_empty")]
    overlay_files: &'a [PathBuf],
    submit_dir: &'a Path,
    script_path: &'a Path,
    cache_dir: &'a Path,
    #[serde(skip_serializing_if = "Option::is_none")]
    runtime_root: Option<&'a Path>,
    batch_log: &'a Path,
    #[serde(default, skip_serializing_if = "is_false")]
    batch_log_managed: bool,
    service_logs: &'a BTreeMap<String, PathBuf>,
    service_name: Option<&'a str>,
    requested_walltime: Option<&'a RequestedWalltime>,
    slurm_array: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    script_sha256: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    archived_script_path: Option<&'a Path>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lineage: Option<&'a JobLineage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cluster_profile: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provenance: Option<PublicProvenance<'a>>,
}

/// Omit user-supplied image references, staged input URIs and Git branch text.
#[derive(Serialize, schemars::JsonSchema)]
struct PublicProvenance<'a> {
    tool_version: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    git: Option<PublicGit<'a>>,
    image_digests: &'a BTreeMap<String, super::provenance::ResolvedImageDigest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_content_hash: Option<&'a str>,
}

#[derive(Serialize, schemars::JsonSchema)]
struct PublicGit<'a> {
    sha: &'a str,
    dirty: bool,
}

impl SubmissionRecord {
    fn observation(&self) -> PublicSubmission<'_> {
        PublicSubmission {
            schema_version: self.schema_version,
            backend: self.backend,
            kind: self.kind,
            job_id: &self.job_id,
            submitted_at: self.submitted_at,
            compose_file: &self.compose_file,
            overlay_files: &self.overlay_files,
            submit_dir: &self.submit_dir,
            script_path: &self.script_path,
            cache_dir: &self.cache_dir,
            runtime_root: self.runtime_root.as_deref(),
            batch_log: &self.batch_log,
            batch_log_managed: self.batch_log_managed,
            service_logs: &self.service_logs,
            service_name: self.service_name.as_deref(),
            requested_walltime: self.requested_walltime.as_ref(),
            slurm_array: self.slurm_array.as_deref(),
            script_sha256: self.script_sha256.as_deref(),
            archived_script_path: self.archived_script_path.as_deref(),
            lineage: self.lineage.as_ref(),
            cluster_profile: self.cluster_profile.as_deref(),
            provenance: self.provenance.as_ref().map(|p| PublicProvenance {
                tool_version: &p.tool_version,
                git: p.git.as_ref().map(|git| PublicGit {
                    sha: &git.sha,
                    dirty: git.dirty,
                }),
                image_digests: &p.image_digests,
                source_content_hash: p.source_content_hash.as_deref(),
            }),
        }
    }

    pub(super) fn serialize_observation<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        self.observation().serialize(serializer)
    }

    pub(super) fn serialize_optional_observation<S: serde::Serializer>(
        record: &Option<Self>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        record.as_ref().map(Self::observation).serialize(serializer)
    }

    /// Returns the full ordered Compose file stack (`compose_file` followed by
    /// any persisted `overlay_files`).
    #[must_use]
    pub fn compose_files(&self) -> Vec<PathBuf> {
        let mut files = Vec::with_capacity(1 + self.overlay_files.len());
        files.push(self.compose_file.clone());
        files.extend(self.overlay_files.iter().cloned());
        files
    }
}

/// Relationship between a tracked job and its recorded parent job.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum LineageRelation {
    /// Resumed from a predecessor's shared `slurm.resume` checkpoint directory.
    Resume,
    /// Explicit rerun of a previous tracked job.
    #[default]
    Rerun,
    /// Derived follow-up experiment building on a previous tracked job.
    Derived,
}

/// Parent-child lineage edge stored on a tracked submission record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobLineage {
    /// Immediate predecessor job identifier.
    pub parent_job_id: String,
    /// Original root job identifier at the start of the lineage chain.
    pub root_job_id: String,
    /// Relationship linking this job to its predecessor (`resume`, `rerun`, or `derived`).
    pub relation: LineageRelation,
    /// Primary Compose file path of the parent submission, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_compose_file: Option<PathBuf>,
}

/// Backend used to execute a tracked submission.
#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum SubmissionBackend {
    /// The job was submitted to Slurm.
    #[default]
    Slurm,
    /// The job was launched locally without Slurm.
    Local,
}

impl SubmissionBackend {
    /// Returns `true` when the job was launched locally without Slurm.
    #[must_use]
    pub const fn is_local(&self) -> bool {
        matches!(self, Self::Local)
    }

    /// Returns `true` when a Slurm scheduler (`squeue`/`sacct`) tracks the job's lifecycle.
    #[must_use]
    pub const fn observes_scheduler(&self) -> bool {
        matches!(self, Self::Slurm)
    }

    /// Returns `true` when Slurm step and job accounting (`sstat`/`sacct`) apply.
    #[must_use]
    pub const fn uses_slurm_accounting(&self) -> bool {
        matches!(self, Self::Slurm)
    }

    /// Default stats/state source label when neither sampler nor offline archive overrides it.
    #[must_use]
    pub const fn default_state_source_label(&self) -> &'static str {
        match self {
            Self::Slurm => "sstat",
            Self::Local => "sampler",
        }
    }
}

/// High-level submission flow used to create a tracked job.
#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum SubmissionKind {
    /// A normal compose application submission from `up`.
    #[default]
    Main,
    /// A one-off `run` submission scoped to one service.
    Run,
    /// A tracked interactive notebook server submitted by `notebook`.
    Notebook,
}

/// Parsed requested allocation walltime persisted with a tracked record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct RequestedWalltime {
    /// Original Slurm walltime string from the Compose specification (e.g. `02:00:00`).
    pub original: String,
    /// Parsed walltime duration in whole seconds.
    pub seconds: u64,
}

/// Optional metadata attached when building a tracked submission record.
#[derive(Debug, Clone, Default)]
pub struct SubmissionRecordBuildOptions {
    /// Flow kind that created the submission (main, run, or notebook).
    pub kind: SubmissionKind,
    /// Target service name for single-service `run` submissions.
    pub service_name: Option<String>,
    /// Explicit CLI command override for single-service `run` submissions.
    pub command_override: Option<Vec<String>>,
    /// Requested walltime parsed from the spec at submit time.
    pub requested_walltime: Option<RequestedWalltime>,
    /// Slurm `--array` specification, if submitted as a job array.
    pub slurm_array: Option<String>,
    /// Redacted effective Compose YAML snapshot persisted for `diff` and resume checks.
    pub config_snapshot_yaml: Option<String>,
    /// Cache artifact paths recorded during `prepare` for garbage-collection protection.
    pub cached_artifacts: Vec<PathBuf>,
    /// Best-effort submit-time provenance (tool version, git state, image refs,
    /// resolved image digests).
    pub provenance: Option<JobProvenance>,
    /// Pre-computed SHA-256 of the exact rendered script bytes handed to Slurm.
    pub script_sha256: Option<String>,
    /// Optional parent-child lineage linking this job to a predecessor.
    pub lineage: Option<JobLineage>,
    /// Selected settings/cluster profile name when the job was submitted.
    pub cluster_profile: Option<String>,
    /// Ordered overlay Compose files merged on top of `spec_path`.
    pub overlay_files: Vec<PathBuf>,
}

/// Source used to determine scheduler state.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SchedulerSource {
    /// State came from `squeue`.
    Squeue,
    /// State came from `sacct`.
    Sacct,
    /// No scheduler data was available; only local tracking data exists.
    LocalOnly,
}

/// Normalizes a raw scheduler state string by taking the first whitespace token,
/// stripping any trailing `+`, and uppercasing ASCII characters.
pub(super) fn normalize_scheduler_state(raw: &str) -> String {
    raw.split_whitespace()
        .next()
        .unwrap_or(raw)
        .trim_end_matches('+')
        .to_ascii_uppercase()
}

/// A Slurm scheduler job state, parsed from raw squeue/sacct output or an
/// internal tracker sentinel.
///
/// Slurm reports job state as a free-form string; this enum models every state
/// the tracker's logic branches on: the terminal states, the live states we
/// name, and the internal `WAITING_FOR_*` / `unknown` sentinels the tracker
/// synthesizes when the scheduler cannot answer. Any state Slurm emits that we
/// do not model is preserved verbatim — uppercased, exactly as
/// [`JobState::parse`] normalizes — in [`JobState::Other`], so it round-trips
/// through serialization unchanged.
///
/// The serialized structs (`SchedulerStatus`, `ArrayTaskStatus`, the array
/// `state_counts` map) keep storing `state` as a `String`; `JobState` is the
/// typed lens used at comparison boundaries. [`JobState::as_str`] returns the
/// byte-identical wire string for every variant so converting in either
/// direction never perturbs on-disk state files or `--format json` output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobState {
    /// Node boot failure reported by Slurm (`BOOT_FAIL`).
    BootFail,
    /// Job cancelled explicitly or by admin (`CANCELLED`).
    Cancelled,
    /// Job exited cleanly across all allocated nodes (`COMPLETED`).
    Completed,
    /// Job terminated after hitting its deadline (`DEADLINE`).
    Deadline,
    /// Job terminated with a non-zero exit code (`FAILED`).
    Failed,
    /// Job launch failure reported by Slurm (`LAUNCH_FAILED`).
    LaunchFailed,
    /// Hardware or node failure during the run (`NODE_FAIL`).
    NodeFail,
    /// Killed due to exceeding memory limits (`OUT_OF_MEMORY` / `OOM`).
    OutOfMemory,
    /// Preempted by a higher-priority workload (`PREEMPTED`).
    Preempted,
    /// Node reconfiguration failure (`RECONFIG_FAIL`).
    ReconfigFail,
    /// Allocation license or reservation revoked (`REVOKED`).
    Revoked,
    /// Reached its requested walltime limit (`TIMEOUT`).
    Timeout,
    /// Waiting in the scheduler queue (`PENDING`).
    Pending,
    /// Currently executing (`RUNNING`).
    Running,
    /// Preparing nodes to launch the job (`CONFIGURING`).
    Configuring,
    /// Tearing down steps and epilog (`COMPLETING`).
    Completing,
    /// Execution suspended by the scheduler (`SUSPENDED`).
    Suspended,
    /// Job was requeued and is awaiting restart (`REQUEUED`).
    Requeued,
    /// Requeued and held by scheduler or admin (`REQUEUE_HOLD`).
    RequeueHold,
    /// Requeued in a federated cluster (`REQUEUE_FED`).
    RequeueFed,
    /// Held pending deletion of a reservation (`RESV_DEL_HOLD`).
    ResvDelHold,
    /// Allocation size is being changed (`RESIZING`).
    Resizing,
    /// Outgoing signal is being delivered (`SIGNALING`).
    Signaling,
    /// Requeued in a special exit state (`SPECIAL_EXIT`).
    SpecialExit,
    /// Staging out files/burst buffers (`STAGE_OUT`).
    StageOut,
    /// Execution stopped with resources retained (`STOPPED`).
    Stopped,
    /// Local synthetic state while newly submitted job is not yet visible in `squeue`/`sacct`.
    WaitingForScheduler,
    /// Local synthetic state after leaving `squeue` before `sacct` records appear.
    WaitingForAccounting,
    /// Local host-backend job has not initialized runtime state yet.
    WaitingForLocalRuntime,
    /// Scheduler state could not be determined (`UNKNOWN`).
    Unknown,
    /// Any state we do not model, preserved uppercased.
    Other(String),
}

impl JobState {
    /// Parses a raw scheduler state: take the first whitespace-delimited token
    /// (so sacct suffixes like `CANCELLED by 43` collapse to `CANCELLED`),
    /// trim a trailing `+`, and uppercase.
    pub fn parse(raw: &str) -> Self {
        Self::from_normalized(normalize_scheduler_state(raw))
    }

    fn from_normalized(normalized: String) -> Self {
        match normalized.as_str() {
            "BOOT_FAIL" => Self::BootFail,
            "CANCELLED" => Self::Cancelled,
            "COMPLETED" => Self::Completed,
            "DEADLINE" => Self::Deadline,
            "FAILED" => Self::Failed,
            "LAUNCH_FAILED" => Self::LaunchFailed,
            "NODE_FAIL" => Self::NodeFail,
            "OUT_OF_MEMORY" | "OOM" => Self::OutOfMemory,
            "PREEMPTED" => Self::Preempted,
            "RECONFIG_FAIL" => Self::ReconfigFail,
            "REVOKED" => Self::Revoked,
            "TIMEOUT" => Self::Timeout,
            "PENDING" => Self::Pending,
            "RUNNING" => Self::Running,
            "CONFIGURING" => Self::Configuring,
            "COMPLETING" => Self::Completing,
            "SUSPENDED" => Self::Suspended,
            "REQUEUED" => Self::Requeued,
            "REQUEUE_HOLD" => Self::RequeueHold,
            "REQUEUE_FED" => Self::RequeueFed,
            "RESV_DEL_HOLD" => Self::ResvDelHold,
            "RESIZING" => Self::Resizing,
            "SIGNALING" => Self::Signaling,
            "SPECIAL_EXIT" => Self::SpecialExit,
            "STAGE_OUT" => Self::StageOut,
            "STOPPED" => Self::Stopped,
            "WAITING_FOR_SCHEDULER" => Self::WaitingForScheduler,
            "WAITING_FOR_ACCOUNTING" => Self::WaitingForAccounting,
            "WAITING_FOR_LOCAL_RUNTIME" => Self::WaitingForLocalRuntime,
            "UNKNOWN" => Self::Unknown,
            _ => Self::Other(normalized),
        }
    }

    /// Returns the exact wire string for this state — byte-identical to the
    /// strings the tracker has always stored and serialized. The `unknown`
    /// sentinel deliberately keeps its historic lowercase spelling.
    pub fn as_str(&self) -> &str {
        match self {
            Self::BootFail => "BOOT_FAIL",
            Self::Cancelled => "CANCELLED",
            Self::Completed => "COMPLETED",
            Self::Deadline => "DEADLINE",
            Self::Failed => "FAILED",
            Self::LaunchFailed => "LAUNCH_FAILED",
            Self::NodeFail => "NODE_FAIL",
            Self::OutOfMemory => "OUT_OF_MEMORY",
            Self::Preempted => "PREEMPTED",
            Self::ReconfigFail => "RECONFIG_FAIL",
            Self::Revoked => "REVOKED",
            Self::Timeout => "TIMEOUT",
            Self::Pending => "PENDING",
            Self::Running => "RUNNING",
            Self::Configuring => "CONFIGURING",
            Self::Completing => "COMPLETING",
            Self::Suspended => "SUSPENDED",
            Self::Requeued => "REQUEUED",
            Self::RequeueHold => "REQUEUE_HOLD",
            Self::RequeueFed => "REQUEUE_FED",
            Self::ResvDelHold => "RESV_DEL_HOLD",
            Self::Resizing => "RESIZING",
            Self::Signaling => "SIGNALING",
            Self::SpecialExit => "SPECIAL_EXIT",
            Self::StageOut => "STAGE_OUT",
            Self::Stopped => "STOPPED",
            Self::WaitingForScheduler => "WAITING_FOR_SCHEDULER",
            Self::WaitingForAccounting => "WAITING_FOR_ACCOUNTING",
            Self::WaitingForLocalRuntime => "WAITING_FOR_LOCAL_RUNTIME",
            Self::Unknown => "unknown",
            Self::Other(state) => state,
        }
    }

    /// Returns `true` for terminal Slurm states (the job has stopped).
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::BootFail
                | Self::Cancelled
                | Self::Completed
                | Self::Deadline
                | Self::Failed
                | Self::LaunchFailed
                | Self::NodeFail
                | Self::OutOfMemory
                | Self::Preempted
                | Self::ReconfigFail
                | Self::Revoked
                | Self::Timeout
        )
    }

    /// Returns `true` for live Slurm states (the job is queued, executing,
    /// suspended, requeued, or in a non-terminal scheduler transition).
    pub fn is_live(&self) -> bool {
        matches!(
            self,
            Self::Pending
                | Self::Running
                | Self::Configuring
                | Self::Completing
                | Self::Suspended
                | Self::Requeued
                | Self::RequeueHold
                | Self::RequeueFed
                | Self::ResvDelHold
                | Self::Resizing
                | Self::Signaling
                | Self::SpecialExit
                | Self::StageOut
                | Self::Stopped
        )
    }

    /// Returns `true` while the job waits for its allocation to start
    /// (`PENDING`, `CONFIGURING`, or requeue/hold states): nothing of this
    /// attempt has started yet.
    pub fn is_queued(&self) -> bool {
        matches!(
            self,
            Self::Pending
                | Self::Configuring
                | Self::Requeued
                | Self::RequeueHold
                | Self::RequeueFed
                | Self::ResvDelHold
                | Self::SpecialExit
        )
    }

    /// Returns `true` for non-terminal, non-running Slurm states (queued,
    /// suspended, held, requeued, completing, resizing, signaling, staging out,
    /// or stopped).
    pub fn is_waiting(&self) -> bool {
        self.is_live() && !matches!(self, Self::Running)
    }

    /// Returns `true` only for the successful terminal state (`COMPLETED`).
    pub fn is_success(&self) -> bool {
        matches!(self, Self::Completed)
    }
}

fn default_submission_backend() -> SubmissionBackend {
    SubmissionBackend::Slurm
}

fn default_submission_kind() -> SubmissionKind {
    SubmissionKind::Main
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_parameters_require_known_names_and_valid_values() {
        for key in ["TP_SIZE", "BATCH_SIZE", "OMP_NUM_THREADS"] {
            assert!(public_numeric_setting(key, "8"));
            for value in ["0", "-1", "3.5", "NaN", "8; private-canary"] {
                assert!(!public_numeric_setting(key, value));
            }
        }
        assert!(public_numeric_setting("LEARNING_RATE", "1e-4"));
        assert!(!public_numeric_setting("LEARNING_RATE", "inf"));
        assert!(!public_numeric_setting("LEARNING_RATE", "NaN"));
        assert!(!public_numeric_setting("LABEL", "123456"));
        assert!(!public_numeric_setting("TP_SIZE_SECRET", "8"));
        assert!(public_image_reference("alpine:3.20"));
        assert!(public_image_reference("ubuntu:24.04"));
        assert!(public_image_reference(
            "docker://nvcr.io/nvidia/pytorch:24.08-py3"
        ));
        assert!(public_image_reference("dockerd://localhost:5000/app:1"));
        assert!(public_image_reference("podman://ghcr.io/org/app:v2"));
        assert!(public_image_reference(&format!(
            "app@sha256:{}",
            "a".repeat(64)
        )));
        assert!(public_image_reference(&format!(
            "docker://nvcr.io/nvidia/pytorch@sha256:{}",
            "b".repeat(64)
        )));
        for private in [
            "app@sha256:private-canary",
            "docker://private-canary@registry/app",
            "https://host/image?token=private-canary",
            "https://host/image",
            "http://host/image",
            "ssh://host/image",
            "file:///home/user/app.sqsh",
            "file:///home/user/app",
            "docker:///etc/passwd",
            "docker://",
            " /home/app.sqsh",
            "/home/app.sqsh",
            "images/private.sqsh",
            "images/PRIVATE.SQSH",
            "bundle.squashfs",
            "bundle.SquashFS",
            "model.sif",
            "model.SIF",
            "a/../b.sqsh",
            "a/../b",
            "docker://registry.example/a/../b:1",
            "images\\private:1",
        ] {
            assert!(
                !public_image_reference(private),
                "expected '{private}' to be rejected as private"
            );
        }
    }

    #[test]
    fn public_submission_schema_treats_skipped_fields_as_optional() {
        let schema = serde_json::to_value(schemars::schema_for!(PublicSubmission<'static>))
            .expect("generate PublicSubmission schema");
        let required: Vec<&str> = schema["required"]
            .as_array()
            .expect("required array")
            .iter()
            .filter_map(serde_json::Value::as_str)
            .collect();
        assert!(
            !required.contains(&"overlay_files"),
            "overlay_files is skipped when empty and must not be required: {required:?}"
        );
        assert!(
            !required.contains(&"batch_log_managed"),
            "batch_log_managed is skipped when false and must not be required: {required:?}"
        );
        assert!(required.contains(&"schema_version"));
        assert!(required.contains(&"job_id"));

        let raw = serde_json::json!({
            "schema_version": 3,
            "job_id": "42",
            "submitted_at": 100,
            "compose_file": "compose.yaml",
            "submit_dir": "/tmp",
            "script_path": "job.sbatch",
            "cache_dir": "/tmp/cache",
            "batch_log": "slurm-42.out",
            "service_logs": {}
        });
        let record: SubmissionRecord = serde_json::from_value(raw).unwrap();
        let serialized = serde_json::to_value(record.observation()).unwrap();
        assert!(serialized.get("overlay_files").is_none());
        assert!(serialized.get("batch_log_managed").is_none());
        for field in &required {
            assert!(
                serialized.get(field).is_some(),
                "serialized PublicSubmission is missing required schema field '{field}'"
            );
        }
    }

    #[test]
    fn public_projection_retains_digests_without_changing_the_private_record() {
        let raw = serde_json::json!({
            "schema_version": 1, "job_id":"123", "submitted_at": 42,
            "compose_file": "train.yaml", "submit_dir": "/tmp", "script_path": "batch.sh",
            "cache_dir": "/tmp/cache", "batch_log": "batch.log", "service_logs": {},
            "command_override": ["private-canary"], "config_snapshot_yaml": "private-canary",
            "provenance": {
                "tool_version": "test", "git": {"sha":"abc", "dirty":true, "branch":"private-canary"},
                "image_refs": {"app":"private-canary"}, "staged_inputs": {"private-canary":"data"},
                "image_digests": {"app": {"artifact_sha256": "digest"}}
            }
        });
        let record: SubmissionRecord = serde_json::from_value(raw).unwrap();
        let public = serde_json::to_value(record.observation()).unwrap();
        assert!(!public.to_string().contains("private-canary"));
        assert_eq!(public["provenance"]["git"]["sha"], "abc");
        assert_eq!(
            public["provenance"]["image_digests"]["app"]["artifact_sha256"],
            "digest"
        );
        assert_eq!(
            serde_json::to_value(record).unwrap()["command_override"][0],
            "private-canary"
        );
    }

    #[test]
    fn submission_record_defaults_backend_and_kind_for_legacy_metadata() {
        let raw = r#"{
            "schema_version": 1,
            "job_id": "12345",
            "submitted_at": 42,
            "compose_file": "/tmp/compose.yaml",
            "submit_dir": "/tmp",
            "script_path": "/tmp/job.sbatch",
            "cache_dir": "/tmp/cache",
            "batch_log": "/tmp/slurm-12345.out",
            "service_logs": {}
        }"#;

        let record: SubmissionRecord = serde_json::from_str(raw).expect("legacy record");
        assert_eq!(record.backend, SubmissionBackend::Slurm);
        assert_eq!(record.kind, SubmissionKind::Main);
        assert!(record.cached_artifacts.is_empty());
        // Legacy records lacking the provenance key load with provenance == None.
        assert!(record.provenance.is_none());
    }

    #[test]
    fn submission_backend_capability_methods_match_backend_semantics() {
        assert!(!SubmissionBackend::Slurm.is_local());
        assert!(SubmissionBackend::Slurm.observes_scheduler());
        assert!(SubmissionBackend::Slurm.uses_slurm_accounting());
        assert_eq!(
            SubmissionBackend::Slurm.default_state_source_label(),
            "sstat"
        );

        assert!(SubmissionBackend::Local.is_local());
        assert!(!SubmissionBackend::Local.observes_scheduler());
        assert!(!SubmissionBackend::Local.uses_slurm_accounting());
        assert_eq!(
            SubmissionBackend::Local.default_state_source_label(),
            "sampler"
        );
    }
}
