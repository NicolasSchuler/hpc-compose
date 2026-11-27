use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::provenance::JobProvenance;

pub(super) const SUBMISSION_SCHEMA_VERSION: u32 = 3;

/// Metadata persisted for a submitted job tracked under `.hpc-compose/`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SubmissionRecord {
    pub schema_version: u32,
    #[serde(default = "default_submission_backend")]
    pub backend: SubmissionBackend,
    #[serde(default = "default_submission_kind")]
    pub kind: SubmissionKind,
    pub job_id: String,
    pub submitted_at: u64,
    pub compose_file: PathBuf,
    pub submit_dir: PathBuf,
    pub script_path: PathBuf,
    pub cache_dir: PathBuf,
    /// Resolved `x-slurm.runtime_root` override (the parent of `<job_id>/`).
    /// `None` when the default `<submit_dir>/.hpc-compose` layout is used;
    /// readers fall back to that default via `runtime_job_root_for_record`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_root: Option<PathBuf>,
    pub batch_log: PathBuf,
    /// True when `batch_log` is the hpc-compose-owned default path and can be
    /// removed by tracked-job cleanup. False for user-pinned `x-slurm.output`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub batch_log_managed: bool,
    pub service_logs: BTreeMap<String, PathBuf>,
    #[serde(default)]
    pub artifact_export_dir: Option<String>,
    #[serde(default)]
    pub resume_dir: Option<PathBuf>,
    #[serde(default)]
    pub service_name: Option<String>,
    #[serde(default)]
    pub command_override: Option<Vec<String>>,
    #[serde(default)]
    pub requested_walltime: Option<RequestedWalltime>,
    #[serde(default)]
    pub slurm_array: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sweep: Option<SweepTrialMetadata>,
    #[serde(default)]
    pub config_snapshot_yaml: Option<String>,
    #[serde(default)]
    pub cached_artifacts: Vec<PathBuf>,
    /// Best-effort provenance pinned at submit time (tool version, git state,
    /// per-service image refs). Optional and additive; legacy records load with
    /// `None`. Descriptive only — capturing it contacts no scheduler.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<JobProvenance>,
    /// Short user-assigned labels attached after submission via
    /// `experiment tag` (e.g. "baseline", "lr-bug"). Set semantics: kept
    /// sorted and deduplicated. Additive; legacy records load with an empty
    /// list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Append-only timestamped observations attached after submission via
    /// `experiment note`. Additive; legacy records load with an empty list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<JobNote>,
}

/// One append-only observation attached to a tracked job record via
/// `experiment note`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobNote {
    pub text: String,
    pub created_at: u64,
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
    /// A short right-sizing probe submitted by `germinate`.
    Canary,
    /// One trial submitted by `sweep submit`.
    SweepTrial,
    /// A tracked interactive notebook server submitted by `notebook`.
    Notebook,
}

/// Sweep metadata attached to a trial submission record.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct SweepTrialMetadata {
    pub sweep_id: String,
    pub trial_id: String,
    pub trial_index: usize,
    pub variables: BTreeMap<String, String>,
}

/// Parsed requested allocation walltime persisted with a tracked record.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct RequestedWalltime {
    pub original: String,
    pub seconds: u64,
}

/// Optional metadata attached when building a tracked submission record.
#[derive(Debug, Clone, Default)]
pub struct SubmissionRecordBuildOptions {
    /// Flow kind that created the submission (main, run, canary, sweep trial, or notebook).
    pub kind: SubmissionKind,
    /// Target service name for single-service `run` submissions.
    pub service_name: Option<String>,
    /// Explicit CLI command override for single-service `run` submissions.
    pub command_override: Option<Vec<String>>,
    /// Requested walltime parsed from the spec at submit time.
    pub requested_walltime: Option<RequestedWalltime>,
    /// Slurm `--array` specification, if submitted as a job array.
    pub slurm_array: Option<String>,
    /// Sweep trial coordinates attached when `kind` is [`SubmissionKind::SweepTrial`].
    pub sweep: Option<SweepTrialMetadata>,
    /// Redacted effective Compose YAML snapshot persisted for `diff` and resume checks.
    pub config_snapshot_yaml: Option<String>,
    /// Cache artifact paths recorded during `prepare` for garbage-collection protection.
    pub cached_artifacts: Vec<PathBuf>,
    /// Best-effort submit-time provenance (tool version, git state, image refs).
    pub provenance: Option<JobProvenance>,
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
}
