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
    /// Ordered overlay Compose files merged on top of `compose_file` (`DX-05`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub overlay_files: Vec<PathBuf>,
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
    #[serde(default)]
    pub config_snapshot_yaml: Option<String>,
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
    /// to its predecessor (`RW-05`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<JobLineage>,
    /// Selected settings/cluster profile name when the job was submitted (`OP-07`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_profile: Option<String>,
}

impl SubmissionRecord {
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

/// Relationship between a tracked job and its recorded parent job (`RW-05`).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum LineageRelation {
    /// Resumed from a predecessor's shared `x-slurm.resume` checkpoint directory.
    Resume,
    /// Explicit rerun of a previous tracked job.
    #[default]
    Rerun,
    /// Derived follow-up experiment building on a previous tracked job.
    Derived,
}

/// Parent-child lineage edge stored on a tracked submission record (`RW-05`).
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct JobLineage {
    pub parent_job_id: String,
    pub root_job_id: String,
    pub relation: LineageRelation,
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
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct RequestedWalltime {
    pub original: String,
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
    /// Ordered overlay Compose files merged on top of `spec_path` (`DX-05`).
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
