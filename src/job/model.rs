use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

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
    /// Ordered overlay Compose files merged on top of `compose_file`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub overlay_files: Vec<PathBuf>,
    pub submit_dir: PathBuf,
    pub script_path: PathBuf,
    pub cache_dir: PathBuf,
    /// Resolved `slurm.runtime_root` override (the parent of `<job_id>/`).
    /// `None` when the default `<submit_dir>/.hpc-compose` layout is used;
    /// readers fall back to that default via `runtime_job_root_for_record`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_root: Option<PathBuf>,
    pub batch_log: PathBuf,
    /// True when `batch_log` is the hpc-compose-owned default path and can be
    /// removed by tracked-job cleanup. False for user-pinned `slurm.output`.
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
    let name = if let Some((name, digest)) = value.split_once("@sha256:") {
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return false;
        }
        name
    } else {
        value
    };
    if name.is_empty()
        || name.contains('@')
        || value.contains(char::is_whitespace)
        || value.contains(['?', '#', '{', '[', '\\'])
        || ["/", "./", "../", "~/"]
            .iter()
            .any(|prefix| value.starts_with(prefix))
    {
        return false;
    }
    let without_scheme = if let Some((scheme, rest)) = name.split_once("://") {
        if !matches!(scheme, "docker" | "dockerd" | "podman") || rest.is_empty() {
            return false;
        }
        rest
    } else {
        name
    };
    if without_scheme.contains("://")
        || without_scheme.starts_with('/')
        || without_scheme.split('/').any(|seg| seg == "..")
    {
        return false;
    }
    let lower = without_scheme.to_ascii_lowercase();
    ![".sqsh", ".squashfs", ".sif"]
        .iter()
        .any(|ext| lower.ends_with(ext))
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
