//! Shared path layout helpers for tracked runtime state and submission metadata.

use std::path::{Path, PathBuf};

pub(crate) const METADATA_DIR_NAME: &str = ".hpc-compose";
pub(crate) const JOBS_DIR_NAME: &str = "jobs";
pub(crate) const LATEST_RECORD_FILE_NAME: &str = "latest.json";
pub(crate) const RUN_LATEST_RECORD_FILE_NAME: &str = "latest-run.json";
pub(crate) const NOTEBOOK_LATEST_RECORD_FILE_NAME: &str = "latest-notebook.json";
pub(crate) const ATTEMPTS_DIR_NAME: &str = "attempts";
pub(crate) const LOGS_DIR_NAME: &str = "logs";
pub(crate) const DEFAULT_BATCH_LOG_FILE_PATTERN: &str = "hpc-compose-%j.out";
pub(crate) const METRICS_DIR_NAME: &str = "metrics";
pub(crate) const ARTIFACTS_DIR_NAME: &str = "artifacts";
pub(crate) const ARTIFACT_PAYLOAD_DIR_NAME: &str = "payload";
pub(crate) const CONTROL_DIR_NAME: &str = "control";
pub(crate) const ARTIFACT_MANIFEST_FILE_NAME: &str = "manifest.json";
pub(crate) const STATE_FILE_NAME: &str = "state.json";
pub(crate) const EVENTS_FILE_NAME: &str = "events.jsonl";
pub(crate) const APP_METRICS_FILE_NAME: &str = "app_metrics.jsonl";
pub(crate) const ANNOTATIONS_FILE_NAME: &str = "annotations.jsonl";
pub(crate) const PHASES_DIR_NAME: &str = "phases";
pub(crate) const HOST_FACTS_FILE_NAME: &str = "host.json";
pub(crate) const COVERAGE_METRICS_FILE_NAME: &str = "coverage.jsonl";
pub(crate) const STEP_MAP_FILE_NAME: &str = "steps.jsonl";

/// Standard per-job telemetry files stored under `.hpc-compose/<job>/metrics/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum MetricsFile {
    /// Sampler metadata and collector coverage summary (`meta.json`).
    Meta,
    /// Per-device GPU telemetry JSONL (`gpu.jsonl`).
    Gpu,
    /// Per-process GPU attribution JSONL (`gpu_processes.jsonl`).
    GpuProcesses,
    /// Per-node CPU telemetry JSONL (`cpu.jsonl`).
    Cpu,
    /// Per-step Slurm `sstat` telemetry JSONL (`slurm.jsonl`).
    Slurm,
    /// Per-interval collector coverage event log (`coverage.jsonl`).
    Coverage,
}

impl MetricsFile {
    /// All standard metrics files in canonical order.
    #[allow(dead_code)] // Used by consumers/tests iterating the full metrics layout.
    pub(crate) const ALL: &'static [Self] = &[
        Self::Meta,
        Self::Gpu,
        Self::GpuProcesses,
        Self::Cpu,
        Self::Slurm,
        Self::Coverage,
    ];

    /// File name within the job's `metrics/` directory.
    #[must_use]
    pub(crate) const fn file_name(&self) -> &'static str {
        match self {
            Self::Meta => "meta.json",
            Self::Gpu => "gpu.jsonl",
            Self::GpuProcesses => "gpu_processes.jsonl",
            Self::Cpu => "cpu.jsonl",
            Self::Slurm => "slurm.jsonl",
            Self::Coverage => COVERAGE_METRICS_FILE_NAME,
        }
    }

    /// Joins this file name onto `metrics_dir`.
    #[must_use]
    pub(crate) fn path_in(&self, metrics_dir: &Path) -> PathBuf {
        metrics_dir.join(self.file_name())
    }
}

/// Sidecar path storing `(path, size, mtime) -> sha256` metadata next to a
/// prepared container image so `runtime.verify.at_launch` can reuse the digest
/// recorded by `prepare` without re-hashing multi-GB images on every render.
#[must_use]
pub(crate) fn artifact_digest_cache_path(artifact_path: &Path) -> PathBuf {
    let filename = artifact_path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("artifact");
    artifact_path.with_file_name(format!("{filename}.sha256-cache"))
}
pub(crate) const ALLOCATION_DIR_NAME: &str = "allocation";
pub(crate) const PRIMARY_NODE_FILE_NAME: &str = "primary_node";
pub(crate) const NODELIST_FILE_NAME: &str = "nodes.txt";
/// Legacy nodelist filename used only when bootstrapping inside an active
/// allocation.
///
/// This predates the tracked runtime allocation layout, whose canonical
/// expanded nodelist uses [`NODELIST_FILE_NAME`] (`nodes.txt`). Keep the two
/// names distinct so active-allocation `HPC_COMPOSE_NODELIST_FILE` remains
/// byte-for-byte compatible with existing workflows.
pub(crate) const LEGACY_ACTIVE_ALLOCATION_NODELIST_FILE_NAME: &str = "nodelist";
pub(crate) const RESUME_METADATA_DIR_NAME: &str = "_hpc-compose";
pub(crate) const SERVICE_EXITS_DIR_NAME: &str = "service-exits";
pub(crate) const HOOKS_DIR_NAME: &str = "hooks";
pub(crate) const SERVICE_NODELISTS_DIR_NAME: &str = "service-nodelists";
pub(crate) const MPI_HOSTFILES_DIR_NAME: &str = "mpi-hostfiles";
pub(crate) const DISTRIBUTED_HOSTFILES_DIR_NAME: &str = "distributed-hostfiles";
/// The per-job runtime segment of the enroot cache/data/tmp layout
/// (`$CACHE_ROOT/runtime/<job_id>/...`). Named to avoid colliding with the
/// compose-level runtime-state root introduced in later work.
pub(crate) const ENROOT_RUNTIME_DIR_NAME: &str = "runtime";

// In-container path vocabulary. These paths live inside the runtime container
// under the reserved `/hpc-compose/job` mount destination. The base directory
// is the single source of truth referenced by the spec validator, the planner
// (which forbids users from overriding it as a mount), the artifact path
// normalizer, and the rendered batch script's bind-mount spec.
pub(crate) const JOB_CONTAINER_DIR: &str = "/hpc-compose/job";

/// In-container destination for the read-only dataset bound by `run --dataset`.
///
/// Exposed in-job as `HPC_COMPOSE_DATASET_DIR`. Deliberately a sibling of
/// [`JOB_CONTAINER_DIR`] (not nested beneath it) so it is not a reserved runtime
/// mount destination and passes the planner's mount-destination guard.
pub(crate) const DATASET_CONTAINER_DIR: &str = "/hpc-compose/dataset";

/// In-container destination for artifacts collected by `run --output`.
///
/// Exposed in-job as `HPC_COMPOSE_OUTPUT_DIR` and declared as an
/// `slurm.artifacts.paths` entry. It lives *beneath* [`JOB_CONTAINER_DIR`]
/// (but is not the reserved `.../artifacts` export tree) because artifact source
/// paths must resolve under the job container directory.
pub(crate) const OUTPUT_CONTAINER_DIR: &str = "/hpc-compose/job/output";

/// In-container mount destination for the shared `slurm.resume.path` tree.
pub(crate) const RESUME_CONTAINER_DIR: &str = "/hpc-compose/resume";

/// Returns `true` if `path` equals [`JOB_CONTAINER_DIR`] or is nested beneath it.
///
/// Used by spec validation to gate artifact and assertion paths: users may
/// pass either the bare mount destination or any path beneath it, but not a
/// sibling like `/hpc-compose/jobevil` that happens to share a string prefix.
#[must_use]
pub(crate) fn is_under_job_container_dir(path: &str) -> bool {
    path == JOB_CONTAINER_DIR
        || path
            .strip_prefix(JOB_CONTAINER_DIR)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Joins `sub` under [`JOB_CONTAINER_DIR`], normalizing any leading slashes on
/// `sub` so that both `"hooks"` and `"/hooks"` produce `/hpc-compose/job/hooks`.
#[must_use]
pub(crate) fn under_job_container_dir(sub: &str) -> String {
    let trimmed = sub.trim_start_matches('/');
    format!("{JOB_CONTAINER_DIR}/{trimmed}")
}

/// Converts a service name into the tracked log file name used on disk.
#[must_use]
pub(crate) fn log_file_name_for_service(value: &str) -> String {
    format!("{}.log", crate::domain::service_token(value))
}

#[must_use]
pub(crate) fn metadata_root_for(spec_path: &Path) -> PathBuf {
    let parent = match spec_path.parent() {
        Some(parent) => parent,
        None => Path::new("."),
    };
    parent.join(METADATA_DIR_NAME)
}

#[must_use]
pub(crate) fn jobs_dir_for(spec_path: &Path) -> PathBuf {
    metadata_root_for(spec_path).join(JOBS_DIR_NAME)
}

/// Returns the immutable per-job submitted script archive path
/// (`<compose_dir>/.hpc-compose/jobs/<job_id>.sbatch`).
#[must_use]
pub(crate) fn submitted_script_archive_path_for(spec_path: &Path, job_id: &str) -> PathBuf {
    jobs_dir_for(spec_path).join(format!("{job_id}.sbatch"))
}

#[must_use]
pub(crate) fn latest_record_path_for(spec_path: &Path) -> PathBuf {
    metadata_root_for(spec_path).join(LATEST_RECORD_FILE_NAME)
}

#[must_use]
pub(crate) fn latest_run_record_path_for(spec_path: &Path) -> PathBuf {
    metadata_root_for(spec_path).join(RUN_LATEST_RECORD_FILE_NAME)
}

#[must_use]
pub(crate) fn latest_notebook_record_path_for(spec_path: &Path) -> PathBuf {
    metadata_root_for(spec_path).join(NOTEBOOK_LATEST_RECORD_FILE_NAME)
}

/// Returns the directory that holds per-job runtime roots for `submit_dir`:
/// `<submit_dir>/.hpc-compose`. The per-job runtime root is this joined with the
/// job id (see [`runtime_job_root`]). This is the default value the renderer
/// bakes into `JOB_ROOT` so the running job no longer depends on
/// `$SLURM_SUBMIT_DIR` being set and shared-visible.
#[must_use]
pub(crate) fn runtime_root_for(submit_dir: &Path) -> PathBuf {
    submit_dir.join(METADATA_DIR_NAME)
}

/// Resolves the per-job runtime root *parent* for a submission: the
/// `slurm.runtime_root` override (resolved against `submit_dir`, absolute
/// values kept as-is) when set, otherwise the default `<submit_dir>/.hpc-compose`
/// (see [`runtime_root_for`]). This is the single resolution shared by the
/// renderer (which bakes it into `JOB_ROOT`) and the submission record (which
/// persists the override so later lookups address the same directory).
#[must_use]
pub(crate) fn resolve_runtime_root(
    submit_dir: &Path,
    runtime_root_override: Option<&str>,
) -> PathBuf {
    match runtime_root_override {
        Some(raw) => crate::path_util::absolute_path(Path::new(raw), submit_dir),
        None => runtime_root_for(submit_dir),
    }
}

#[must_use]
pub(crate) fn runtime_job_root(submit_dir: &Path, job_id: &str) -> PathBuf {
    runtime_root_for(submit_dir).join(job_id)
}

/// Returns the per-job enroot runtime directory reaped on cleanup/teardown:
/// `<cache_dir>/runtime/<job_id>`. This is the parent of the `{cache,data,tmp}`
/// subdirs the renderer exports as `ENROOT_CACHE_PATH`/`ENROOT_DATA_PATH`/
/// `ENROOT_TEMP_PATH`. Namespaced by `job_id`, so removing it never touches the
/// shared cache root.
#[must_use]
pub(crate) fn enroot_runtime_job_dir(cache_dir: &Path, job_id: &str) -> PathBuf {
    cache_dir.join(ENROOT_RUNTIME_DIR_NAME).join(job_id)
}

#[must_use]
pub(crate) fn attempts_dir(job_root: &Path) -> PathBuf {
    job_root.join(ATTEMPTS_DIR_NAME)
}

#[must_use]
pub(crate) fn attempt_root(job_root: &Path, attempt: u32) -> PathBuf {
    attempts_dir(job_root).join(attempt.to_string())
}

#[must_use]
pub(crate) fn latest_logs_dir(job_root: &Path) -> PathBuf {
    job_root.join(LOGS_DIR_NAME)
}

#[cfg(test)]
#[must_use]
pub(crate) fn latest_metrics_dir(job_root: &Path) -> PathBuf {
    job_root.join(METRICS_DIR_NAME)
}

#[must_use]
pub(crate) fn latest_artifacts_dir(job_root: &Path) -> PathBuf {
    job_root.join(ARTIFACTS_DIR_NAME)
}

#[must_use]
pub(crate) fn control_dir(job_root: &Path) -> PathBuf {
    job_root.join(CONTROL_DIR_NAME)
}

#[must_use]
pub(crate) fn latest_state_path(job_root: &Path) -> PathBuf {
    job_root.join(STATE_FILE_NAME)
}

#[must_use]
pub(crate) fn coverage_metrics_path(metrics_dir: &Path) -> PathBuf {
    MetricsFile::Coverage.path_in(metrics_dir)
}

#[must_use]
pub(crate) fn attempt_state_path(attempt_root: &Path) -> PathBuf {
    attempt_root.join(STATE_FILE_NAME)
}

#[must_use]
pub(crate) fn attempt_events_path(attempt_root: &Path) -> PathBuf {
    attempt_root.join(EVENTS_FILE_NAME)
}

#[must_use]
pub(crate) fn artifact_manifest_path(artifacts_dir: &Path) -> PathBuf {
    artifacts_dir.join(ARTIFACT_MANIFEST_FILE_NAME)
}

#[must_use]
pub(crate) fn artifact_payload_dir(artifacts_dir: &Path) -> PathBuf {
    artifacts_dir.join(ARTIFACT_PAYLOAD_DIR_NAME)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn is_under_job_container_dir_guards_sibling_prefixes() {
        assert!(is_under_job_container_dir(JOB_CONTAINER_DIR));
        assert!(is_under_job_container_dir("/hpc-compose/job/data"));
        assert!(is_under_job_container_dir("/hpc-compose/job/a/b"));
        // Siblings that merely share the string prefix must NOT count as "under".
        assert!(!is_under_job_container_dir("/hpc-compose/jobevil"));
        assert!(!is_under_job_container_dir("/hpc-compose/job-extra/x"));
        assert!(!is_under_job_container_dir("/etc/passwd"));
        // The join helper normalizes leading slashes.
        assert_eq!(under_job_container_dir("hooks"), "/hpc-compose/job/hooks");
        assert_eq!(under_job_container_dir("/hooks"), "/hpc-compose/job/hooks");
        assert_eq!(under_job_container_dir("///a/b"), "/hpc-compose/job/a/b");
        assert_eq!(
            log_file_name_for_service("svc/name.with spaces"),
            "svc_x2f_name_x2e_with_x20_spaces.log"
        );
    }

    #[test]
    fn compose_level_metadata_paths_match_expected_layout() {
        let spec_path = Path::new("/tmp/project/compose.yaml");

        assert_eq!(
            metadata_root_for(spec_path),
            Path::new("/tmp/project/.hpc-compose")
        );
        assert_eq!(
            jobs_dir_for(spec_path),
            Path::new("/tmp/project/.hpc-compose/jobs")
        );
        assert_eq!(
            latest_record_path_for(spec_path),
            Path::new("/tmp/project/.hpc-compose/latest.json")
        );
        assert_eq!(
            latest_run_record_path_for(spec_path),
            Path::new("/tmp/project/.hpc-compose/latest-run.json")
        );
        assert_eq!(
            latest_notebook_record_path_for(spec_path),
            Path::new("/tmp/project/.hpc-compose/latest-notebook.json")
        );
    }

    #[test]
    fn enroot_runtime_job_dir_is_namespaced_by_job_id() {
        assert_eq!(
            enroot_runtime_job_dir(Path::new("/cache"), "123"),
            Path::new("/cache/runtime/123")
        );
    }

    #[test]
    fn runtime_job_paths_cover_latest_and_attempt_views() {
        let job_root = runtime_job_root(Path::new("/submit"), "12345");
        let attempt_root = attempt_root(&job_root, 2);

        assert_eq!(job_root, Path::new("/submit/.hpc-compose/12345"));
        assert_eq!(
            attempts_dir(&job_root),
            Path::new("/submit/.hpc-compose/12345/attempts")
        );
        assert_eq!(
            attempt_root,
            Path::new("/submit/.hpc-compose/12345/attempts/2")
        );

        assert_eq!(
            latest_logs_dir(&job_root),
            Path::new("/submit/.hpc-compose/12345/logs")
        );
        assert_eq!(
            latest_metrics_dir(&job_root),
            Path::new("/submit/.hpc-compose/12345/metrics")
        );
        assert_eq!(
            latest_artifacts_dir(&job_root),
            Path::new("/submit/.hpc-compose/12345/artifacts")
        );
        assert_eq!(
            latest_state_path(&job_root),
            Path::new("/submit/.hpc-compose/12345/state.json")
        );

        assert_eq!(
            attempt_state_path(&attempt_root),
            Path::new("/submit/.hpc-compose/12345/attempts/2/state.json")
        );
        assert_eq!(
            artifact_manifest_path(&latest_artifacts_dir(&job_root)),
            Path::new("/submit/.hpc-compose/12345/artifacts/manifest.json")
        );
        assert_eq!(
            artifact_payload_dir(&latest_artifacts_dir(&job_root)),
            Path::new("/submit/.hpc-compose/12345/artifacts/payload")
        );
    }

    #[test]
    fn active_allocation_nodelist_filename_remains_legacy_and_distinct() {
        assert_eq!(LEGACY_ACTIVE_ALLOCATION_NODELIST_FILE_NAME, "nodelist");
        assert_eq!(NODELIST_FILE_NAME, "nodes.txt");
        assert_ne!(
            LEGACY_ACTIVE_ALLOCATION_NODELIST_FILE_NAME,
            NODELIST_FILE_NAME
        );
    }

    #[test]
    fn metrics_file_enum_lists_all_standard_files_and_digest_cache_path() {
        let names: Vec<&str> = MetricsFile::ALL
            .iter()
            .map(MetricsFile::file_name)
            .collect();
        assert_eq!(
            names,
            vec![
                "meta.json",
                "gpu.jsonl",
                "gpu_processes.jsonl",
                "cpu.jsonl",
                "slurm.jsonl",
                "coverage.jsonl",
            ]
        );
        assert_eq!(
            MetricsFile::Meta.path_in(Path::new("/job/metrics")),
            Path::new("/job/metrics/meta.json")
        );
        assert_eq!(
            artifact_digest_cache_path(Path::new("/cache/prepared/app.sqsh")),
            Path::new("/cache/prepared/app.sqsh.sha256-cache")
        );
    }
}
