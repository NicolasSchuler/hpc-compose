mod array_local_tests;
mod probes_tests;
mod state_tests;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::job::model::{
    RequestedWalltime, SUBMISSION_SCHEMA_VERSION, SubmissionBackend, SubmissionKind,
    SubmissionRecord,
};
use crate::job::runtime_state::ServiceRuntimeStateEntry;

fn runtime_entry() -> ServiceRuntimeStateEntry {
    ServiceRuntimeStateEntry {
        service_name: "api".into(),
        step_name: Some("hpc-compose:api".into()),
        log_path: Some(PathBuf::from("/tmp/api.log")),
        launch_index: Some(0),
        launcher_pid: Some(std::process::id()),
        healthy: Some(false),
        completed_successfully: Some(false),
        readiness_configured: Some(false),
        failure_policy_mode: None,
        restart_count: Some(0),
        failure_restart_count: None,
        last_restarted_at: None,
        max_restarts: None,
        window_seconds: None,
        max_restarts_in_window: None,
        restart_failures_in_window: None,
        restart_failure_timestamps: None,
        last_exit_code: None,
        started_at: None,
        last_started_at: None,
        ready_at: None,
        finished_at: None,
        backoff_until_unix: None,
        stop_reason: None,
        duration_seconds: None,
        first_failure_at: None,
        first_failure_exit_code: None,
        first_failure_node: None,
        first_failure_rank: None,
        placement_mode: None,
        nodes: None,
        ntasks: None,
        ntasks_per_node: None,
        nodelist: None,
        assertions: None,
    }
}

fn walltime_record(requested_walltime: Option<RequestedWalltime>) -> SubmissionRecord {
    SubmissionRecord {
        schema_version: SUBMISSION_SCHEMA_VERSION,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: "12345".into(),
        submitted_at: 1_200,
        compose_file: PathBuf::from("/tmp/compose.yaml"),
        overlay_files: Vec::new(),
        submit_dir: PathBuf::from("/tmp"),
        script_path: PathBuf::from("/tmp/job.sbatch"),
        cache_dir: PathBuf::from("/tmp/cache"),
        runtime_root: None,
        batch_log: PathBuf::from("/tmp/slurm-12345.out"),
        batch_log_managed: false,
        service_logs: BTreeMap::new(),
        artifact_export_dir: None,
        resume_dir: None,
        service_name: None,
        command_override: None,
        requested_walltime,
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

#[cfg(unix)]
fn write_fake_probe(tmpdir: &Path, name: &str, stdout: &str) -> PathBuf {
    write_fake_script(
        tmpdir,
        name,
        &format!("#!/bin/sh\ncat <<'EOF'\n{stdout}\nEOF\n"),
    )
}

#[cfg(unix)]
fn write_fake_script(tmpdir: &Path, name: &str, body: &str) -> PathBuf {
    let path = tmpdir.join(name);
    crate::platform::write_test_script(&path, body);
    path
}

fn sample_record_for_scheduler_tests(root: &Path, job_id: &str) -> SubmissionRecord {
    SubmissionRecord {
        schema_version: SUBMISSION_SCHEMA_VERSION,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: job_id.to_string(),
        submitted_at: 1_700_000_000,
        compose_file: root.join("compose.yaml"),
        overlay_files: Vec::new(),
        submit_dir: root.to_path_buf(),
        script_path: root.join("hpc-compose.sbatch"),
        archived_script_path: None,
        script_sha256: None,
        cache_dir: root.join("cache"),
        runtime_root: None,
        batch_log: root.join("hpc-compose.out"),
        batch_log_managed: false,
        service_logs: BTreeMap::new(),
        artifact_export_dir: None,
        resume_dir: None,
        service_name: None,
        command_override: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: None,
        cached_artifacts: Vec::new(),
        provenance: None,
        lineage: None,
        cluster_profile: None,
    }
}
