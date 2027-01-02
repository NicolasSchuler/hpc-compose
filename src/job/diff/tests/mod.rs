use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use crate::job::model::{
    SUBMISSION_SCHEMA_VERSION, SubmissionBackend, SubmissionKind, SubmissionRecord,
    public_config_value,
};
use crate::job::provenance::GitProvenance;
use crate::job::record::{state_path_for_record, write_submission_record};
use crate::job::scheduler::SchedulerOptions;

use super::matrix::*;
use super::pairwise::*;
use super::sections::*;
use super::spec_diff::*;
use super::*;

mod matrix_and_telemetry;
mod pairwise_and_spec;

fn local_diff_record(root: &Path, job_id: &str, config_snapshot_yaml: &str) -> SubmissionRecord {
    let mut service_logs = BTreeMap::new();
    service_logs.insert(
        "app".to_string(),
        root.join(format!(".hpc-compose/{job_id}/logs/app.log")),
    );
    SubmissionRecord {
        schema_version: SUBMISSION_SCHEMA_VERSION,
        backend: SubmissionBackend::Local,
        kind: SubmissionKind::Main,
        job_id: job_id.to_string(),
        submitted_at: 100,
        compose_file: root.join("compose.yaml"),
        overlay_files: Vec::new(),
        submit_dir: root.to_path_buf(),
        script_path: root.join(format!("{job_id}.sbatch")),
        cache_dir: root.join("cache"),
        runtime_root: None,
        batch_log: root.join(format!("job-{job_id}.out")),
        batch_log_managed: false,
        service_logs,
        artifact_export_dir: None,
        resume_dir: None,
        service_name: None,
        command_override: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: Some(config_snapshot_yaml.to_string()),
        cached_artifacts: Vec::new(),
        provenance: None,
        script_sha256: None,
        archived_script_path: None,
        lineage: None,
        cluster_profile: None,
    }
}

fn write_local_diff_record(record: &SubmissionRecord, state_json: &str) {
    fs::write(
        &record.compose_file,
        "services:\n  app:\n    image: app.sqsh\n",
    )
    .expect("compose");
    write_submission_record(record).expect("record");
    let state_path = state_path_for_record(record);
    if let Some(parent) = state_path.parent() {
        fs::create_dir_all(parent).expect("state dir");
    }
    fs::write(state_path, state_json).expect("state");
}

fn row_for<'a>(report: &'a JobMatrixReport, path: &str) -> Option<&'a JobMatrixRow> {
    report.rows.iter().find(|row| row.path == path)
}
