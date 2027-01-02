mod export_tests;
mod transaction_tests;
mod verify_tests;

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crate::job::model::{
    SUBMISSION_SCHEMA_VERSION, SubmissionBackend, SubmissionKind, SubmissionRecord,
};
use crate::job::record::write_submission_record;

use super::{
    ARTIFACT_MANIFEST_SCHEMA_VERSION, ArtifactManifest, artifact_manifest_path_for_record,
};

fn artifact_manifest(job_id: &str) -> ArtifactManifest {
    ArtifactManifest {
        schema_version: ARTIFACT_MANIFEST_SCHEMA_VERSION,
        job_id: job_id.to_string(),
        collect_policy: "always".into(),
        collected_at: "2026-04-05T10:00:00Z".into(),
        job_outcome: "success".into(),
        attempt: Some(2),
        is_resume: Some(true),
        resume_dir: Some(PathBuf::from("/shared/resume")),
        declared_source_patterns: Vec::new(),
        matched_source_paths: Vec::new(),
        copied_relative_paths: Vec::new(),
        warnings: Vec::new(),
        bundles: BTreeMap::new(),
        file_digests: BTreeMap::new(),
    }
}

fn artifact_record(tmpdir: &Path, job_id: &str) -> SubmissionRecord {
    let compose = tmpdir.join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let record = SubmissionRecord {
        schema_version: SUBMISSION_SCHEMA_VERSION,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: job_id.to_string(),
        submitted_at: 1,
        compose_file: compose,
        overlay_files: Vec::new(),
        submit_dir: tmpdir.to_path_buf(),
        script_path: tmpdir.join("job.sbatch"),
        cache_dir: tmpdir.join("cache"),
        runtime_root: None,
        batch_log: tmpdir.join(format!("slurm-{job_id}.out")),
        batch_log_managed: false,
        service_logs: BTreeMap::new(),
        artifact_export_dir: Some("./results/${SLURM_JOB_ID}".into()),
        resume_dir: None,
        service_name: None,
        command_override: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: None,
        cached_artifacts: Vec::new(),
        provenance: None,
        script_sha256: None,
        archived_script_path: None,
        lineage: None,
        cluster_profile: None,
    };
    write_submission_record(&record).expect("write record");
    record
}

fn write_artifact_manifest(record: &SubmissionRecord, manifest: &ArtifactManifest) {
    let path = artifact_manifest_path_for_record(record);
    fs::create_dir_all(path.parent().expect("manifest parent")).expect("manifest dir");
    fs::write(
        path,
        serde_json::to_vec_pretty(manifest).expect("manifest json"),
    )
    .expect("write manifest");
}

fn snapshot_tree(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn visit(root: &Path, path: &Path, snapshot: &mut BTreeMap<String, Vec<u8>>) {
        let mut entries = fs::read_dir(path)
            .expect("read snapshot directory")
            .collect::<io::Result<Vec<_>>>()
            .expect("snapshot entries");
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            let path = entry.path();
            let relative = path
                .strip_prefix(root)
                .expect("snapshot relative path")
                .to_string_lossy()
                .to_string();
            let metadata = fs::symlink_metadata(&path).expect("snapshot metadata");
            if metadata.is_dir() {
                snapshot.insert(format!("dir:{relative}"), Vec::new());
                visit(root, &path, snapshot);
            } else if metadata.file_type().is_symlink() {
                snapshot.insert(
                    format!("link:{relative}"),
                    fs::read_link(&path)
                        .expect("snapshot symlink")
                        .to_string_lossy()
                        .as_bytes()
                        .to_vec(),
                );
            } else {
                snapshot.insert(format!("file:{relative}"), fs::read(&path).expect("file"));
            }
        }
    }

    let mut snapshot = BTreeMap::new();
    visit(root, root, &mut snapshot);
    snapshot
}

fn assert_no_transaction_debris(root: &Path) {
    let debris = snapshot_tree(root)
        .into_keys()
        .filter(|path| path.contains(".hpc-compose-export-transaction-"))
        .collect::<Vec<_>>();
    assert!(debris.is_empty(), "transaction debris remains: {debris:?}");
}
