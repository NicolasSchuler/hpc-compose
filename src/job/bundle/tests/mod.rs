use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use super::allowlist::{
    PROVENANCE_STATEMENT_FILE_NAME, RECEIPT_FILE_NAME, RO_CRATE_FILE_NAME, compare_job_id_order,
    is_redacted_fingerprint_token, redact_config_snapshot_yaml,
    redact_config_snapshot_yaml_with_scope, redact_metric_row, select_latest_record, sha256_bytes,
};
use super::provenance::{
    HPC_COMPOSE_SLURM_RUN_BUILD_TYPE, IN_TOTO_STATEMENT_V1_TYPE, SLSA_PROVENANCE_V1_PREDICATE_TYPE,
};
use super::*;
use crate::job::artifacts::ArtifactManifest;
use crate::job::events::JobEvent;
use crate::job::file_digest::sha256_file;
use crate::job::model::{
    JobLineage, LineageRelation, SubmissionBackend, SubmissionKind, SubmissionRecord,
};
use crate::redaction::{PublishRedactor, RedactKind};
use crate::tracked_paths;

mod export_tests;
mod provenance_and_export_edge_tests;
mod redaction_tests;
mod verify_tests;

fn sample_rich_job_fixture(root: &Path, job_id: &str) -> SubmissionRecord {
    let jobs_dir = root.join(".hpc-compose/jobs");
    let job_root = root.join(".hpc-compose").join(job_id);
    let metrics_dir = job_root.join("metrics");
    let diag_dir = metrics_dir.join("diagnostics");
    let logs_dir = job_root.join("logs");
    let artifacts_dir = job_root.join("artifacts/payload/default");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::create_dir_all(&diag_dir).expect("diag dir");
    fs::create_dir_all(&logs_dir).expect("logs dir");
    fs::create_dir_all(&artifacts_dir).expect("artifacts dir");

    let compose = root.join("compose.yaml");
    let overlay = root.join("overlays/site.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
    let script = jobs_dir.join(format!("{job_id}.sbatch"));
    let script_body = "#!/usr/bin/env bash\n#SBATCH --account=secret-acct\n#SBATCH --partition=gpu-a100\n#SBATCH --qos=priority\necho hf_ABCDEFGHIJKLMNOPQRSTUVWXYZ123456\n";
    fs::write(&script, script_body).expect("script");
    let batch_log = root.join(format!("hpc-compose-{job_id}.out"));
    fs::write(
        &batch_log,
        "running on hkn0101.cluster.local for /home/alice/work with hf_ABCDEFGHIJKLMNOPQRSTUVWXYZ123456\n",
    )
    .expect("batch log");
    let svc_log = logs_dir.join("app.log");
    fs::write(
        &svc_log,
        "started on hkn0101.cluster.local Bearer supersecret-token-xyz\n",
    )
    .expect("svc log");

    fs::write(
        job_root.join("host.json"),
        r#"{"schema_version":1,"captured_at_unix":1796637600,"hostname":"hkn0101.cluster.local","nodelist":"hkn[0101-0102]","slurm_job_id":"777","slurm_cluster_name":"kit-haicore","slurm_partition":"gpu-a100","gpus":[{"index":0,"name":"NVIDIA A100","uuid":"GPU-1111-2222-3333"}]}"#,
    )
    .expect("host.json");
    fs::write(
        job_root.join("state.json"),
        format!(
            r#"{{"schema_version":3,"job_id":"{job_id}","job_status":"COMPLETED","job_exit_code":0,"attempt":1,"is_resume":false,"updated_at":1796637650,"resume_dir":"/home/alice/resume","services":[{{"service_name":"app","completed_successfully":true,"nodelist":"hkn0101.cluster.local","log_path":"{}","started_at":100,"finished_at":200,"last_exit_code":0}}]}}"#,
            svc_log.display()
        ),
    )
    .expect("state.json");
    fs::write(
        metrics_dir.join("meta.json"),
        r#"{"schema_version":1,"job_id":"777","interval_seconds":5,"started_at":1796637600,"stopped_at":1796637650,"collectors":[{"name":"gpu","status":"ok","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false,"degraded_ticks":0}]}"#,
    )
    .expect("meta.json");
    fs::write(
        metrics_dir.join("coverage.jsonl"),
        r#"{"ts":1796637600,"collector":"gpu","status":"ok","node":"hkn0101.cluster.local"}"#,
    )
    .expect("coverage");
    fs::write(
        metrics_dir.join("gpu.jsonl"),
        "{\"ts\":1796637600,\"node\":\"hkn0101.cluster.local\",\"gpu\":0,\"uuid\":\"GPU-1111-2222-3333\",\"util_gpu\":80,\"mem_used_mib\":4000,\"mem_total_mib\":40960,\"power_w\":200.0}\n{\"ts\":1796637610,\"node\":\"hkn0101.cluster.local\",\"gpu\":0,\"uuid\":\"GPU-1111-2222-3333\",\"util_gpu\":90,\"mem_used_mib\":4200,\"mem_total_mib\":40960,\"power_w\":220.0}\n",
    )
    .expect("gpu.jsonl");
    fs::write(
        metrics_dir.join("cpu.jsonl"),
        "{\"ts\":1796637600,\"node\":\"hkn0101.cluster.local\",\"cpu_pct\":55.0}\n",
    )
    .expect("cpu.jsonl");
    fs::write(
        metrics_dir.join("slurm.jsonl"),
        "{\"ts\":1796637600,\"job_step\":\"777.0\",\"nodelist\":\"hkn[0101-0102]\",\"ave_cpu\":\"00:01:00\"}\n",
    )
    .expect("slurm.jsonl");
    fs::write(
        metrics_dir.join("steps.jsonl"),
        "{\"step_id\":\"777.0\",\"service\":\"app\",\"node\":\"hkn0101.cluster.local\"}\n",
    )
    .expect("steps.jsonl");
    fs::write(
        metrics_dir.join("gpu_processes.jsonl"),
        "{\"ts\":1796637600,\"pid\":999,\"cmdline\":\"secret-cmd\"}\n",
    )
    .expect("gpu_processes");
    fs::write(diag_dir.join("env.txt"), "SECRET_KEY=never-export-me\n").expect("diag env");

    fs::write(artifacts_dir.join("result.txt"), "accuracy=0.95\n").expect("artifact payload");
    fs::write(
        job_root.join("artifacts/manifest.json"),
        r#"{"schema_version":4,"job_id":"777","job_outcome":"succeeded","attempt":1,"collected_at":"2026-12-07T00:00:00Z","collect_policy":"always","resume_dir":"/home/alice/resume","declared_source_patterns":["/hpc-compose/job/result.txt"],"matched_source_paths":["/home/alice/run/result.txt"],"copied_relative_paths":["default/result.txt"],"warnings":[],"bundles":{}}"#,
    )
    .expect("manifest");

    SubmissionRecord {
        schema_version: 3,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: job_id.to_string(),
        submitted_at: 1_796_637_600,
        compose_file: compose,
        overlay_files: vec![overlay],
        submit_dir: root.to_path_buf(),
        script_path: script.clone(),
        cache_dir: root.join("cache"),
        runtime_root: None,
        batch_log,
        batch_log_managed: true,
        service_logs: BTreeMap::from([("app".to_string(), svc_log)]),
        artifact_export_dir: Some("/home/alice/results".to_string()),
        resume_dir: Some(PathBuf::from("/home/alice/resume")),
        service_name: None,
        command_override: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: Some(
            "x-slurm:\n  account: secret-acct\n  partition: gpu-a100\n  cache_dir: /home/alice/cache\nservices:\n  app:\n    image: alpine:3.20\n"
                .to_string(),
        ),
        cached_artifacts: vec![root.join("cache/base/img.sqsh")],
        provenance: None,
        script_sha256: Some(sha256_bytes(script_body.as_bytes())),
        archived_script_path: Some(script),
        lineage: Some(JobLineage {
            parent_job_id: "700".to_string(),
            root_job_id: "700".to_string(),
            relation: LineageRelation::Resume,
            parent_compose_file: Some(PathBuf::from("/home/alice/old/compose.yaml")),
        }),
        cluster_profile: Some("haicore".to_string()),
    }
}

fn copy_dir_all(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).expect("mkdir dst");
    for entry in fs::read_dir(src).expect("read src") {
        let entry = entry.expect("entry");
        let target = dst.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_dir_all(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).expect("copy file");
        }
    }
}

fn reseal_bundle_checksums(dir: &Path) {
    let digests = super::allowlist::hash_bundle_files(dir).expect("hash bundle files");
    super::allowlist::write_sha256sums(&dir.join(super::allowlist::CHECKSUMS_FILE_NAME), &digests)
        .expect("write SHA256SUMS");
}
