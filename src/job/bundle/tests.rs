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

#[test]
fn config_snapshot_keeps_site_aliases_when_another_raw_identifier_equals_one() {
    // Two exported jobs whose raw accounts look like aliases: without
    // reservation, `account-01` gets `account-02`, which is also raw.
    let mut redactor = PublishRedactor::new();
    let first = redactor.pseudonymize_identifier(RedactKind::Account, "account-01");
    let second = redactor.pseudonymize_identifier(RedactKind::Account, "account-02");
    assert_ne!(first, second);
    let partition = redactor.pseudonymize_identifier(RedactKind::Partition, "partition-01");
    let redacted = redact_config_snapshot_yaml(
        "slurm:\n  account: account-01\n  partition: partition-01\n  nodes: 2\n",
        &mut redactor,
        &BTreeSet::new(),
    )
    .expect("redacted snapshot");
    let doc: serde_norway::Value = serde_norway::from_str(&redacted).expect("yaml");
    assert_eq!(doc["slurm"]["account"].as_str(), Some(first.as_str()));
    assert_eq!(doc["slurm"]["partition"].as_str(), Some(partition.as_str()));
    assert_eq!(doc["slurm"]["nodes"].as_u64(), Some(2));
}

#[test]
fn redact_config_snapshot_keeps_safe_readiness_type_and_strips_urls_and_patterns() {
    let mut redactor = PublishRedactor::new();
    let redacted = redact_config_snapshot_yaml(
        "services:\n  server:\n    image: pytorch/pytorch:2.5.1\n    readiness:\n      type: http\n      url: http://secret-host.internal:8080/health?token=abc\n      status_code: 200\n      timeout_seconds: 120\n  worker:\n    image: alpine:3.21\n    readiness:\n      type: log\n      pattern: secret-ready-token\n",
        &mut redactor,
        &BTreeSet::new(),
    )
    .expect("redacted snapshot");
    let doc: serde_norway::Value = serde_norway::from_str(&redacted).expect("yaml");
    assert_eq!(
        doc["services"]["server"]["readiness"]["type"].as_str(),
        Some("http")
    );
    assert_eq!(
        doc["services"]["server"]["readiness"]["status_code"].as_u64(),
        Some(200)
    );
    assert!(doc["services"]["server"]["readiness"].get("url").is_none());
    assert_eq!(
        doc["services"]["worker"]["readiness"]["type"].as_str(),
        Some("log")
    );
    assert!(
        doc["services"]["worker"]["readiness"]
            .get("pattern")
            .is_none()
    );
    assert!(!redacted.contains("secret-host"));
    assert!(!redacted.contains("secret-ready-token"));
}

#[test]
fn redacted_config_snapshot_preserves_phases_nodes_watchdog_and_gpu_in_archive_mode() {
    let mut redactor = PublishRedactor::new();
    let raw = r#"name: pilot-vllm
runtime:
  backend: pyxis
  gpu: auto
x-slurm:
  nodes: 2
  gpus: 1
  cache_dir: /shared/cache
  metrics:
    enabled: true
    interval_seconds: 5
    collectors: [gpu, cpu, slurm]
  watchdog:
    enabled: true
    action: warn
    grace_period_seconds: 60
    gpu:
      window_seconds: 300
      compute_below_pct: 5
      memory_resident_above_pct: 50
    cpu:
      window_seconds: 300
      compute_below_pct: 5
      memory_resident_above_pct: 50
  phases:
    - name: model_load
      enter: { type: service, service: vllm, on: started }
      exit: { type: service, service: vllm, on: healthy }
      expect_idle: [gpu]
  extract:
    - name: acc
      service: eval
      pattern: 'acc=([0-9.]+)'
services:
  vllm:
    image: vllm/vllm-openai:v0.8.5
    x-slurm:
      gpus: 1
      failure_policy: { mode: fail_job }
    readiness:
      type: http
      url: http://127.0.0.1:8000/health
      status_code: 200
      timeout_seconds: 600
"#;
    let redacted =
        redact_config_snapshot_yaml(raw, &mut redactor, &BTreeSet::new()).expect("redacted");
    assert!(
        !redacted.contains("127.0.0.1:8000"),
        "redacted snapshot must strip readiness URL: {redacted}"
    );
    // Full EffectiveComposeConfig deserialization fails because readiness.url is stripped;
    // section-level snapshot readers must still recover phases, nodes, watchdog, and GPU flags.
    let phases = crate::spec::EffectiveComposeConfig::snapshot_declared_phases(&redacted)
        .expect("declared phases must parse from redacted snapshot");
    assert_eq!(phases.len(), 1);
    assert_eq!(phases[0].name, "model_load");
    assert_eq!(
        phases[0].expect_idle,
        vec![crate::spec::PhaseIdleResource::Gpu]
    );
    assert_eq!(
        crate::spec::EffectiveComposeConfig::snapshot_allocation_nodes(&redacted),
        Some(2)
    );
    let watchdog = crate::spec::EffectiveComposeConfig::snapshot_watchdog_config(&redacted)
        .expect("watchdog must parse from redacted snapshot")
        .expect("watchdog present");
    assert!(watchdog.enabled);
    assert_eq!(watchdog.grace_period, 60);
    assert_eq!(
        crate::spec::EffectiveComposeConfig::snapshot_metrics_interval_seconds(&redacted),
        Some(5)
    );
    assert_eq!(
        crate::spec::EffectiveComposeConfig::snapshot_requests_gpu(&redacted),
        Some(true)
    );
    let extract = crate::spec::EffectiveComposeConfig::snapshot_extract_rules(&redacted);
    assert_eq!(extract.len(), 1);
    assert_eq!(extract[0].pattern, "<redacted>");
}

#[test]
fn metric_rows_keep_aliases_that_equal_a_later_raw_name() {
    // `cn0104` gets alias `node-01` before a raw host `node-01` is known;
    // the row's alias must not be mapped again while other fields are
    // still scrubbed.
    let mut redactor = PublishRedactor::new();
    let alias = redactor.pseudonymize_hostname("cn0104");
    let _ = redactor.pseudonymize_hostname("node-01");
    let mut row = serde_json::json!({
        "node": "cn0104", "uuid": "GPU-1", "note": "peer node-01"
    });
    redact_metric_row(&mut row, "gpu.jsonl", &mut redactor, &BTreeSet::new());
    assert_eq!(row["node"], alias.as_str());
    let uuid = row["uuid"].as_str().expect("uuid alias").to_string();
    assert!(uuid.starts_with("gpu-"), "{row}");
    assert_eq!(
        row["note"],
        format!("peer {}", redactor.pseudonymize_hostname("node-01"))
    );
    // A `uuid` outside gpu.jsonl is not a device alias and is scrubbed.
    let mut other = serde_json::json!({"node": "node-01", "uuid": "cn0104"});
    redact_metric_row(&mut other, "slurm.jsonl", &mut redactor, &BTreeSet::new());
    assert_eq!(other["uuid"], alias.as_str());
}

#[test]
fn verify_text_states_that_it_checks_integrity_not_equivalence() {
    let report = RunBundleVerifyReport {
        bundle_dir: PathBuf::from("bundle"),
        verified: true,
        files_verified: 11,
        jobs_replayed: vec!["76009".to_string()],
        trust: None,
        receipt: RunBundleReceipt {
            schema_version: BUNDLE_RECEIPT_SCHEMA_VERSION,
            export_policy_version: BUNDLE_EXPORT_POLICY_VERSION,
            tool_version: "test".to_string(),
            exported_at_unix: 0,
            primary_job_id: "76009".to_string(),
            jobs: Vec::new(),
            omissions: Vec::new(),
            replay_verified: true,
            ro_crate_included: false,
            report_included: false,
            report_html_sha256: None,
            badge_included: false,
            badge_svg_sha256: None,
            provenance_statement_included: false,
        },
        redaction: RedactionSummary::default(),
    };
    let lines = crate::output::logs::format_run_bundle_verify_lines(&report);
    assert_eq!(
        lines[0],
        "Bundle integrity verified: bundle (11 files match SHA256SUMS; 1 job(s) load offline: 76009)"
    );
    let text = lines.join("\n");
    assert!(text.contains("  checked: digests,"), "{text}");
    assert!(
        text.contains("not checked: equivalence with the original run"),
        "{text}"
    );
    assert!(lines.iter().skip(1).all(|line| line.len() <= 80), "{text}");
}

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

#[test]
fn private_launchers_stay_out_of_bundles_after_secret_rotation() {
    for kind in [
        SubmissionKind::Main,
        SubmissionKind::Run,
        SubmissionKind::Notebook,
    ] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let mut record = sample_rich_job_fixture(root, "777");
        record.kind = kind;
        record.config_snapshot_yaml =
            Some("services:\n  app:\n    environment:\n      LABEL: <redacted>\n".into());
        let secret = "old-opaque-value-414";
        record.provenance = Some(crate::job::provenance::JobProvenance {
            tool_version: "test".into(),
            git: Some(crate::job::provenance::GitProvenance {
                sha: "abc".into(),
                dirty: false,
                branch: Some(secret.into()),
            }),
            image_refs: BTreeMap::from([("app".into(), format!("docker://{secret}@registry/app"))]),
            image_digests: BTreeMap::new(),
            staged_inputs: BTreeMap::from([(format!("hf://{secret}"), "dataset-digest".into())]),
            source_content_hash: None,
            service_wraps: std::collections::BTreeMap::new(),
        });
        let script = format!("export LABEL='{secret}'\n");
        fs::write(&record.script_path, &script).unwrap();
        record.script_sha256 = Some(sha256_bytes(script.as_bytes()));
        if kind == SubmissionKind::Run {
            record.command_override = Some(vec!["train".into()]);
            record.config_snapshot_yaml = None;
        }
        if kind == SubmissionKind::Notebook {
            record.command_override = Some(vec![
                "jupyter".into(),
                "--ServerApp.token".into(),
                secret.into(),
            ]);
            fs::write(&record.batch_log, format!("connection: {secret}")).unwrap();
        }
        let out_dir = root.join("bundle");
        let options = RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: true,
            include_artifacts: false,
            include_annotations: false,
            ro_crate: false,
            tarball: false,
            known_secrets: BTreeSet::from(["replacement-credential".to_string()]),
            archive_boundary: Some(root.to_owned()),
            report_generator: None,
            badge_generator: None,
        };
        let report = export_run_bundle(std::slice::from_ref(&record), &options).unwrap();
        let job = &report.receipt.jobs[0];
        assert_eq!(job.submitted_script_source_sha256, record.script_sha256);
        assert!(job.submitted_script_exported_sha256.is_none());
        assert!(!out_dir.join(".hpc-compose/jobs/777.sbatch").exists());
        assert!(record.script_path.is_file());
        if kind == SubmissionKind::Notebook {
            assert!(job.included_logs.is_empty());
            assert!(!out_dir.join(".hpc-compose/777/logs").exists());
        }
        let published = fs::read_to_string(out_dir.join(".hpc-compose/jobs/777.json")).unwrap();
        assert!(!published.contains(secret));
        assert!(published.contains("dataset-digest"));
        assert!(report.receipt.replay_verified);
    }
}

#[test]
fn export_with_logs_artifacts_ro_crate_tarball_and_verify_error_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("src");
    let out_dir = tmpdir.path().join("bundle");
    fs::create_dir_all(&root).expect("src");
    let record = sample_rich_job_fixture(&root, "777");

    let summary = export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: true,
            include_artifacts: true,
            include_annotations: false,
            ro_crate: true,
            tarball: true,
            known_secrets: BTreeSet::from(["supersecret-token-xyz".to_string()]),
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export rich bundle");

    assert!(summary.receipt.replay_verified);
    assert!(summary.ro_crate_path.is_some());
    assert!(summary.tarball_path.is_some());
    assert!(summary.tarball_sha256.is_some());
    assert!(
        !out_dir
            .join(".hpc-compose/777/metrics/diagnostics/env.txt")
            .exists()
    );
    assert!(
        !out_dir
            .join(".hpc-compose/777/metrics/gpu_processes.jsonl")
            .exists()
    );
    assert!(out_dir.join(".hpc-compose/777/logs/app.log").is_file());
    assert!(
        out_dir
            .join(".hpc-compose/777/artifacts/payload/default/result.txt")
            .is_file()
    );

    let verify_ok = verify_run_bundle(&out_dir).expect("verify ok");
    assert!(verify_ok.verified, "{verify_ok:?}");
    assert!(verify_ok.receipt.replay_verified);

    // Tamper with a log file -> verify catches SHA256 mismatch.
    fs::write(out_dir.join(".hpc-compose/777/logs/app.log"), "tampered\n").expect("tamper");
    assert!(verify_run_bundle(&out_dir).is_err());

    // Missing directory & missing receipt fail cleanly.
    assert!(verify_run_bundle(&tmpdir.path().join("does-not-exist")).is_err());
    let empty = tmpdir.path().join("empty-bundle");
    fs::create_dir_all(&empty).expect("empty");
    assert!(verify_run_bundle(&empty).is_err());
}

#[test]
fn export_and_verify_harden_redaction_nested_env_digest_boundaries_tarball_and_metadata() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("src");
    fs::create_dir_all(&root).expect("src");
    let mut record = sample_rich_job_fixture(&root, "778");

    // Exercise extra sensitive fields that must be scrubbed or excluded:
    // - username "batch" with service "batch-worker" (must not corrupt state.json service_name)
    // - cached_artifacts, cluster_profile, local image_refs, notify.email.to, reservation
    // - nested .env file under artifacts/payload/default/sub/.env
    record.cluster_profile = Some("secret-cluster-name".to_string());
    record.cached_artifacts = vec![PathBuf::from("/lustre/project/batch/cache/app.sqsh")];
    record.provenance = Some(crate::job::provenance::JobProvenance {
        tool_version: "0.4.0".to_string(),
        git: None,
        image_refs: BTreeMap::from([(
            "batch-worker".to_string(),
            "/hkfs/work/workspace/scratch/batch/local.sqsh".to_string(),
        )]),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::new(),
        source_content_hash: None,
        service_wraps: std::collections::BTreeMap::new(),
    });
    record.config_snapshot_yaml = Some(
        "x-slurm:\n  account: secret-acct\n  partition: gpu-a100\n  cache_dir: /home/batch/cache\n  reservation: maint-99\n  notify:\n    email:\n      to: ops@example.edu\nservices:\n  batch-worker:\n    image: /hkfs/work/workspace/scratch/batch/local.sqsh\n"
            .to_string(),
    );
    let runtime_dir = root.join(".hpc-compose/778");
    fs::write(
        runtime_dir.join("state.json"),
        r#"{"schema_version":1,"job_id":"778","status":"completed","services":[{"service_name":"batch-worker","completed_successfully":true,"last_exit_code":0}]}"#,
    )
    .expect("state.json");
    let nested_env = runtime_dir.join("artifacts/payload/default/sub/.env");
    fs::create_dir_all(nested_env.parent().expect("parent")).expect("sub dir");
    fs::write(&nested_env, "PRIVATE_API_KEY=nested-secret-value\n").expect("nested env");
    let manifest_path = runtime_dir.join("artifacts/manifest.json");
    fs::write(
        &manifest_path,
        r#"{"schema_version":4,"job_id":"778","job_outcome":"succeeded","attempt":1,"collected_at":"2026-12-07T00:00:00Z","collect_policy":"always","resume_dir":"/home/batch/resume","declared_source_patterns":["/hpc-compose/job/result.txt"],"matched_source_paths":["/home/batch/run/result.txt","/home/batch/run/sub/.env"],"copied_relative_paths":["default/result.txt","default/sub/.env"],"warnings":[],"bundles":{}}"#,
    )
    .expect("write manifest");

    // First export with tarball + artifacts.
    let out_a = tmpdir.path().join("bundle-a");
    let summary_a = export_run_bundle(
        &[record.clone()],
        &RunBundleExportOptions {
            out_dir: out_a.clone(),
            include_logs: true,
            include_artifacts: true,
            include_annotations: false,
            ro_crate: true,
            tarball: true,
            known_secrets: BTreeSet::from(["supersecret-token-xyz".to_string()]),
            archive_boundary: Some(root.clone()),
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export bundle-a");

    // Nested .env must be omitted and manifest.json reconciled.
    assert!(
        !out_a
            .join(".hpc-compose/778/artifacts/payload/default/sub/.env")
            .exists()
    );
    assert!(
        summary_a
            .receipt
            .omissions
            .iter()
            .any(|o| o.reason.contains(".env")),
        "expected omission for nested .env: {:?}",
        summary_a.receipt.omissions
    );
    let exported_manifest =
        fs::read_to_string(out_a.join(".hpc-compose/778/artifacts/manifest.json"))
            .expect("exported manifest");
    assert!(!exported_manifest.contains(".env"), "{exported_manifest}");

    // Exported job JSON & effective config must scrub sensitive fields while
    // preserving `batch-worker` in state.json.
    let exported_job =
        fs::read_to_string(out_a.join(".hpc-compose/jobs/778.json")).expect("job json");
    for forbidden in [
        "secret-cluster-name",
        "ops@example.edu",
        "maint-99",
        "/lustre/project/batch",
        "/hkfs/work/workspace/scratch/batch",
        "nested-secret-value",
    ] {
        assert!(
            !exported_job.contains(forbidden),
            "exported job JSON leaked '{forbidden}': {exported_job}"
        );
    }
    let exported_state =
        fs::read_to_string(out_a.join(".hpc-compose/778/state.json")).expect("state.json");
    assert!(
        exported_state.contains("\"batch-worker\""),
        "service name must be preserved in state.json: {exported_state}"
    );

    // The tarball is deterministic for a given export time: the receipt
    // sealed into it records `exported_at_unix` (the current second), so
    // two exports of the same input give the same bytes when both carry
    // the same second. Each export goes to a directory with the basename
    // `same-bundle` (the basename is the path prefix inside the tarball)
    // under a parent of its own. A pair with the clock ticking between
    // its two exports says nothing, and is exported again.
    const MAX_EXPORT_PAIRS: usize = 20;
    let export_same_bundle = || {
        let parent = tempfile::tempdir().expect("parent of same-bundle");
        export_run_bundle(
            &[record.clone()],
            &RunBundleExportOptions {
                out_dir: parent.path().join("same-bundle"),
                include_logs: false,
                include_artifacts: false,
                include_annotations: false,
                ro_crate: false,
                tarball: true,
                known_secrets: BTreeSet::new(),
                archive_boundary: Some(root.clone()),
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("tarball export")
    };
    let mut export_seconds = Vec::new();
    let same_second_pair = (0..MAX_EXPORT_PAIRS).find_map(|_| {
        let first = export_same_bundle();
        let second = export_same_bundle();
        export_seconds.push((
            first.receipt.exported_at_unix,
            second.receipt.exported_at_unix,
        ));
        (first.receipt.exported_at_unix == second.receipt.exported_at_unix)
            .then_some((first, second))
    });
    let Some((t1, t2)) = same_second_pair else {
        panic!(
            "the clock ticked between the two exports of every one of {MAX_EXPORT_PAIRS} \
             pairs, so no two tarballs with the same export time could be compared \
             (exported_at_unix of each pair: {export_seconds:?})"
        );
    };
    assert!(t1.tarball_sha256.is_some(), "the export wrote a tarball");
    assert_eq!(
        t1.tarball_sha256, t2.tarball_sha256,
        "two exports of the same run with the same exported_at_unix ({}) must yield the \
         same tarball sha256",
        t1.receipt.exported_at_unix
    );
    // Existing sibling tarball must refuse clobbering AND leave no partial out_dir.
    let clobber_out = tmpdir.path().join("clobber-test");
    fs::write(tmpdir.path().join("clobber-test.tar.gz"), b"existing").expect("existing tar");
    let err = export_run_bundle(
        &[record.clone()],
        &RunBundleExportOptions {
            out_dir: clobber_out.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            ro_crate: false,
            tarball: true,
            known_secrets: BTreeSet::new(),
            archive_boundary: Some(root.clone()),
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect_err("must refuse to clobber existing tarball");
    assert!(err.to_string().contains("already exists"), "got: {err:#}");
    assert!(
        !clobber_out.exists(),
        "failed pre-check must not leave partial out_dir behind"
    );

    // Mutable script digest mismatch -> rendered.sbatch omitted with omission entry.
    let mut mismatch_rec = record.clone();
    mismatch_rec.script_sha256 = Some("0".repeat(64));
    let mismatch_out = tmpdir.path().join("bundle-mismatch");
    let mismatch_summary = export_run_bundle(
        &[mismatch_rec],
        &RunBundleExportOptions {
            out_dir: mismatch_out.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            ro_crate: false,
            tarball: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: Some(root.clone()),
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export with mismatched script digest");
    assert!(!mismatch_out.join(".hpc-compose/jobs/778.sbatch").exists());
    assert!(
        mismatch_summary
            .receipt
            .omissions
            .iter()
            .any(|o| o.reason.contains("sha256") || o.reason.contains("digest")),
        "expected digest mismatch omission: {:?}",
        mismatch_summary.receipt.omissions
    );

    // verify_run_bundle catches tampered effective_config_sha256 even when SHA256SUMS matches.
    let verify_dir = tmpdir.path().join("bundle-verify-tamper");
    export_run_bundle(
        &[record.clone()],
        &RunBundleExportOptions {
            out_dir: verify_dir.clone(),
            include_logs: false,
            include_artifacts: true,
            include_annotations: false,
            ro_crate: false,
            tarball: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: Some(root.clone()),
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export verify_dir");
    let receipt_path = verify_dir.join(RECEIPT_FILE_NAME);
    let mut receipt_val: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&receipt_path).expect("read receipt"))
            .expect("parse receipt");
    receipt_val["jobs"][0]["effective_config_sha256"] = serde_json::json!("f".repeat(64));
    fs::write(
        &receipt_path,
        serde_json::to_string_pretty(&receipt_val).expect("ser receipt"),
    )
    .expect("write tampered receipt");
    // Recompute SHA256SUMS so checksum verification passes and semantic metadata check fires.
    let sums_path = verify_dir.join(CHECKSUMS_FILE_NAME);
    let sums_raw = fs::read_to_string(&sums_path).expect("read sums");
    let new_receipt_sha = crate::job::file_digest::sha256_file(&receipt_path).expect("receipt sha");
    let receipt_suffix = format!("  {RECEIPT_FILE_NAME}");
    let updated_sums = sums_raw
        .lines()
        .map(|line| {
            if line.ends_with(&receipt_suffix) {
                format!("{new_receipt_sha}{receipt_suffix}")
            } else {
                line.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    fs::write(&sums_path, updated_sums).expect("write sums");
    let verify_err = verify_run_bundle(&verify_dir)
        .expect_err("tampered effective_config_sha256 must fail verification");
    assert!(
        verify_err.to_string().contains("effective_config_sha256"),
        "unexpected verify err: {verify_err:#}"
    );

    // Omitted launchers are never read, even through escaping symlinks.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let outside_secret = tmpdir.path().join("outside-secret.sbatch");
        fs::write(&outside_secret, "TOPSECRET_OUTSIDE_FILE\n").expect("outside secret");
        let mut escape_rec = record;
        let link_script = root.join("escape.sbatch");
        symlink(&outside_secret, &link_script).expect("symlink");
        escape_rec.archived_script_path = Some(link_script);
        let esc_out = tmpdir.path().join("bundle-escape");
        let report = export_run_bundle(
            &[escape_rec],
            &RunBundleExportOptions {
                out_dir: esc_out.clone(),
                include_logs: false,
                include_artifacts: false,
                include_annotations: false,
                ro_crate: false,
                tarball: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: Some(root),
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("export never follows the private script");
        assert!(
            report.receipt.jobs[0]
                .submitted_script_exported_sha256
                .is_none()
        );
        assert!(!esc_out.join(".hpc-compose/jobs/778.sbatch").exists());
        assert_eq!(
            fs::read_to_string(outside_secret).unwrap(),
            "TOPSECRET_OUTSIDE_FILE\n"
        );
    }
}

#[test]
fn export_and_verify_pseudonymize_events_jsonl_seal_digest_and_exclude_annotations() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("project");
    fs::create_dir_all(&root).expect("project root");
    let record = sample_rich_job_fixture(&root, "9501");
    let job_root = root.join(".hpc-compose").join("9501");
    fs::create_dir_all(&job_root).expect("job root");
    fs::write(
        job_root.join("events.jsonl"),
        concat!(
            "{\"seq\":1,\"ts_unix\":1700000100,\"attempt\":0,\"kind\":\"job.started\",\"is_resume\":false}\n",
            "{\"seq\":2,\"ts_unix\":1700000102,\"attempt\":0,\"kind\":\"service.exited\",\"service\":\"app\",\"log_offset\":128,\"exit_code\":0,\"node\":\"hkn0421\"}\n",
            "{\"seq\":3,\"ts_unix\":1700000105,\"attempt\":0,\"kind\":\"job.finished\",\"job_status\":\"COMPLETED\",\"exit_code\":0}\n",
        ),
    )
    .expect("write events");
    fs::write(
        job_root.join("annotations.jsonl"),
        "{\"note\":\"local human triage note\"}\n",
    )
    .expect("write annotations");

    let out_dir = tmpdir.path().join("bundle-events");
    let report = export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            ro_crate: false,
            tarball: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export bundle with events");
    assert!(report.receipt.jobs[0].events_sha256.is_some());
    assert!(
        report
            .receipt
            .omissions
            .iter()
            .any(|o| o.category == "annotations" && o.job_id.as_deref() == Some("9501"))
    );
    assert!(!out_dir.join(".hpc-compose/9501/annotations.jsonl").exists());

    let exported_events =
        fs::read_to_string(out_dir.join(".hpc-compose/9501/events.jsonl")).expect("events");
    assert!(
        !exported_events.contains("hkn0421"),
        "raw hostname leaked into exported events.jsonl: {exported_events}"
    );
    assert!(
        exported_events.contains("\"node\":\"node-"),
        "{exported_events}"
    );

    let verified = verify_run_bundle(&out_dir).expect("verify bundle");
    assert!(verified.verified);

    // Tampering events.jsonl must fail verify_run_bundle.
    fs::write(
        out_dir.join(".hpc-compose/9501/events.jsonl"),
        "{\"seq\":1,\"ts_unix\":1700000100,\"attempt\":0,\"kind\":\"job.started\"}\n",
    )
    .expect("tamper events");
    let err = verify_run_bundle(&out_dir).expect_err("tampered events must fail verify");
    assert!(
        err.to_string().contains("SHA-256 mismatch") || err.to_string().contains("events.jsonl"),
        "unexpected err: {err:#}"
    );
}

#[test]
fn export_scrubs_json_escaped_log_secrets_translates_offsets_skips_torn_events_and_rejects_sha256sums_symlink()
 {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("project");
    fs::create_dir_all(&root).expect("project root");
    let record = sample_rich_job_fixture(&root, "9502");
    let job_root = root.join(".hpc-compose/9502");

    // Log has line 0 with a JSON-escaped secret containing quotes and backslashes,
    // and line 1 with clean text.
    let secret = "tok\"quote\\slash-secret-value";
    let line0 = "{\"level\":\"info\",\"msg\":\"cred=tok\\\"quote\\\\slash-secret-value\"}\n";
    let line1 = "clean second line\n";
    let raw_log = format!("{line0}{line1}");
    let line1_orig_offset = line0.len() as u64;
    let mid_redacted_offset = 10_u64;
    let eof_orig_offset = raw_log.len() as u64;
    fs::write(job_root.join("logs/app.log"), &raw_log).expect("write log");

    // Events include line-start offset, mid-redacted-line offset, EOF offset, plus a torn line.
    fs::write(
        job_root.join("events.jsonl"),
        format!(
            "{{\"seq\":1,\"ts_unix\":1700000100,\"attempt\":0,\"kind\":\"service.started\",\"service\":\"app\",\"log_offset\":{mid_redacted_offset}}}\n\
             {{torn-json-line\n\
             {{\"seq\":2,\"ts_unix\":1700000101,\"attempt\":0,\"kind\":\"service.ready\",\"service\":\"app\",\"log_offset\":{line1_orig_offset}}}\n\
             {{\"seq\":3,\"ts_unix\":1700000102,\"attempt\":0,\"kind\":\"service.exited\",\"service\":\"app\",\"log_offset\":{eof_orig_offset}}}\n"
        ),
    )
    .expect("write events");

    let out_dir = tmpdir.path().join("bundle-jsonl-scrub");
    let report = export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: true,
            include_artifacts: false,
            include_annotations: false,
            ro_crate: false,
            tarball: false,
            known_secrets: BTreeSet::from([secret.to_string()]),
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export bundle");
    assert!(
        report
            .receipt
            .omissions
            .iter()
            .any(|o| o.category == "malformed_events"),
        "expected malformed_events omission: {:?}",
        report.receipt.omissions
    );

    let scrubbed_log =
        fs::read_to_string(out_dir.join(".hpc-compose/9502/logs/app.log")).expect("log");
    assert!(!scrubbed_log.contains("quote"));
    assert!(!scrubbed_log.contains("slash-secret-value"));
    assert!(scrubbed_log.contains("cred=<redacted>"));
    let expected_line1_new_offset = scrubbed_log.find("clean second line").unwrap() as u64;
    let expected_eof_new_offset = scrubbed_log.len() as u64;

    let exported_events: Vec<JobEvent> =
        fs::read_to_string(out_dir.join(".hpc-compose/9502/events.jsonl"))
            .expect("events")
            .lines()
            .map(|l| serde_json::from_str(l).expect("event json"))
            .collect();
    assert_eq!(exported_events.len(), 3);
    // Mid-redacted-line offset omitted as None.
    assert_eq!(exported_events[0].log_offset, None);
    // Line 1 start offset translated to exact new line 1 byte offset!
    assert_eq!(
        exported_events[1].log_offset,
        Some(expected_line1_new_offset)
    );
    // EOF offset translated to exact new EOF!
    assert_eq!(exported_events[2].log_offset, Some(expected_eof_new_offset));

    assert!(verify_run_bundle(&out_dir).expect("verify").verified);

    // Symlinked SHA256SUMS must be rejected before reading.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let sums_path = out_dir.join(CHECKSUMS_FILE_NAME);
        let backup_sums = tmpdir.path().join("real-sums.txt");
        fs::rename(&sums_path, &backup_sums).expect("move sums");
        symlink(&backup_sums, &sums_path).expect("symlink sums");
        let err = verify_run_bundle(&out_dir).expect_err("symlinked SHA256SUMS must fail");
        assert!(
            err.to_string().contains("symlink"),
            "unexpected error: {err:#}"
        );
    }
}

#[cfg(unix)]
#[test]
fn export_resolves_validated_resume_attempt_symlinks() {
    use std::os::unix::fs::symlink;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("project");
    fs::create_dir_all(&root).expect("project root");
    let record = sample_rich_job_fixture(&root, "9503");
    let job_root = root.join(".hpc-compose/9503");
    let attempt_dir = job_root.join("attempts/1");
    fs::create_dir_all(&attempt_dir).expect("attempt 1");

    // Move state.json, host.json, metrics/, logs/ under attempts/1 and replace
    // top-level entries with standard resume-layout latest symlinks.
    for child in ["state.json", "host.json", "metrics", "logs"] {
        let src = job_root.join(child);
        let dst = attempt_dir.join(child);
        fs::rename(&src, &dst).expect("move into attempt 1");
        symlink(PathBuf::from("attempts/1").join(child), &src).expect("resume symlink");
    }
    fs::write(
        attempt_dir.join("events.jsonl"),
        "{\"seq\":1,\"ts_unix\":1700000100,\"attempt\":1,\"kind\":\"job.started\",\"is_resume\":true}\n",
    )
    .expect("write attempt events");
    symlink("attempts/1/events.jsonl", job_root.join("events.jsonl")).expect("events symlink");

    let out_dir = tmpdir.path().join("bundle-resumed");
    let report = export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: true,
            include_artifacts: false,
            include_annotations: false,
            ro_crate: false,
            tarball: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: Some(root),
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("resumed job bundle export should succeed");
    assert!(report.receipt.jobs[0].state_sha256.is_some());
    assert!(report.receipt.jobs[0].events_sha256.is_some());
    assert!(!report.receipt.jobs[0].included_logs.is_empty());
    assert!(
        verify_run_bundle(&out_dir)
            .expect("verify resumed")
            .verified
    );
}

#[test]
fn export_materializes_and_verifies_app_metrics_without_raw_logs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("project");
    fs::create_dir_all(&root).expect("project root");
    let mut record = sample_rich_job_fixture(&root, "9504");
    record.config_snapshot_yaml = Some(
        "name: train\nruntime:\n  backend: pyxis\n  gpu: auto\nx-slurm:\n  cache_dir: /shared/cache\n  extract:\n    - name: eval_acc\n      service: api\n      pattern: 'step=(?P<step>\\d+)\\s+acc=(?P<value>[0-9.]+)'\n      unit: '%'\n      direction: higher_is_better\nservices:\n  api:\n    image: busybox\n".to_string(),
    );
    let job_root = root.join(".hpc-compose/9504");
    fs::create_dir_all(job_root.join("logs")).expect("logs dir");
    fs::write(
        job_root.join("logs/api.log"),
        "2026-12-15T10:00:05Z INFO step=10 acc=62.5\n\
         2026-12-15T10:00:15Z INFO step=20 acc=78.0\n",
    )
    .expect("write log");
    fs::write(
        job_root.join("app_metrics.jsonl"),
        "{\"ts\":1765792805,\"metric\":\"train_loss\",\"value\":2.4,\"step\":10,\"direction\":\"lower_is_better\"}\n\
         {\"ts\":1765792815,\"metric\":\"train_loss\",\"value\":0.9,\"step\":20,\"direction\":\"lower_is_better\"}\n",
    )
    .expect("write sidecar");

    let out_dir = tmpdir.path().join("bundle-app-metrics");
    let report = export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            ro_crate: false,
            tarball: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: Some(root),
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export with app metrics");

    assert!(report.receipt.jobs[0].app_metrics_sha256.is_some());
    assert!(report.receipt.jobs[0].included_logs.is_empty());
    assert!(verify_run_bundle(&out_dir).expect("verify").verified);

    // Redacted config snapshot retains rule metadata but redacts raw regex pattern.
    let exported_record =
        super::super::record::load_submission_record_from_archive_root(&out_dir, Some("9504"))
            .expect("reload exported record");
    let snap = exported_record
        .config_snapshot_yaml
        .as_deref()
        .expect("config snapshot");
    assert!(snap.contains("eval_acc"), "{snap}");
    assert!(snap.contains("<redacted>"), "{snap}");
    assert!(!snap.contains("(?P<step>"), "{snap}");

    // Offline replay loads BOTH sidecar train_loss and log-extracted eval_acc even without logs!
    let replayed = super::super::app_metrics::load_app_metrics_for_record(
        &exported_record,
        1_765_792_800,
        30.0,
        None,
        Some(&out_dir),
    );
    let names: Vec<&str> = replayed.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, vec!["eval_acc", "train_loss"]);
    assert_eq!(replayed[0].last, 78.0);
    assert_eq!(replayed[1].last, 0.9);

    // Tampering app_metrics.jsonl must fail bundle verification.
    fs::write(out_dir.join(".hpc-compose/9504/app_metrics.jsonl"), "{}\n").expect("tamper");
    assert!(verify_run_bundle(&out_dir).is_err());
}

#[test]
fn export_emits_valid_ro_crate_and_slsa_v1_provenance_statement_with_prepare_chain() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("project");
    fs::create_dir_all(&root).expect("project root");
    let mut record = sample_rich_job_fixture(&root, "9601");
    record.script_sha256 = Some("a".repeat(64));
    record.provenance = Some(super::super::provenance::JobProvenance {
        tool_version: "0.4.0".into(),
        git: Some(super::super::provenance::GitProvenance {
            sha: "deadbeef1234567890".into(),
            dirty: false,
            branch: Some("private-branch".into()),
        }),
        image_refs: BTreeMap::from([(
            "api".into(),
            "docker://ghcr.io/org/api@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
        )]),
        image_digests: BTreeMap::from([(
            "api".into(),
            super::super::provenance::ResolvedImageDigest {
                artifact_sha256: Some("b".repeat(64)),
                registry_digest: Some(format!("sha256:{}", "0".repeat(64))),
                base_artifact_sha256: Some("c".repeat(64)),
                prepare_recipe_sha256: Some("d".repeat(64)),
                base_verification: None,
                runtime_verification: None,
            },
        )]),
        staged_inputs: BTreeMap::new(),
        source_content_hash: Some("e".repeat(64)),
service_wraps: std::collections::BTreeMap::new(),
    });

    let out_dir = tmpdir.path().join("bundle-prov");
    let report = export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            ro_crate: true,
            tarball: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: Some(root),
            report_generator: Some(|_, _| Ok(b"<!doctype html><html></html>".to_vec())),
            badge_generator: None,
        },
    )
    .expect("export bundle with ro-crate + provenance");

    assert!(report.receipt.provenance_statement_included);
    assert!(report.receipt.report_html_sha256.is_some());
    let job_entry = &report.receipt.jobs[0];
    assert_eq!(
        job_entry.source_git_sha.as_deref(),
        Some("deadbeef1234567890")
    );
    assert_eq!(job_entry.source_git_dirty, Some(false));
    assert_eq!(
        job_entry
            .service_images
            .get("api")
            .and_then(|d| d.base_artifact_sha256.as_deref()),
        Some("c".repeat(64).as_str())
    );
    assert_eq!(
        job_entry
            .service_images
            .get("api")
            .and_then(|d| d.prepare_recipe_sha256.as_deref()),
        Some("d".repeat(64).as_str())
    );

    // 1. Validate in-toto Statement v1 / SLSA Provenance v1.
    let stmt: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(out_dir.join(PROVENANCE_STATEMENT_FILE_NAME)).expect("read stmt"),
    )
    .expect("parse stmt");
    assert_eq!(stmt["_type"], IN_TOTO_STATEMENT_V1_TYPE);
    assert_eq!(stmt["predicateType"], SLSA_PROVENANCE_V1_PREDICATE_TYPE);
    assert_eq!(
        stmt["predicate"]["buildDefinition"]["buildType"],
        HPC_COMPOSE_SLURM_RUN_BUILD_TYPE
    );
    let deps = stmt["predicate"]["buildDefinition"]["resolvedDependencies"]
        .as_array()
        .expect("resolvedDependencies");
    assert!(
        deps.iter().any(
            |d| d["annotations"]["base_artifact_sha256"] == "c".repeat(64)
                && d["annotations"]["prepare_recipe_sha256"] == "d".repeat(64)
        ),
        "container prepare derivation must appear in SLSA resolvedDependencies: {deps:?}"
    );
    // Private git branch must never leak into the statement.
    assert!(!stmt.to_string().contains("private-branch"));

    // 2. Validate Workflow Run RO-Crate 0.5 conformance fields.
    let crate_json: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(out_dir.join(RO_CRATE_FILE_NAME)).expect("read ro-crate"),
    )
    .expect("parse ro-crate");
    let contexts = crate_json["@context"].as_array().expect("@context array");
    assert!(contexts.contains(&serde_json::json!("https://w3id.org/ro/crate/1.1/context")));
    assert!(contexts.contains(&serde_json::json!(
        "https://w3id.org/ro/terms/workflow-run/context"
    )));
    let graph = crate_json["@graph"].as_array().expect("@graph array");
    let root_ds = graph
        .iter()
        .find(|n| n["@id"] == "./")
        .expect("root dataset");
    assert!(
        root_ds["description"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );
    assert!(
        root_ds["datePublished"]
            .as_str()
            .is_some_and(|s| s.ends_with('Z'))
    );
    assert_eq!(root_ds["license"]["@id"], "#license-unspecified");
    assert!(
        graph
            .iter()
            .any(|n| n["@id"] == "https://w3id.org/ro/wfrun/process/0.5"
                && n["@type"] == "CreativeWork"
                && n["version"] == "0.5"),
        "Process Run Crate 0.5 profile node must exist in @graph"
    );
    assert!(
        graph
            .iter()
            .any(|n| n["@id"] == "#verify-bundle" && n["@type"] == "CheckAction"),
        "CheckAction #verify-bundle must exist in @graph"
    );
    assert!(
        graph.iter().any(|n| n["@id"] == "#container-9601-api"
            && n["@type"] == "ContainerImage"
            && n["sha256"] == "b".repeat(64)),
        "ContainerImage node must carry artifact sha256"
    );
    let action = graph
        .iter()
        .find(|n| n["@id"] == "#job-9601")
        .expect("CreateAction");
    assert!(
        action["startTime"]
            .as_str()
            .is_some_and(|s| s.ends_with('Z'))
    );
    assert_eq!(
        action["actionStatus"],
        "http://schema.org/CompletedActionStatus"
    );
    let results = action["result"].as_array().expect("result array");
    assert!(results.contains(&serde_json::json!({ "@id": REPORT_FILE_NAME })));
    assert!(
        graph
            .iter()
            .any(|n| n["@id"] == PROVENANCE_STATEMENT_FILE_NAME
                && n["@type"] == "File"
                && n["encodingFormat"] == "application/json"),
        "provenance-statement.json must be indexed in RO-Crate @graph"
    );
}

#[test]
fn verify_run_bundle_rejects_artifact_payload_mismatch_against_manifest_even_if_sha256sums_rewritten()
 {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("project");
    fs::create_dir_all(&root).expect("project root");
    let record = sample_rich_job_fixture(&root, "9602");
    let art_dir = root.join(".hpc-compose/9602/artifacts");
    let payload_dir = art_dir.join("payload");
    fs::create_dir_all(&payload_dir).expect("payload dir");
    let payload_file = payload_dir.join("model.bin");
    fs::write(&payload_file, b"original-weights").expect("write payload");
    let good_sha = sha256_file(&payload_file).expect("sha");
    let manifest = ArtifactManifest {
        schema_version: 4,
        job_id: "9602".into(),
        collect_policy: "always".into(),
        collected_at: "2026-12-15T10:00:00Z".into(),
        job_outcome: "completed".into(),
        attempt: None,
        is_resume: None,
        resume_dir: None,
        declared_source_patterns: vec!["/hpc-compose/job/model.bin".into()],
        matched_source_paths: vec!["/hpc-compose/job/model.bin".into()],
        copied_relative_paths: vec!["model.bin".into()],
        warnings: Vec::new(),
        bundles: BTreeMap::new(),
        file_digests: BTreeMap::from([("model.bin".into(), Some(good_sha))]),
    };
    write_pretty_json(&art_dir.join("manifest.json"), &manifest).expect("write manifest");

    let out_dir = tmpdir.path().join("bundle-art-check");
    export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: false,
            include_artifacts: true,
            include_annotations: false,
            ro_crate: false,
            tarball: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: Some(root),
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export with artifacts");
    assert!(
        verify_run_bundle(&out_dir)
            .expect("initial verify")
            .verified
    );

    // Tamper payload AND regenerate SHA256SUMS, leaving teardown manifest.json intact.
    let exported_payload = out_dir.join(".hpc-compose/9602/artifacts/payload/model.bin");
    fs::write(&exported_payload, b"tampered-weights").expect("tamper payload");
    let tampered_digests = hash_bundle_files(&out_dir).expect("rehash");
    write_sha256sums(&out_dir.join(CHECKSUMS_FILE_NAME), &tampered_digests)
        .expect("rewrite SHA256SUMS");

    let err = verify_run_bundle(&out_dir)
        .expect_err("payload mismatch against artifact manifest.json must fail verification");
    assert!(
        err.to_string().contains("artifact payload digest mismatch"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn export_bundle_preserves_declared_idle_gpu_seconds_when_readiness_url_is_redacted() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("project");
    fs::create_dir_all(&root).expect("project root");
    let mut record = sample_rich_job_fixture(&root, "9603");
    record.config_snapshot_yaml = Some(
        r#"name: vllm-idle-parity
runtime:
  backend: pyxis
  gpu: auto
x-slurm:
  nodes: 1
  gpus: 1
  cache_dir: /shared/cache
  metrics:
    enabled: true
    interval_seconds: 5
    collectors: [gpu]
  phases:
    - name: model_load
      enter: { type: service, service: app, on: started }
      exit: { type: service, service: app, on: healthy }
      expect_idle: [gpu]
services:
  app:
    image: vllm/vllm-openai:v0.8.5
    x-slurm:
      gpus: 1
      failure_policy: { mode: fail_job }
    readiness:
      type: http
      url: http://127.0.0.1:8000/health
      status_code: 200
      timeout_seconds: 600
"#
        .to_string(),
    );
    let job_root = root.join(".hpc-compose/9603");
    record.submitted_at = 1_797_348_484;
    fs::write(
        job_root.join("state.json"),
        r#"{"schema_version":3,"job_id":"9603","job_status":"COMPLETED","job_exit_code":0,"attempt":1,"is_resume":false,"job_started_at":1797348484,"job_finished_at":1797348509,"updated_at":1797348509,"services":[{"service_name":"app","completed_successfully":true,"nodelist":"hkn0101.cluster.local","started_at":1797348484,"ready_at":1797348499,"finished_at":1797348509,"last_exit_code":0}]}"#,
    )
    .expect("state");
    fs::write(
        job_root.join("events.jsonl"),
        concat!(
            "{\"seq\":1,\"ts_unix\":1797348484,\"kind\":\"job.started\"}\n",
            "{\"seq\":2,\"ts_unix\":1797348484,\"kind\":\"phase.entered\",\"phase\":\"model_load\",\"track\":\"main\"}\n",
            "{\"seq\":3,\"ts_unix\":1797348499,\"kind\":\"phase.exited\",\"phase\":\"model_load\",\"track\":\"main\"}\n",
            "{\"seq\":4,\"ts_unix\":1797348509,\"kind\":\"job.finished\"}\n",
        ),
    )
    .expect("events");
    let metrics_dir = job_root.join("metrics");
    fs::write(
        metrics_dir.join("meta.json"),
        r#"{"schema_version":1,"job_id":"9603","interval_seconds":5,"started_at":1797348484,"stopped_at":1797348509,"collectors":[{"name":"gpu","status":"ok","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false,"degraded_ticks":0}]}"#,
    )
    .expect("meta");
    fs::write(
        metrics_dir.join("coverage.jsonl"),
        concat!(
            "{\"ts\":1797348484,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
            "{\"ts\":1797348489,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
            "{\"ts\":1797348494,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
            "{\"ts\":1797348499,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
            "{\"ts\":1797348504,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
        ),
    )
    .expect("coverage");
    fs::write(
        metrics_dir.join("gpu.jsonl"),
        concat!(
            "{\"collector\":\"nvidia-smi\",\"device_kind\":\"physical\",\"index\":\"0\",\"name\":\"NVIDIA RTX 4090\",\"node\":\"hkn0101.cluster.local\",\"uuid\":\"GPU-1111-2222-3333\",\"vendor\":\"nvidia\",\"sampled_at\":\"2026-12-15T15:28:04Z\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"0\",\"memory_used_mib\":\"4000\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"50.00\",\"power_limit_w\":\"450.00\"}\n",
            "{\"collector\":\"nvidia-smi\",\"device_kind\":\"physical\",\"index\":\"0\",\"name\":\"NVIDIA RTX 4090\",\"node\":\"hkn0101.cluster.local\",\"uuid\":\"GPU-1111-2222-3333\",\"vendor\":\"nvidia\",\"sampled_at\":\"2026-12-15T15:28:09Z\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"0\",\"memory_used_mib\":\"4000\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"50.00\",\"power_limit_w\":\"450.00\"}\n",
            "{\"collector\":\"nvidia-smi\",\"device_kind\":\"physical\",\"index\":\"0\",\"name\":\"NVIDIA RTX 4090\",\"node\":\"hkn0101.cluster.local\",\"uuid\":\"GPU-1111-2222-3333\",\"vendor\":\"nvidia\",\"sampled_at\":\"2026-12-15T15:28:14Z\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"0\",\"memory_used_mib\":\"4000\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"50.00\",\"power_limit_w\":\"450.00\"}\n",
            "{\"collector\":\"nvidia-smi\",\"device_kind\":\"physical\",\"index\":\"0\",\"name\":\"NVIDIA RTX 4090\",\"node\":\"hkn0101.cluster.local\",\"uuid\":\"GPU-1111-2222-3333\",\"vendor\":\"nvidia\",\"sampled_at\":\"2026-12-15T15:28:19Z\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"0\",\"memory_used_mib\":\"4000\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"50.00\",\"power_limit_w\":\"450.00\"}\n",
            "{\"collector\":\"nvidia-smi\",\"device_kind\":\"physical\",\"index\":\"0\",\"name\":\"NVIDIA RTX 4090\",\"node\":\"hkn0101.cluster.local\",\"uuid\":\"GPU-1111-2222-3333\",\"vendor\":\"nvidia\",\"sampled_at\":\"2026-12-15T15:28:24Z\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"0\",\"memory_used_mib\":\"4000\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"50.00\",\"power_limit_w\":\"450.00\"}\n",
        ),
    )
    .expect("gpu");
    let stats_opts = crate::job::StatsOptions {
        summary: true,
        by_phase: true,
        ..Default::default()
    };
    let live_stats = crate::job::build_stats_snapshot_from_record_bounded(
        record.clone(),
        &stats_opts,
        true,
        None,
    )
    .expect("live stats");
    let live_phases = live_stats.phases.as_ref().expect("live phases");
    assert_eq!(
        live_phases.conservation.declared_idle_gpu_seconds_total,
        Some(15.0)
    );
    assert_eq!(
        live_phases.conservation.undeclared_idle_gpu_seconds_total,
        Some(5.0)
    );

    let out_dir = tmpdir.path().join("bundle-idle-parity");
    export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            ro_crate: false,
            tarball: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: Some(root),
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export bundle");
    let archived_record =
        crate::job::load_submission_record_from_archive_root(&out_dir, Some("9603"))
            .expect("load archived record");
    let archived_stats = crate::job::build_stats_snapshot_from_record_bounded(
        archived_record,
        &stats_opts,
        true,
        Some(&out_dir),
    )
    .expect("archived stats");
    let archived_phases = archived_stats.phases.as_ref().expect("archived phases");
    assert_eq!(
        archived_phases.conservation.declared_idle_gpu_seconds_total,
        live_phases.conservation.declared_idle_gpu_seconds_total
    );
    assert_eq!(
        archived_phases
            .conservation
            .undeclared_idle_gpu_seconds_total,
        live_phases.conservation.undeclared_idle_gpu_seconds_total
    );
    let archived_model_load = archived_phases
        .phases
        .iter()
        .find(|r| r.name == "model_load")
        .expect("archived model_load phase");
    assert_eq!(
        archived_model_load.expect_idle,
        vec![crate::spec::PhaseIdleResource::Gpu]
    );
    assert_eq!(archived_model_load.declared_idle_gpu_seconds, Some(15.0));
    assert_eq!(archived_model_load.undeclared_idle_gpu_seconds, Some(0.0));
}

#[test]
fn verify_run_bundle_rejects_stripped_provenance_subjects_and_records_failed_ro_crate_status() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("project");
    fs::create_dir_all(&root).expect("project root");
    let record = sample_rich_job_fixture(&root, "9604");
    let job_root = root.join(".hpc-compose/9604");
    fs::write(
        job_root.join("state.json"),
        r#"{"schema_version":3,"job_id":"9604","job_status":"FAILED","job_exit_code":1,"attempt":1,"is_resume":false,"job_started_at":1797348484,"job_finished_at":1797348510,"updated_at":1797348510,"services":[]}"#,
    )
    .expect("write failed state");
    // Artifact manifest with stale file_digests but NO payload/ directory must
    // reconcile cleanly during export instead of failing self-verification.
    let art_dir = job_root.join("artifacts");
    fs::create_dir_all(&art_dir).expect("art dir");
    let manifest = ArtifactManifest {
        schema_version: 4,
        job_id: "9604".into(),
        collect_policy: "always".into(),
        collected_at: "2026-12-15T10:00:00Z".into(),
        job_outcome: "failed".into(),
        attempt: None,
        is_resume: None,
        resume_dir: None,
        declared_source_patterns: vec!["out.bin".into()],
        matched_source_paths: vec!["out.bin".into()],
        copied_relative_paths: vec!["out.bin".into()],
        warnings: Vec::new(),
        bundles: BTreeMap::new(),
        file_digests: BTreeMap::from([("out.bin".into(), Some("a".repeat(64)))]),
    };
    write_pretty_json(&art_dir.join("manifest.json"), &manifest).expect("write manifest");

    let out_dir = tmpdir.path().join("bundle-failed-check");
    export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: false,
            include_artifacts: true,
            include_annotations: false,
            ro_crate: true,
            tarball: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: Some(root),
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export failed job with missing payload dir");

    let crate_json: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(out_dir.join(RO_CRATE_FILE_NAME)).expect("read ro-crate"),
    )
    .expect("parse ro-crate");
    let action = crate_json["@graph"]
        .as_array()
        .expect("@graph")
        .iter()
        .find(|n| n["@id"] == "#job-9604")
        .expect("CreateAction");
    assert_eq!(
        action["actionStatus"],
        "http://schema.org/FailedActionStatus"
    );
    assert!(
        action["endTime"].as_str().is_some_and(|s| s.ends_with('Z')),
        "CreateAction should include endTime when job_finished_at is recorded"
    );

    // Stripping subjects from provenance-statement.json and rewriting SHA256SUMS must fail verify.
    let stmt_path = out_dir.join(PROVENANCE_STATEMENT_FILE_NAME);
    let mut stmt: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&stmt_path).expect("read stmt"))
            .expect("parse stmt");
    stmt["subject"] = serde_json::json!([]);
    write_pretty_json(&stmt_path, &stmt).expect("write empty subjects");
    let rehashed = hash_bundle_files(&out_dir).expect("rehash");
    write_sha256sums(&out_dir.join(CHECKSUMS_FILE_NAME), &rehashed).expect("rewrite sums");
    let err = verify_run_bundle(&out_dir).expect_err("empty subjects must fail verify");
    assert!(
        err.to_string().contains("subject array must not be empty"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn redact_config_snapshot_yaml_scrubs_wrap_host_paths_and_flags() {
    let raw = r#"
name: profiled
runtime:
  backend: pyxis
  gpu: auto
slurm:
  time: "00:10:00"
  cache_dir: /shared/alice/cache
services:
  train:
    image: python:3.11-slim
    wrap:
      - /opt/nvidia/nsight/bin/nsys
      - profile
      - --output=/home/alice/secret_run/out
"#;
    let mut redactor = PublishRedactor::default();
    let redacted =
        redact_config_snapshot_yaml(raw, &mut redactor, &BTreeSet::new()).expect("redacted");
    assert!(
        redacted.contains("<redacted-wrap:nsys>"),
        "expected redacted wrap placeholder:\n{redacted}"
    );
    assert!(
        !redacted.contains("/opt/nvidia") && !redacted.contains("secret_run"),
        "raw wrap host path or flags leaked:\n{redacted}"
    );
}

#[test]
fn ana04_feat25_redacted_fingerprints_detect_input_changes_without_leaking_values() {
    let mut redactor_a = PublishRedactor::new();
    let mut redactor_b = PublishRedactor::new();
    let mut redactor_c = PublishRedactor::new();
    let scope = b"shared-multi-job-bundle-scope";
    let raw_a = r#"name: bench
services:
  client:
    image: python:3.11-slim
    command: ["python", "eval.py", "--limit=80"]
    volumes: ["/data/private:/data:ro"]
    environment:
      LM_EVAL_LIMIT: "80"
      HF_TOKEN: "hf_canary_secret_123456"
    readiness:
      type: http
      url: http://secret-host.internal:8000/health
"#;
    let raw_b = raw_a
        .replace("--limit=80", "--limit=25")
        .replace("\"80\"", "\"25\"");
    let raw_c = raw_a.replace("hf_canary_secret_123456", "hf_different_secret_999999");

    let known = BTreeSet::from([
        "hf_canary_secret_123456".to_string(),
        "hf_different_secret_999999".to_string(),
    ]);
    let red_a = redact_config_snapshot_yaml_with_scope(raw_a, &mut redactor_a, &known, scope)
        .expect("redacted a");
    let red_b = redact_config_snapshot_yaml_with_scope(&raw_b, &mut redactor_b, &known, scope)
        .expect("redacted b");
    let red_c = redact_config_snapshot_yaml_with_scope(&raw_c, &mut redactor_c, &known, scope)
        .expect("redacted c");

    // Zero raw values or canaries leaked.
    for (label, text) in [("a", &red_a), ("b", &red_b), ("c", &red_c)] {
        for forbidden in [
            "LM_EVAL_LIMIT",
            "eval.py",
            "secret-host",
            "/data/private",
            "hf_canary",
            "hf_different",
        ] {
            assert!(
                !text.contains(forbidden),
                "snapshot {label} leaked '{forbidden}':\n{text}"
            );
        }
    }

    let doc_a: serde_norway::Value = serde_norway::from_str(&red_a).unwrap();
    let doc_b: serde_norway::Value = serde_norway::from_str(&red_b).unwrap();
    let doc_c: serde_norway::Value = serde_norway::from_str(&red_c).unwrap();
    // Stripped structural keys stay absent for backward compatibility.
    assert!(doc_a["services"]["client"].get("command").is_none());
    assert!(doc_a["services"]["client"].get("environment").is_none());
    assert!(doc_a["services"]["client"].get("volumes").is_none());
    assert!(
        doc_a["services"]["client"]["readiness"]
            .get("url")
            .is_none()
    );

    // Keyed fingerprints reflect changed vs unchanged fields.
    let fp_a = &doc_a["redacted_fingerprints"];
    let fp_b = &doc_b["redacted_fingerprints"];
    let fp_c = &doc_c["redacted_fingerprints"];
    assert!(is_redacted_fingerprint_token(
        fp_a["services.client.environment"].as_str().unwrap()
    ));
    assert_ne!(
        fp_a["services.client.environment"], fp_b["services.client.environment"],
        "changed LM_EVAL_LIMIT must produce distinct environment fingerprints"
    );
    assert_ne!(
        fp_a["services.client.command"], fp_b["services.client.command"],
        "changed command must produce distinct command fingerprints"
    );
    assert_eq!(
        fp_a["services.client.volumes"], fp_b["services.client.volumes"],
        "unchanged volumes must keep identical fingerprint"
    );
    assert_eq!(
        fp_a["services.client.readiness.url"], fp_b["services.client.readiness.url"],
        "unchanged readiness.url must keep identical fingerprint"
    );
    // Secret-only change (already scrubbed to `<redacted>`) must NOT leak via fingerprint.
    assert_eq!(
        fp_a["services.client.environment"], fp_c["services.client.environment"],
        "secret-named value already scrubbed before fingerprinting must not alter fingerprint"
    );
}

#[test]
fn multi_run_export_points_latest_json_at_newest_submitted_at_and_highest_job_id() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();

    let make_record = |job_id: &str, submitted_at: u64| {
        let mut rec = sample_rich_job_fixture(root, job_id);
        rec.submitted_at = submitted_at;
        rec
    };

    // Export in ascending order (oldest first, newest in the middle/end) AND
    // include a timestamp tie between job "9" and job "100" so numeric job-id
    // tie-breaking picks "100" over "9" (not lexicographical "9" > "100").
    let older = make_record("148", 1_700_000_100);
    let tied_lower = make_record("9", 1_700_000_500);
    let tied_higher = make_record("100", 1_700_000_500);
    let middle = make_record("200", 1_700_000_300);

    let ordered = vec![older, tied_lower, middle, tied_higher];
    let selected = select_latest_record(&ordered).expect("selected");
    assert_eq!(selected.job_id, "100");
    assert_eq!(compare_job_id_order("9", "100"), std::cmp::Ordering::Less);

    let out_dir = root.join("multi-run-bundle");
    let report = export_run_bundle(
        &ordered,
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            tarball: false,
            ro_crate: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export multi-run bundle");

    assert_eq!(report.receipt.primary_job_id, "100");
    let latest_raw = fs::read_to_string(
        out_dir
            .join(tracked_paths::METADATA_DIR_NAME)
            .join(tracked_paths::LATEST_RECORD_FILE_NAME),
    )
    .expect("read exported latest.json");
    let latest: SubmissionRecord = serde_json::from_str(&latest_raw).expect("parse latest.json");
    assert_eq!(latest.job_id, "100");
    assert_eq!(latest.submitted_at, 1_700_000_500);

    let verified = verify_run_bundle(&out_dir).expect("verify multi-run bundle");
    assert!(verified.verified);
    assert_eq!(verified.receipt.primary_job_id, "100");
}

#[test]
fn json_log_scrubbing_redacts_sensitive_keys_scalar_lists_and_object_keys() {
    let mut redactor = PublishRedactor::new();
    let known = BTreeSet::from(["raw-secret-key".to_string()]);
    let raw_log = concat!(
        "{\"api_key\":\"short\",\"password\":12345,\"tokens\":[\"t1\",\"t2\"],\"headers\":{\"Authorization\":\"custom-val\"}}\n",
        "{\"/home/alice/private\":\"ok\",\"raw-secret-key\":\"val\"}\n",
    );
    let (scrubbed, _) = super::allowlist::scrub_log_bytes_with_offset_map(
        raw_log.as_bytes(),
        &mut redactor,
        &known,
    );
    let text = String::from_utf8(scrubbed).expect("utf8");
    for forbidden in [
        "short",
        "12345",
        "t1",
        "t2",
        "custom-val",
        "/home/alice",
        "raw-secret-key",
    ] {
        assert!(
            !text.contains(forbidden),
            "scrubbed JSON log leaked '{forbidden}':\n{text}"
        );
    }
    let line0: serde_json::Value =
        serde_json::from_str(text.lines().next().unwrap()).expect("line0 json");
    assert_eq!(line0["api_key"], "<redacted>");
    assert_eq!(line0["password"], "<redacted>");
    assert_eq!(
        line0["tokens"],
        serde_json::json!(["<redacted>", "<redacted>"])
    );
    assert_eq!(line0["headers"]["Authorization"], "<redacted>");
}

#[test]
fn redacted_fingerprints_scrub_usernames_paths_hostnames_and_inline_credentials_before_hashing() {
    let scope = b"shared-scope-key";
    let raw_a = r#"name: bench
services:
  client:
    image: python:3.11-slim
    command: ["python", "eval.py", "--limit=80", "--api-key", "secret-val-alpha", "hf_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]
    volumes: ["/home/alice/project/data:/data:ro"]
    working_dir: /home/alice/project
    readiness:
      type: http
      url: http://user1:pass1@host-a.internal:8000/health?token=aaa
"#;
    let raw_b = r#"name: bench
services:
  client:
    image: python:3.11-slim
    command: ["python", "eval.py", "--limit=80", "--api-key", "secret-val-beta", "hf_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"]
    volumes: ["/home/bob/project/data:/data:ro"]
    working_dir: /home/bob/project
    readiness:
      type: http
      url: http://user2:pass2@host-b.internal:8000/health?token=bbb
"#;
    let mut red_a = PublishRedactor::new();
    let mut red_b = PublishRedactor::new();
    let known = BTreeSet::new();
    let doc_a: serde_norway::Value = serde_norway::from_str(
        &redact_config_snapshot_yaml_with_scope(raw_a, &mut red_a, &known, scope).expect("a"),
    )
    .expect("parse a");
    let doc_b: serde_norway::Value = serde_norway::from_str(
        &redact_config_snapshot_yaml_with_scope(raw_b, &mut red_b, &known, scope).expect("b"),
    )
    .expect("parse b");
    let fp_a = &doc_a["redacted_fingerprints"];
    let fp_b = &doc_b["redacted_fingerprints"];
    assert_eq!(
        fp_a["services.client.command"], fp_b["services.client.command"],
        "inline credentials and sensitive CLI flag values must not enter fingerprint preimage"
    );
    assert_eq!(
        fp_a["services.client.volumes"], fp_b["services.client.volumes"],
        "raw usernames/host paths must not enter fingerprint preimage"
    );
    assert_eq!(
        fp_a["services.client.working_dir"], fp_b["services.client.working_dir"],
        "raw home paths must not enter fingerprint preimage"
    );
    assert_eq!(
        fp_a["services.client.readiness.url"], fp_b["services.client.readiness.url"],
        "raw URL credentials, hostnames, and query tokens must not enter fingerprint preimage"
    );
}

#[test]
fn verify_tarball_rejects_decompression_bombs_by_bytes_and_entry_count() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = sample_rich_job_fixture(tmp.path(), "9810");
    let out_dir = tmp.path().join("bundle-bomb-test");
    let report = export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir,
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            tarball: true,
            ro_crate: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export tarball");
    let tarball = report.tarball_path.expect("tarball");

    let size_err = super::verify::verify_run_bundle_tarball_with_limits(&tarball, None, 50_000, 64)
        .expect_err("must reject tarball exceeding max decompressed bytes");
    assert!(
        size_err
            .to_string()
            .contains("maximum allowed decompressed size"),
        "unexpected error: {size_err:#}"
    );

    let count_err =
        super::verify::verify_run_bundle_tarball_with_limits(&tarball, None, 2, 10 * 1024 * 1024)
            .expect_err("must reject tarball exceeding max entry count");
    assert!(
        count_err
            .to_string()
            .contains("maximum allowed entry count"),
        "unexpected error: {count_err:#}"
    );
}

#[test]
fn verify_rejects_unbound_host_state_script_and_extra_metrics_in_sha256sums() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = sample_rich_job_fixture(tmp.path(), "9811");
    let base_out = tmp.path().join("bound-base");
    export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: base_out.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            tarball: false,
            ro_crate: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export base");

    let reseal_checksums = |dir: &Path| {
        let digests = super::allowlist::hash_bundle_files(dir).expect("hash");
        super::allowlist::write_sha256sums(
            &dir.join(super::allowlist::CHECKSUMS_FILE_NAME),
            &digests,
        )
        .expect("write sums");
    };

    // Case 1: extra metrics file present in SHA256SUMS without metrics_file_sha256 binding.
    let copy_extra = tmp.path().join("extra-metrics");
    copy_dir_all(&base_out, &copy_extra);
    fs::write(
        copy_extra.join(".hpc-compose/9811/metrics/rogue.jsonl"),
        "{\"rogue\":true}\n",
    )
    .expect("rogue metric");
    reseal_checksums(&copy_extra);
    let err = verify_run_bundle(&copy_extra).expect_err("extra metrics file must fail verify");
    assert!(
        err.to_string()
            .contains("without a metrics_file_sha256 binding"),
        "unexpected err: {err:#}"
    );

    // Case 2: host.json present in SHA256SUMS while receipt drops host_facts_sha256.
    let copy_host = tmp.path().join("unbound-host");
    copy_dir_all(&base_out, &copy_host);
    let receipt_path = copy_host.join(super::allowlist::RECEIPT_FILE_NAME);
    let mut receipt: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&receipt_path).unwrap()).unwrap();
    receipt["jobs"][0]
        .as_object_mut()
        .unwrap()
        .remove("host_facts_sha256");
    fs::write(
        &receipt_path,
        serde_json::to_string_pretty(&receipt).unwrap(),
    )
    .unwrap();
    reseal_checksums(&copy_host);
    let err = verify_run_bundle(&copy_host).expect_err("unbound host.json must fail verify");
    assert!(
        err.to_string()
            .contains("without a host_facts_sha256 binding"),
        "unexpected err: {err:#}"
    );

    // Case 3: state.json present in SHA256SUMS while receipt drops state_sha256.
    let copy_state = tmp.path().join("unbound-state");
    copy_dir_all(&base_out, &copy_state);
    let receipt_path = copy_state.join(super::allowlist::RECEIPT_FILE_NAME);
    let mut receipt: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&receipt_path).unwrap()).unwrap();
    receipt["jobs"][0]
        .as_object_mut()
        .unwrap()
        .remove("state_sha256");
    fs::write(
        &receipt_path,
        serde_json::to_string_pretty(&receipt).unwrap(),
    )
    .unwrap();
    reseal_checksums(&copy_state);
    let err = verify_run_bundle(&copy_state).expect_err("unbound state.json must fail verify");
    assert!(
        err.to_string().contains("without a state_sha256 binding"),
        "unexpected err: {err:#}"
    );

    // Case 4: rendered script .sbatch present in SHA256SUMS while receipt drops submitted_script_exported_sha256.
    let copy_script = tmp.path().join("unbound-script");
    copy_dir_all(&base_out, &copy_script);
    fs::write(
        copy_script.join(".hpc-compose/jobs/9811.sbatch"),
        "#!/bin/bash\necho rogue\n",
    )
    .expect("rogue script");
    reseal_checksums(&copy_script);
    let err = verify_run_bundle(&copy_script).expect_err("unbound .sbatch must fail verify");
    assert!(
        err.to_string()
            .contains("without a submitted_script_exported_sha256 binding"),
        "unexpected err: {err:#}"
    );
}

#[cfg(unix)]
#[test]
fn late_tarball_signing_error_leaves_no_partial_out_dir_blocking_retry() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = sample_rich_job_fixture(tmp.path(), "9812");
    // Generate a genuine SSHSIG PEM for the first call (`BundleV1`) and pass a
    // `.pub` handle so `sign_file` invokes our fake `ssh-keygen` on both calls.
    let keypair = ssh_key::private::Ed25519Keypair::from_seed(&[7u8; 32]);
    let priv_key = ssh_key::PrivateKey::new(keypair.into(), "test@host").expect("priv key");
    let pub_path = tmp.path().join("id_ed25519.pub");
    fs::write(
        &pub_path,
        format!(
            "{}\n",
            priv_key.public_key().to_openssh().expect("openssh pub")
        ),
    )
    .expect("pub");
    let valid_pem = ssh_key::SshSig::sign(
        &priv_key,
        crate::trust::SignatureNamespace::BundleV1.as_str(),
        ssh_key::HashAlg::Sha512,
        b"staged-checksums",
    )
    .expect("sign")
    .to_pem(ssh_key::LineEnding::LF)
    .expect("pem");
    let valid_sig_path = tmp.path().join("valid.sig");
    fs::write(&valid_sig_path, &valid_pem).expect("write valid sig");

    // Fake ssh-keygen that succeeds on the first call (BundleV1) and fails on
    // the second call (TarballV1) to simulate a late signing failure.
    let counter_file = tmp.path().join("calls");
    let fake_keygen = tmp.path().join("fake-ssh-keygen");
    fs::write(
        &fake_keygen,
        format!(
            r#"#!/bin/bash
set -euo pipefail
n=0
if [[ -f '{}' ]]; then n=$(cat '{}'); fi
n=$((n + 1))
echo "$n" > '{}'
if [[ "$n" -eq 2 ]]; then
  echo "simulated tarball signing failure" >&2
  exit 1
fi
target=""
for arg in "$@"; do target="$arg"; done
cp '{}' "${{target}}.sig"
"#,
            counter_file.display(),
            counter_file.display(),
            counter_file.display(),
            valid_sig_path.display()
        ),
    )
    .expect("write fake keygen");
    fs::set_permissions(&fake_keygen, fs::Permissions::from_mode(0o755)).expect("chmod");

    let out_dir = tmp.path().join("signed-bundle");
    let opts = RunBundleExportOptions {
        out_dir: out_dir.clone(),
        include_logs: false,
        include_artifacts: false,
        include_annotations: false,
        tarball: true,
        ro_crate: false,
        known_secrets: BTreeSet::new(),
        archive_boundary: None,
        report_generator: None,
        badge_generator: None,
    };
    let key_source = crate::signing::SigningKeySource::KeyPath(pub_path);
    let err = super::export_run_bundle_with_signing(
        std::slice::from_ref(&record),
        &opts,
        Some((&key_source, fake_keygen.to_str().expect("keygen path"))),
    )
    .expect_err("second ssh-keygen failure must fail export");
    assert!(
        format!("{err:#}").contains("simulated tarball signing failure")
            || format!("{err:#}").contains("ssh-keygen"),
        "unexpected err: {err:#}"
    );
    assert!(
        !out_dir.exists(),
        "late signing failure must not leave out_dir behind"
    );
    assert!(
        !tmp.path().join("signed-bundle.tar.gz").exists(),
        "late signing failure must not leave tarball behind"
    );
    assert!(
        !tmp.path().join("signed-bundle.tar.gz.sha256").exists(),
        "late signing failure must not leave .sha256 behind"
    );

    // Retry with the same `out_dir` succeeds without needing manual cleanup.
    let retry = export_run_bundle(&[record], &opts).expect("retry export must succeed");
    assert!(retry.out_dir.is_dir());
    assert!(retry.tarball_path.expect("tarball").is_file());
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

#[test]
fn verify_run_bundle_rejects_sha256sums_schema_optional_and_unbound_file_errors() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = sample_rich_job_fixture(tmp.path(), "9901");
    fs::write(
        tmp.path().join(".hpc-compose/9901/events.jsonl"),
        "{\"seq\":1,\"ts_unix\":1700000000,\"attempt\":0,\"kind\":\"job.started\",\"is_resume\":false}\n",
    )
    .expect("events");
    let base_out = tmp.path().join("base-bundle");
    export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: base_out.clone(),
            include_logs: false,
            include_artifacts: true,
            include_annotations: false,
            tarball: false,
            ro_crate: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export base");

    // 1. Missing bundle dir & missing SHA256SUMS & SHA256SUMS as directory
    assert!(verify_run_bundle(&tmp.path().join("nope")).is_err());
    let missing_sums = tmp.path().join("missing-sums");
    copy_dir_all(&base_out, &missing_sums);
    fs::remove_file(missing_sums.join(super::allowlist::CHECKSUMS_FILE_NAME)).expect("rm sums");
    assert!(
        verify_run_bundle(&missing_sums)
            .expect_err("missing sums")
            .to_string()
            .contains("is missing SHA256SUMS")
    );
    fs::create_dir_all(missing_sums.join(super::allowlist::CHECKSUMS_FILE_NAME)).expect("dir sums");
    assert!(
        verify_run_bundle(&missing_sums)
            .expect_err("dir sums")
            .to_string()
            .contains("is not a regular file")
    );

    // 2. Oversized SHA256SUMS (> 16 MiB)
    let big_sums = tmp.path().join("big-sums");
    copy_dir_all(&base_out, &big_sums);
    let f = fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(big_sums.join(super::allowlist::CHECKSUMS_FILE_NAME))
        .expect("open sums");
    f.set_len(16 * 1024 * 1024 + 1).expect("set_len");
    assert!(
        verify_run_bundle(&big_sums)
            .expect_err("oversized sums")
            .to_string()
            .contains("exceeds maximum allowed size")
    );

    // 3. Malformed line, invalid digest, unsafe path, duplicate path in SHA256SUMS
    let bad_sums = tmp.path().join("bad-sums");
    copy_dir_all(&base_out, &bad_sums);
    let sums_path = bad_sums.join(super::allowlist::CHECKSUMS_FILE_NAME);
    fs::write(&sums_path, "not-a-valid-line\n").expect("malformed");
    assert!(
        verify_run_bundle(&bad_sums)
            .expect_err("malformed")
            .to_string()
            .contains("malformed SHA256SUMS entry")
    );
    fs::write(&sums_path, "zzzz  bundle-receipt.json\n").expect("bad hex");
    assert!(
        verify_run_bundle(&bad_sums)
            .expect_err("bad digest")
            .to_string()
            .contains("invalid SHA-256 digest")
    );
    let valid_hex = "a".repeat(64);
    fs::write(&sums_path, format!("{valid_hex}  ../escape.txt\n")).expect("unsafe");
    assert!(
        verify_run_bundle(&bad_sums)
            .expect_err("unsafe path")
            .to_string()
            .contains("path traversal")
    );
    fs::write(
        &sums_path,
        format!("{valid_hex}  bundle-receipt.json\n{valid_hex}  bundle-receipt.json\n"),
    )
    .expect("dup");
    assert!(
        verify_run_bundle(&bad_sums)
            .expect_err("duplicate path")
            .to_string()
            .contains("duplicate path")
    );

    // 4. Bad bundle-receipt.json schema_version & bad redaction-report.json schema_version
    let bad_receipt_ver = tmp.path().join("bad-receipt-ver");
    copy_dir_all(&base_out, &bad_receipt_ver);
    let rp = bad_receipt_ver.join(RECEIPT_FILE_NAME);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&rp).unwrap()).unwrap();
    rj["schema_version"] = serde_json::json!(999);
    fs::write(&rp, serde_json::to_string_pretty(&rj).unwrap()).unwrap();
    reseal_bundle_checksums(&bad_receipt_ver);
    assert!(
        verify_run_bundle(&bad_receipt_ver)
            .expect_err("bad receipt schema")
            .to_string()
            .contains("unsupported bundle-receipt.json schema_version")
    );

    let bad_redaction_ver = tmp.path().join("bad-redaction-ver");
    copy_dir_all(&base_out, &bad_redaction_ver);
    let rrp = bad_redaction_ver.join(super::allowlist::REDACTION_REPORT_FILE_NAME);
    let mut rrj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&rrp).unwrap()).unwrap();
    rrj["schema_version"] = serde_json::json!(999);
    fs::write(&rrp, serde_json::to_string_pretty(&rrj).unwrap()).unwrap();
    reseal_bundle_checksums(&bad_redaction_ver);
    assert!(
        verify_run_bundle(&bad_redaction_ver)
            .expect_err("bad redaction schema")
            .to_string()
            .contains("unsupported redaction-report.json schema_version")
    );

    // 5. Optional report.html, badge.svg, provenance.intoto.jsonl binding errors
    // report_html_sha256 present while report_included=false
    let bad_rep_flag = tmp.path().join("bad-rep-flag");
    copy_dir_all(&base_out, &bad_rep_flag);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(bad_rep_flag.join(RECEIPT_FILE_NAME)).unwrap())
            .unwrap();
    rj["report_included"] = serde_json::json!(false);
    rj["report_html_sha256"] = serde_json::json!("a".repeat(64));
    fs::write(
        bad_rep_flag.join(RECEIPT_FILE_NAME),
        serde_json::to_string_pretty(&rj).unwrap(),
    )
    .unwrap();
    reseal_bundle_checksums(&bad_rep_flag);
    assert!(
        verify_run_bundle(&bad_rep_flag)
            .expect_err("report_html_sha256 with report_included=false")
            .to_string()
            .contains("records report_html_sha256 while report_included=false")
    );

    // report_included=true with missing report.html
    let missing_rep = tmp.path().join("missing-rep");
    copy_dir_all(&base_out, &missing_rep);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(missing_rep.join(RECEIPT_FILE_NAME)).unwrap())
            .unwrap();
    rj["report_included"] = serde_json::json!(true);
    fs::write(
        missing_rep.join(RECEIPT_FILE_NAME),
        serde_json::to_string_pretty(&rj).unwrap(),
    )
    .unwrap();
    reseal_bundle_checksums(&missing_rep);
    assert!(
        verify_run_bundle(&missing_rep)
            .expect_err("report_included=true but missing")
            .to_string()
            .contains("declares report_included=true, but report.html is missing")
    );

    // extra report.html without report_included=true
    let extra_rep = tmp.path().join("extra-rep");
    copy_dir_all(&base_out, &extra_rep);
    fs::write(
        extra_rep.join(super::allowlist::REPORT_FILE_NAME),
        "<html></html>",
    )
    .unwrap();
    reseal_bundle_checksums(&extra_rep);
    assert!(
        verify_run_bundle(&extra_rep)
            .expect_err("extra report.html")
            .to_string()
            .contains("contains report.html without report_included=true")
    );

    // badge_svg_sha256 while badge_included=false
    let bad_badge_flag = tmp.path().join("bad-badge-flag");
    copy_dir_all(&base_out, &bad_badge_flag);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(bad_badge_flag.join(RECEIPT_FILE_NAME)).unwrap())
            .unwrap();
    rj["badge_included"] = serde_json::json!(false);
    rj["badge_svg_sha256"] = serde_json::json!("a".repeat(64));
    fs::write(
        bad_badge_flag.join(RECEIPT_FILE_NAME),
        serde_json::to_string_pretty(&rj).unwrap(),
    )
    .unwrap();
    reseal_bundle_checksums(&bad_badge_flag);
    assert!(
        verify_run_bundle(&bad_badge_flag)
            .expect_err("badge sha with false")
            .to_string()
            .contains("records badge_svg_sha256 while badge_included=false")
    );

    // badge_included=true without badge_svg_sha256
    let missing_badge = tmp.path().join("missing-badge");
    copy_dir_all(&base_out, &missing_badge);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(missing_badge.join(RECEIPT_FILE_NAME)).unwrap())
            .unwrap();
    rj["badge_included"] = serde_json::json!(true);
    fs::write(
        missing_badge.join(RECEIPT_FILE_NAME),
        serde_json::to_string_pretty(&rj).unwrap(),
    )
    .unwrap();
    reseal_bundle_checksums(&missing_badge);
    assert!(
        verify_run_bundle(&missing_badge)
            .expect_err("badge_included without sha")
            .to_string()
            .contains("declares badge_included=true, but badge_svg_sha256 is missing")
    );

    // extra badge.svg without badge_included=true
    let extra_badge = tmp.path().join("extra-badge");
    copy_dir_all(&base_out, &extra_badge);
    fs::write(
        extra_badge.join(super::allowlist::BADGE_FILE_NAME),
        "<svg/>",
    )
    .unwrap();
    reseal_bundle_checksums(&extra_badge);
    assert!(
        verify_run_bundle(&extra_badge)
            .expect_err("extra badge.svg")
            .to_string()
            .contains("contains badge.svg without badge_included=true")
    );

    // provenance_statement_included=true while provenance.intoto.jsonl missing
    let missing_prov = tmp.path().join("missing-prov");
    copy_dir_all(&base_out, &missing_prov);
    fs::remove_file(missing_prov.join(PROVENANCE_STATEMENT_FILE_NAME)).unwrap();
    reseal_bundle_checksums(&missing_prov);
    assert!(
        verify_run_bundle(&missing_prov)
            .expect_err("missing provenance")
            .to_string()
            .contains("declares provenance_statement_included=true")
    );

    // 6. Unbound events.jsonl, app_metrics.jsonl, annotations.jsonl, artifact-manifest.json
    // Unbound events.jsonl
    let unbound_events = tmp.path().join("unbound-events");
    copy_dir_all(&base_out, &unbound_events);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(unbound_events.join(RECEIPT_FILE_NAME)).unwrap())
            .unwrap();
    rj["jobs"][0]
        .as_object_mut()
        .unwrap()
        .remove("events_sha256");
    fs::write(
        unbound_events.join(RECEIPT_FILE_NAME),
        serde_json::to_string_pretty(&rj).unwrap(),
    )
    .unwrap();
    reseal_bundle_checksums(&unbound_events);
    assert!(
        verify_run_bundle(&unbound_events)
            .expect_err("unbound events")
            .to_string()
            .contains("without an events_sha256 binding")
    );

    // Unbound app_metrics.jsonl
    let unbound_app = tmp.path().join("unbound-app");
    copy_dir_all(&base_out, &unbound_app);
    fs::write(
        unbound_app.join(".hpc-compose/9901/app_metrics.jsonl"),
        "{\"ts\":\"2026-04-10T10:00:00Z\",\"name\":\"loss\",\"value\":1.0}\n",
    )
    .unwrap();
    reseal_bundle_checksums(&unbound_app);
    assert!(
        verify_run_bundle(&unbound_app)
            .expect_err("unbound app_metrics")
            .to_string()
            .contains("without an app_metrics_sha256 binding")
    );

    // Unbound annotations.jsonl
    let unbound_ann = tmp.path().join("unbound-ann");
    copy_dir_all(&base_out, &unbound_ann);
    fs::write(
        unbound_ann.join(".hpc-compose/9901/annotations.jsonl"),
        "{\"ts\":1,\"text\":\"note\"}\n",
    )
    .unwrap();
    reseal_bundle_checksums(&unbound_ann);
    assert!(
        verify_run_bundle(&unbound_ann)
            .expect_err("unbound annotations")
            .to_string()
            .contains("without an annotations_sha256 binding")
    );

    // Unbound artifact-manifest.json
    let unbound_art = tmp.path().join("unbound-art");
    copy_dir_all(&base_out, &unbound_art);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(unbound_art.join(RECEIPT_FILE_NAME)).unwrap())
            .unwrap();
    rj["jobs"][0]
        .as_object_mut()
        .unwrap()
        .remove("artifact_manifest_sha256");
    fs::write(
        unbound_art.join(RECEIPT_FILE_NAME),
        serde_json::to_string_pretty(&rj).unwrap(),
    )
    .unwrap();
    reseal_bundle_checksums(&unbound_art);
    assert!(
        verify_run_bundle(&unbound_art)
            .expect_err("unbound artifact manifest")
            .to_string()
            .contains("without an artifact_manifest_sha256 binding")
    );

    // 7. verify_receipt_binding: absent file vs digest mismatch
    let bad_binding = tmp.path().join("bad-binding");
    copy_dir_all(&base_out, &bad_binding);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(bad_binding.join(RECEIPT_FILE_NAME)).unwrap())
            .unwrap();
    rj["jobs"][0]["record_sha256"] = serde_json::json!("f".repeat(64));
    fs::write(
        bad_binding.join(RECEIPT_FILE_NAME),
        serde_json::to_string_pretty(&rj).unwrap(),
    )
    .unwrap();
    reseal_bundle_checksums(&bad_binding);
    assert!(
        verify_run_bundle(&bad_binding)
            .expect_err("receipt digest mismatch")
            .to_string()
            .contains("digest mismatch")
    );

    // 8. verify_exported_artifact_payload_digests: manifest references payload missing from SHA256SUMS
    let missing_payload = tmp.path().join("missing-payload");
    copy_dir_all(&base_out, &missing_payload);
    let art_manifest_path = missing_payload.join(".hpc-compose/9901/artifacts/manifest.json");
    let mut am: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&art_manifest_path).unwrap()).unwrap();
    am["file_digests"]["ghost.bin"] = serde_json::json!("b".repeat(64));
    fs::write(
        &art_manifest_path,
        serde_json::to_string_pretty(&am).unwrap(),
    )
    .unwrap();
    let new_am_sha = sha256_file(&art_manifest_path).unwrap();
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(missing_payload.join(RECEIPT_FILE_NAME)).unwrap())
            .unwrap();
    rj["jobs"][0]["artifact_manifest_sha256"] = serde_json::json!(new_am_sha);
    fs::write(
        missing_payload.join(RECEIPT_FILE_NAME),
        serde_json::to_string_pretty(&rj).unwrap(),
    )
    .unwrap();
    reseal_bundle_checksums(&missing_payload);
    assert!(
        verify_run_bundle(&missing_payload)
            .expect_err("missing artifact payload")
            .to_string()
            .contains("is missing from SHA256SUMS")
    );
}

#[test]
fn verify_archive_replay_in_dir_rejects_missing_record_missing_events_bad_jsonl_and_non_monotonic_seq()
 {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = sample_rich_job_fixture(tmp.path(), "9902");
    fs::write(
        tmp.path().join(".hpc-compose/9902/events.jsonl"),
        "{\"seq\":1,\"ts_unix\":1700000000,\"attempt\":0,\"kind\":\"job.started\",\"is_resume\":false}\n",
    )
    .expect("events");
    let out_dir = tmp.path().join("replay-bundle");
    let exported = export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            tarball: false,
            ro_crate: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export");

    // 1. Missing record fails
    let mut ghost_job = exported.receipt.jobs[0].clone();
    ghost_job.job_id = "does-not-exist".to_string();
    assert!(
        super::verify::verify_archive_replay_in_dir(&out_dir, &[ghost_job])
            .expect_err("missing record")
            .to_string()
            .contains("bundle replay check failed loading job")
    );

    // 2. Receipt records events_sha256 but events.jsonl missing
    let no_events = tmp.path().join("no-events");
    copy_dir_all(&out_dir, &no_events);
    fs::remove_file(no_events.join(".hpc-compose/9902/events.jsonl")).unwrap();
    assert!(
        super::verify::verify_archive_replay_in_dir(&no_events, &exported.receipt.jobs)
            .expect_err("missing events")
            .to_string()
            .contains("events.jsonl is missing")
    );

    // 3. Malformed JSONL line in events.jsonl
    let bad_jsonl = tmp.path().join("bad-jsonl");
    copy_dir_all(&out_dir, &bad_jsonl);
    fs::write(
        bad_jsonl.join(".hpc-compose/9902/events.jsonl"),
        "{not-json\n",
    )
    .unwrap();
    assert!(
        super::verify::verify_archive_replay_in_dir(&bad_jsonl, &exported.receipt.jobs)
            .expect_err("bad jsonl")
            .to_string()
            .contains("malformed line(s)")
    );

    // 4. Non-monotonic seq in events.jsonl
    let bad_seq = tmp.path().join("bad-seq");
    copy_dir_all(&out_dir, &bad_seq);
    let ev1 = serde_json::json!({
        "seq": 5,
        "ts_unix": 1_700_000_000,
        "attempt": 0,
        "kind": "job.started",
        "is_resume": false
    });
    let ev2 = serde_json::json!({
        "seq": 5,
        "ts_unix": 1_700_000_005,
        "attempt": 0,
        "kind": "job.finished",
        "job_status": "COMPLETED",
        "exit_code": 0
    });
    fs::write(
        bad_seq.join(".hpc-compose/9902/events.jsonl"),
        format!("{ev1}\n{ev2}\n"),
    )
    .unwrap();
    assert!(
        super::verify::verify_archive_replay_in_dir(&bad_seq, &exported.receipt.jobs)
            .expect_err("non-monotonic seq")
            .to_string()
            .contains("non-monotonic seq")
    );
}

#[test]
fn verify_bundle_trust_and_tarball_security_and_no_clobber_packaging() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = sample_rich_job_fixture(tmp.path(), "9903");
    let out_dir = tmp.path().join("trust-bundle");
    let exported = export_run_bundle(
        &[record],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            tarball: true,
            ro_crate: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export");

    let keypair = ssh_key::private::Ed25519Keypair::from_seed(&[21u8; 32]);
    let priv_key = ssh_key::PrivateKey::new(keypair.into(), "author@cluster").expect("priv");
    let pub_path = tmp.path().join("author.pub");
    fs::write(
        &pub_path,
        format!("{}\n", priv_key.public_key().to_openssh().unwrap()),
    )
    .unwrap();
    let pub_str = pub_path.to_str().unwrap();

    // 1. Unsigned directory rejected when trust anchor supplied
    assert!(
        verify_run_bundle_with_trust(&out_dir, Some(pub_str), None)
            .expect_err("unsigned dir with anchor")
            .to_string()
            .contains("is unsigned; trust policy")
    );

    // 2. Empty SIGNATURES/ dir: unsigned returns trust=None, with anchor fails
    let sig_dir = out_dir.join(crate::signing::SIGNATURES_DIR_NAME);
    fs::create_dir_all(&sig_dir).unwrap();
    let ok_empty_sig = verify_run_bundle(&out_dir).expect("empty sig dir ok unsigned");
    assert!(ok_empty_sig.trust.is_none());
    assert!(
        verify_run_bundle_with_trust(&out_dir, Some(pub_str), None)
            .expect_err("empty sigs with anchor")
            .to_string()
            .contains("contains no .sshsig files")
    );

    // 3. Invalid .sshsig fails with anchor
    let bad_pem = ssh_key::SshSig::sign(
        &priv_key,
        crate::trust::SignatureNamespace::BundleV1.as_str(),
        ssh_key::HashAlg::Sha512,
        b"wrong-bytes",
    )
    .unwrap()
    .to_pem(ssh_key::LineEnding::LF)
    .unwrap();
    fs::write(sig_dir.join("author.sshsig"), &bad_pem).unwrap();
    assert!(
        verify_run_bundle_with_trust(&out_dir, Some(pub_str), None)
            .expect_err("bad sig with anchor")
            .to_string()
            .contains("bundle signature verification failed")
    );

    // 4. Valid .sshsig in SIGNATURES/: unsigned -> PresentUnverified; with anchor -> Verified
    let sums_bytes = fs::read(out_dir.join(super::allowlist::CHECKSUMS_FILE_NAME)).unwrap();
    let good_pem = ssh_key::SshSig::sign(
        &priv_key,
        crate::trust::SignatureNamespace::BundleV1.as_str(),
        ssh_key::HashAlg::Sha512,
        &sums_bytes,
    )
    .unwrap()
    .to_pem(ssh_key::LineEnding::LF)
    .unwrap();
    fs::write(sig_dir.join("author.sshsig"), &good_pem).unwrap();

    let unverified = verify_run_bundle(&out_dir).expect("unsigned with sig");
    assert_eq!(
        unverified.trust.as_ref().unwrap().signature_status,
        crate::trust::SignatureStatus::PresentUnverified
    );
    let verified =
        verify_run_bundle_with_trust(&out_dir, Some(pub_str), None).expect("verified dir");
    assert_eq!(
        verified.trust.as_ref().unwrap().signature_status,
        crate::trust::SignatureStatus::Verified
    );

    // 5. Symlinked bundle path rejected
    #[cfg(unix)]
    {
        let sym = tmp.path().join("bundle-link");
        std::os::unix::fs::symlink(&out_dir, &sym).unwrap();
        assert!(
            verify_run_bundle_with_trust(&sym, None, None)
                .expect_err("symlinked target")
                .to_string()
                .contains("refusing to verify symlinked bundle path")
        );
    }

    // 6. Tarball no-clobber & deterministic rebuild WITH SIGNATURES/
    let tarball_path = exported.tarball_path.expect("tarball");
    let sha_path = PathBuf::from(format!("{}.sha256", tarball_path.display()));
    // Existing tarball blocks build_bundle_tarball_no_clobber
    assert!(
        super::tarball::build_bundle_tarball_no_clobber(&out_dir)
            .expect_err("existing tarball must not be clobbered")
            .to_string()
            .contains("already exists")
    );
    fs::remove_file(&tarball_path).unwrap();
    // Existing .sha256 blocks build_bundle_tarball_no_clobber
    assert!(
        super::tarball::build_bundle_tarball_no_clobber(&out_dir)
            .expect_err("existing .sha256 must not be clobbered")
            .to_string()
            .contains("already exists")
    );
    fs::remove_file(&sha_path).unwrap();

    // Deterministic tarball including SIGNATURES/
    let (tar1, sha1) =
        super::tarball::build_bundle_tarball_no_clobber(&out_dir).expect("tarball with sigs 1");
    let tar2_tmp = tmp.path().join("second.tar.gz");
    let sha2 =
        super::tarball::write_deterministic_bundle_tarball(&out_dir, "trust-bundle", &tar2_tmp)
            .expect("tarball with sigs 2");
    assert_eq!(
        sha1, sha2,
        "signed bundle tarballs must be byte-deterministic"
    );

    // write_new_file_no_clobber & publish_file_no_clobber reject AlreadyExists
    let existing = tmp.path().join("existing.txt");
    fs::write(&existing, b"keep").unwrap();
    assert!(super::tarball::write_new_file_no_clobber(&existing, b"new").is_err());
    assert!(super::tarball::publish_file_no_clobber(&tar2_tmp, &existing).is_err());

    // 7. Tarball sidecar .sha256 and .sha256.sshsig verification errors & success
    // Valid tarball + valid tarball .sha256.sshsig passes with anchor
    let tar_sha_bytes = fs::read(&sha_path).unwrap();
    let tar_sig_path = crate::signing::sidecar_signature_path(&sha_path);
    let good_tar_sig = ssh_key::SshSig::sign(
        &priv_key,
        crate::trust::SignatureNamespace::TarballV1.as_str(),
        ssh_key::HashAlg::Sha512,
        &tar_sha_bytes,
    )
    .unwrap()
    .to_pem(ssh_key::LineEnding::LF)
    .unwrap();
    fs::write(&tar_sig_path, &good_tar_sig).unwrap();
    let verified_tar =
        verify_run_bundle_with_trust(&tar1, Some(pub_str), None).expect("verified signed tarball");
    assert_eq!(
        verified_tar.trust.as_ref().unwrap().signature_status,
        crate::trust::SignatureStatus::Verified
    );

    // Invalid tarball .sha256.sshsig fails
    fs::write(&tar_sig_path, &bad_pem).unwrap();
    assert!(
        verify_run_bundle_with_trust(&tar1, Some(pub_str), None)
            .expect_err("bad tarball sig")
            .to_string()
            .contains("tarball signature verification failed")
    );
    fs::remove_file(&tar_sig_path).unwrap();

    // Empty .sha256, malformed .sha256, mismatched .sha256
    fs::write(&sha_path, "").unwrap();
    assert!(
        verify_run_bundle_with_trust(&tar1, None, None)
            .expect_err("empty sha256")
            .to_string()
            .contains("empty checksum file")
    );
    fs::write(&sha_path, "malformed-line\n").unwrap();
    assert!(
        verify_run_bundle_with_trust(&tar1, None, None)
            .expect_err("malformed sha256")
            .to_string()
            .contains("malformed checksum line")
    );
    fs::write(
        &sha_path,
        format!("{}  trust-bundle.tar.gz\n", "0".repeat(64)),
    )
    .unwrap();
    assert!(
        verify_run_bundle_with_trust(&tar1, None, None)
            .expect_err("sha mismatch")
            .to_string()
            .contains("tarball SHA-256 mismatch")
    );

    // 8. Craft malicious tarballs: symlink entry, duplicate file path, max_total_bytes exceeded
    let write_gz_tar =
        |path: &Path, build_fn: &dyn Fn(&mut tar::Builder<flate2::write::GzEncoder<fs::File>>)| {
            let f = fs::File::create(path).unwrap();
            let enc = flate2::write::GzEncoder::new(f, flate2::Compression::default());
            let mut builder = tar::Builder::new(enc);
            build_fn(&mut builder);
            builder.into_inner().unwrap().finish().unwrap();
        };

    // Symlink entry inside tarball
    let sym_tar = tmp.path().join("sym.tar.gz");
    write_gz_tar(&sym_tar, &|builder| {
        let mut hdr = tar::Header::new_gnu();
        hdr.set_entry_type(tar::EntryType::Symlink);
        hdr.set_size(0);
        hdr.set_mode(0o777);
        hdr.set_cksum();
        builder
            .append_link(&mut hdr, "pkg/link", "/etc/passwd")
            .unwrap();
    });
    assert!(
        super::verify::verify_run_bundle_tarball_with_limits(&sym_tar, None, 100, 1024 * 1024)
            .expect_err("symlink entry")
            .to_string()
            .contains("disallowed non-regular tar entry type")
    );

    // Duplicate path inside tarball (fails create_new)
    let dup_tar = tmp.path().join("dup.tar.gz");
    write_gz_tar(&dup_tar, &|builder| {
        for _ in 0..2 {
            let data = b"hello";
            let mut hdr = tar::Header::new_gnu();
            hdr.set_size(data.len() as u64);
            hdr.set_mode(0o644);
            hdr.set_cksum();
            builder
                .append_data(&mut hdr, "pkg/file.txt", &data[..])
                .unwrap();
        }
    });
    assert!(
        super::verify::verify_run_bundle_tarball_with_limits(&dup_tar, None, 100, 1024 * 1024)
            .is_err()
    );

    // max_total_bytes exceeded
    let small_limit_tar = tmp.path().join("limit.tar.gz");
    write_gz_tar(&small_limit_tar, &|builder| {
        let data = [b'x'; 128];
        let mut hdr = tar::Header::new_gnu();
        hdr.set_size(data.len() as u64);
        hdr.set_mode(0o644);
        hdr.set_cksum();
        builder
            .append_data(&mut hdr, "pkg/big.bin", &data[..])
            .unwrap();
    });
    assert!(
        super::verify::verify_run_bundle_tarball_with_limits(&small_limit_tar, None, 100, 32)
            .expect_err("max_total_bytes exceeded")
            .to_string()
            .contains("exceeds maximum allowed decompressed size")
    );
}

#[test]
fn allowlist_scrub_cli_flags_urls_sensitive_yaml_json_offsets_text_lines_and_metric_rows() {
    // 1. redact_config_snapshot_yaml_with_scope:
    //    - preserves existing valid redacted_fingerprints
    //    - scrubs CLI secret flags in Sequence AND String command/entrypoint
    //    - scrubs IPv6+port URLs, host+port+fragment URLs, and non-URLs
    //    - redacts sensitive YAML values (Null, Sequence, Mapping, scalar) & sorts nested JSON
    //    - removes non-sequence phases/extract and redacts sequence patterns
    let mut redactor = PublishRedactor::new();
    let known_secrets = BTreeSet::from(["super-secret-value".to_string()]);
    let raw_yaml = r#"
name: demo
redacted_fingerprints:
  services.legacy.command: "<redacted:deadbeef>"
  services.legacy.invalid: "not-a-token"
slurm:
  nodes: 1
  phases: not-a-sequence
  extract: not-a-sequence
services:
  seq_svc:
    image: alpine:3.21
    command: ["python", "--api-key", "super-secret-value", "--token=inline-tok", 42]
    entrypoint: "sh -c --password=pw --secret mysec"
    wrap: "/opt/bin/nsys profile"
    prepare:
      api_token:
        nested_null: null
        nested_list: ["a", "b"]
        nested_map: { k: "v" }
    readiness:
      type: http
      url: "https://user:pass@[::1]:8443/health?token=abc"
      command: "curl https://[::1]/ready#frag"
  str_svc:
    image: alpine:3.21
    wrap: 12345
    readiness:
      type: http
      url: "plain-no-scheme"
"#;
    let out = redact_config_snapshot_yaml_with_scope(
        raw_yaml,
        &mut redactor,
        &known_secrets,
        b"scope-key-1",
    )
    .expect("redacted yaml");
    assert!(!out.contains("super-secret-value"));
    assert!(!out.contains("inline-tok"));
    assert!(!out.contains("mysec"));
    assert!(!out.contains("user:pass"));
    let parsed: serde_norway::Value = serde_norway::from_str(&out).expect("parse yaml");
    assert_eq!(
        parsed["redacted_fingerprints"]["services.legacy.command"].as_str(),
        Some("<redacted:deadbeef>")
    );
    assert!(
        parsed["redacted_fingerprints"]
            .get("services.legacy.invalid")
            .is_none()
    );
    assert!(parsed["slurm"].get("phases").is_none());
    assert!(parsed["slurm"].get("extract").is_none());
    assert!(is_redacted_fingerprint_token(
        parsed["redacted_fingerprints"]["services.seq_svc.command"]
            .as_str()
            .expect("cmd fp")
    ));
    assert!(is_redacted_fingerprint_token(
        parsed["redacted_fingerprints"]["services.seq_svc.entrypoint"]
            .as_str()
            .expect("ep fp")
    ));
    assert!(is_redacted_fingerprint_token(
        parsed["redacted_fingerprints"]["services.seq_svc.readiness.url"]
            .as_str()
            .expect("url fp")
    ));

    // 2. scrub_log_bytes_with_offset_map + LogOffsetMap::translate + scrub_log_line + redact_sensitive_json_value
    let mut log_redactor = PublishRedactor::new();
    let secrets = BTreeSet::from(["secret-in-plain".to_string()]);
    let raw_log = concat!(
        "plain unchanged line\n",
        "{\"api_key\":{\"a\":null,\"b\":true,\"c\":42,\"d\":\"<redacted>\",\"e\":[\"val\"]}}\r\n",
        "[\"ok\",\"secret-in-plain\"]\n",
        "{\"clean\":\"unchanged\"}\n",
        "no-trailing-newline"
    );
    let (scrubbed_bytes, offset_map) = super::allowlist::scrub_log_bytes_with_offset_map(
        raw_log.as_bytes(),
        &mut log_redactor,
        &secrets,
    );
    let scrubbed_str = String::from_utf8(scrubbed_bytes).expect("utf8");
    assert!(!scrubbed_str.contains("secret-in-plain"));
    assert!(scrubbed_str.contains("\"<redacted>\""));

    // LogOffsetMap::translate edge cases
    assert_eq!(offset_map.translate(0), Some(0));
    // Interior offset inside unchanged line 1
    assert_eq!(offset_map.translate(5), Some(5));
    // Start of changed JSON line 2 maps to its new_start; interior offset inside changed line returns None
    let line2_start = "plain unchanged line\n".len() as u64;
    assert_eq!(offset_map.translate(line2_start), Some(line2_start));
    assert_eq!(offset_map.translate(line2_start + 3), None);
    // Exact EOF translates to new_total_len; past EOF returns None
    assert_eq!(
        offset_map.translate(raw_log.len() as u64),
        Some(scrubbed_str.len() as u64)
    );
    assert_eq!(offset_map.translate(raw_log.len() as u64 + 1), None);

    // 3. validate_safe_relative_path
    assert!(super::allowlist::validate_safe_relative_path("").is_err());
    assert!(super::allowlist::validate_safe_relative_path("/abs/path").is_err());
    assert!(super::allowlist::validate_safe_relative_path("../escape").is_err());
    assert!(super::allowlist::validate_safe_relative_path("./dot").is_err());
    super::allowlist::validate_safe_relative_path("a/b/c.json").expect("valid rel path");

    // 4. redact_metric_row: non-object value + cpu.jsonl vs gpu.jsonl
    let mut scalar_row = serde_json::json!("leaked secret-in-plain");
    redact_metric_row(&mut scalar_row, "gpu.jsonl", &mut log_redactor, &secrets);
    assert!(!scalar_row.as_str().unwrap().contains("secret-in-plain"));

    let mut cpu_row = serde_json::json!({
        "node": "compute-node-99",
        "note": "has secret-in-plain"
    });
    redact_metric_row(&mut cpu_row, "cpu.jsonl", &mut log_redactor, &secrets);
    assert_ne!(cpu_row["node"].as_str(), Some("compute-node-99"));
    assert!(
        !cpu_row["note"]
            .as_str()
            .unwrap()
            .contains("secret-in-plain")
    );

    // 5. RunBundleVerifyReport::text_lines for Failed, Verified, PresentUnverified, Unsigned, and empty jobs
    let base_receipt = RunBundleReceipt {
        schema_version: BUNDLE_RECEIPT_SCHEMA_VERSION,
        export_policy_version: BUNDLE_EXPORT_POLICY_VERSION,
        tool_version: "0.5.4".into(),
        exported_at_unix: 1_700_000_000,
        primary_job_id: "101".into(),
        jobs: Vec::new(),
        omissions: Vec::new(),
        replay_verified: true,
        ro_crate_included: false,
        report_included: false,
        report_html_sha256: None,
        badge_included: false,
        badge_svg_sha256: None,
        provenance_statement_included: false,
    };
    let make_report =
        |jobs: Vec<String>, status: crate::trust::SignatureStatus| RunBundleVerifyReport {
            bundle_dir: PathBuf::from("/tmp/b"),
            verified: true,
            files_verified: 3,
            jobs_replayed: jobs,
            receipt: base_receipt.clone(),
            redaction: crate::redaction::RedactionSummary::default(),
            trust: Some(crate::trust::BundleTrustReport {
                bundle_root_sha256: "a".repeat(64),
                signature_status: status,
                author_signatures: vec![crate::trust::VerifiedSignatureRecord {
                    filename: "a.sshsig".into(),
                    principal: "alice@hpc".into(),
                    key_fingerprint: "SHA256:xyz".into(),
                    namespace: "hpc-compose-bundle-v1".into(),
                    valid: true,
                    detail: None,
                }],
                witness_signatures: Vec::new(),
                container_chain: Vec::new(),
                policy_satisfied: status != crate::trust::SignatureStatus::Failed,
                failures: vec!["tampered".into(), "untrusted".into()],
            }),
        };

    let failed_lines = crate::output::logs::format_run_bundle_verify_lines(&make_report(
        vec![],
        crate::trust::SignatureStatus::Failed,
    ));
    assert!(failed_lines[0].contains("0 job(s) load offline)"));
    assert!(
        failed_lines
            .iter()
            .any(|l| l.contains("signature: FAILED (tampered; untrusted)"))
    );

    let verified_lines = crate::output::logs::format_run_bundle_verify_lines(&make_report(
        vec!["101".into()],
        crate::trust::SignatureStatus::Verified,
    ));
    assert!(verified_lines[0].contains("1 job(s) load offline: 101)"));
    assert!(
        verified_lines
            .iter()
            .any(|l| l
                .contains("signature: VERIFIED (alice@hpc, SHA256:xyz, hpc-compose-bundle-v1)"))
    );

    let present_lines = crate::output::logs::format_run_bundle_verify_lines(&make_report(
        vec!["101".into()],
        crate::trust::SignatureStatus::PresentUnverified,
    ));
    assert!(
        present_lines
            .iter()
            .any(|l| l.contains("signature: PRESENT BUT UNVERIFIED (1 detached .sshsig file(s)"))
    );

    let unsigned_lines = crate::output::logs::format_run_bundle_verify_lines(&make_report(
        vec![],
        crate::trust::SignatureStatus::Unsigned,
    ));
    assert!(!unsigned_lines.iter().any(|l| l.contains("signature:")));
}

#[test]
fn export_run_bundle_scrubs_annotations_state_events_metrics_and_artifact_manifests_and_omits_unsafe_entries()
 {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let mut rec = sample_rich_job_fixture(root, "7001");
    rec.overlay_files = vec![root.join("overlay.yaml")];
    rec.resume_dir = Some(root.join("resume-src"));
    rec.config_snapshot_yaml = Some(format!(
        "version: \"2\"\nslurm:\n  account: acct-main\n  partition: gpu-a100\n  qos: high\n  reservation: res-1\n  cache_dir: {}\n  runtime_root: {}\n  chdir: {}\nx-slurm:\n  account: acct-legacy\nservices: {{}}\n",
        root.join("cache").display(),
        root.join("rt").display(),
        root.join("work").display(),
    ));
    rec.artifact_export_dir = Some(root.join("exports/7001").display().to_string());
    rec.cluster_profile = Some("prod-cluster-alpha".into());
    rec.cached_artifacts = vec![root.join("cache/model.sqsh")];
    rec.lineage = Some(JobLineage {
        parent_job_id: "7000".into(),
        root_job_id: "7000".into(),
        parent_compose_file: Some(root.join("parent/compose.yaml")),
        relation: LineageRelation::Resume,
    });
    let job_root = crate::job::record::runtime_job_root_for_record(&rec);
    fs::write(
        job_root.join(tracked_paths::HOST_FACTS_FILE_NAME),
        serde_json::json!({
            "schema_version": 1,
            "nodelist": "gpu-node-[01-02]",
            "primary_node": "gpu-node-01"
        })
        .to_string(),
    )
    .expect("write host facts");
    let cov_dir = job_root.join(tracked_paths::METRICS_DIR_NAME);
    fs::create_dir_all(&cov_dir).expect("cov dir");
    fs::write(
        tracked_paths::MetricsFile::Coverage.path_in(&cov_dir),
        "{\"ts\":100,\"collector\":\"gpu\",\"node\":\"gpu-node-02\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
    )
    .expect("write coverage");

    // 1. Annotations with blank line, malformed JSON line, and valid line carrying a secret.
    fs::write(
        job_root.join(tracked_paths::ANNOTATIONS_FILE_NAME),
        "\n{not-json}\n{\"summary\":\"secret-token-xyz on gpu-node-01\"}\n",
    )
    .expect("write annotations");

    // 2. Events with blank line, malformed JSON line, and rich string fields.
    let events_path = job_root.join(tracked_paths::EVENTS_FILE_NAME);
    fs::write(
        &events_path,
        concat!(
            "\n",
            "{torn-event}\n",
            "{\"ts\":1700000100,\"type\":\"phase.ended\",\"node\":\"gpu-node-01\",\"service\":\"trainer\",\"request_id\":\"req-secret-token-xyz\",\"stop_reason\":\"secret-token-xyz\",\"signal\":\"SIGTERM\",\"phase\":\"train\",\"track\":\"main\",\"log_offset\":0}\n"
        ),
    )
    .expect("write events");

    // 3. Rich state.json exercising resume_dir, supervisor_pid, non-object service entry,
    //    assertions status, launcher_pid/pid, nodelist, first_failure_node, and log_path.
    let state_path = job_root.join(tracked_paths::STATE_FILE_NAME);
    fs::write(
        &state_path,
        serde_json::json!({
            "backend": "pyxis",
            "job_status": "completed",
            "lifecycle": "finished",
            "job_started_at": 1700000000_u64,
            "job_finished_at": 1700000200_u64,
            "resume_dir": root.join("resume-src").display().to_string(),
            "supervisor_pid": 42424,
            "services": [
                null,
                {
                    "service_name": "trainer",
                    "name": "trainer",
                    "failure_policy_mode": "stop_all",
                    "stop_reason": "completed",
                    "placement_mode": "shared",
                    "assertions": { "status": "passed" },
                    "launcher_pid": 1111,
                    "pid": 2222,
                    "nodelist": "gpu-node-[01-02]",
                    "first_failure_node": "gpu-node-02",
                    "log_path": root.join("private/trainer.log").display().to_string()
                }
            ]
        })
        .to_string(),
    )
    .expect("write state");

    // 4. Metrics dir with sampler_pid, diagnostics dir, gpu_processes.jsonl, and blank/malformed gpu lines.
    let metrics_dir = job_root.join(tracked_paths::METRICS_DIR_NAME);
    fs::create_dir_all(metrics_dir.join("diagnostics")).expect("diagnostics dir");
    fs::write(
        tracked_paths::MetricsFile::GpuProcesses.path_in(&metrics_dir),
        "{\"pid\":\"1\"}\n",
    )
    .expect("gpu_processes");
    fs::write(
        tracked_paths::MetricsFile::Meta.path_in(&metrics_dir),
        serde_json::json!({
            "interval_seconds": 5,
            "sampler_pid": 98765,
            "collectors": [{"name": "gpu", "enabled": true, "available": true}]
        })
        .to_string(),
    )
    .expect("meta.json");
    fs::write(
        tracked_paths::MetricsFile::Gpu.path_in(&metrics_dir),
        "\n{bad-gpu-row}\n{\"sampled_at\":\"2026-12-01T10:00:00Z\",\"node\":\"gpu-node-01\",\"utilization_gpu\":\"50\"}\n",
    )
    .expect("gpu.jsonl");

    // 5. Artifacts payload with nested regular file, dotenv, symlink, and unsupported filename,
    //    plus ArtifactManifest with bundles, warnings, resume_dir, and matched_source_paths.
    let artifacts_dir = job_root.join(tracked_paths::ARTIFACTS_DIR_NAME);
    let payload_dir = artifacts_dir.join(tracked_paths::ARTIFACT_PAYLOAD_DIR_NAME);
    fs::create_dir_all(payload_dir.join("nested")).expect("nested payload dir");
    fs::write(payload_dir.join("nested/report.txt"), b"ok-payload").expect("regular artifact");
    fs::write(payload_dir.join(".env"), b"SECRET=1").expect("dotenv artifact");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(root.join("outside.txt"), payload_dir.join("escape.link"))
            .expect("symlink artifact");
        fs::write(payload_dir.join("bad\\name.txt"), b"bad").expect("backslash artifact");
    }
    let manifest = ArtifactManifest {
        schema_version: 4,
        job_id: "7001".into(),
        collect_policy: "on_success".into(),
        collected_at: "2026-12-01T10:03:20Z".into(),
        job_outcome: "completed".into(),
        attempt: Some(1),
        is_resume: Some(false),
        resume_dir: Some(root.join("resume-src")),
        bundles: BTreeMap::from([(
            "eval".to_string(),
            crate::job::artifacts::ArtifactBundleManifest {
                declared_source_patterns: vec![format!("{}/out/*.txt", root.display())],
                matched_source_paths: vec![
                    format!("{}/out/nested/report.txt", root.display()),
                    format!("{}/out/.env", root.display()),
                ],
                copied_relative_paths: vec![
                    "nested/report.txt".into(),
                    ".env".into(),
                    "escape.link".into(),
                ],
                warnings: vec!["warn secret-token-xyz".into()],
            },
        )]),
        declared_source_patterns: vec![format!("{}/out/*.txt", root.display())],
        matched_source_paths: vec![
            format!("{}/out/nested/report.txt", root.display()),
            format!("{}/out/.env", root.display()),
        ],
        copied_relative_paths: vec!["nested/report.txt".into(), ".env".into()],
        file_digests: BTreeMap::from([
            (
                "nested/report.txt".into(),
                Some("0696e6ad347112bed16f9f3b7f9f4d981df9291a5dc0e53b03aa9f6af1f5e7af".into()),
            ),
            (".env".into(), Some("skipme".into())),
        ]),
        warnings: vec!["top warning secret-token-xyz".into()],
    };
    fs::write(
        artifacts_dir.join(tracked_paths::ARTIFACT_MANIFEST_FILE_NAME),
        serde_json::to_string_pretty(&manifest).expect("serialize manifest"),
    )
    .expect("write manifest");

    let out_dir = root.join("rich-export");
    let report = export_run_bundle(
        &[rec],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: true,
            include_artifacts: true,
            include_annotations: true,
            tarball: false,
            ro_crate: false,
            known_secrets: BTreeSet::from(["secret-token-xyz".to_string()]),
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export rich bundle");

    // Verify expected omissions were emitted.
    let categories: BTreeSet<&str> = report
        .receipt
        .omissions
        .iter()
        .map(|o| o.category.as_str())
        .collect();
    assert!(categories.contains("malformed_events"));
    assert!(categories.contains("diagnostics"));
    assert!(categories.contains("gpu_processes"));
    assert!(categories.contains("dotenv"));
    #[cfg(unix)]
    {
        assert!(categories.contains("artifact_symlink"));
        assert!(categories.contains("unsafe_artifact_filename"));
    }

    // Verify scrubbed annotations, state, and artifact manifest outputs.
    let exported_job = out_dir.join(tracked_paths::METADATA_DIR_NAME).join("7001");
    let ann_text =
        fs::read_to_string(exported_job.join(tracked_paths::ANNOTATIONS_FILE_NAME)).expect("ann");
    assert!(!ann_text.contains("secret-token-xyz"));
    assert!(!ann_text.contains("gpu-node-01"));

    let exported_state: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(exported_job.join(tracked_paths::STATE_FILE_NAME)).expect("state"),
    )
    .expect("parse exported state");
    assert!(exported_state["resume_dir"].is_null());
    assert!(exported_state["supervisor_pid"].is_null());
    assert_eq!(
        exported_state["services"][1]["assertions"]["status"],
        "passed"
    );
    assert!(exported_state["services"][1]["launcher_pid"].is_null());
    assert!(exported_state["services"][1]["pid"].is_null());

    let exported_manifest: ArtifactManifest = serde_json::from_str(
        &fs::read_to_string(
            exported_job
                .join(tracked_paths::ARTIFACTS_DIR_NAME)
                .join(tracked_paths::ARTIFACT_MANIFEST_FILE_NAME),
        )
        .expect("exported manifest"),
    )
    .expect("parse exported manifest");
    assert!(exported_manifest.resume_dir.is_none());
    assert_eq!(
        exported_manifest.copied_relative_paths,
        vec!["nested/report.txt".to_string()]
    );
    assert!(
        !exported_manifest.warnings[0].contains("secret-token-xyz"),
        "manifest warning leaked secret"
    );
    assert!(
        !exported_manifest.bundles["eval"].warnings[0].contains("secret-token-xyz"),
        "bundle warning leaked secret"
    );
}

#[test]
fn export_run_bundle_rejects_symlinks_and_boundary_escapes_and_handles_notebook_and_partial_artifacts()
 {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();

    // 1. Notebook record omits logs even when include_logs = true; artifacts payload without manifest returns None.
    let mut nb = sample_rich_job_fixture(root, "7002");
    nb.kind = SubmissionKind::Notebook;
    let nb_root = crate::job::record::runtime_job_root_for_record(&nb);
    let nb_payload = nb_root
        .join(tracked_paths::ARTIFACTS_DIR_NAME)
        .join(tracked_paths::ARTIFACT_PAYLOAD_DIR_NAME);
    fs::create_dir_all(&nb_payload).expect("nb payload");
    fs::write(nb_payload.join("only.bin"), b"abc").expect("only.bin");
    // Also place a directory at annotations.jsonl so checked_source_regular_file returns Ok(false).
    fs::create_dir_all(nb_root.join(tracked_paths::ANNOTATIONS_FILE_NAME))
        .expect("dir at annotations path");
    // Place a regular file at metrics dir (remove existing dir first) so checked_source_dir returns Ok(false).
    let nb_metrics = nb_root.join(tracked_paths::METRICS_DIR_NAME);
    if nb_metrics.is_dir() {
        fs::remove_dir_all(&nb_metrics).expect("remove metrics dir");
    }
    fs::write(&nb_metrics, b"not-a-dir").expect("file at metrics path");

    let nb_out = root.join("nb-bundle");
    let nb_report = export_run_bundle(
        &[nb],
        &RunBundleExportOptions {
            out_dir: nb_out,
            include_logs: true,
            include_artifacts: true,
            include_annotations: true,
            tarball: false,
            ro_crate: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: None,
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect("export notebook bundle");
    assert!(
        nb_report
            .receipt
            .omissions
            .iter()
            .any(|o| o.category == "logs" && o.reason.contains("notebook logs"))
    );

    // 2. Boundary escape: archive_boundary set to an unrelated dir -> checked_source_regular_file / dir rejects.
    let rec_escape = sample_rich_job_fixture(root, "7003");
    let other_boundary = root.join("isolated-boundary");
    fs::create_dir_all(&other_boundary).expect("boundary dir");
    let err = export_run_bundle(
        &[rec_escape],
        &RunBundleExportOptions {
            out_dir: root.join("escape-out"),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            tarball: false,
            ro_crate: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: Some(other_boundary),
            report_generator: None,
            badge_generator: None,
        },
    )
    .expect_err("must reject source outside archive boundary");
    assert!(
        err.to_string().contains("outside archive boundary"),
        "got: {err:#}"
    );

    // 3. Symlink regular file and symlink directory rejected during publish-safe export.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let rec_sym_file = sample_rich_job_fixture(root, "7004");
        let sym_root = crate::job::record::runtime_job_root_for_record(&rec_sym_file);
        let outside = root.join("outside-secret.json");
        fs::write(&outside, "{}").expect("outside");
        let state_p = sym_root.join(tracked_paths::STATE_FILE_NAME);
        let _ = fs::remove_file(&state_p);
        symlink(&outside, &state_p).expect("symlink state.json");
        let err_file = export_run_bundle(
            &[rec_sym_file],
            &RunBundleExportOptions {
                out_dir: root.join("sym-file-out"),
                include_logs: false,
                include_artifacts: false,
                include_annotations: false,
                tarball: false,
                ro_crate: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: None,
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect_err("must reject symlinked state.json");
        assert!(
            err_file.to_string().contains("refusing to read symlink"),
            "got: {err_file:#}"
        );

        let rec_sym_dir = sample_rich_job_fixture(root, "7005");
        let sym_dir_root = crate::job::record::runtime_job_root_for_record(&rec_sym_dir);
        let metrics_p = sym_dir_root.join(tracked_paths::METRICS_DIR_NAME);
        if metrics_p.is_dir() {
            fs::remove_dir_all(&metrics_p).expect("rm metrics");
        }
        let ext_dir = root.join("ext-metrics");
        fs::create_dir_all(&ext_dir).expect("ext dir");
        symlink(&ext_dir, &metrics_p).expect("symlink metrics dir");
        let err_dir = export_run_bundle(
            &[rec_sym_dir],
            &RunBundleExportOptions {
                out_dir: root.join("sym-dir-out"),
                include_logs: false,
                include_artifacts: false,
                include_annotations: false,
                tarball: false,
                ro_crate: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: None,
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect_err("must reject symlinked metrics dir");
        assert!(
            err_dir
                .to_string()
                .contains("refusing to traverse symlink directory"),
            "got: {err_dir:#}"
        );
    }
}
