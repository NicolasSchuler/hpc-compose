use super::*;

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
    let exported_record = super::super::super::record::load_submission_record_from_archive_root(
        &out_dir,
        Some("9504"),
    )
    .expect("reload exported record");
    let snap = exported_record
        .config_snapshot_yaml
        .as_deref()
        .expect("config snapshot");
    assert!(snap.contains("eval_acc"), "{snap}");
    assert!(snap.contains("<redacted>"), "{snap}");
    assert!(!snap.contains("(?P<step>"), "{snap}");

    // Offline replay loads BOTH sidecar train_loss and log-extracted eval_acc even without logs!
    let replayed = super::super::super::app_metrics::load_app_metrics_for_record(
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
    record.provenance = Some(crate::job::provenance::JobProvenance {
        tool_version: "0.4.0".into(),
        git: Some(crate::job::provenance::GitProvenance {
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
            crate::job::provenance::ResolvedImageDigest {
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

#[test]
fn export_run_bundle_validates_inputs_clobber_guards_generators_and_signing_paths() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let rec = sample_rich_job_fixture(root, "9920");
    let base_opts = |out_dir: PathBuf| RunBundleExportOptions {
        out_dir,
        include_logs: false,
        include_artifacts: false,
        include_annotations: false,
        tarball: false,
        ro_crate: false,
        known_secrets: BTreeSet::new(),
        archive_boundary: None,
        report_generator: None,
        badge_generator: None,
    };

    // 1. Empty records rejected.
    assert!(
        export_run_bundle(&[], &base_opts(root.join("empty-out")))
            .expect_err("empty records")
            .to_string()
            .contains("requires at least one tracked job record")
    );

    // 2. Existing out_dir rejected.
    let existing_out = root.join("existing-out");
    fs::create_dir_all(&existing_out).expect("mkdir");
    assert!(
        export_run_bundle(std::slice::from_ref(&rec), &base_opts(existing_out))
            .expect_err("existing out_dir")
            .to_string()
            .contains("already exists")
    );

    // 3. out_dir without file_name rejected.
    assert!(
        export_run_bundle(
            std::slice::from_ref(&rec),
            &base_opts(PathBuf::from("/nonexistent-hpc-compose-bundle-parent/..")),
        )
        .expect_err("no file_name")
        .to_string()
        .contains("has no file name")
    );

    // 4. Existing tarball, .sha256, and .sha256.sshsig pre-checks reject before staging.
    let tb_out = root.join("precheck-tb");
    let tb_file = root.join("precheck-tb.tar.gz");
    let tb_sha = root.join("precheck-tb.tar.gz.sha256");
    let tb_sig = crate::signing::sidecar_signature_path(&tb_sha);
    let mut tb_opts = base_opts(tb_out);
    tb_opts.tarball = true;

    fs::write(&tb_file, b"existing").expect("tb");
    assert!(
        export_run_bundle(std::slice::from_ref(&rec), &tb_opts)
            .expect_err("existing tarball")
            .to_string()
            .contains("bundle tarball destination")
    );
    fs::remove_file(&tb_file).expect("rm tb");

    fs::write(&tb_sha, b"existing").expect("sha");
    assert!(
        export_run_bundle(std::slice::from_ref(&rec), &tb_opts)
            .expect_err("existing sha")
            .to_string()
            .contains("bundle tarball checksum destination")
    );
    fs::remove_file(&tb_sha).expect("rm sha");

    let dummy_key = crate::signing::SigningKeySource::KeyPath(root.join("dummy.pub"));
    fs::write(&tb_sig, b"existing").expect("sig");
    assert!(
        super::export_run_bundle_with_signing(
            std::slice::from_ref(&rec),
            &tb_opts,
            Some((&dummy_key, "ssh-keygen")),
        )
        .expect_err("existing tar sig")
        .to_string()
        .contains("bundle tarball signature destination")
    );
    fs::remove_file(&tb_sig).expect("rm sig");

    // 5. Duplicate job IDs rejected.
    assert!(
        export_run_bundle(
            &[rec.clone(), rec.clone()],
            &base_opts(root.join("dup-ids"))
        )
        .expect_err("duplicate job ids")
        .to_string()
        .contains("duplicate job id")
    );

    // 6. Non-existent archive_boundary fails canonicalize.
    let mut bad_boundary_opts = base_opts(root.join("bad-boundary"));
    bad_boundary_opts.archive_boundary = Some(root.join("no-such-boundary"));
    assert!(
        export_run_bundle(std::slice::from_ref(&rec), &bad_boundary_opts)
            .expect_err("missing archive boundary")
            .to_string()
            .contains("failed to canonicalize archive root")
    );

    // 7. Parent path is a regular file -> create_dir_all fails.
    let file_parent = root.join("file-parent");
    fs::write(&file_parent, b"blocker").expect("file parent");
    assert!(
        export_run_bundle(
            std::slice::from_ref(&rec),
            &base_opts(file_parent.join("out")),
        )
        .expect_err("parent is file")
        .to_string()
        .contains("failed to create parent directory")
    );

    // 8. Read-only parent directory fails exclusive staging dir creation (non-root only).
    #[cfg(unix)]
    if unsafe { libc::geteuid() } != 0 {
        use std::os::unix::fs::PermissionsExt;
        let ro_parent = root.join("ro-parent");
        fs::create_dir_all(&ro_parent).expect("mkdir ro");
        fs::set_permissions(&ro_parent, fs::Permissions::from_mode(0o500)).expect("chmod 500");
        let ro_res = export_run_bundle(
            std::slice::from_ref(&rec),
            &base_opts(ro_parent.join("out")),
        );
        let _ = fs::set_permissions(&ro_parent, fs::Permissions::from_mode(0o700));
        assert!(
            ro_res
                .expect_err("read-only parent")
                .to_string()
                .contains("failed to create staging directory")
        );
    }

    // 9. Failing report_generator and badge_generator propagate errors and leave no output.
    fn fail_gen(_: &Path, _: &[String]) -> anyhow::Result<Vec<u8>> {
        anyhow::bail!("simulated renderer failure")
    }
    fn ok_report(_: &Path, _: &[String]) -> anyhow::Result<Vec<u8>> {
        Ok(b"<!doctype html><html><body>ok</body></html>".to_vec())
    }
    fn ok_badge(_: &Path, _: &[String]) -> anyhow::Result<Vec<u8>> {
        Ok(b"<svg xmlns=\"http://www.w3.org/2000/svg\"></svg>".to_vec())
    }

    let mut fail_rep_opts = base_opts(root.join("fail-report"));
    fail_rep_opts.report_generator = Some(fail_gen);
    assert!(
        export_run_bundle(std::slice::from_ref(&rec), &fail_rep_opts)
            .expect_err("report gen failure")
            .to_string()
            .contains("failed to render offline report.html")
    );
    assert!(!root.join("fail-report").exists());

    let mut fail_badge_opts = base_opts(root.join("fail-badge"));
    fail_badge_opts.badge_generator = Some(fail_gen);
    assert!(
        export_run_bundle(std::slice::from_ref(&rec), &fail_badge_opts)
            .expect_err("badge gen failure")
            .to_string()
            .contains("failed to render offline badge.svg")
    );
    assert!(!root.join("fail-badge").exists());

    // 10. Both report_generator and badge_generator succeed and verify cleanly.
    let mut both_opts = base_opts(root.join("with-report-and-badge"));
    both_opts.report_generator = Some(ok_report);
    both_opts.badge_generator = Some(ok_badge);
    let both_rep = export_run_bundle(std::slice::from_ref(&rec), &both_opts).expect("both ok");
    assert!(both_rep.report_path.as_ref().is_some_and(|p| p.is_file()));
    assert!(both_rep.badge_path.as_ref().is_some_and(|p| p.is_file()));
    assert!(both_rep.receipt.report_included);
    assert!(both_rep.receipt.badge_included);
    assert!(
        verify_run_bundle(&both_rep.out_dir)
            .expect("verify")
            .verified
    );

    // 11. First-stage BundleV1 signing failure cleans up staging; valid signing seals both bundle and tarball.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let bad_sign_out = root.join("bad-sign-out");
        let err = super::export_run_bundle_with_signing(
            std::slice::from_ref(&rec),
            &base_opts(bad_sign_out.clone()),
            Some((&dummy_key, "/definitely/missing/ssh-keygen")),
        )
        .expect_err("missing ssh-keygen must fail signing");
        assert!(
            !bad_sign_out.exists(),
            "failed signing left out_dir: {err:#}"
        );

        // Valid fake ssh-keygen signing both BundleV1 and TarballV1 succeeds and populates report paths.
        let keypair = ssh_key::private::Ed25519Keypair::from_seed(&[19u8; 32]);
        let priv_key = ssh_key::PrivateKey::new(keypair.into(), "ok@cluster").expect("priv");
        let pub_path = root.join("ok.pub");
        fs::write(
            &pub_path,
            format!("{}\n", priv_key.public_key().to_openssh().expect("pub")),
        )
        .expect("write pub");
        let bundle_pem = ssh_key::SshSig::sign(
            &priv_key,
            crate::trust::SignatureNamespace::BundleV1.as_str(),
            ssh_key::HashAlg::Sha512,
            b"dummy",
        )
        .expect("sign")
        .to_pem(ssh_key::LineEnding::LF)
        .expect("pem");
        let pem_path = root.join("ok.sig");
        fs::write(&pem_path, bundle_pem).expect("write pem");
        let fake_keygen = root.join("ok-ssh-keygen");
        fs::write(
            &fake_keygen,
            format!(
                "#!/bin/bash\nset -euo pipefail\ntarget=\"\"\nfor arg in \"$@\"; do target=\"$arg\"; done\ncp '{}' \"${{target}}.sig\"\n",
                pem_path.display()
            ),
        )
        .expect("write keygen");
        fs::set_permissions(&fake_keygen, fs::Permissions::from_mode(0o755)).expect("chmod");

        let mut signed_opts = base_opts(root.join("signed-ok"));
        signed_opts.tarball = true;
        let key_source = crate::signing::SigningKeySource::KeyPath(pub_path);
        let signed = super::export_run_bundle_with_signing(
            std::slice::from_ref(&rec),
            &signed_opts,
            Some((&key_source, fake_keygen.to_str().expect("utf8 keygen path"))),
        )
        .expect("signed tarball export succeeds");
        assert!(signed.signature_path.as_ref().is_some_and(|p| p.is_file()));
        assert!(
            signed
                .tarball_signature_path
                .as_ref()
                .is_some_and(|p| p.is_file())
        );
        assert!(signed.signer_fingerprint.is_some());
    }
}

#[test]
fn export_run_bundle_rolls_back_on_commit_rename_and_tarball_publish_collisions() {
    use std::cell::RefCell;

    thread_local! {
        static RACE_TARGET: RefCell<Option<(PathBuf, bool)>> = const { RefCell::new(None) };
    }

    fn race_creator(_staging: &Path, _jobs: &[String]) -> anyhow::Result<Vec<u8>> {
        RACE_TARGET.with(|cell| {
            if let Some((path, as_nonempty_dir)) = cell.borrow().as_ref() {
                if *as_nonempty_dir {
                    fs::create_dir_all(path)?;
                    fs::write(path.join("blocker"), b"busy")?;
                } else {
                    fs::write(path, b"raced")?;
                }
            }
            Ok(b"<html></html>".to_vec())
        })
    }

    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let rec = sample_rich_job_fixture(root, "9921");

    // 1. Out-dir created non-empty during staging -> fs::rename(&staging_dir, out_dir) fails
    //    and staged tarball + staging dir are cleaned up.
    let rename_out = root.join("race-rename");
    RACE_TARGET.with(|c| *c.borrow_mut() = Some((rename_out.clone(), true)));
    let err = export_run_bundle(
        std::slice::from_ref(&rec),
        &RunBundleExportOptions {
            out_dir: rename_out.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            tarball: true,
            ro_crate: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: None,
            report_generator: Some(race_creator),
            badge_generator: None,
        },
    )
    .expect_err("rename collision must fail");
    RACE_TARGET.with(|c| *c.borrow_mut() = None);
    assert!(
        err.to_string().contains("failed to commit staged bundle"),
        "got: {err:#}"
    );
    assert!(!root.join("race-rename.tar.gz").exists());

    // 2. `.tar.gz.sha256` created during staging -> tarball publishes, then sha256 publish fails,
    //    triggering rollback of both `published_tar` and `out_dir`.
    let pub_out = root.join("race-publish");
    let raced_sha = root.join("race-publish.tar.gz.sha256");
    RACE_TARGET.with(|c| *c.borrow_mut() = Some((raced_sha.clone(), false)));
    let err = export_run_bundle(
        std::slice::from_ref(&rec),
        &RunBundleExportOptions {
            out_dir: pub_out.clone(),
            include_logs: false,
            include_artifacts: false,
            include_annotations: false,
            tarball: true,
            ro_crate: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: None,
            report_generator: Some(race_creator),
            badge_generator: None,
        },
    )
    .expect_err("sha publish collision must fail and roll back");
    RACE_TARGET.with(|c| *c.borrow_mut() = None);
    assert!(
        format!("{err:#}").contains("already exists"),
        "got: {err:#}"
    );
    assert!(
        !pub_out.exists(),
        "rollback must remove committed out_dir on tarball publish failure"
    );
    assert!(
        !root.join("race-publish.tar.gz").exists(),
        "rollback must remove published tarball on sha publish failure"
    );
}

#[test]
fn verify_provenance_statement_rejects_invalid_schema_and_subjects_and_records_staged_inputs() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let digests = BTreeMap::from([
        ("bundle-receipt.json".to_string(), "a".repeat(64)),
        ("redaction-report.json".to_string(), "b".repeat(64)),
    ]);

    // Missing file and invalid JSON.
    assert!(
        super::super::provenance::verify_provenance_statement(
            &tmp.path().join("missing.json"),
            &digests,
        )
        .expect_err("missing statement")
        .to_string()
        .contains("failed to read")
    );
    let stmt_path = tmp.path().join(PROVENANCE_STATEMENT_FILE_NAME);
    fs::write(&stmt_path, "{broken").expect("write");
    assert!(
        super::super::provenance::verify_provenance_statement(&stmt_path, &digests)
            .expect_err("bad json")
            .to_string()
            .contains("failed to parse")
    );

    let check_stmt = |val: serde_json::Value, expected_substr: &str| {
        fs::write(
            &stmt_path,
            serde_json::to_string(&val).expect("serialize stmt"),
        )
        .expect("write stmt");
        let err = super::super::provenance::verify_provenance_statement(&stmt_path, &digests)
            .expect_err("expected failure");
        assert!(
            err.to_string().contains(expected_substr),
            "expected {expected_substr:?}, got: {err:#}"
        );
    };

    check_stmt(serde_json::json!({ "_type": "wrong" }), "must have _type =");
    check_stmt(
        serde_json::json!({
            "_type": IN_TOTO_STATEMENT_V1_TYPE,
            "predicateType": "wrong"
        }),
        "must have predicateType =",
    );
    check_stmt(
        serde_json::json!({
            "_type": IN_TOTO_STATEMENT_V1_TYPE,
            "predicateType": SLSA_PROVENANCE_V1_PREDICATE_TYPE
        }),
        "missing subject array",
    );
    check_stmt(
        serde_json::json!({
            "_type": IN_TOTO_STATEMENT_V1_TYPE,
            "predicateType": SLSA_PROVENANCE_V1_PREDICATE_TYPE,
            "subject": [{ "digest": { "sha256": "a".repeat(64) } }]
        }),
        "subject entry missing name",
    );
    check_stmt(
        serde_json::json!({
            "_type": IN_TOTO_STATEMENT_V1_TYPE,
            "predicateType": SLSA_PROVENANCE_V1_PREDICATE_TYPE,
            "subject": [
                { "name": "bundle-receipt.json", "digest": { "sha256": "a".repeat(64) } },
                { "name": "bundle-receipt.json", "digest": { "sha256": "a".repeat(64) } }
            ]
        }),
        "duplicate subject",
    );
    check_stmt(
        serde_json::json!({
            "_type": IN_TOTO_STATEMENT_V1_TYPE,
            "predicateType": SLSA_PROVENANCE_V1_PREDICATE_TYPE,
            "subject": [{ "name": "bundle-receipt.json" }]
        }),
        "missing digest.sha256",
    );
    check_stmt(
        serde_json::json!({
            "_type": IN_TOTO_STATEMENT_V1_TYPE,
            "predicateType": SLSA_PROVENANCE_V1_PREDICATE_TYPE,
            "subject": [{ "name": "ghost.json", "digest": { "sha256": "a".repeat(64) } }]
        }),
        "is missing from SHA256SUMS",
    );
    check_stmt(
        serde_json::json!({
            "_type": IN_TOTO_STATEMENT_V1_TYPE,
            "predicateType": SLSA_PROVENANCE_V1_PREDICATE_TYPE,
            "subject": [{ "name": "bundle-receipt.json", "digest": { "sha256": "f".repeat(64) } }]
        }),
        "subject digest mismatch",
    );

    // build_provenance_statement handles both SHA-256 and non-SHA staged_inputs.
    let mut rec = sample_rich_job_fixture(tmp.path(), "9922");
    rec.provenance = Some(crate::job::provenance::JobProvenance {
        tool_version: "0.5.4".into(),
        git: None,
        image_refs: BTreeMap::new(),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::from([
            ("s3://bucket/weights.bin".into(), "A".repeat(64)),
            ("hf://org/model".into(), "etag-non-sha-key".into()),
        ]),
        source_content_hash: None,
        service_wraps: BTreeMap::new(),
    });
    let out_dir = tmp.path().join("staged-prov-bundle");
    let report = export_run_bundle(
        &[rec],
        &RunBundleExportOptions {
            out_dir: out_dir.clone(),
            include_logs: false,
            include_artifacts: true,
            include_annotations: false,
            tarball: false,
            ro_crate: false,
            known_secrets: BTreeSet::new(),
            archive_boundary: None,
            report_generator: Some(|_, _| Ok(b"<html></html>".to_vec())),
            badge_generator: Some(|_, _| Ok(b"<svg/>".to_vec())),
        },
    )
    .expect("export with staged_inputs");
    let stmt: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(report.provenance_statement_path.expect("prov path")).expect("read"),
    )
    .expect("json");
    let deps = stmt["predicate"]["buildDefinition"]["resolvedDependencies"]
        .as_array()
        .expect("deps");
    // Raw bucket/model URIs are pseudonymized during export while digests/cache keys remain verifiable.
    let stmt_text = stmt.to_string();
    assert!(!stmt_text.contains("s3://bucket/weights.bin"));
    assert!(!stmt_text.contains("hf://org/model"));
    assert!(deps.iter().any(|d| {
        d["name"]
            .as_str()
            .is_some_and(|n| n.starts_with("staged-input/9922/"))
            && d["digest"]["sha256"] == "a".repeat(64)
    }));
    assert!(deps.iter().any(|d| {
        d["name"]
            .as_str()
            .is_some_and(|n| n.starts_with("staged-input/9922/"))
            && d["annotations"]["cache_key"] == "etag-non-sha-key"
    }));
}

#[test]
fn export_handles_corrupt_source_json_empty_redacted_logs_and_resume_attempt_logs() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let opts = |out_dir: PathBuf| RunBundleExportOptions {
        out_dir,
        include_logs: true,
        include_artifacts: true,
        include_annotations: true,
        tarball: false,
        ro_crate: false,
        known_secrets: BTreeSet::from(["kernel-secret-99".to_string()]),
        archive_boundary: None,
        report_generator: None,
        badge_generator: None,
    };

    // 1. Corrupt host-facts.json, state.json, metrics/meta.json, and artifacts/manifest.json fail cleanly.
    for (label, rel_path) in [
        ("host_facts", tracked_paths::HOST_FACTS_FILE_NAME),
        ("state", tracked_paths::STATE_FILE_NAME),
        ("metrics_meta", "metrics/meta.json"),
        ("artifact_manifest", "artifacts/manifest.json"),
    ] {
        let case_root = root.join(format!("corrupt-{label}"));
        let rec = sample_rich_job_fixture(&case_root, "9930");
        let job_root = crate::job::record::runtime_job_root_for_record(&rec);
        fs::write(job_root.join(rel_path), "{not valid json").expect("corrupt file");
        let err = export_run_bundle(&[rec], &opts(case_root.join("out")))
            .expect_err("corrupt source json must fail export");
        assert!(
            format!("{err:#}").contains("failed to parse"),
            "{label}: {err:#}"
        );
    }

    // 2. Host facts kernel scrubbing, all-malformed annotations/events (empty outputs),
    //    manifest-without-payload reconciliation, and resume-attempt log directory resolution.
    let resume_root = root.join("resume-case");
    let mut rec = sample_rich_job_fixture(&resume_root, "9931");
    let job_root = crate::job::record::runtime_job_root_for_record(&rec);
    fs::write(
        job_root.join(tracked_paths::HOST_FACTS_FILE_NAME),
        serde_json::json!({
            "schema_version": 1,
            "nodelist": "gpu-01",
            "primary_node": "gpu-01",
            "kernel": "Linux 6.8.0 kernel-secret-99"
        })
        .to_string(),
    )
    .expect("host_facts");
    fs::write(
        job_root.join(tracked_paths::ANNOTATIONS_FILE_NAME),
        "\n{broken-annotation}\n",
    )
    .expect("annotations");
    fs::write(
        job_root.join(tracked_paths::EVENTS_FILE_NAME),
        "\n{broken-event}\n",
    )
    .expect("events");
    // Remove artifacts/payload so manifest exists without payload dir.
    fs::remove_dir_all(
        job_root
            .join(tracked_paths::ARTIFACTS_DIR_NAME)
            .join(tracked_paths::ARTIFACT_PAYLOAD_DIR_NAME),
    )
    .expect("rm payload");
    // Move logs into attempts/2/logs while record.service_logs still points at default logs/.
    let default_logs = job_root.join(tracked_paths::LOGS_DIR_NAME);
    fs::remove_dir_all(&default_logs).expect("rm default logs");
    let attempt_logs = job_root.join("attempts/2/logs");
    fs::create_dir_all(&attempt_logs).expect("mkdir attempt logs");
    fs::write(
        attempt_logs.join("trainer.log"),
        "resumed step=1 kernel-secret-99\n",
    )
    .expect("attempt log");
    rec.service_logs.clear();
    rec.service_logs
        .insert("trainer".into(), default_logs.join("trainer.log"));

    let out_dir = resume_root.join("bundle");
    let report = export_run_bundle(&[rec], &opts(out_dir.clone())).expect("export resume case");
    let exported_job = out_dir.join(".hpc-compose/9931");
    let facts_text =
        fs::read_to_string(exported_job.join(tracked_paths::HOST_FACTS_FILE_NAME)).expect("facts");
    assert!(!facts_text.contains("kernel-secret-99"));
    assert_eq!(
        fs::read_to_string(exported_job.join("annotations.jsonl")).expect("ann"),
        ""
    );
    assert_eq!(
        fs::read_to_string(exported_job.join("events.jsonl")).expect("events"),
        ""
    );
    let log_text =
        fs::read_to_string(exported_job.join("logs/trainer.log")).expect("exported attempt log");
    assert!(log_text.contains("resumed step=1"));
    assert!(!log_text.contains("kernel-secret-99"));
    let exported_manifest: ArtifactManifest = serde_json::from_str(
        &fs::read_to_string(exported_job.join("artifacts/manifest.json")).expect("manifest"),
    )
    .expect("parse manifest");
    assert!(exported_manifest.copied_relative_paths.is_empty());
    assert!(
        report
            .receipt
            .omissions
            .iter()
            .any(|o| o.category == "malformed_events")
    );
}
