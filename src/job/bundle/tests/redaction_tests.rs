use super::*;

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
fn redacted_fingerprints_detect_input_changes_without_leaking_values() {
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
    let (scrubbed, _) = super::super::allowlist::scrub_log_bytes_with_offset_map(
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
    let (scrubbed_bytes, offset_map) = super::super::allowlist::scrub_log_bytes_with_offset_map(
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
    assert!(super::super::allowlist::validate_safe_relative_path("").is_err());
    assert!(super::super::allowlist::validate_safe_relative_path("/abs/path").is_err());
    assert!(super::super::allowlist::validate_safe_relative_path("../escape").is_err());
    assert!(super::super::allowlist::validate_safe_relative_path("./dot").is_err());
    super::super::allowlist::validate_safe_relative_path("a/b/c.json").expect("valid rel path");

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
