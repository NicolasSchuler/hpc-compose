use super::*;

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

    let size_err =
        super::super::verify::verify_run_bundle_tarball_with_limits(&tarball, None, 50_000, 64)
            .expect_err("must reject tarball exceeding max decompressed bytes");
    assert!(
        size_err
            .to_string()
            .contains("maximum allowed decompressed size"),
        "unexpected error: {size_err:#}"
    );

    let count_err = super::super::verify::verify_run_bundle_tarball_with_limits(
        &tarball,
        None,
        2,
        10 * 1024 * 1024,
    )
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
        let digests = super::super::allowlist::hash_bundle_files(dir).expect("hash");
        super::super::allowlist::write_sha256sums(
            &dir.join(super::super::allowlist::CHECKSUMS_FILE_NAME),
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
    let receipt_path = copy_host.join(super::super::allowlist::RECEIPT_FILE_NAME);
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
    let receipt_path = copy_state.join(super::super::allowlist::RECEIPT_FILE_NAME);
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
    fs::remove_file(missing_sums.join(super::super::allowlist::CHECKSUMS_FILE_NAME))
        .expect("rm sums");
    assert!(
        verify_run_bundle(&missing_sums)
            .expect_err("missing sums")
            .to_string()
            .contains("is missing SHA256SUMS")
    );
    fs::create_dir_all(missing_sums.join(super::super::allowlist::CHECKSUMS_FILE_NAME))
        .expect("dir sums");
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
        .open(big_sums.join(super::super::allowlist::CHECKSUMS_FILE_NAME))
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
    let sums_path = bad_sums.join(super::super::allowlist::CHECKSUMS_FILE_NAME);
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
    let rrp = bad_redaction_ver.join(super::super::allowlist::REDACTION_REPORT_FILE_NAME);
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
        extra_rep.join(super::super::allowlist::REPORT_FILE_NAME),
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
        extra_badge.join(super::super::allowlist::BADGE_FILE_NAME),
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
        super::super::verify::verify_archive_replay_in_dir(&out_dir, &[ghost_job])
            .expect_err("missing record")
            .to_string()
            .contains("bundle replay check failed loading job")
    );

    // 2. Receipt records events_sha256 but events.jsonl missing
    let no_events = tmp.path().join("no-events");
    copy_dir_all(&out_dir, &no_events);
    fs::remove_file(no_events.join(".hpc-compose/9902/events.jsonl")).unwrap();
    assert!(
        super::super::verify::verify_archive_replay_in_dir(&no_events, &exported.receipt.jobs)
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
        super::super::verify::verify_archive_replay_in_dir(&bad_jsonl, &exported.receipt.jobs)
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
        super::super::verify::verify_archive_replay_in_dir(&bad_seq, &exported.receipt.jobs)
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
    let sums_bytes = fs::read(out_dir.join(super::super::allowlist::CHECKSUMS_FILE_NAME)).unwrap();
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
        super::super::tarball::build_bundle_tarball_no_clobber(&out_dir)
            .expect_err("existing tarball must not be clobbered")
            .to_string()
            .contains("already exists")
    );
    fs::remove_file(&tarball_path).unwrap();
    // Existing .sha256 blocks build_bundle_tarball_no_clobber
    assert!(
        super::super::tarball::build_bundle_tarball_no_clobber(&out_dir)
            .expect_err("existing .sha256 must not be clobbered")
            .to_string()
            .contains("already exists")
    );
    fs::remove_file(&sha_path).unwrap();

    // Deterministic tarball including SIGNATURES/
    let (tar1, sha1) = super::super::tarball::build_bundle_tarball_no_clobber(&out_dir)
        .expect("tarball with sigs 1");
    let tar2_tmp = tmp.path().join("second.tar.gz");
    let sha2 = super::super::tarball::write_deterministic_bundle_tarball(
        &out_dir,
        "trust-bundle",
        &tar2_tmp,
    )
    .expect("tarball with sigs 2");
    assert_eq!(
        sha1, sha2,
        "signed bundle tarballs must be byte-deterministic"
    );

    // write_new_file_no_clobber & publish_file_no_clobber reject AlreadyExists
    let existing = tmp.path().join("existing.txt");
    fs::write(&existing, b"keep").unwrap();
    assert!(super::super::tarball::write_new_file_no_clobber(&existing, b"new").is_err());
    assert!(super::super::tarball::publish_file_no_clobber(&tar2_tmp, &existing).is_err());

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
        super::super::verify::verify_run_bundle_tarball_with_limits(
            &sym_tar,
            None,
            100,
            1024 * 1024
        )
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
        super::super::verify::verify_run_bundle_tarball_with_limits(
            &dup_tar,
            None,
            100,
            1024 * 1024
        )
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
        super::super::verify::verify_run_bundle_tarball_with_limits(
            &small_limit_tar,
            None,
            100,
            32
        )
        .expect_err("max_total_bytes exceeded")
        .to_string()
        .contains("exceeds maximum allowed decompressed size")
    );
}

#[test]
fn verify_run_bundle_handles_checksum_io_errors_corrupt_metadata_and_legacy_report_binding() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = sample_rich_job_fixture(tmp.path(), "9910");
    let base_out = tmp.path().join("base");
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

    // 1. verify_archive_replay_in_dir rejects a non-existent bundle directory.
    let err = super::super::verify::verify_archive_replay_in_dir(&tmp.path().join("missing"), &[])
        .expect_err("missing dir must fail canonicalize");
    assert!(
        err.to_string().contains("failed to canonicalize"),
        "got: {err:#}"
    );

    // 2. Blank lines inside SHA256SUMS are skipped cleanly.
    let blank_lines_dir = tmp.path().join("blank-lines");
    copy_dir_all(&base_out, &blank_lines_dir);
    let sums_path = blank_lines_dir.join(super::super::allowlist::CHECKSUMS_FILE_NAME);
    let orig_sums = fs::read_to_string(&sums_path).expect("read sums");
    fs::write(&sums_path, format!("\n   \n{orig_sums}\n\t\n")).expect("write sums with blanks");
    assert!(
        verify_run_bundle(&blank_lines_dir)
            .expect("blank lines in SHA256SUMS tolerated")
            .verified
    );

    // 3. Non-UTF-8 SHA256SUMS fails cleanly.
    let non_utf8_dir = tmp.path().join("non-utf8-sums");
    copy_dir_all(&base_out, &non_utf8_dir);
    fs::write(
        non_utf8_dir.join(super::super::allowlist::CHECKSUMS_FILE_NAME),
        [0xff, 0xfe, 0xfd, b'\n'],
    )
    .expect("write non-utf8");
    assert!(
        verify_run_bundle(&non_utf8_dir)
            .expect_err("non-utf8 SHA256SUMS")
            .to_string()
            .contains("failed to read")
    );

    #[cfg(unix)]
    if unsafe { libc::geteuid() } != 0 {
        use std::os::unix::fs::PermissionsExt;

        // Unreadable SHA256SUMS fails open().
        let no_read_sums = tmp.path().join("no-read-sums");
        copy_dir_all(&base_out, &no_read_sums);
        let sums = no_read_sums.join(super::super::allowlist::CHECKSUMS_FILE_NAME);
        fs::set_permissions(&sums, fs::Permissions::from_mode(0o000)).expect("chmod 000");
        let open_res = verify_run_bundle(&no_read_sums);
        let _ = fs::set_permissions(&sums, fs::Permissions::from_mode(0o600));
        assert!(
            open_res
                .expect_err("unreadable SHA256SUMS")
                .to_string()
                .contains("failed to open")
        );

        // Unreadable bundle directory fails symlink_metadata(SHA256SUMS) with non-NotFound error.
        let no_exec_dir = tmp.path().join("no-exec-dir");
        copy_dir_all(&base_out, &no_exec_dir);
        fs::set_permissions(&no_exec_dir, fs::Permissions::from_mode(0o000)).expect("chmod 000");
        let inspect_res = verify_run_bundle(&no_exec_dir);
        let _ = fs::set_permissions(&no_exec_dir, fs::Permissions::from_mode(0o700));
        assert!(
            inspect_res
                .expect_err("unreadable bundle dir")
                .to_string()
                .contains("failed to inspect")
        );
    }

    // 4. Missing and corrupt bundle-receipt.json and redaction-report.json fail cleanly.
    let missing_receipt = tmp.path().join("missing-receipt");
    copy_dir_all(&base_out, &missing_receipt);
    fs::remove_file(missing_receipt.join(RECEIPT_FILE_NAME)).expect("rm receipt");
    reseal_bundle_checksums(&missing_receipt);
    assert!(
        verify_run_bundle(&missing_receipt)
            .expect_err("missing receipt")
            .to_string()
            .contains("failed to read")
    );

    let corrupt_receipt = tmp.path().join("corrupt-receipt");
    copy_dir_all(&base_out, &corrupt_receipt);
    fs::write(corrupt_receipt.join(RECEIPT_FILE_NAME), "{broken").expect("corrupt receipt");
    reseal_bundle_checksums(&corrupt_receipt);
    assert!(
        verify_run_bundle(&corrupt_receipt)
            .expect_err("corrupt receipt")
            .to_string()
            .contains("failed to parse")
    );

    let missing_redaction = tmp.path().join("missing-redaction");
    copy_dir_all(&base_out, &missing_redaction);
    fs::remove_file(missing_redaction.join(super::super::allowlist::REDACTION_REPORT_FILE_NAME))
        .expect("rm redaction");
    reseal_bundle_checksums(&missing_redaction);
    assert!(
        verify_run_bundle(&missing_redaction)
            .expect_err("missing redaction")
            .to_string()
            .contains("failed to read")
    );

    let corrupt_redaction = tmp.path().join("corrupt-redaction");
    copy_dir_all(&base_out, &corrupt_redaction);
    fs::write(
        corrupt_redaction.join(super::super::allowlist::REDACTION_REPORT_FILE_NAME),
        "{broken",
    )
    .expect("corrupt redaction");
    reseal_bundle_checksums(&corrupt_redaction);
    assert!(
        verify_run_bundle(&corrupt_redaction)
            .expect_err("corrupt redaction")
            .to_string()
            .contains("failed to parse")
    );

    // 5. Legacy bundle with report_included=true, report_html_sha256=None, and report.html present passes.
    let legacy_report = tmp.path().join("legacy-report");
    copy_dir_all(&base_out, &legacy_report);
    fs::write(
        legacy_report.join(super::super::allowlist::REPORT_FILE_NAME),
        "<!doctype html><html><body>legacy</body></html>",
    )
    .expect("write report");
    let rp = legacy_report.join(RECEIPT_FILE_NAME);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&rp).expect("read")).expect("json");
    rj["report_included"] = serde_json::json!(true);
    rj.as_object_mut()
        .expect("obj")
        .remove("report_html_sha256");
    fs::write(&rp, serde_json::to_string_pretty(&rj).expect("pretty")).expect("write");
    // Rebuild provenance subjects so provenance matches the updated report.html + receipt.
    let pre_digests = super::super::allowlist::hash_bundle_files(&legacy_report).expect("hash");
    let prov_path = legacy_report.join(PROVENANCE_STATEMENT_FILE_NAME);
    let mut prov: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&prov_path).expect("read prov")).expect("json");
    let subjects: Vec<serde_json::Value> = pre_digests
        .iter()
        .filter(|(k, _)| k.as_str() != PROVENANCE_STATEMENT_FILE_NAME)
        .map(|(name, sha)| serde_json::json!({ "name": name, "digest": { "sha256": sha } }))
        .collect();
    prov["subject"] = serde_json::Value::Array(subjects);
    fs::write(
        &prov_path,
        serde_json::to_string_pretty(&prov).expect("pretty prov"),
    )
    .expect("write prov");
    reseal_bundle_checksums(&legacy_report);
    assert!(
        verify_run_bundle(&legacy_report)
            .expect("legacy report_included without report_html_sha256 must verify")
            .verified
    );

    // 6. Receipt referencing a file absent from SHA256SUMS fails verify_receipt_binding.
    let absent_host = tmp.path().join("absent-host");
    copy_dir_all(&base_out, &absent_host);
    fs::remove_file(
        absent_host
            .join(tracked_paths::METADATA_DIR_NAME)
            .join("9910")
            .join(tracked_paths::HOST_FACTS_FILE_NAME),
    )
    .expect("rm host_facts");
    reseal_bundle_checksums(&absent_host);
    assert!(
        verify_run_bundle(&absent_host)
            .expect_err("host_facts referenced by receipt but absent from SHA256SUMS")
            .to_string()
            .contains("is absent from SHA256SUMS")
    );

    // 7. Corrupt exported record JSON and effective_config_sha256 mismatch fail cleanly.
    let corrupt_rec = tmp.path().join("corrupt-rec");
    copy_dir_all(&base_out, &corrupt_rec);
    let rec_path = corrupt_rec.join(".hpc-compose/jobs/9910.json");
    fs::write(&rec_path, "{corrupt").expect("corrupt rec");
    let new_rec_sha = sha256_file(&rec_path).expect("sha");
    let rp = corrupt_rec.join(RECEIPT_FILE_NAME);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&rp).expect("read")).expect("json");
    rj["jobs"][0]["record_sha256"] = serde_json::json!(new_rec_sha);
    fs::write(&rp, serde_json::to_string_pretty(&rj).expect("pretty")).expect("write");
    reseal_bundle_checksums(&corrupt_rec);
    assert!(
        verify_run_bundle(&corrupt_rec)
            .expect_err("corrupt exported record")
            .to_string()
            .contains("failed to parse exported record")
    );

    let bad_cfg_sha = tmp.path().join("bad-cfg-sha");
    copy_dir_all(&base_out, &bad_cfg_sha);
    let rec_path = bad_cfg_sha.join(".hpc-compose/jobs/9910.json");
    let mut rec_json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&rec_path).expect("read rec")).expect("json");
    rec_json["config_snapshot_yaml"] = serde_json::json!("name: tampered\nservices: {}\n");
    fs::write(
        &rec_path,
        serde_json::to_string_pretty(&rec_json).expect("pretty"),
    )
    .expect("write");
    let new_rec_sha = sha256_file(&rec_path).expect("sha");
    let rp = bad_cfg_sha.join(RECEIPT_FILE_NAME);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&rp).expect("read")).expect("json");
    rj["jobs"][0]["record_sha256"] = serde_json::json!(new_rec_sha);
    fs::write(&rp, serde_json::to_string_pretty(&rj).expect("pretty")).expect("write");
    reseal_bundle_checksums(&bad_cfg_sha);
    assert!(
        verify_run_bundle(&bad_cfg_sha)
            .expect_err("effective_config_sha256 mismatch")
            .to_string()
            .contains("effective_config_sha256 mismatch")
    );

    // 8. Corrupt artifact manifest JSON fails, while null file_digests entries are skipped cleanly.
    let corrupt_manifest = tmp.path().join("corrupt-manifest");
    copy_dir_all(&base_out, &corrupt_manifest);
    let am_path = corrupt_manifest.join(".hpc-compose/9910/artifacts/manifest.json");
    fs::write(&am_path, "{bad-json").expect("corrupt am");
    let am_sha = sha256_file(&am_path).expect("sha");
    let rp = corrupt_manifest.join(RECEIPT_FILE_NAME);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&rp).expect("read")).expect("json");
    rj["jobs"][0]["artifact_manifest_sha256"] = serde_json::json!(am_sha);
    fs::write(&rp, serde_json::to_string_pretty(&rj).expect("pretty")).expect("write");
    reseal_bundle_checksums(&corrupt_manifest);
    assert!(
        verify_run_bundle(&corrupt_manifest)
            .expect_err("corrupt artifact manifest")
            .to_string()
            .contains("failed to parse artifact manifest")
    );

    let null_digest_manifest = tmp.path().join("null-digest-manifest");
    copy_dir_all(&base_out, &null_digest_manifest);
    let am_path = null_digest_manifest.join(".hpc-compose/9910/artifacts/manifest.json");
    let mut am_json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&am_path).expect("read am")).expect("json");
    am_json["file_digests"]["unhashed.bin"] = serde_json::Value::Null;
    fs::write(
        &am_path,
        serde_json::to_string_pretty(&am_json).expect("pretty"),
    )
    .expect("write");
    let am_sha = sha256_file(&am_path).expect("sha");
    let rp = null_digest_manifest.join(RECEIPT_FILE_NAME);
    let mut rj: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&rp).expect("read")).expect("json");
    rj["jobs"][0]["artifact_manifest_sha256"] = serde_json::json!(am_sha);
    fs::write(&rp, serde_json::to_string_pretty(&rj).expect("pretty")).expect("write");
    let pre_digests =
        super::super::allowlist::hash_bundle_files(&null_digest_manifest).expect("hash");
    let prov_path = null_digest_manifest.join(PROVENANCE_STATEMENT_FILE_NAME);
    let mut prov: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&prov_path).expect("read prov")).expect("json");
    prov["subject"] = serde_json::Value::Array(
        pre_digests
            .iter()
            .filter(|(k, _)| k.as_str() != PROVENANCE_STATEMENT_FILE_NAME)
            .map(|(name, sha)| serde_json::json!({ "name": name, "digest": { "sha256": sha } }))
            .collect(),
    );
    fs::write(
        &prov_path,
        serde_json::to_string_pretty(&prov).expect("pretty prov"),
    )
    .expect("write prov");
    reseal_bundle_checksums(&null_digest_manifest);
    assert!(
        verify_run_bundle(&null_digest_manifest)
            .expect("null artifact digest skipped cleanly")
            .verified
    );

    // 9. Corrupt .sshsig envelope inside SIGNATURES/ fails verify_run_bundle.
    let bad_sig_dir = tmp.path().join("bad-sig-pem");
    copy_dir_all(&base_out, &bad_sig_dir);
    let sigs = bad_sig_dir.join(crate::signing::SIGNATURES_DIR_NAME);
    fs::create_dir_all(&sigs).expect("mkdir SIGNATURES");
    fs::write(sigs.join("author.sshsig"), "not a valid sshsig pem\n").expect("bad pem");
    assert!(verify_run_bundle(&bad_sig_dir).is_err());
}

#[test]
fn verify_tarball_rejects_raw_absolute_traversal_bad_sidecars_and_handles_flat_and_mixed_signatures()
 {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = sample_rich_job_fixture(tmp.path(), "9911");
    let out_dir = tmp.path().join("tar-bundle");
    export_run_bundle(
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

    // 1. Missing bundle target fails verify_run_bundle_with_trust; missing tarball fails open.
    assert!(
        verify_run_bundle_with_trust(&tmp.path().join("nonexistent"), None, None)
            .expect_err("missing target")
            .to_string()
            .contains("failed to inspect bundle")
    );
    assert!(
        super::super::verify::verify_run_bundle_tarball_with_limits(
            &tmp.path().join("missing.tar.gz"),
            None,
            100,
            1024 * 1024,
        )
        .expect_err("missing tarball")
        .to_string()
        .contains("failed to open tarball")
    );

    // 2. Corrupt non-gzip tarball fails archive parsing.
    let corrupt_tar = tmp.path().join("corrupt.tar.gz");
    fs::write(&corrupt_tar, b"not a gzip stream at all").expect("write corrupt");
    assert!(
        super::super::verify::verify_run_bundle_tarball_with_limits(
            &corrupt_tar,
            None,
            100,
            1024 * 1024,
        )
        .is_err()
    );

    // 3. Helper writing a raw tar entry with an arbitrary header name (bypassing tar::Builder validation).
    let write_raw_name_tarball = |path: &Path, raw_name: &[u8]| {
        let f = fs::File::create(path).expect("create raw tar");
        let mut enc = flate2::write::GzEncoder::new(f, flate2::Compression::default());
        let mut hdr = tar::Header::new_gnu();
        hdr.set_entry_type(tar::EntryType::Regular);
        hdr.set_size(4);
        hdr.set_mode(0o644);
        hdr.as_mut_bytes()[..raw_name.len()].copy_from_slice(raw_name);
        hdr.set_cksum();
        use std::io::Write;
        enc.write_all(hdr.as_bytes()).expect("hdr");
        let mut data_block = [0u8; 512];
        data_block[..4].copy_from_slice(b"evil");
        enc.write_all(&data_block).expect("data");
        enc.write_all(&[0u8; 1024]).expect("eof");
        enc.finish().expect("finish gz");
    };

    let abs_tar = tmp.path().join("abs.tar.gz");
    write_raw_name_tarball(&abs_tar, b"/etc/passwd");
    assert!(
        super::super::verify::verify_run_bundle_tarball_with_limits(
            &abs_tar,
            None,
            100,
            1024 * 1024,
        )
        .expect_err("absolute path in tarball")
        .to_string()
        .contains("disallowed absolute path")
    );

    let parent_tar = tmp.path().join("parent.tar.gz");
    write_raw_name_tarball(&parent_tar, b"pkg/../../escape.txt");
    assert!(
        super::super::verify::verify_run_bundle_tarball_with_limits(
            &parent_tar,
            None,
            100,
            1024 * 1024,
        )
        .expect_err("parent traversal in tarball")
        .to_string()
        .contains("disallowed path traversal")
    );

    let dot_tar = tmp.path().join("dot.tar.gz");
    write_raw_name_tarball(&dot_tar, b"./dot.txt");
    assert!(
        super::super::verify::verify_run_bundle_tarball_with_limits(
            &dot_tar,
            None,
            100,
            1024 * 1024,
        )
        .expect_err("curdir traversal in tarball")
        .to_string()
        .contains("disallowed path traversal")
    );

    // 4. Single top-level regular file (top_dirs.len() == 1, candidate.is_dir() == false).
    let single_file_tar = tmp.path().join("single-file.tar.gz");
    {
        let f = fs::File::create(&single_file_tar).expect("create");
        let enc = flate2::write::GzEncoder::new(f, flate2::Compression::default());
        let mut builder = tar::Builder::new(enc);
        let data = b"hello";
        let mut hdr = tar::Header::new_gnu();
        hdr.set_size(data.len() as u64);
        hdr.set_mode(0o644);
        hdr.set_cksum();
        builder
            .append_data(&mut hdr, "lone.txt", &data[..])
            .expect("append");
        builder
            .into_inner()
            .expect("inner")
            .finish()
            .expect("finish");
    }
    assert!(
        super::super::verify::verify_run_bundle_tarball_with_limits(
            &single_file_tar,
            None,
            100,
            1024 * 1024,
        )
        .expect_err("single file tarball lacks SHA256SUMS")
        .to_string()
        .contains("missing SHA256SUMS")
    );

    // 5. Flat tarball (multiple top-level entries + explicit directory entries) verifies cleanly.
    let flat_tar = tmp.path().join("flat-bundle.tar.gz");
    {
        fn append_flat(
            builder: &mut tar::Builder<flate2::write::GzEncoder<fs::File>>,
            base: &Path,
            cur: &Path,
        ) {
            let mut entries: Vec<PathBuf> = fs::read_dir(cur)
                .expect("read_dir")
                .map(|e| e.expect("e").path())
                .collect();
            entries.sort();
            for p in entries {
                let rel = p.strip_prefix(base).expect("rel");
                if p.is_dir() {
                    builder.append_dir(rel, &p).expect("append dir");
                    append_flat(builder, base, &p);
                } else {
                    builder.append_path_with_name(&p, rel).expect("append file");
                }
            }
        }
        let f = fs::File::create(&flat_tar).expect("create flat tar");
        let enc = flate2::write::GzEncoder::new(f, flate2::Compression::default());
        let mut builder = tar::Builder::new(enc);
        append_flat(&mut builder, &out_dir, &out_dir);
        builder
            .into_inner()
            .expect("inner")
            .finish()
            .expect("finish");
    }
    let flat_report = verify_run_bundle_with_trust(&flat_tar, None, None)
        .expect("flat tarball with directory entries must verify");
    assert!(flat_report.verified);
    assert_eq!(flat_report.bundle_dir, flat_tar);

    // 6. Non-UTF-8 and unreadable .sha256 sidecar fail cleanly.
    let sidecar_sha = PathBuf::from(format!("{}.sha256", flat_tar.display()));
    fs::write(&sidecar_sha, [0xff, 0xfe, b'\n']).expect("non-utf8 sha");
    assert!(
        verify_run_bundle_with_trust(&flat_tar, None, None)
            .expect_err("non-utf8 tarball sha256")
            .to_string()
            .contains("non-UTF-8 checksum file")
    );
    #[cfg(unix)]
    if unsafe { libc::geteuid() } != 0 {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&sidecar_sha, fs::Permissions::from_mode(0o000)).expect("chmod");
        let unreadable = verify_run_bundle_with_trust(&flat_tar, None, None);
        let _ = fs::set_permissions(&sidecar_sha, fs::Permissions::from_mode(0o600));
        assert!(
            unreadable
                .expect_err("unreadable sidecar sha")
                .to_string()
                .contains("failed to read")
        );
    }
    fs::remove_file(&sidecar_sha).expect("rm sidecar");

    // 7. Mixed valid + invalid .sshsig in SIGNATURES/ succeeds when at least one matches anchor.
    let keypair = ssh_key::private::Ed25519Keypair::from_seed(&[33u8; 32]);
    let priv_key = ssh_key::PrivateKey::new(keypair.into(), "mixed@cluster").expect("priv");
    let pub_path = tmp.path().join("mixed.pub");
    fs::write(
        &pub_path,
        format!("{}\n", priv_key.public_key().to_openssh().expect("pub")),
    )
    .expect("write pub");
    let sums_bytes =
        fs::read(out_dir.join(super::super::allowlist::CHECKSUMS_FILE_NAME)).expect("read sums");
    let sig_dir = out_dir.join(crate::signing::SIGNATURES_DIR_NAME);
    fs::create_dir_all(&sig_dir).expect("mkdir sigs");
    let bad_pem = ssh_key::SshSig::sign(
        &priv_key,
        crate::trust::SignatureNamespace::BundleV1.as_str(),
        ssh_key::HashAlg::Sha512,
        b"tampered-bytes",
    )
    .expect("sign bad")
    .to_pem(ssh_key::LineEnding::LF)
    .expect("pem");
    let good_pem = ssh_key::SshSig::sign(
        &priv_key,
        crate::trust::SignatureNamespace::BundleV1.as_str(),
        ssh_key::HashAlg::Sha512,
        &sums_bytes,
    )
    .expect("sign good")
    .to_pem(ssh_key::LineEnding::LF)
    .expect("pem");
    fs::write(sig_dir.join("a-bad.sshsig"), bad_pem).expect("write bad");
    fs::write(sig_dir.join("b-good.sshsig"), good_pem).expect("write good");
    let verified = verify_run_bundle_with_trust(
        &out_dir,
        Some(pub_path.to_str().expect("utf8 pub path")),
        None,
    )
    .expect("one valid signature among two must satisfy anchor");
    let trust = verified.trust.expect("trust report");
    assert_eq!(
        trust.signature_status,
        crate::trust::SignatureStatus::Verified
    );
    assert_eq!(trust.author_signatures.len(), 2);
}
