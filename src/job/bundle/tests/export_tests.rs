use super::*;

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
