use super::*;

#[test]
fn remote_comparison_detects_private_changes_without_returning_their_values() {
    let config = "services:\n  app:\n    command: [echo, private-canary]\n    environment:\n      LABEL: private-canary\n";
    let left = remote_comparison_yaml(config).unwrap();
    let right = remote_comparison_yaml(&config.replace("private-canary", "other-canary")).unwrap();
    assert!(!left.contains("private-canary"));
    let report =
        build_spec_diff_report("123", 1, Path::new("compose.yaml"), &left, &right).unwrap();
    assert_eq!(report.config_changes.len(), 2);
    let output = serde_json::to_string(&report).unwrap();
    assert!(!output.contains("canary"));
    assert!(!output.contains("#private-"));
    assert!(
        !build_spec_diff_report("123", 1, Path::new("compose.yaml"), &left, &left)
            .unwrap()
            .has_changes()
    );
}

#[test]
fn provenance_changes_reports_tool_git_and_image_deltas() {
    let tmp = tempfile::tempdir().expect("tmp");
    let mut left = local_diff_record(tmp.path(), "1", "name: x");
    let mut right = local_diff_record(tmp.path(), "2", "name: x");
    left.provenance = Some(JobProvenance {
        tool_version: "0.1.0".to_string(),
        git: Some(GitProvenance {
            sha: "aaa".to_string(),
            dirty: false,
            branch: Some("main".to_string()),
        }),
        image_refs: [("app".to_string(), "img:1".to_string())]
            .into_iter()
            .collect(),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::new(),
        source_content_hash: None,
        service_wraps: std::collections::BTreeMap::new(),
    });
    right.provenance = Some(JobProvenance {
        tool_version: "0.2.0".to_string(),
        git: Some(GitProvenance {
            sha: "bbb".to_string(),
            dirty: true,
            branch: Some("main".to_string()),
        }),
        image_refs: [("app".to_string(), "img:2".to_string())]
            .into_iter()
            .collect(),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::new(),
        source_content_hash: None,
        service_wraps: std::collections::BTreeMap::new(),
    });
    let changes = provenance_changes(&left, &right);
    let paths: Vec<&str> = changes.iter().map(|change| change.path.as_str()).collect();
    assert!(paths.contains(&"provenance.tool_version"));
    assert!(paths.contains(&"provenance.git.sha"));
    assert!(paths.contains(&"provenance.git.dirty"));
    assert!(paths.contains(&"provenance.image_refs.app"));
    // An identical field (branch) is not reported.
    assert!(!paths.contains(&"provenance.git.branch"));

    // Identical provenance yields no changes; one-sided Some/None does.
    right.provenance = left.provenance.clone();
    assert!(provenance_changes(&left, &right).is_empty());
    right.provenance = None;
    assert!(
        provenance_changes(&left, &right)
            .iter()
            .any(|change| change.path == "provenance.tool_version")
    );
}

#[test]
fn comparisons_keep_legacy_private_values_out_of_changes_and_matrix_cells() {
    let project = tempfile::tempdir().unwrap();
    let config = |secret: &str| {
        format!(
            concat!(
                "slurm:\n  mem: 64G\nservices:\n  api.worker:\n",
                "    command: [train, {}]\n    entrypoint: {}\n",
                "    environment:\n      LABEL: {}\n      TP_SIZE: 2\n",
            ),
            secret, secret, secret
        )
    };
    let first = config("private-canary-alpha");
    let second = config("private-canary-beta");
    let mut left = local_diff_record(project.path(), "111", &first);
    let right = local_diff_record(project.path(), "222", &second);
    left.provenance = Some(JobProvenance {
        tool_version: "test".into(),
        git: Some(GitProvenance {
            sha: "abc".into(),
            dirty: false,
            branch: Some("private-canary".into()),
        }),
        image_refs: BTreeMap::from([("app".into(), "docker://private-canary@registry/app".into())]),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::from([("hf://private-canary".into(), "digest".into())]),
        source_content_hash: None,
        service_wraps: std::collections::BTreeMap::new(),
    });
    for record in [&left, &right] {
        write_local_diff_record(
            record,
            r#"{"backend":"local","job_status":"COMPLETED","services":[]}"#,
        );
    }
    let pair = build_job_diff_report(&left, &right, &SchedulerOptions::default());
    let current =
        build_spec_diff_report("111", 0, Path::new("compose.yaml"), &first, &second).unwrap();
    let removed =
        build_spec_diff_report("111", 0, Path::new("compose.yaml"), &first, "services: {}")
            .unwrap();
    let matrix =
        build_job_matrix_report(&[left.clone(), right, left], &SchedulerOptions::default());
    for data in [
        serde_json::to_string(&pair),
        serde_json::to_string(&current),
        serde_json::to_string(&removed),
        serde_json::to_string(&matrix),
    ] {
        assert!(!data.unwrap().contains("private-canary"));
    }
    assert_eq!(current.config_changes, pair.config_changes);
    for field in ["command", "entrypoint", "environment.LABEL"] {
        let path = format!("services.api.worker.{field}");
        assert!(
            current
                .config_changes
                .iter()
                .any(|entry| entry.path == path)
        );
        let row = row_for(&matrix, &path).unwrap();
        assert_ne!(row.values[0], row.values[1]);
        assert_eq!(row.values[0], row.values[2]);
    }
    assert!(public_config_value(&["slurm", "mem"], "64G"));
    assert!(public_config_value(
        &["x-slurm", "job_name"],
        "s3-lmeval-40"
    ));
    assert!(public_config_value(&["slurm", "job_name"], "s3-lmeval-40"));
    assert!(!public_config_value(
        &["services", "app", "environment", "TP_SIZE"],
        "private-canary"
    ));
}

#[test]
fn diff_notes_malformed_config_snapshots_but_preserves_outcome_changes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let left = local_diff_record(tmpdir.path(), "111", "slurm: [not valid");
    let right = local_diff_record(
        tmpdir.path(),
        "222",
        "slurm:\n  time: 00:20:00\nservices:\n  app:\n    image: app.sqsh\n",
    );
    write_local_diff_record(
        &left,
        r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","completed_successfully":true,"last_exit_code":0}]}"#,
    );
    write_local_diff_record(
        &right,
        r#"{"backend":"local","job_status":"FAILED","job_exit_code":7,"services":[{"service_name":"app","last_exit_code":7}]}"#,
    );

    let report = build_job_diff_report(&left, &right, &SchedulerOptions::default());
    assert!(
        report
            .notes
            .iter()
            .any(|note| note.contains("config snapshot for job 111 could not be parsed"))
    );
    assert!(
        report
            .outcome_changes
            .iter()
            .any(|change| change.path == "scheduler.state")
    );
    assert!(
        report
            .outcome_changes
            .iter()
            .any(|change| change.path == "services.app.last_exit_code")
    );
}

#[test]
fn diff_first_failure_skips_services_stopped_on_purpose() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = "services:\n  app:\n    image: app.sqsh\n";
    let crashed = local_diff_record(tmpdir.path(), "111", snapshot);
    let stopped = local_diff_record(tmpdir.path(), "222", snapshot);
    write_local_diff_record(
        &crashed,
        r#"{"backend":"local","job_status":"FAILED","job_exit_code":143,"services":[{"service_name":"app","last_exit_code":143}]}"#,
    );
    // A companion stopped after a `complete_on` trigger exits 143 too.
    write_local_diff_record(
        &stopped,
        r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","last_exit_code":143,"stop_reason":"completed_trigger"}]}"#,
    );

    let report = build_job_diff_report(&crashed, &stopped, &SchedulerOptions::default());
    let crashed_failure = report.left.first_failure.expect("crashed service");
    assert_eq!(crashed_failure.service, "app");
    assert_eq!(crashed_failure.exit_code, 143);
    assert!(
        report.right.first_failure.is_none(),
        "a service stopped on purpose is not a failure: {:?}",
        report.right.first_failure
    );
}

#[test]
fn diff_json_values_reports_nested_changes() {
    let left =
        serde_json::json!({"slurm": {"time": "00:10:00"}, "services": {"app": {"image": "a"}}});
    let right =
        serde_json::json!({"slurm": {"time": "00:20:00"}, "services": {"app": {"image": "b"}}});
    let changes = resource_changes(&left, &right);
    assert!(changes.iter().any(|change| change.path == "slurm.time"));
    assert!(
        changes
            .iter()
            .any(|change| change.path == "services.app.image")
    );
}

#[test]
fn diff_resource_changes_reports_reservation_and_licenses() {
    let left = serde_json::json!({
        "slurm": {"reservation": "maint_2026", "licenses": "ansys:2"}
    });
    let right = serde_json::json!({
        "slurm": {"reservation": "maint_2027", "licenses": "ansys:4,comsol:1"}
    });
    let changes = resource_changes(&left, &right);
    assert!(changes.iter().any(|change| {
        change.path == "slurm.reservation"
            && change.left.as_deref() == Some("maint_2026")
            && change.right.as_deref() == Some("maint_2027")
    }));
    assert!(changes.iter().any(|change| {
        change.path == "slurm.licenses"
            && change.left.as_deref() == Some("ansys:2")
            && change.right.as_deref() == Some("ansys:4,comsol:1")
    }));
}

#[test]
fn diff_resource_changes_reports_requeue_and_signal_updates() {
    let left = serde_json::json!({
        "slurm": {"requeue": false, "signal": {"name": "USR1", "at": 60}}
    });
    let right = serde_json::json!({
        "slurm": {"requeue": true, "signal": {"name": "USR1", "at": 120}}
    });
    let changes = resource_changes(&left, &right);
    assert!(changes.iter().any(|change| {
        change.path == "slurm.requeue"
            && change.left.as_deref() == Some("false")
            && change.right.as_deref() == Some("true")
    }));
    assert!(changes.iter().any(|change| change.path == "slurm.signal"));
}

#[test]
fn diff_resource_changes_reports_added_and_removed_services() {
    let left = serde_json::json!({
        "services": {
            "app": {"image": "app:1"},
            "sidecar": {"image": "sidecar:1"}
        }
    });
    let right = serde_json::json!({
        "services": {
            "app": {"image": "app:1"},
            "worker": {"image": "worker:1"}
        }
    });

    let changes = resource_changes(&left, &right);
    assert!(changes.iter().any(|change| {
        change.path == "services.worker.image"
            && change.left.is_none()
            && change.right.as_deref() == Some("worker:1")
    }));
    assert!(changes.iter().any(|change| {
        change.path == "services.sidecar.image"
            && change.left.as_deref() == Some("sidecar:1")
            && change.right.is_none()
    }));
}

#[test]
fn diff_uses_resolved_records_when_metadata_and_scheduler_are_unavailable() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut left = local_diff_record(
        tmpdir.path(),
        "111",
        "slurm:\n  time: 00:10:00\nservices:\n  app:\n    image: app.sqsh\n",
    );
    left.backend = SubmissionBackend::Slurm;
    let mut right = local_diff_record(
        tmpdir.path(),
        "222",
        "slurm:\n  time: 00:20:00\nservices:\n  app:\n    image: app.sqsh\n",
    );
    right.backend = SubmissionBackend::Slurm;
    fs::write(
        &left.compose_file,
        "services:\n  app:\n    image: app.sqsh\n",
    )
    .expect("compose");

    let report = build_job_diff_report(
        &left,
        &right,
        &SchedulerOptions {
            squeue_bin: "/definitely/not/squeue".into(),
            sacct_bin: "/definitely/not/sacct".into(),
        },
    );

    // The caller already supplied both records. No second metadata lookup
    // should discard the per-service state when jobs/*.json is absent.
    assert!(report.left.scheduler_state.is_some());
    assert!(report.right.scheduler_state.is_some());
    assert_eq!(report.left.services[0].service_name, "app");
    assert_eq!(report.right.services[0].service_name, "app");
    assert!(
        report
            .resource_changes
            .iter()
            .any(|change| change.path == "slurm.time")
    );
}

#[test]
fn collapse_identical_detects_uniform_and_mixed_cells() {
    assert!(collapse_identical(&[]));
    assert!(collapse_identical(&[Some("a".to_string())]));
    assert!(collapse_identical(&[
        Some("a".to_string()),
        Some("a".to_string()),
    ]));
    assert!(collapse_identical(&[None, None]));
    assert!(!collapse_identical(&[
        Some("a".to_string()),
        Some("b".to_string()),
    ]));
    assert!(!collapse_identical(&[Some("a".to_string()), None]));
}

#[test]
fn matrix_keeps_differing_rows_and_collapses_identical_ones() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // Same partition across all three; differing time and per-service image.
    let records: Vec<SubmissionRecord> = ["1", "2", "3"]
        .into_iter()
        .enumerate()
        .map(|(index, job_id)| {
            let time = format!("00:1{index}:00");
            let image = format!("app:{index}");
            let record = local_diff_record(
                tmpdir.path(),
                job_id,
                &format!(
                    "slurm:\n  partition: gpu\n  time: {time}\nservices:\n  app:\n    image: {image}\n",
                ),
            );
            write_local_diff_record(
                &record,
                r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","completed_successfully":true,"last_exit_code":0}]}"#,
            );
            record
        })
        .collect();

    let report = build_job_matrix_report(&records, &SchedulerOptions::default());
    assert_eq!(report.runs.len(), 3);
    assert_eq!(
        report
            .runs
            .iter()
            .map(|run| run.job_id.as_str())
            .collect::<Vec<_>>(),
        ["1", "2", "3"]
    );

    // Differing fields are kept, one positionally-aligned cell per run.
    let time_row = row_for(&report, "slurm.time").expect("time row present");
    assert_eq!(time_row.section, "resources");
    assert_eq!(
        time_row.values,
        vec![
            Some("00:10:00".to_string()),
            Some("00:11:00".to_string()),
            Some("00:12:00".to_string()),
        ]
    );
    let image_row = row_for(&report, "services.app.image").expect("image row present");
    assert_eq!(
        image_row.values,
        vec![
            Some("app:0".to_string()),
            Some("app:1".to_string()),
            Some("app:2".to_string()),
        ]
    );

    // An identical field (partition) is collapsed (no row).
    assert!(row_for(&report, "slurm.partition").is_none());
}

#[test]
fn matrix_two_records_matches_pairwise_resource_and_config_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let left = local_diff_record(
        tmpdir.path(),
        "111",
        "slurm:\n  time: 00:10:00\nservices:\n  app:\n    image: app.sqsh\n    command: train\n    environment:\n      BATCH_SIZE: \"32\"\n",
    );
    let right = local_diff_record(
        tmpdir.path(),
        "222",
        "slurm:\n  time: 00:20:00\nservices:\n  app:\n    image: app.sqsh\n    command: eval\n    environment:\n      BATCH_SIZE: \"64\"\n",
    );
    write_local_diff_record(
        &left,
        r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","completed_successfully":true,"last_exit_code":0}]}"#,
    );
    write_local_diff_record(
        &right,
        r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","completed_successfully":true,"last_exit_code":0}]}"#,
    );

    let pairwise = build_job_diff_report(&left, &right, &SchedulerOptions::default());
    let matrix =
        build_job_matrix_report(&[left.clone(), right.clone()], &SchedulerOptions::default());

    // The resource paths the matrix surfaces match the pairwise diff exactly.
    let pairwise_resource: BTreeSet<&str> = pairwise
        .resource_changes
        .iter()
        .map(|change| change.path.as_str())
        .collect();
    let matrix_resource: BTreeSet<&str> = matrix
        .rows
        .iter()
        .filter(|row| row.section == "resources")
        .map(|row| row.path.as_str())
        .collect();
    assert_eq!(pairwise_resource, matrix_resource);

    // Matrix config rows are deduplicated against resource rows so resource
    // keys are never double-counted as candidate factors, while the union of
    // resource + config rows covers all pairwise config changes.
    let pairwise_config: BTreeSet<&str> = pairwise
        .config_changes
        .iter()
        .map(|change| change.path.as_str())
        .collect();
    let matrix_config: BTreeSet<&str> = matrix
        .rows
        .iter()
        .filter(|row| row.section == "config")
        .map(|row| row.path.as_str())
        .collect();
    assert!(matrix_config.is_disjoint(&matrix_resource));
    assert_eq!(
        matrix_config,
        BTreeSet::from(["services.app.environment.BATCH_SIZE"])
    );
    let union: BTreeSet<&str> = matrix_resource.union(&matrix_config).copied().collect();
    assert_eq!(union, pairwise_config);
}

#[test]
fn matrix_surfaces_provenance_rows_when_git_sha_differs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut first = local_diff_record(tmpdir.path(), "1", "name: x");
    let mut second = local_diff_record(tmpdir.path(), "2", "name: x");
    let mut third = local_diff_record(tmpdir.path(), "3", "name: x");
    let provenance = |sha: &str, tool: &str| {
        Some(JobProvenance {
            tool_version: tool.to_string(),
            git: Some(GitProvenance {
                sha: sha.to_string(),
                dirty: false,
                branch: Some("main".to_string()),
            }),
            image_refs: [("app".to_string(), "img:1".to_string())]
                .into_iter()
                .collect(),
            image_digests: BTreeMap::new(),
            staged_inputs: BTreeMap::new(),
            source_content_hash: None,
            service_wraps: std::collections::BTreeMap::new(),
        })
    };
    first.provenance = provenance("aaa", "0.1.0");
    second.provenance = provenance("bbb", "0.1.0");
    third.provenance = provenance("ccc", "0.1.0");
    for record in [&first, &second, &third] {
        write_local_diff_record(
            record,
            r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","completed_successfully":true,"last_exit_code":0}]}"#,
        );
    }

    let report = build_job_matrix_report(&[first, second, third], &SchedulerOptions::default());
    let sha_row = row_for(&report, "provenance.git.sha").expect("git sha row");
    assert_eq!(sha_row.section, "provenance");
    assert_eq!(
        sha_row.values,
        vec![
            Some("aaa".to_string()),
            Some("bbb".to_string()),
            Some("ccc".to_string()),
        ]
    );
    // tool_version is identical across all runs -> collapsed.
    assert!(row_for(&report, "provenance.tool_version").is_none());
    // git.branch identical -> collapsed; image refs identical -> collapsed.
    assert!(row_for(&report, "provenance.git.branch").is_none());
    assert!(row_for(&report, "provenance.image_refs.app").is_none());
    // The differing-commit note is surfaced.
    assert!(
        report
            .notes
            .iter()
            .any(|note| note == "jobs were built from different commits")
    );
}

#[test]
fn spec_diff_reports_nested_config_and_resource_changes() {
    let snapshot = "slurm:\n  time: \"00:10:00\"\nservices:\n  app:\n    image: app:1\n    environment:\n      LEARNING_RATE: \"0.001\"\n";
    let current = "slurm:\n  time: \"00:10:00\"\nservices:\n  app:\n    image: app:2\n    environment:\n      LEARNING_RATE: \"0.002\"\n";
    let report = build_spec_diff_report("12345", 100, Path::new("compose.yaml"), snapshot, current)
        .expect("report");
    assert_eq!(report.job_id, "12345");
    assert_eq!(report.submitted_at, 100);
    assert!(report.has_changes());
    // A nested value change is keyed by its dotted path; left is the past
    // run's snapshot, right is the current spec.
    assert!(report.config_changes.iter().any(|change| {
        change.path == "services.app.environment.LEARNING_RATE"
            && change.left.as_deref() == Some("0.001")
            && change.right.as_deref() == Some("0.002")
    }));
    // The image change is surfaced both in the resource projection and in
    // the full config diff; the unchanged time field is not.
    assert!(
        report
            .resource_changes
            .iter()
            .any(|change| change.path == "services.app.image")
    );
    assert!(
        report
            .config_changes
            .iter()
            .any(|change| change.path == "services.app.image")
    );
    assert!(
        !report
            .resource_changes
            .iter()
            .any(|change| change.path == "slurm.time")
    );
}

#[test]
fn spec_diff_identical_inputs_yield_empty_report() {
    let yaml = "slurm:\n  time: \"00:10:00\"\nservices:\n  app:\n    image: app:1\n";
    let report =
        build_spec_diff_report("1", 1, Path::new("compose.yaml"), yaml, yaml).expect("report");
    assert!(report.config_changes.is_empty());
    assert!(report.resource_changes.is_empty());
    assert!(!report.has_changes());
    assert!(report.notes.is_empty());
}

#[test]
fn spec_diff_malformed_snapshot_yaml_is_an_error() {
    let err = build_spec_diff_report(
        "9",
        1,
        Path::new("compose.yaml"),
        "slurm: [not valid",
        "services: {}",
    )
    .expect_err("malformed snapshot must fail");
    assert!(
        err.to_string()
            .contains("config snapshot for job 9 could not be parsed"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn spec_diff_notes_redacted_values_on_either_side() {
    let snapshot = "services:\n  app:\n    environment:\n      API_TOKEN: \"<redacted>\"\n";
    let current = "services:\n  app:\n    environment:\n      API_TOKEN: \"<redacted>\"\n";
    let report = build_spec_diff_report("7", 1, Path::new("compose.yaml"), snapshot, current)
        .expect("report");
    // Both sides read `<redacted>`, so a changed secret is invisible; the
    // report says so explicitly.
    assert!(!report.has_changes());
    assert!(
        report
            .notes
            .iter()
            .any(|note| note.contains("secret values are redacted on both sides"))
    );
}

#[test]
fn matrix_preserves_dotted_service_names_and_source_content_hash() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut left = local_diff_record(
        tmpdir.path(),
        "101",
        "services:\n  api.worker-1:\n    image: app:1\n",
    );
    left.provenance = Some(crate::job::JobProvenance {
        tool_version: "0.2.4".into(),
        git: None,
        image_refs: BTreeMap::new(),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::new(),
        source_content_hash: Some("sha256:aaa".into()),
        service_wraps: std::collections::BTreeMap::new(),
    });
    let mut right = local_diff_record(
        tmpdir.path(),
        "102",
        "services:\n  api.worker-1:\n    image: app:2\n",
    );
    right.provenance = Some(crate::job::JobProvenance {
        tool_version: "0.2.4".into(),
        git: None,
        image_refs: BTreeMap::new(),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::new(),
        source_content_hash: Some("sha256:bbb".into()),
        service_wraps: std::collections::BTreeMap::new(),
    });

    let report = build_job_matrix_report(
        &[left, right],
        &SchedulerOptions {
            squeue_bin: "/definitely/not/squeue".into(),
            sacct_bin: "/definitely/not/sacct".into(),
        },
    );
    let image_row =
        row_for(&report, "services.api.worker-1.image").expect("dotted service image row");
    assert_eq!(
        image_row.values,
        vec![Some("app:1".to_string()), Some("app:2".to_string())]
    );
    let hash_row =
        row_for(&report, "provenance.source_content_hash").expect("source_content_hash row");
    assert_eq!(
        hash_row.values,
        vec![
            Some("sha256:aaa".to_string()),
            Some("sha256:bbb".to_string())
        ]
    );
}
