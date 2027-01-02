
use std::fs;

use super::*;

#[cfg(unix)]
#[test]
fn down_runs_scancel_when_local_state_is_terminal_but_slurm_reports_pending() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let compose = root.join("compose.yaml");
    fs::write(
            &compose,
            format!(
                "name: requeue-down\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                root.join("cache").display()
            ),
        )
        .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = hpc_compose::job::repository::build_submission_record(
        &compose,
        root,
        &root.join("hpc-compose.sbatch"),
        &plan,
        "88001",
    )
    .expect("record");
    hpc_compose::job::repository::write_submission_record(&record).expect("write record");
    let state_path = hpc_compose::job::repository::state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir state");
    fs::write(&state_path, r#"{"job_status":"COMPLETED"}"#).expect("write terminal state");

    let scancel_log = root.join("scancel.log");
    let scancel_bin = root.join("fake-scancel");
    let squeue_bin = root.join("fake-squeue");
    let sacct_bin = root.join("fake-sacct");
    fs::write(
        &scancel_bin,
        format!("#!/bin/sh\necho \"$*\" >> '{}'\n", scancel_log.display()),
    )
    .expect("write scancel");
    fs::write(&squeue_bin, "#!/bin/sh\necho 'PENDING'\n").expect("write squeue");
    fs::write(&sacct_bin, "#!/bin/sh\nexit 0\n").expect("write sacct");
    for bin in [&scancel_bin, &squeue_bin, &sacct_bin] {
        let mut perms = fs::metadata(bin).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(bin, perms).expect("chmod");
    }

    let context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
        cwd: root.to_path_buf(),
        profile: None,
        settings_file: None,
        compose_file_override: Some(compose.clone()),
        binary_overrides: hpc_compose::context::BinaryOverrides {
            scancel: Some(scancel_bin.display().to_string()),
            squeue: Some(squeue_bin.display().to_string()),
            sacct: Some(sacct_bin.display().to_string()),
            ..Default::default()
        },
        huggingface_cli_bin: None,
    })
    .expect("resolve");

    let target = CancelTarget::resolve(&context, Some("88001")).expect("target");
    let details =
        cancel_confirmation_details(&target, CancelMode::Teardown, TeardownOptions::default());
    assert!(
        details.iter().any(|line| line.contains("scancel 88001")),
        "Slurm teardown preview must not skip scancel based solely on local state.json: {details:?}"
    );

    cancel(
        context,
        target,
        CancelMode::Teardown,
        TeardownOptions::default(),
        Some(OutputFormat::Json),
        true,
    )
    .expect("down succeeds");
    assert_eq!(
        fs::read_to_string(&scancel_log)
            .expect("scancel invoked")
            .trim(),
        "88001",
        "down must invoke scancel when Slurm still reports PENDING despite terminal state.json"
    );
}

#[test]
fn requeueable_and_cancelled_records_do_not_bypass_scheduler_via_local_terminal_shortcuts() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let compose = root.join("compose.yaml");
    fs::write(
            &compose,
            format!(
                "name: requeue-cache\nslurm:\n  requeue: true\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                root.join("cache").display()
            ),
        )
        .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

    let write_brief = |dir: &Path, job_id: &str, state: &str| {
        let brief = CachedInventoryBrief {
            schema_version: BRIEF_CACHE_SCHEMA_VERSION,
            job_id: job_id.to_string(),
            scheduler_state: state.to_string(),
            scheduler_terminal: true,
            attention: hpc_compose::job::AttentionSummary::default(),
            freshness: hpc_compose::job::FreshnessSummary::default(),
            display_name: None,
            active_phase: None,
            wall_elapsed_seconds: None,
            wall_limit_seconds: None,
            services: Vec::new(),
            telemetry: None,
            failure: None,
        };
        fs::write(
            dir.join(BRIEF_CACHE_FILE_NAME),
            serde_json::to_vec(&brief).expect("serialize brief"),
        )
        .expect("write brief");
    };

    // Control record: ordinary COMPLETED Slurm job DOES use cached brief.
    let control_rec = hpc_compose::job::repository::build_submission_record_with_options(
        &compose,
        root,
        &root.join("control.sbatch"),
        &plan,
        "88009",
        &hpc_compose::job::repository::SubmissionRecordBuildOptions {
            config_snapshot_yaml: Some("slurm:\n  nodes: 1\n".to_string()),
            ..Default::default()
        },
    )
    .expect("control record");
    hpc_compose::job::repository::write_submission_record(&control_rec).expect("write control");
    let control_root = runtime_job_root_for_record(&control_rec);
    fs::create_dir_all(&control_root).expect("control root");
    fs::write(
        control_root.join("state.json"),
        r#"{"job_status":"COMPLETED"}"#,
    )
    .expect("control state");
    write_brief(&control_root, "88009", "COMPLETED");

    // Record 1: slurm.requeue: true with terminal state.json and pre-planted brief.json.
    let requeue_rec = hpc_compose::job::repository::build_submission_record_with_options(
        &compose,
        root,
        &root.join("requeue.sbatch"),
        &plan,
        "88010",
        &hpc_compose::job::repository::SubmissionRecordBuildOptions {
            config_snapshot_yaml: Some("slurm:\n  requeue: true\n".to_string()),
            ..Default::default()
        },
    )
    .expect("requeue record");
    hpc_compose::job::repository::write_submission_record(&requeue_rec).expect("write rec 1");
    let rec1_root = runtime_job_root_for_record(&requeue_rec);
    fs::create_dir_all(&rec1_root).expect("rec1 root");
    fs::write(
        rec1_root.join("state.json"),
        r#"{"job_status":"COMPLETED"}"#,
    )
    .expect("rec1 state");
    write_brief(&rec1_root, "88010", "COMPLETED");

    // Record 2: non-requeue record whose local state.json says CANCELLED and brief says PREEMPTED.
    let cancelled_rec = hpc_compose::job::repository::build_submission_record_with_options(
        &compose,
        root,
        &root.join("cancelled.sbatch"),
        &plan,
        "88011",
        &hpc_compose::job::repository::SubmissionRecordBuildOptions {
            config_snapshot_yaml: Some("slurm:\n  nodes: 1\n".to_string()),
            ..Default::default()
        },
    )
    .expect("cancelled record");
    hpc_compose::job::repository::write_submission_record(&cancelled_rec).expect("write rec 2");
    let rec2_root = runtime_job_root_for_record(&cancelled_rec);
    fs::create_dir_all(&rec2_root).expect("rec2 root");
    fs::write(
        rec2_root.join("state.json"),
        r#"{"job_status":"CANCELLED"}"#,
    )
    .expect("rec2 state");
    write_brief(&rec2_root, "88011", "PREEMPTED");

    let scan =
        hpc_compose::job::repository::scan_job_inventory(root, false).expect("scan inventory");
    let control = scan
        .jobs
        .iter()
        .find(|e| e.job_id == "88009")
        .expect("entry 88009");
    let entry1 = scan
        .jobs
        .iter()
        .find(|e| e.job_id == "88010")
        .expect("entry 88010");
    let entry2 = scan
        .jobs
        .iter()
        .find(|e| e.job_id == "88011")
        .expect("entry 88011");

    assert!(
        try_load_cached_terminal_brief(control).is_some(),
        "control COMPLETED record must load valid cached brief"
    );
    assert!(
        entry_is_locally_known_terminal(control),
        "control COMPLETED record is locally known terminal"
    );
    assert!(
        try_load_cached_terminal_brief(entry1).is_none(),
        "requeue-enabled record must not trust cached terminal brief"
    );
    assert!(
        !entry_is_locally_known_terminal(entry1),
        "requeue-enabled record must not be marked locally terminal without probing Slurm"
    );
    assert!(
        try_load_cached_terminal_brief(entry2).is_none(),
        "PREEMPTED cached brief must not bypass scheduler probe"
    );
    assert!(
        !entry_is_locally_known_terminal(entry2),
        "CANCELLED local state must not bypass scheduler probe"
    );
}

#[test]
fn auto_export_and_graceful_control_helpers_cover_error_and_fallback_paths() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let img = root.join("app.sqsh");
    fs::write(&img, b"sqsh").expect("img");
    let compose = root.join("compose.yaml");
    fs::write(
            &compose,
            format!(
                "version: \"2\"\nname: cancel-unit\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
                root.join("cache").display(),
                img.display()
            ),
        )
        .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let slurm_rec = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("job.sbatch"),
        &plan,
        "77702",
        SubmissionBackend::Slurm,
    )
    .expect("slurm rec");

    assert_eq!(
        maybe_auto_export_artifacts(None, false, false).expect("none ok"),
        None
    );
    let blocker = root.join("export-blocker");
    fs::write(&blocker, b"not-a-dir").expect("blocker");
    let mut export_rec = slurm_rec.clone();
    export_rec.artifact_export_dir = Some(blocker.join("sub").display().to_string());
    let manifest_path = hpc_compose::job::archives::artifact_manifest_path_for_record(&export_rec);
    fs::create_dir_all(manifest_path.parent().expect("manifest dir")).expect("mkdir");
    fs::write(&manifest_path, "{}").expect("dummy manifest");
    let err = maybe_auto_export_artifacts(Some(&export_rec), false, false)
        .expect_err("export under file blocker must fail");
    assert!(
        err.to_string().contains("failed to auto-export artifacts"),
        "{err:#}"
    );

    let mut bad_yaml_rec = slurm_rec;
    bad_yaml_rec.config_snapshot_yaml = Some(":::not: [valid yaml".into());
    assert!(!snapshot_enables_requeue(&bad_yaml_rec));

    let ctrl_dir = root.join("ctrl");
    fs::create_dir_all(&ctrl_dir).expect("ctrl");
    fs::write(ctrl_dir.join("stopped"), "exit_code=0\n").expect("stopped");
    assert!(crate::runtime_control::stopped_marker_completed(
        &ctrl_dir,
        "req-unmatched",
        false
    ));
    assert!(!crate::runtime_control::stopped_marker_completed(
        &ctrl_dir,
        "req-unmatched",
        true
    ));
}
