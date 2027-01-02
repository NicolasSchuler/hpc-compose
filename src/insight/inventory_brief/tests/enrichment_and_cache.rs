use super::*;

#[test]
fn tail_reader_drops_the_cut_first_line_and_event_links_are_compact() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let path = tmp.path().join("log");
    fs::write(&path, "first line\nsecond\nthird\n").expect("write");
    assert_eq!(
        read_tail_lines(&path, 1024),
        vec!["first line", "second", "third"]
    );
    assert_eq!(read_tail_lines(&path, 10), vec!["third"]);
    assert!(read_tail_lines(&tmp.path().join("missing"), 1024).is_empty());

    fs::write(
        &path,
        "ok\n\u{1b}[31mERROR\u{1b}[0m disk full\nwarning: retry\n",
    )
    .expect("write");
    assert_eq!(last_error_line(&path).as_deref(), Some("ERROR disk full"));

    let event: crate::job::observations::JobEvent = serde_json::from_value(serde_json::json!({
        "seq": 4,
        "ts_unix": 1_372,
        "kind": "service.exited",
        "service": "api",
        "exit_code": 137,
        "node": "node02",
    }))
    .expect("event");
    assert_eq!(
        format_event_link(&event, Some(1_000)),
        "+6m 12s service.exited api exit=137 on node02"
    );
    assert_eq!(
        format_event_link(&event, Some(1_372)),
        "+0s service.exited api exit=137 on node02"
    );
    let later = crate::job::observations::JobEvent {
        ts_unix: 1_000 + 5_916,
        ..event.clone()
    };
    assert_eq!(
        format_event_link(&later, Some(1_000)),
        "+1h 38m service.exited api exit=137 on node02"
    );
    assert_eq!(
        format_event_link(&event, None),
        "service.exited api exit=137 on node02"
    );
}

/// A status snapshot with one service, for [`wall_elapsed_seconds`].
fn wall_time_snapshot(
    state: &str,
    terminal: bool,
    job_started_at_unix: Option<u64>,
    service_started_at: Option<u64>,
    service_finished_at: Option<u64>,
) -> crate::job::observations::StatusSnapshot {
    let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "job_id": "5",
        "submitted_at": 400,
        "compose_file": "/tmp/compose.yaml",
        "submit_dir": "/tmp",
        "script_path": "/tmp/job.sbatch",
        "cache_dir": "/tmp/cache",
        "batch_log": "/tmp/batch.out",
        "service_logs": {}
    }))
    .expect("record");
    let service: crate::job::observations::PsServiceRow =
        serde_json::from_value(serde_json::json!({
            "service_name": "api",
            "path": "/tmp/api.log",
            "present": true,
            "updated_at": null,
            "updated_age_seconds": null,
            "started_at": service_started_at,
            "finished_at": service_finished_at,
        }))
        .expect("service row");
    crate::job::observations::StatusSnapshot {
        scheduler: crate::job::observations::SchedulerStatus {
            state: state.into(),
            source: crate::job::repository::SchedulerSource::Squeue,
            terminal,
            failed: false,
            detail: None,
        },
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: PathBuf::from("/tmp/logs"),
        batch_log: crate::job::observations::BatchLogStatus {
            path: record.batch_log.clone(),
            present: false,
            updated_at: None,
            updated_age_seconds: None,
        },
        record,
        services: vec![service],
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix,
    }
}

#[test]
fn wall_elapsed_counts_from_the_resolved_job_start_and_never_while_queued() {
    use crate::job::observations::ServiceRuntimeStateFile;

    // Running: the snapshot's resolved start wins over the supervisor's
    // own start and over service starts; submission time is never used.
    let running = wall_time_snapshot("RUNNING", false, Some(1_000), Some(1_040), None);
    let supervisor = ServiceRuntimeStateFile {
        job_started_at: Some(1_030),
        ..Default::default()
    };
    assert_eq!(wall_elapsed_seconds(&running, None, 1_600), Some(600));
    assert_eq!(
        wall_elapsed_seconds(&running, Some(&supervisor), 1_600),
        Some(600)
    );

    // No resolved start: the earliest service start.
    let from_service = wall_time_snapshot("RUNNING", false, None, Some(1_040), None);
    assert_eq!(wall_elapsed_seconds(&from_service, None, 1_600), Some(560));

    // Queued again after a requeue: starts left over from the earlier
    // attempt are not counted.
    for state in ["PENDING", "CONFIGURING"] {
        let queued = wall_time_snapshot(state, false, None, Some(1_040), None);
        assert_eq!(
            wall_elapsed_seconds(&queued, Some(&supervisor), 1_600),
            None
        );
    }

    // Finished: ends at the supervisor's finish, else the latest service
    // finish, never at `now`.
    let finished = wall_time_snapshot("COMPLETED", true, Some(1_000), Some(1_040), Some(1_300));
    let finished_supervisor = ServiceRuntimeStateFile {
        job_finished_at: Some(1_320),
        ..Default::default()
    };
    assert_eq!(
        wall_elapsed_seconds(&finished, Some(&finished_supervisor), 9_999),
        Some(320)
    );
    assert_eq!(wall_elapsed_seconds(&finished, None, 9_999), Some(300));

    // Nothing recorded at all.
    let unknown = wall_time_snapshot("RUNNING", false, None, None, None);
    assert_eq!(wall_elapsed_seconds(&unknown, None, 1_600), None);
}

#[test]
fn last_error_line_scrubs_credentials_tokens_dsns_and_sensitive_env_values() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let path = tmp.path().join("trainer.log");
    fs::write(
        &path,
        "INFO started\n\
         ERROR auth failed with Authorization: Bearer super_secret_token_98765 \
         dsn=postgres://admin:s3cr3tpass@db.example.org:5432/app \
         API_KEY=my_live_api_key_value_12345\n",
    )
    .expect("write log");
    let line = last_error_line(&path).expect("error line");
    assert!(line.starts_with("ERROR auth failed"), "{line}");
    assert!(!line.contains("super_secret_token_98765"), "{line}");
    assert!(!line.contains("s3cr3tpass"), "{line}");
    assert!(!line.contains("my_live_api_key_value_12345"), "{line}");
    assert!(line.contains("<redacted>"), "{line}");
}

#[test]
fn read_tail_lines_skips_directories_and_fifos_without_blocking() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    assert!(read_tail_lines(tmp.path(), 1024).is_empty());

    #[cfg(unix)]
    {
        use std::ffi::CString;
        let fifo = tmp.path().join("hang.fifo");
        let c_path = CString::new(fifo.to_str().expect("utf8 fifo path")).expect("cstr");
        let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo should succeed");
        // Opening a FIFO with no writer would block indefinitely unless
        // `read_tail_lines` verifies `meta.is_file()` first.
        assert!(read_tail_lines(&fifo, 1024).is_empty());
        assert!(last_error_line(&fifo).is_none());
    }
}

#[test]
fn coverage_uptime_penalizes_sampler_stalls_using_credited_seconds() {
    let gpu = vec![
        sampler_gpu_row(5, "node01", 0, 80),
        sampler_gpu_row(10, "node01", 0, 80),
        sampler_gpu_row(610, "node01", 0, 80),
        sampler_gpu_row(615, "node01", 0, 80),
    ];
    // Four "complete" coverage ticks spanning a 10-minute (600 s) stall
    // with a 5 s sampler interval: only 5 s may be credited to the tick
    // before the stall, never the entire 600 s unobserved stretch.
    let coverage = vec![
        serde_json::json!({"ts": 1005, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
        serde_json::json!({"ts": 1010, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
        serde_json::json!({"ts": 1610, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
        serde_json::json!({"ts": 1615, "collector": "gpu", "expected_nodes": 1, "observed_nodes": 1, "degraded": false}).to_string(),
    ];
    let brief = telemetry_brief_from_lines(&gpu, &[], &coverage, 1, Some(5)).expect("brief");
    let uptime = brief.telemetry_uptime_pct.expect("uptime");
    // Credited observed = 5 + 5 + 5 + 5 = 20 s out of 5 + 600 + 5 + 5 = 615 s (~3.25%).
    assert!(
        uptime < 5.0 && uptime > 2.0,
        "10-minute stall must not be counted as 100% uptime; got {uptime}%"
    );
}

#[test]
fn enrich_inventory_caches_terminal_brief_and_skips_scheduler_on_repeat_poll() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = tmp.path().join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: brief-demo\nslurm:\n  nodes: 2\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, ok]\n",
            tmp.path().join("cache").display()
        ),
    )
    .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let snapshot_yaml = Some(
        "name: brief-demo\nslurm:\n  nodes: 2\nservices:\n  app:\n    image: alpine:3.20\n"
            .to_string(),
    );
    let mut finished = crate::job::repository::build_submission_record_with_options(
        &compose,
        tmp.path(),
        &tmp.path().join("hpc-compose.sbatch"),
        &plan,
        "77001",
        &crate::job::repository::SubmissionRecordBuildOptions {
            config_snapshot_yaml: snapshot_yaml.clone(),
            ..Default::default()
        },
    )
    .expect("build finished");
    finished.submitted_at = 1_700_000_000;
    let mut active = crate::job::repository::build_submission_record_with_options(
        &compose,
        tmp.path(),
        &tmp.path().join("hpc-compose.sbatch"),
        &plan,
        "77002",
        &crate::job::repository::SubmissionRecordBuildOptions {
            config_snapshot_yaml: snapshot_yaml,
            ..Default::default()
        },
    )
    .expect("build active");
    active.submitted_at = 1_700_000_100;

    fs::create_dir_all(runtime_job_root_for_record(&finished)).expect("finished runtime dir");
    fs::create_dir_all(runtime_job_root_for_record(&active)).expect("active runtime dir");
    crate::job::repository::write_submission_record(&finished).expect("write finished");
    crate::job::repository::write_submission_record(&active).expect("write active");

    let squeue_log = tmp.path().join("squeue.log");
    let sacct_log = tmp.path().join("sacct.log");
    let squeue_bin = tmp.path().join("fake-squeue");
    let sacct_bin = tmp.path().join("fake-sacct");
    fs::write(
        &squeue_bin,
        format!(
            "#!/bin/sh\necho \"$*\" >> '{}'\necho '77002|RUNNING|None|N/A'\n",
            squeue_log.display()
        ),
    )
    .expect("write squeue");
    fs::write(
        &sacct_bin,
        format!(
            "#!/bin/sh\necho \"$*\" >> '{}'\necho '77001|COMPLETED|0:0'\n",
            sacct_log.display()
        ),
    )
    .expect("write sacct");
    for bin in [&squeue_bin, &sacct_bin] {
        let mut perms = fs::metadata(bin).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(bin, perms).expect("chmod");
    }
    let scheduler_opts = SchedulerOptions {
        squeue_bin: squeue_bin.display().to_string(),
        sacct_bin: sacct_bin.display().to_string(),
    };

    // First poll queries both IDs and caches `.hpc-compose/77001/brief.json`.
    let mut scan1 = crate::job::repository::scan_job_inventory(tmp.path(), false).expect("scan 1");
    enrich_inventory_with_status(&mut scan1, &scheduler_opts);
    let brief_path = tmp.path().join(".hpc-compose/77001/brief.json");
    assert!(
        brief_path.is_file(),
        "expected terminal brief cache at {}",
        brief_path.display()
    );
    assert!(
        !tmp.path().join(".hpc-compose/77002/brief.json").exists(),
        "running job must not be frozen"
    );

    // Second poll reuses cached brief for 77001 and only asks Slurm about 77002.
    fs::write(&squeue_log, "").expect("clear squeue log");
    fs::write(&sacct_log, "").expect("clear sacct log");
    let mut scan2 = crate::job::repository::scan_job_inventory(tmp.path(), false).expect("scan 2");
    let active_total = apply_inventory_filters_and_status(
        &mut scan2,
        true,
        true,
        Some(20),
        false,
        &scheduler_opts,
    );
    let squeue_args = fs::read_to_string(&squeue_log).expect("read squeue log");
    assert!(
        !squeue_args.contains("77001"),
        "terminal cached job must be omitted from squeue: {squeue_args}"
    );
    assert!(
        squeue_args.contains("77002"),
        "active job must still be queried: {squeue_args}"
    );
    assert_eq!(active_total, 1);
    assert_eq!(scan2.jobs.len(), 1);
    assert_eq!(scan2.jobs[0].job_id, "77002");

    // Without `--with-status`, `--active` still filters out jobs with cached terminal briefs.
    let mut scan3 = crate::job::repository::scan_job_inventory(tmp.path(), false).expect("scan 3");
    let local_active = apply_inventory_filters_and_status(
        &mut scan3,
        false,
        true,
        Some(20),
        false,
        &scheduler_opts,
    );
    assert_eq!(local_active, 1);
    assert_eq!(scan3.jobs[0].job_id, "77002");
}

#[test]
fn last_error_line_handles_missing_non_error_and_truncation() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    assert!(last_error_line(&tmp.path().join("missing.log")).is_none());

    let info_log = tmp.path().join("info.log");
    fs::write(&info_log, "INFO startup ok\nINFO steady state\n").expect("write info");
    assert!(last_error_line(&info_log).is_none());

    let err_log = tmp.path().join("err.log");
    let long_tail = "x".repeat(STATUS_ERROR_LINE_CHARS + 40);
    fs::write(
        &err_log,
        format!(
            "ERROR first failure\nINFO middle\n\x1b[31mERROR {long_tail}\x1b[0m\nINFO trailing\n"
        ),
    )
    .expect("write err");
    let picked = last_error_line(&err_log).expect("picked error line");
    assert!(picked.starts_with("ERROR xxx"), "{picked}");
    assert_eq!(picked.chars().count(), STATUS_ERROR_LINE_CHARS);
    assert!(!picked.contains('\x1b'));
}

#[test]
fn likely_failure_cause_covers_scheduler_signals_tracebacks_and_exit_codes() {
    assert_eq!(
        likely_failure_cause("NODE_FAIL", None, None, None, None).as_deref(),
        Some("node failure")
    );
    assert_eq!(
        likely_failure_cause("PREEMPTED", None, None, None, None).as_deref(),
        Some("preempted by the scheduler")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(137), None, None, Some("trainer")).as_deref(),
        Some("killed by SIGKILL (often out of memory)")
    );
    assert_eq!(
        likely_failure_cause("FAILED", None, Some("SIGSEGV"), None, None).as_deref(),
        Some("segmentation fault (SIGSEGV)")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(143), None, None, None).as_deref(),
        Some("terminated by SIGTERM")
    );
    assert_eq!(
        likely_failure_cause("CANCELLED", None, None, None, None).as_deref(),
        Some("cancelled")
    );
    assert_eq!(
        likely_failure_cause(
            "FAILED",
            Some(1),
            None,
            Some("Traceback (most recent call last):"),
            Some("trainer")
        )
        .as_deref(),
        Some("Python exception in trainer")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(2), None, None, None).as_deref(),
        Some("a service exited with code 2")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(0), None, None, Some("trainer")),
        None
    );
}

#[test]
fn format_event_link_renders_relative_offset_and_optional_fields() {
    let full: crate::job::observations::JobEvent = serde_json::from_value(serde_json::json!({
        "seq": 1,
        "ts_unix": 1_700_000_372u64,
        "kind": "service.exited",
        "service": "api",
        "phase": "shutdown",
        "exit_code": 137,
        "signal": "SIGKILL",
        "stop_reason": "oom",
        "node": "node02"
    }))
    .expect("full event");
    assert_eq!(
        format_event_link(&full, Some(1_700_000_000)),
        "+6m 12s service.exited api shutdown exit=137 SIGKILL reason=oom on node02"
    );

    let minimal: crate::job::observations::JobEvent = serde_json::from_value(serde_json::json!({
        "seq": 2,
        "ts_unix": 1_700_000_000u64,
        "kind": "job.started"
    }))
    .expect("minimal event");
    assert_eq!(format_event_link(&minimal, None), "job.started");
}

#[test]
fn inventory_brief_cache_and_tail_helpers_handle_missing_and_terminal_paths() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let img = root.join("app.sqsh");
    fs::write(&img, b"sqsh").expect("img");
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "version: \"2\"\nname: brief-unit\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
            root.join("cache").display(),
            img.display()
        ),
    )
    .expect("compose");
    let spec = crate::spec::ComposeSpec::load(&compose).expect("load spec");
    let plan = crate::planner::build_plan(&compose, spec).expect("plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
    let local_rec = crate::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("local.sh"),
        &runtime_plan,
        "local-77701",
        SubmissionBackend::Local,
    )
    .expect("local rec");
    let slurm_rec = crate::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("job.sbatch"),
        &runtime_plan,
        "77702",
        SubmissionBackend::Slurm,
    )
    .expect("slurm rec");

    assert!(read_tail_lines(&root.join("missing.log"), 1024).is_empty());
    assert!(read_tail_lines(root, 1024).is_empty());

    crate::job::repository::write_submission_record(&slurm_rec).expect("write slurm_rec");
    let scan = scan_job_inventory(root, false).expect("scan");
    let mut entry = scan
        .jobs
        .into_iter()
        .find(|j| j.job_id == "77702")
        .expect("entry 77702");
    let job_root = entry.runtime_job_root.clone();
    if job_root.exists() {
        fs::remove_dir_all(&job_root).expect("rm job_root");
    }
    entry.runtime_job_root_present = false;
    assert!(!entry_is_locally_known_terminal(&entry));
    try_write_cached_terminal_brief(&entry, &slurm_rec, crate::job::SchedulerSource::LocalOnly);
    try_write_cached_terminal_brief(&entry, &local_rec, crate::job::SchedulerSource::LocalOnly);
    entry.scheduler_state = Some("COMPLETED".into());
    entry.attention = Some(crate::job::diagnosis::AttentionSummary {
        level: crate::job::diagnosis::AttentionLevel::Ok,
        headline: "COMPLETED".into(),
        reasons: Vec::new(),
        first_failure: None,
    });
    entry.freshness = Some(crate::job::diagnosis::FreshnessSummary {
        state: crate::job::diagnosis::FreshnessLevel::Live,
        observed_at_unix: 1_700_000_000,
        state_age_seconds: Some(0),
        cursor: None,
    });
    try_write_cached_terminal_brief(&entry, &local_rec, crate::job::SchedulerSource::LocalOnly);
    fs::create_dir_all(brief_cache_path(&entry)).expect("dir at cache path");
    assert!(try_load_cached_terminal_brief(&entry).is_none());
    fs::remove_dir_all(brief_cache_path(&entry)).expect("rm dir");

    entry.runtime_job_root_present = true;
    fs::create_dir_all(&job_root).expect("job_root");
    fs::write(
        job_root.join("state.json"),
        r#"{"job_status":"COMPLETED","lifecycle":"terminal"}"#,
    )
    .expect("state");
    assert!(entry_is_locally_known_terminal(&entry));
}
