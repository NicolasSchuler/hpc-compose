//! Telemetry honesty, archive replay, job discovery, and run-health regression tests.

use super::fixtures::*;

#[test]
fn transient_telemetry_error_preserves_prior_telemetry_and_terminal_summary() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    let now = Instant::now();
    let badge = test_badge();

    let good = WatchTelemetry {
        cpu_util_pct: Some(62.0),
        max_rss_bytes: Some(4 * 1024 * 1024 * 1024),
        terminal_summary: Some(WatchTerminalSummary {
            gpu_energy_wh: Some(123.0),
            gpu_idle_seconds: Some(45),
            ..WatchTerminalSummary::default()
        }),
        ..WatchTelemetry::default()
    };
    assert!(session.apply_worker(
        DrainedWorker {
            telemetry: Some(Some(Box::new(good.clone()))),
            ..DrainedWorker::default()
        },
        now,
    ));
    // An empty telemetry refresh must not wipe prior good telemetry or its
    // latched terminal summary.
    assert!(!session.apply_worker(
        DrainedWorker {
            telemetry: Some(None),
            ..DrainedWorker::default()
        },
        now,
    ));
    assert_eq!(
        session.frame_model(1_000, None, &badge).telemetry.current,
        Some(&good)
    );

    // In `run_watch_worker`, a failing `sstat` returns `Err(...)` from
    // `live_stats_from_observation` and must not emit `WatchWorkerMsg::Telemetry(None)`.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let failing_sstat = tmpdir.path().join("fake-sstat-fail.sh");
        fs::write(
            &failing_sstat,
            "#!/bin/sh\necho 'sstat failed' >&2\nexit 1\n",
        )
        .expect("write fake sstat");
        let mut perms = fs::metadata(&failing_sstat).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&failing_sstat, perms).expect("chmod");

        let mut slurm_record = sample_snapshot().record;
        slurm_record.submit_dir = tmpdir.path().to_path_buf();
        slurm_record.compose_file = tmpdir.path().join("compose.yaml");
        slurm_record.runtime_root = Some(tmpdir.path().join("runtime"));
        let (tx, rx) = mpsc::channel();
        let shutdown = Arc::new(AtomicBool::new(false));
        let signals = WorkerSignals {
            shutdown: Arc::clone(&shutdown),
            refresh: Arc::new(AtomicBool::new(false)),
            paused: Arc::new(AtomicBool::new(false)),
        };
        let config = WorkerConfig {
            record: slurm_record,
            stats_options: StatsOptions {
                scheduler: missing_scheduler_options(),
                sstat_bin: failing_sstat.display().to_string(),
                accounting: false,
                summary: false,
                by_phase: false,
                window: None,
            },
            cadence: RefreshCadence::from_prefs(&WatchPrefs {
                data_refresh: Some(Duration::from_millis(50)),
                ..WatchPrefs::default()
            }),
            metrics_refresh: Duration::from_millis(10),
            initial_scheduler: status("RUNNING", SchedulerSource::Squeue),
            initial_queue: None,
        };
        let worker = std::thread::spawn(move || run_watch_worker(config, tx, signals));
        let mut saw_telemetry = false;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            match rx.recv_timeout(Duration::from_millis(200)) {
                Ok(WatchWorkerMsg::Telemetry(_)) => saw_telemetry = true,
                Ok(WatchWorkerMsg::Snapshot(_)) => break,
                Ok(WatchWorkerMsg::Probe(_) | WatchWorkerMsg::SamplerTicks(_)) => {}
                Err(_) => {}
            }
        }
        shutdown.store(true, Ordering::SeqCst);
        worker.join().expect("worker exits");
        while let Ok(msg) = rx.try_recv() {
            if matches!(msg, WatchWorkerMsg::Telemetry(_)) {
                saw_telemetry = true;
            }
        }
        assert!(
            !saw_telemetry,
            "failed sstat telemetry probe must not send WatchWorkerMsg::Telemetry(None)"
        );
    }
}

#[test]
fn gpu_outage_while_cpu_reports_full_coverage_survives_history_compaction() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job_as(tmp.path(), "local-gpu-outage", "RUNNING", None);
    let metrics = metrics_dir_for_record(&record);
    fs::create_dir_all(&metrics).expect("metrics dir");
    fs::write(
        metrics.join("meta.json"),
        r#"{"interval_seconds":5,"collectors":[]}"#,
    )
    .expect("meta.json");

    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let total_ticks = TELEMETRY_RING_CAPACITY + 20;
    let healthy_ticks = TELEMETRY_RING_CAPACITY + 5; // odd boundary so compaction pairs healthy + outage
    let outage_ticks = total_ticks - healthy_ticks;
    let mut gpu_lines = String::new();
    let mut cpu_lines = String::new();
    let mut cov_lines = String::new();
    for idx in 0..total_ticks {
        let offset = (idx as u64) * 5;
        let ts = start + offset;
        let ts_str = format!("2026-12-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
        for node in ["n1", "n2"] {
            cpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{ts_str}\",\"node\":\"{node}\",\"cpu_util_pct\":40.0}}\n"
            ));
        }
        cov_lines.push_str(&format!(
            "{{\"ts\":{ts},\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2}}\n"
        ));
        if idx < healthy_ticks {
            for node in ["n1", "n2"] {
                gpu_lines.push_str(&format!(
                    "{{\"sampled_at\":\"{ts_str}\",\"node\":\"{node}\",\"index\":\"0\",\"utilization_gpu\":\"75\"}}\n"
                ));
            }
            cov_lines.push_str(&format!(
                "{{\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2}}\n"
            ));
        }
    }
    fs::write(metrics.join("gpu.jsonl"), gpu_lines).expect("gpu.jsonl");
    fs::write(metrics.join("cpu.jsonl"), cpu_lines).expect("cpu.jsonl");
    fs::write(metrics.join("coverage.jsonl"), cov_lines).expect("coverage.jsonl");

    let ticks = SamplerTail::new(record).poll(true);
    assert_eq!(ticks.len(), total_ticks);
    for tick in &ticks[healthy_ticks..] {
        assert!(tick.gpu_util_pct.is_none());
        assert!(tick.cpu_util_pct.is_some());
        assert_eq!(tick.nodes_reporting, 0);
        assert_eq!(tick.nodes_expected, 2);
        assert!(tick.degraded_or_missing);
        assert!((tick.missing_node_ticks() - 1.0).abs() < 1e-6);
    }
    let raw_uptime = live_uptime(&ticks, 5).expect("raw uptime");
    assert_eq!(raw_uptime.missing_seconds, (outage_ticks as u64) * 5);
    assert!(raw_uptime.percent < 100.0);

    let mut history = Vec::new();
    for tick in ticks {
        push_telemetry_sample(&mut history, tick);
    }
    assert!(history.len() <= TELEMETRY_RING_CAPACITY);
    let boundary_bucket = &history[healthy_ticks / 2];
    assert!(boundary_bucket.degraded_or_missing);
    assert_eq!(boundary_bucket.nodes_reporting, 0);
    assert!((boundary_bucket.missing_node_ticks() - 1.0).abs() < 1e-6);

    let compacted_interval = telemetry_history_interval(&history, Some(5));
    let compacted_uptime = live_uptime(&history, compacted_interval).expect("compacted uptime");
    assert_eq!(compacted_uptime.missing_seconds, raw_uptime.missing_seconds);
    assert!(compacted_uptime.percent < 100.0);

    // Without coverage.jsonl, CPU rows alone must not be counted as GPU coverage once GPU is primary.
    let tmp_no_cov = tempfile::tempdir().expect("tmp_no_cov");
    let no_cov_record =
        write_local_watch_job_as(tmp_no_cov.path(), "local-gpu-no-cov", "RUNNING", None);
    let no_cov_metrics = metrics_dir_for_record(&no_cov_record);
    fs::create_dir_all(&no_cov_metrics).expect("metrics");
    fs::write(
        no_cov_metrics.join("gpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n1\",\"index\":\"0\",\"utilization_gpu\":\"80\"}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n2\",\"index\":\"0\",\"utilization_gpu\":\"80\"}\n",
        ),
    )
    .expect("gpu.jsonl");
    fs::write(
        no_cov_metrics.join("cpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n1\",\"cpu_util_pct\":20.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n2\",\"cpu_util_pct\":20.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:05Z\",\"node\":\"n1\",\"cpu_util_pct\":25.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:05Z\",\"node\":\"n2\",\"cpu_util_pct\":25.0}\n",
        ),
    )
    .expect("cpu.jsonl");
    let no_cov_ticks = SamplerTail::new(no_cov_record).poll(true);
    assert_eq!(no_cov_ticks.len(), 2);
    assert_eq!(no_cov_ticks[1].nodes_reporting, 0);
    assert_eq!(no_cov_ticks[1].nodes_expected, 2);
    assert!(no_cov_ticks[1].degraded_or_missing);
    assert!((no_cov_ticks[1].missing_node_ticks() - 1.0).abs() < 1e-6);
}

#[test]
fn corrupt_state_file_surfaces_status_error_in_archive_replay_and_job_switch() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmp.path()).expect("canonical root");
    let good = write_local_watch_job_as(&root, "local-good", "COMPLETED", None);
    let corrupt = write_local_watch_job_as(&root, "local-corrupt", "COMPLETED", None);
    fs::write(state_path_for_record(&corrupt), "{\"services\": [").expect("corrupt state.json");

    // Archive replay captures the state.json failure and surfaces it in WatchSession.status_error.
    let mut archive_prefs = test_prefs();
    archive_prefs.archive_mode = true;
    archive_prefs.archive_root = Some(root.clone());
    let options = missing_scheduler_options();
    let initial = WatchObservation::load(&corrupt, &archive_prefs, &options).expect("archive load");
    assert!(
        initial
            .state_error
            .as_deref()
            .is_some_and(|err| err.contains("state.json could not be read")),
        "{:?}",
        initial.state_error
    );
    let archive_session = WatchSession::new(
        &corrupt,
        WatchLoopConfig {
            initial,
            initial_service: None,
            lines: 20,
            hold_on_exit: HoldOnExit::Always,
            prefs: archive_prefs.clone(),
            style: plain_style(),
            service_graph: None,
            jobs: Vec::new(),
            jobs_total: 0,
        },
    )
    .expect("archive session");
    assert!(
        archive_session
            .notices
            .status_error
            .as_deref()
            .is_some_and(|err| err.contains("state.json could not be read")),
        "{:?}",
        archive_session.notices.status_error
    );
    let badge = test_badge();
    let frame =
        render_watch_frame_model(&archive_session.frame_model(1_000, None, &badge), 120, 30);
    assert!(
        canonical_frame_lines(&frame.text)
            .join("\n")
            .contains("state.json could not be read")
    );

    // Switching from a healthy job to a job with corrupt state.json surfaces the error.
    let good_obs = WatchObservation::load(&good, &archive_prefs, &options).expect("good load");
    assert_eq!(good_obs.state_error, None);
    let archive_jobs = {
        let _muted =
            crate::job::observations::ServiceRuntimeStateFile::mute_read_warnings_on_this_thread();
        discover_jobs(&good, Some(&root))
    };
    let good_session = WatchSession::new(
        &good,
        WatchLoopConfig {
            initial: good_obs,
            initial_service: None,
            lines: 20,
            hold_on_exit: HoldOnExit::Always,
            prefs: archive_prefs,
            style: plain_style(),
            service_graph: None,
            jobs: archive_jobs,
            jobs_total: 2,
        },
    )
    .expect("good session");
    let switched_cfg = switch_config(&good_session, &corrupt, &options).expect("switch config");
    assert!(
        switched_cfg
            .initial
            .state_error
            .as_deref()
            .is_some_and(|err| err.contains("state.json could not be read")),
        "{:?}",
        switched_cfg.initial.state_error
    );
    let switched_session = WatchSession::new(&corrupt, switched_cfg).expect("switched session");
    assert!(
        switched_session
            .notices
            .status_error
            .as_deref()
            .is_some_and(|err| err.contains("state.json could not be read"))
    );
}

#[test]
fn discover_job_list_does_not_double_count_oldest_current_job() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let project = tmp.path().join("project");
    fs::create_dir_all(&project).expect("project dir");
    let mut records = Vec::new();
    for index in 0..15usize {
        let mut record = write_local_watch_job_as(
            &project,
            &format!("local-tracked-{index:02}"),
            "COMPLETED",
            None,
        );
        record.submitted_at = 1_000 + index as u64;
        let canonical = project
            .join(".hpc-compose/jobs")
            .join(format!("{}.json", record.job_id));
        fs::write(
            &canonical,
            serde_json::to_vec_pretty(&record).expect("serialize record"),
        )
        .expect("update submission record timestamp");
        records.push(record);
    }
    let oldest = &records[0];
    let (jobs, total) = discover_job_list(oldest, None);
    assert_eq!(jobs.len(), 12);
    assert_eq!(
        total, 15,
        "existing oldest current job must not be double-counted"
    );
    assert_eq!(jobs[0].record.job_id, oldest.job_id);

    // A current record not present among the 15 on-disk records does increment total.
    let mut untracked = oldest.clone();
    untracked.job_id = "local-untracked-99".into();
    let (jobs_with_untracked, total_with_untracked) = discover_job_list(&untracked, None);
    assert_eq!(jobs_with_untracked.len(), 12);
    assert_eq!(total_with_untracked, 16);
    assert_eq!(jobs_with_untracked[0].record.job_id, untracked.job_id);
}

#[test]
fn switch_config_refreshes_listed_job_state_and_timestamp() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let job_a = write_local_watch_job_as(tmp.path(), "local-ts-a", "COMPLETED", None);
    let job_b = write_local_watch_job_as(tmp.path(), "local-ts-b", "RUNNING", None);
    let state_b = state_path_for_record(&job_b);
    fs::write(
        &state_b,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": SubmissionBackend::Local,
            "job_status": "RUNNING",
            "updated_at_unix": 1_000,
            "services": []
        }))
        .expect("initial state"),
    )
    .expect("write initial state");

    let options = missing_scheduler_options();
    let prefs = test_prefs();
    let initial = WatchObservation::load(&job_a, &prefs, &options).expect("load job_a");
    let jobs = discover_jobs(&job_a, None);
    let session = WatchSession::new(
        &job_a,
        WatchLoopConfig {
            initial,
            initial_service: None,
            lines: 20,
            hold_on_exit: HoldOnExit::Always,
            prefs,
            style: plain_style(),
            service_graph: None,
            jobs,
            jobs_total: 2,
        },
    )
    .expect("session");
    let before = session
        .jobs
        .jobs
        .iter()
        .find(|job| job.record.job_id == job_b.job_id)
        .expect("job_b listed");
    assert_eq!(before.state, ListedJobState::Running);
    assert_eq!(before.state_at_unix, Some(1_000));

    // Update job_b's state.json on disk and switch via switch_config.
    fs::write(
        &state_b,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": SubmissionBackend::Local,
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "updated_at_unix": 1_600,
            "services": []
        }))
        .expect("updated state"),
    )
    .expect("write updated state");
    let switched = switch_config(&session, &job_b, &options).expect("switch_config");
    let after = switched
        .jobs
        .iter()
        .find(|job| job.record.job_id == job_b.job_id)
        .expect("job_b refreshed");
    assert_eq!(after.state, ListedJobState::Completed);
    assert_eq!(after.state_at_unix, Some(1_600));
}

#[test]
fn service_detail_shows_notrun_for_unstarted_service_in_failed_job() {
    let mut model = sample_watch_model();
    model.snapshot.scheduler.state = "FAILED".into();
    model.snapshot.scheduler.terminal = true;
    model.snapshot.scheduler.failed = true;
    model.snapshot.services[0].status = Some("failed".into());
    model.snapshot.services[0].started_at = Some(900);
    model.snapshot.services[0].last_exit_code = Some(137);
    model.snapshot.services[1].status = Some("failed".into());
    model.snapshot.services[1].started_at = None;
    model.snapshot.services[1].ready_at = None;
    model.snapshot.services[1].finished_at = None;
    model.snapshot.services[1].launcher_pid = None;
    model.snapshot.services[1].last_exit_code = None;
    model.snapshot.services[1].healthy = None;
    model.snapshot.services[1].completed_successfully = None;
    model.selected_index = 1;
    model.overlays.body_view = BodyView::ServiceDetail;

    let direct = render_service_detail(
        &WatchFrameModel::from(&model),
        &model.snapshot.services[1],
        80,
        30,
    )
    .join("\n");
    assert!(direct.contains("[ worker ]  NOTRUN"), "{direct}");
    assert!(!direct.contains("[ worker ]  FAIL"), "{direct}");

    for (width, height) in [(100, 24), (80, 10)] {
        let frame = canonical_frame_lines(&render_watch_frame(&model, width, height)).join("\n");
        assert!(
            frame.contains("[ worker ]  NOTRUN"),
            "{width}x{height}:\n{frame}"
        );
    }
}

#[test]
fn sub_half_second_unobserved_time_never_claims_no_gaps_or_complete() {
    let plain = plain_style();
    let g = Glyphs::for_style(&plain);

    // 1. Finished-run headline_segments with 0.25s unobserved time.
    let headline = RunTelemetryHeadline {
        telemetry_uptime_pct: Some(99.95),
        largest_gap_s: 0.0,
        unobserved_seconds: Some(0.25),
        interval_seconds: 1,
        sample_count: 100,
        observed_nodes: 4,
        expected_nodes: 4,
        allocation_evidence: Some(AllocationEvidence::LowerBound),
    };
    let segments = headline_segments(&headline, &g);
    assert!(
        segments.contains(&"telemetry uptime 99%".to_string()),
        "{segments:?}"
    );
    assert!(
        segments.contains(&"<1s unobserved".to_string()),
        "{segments:?}"
    );
    assert!(!segments.contains(&"no gaps".to_string()), "{segments:?}");

    // 2. Live evidence overlay with 0.25s partial-node missing time (1s tick, 3/4 nodes).
    let mut live_model = sample_watch_model();
    live_model.now = 1_009;
    live_model.telemetry.current = Some(WatchTelemetry {
        interval_seconds: Some(1),
        expected_nodes: 4,
        ..WatchTelemetry::default()
    });
    live_model.telemetry.history = (0..10u64)
        .map(|offset| TelemetryTickSample {
            at: Some(1_000 + offset),
            gpu_util_pct: Some(70.0),
            cpu_util_pct: Some(30.0),
            nodes_reporting: if offset == 5 { 3 } else { 4 },
            nodes_expected: 4,
            ..TelemetryTickSample::default()
        })
        .collect();
    let uptime = live_uptime(&live_model.telemetry.history, 1).expect("live uptime");
    assert_eq!(uptime.missing_seconds, 0);
    assert!(uptime.percent < 100.0, "{uptime:?}");

    live_model.overlays.active_overlay = ActiveOverlay::Evidence;
    let evidence_text = canonical_frame_lines(&render_watch_frame(&live_model, 140, 40)).join("\n");
    assert!(evidence_text.contains("<1s unobserved"), "{evidence_text}");
    assert!(!evidence_text.contains("no gaps"), "{evidence_text}");

    // 3. The digest states sub-0.5s missing time without alarm, as the shared
    //    run health does; reporting < expected still warns.
    let colored = StyleContext::for_test(true, true);
    let colored_g = Glyphs::for_style(&colored);
    live_model.style = colored;
    live_model.overlays.active_overlay = ActiveOverlay::None;
    let live_fm = WatchFrameModel::from(&live_model);
    let live_nodes = telemetry_nodes_text(&live_fm, &colored_g);
    assert_ne!(colored.warning(&live_nodes), live_nodes);
    let live_digest = render_telemetry_digest(&live_fm, &colored_g, 100);
    assert!(
        live_digest.contains(&live_nodes) && !live_digest.contains(&colored.warning(&live_nodes)),
        "a sub-0.5s live gap reads calm: {live_digest:?}"
    );

    // Live run with 100% uptime but reporting < expected must also warn.
    let mut partial_nodes_model = sample_watch_model();
    partial_nodes_model.style = colored;
    partial_nodes_model.now = 1_005;
    partial_nodes_model.telemetry.history = vec![TelemetryTickSample {
        at: Some(1_005),
        gpu_util_pct: Some(70.0),
        cpu_util_pct: Some(30.0),
        nodes_reporting: 2,
        nodes_expected: 2,
        ..TelemetryTickSample::default()
    }];
    partial_nodes_model.telemetry.current = Some(WatchTelemetry {
        interval_seconds: Some(5),
        expected_nodes: 2,
        collector_coverages: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 1,
                degraded: true,
                currently_degraded: Some(true),
                degraded_ticks: Some(1),
                reason: None,
            },
        }],
        ..WatchTelemetry::default()
    });
    let pn_fm = WatchFrameModel::from(&partial_nodes_model);
    let pn_nodes = telemetry_nodes_text(&pn_fm, &colored_g);
    let pn_digest = render_telemetry_digest(&pn_fm, &colored_g, 100);
    assert!(
        pn_digest.contains(&colored.warning(&pn_nodes)),
        "reporting < expected must be warned: {pn_digest:?}"
    );

    // A finished run with 0.25s unobserved floors to 99% but stays calm.
    let mut finished_model = sample_watch_model();
    finished_model.style = colored;
    finished_model.telemetry.finished = Some(FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(100.0),
            largest_gap_s: 0.0,
            unobserved_seconds: Some(0.25),
            interval_seconds: 1,
            sample_count: 100,
            observed_nodes: 4,
            expected_nodes: 4,
            allocation_evidence: Some(AllocationEvidence::LowerBound),
        },
        findings: Vec::new(),
        pattern_interval_seconds: 1,
        gpu_util: None,
        cpu_util: None,
        energy_wh: None,
        energy_evidence: AllocationEvidence::LowerBound,
        idle_gpu_seconds: None,
        idle_evidence: AllocationEvidence::LowerBound,
        partial_stretches: Vec::new(),
        coverage_windows: Vec::new(),
        wall_seconds: Some(100),
        t0_unix: 1_000,
        t_end_unix: 1_100,
        ticks: Vec::new(),
    });
    let fin_fm = WatchFrameModel::from(&finished_model);
    let fin_nodes = telemetry_nodes_text(&fin_fm, &colored_g);
    let fin_digest = render_telemetry_digest(&fin_fm, &colored_g, 100);
    assert!(
        fin_digest.contains(&format!("nodes {fin_nodes}")),
        "a finished run with 0.25s unobserved reads calm: {fin_digest:?}"
    );
    // The uptime itself is on the status row.
    assert!(!fin_digest.contains("uptime"), "{fin_digest:?}");
}

#[test]
fn centered_overlay_titles_fit_box_width_at_width_28() {
    let g = Glyphs::for_style(&plain_style());

    let mut evidence_model = sample_watch_model();
    evidence_model.overlays.active_overlay = ActiveOverlay::Evidence;
    let evidence_frame = render_watch_frame(&evidence_model, 28, 16);
    assert_frame_fits(&evidence_frame, 28, 16);
    let evidence_lines = canonical_frame_lines(&evidence_frame);
    let ev_top = evidence_lines
        .iter()
        .find(|line| line.contains(g.box_tl))
        .expect("evidence top border");
    let ev_bottom = evidence_lines
        .iter()
        .find(|line| line.contains(g.box_bl))
        .expect("evidence bottom border");
    assert!(
        ev_top.contains(g.box_tr),
        "top-right corner preserved: {ev_top:?}"
    );
    assert_eq!(
        visible_width(ev_top.trim_end()),
        visible_width(ev_bottom.trim_end()),
        "top and bottom borders match width: {ev_top:?} vs {ev_bottom:?}"
    );

    let mut picker_model = sample_watch_model();
    let base_record = picker_model.snapshot.record.clone();
    picker_model.jobs.jobs = (0..12)
        .map(|index| {
            listed(
                &base_record,
                &format!("9000{index:02}"),
                "train",
                ListedJobState::Running,
            )
        })
        .collect();
    picker_model.jobs.total = 23;
    picker_model.overlays.input_mode = InputMode::JobPicker;
    let picker_frame = render_watch_frame(&picker_model, 28, 16);
    assert_frame_fits(&picker_frame, 28, 16);
    let picker_lines = canonical_frame_lines(&picker_frame);
    let pk_top = picker_lines
        .iter()
        .find(|line| line.contains(g.box_tl))
        .expect("picker top border");
    let pk_bottom = picker_lines
        .iter()
        .find(|line| line.contains(g.box_bl))
        .expect("picker bottom border");
    assert!(
        pk_top.contains(g.box_tr),
        "top-right corner preserved: {pk_top:?}"
    );
    assert_eq!(
        visible_width(pk_top.trim_end()),
        visible_width(pk_bottom.trim_end()),
        "top and bottom borders match width: {pk_top:?} vs {pk_bottom:?}"
    );
}

#[test]
fn log_tail_compacts_large_carriage_return_burst_before_size_cap() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("progress.log");
    let mut burst = String::new();
    for step in 0..4_000 {
        burst.push_str(&format!("downloading {step:04}/4000 [########]\r"));
    }
    burst.push_str("downloading 4000/4000 [done]");
    assert!(burst.len() > MAX_PENDING_LOG_BYTES);
    fs::write(&path, &burst).expect("write progress burst");

    let mut tail = LogTail::new(path);
    let read = tail.poll().expect("poll burst");
    assert!(
        read.lines.is_empty(),
        "CR-overwritten progress burst must stay live instead of committing: {:?}",
        read.lines
    );
    assert_eq!(
        read.partial.as_deref(),
        Some("downloading 4000/4000 [done]")
    );
    assert!(tail.pending.len() < 64, "pending buffer was compacted");
}

#[test]
fn exit_text_skips_last_viewed_without_log_lines_and_keeps_hint_job_after_switching_back() {
    let base_state = WatchHarness::new(sample_snapshot()).run([]).result.state;
    let empty_tail_result = WatchLoopResult {
        outcome: WatchOutcome::Interrupted(sample_snapshot().scheduler),
        command_hint: None,
        hint_job: None,
        exit_tail: Some(ExitLogTail {
            service: "api".into(),
            lines: Vec::new(),
        }),
        targets: Some(ExitTargets {
            last_viewed: "job-b".into(),
            invoked: "job-a".into(),
        }),
        state: base_state,
    };
    let lines = exit_text_lines(&empty_tail_result, &plain_style());
    assert!(
        !lines.iter().any(|line| line.contains("Last viewed:")),
        "empty exit tail must not print orphan Last viewed line: {lines:?}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("Originally invoked: job job-a")),
        "{lines:?}"
    );

    // Switching A -> B (copy hint on B) -> A -> quit keeps `(job B)` on `next command`.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (first, snapshot, jobs) = two_tracked_jobs(tmpdir.path());
    let other = jobs
        .iter()
        .find(|job| job.record.job_id != first.job_id)
        .map(|job| job.record.job_id.clone())
        .expect("second job");

    let mut harness = WatchHarness::new(snapshot);
    harness.jobs = jobs;
    let run = harness.run([
        normal(WatchKey::NextJob),
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::Stats),
        normal(WatchKey::PrevJob),
    ]);
    assert_eq!(run.result.state.job_id, first.job_id);
    assert_eq!(run.result.targets, None);
    assert_eq!(run.result.hint_job.as_deref(), Some(other.as_str()));
    assert!(
        run.result.exit_tail.is_none(),
        "empty log files produce no exit_tail"
    );
    let target_lines = exit_target_lines(&run.result);
    assert_eq!(target_lines.len(), 1, "{target_lines:?}");
    assert!(
        target_lines[0].starts_with(&format!("next command (job {other}): ")),
        "{target_lines:?}"
    );
}

#[test]
fn ctrl_u_only_clears_in_search_modes() {
    let ctrl_u = KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL);
    assert_eq!(
        map_key_event(ctrl_u, InputMode::Search),
        Some(search(SearchKey::Clear))
    );
    assert_eq!(
        map_key_event(ctrl_u, InputMode::LogSearch),
        Some(search(SearchKey::Clear))
    );
    assert_eq!(map_key_event(ctrl_u, InputMode::Normal), None);
    assert_eq!(
        map_key_event(ctrl_u, InputMode::Confirm(ConfirmAction::RestartService)),
        None
    );
    assert_eq!(map_key_event(ctrl_u, InputMode::CopyMenu), None);
    assert_eq!(map_key_event(ctrl_u, InputMode::JobPicker), None);
}

#[test]
fn archive_replay_header_and_footer_render_cleanly() {
    let mut model = sample_watch_model();
    model.archive_mode = true;
    model.readonly = true;
    model.replay_badge = Some(crate::watch_ui::replay::ReplayBadge {
        playing: true,
        speed: 10.0,
        elapsed_seconds: 120,
        total_seconds: 600,
        cursor_index: 24,
        total_ticks: 120,
    });
    let wide_lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(
        wide_lines[0].contains("REPLAY") && wide_lines[0].contains("10x"),
        "wide header should show REPLAY badge and speed: {}",
        wide_lines[0]
    );
    let footer = wide_lines.last().cloned().unwrap_or_default();
    assert!(
        footer.contains("Space") && footer.contains("speed"),
        "replay footer should show playback controls: {footer}"
    );
    model.replay_badge.as_mut().expect("badge").playing = false;
    let paused_lines = canonical_frame_lines(&render_watch_frame(&model, 80, 24));
    assert!(
        paused_lines[0].contains("PAUSED"),
        "paused header should show PAUSED badge: {}",
        paused_lines[0]
    );
}

#[test]
fn replay_session_job_205_reconstructs_full_lifecycle_from_events_and_falls_back_when_empty() {
    let fixture_root = std::fs::canonicalize(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts"),
    )
    .expect("canonical run-receipts fixture");
    let record = crate::job::repository::load_submission_record_from_archive_root(
        &fixture_root,
        Some("205"),
    )
    .expect("job 205 record");
    let prefs = WatchPrefs {
        archive_mode: true,
        archive_replay: true,
        readonly: true,
        archive_root: Some(fixture_root.clone()),
        glyphs: crate::cli::WatchGlyphMode::Utf8,
        ..WatchPrefs::default()
    };
    let options = SchedulerOptions::default();
    let initial = WatchObservation::load(&record, &prefs, &options).expect("load job 205");
    let service_graph = Some(crate::watch_ui::jobs::watch_service_graph(
        &record,
        &initial.snapshot,
    ));
    let mut session = WatchSession::new(
        &record,
        WatchLoopConfig {
            initial,
            initial_service: None,
            lines: 50,
            hold_on_exit: HoldOnExit::Always,
            prefs,
            style: StyleContext::for_test(false, true),
            service_graph,
            jobs: Vec::new(),
            jobs_total: 0,
        },
    )
    .expect("create replay session");

    let (t0, t_end) = session.replay_bounds().expect("replay bounds");
    assert_eq!(t0, 1_797_521_168);
    assert_eq!(t_end, 1_797_521_295);

    let badge = LivenessBadge {
        label: "archive",
        state: LivenessState::Ok { age_seconds: 0 },
        data_age_seconds: Some(0),
    };
    let render_at = |session: &mut WatchSession<'_>, ts: u64| -> Vec<String> {
        session.seek_replay_to_unix(ts, 10.0);
        let now = session.archive_time().unwrap_or(ts);
        let walltime = crate::job::observations::walltime_progress(
            &session.snapshot.record,
            &session.snapshot.scheduler,
            session.snapshot.queue_diagnostics.as_ref(),
            session.snapshot.job_started_at_unix,
            now,
        );
        let model = session.frame_model(now, walltime.as_ref(), &badge);
        canonical_frame_lines(&render_watch_frame_model(&model, 120, 40).text)
    };

    // Early frame (+10s): job RUNNING, vllm starting (up 10s, exit -),
    // client waiting on vllm, only model_load active (NOT ticked).
    let early = render_at(&mut session, t0 + 10);
    let early_all = early.join("\n");
    assert!(
        early[0].contains("[RUNNING 00:00:10]") && early[0].contains("REPLAY"),
        "header at +10s must show live RUNNING elapsed time:\n{}",
        early[0]
    );
    assert!(
        !early[0].contains("[COMPLETED]") && !early[2].contains("COMPLETED"),
        "early replay frame must not show COMPLETED:\n{}\n{}",
        early[0],
        early[2]
    );
    assert!(
        early[2].contains("starting: vllm") && early[2].contains("client waiting for vllm"),
        "status row at +10s must show vllm starting and client waiting:\n{}",
        early[2]
    );
    assert!(
        early[3].contains("\u{25cf} model_load 10s")
            && early[3].contains("\u{00b7} warmup")
            && !early[3].contains("\u{2713} model_load"),
        "phase strip at +10s must mark only model_load active:\n{}",
        early[3]
    );
    assert!(
        early_all.contains("START  vllm") && early_all.contains("WAIT   client"),
        "services at +10s must show START vllm and WAIT client:\n{early_all}"
    );
    assert!(
        !early_all.contains("STOP   vllm") && !early_all.contains("DONE   client"),
        "services at +10s must not show final STOP/DONE:\n{early_all}"
    );
    let vllm_early = session
        .snapshot
        .services
        .iter()
        .find(|s| s.service_name == "vllm")
        .expect("vllm row");
    assert_eq!(vllm_early.duration_seconds, Some(10));
    assert_eq!(vllm_early.last_exit_code, None);
    assert_eq!(vllm_early.healthy, Some(false));
    let client_early = session
        .snapshot
        .services
        .iter()
        .find(|s| s.service_name == "client")
        .expect("client row");
    assert_eq!(client_early.duration_seconds, None);
    assert_eq!(client_early.last_exit_code, None);

    // Mid frame (+65s): vllm READY (up 1m05), client RUN (up 7s),
    // model_load completed, warmup active, eval/teardown pending.
    let mid = render_at(&mut session, t0 + 65);
    let mid_all = mid.join("\n");
    assert!(
        mid[0].contains("[RUNNING 00:01:05]"),
        "header at +65s must show RUNNING 00:01:05:\n{}",
        mid[0]
    );
    assert!(
        mid[2].contains("1 ready") && mid[2].contains("1 running"),
        "status row at +65s must show ready/running:\n{}",
        mid[2]
    );
    assert!(
        mid[3].contains("\u{2713} model_load")
            && mid[3].contains("\u{25cf} warmup 7s")
            && mid[3].contains("\u{00b7} eval"),
        "phase strip at +65s must mark model_load completed and warmup active:\n{}",
        mid[3]
    );
    assert!(
        mid_all.contains("READY  vllm") && mid_all.contains("RUN    client"),
        "services at +65s must show READY vllm and RUN client:\n{mid_all}"
    );
    let client_mid = session
        .snapshot
        .services
        .iter()
        .find(|s| s.service_name == "client")
        .expect("client row");
    assert_eq!(client_mid.duration_seconds, Some(7));
    assert_eq!(client_mid.last_exit_code, None);

    // Teardown frame (+124s): client exited (DONE, exit 0), complete_on
    // triggered, vllm stopping, teardown active.
    let teardown = render_at(&mut session, t0 + 124);
    let teardown_all = teardown.join("\n");
    assert!(
        teardown[0].contains("[RUNNING 00:02:04]"),
        "header at +124s must still be RUNNING during teardown:\n{}",
        teardown[0]
    );
    assert!(
        teardown[2].contains("stopping vllm"),
        "status row at +124s must show vllm stopping:\n{}",
        teardown[2]
    );
    assert!(
        teardown[3].contains("\u{2713} eval") && teardown[3].contains("\u{25cf} teardown 1s"),
        "phase strip at +124s must show eval completed and teardown active:\n{}",
        teardown[3]
    );
    assert!(
        teardown_all.contains("DONE   client") && teardown_all.contains("READY  vllm"),
        "services at +124s must show DONE client and vllm still active:\n{teardown_all}"
    );

    // Final frame (+127s): job COMPLETED, all phases ticked, vllm STOP, client DONE.
    let final_frame = render_at(&mut session, t_end);
    let final_all = final_frame.join("\n");
    assert!(
        final_frame[0].contains("[COMPLETED]"),
        "final frame must show COMPLETED:\n{}",
        final_frame[0]
    );
    assert!(
        final_frame[2].contains("COMPLETED"),
        "final status row must show COMPLETED:\n{}",
        final_frame[2]
    );
    assert!(
        final_frame[3].contains("\u{2713} model_load")
            && final_frame[3].contains("\u{2713} teardown"),
        "final phase strip must tick all phases:\n{}",
        final_frame[3]
    );
    assert!(
        final_all.contains("STOP   vllm") && final_all.contains("DONE   client"),
        "final services must show STOP vllm and DONE client:\n{final_all}"
    );

    // Empty events fallback: legacy runs without events.jsonl retain static snapshot.
    let static_snapshot = session.snapshot.clone();
    let empty_replay = crate::watch_ui::replay::ArchiveReplayState::new(
        Vec::new(),
        Vec::new(),
        Vec::new(),
        t0,
        t_end,
        true,
    );
    let materialized = empty_replay.materialize_snapshot(&static_snapshot);
    assert_eq!(materialized.scheduler, static_snapshot.scheduler);
    assert_eq!(materialized.services.len(), static_snapshot.services.len());
    assert_eq!(
        materialized.services[0].status,
        static_snapshot.services[0].status
    );
}

#[test]
fn mid_replay_wide_frame_plots_left_aligned_without_false_not_observed_gaps() {
    // 94 seconds of 1 s-sampled history (including realistic 2 s polling jitter
    // like real job 166 where timestamps occasionally step by 2 s) rendered into
    // a 200x60 terminal must plot left-aligned at 1 s per column with trailing
    // blank space and ZERO false `/` / `╱` not-observed slices.
    let mut model = sample_watch_model();
    model.archive_mode = true;
    model.readonly = true;
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: vec![GpuNodeSummary {
            node: Some("node-01".to_string()),
            gpu_count: 1,
            avg_utilization_gpu: Some(72.0),
            memory_used_mib: Some(18_000),
            memory_total_mib: Some(24_564),
            power_draw_w: Some(240.0),
            power_limit_w: Some(450.0),
        }],
        fleet_gpu_util_pct: Some(72.0),
        cpu_util_pct: Some(28.0),
        interval_seconds: Some(1),
        expected_nodes: 1,
        ..WatchTelemetry::default()
    });
    let t0 = 1_797_514_660u64;
    model.snapshot.job_started_at_unix = Some(t0);
    // First sample arrives 1s after job_started_at (normal startup alignment),
    // and every 7th sample advances by 2s instead of 1s (<= 2 * interval jitter).
    let mut history = Vec::new();
    let mut ts = t0 + 1;
    let mut idx = 0u64;
    while ts <= t0 + 94 {
        history.push(TelemetryTickSample {
            at: Some(ts),
            gpu_util_pct: Some(if idx.is_multiple_of(3) { 85.0 } else { 42.0 }),
            vram_pct: Some(73.0),
            vram_used_mib: Some(18_000.0),
            vram_total_mib: Some(24_564.0),
            power_w: Some(240.0),
            power_limit_w: Some(450.0),
            cpu_util_pct: Some(28.0),
            nodes_reporting: 1,
            nodes_expected: 1,
            ..TelemetryTickSample::default()
        });
        idx += 1;
        ts += if idx.is_multiple_of(7) { 2 } else { 1 };
    }
    model.telemetry.history = history.clone();
    model.telemetry.recent = history;
    model.now = t0 + 94;
    model.replay_badge = Some(crate::watch_ui::replay::ReplayBadge {
        playing: true,
        speed: 15.0,
        elapsed_seconds: 94,
        total_seconds: 173,
        cursor_index: model.telemetry.history.len(),
        total_ticks: 173,
    });

    // UTF-8 200x60 check.
    let utf8_lines = canonical_frame_lines(&render_watch_frame(&model, 200, 60));
    let title = &utf8_lines[anchor_line(&utf8_lines, " Telemetry ")];
    assert!(
        title.contains("1s per column"),
        "wide mid-replay title should report 1s per column: {title}"
    );
    for label in ["GPU %  ", "VRAM   ", "POWER  ", "CPU %  ", "NODES  "] {
        let row = &utf8_lines[anchor_line(&utf8_lines, label)];
        let inner = &panel_cells(row)[0];
        assert!(
            !inner.contains('\u{2571}'),
            "row {label} at 200x60 must have zero false not-observed slices:\n{row}"
        );
        // Trailing columns beyond 94s must be blank spaces, not stretched hatches.
        assert!(
            row.strip_suffix('\u{2502}')
                .or_else(|| row.strip_suffix('|'))
                .is_some_and(|body| body.ends_with("          ")),
            "row {label} at 200x60 should leave remaining wide axis blank:\n{row}"
        );
    }

    // ASCII 200x60 check: zero `/` not-observed slices AND strictly pure ASCII.
    model.style = StyleContext::plain();
    let ascii_frame = render_watch_frame(&model, 200, 60);
    assert!(
        ascii_frame.is_ascii(),
        "ASCII replay frame must emit zero non-ASCII bytes:\n{ascii_frame}"
    );
    let ascii_lines = canonical_frame_lines(&ascii_frame);
    for label in ["GPU %  ", "VRAM   ", "POWER  ", "CPU %  ", "NODES  "] {
        let row = &ascii_lines[anchor_line(&ascii_lines, label)];
        let inner = &panel_cells(row)[0];
        // Ignore the meter/stats prefix; check the waveform/track tail (after stats).
        let wave_start = inner.find("   ").unwrap_or(0);
        let tail = &inner[wave_start..];
        assert!(
            !tail.contains('/'),
            "ASCII row {label} at 200x60 must have zero false '/' not-observed slices:\n{row}"
        );
    }
}

#[test]
fn terminal_header_uses_shared_run_health_verdict_and_jobs_strip_uses_fail_glyph() {
    use crate::insight::run_telemetry::RunTelemetryHeadline;

    // 1. 0% telemetry warns with amber ▲.
    let mut zero_model = sample_watch_model();
    zero_model.style = StyleContext::for_test(true, true);
    zero_model.snapshot = completed(zero_model.snapshot);
    zero_model.telemetry.finished = Some(FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(0.0),
            largest_gap_s: 60.0,
            unobserved_seconds: Some(60.0),
            interval_seconds: 5,
            sample_count: 0,
            observed_nodes: 0,
            expected_nodes: 1,
            allocation_evidence: Some(AllocationEvidence::LowerBound),
        },
        findings: Vec::new(),
        pattern_interval_seconds: 5,
        gpu_util: None,
        cpu_util: None,
        energy_wh: None,
        energy_evidence: AllocationEvidence::LowerBound,
        idle_gpu_seconds: None,
        idle_evidence: AllocationEvidence::LowerBound,
        partial_stretches: Vec::new(),
        coverage_windows: Vec::new(),
        wall_seconds: Some(60),
        t0_unix: 1000,
        t_end_unix: 1060,
        ticks: Vec::new(),
    });
    let zero_frame = render_watch_frame(&zero_model, 120, 30);
    let zero_row = zero_frame.lines().nth(2).expect("attention row");
    assert!(
        zero_row.contains("\x1b[33m\u{25b2}\x1b[39m COMPLETED"),
        "0% telemetry must warn with amber ▲: {zero_row:?}"
    );

    // 2. <95% uptime (71%) warns with amber ▲.
    let mut partial_model = zero_model.clone();
    partial_model
        .telemetry
        .finished
        .as_mut()
        .unwrap()
        .headline
        .telemetry_uptime_pct = Some(71.2);
    partial_model
        .telemetry
        .finished
        .as_mut()
        .unwrap()
        .headline
        .unobserved_seconds = Some(29.0);
    let partial_frame = render_watch_frame(&partial_model, 120, 30);
    let partial_row = partial_frame.lines().nth(2).expect("attention row");
    assert!(
        partial_row.contains("\x1b[33m\u{25b2}\x1b[39m COMPLETED"),
        "<95% uptime must warn with amber ▲: {partial_row:?}"
    );

    // 3. `complete` with a small tail (96.8%, 4s tail) stays green ✓.
    let mut complete_model = zero_model.clone();
    let run = complete_model.telemetry.finished.as_mut().unwrap();
    run.headline.telemetry_uptime_pct = Some(96.8);
    run.headline.unobserved_seconds = Some(4.0);
    run.headline.largest_gap_s = 0.0;
    run.headline.allocation_evidence = Some(AllocationEvidence::Complete);
    run.energy_evidence = AllocationEvidence::Complete;
    run.idle_evidence = AllocationEvidence::Complete;
    let complete_frame = render_watch_frame(&complete_model, 120, 30);
    let complete_row = complete_frame.lines().nth(2).expect("attention row");
    assert!(
        complete_row.contains("\x1b[32m\u{2713}\x1b[39m COMPLETED"),
        "complete run with small tail must stay green ✓: {complete_row:?}"
    );

    // 4. Failed job uses ✗ (not ▲) in the jobs strip.
    assert_eq!(
        ListedJobState::Failed.glyph(&Glyphs::for_style(&StyleContext::for_test(false, true))),
        "\u{2717}"
    );
}
