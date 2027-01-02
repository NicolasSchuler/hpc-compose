//! Session/app lifecycle, archive replay, and visual coverage tests.

use super::fixtures::*;

#[test]
fn session_live_sampler_tail_eviction_findings_and_archive_replay_lifecycle() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();

    // 1. Stream sampler ticks via SamplerTail -> WatchWorkerMsg -> apply_worker,
    //    then append more ticks and verify refresh_live_findings.
    let metrics_dir = metrics_dir_for_record(&record);
    fs::create_dir_all(&metrics_dir).unwrap();
    let gpu_path = metrics_dir.join("gpu.jsonl");
    fs::write(
        &gpu_path,
        "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\",\"memory_used_mib\":\"100\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"40.0\",\"power_limit_w\":\"400.0\"}\n",
    )
    .unwrap();
    let mut tail = SamplerTail::new(record.clone());
    let mut session = session_for(&record, snapshot.clone());
    // Append new lines so SamplerTail emits fresh ticks and apply_worker marks live_findings_stale.
    let mut more = String::new();
    for i in 1..=25u64 {
        let secs = 20 + i * 5;
        let min = 33 + secs / 60;
        let sec = secs % 60;
        more.push_str(&format!(
            "{{\"sampled_at\":\"2025-12-07T09:{min:02}:{sec:02}Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\",\"memory_used_mib\":\"100\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"40.0\",\"power_limit_w\":\"400.0\"}}\n"
        ));
    }
    append_log(&gpu_path, &more);
    let streamed = tail.poll(false);
    assert!(!streamed.is_empty());
    let now = Instant::now();
    assert!(session.apply_worker(
        DrainedWorker {
            sampler_ticks: streamed,
            sampler_gap_state: Some(tail.gap_state()),
            ..DrainedWorker::default()
        },
        now,
    ));
    let _ = session.refresh_live_findings(now);
    // Immediate second call is throttled / not stale.
    assert!(!session.refresh_live_findings(now));

    // 2. Log tail eviction & paused scroll update (wrapped + unwrapped) via tail_logs.
    let api_log = write_log(&snapshot, "api", &numbered_lines(10));
    let mut log_session = session_for(&record, snapshot.clone());
    log_session.logs.follow = false;
    log_session.logs.wrap = true;
    log_session.logs.viewport.text_width = 8;
    // Append enough lines to trigger eviction past DEFAULT_LOG_RING_CAPACITY.
    append_log(&api_log, &numbered_lines(DEFAULT_LOG_RING_CAPACITY + 50));
    assert!(log_session.tail_logs());
    assert!(log_session.logs.unseen_while_paused >= DEFAULT_LOG_RING_CAPACITY + 50);

    // 3. Archive mode with events-only (no finished_run), replay keys, advance_replay, finish_replay_to_final_summary.
    let events: Vec<crate::job::observations::JobEvent> = vec![
        serde_json::from_value(serde_json::json!({
            "seq": 1, "ts_unix": 1000, "attempt": 0, "kind": "job.started"
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "seq": 2, "ts_unix": 1005, "attempt": 0, "kind": "service.started", "service": "api"
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "seq": 3, "ts_unix": 1020, "attempt": 0, "kind": "job.finished", "job_status": "COMPLETED", "exit_code": 0
        }))
        .unwrap(),
    ];
    let mut archive_prefs = test_prefs();
    archive_prefs.archive_mode = true;
    archive_prefs.readonly = true;
    archive_prefs.archive_replay = true;
    let mut archive_session = WatchSession::new(
        &record,
        WatchLoopConfig {
            initial: WatchObservation {
                snapshot: completed(snapshot),
                telemetry: None,
                finished_run: None,
                events,
                archive_time: Some(1020),
                state_error: None,
            },
            initial_service: None,
            lines: 50,
            hold_on_exit: HoldOnExit::Always,
            prefs: archive_prefs,
            style: plain_style(),
            service_graph: None,
            jobs: Vec::new(),
            jobs_total: 0,
        },
    )
    .expect("archive session");
    assert_eq!(archive_session.archive_time(), Some(1000));
    assert_eq!(
        archive_session.handle_key(WatchKey::Redraw),
        InputEffect::Redraw
    );
    archive_session.handle_key(WatchKey::Restart);
    assert_eq!(
        archive_session.notices.notice.as_deref(),
        Some("archive replay: live cluster actions disabled")
    );
    archive_session.handle_key(WatchKey::GracefulCancel);
    assert_eq!(
        archive_session.notices.notice.as_deref(),
        Some("archive replay: live cluster actions disabled")
    );
    archive_session.handle_key(WatchKey::ReplayForward);
    assert_eq!(archive_session.archive_time(), Some(1005));
    archive_session.handle_key(WatchKey::ReplayBack);
    assert_eq!(archive_session.archive_time(), Some(1000));
    archive_session.handle_key(WatchKey::ReplayFaster);
    assert!(
        archive_session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("replay speed:"))
    );
    archive_session.handle_key(WatchKey::ReplaySlower);
    archive_session.handle_key(WatchKey::TogglePause);
    assert!(
        archive_session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("replay playing:"))
    );
    assert!(archive_session.advance_replay(Duration::from_secs(2)));
    archive_session.finish_replay_to_final_summary();
    assert_eq!(archive_session.archive_time(), Some(1020));
    assert!(!archive_session.advance_replay(Duration::from_secs(1)));
}

#[test]
fn replay_materialize_snapshot_phase_strip_step_keyframes_and_summary_text() {
    // 1. ReplayBadge::summary_text for speed < 1.0, integer speed, fractional > 1.0.
    let badge_half = crate::watch_ui::replay::ReplayBadge {
        playing: true,
        speed: 0.5,
        elapsed_seconds: 15,
        total_seconds: 90,
        cursor_index: 3,
        total_ticks: 18,
    };
    assert_eq!(badge_half.summary_text("·"), "15s/1m 30s · 0.5x");
    let badge_quarter = crate::watch_ui::replay::ReplayBadge {
        speed: 0.25,
        ..badge_half.clone()
    };
    assert_eq!(badge_quarter.summary_text("-"), "15s/1m 30s - 0.25x");
    let badge_frac = crate::watch_ui::replay::ReplayBadge {
        speed: 1.5,
        ..badge_half.clone()
    };
    assert_eq!(badge_frac.summary_text("·"), "15s/1m 30s · 1.5x");
    let badge_int = crate::watch_ui::replay::ReplayBadge {
        speed: 10.0,
        ..badge_half
    };
    assert_eq!(badge_int.summary_text("·"), "15s/1m 30s · 10x");

    // 2. materialize_snapshot covering all job/service/phase event transitions and multi-attempt reset.
    let mut base = sample_snapshot();
    base.scheduler.state = "TIMEOUT".into();
    base.scheduler.terminal = true;
    base.scheduler.failed = true;
    base.services[0].readiness_configured = Some(true);
    base.services[1].readiness_configured = Some(false);

    let ev = |v: serde_json::Value| -> crate::job::observations::JobEvent {
        serde_json::from_value(v).unwrap()
    };
    let events = vec![
        ev(serde_json::json!({"seq": 1, "ts_unix": 1000, "attempt": 0, "kind": "job.requeued"})),
        ev(
            serde_json::json!({"seq": 2, "ts_unix": 1002, "attempt": 0, "kind": "job.started", "is_resume": true}),
        ),
        ev(
            serde_json::json!({"seq": 3, "ts_unix": 1004, "attempt": 0, "kind": "service.started", "service": "api", "node": "n01"}),
        ),
        ev(
            serde_json::json!({"seq": 4, "ts_unix": 1006, "attempt": 0, "kind": "service.readiness_failed", "service": "api", "exit_code": 7}),
        ),
        ev(
            serde_json::json!({"seq": 5, "ts_unix": 1008, "attempt": 0, "kind": "service.backoff", "service": "api", "failure_restart_count": 1}),
        ),
        ev(
            serde_json::json!({"seq": 6, "ts_unix": 1010, "attempt": 0, "kind": "service.restarted", "service": "api", "restart_count": 1, "failure_restart_count": 1}),
        ),
        ev(
            serde_json::json!({"seq": 7, "ts_unix": 1012, "attempt": 0, "kind": "service.ready", "service": "api", "node": "n01"}),
        ),
        ev(
            serde_json::json!({"seq": 8, "ts_unix": 1014, "attempt": 0, "kind": "service.started", "service": "worker", "node": "n02"}),
        ),
        ev(
            serde_json::json!({"seq": 9, "ts_unix": 1015, "attempt": 0, "kind": "phase.entered", "phase": "load", "track": "main", "warn_after_seconds": 5}),
        ),
        ev(
            serde_json::json!({"seq": 10, "ts_unix": 1022, "attempt": 0, "kind": "phase.entered", "phase": "train", "track": "main", "warn_after_seconds": 10}),
        ),
        ev(
            serde_json::json!({"seq": 11, "ts_unix": 1024, "attempt": 0, "kind": "phase.entered", "phase": "ckpt", "track": "io", "warn_after_seconds": 3}),
        ),
        ev(
            serde_json::json!({"seq": 12, "ts_unix": 1028, "attempt": 0, "kind": "phase.overrun", "phase": "ckpt", "track": "io"}),
        ),
        ev(
            serde_json::json!({"seq": 13, "ts_unix": 1030, "attempt": 0, "kind": "phase.exited", "phase": "ckpt", "track": "io"}),
        ),
        ev(
            serde_json::json!({"seq": 14, "ts_unix": 1034, "attempt": 0, "kind": "job.graceful_stop_requested"}),
        ),
        ev(
            serde_json::json!({"seq": 15, "ts_unix": 1036, "attempt": 0, "kind": "service.exited", "service": "worker", "stop_reason": "graceful_stop"}),
        ),
        ev(
            serde_json::json!({"seq": 16, "ts_unix": 1038, "attempt": 0, "kind": "service.exited", "service": "api", "exit_code": 0}),
        ),
        // New attempt resets services & triggers another sequence.
        ev(serde_json::json!({"seq": 17, "ts_unix": 1040, "attempt": 1, "kind": "job.started"})),
        ev(
            serde_json::json!({"seq": 18, "ts_unix": 1042, "attempt": 1, "kind": "service.started", "service": "api"}),
        ),
        ev(
            serde_json::json!({"seq": 19, "ts_unix": 1044, "attempt": 1, "kind": "job.signal_received"}),
        ),
        ev(
            serde_json::json!({"seq": 20, "ts_unix": 1046, "attempt": 1, "kind": "service.exited", "service": "api", "exit_code": 137}),
        ),
        ev(
            serde_json::json!({"seq": 21, "ts_unix": 1050, "attempt": 1, "kind": "job.finished", "exit_code": 137}),
        ),
    ];

    let declared: Vec<crate::spec::PhaseSpec> = vec![
        serde_json::from_value(serde_json::json!({
            "name": "load",
            "enter": {"type": "marker"},
            "warn_after": "5s"
        }))
        .unwrap(),
    ];

    let mut state = crate::watch_ui::replay::ArchiveReplayState::new(
        Vec::new(),
        events.clone(),
        declared,
        1000,
        1050,
        true,
    );
    // At t=1000: job.requeued -> PENDING with detail "requeued".
    let s0 = state.materialize_snapshot(&base);
    assert_eq!(s0.scheduler.state, "PENDING");
    assert_eq!(s0.scheduler.detail.as_deref(), Some("requeued"));

    // At t=1006: api readiness_failed -> status "failed", exit_code 7.
    state.seek_to_unix(1006, 1.0);
    let s_fail = state.materialize_snapshot(&base);
    assert_eq!(s_fail.services[0].status.as_deref(), Some("failed"));
    assert_eq!(s_fail.services[0].last_exit_code, Some(7));

    // At t=1008: api backoff -> status "restarting".
    state.seek_to_unix(1008, 1.0);
    assert_eq!(
        state.materialize_snapshot(&base).services[0]
            .status
            .as_deref(),
        Some("restarting")
    );

    // At t=1010: api restarted -> status "starting", restart_count 1.
    state.seek_to_unix(1010, 1.0);
    let s_rest = state.materialize_snapshot(&base);
    assert_eq!(s_rest.services[0].status.as_deref(), Some("starting"));
    assert_eq!(s_rest.services[0].restart_count, Some(1));

    // At t=1028: load completed+overrun (7s >= 5s), train active (6s), io:ckpt overlay active+overrun.
    state.seek_to_unix(1028, 1.0);
    let s_phase = state.materialize_snapshot(&base);
    let strip = s_phase.phase_strip.as_ref().expect("phase strip");
    assert!(
        strip.main_phases.iter().any(|p| p.name == "load"
            && p.state == crate::job::LivePhaseStripItemState::CompletedOverrun)
    );
    assert!(strip.main_phases.iter().any(|p| p.name == "train"
        && p.state == crate::job::LivePhaseStripItemState::Active
        && p.elapsed_seconds == Some(6)));
    assert!(
        strip
            .active_overlays
            .iter()
            .any(|o| o.track == "io" && o.name == "ckpt" && o.overrun)
    );

    // At t=1034: graceful_stop_requested while api & worker still running -> detail mentions stopping.
    state.seek_to_unix(1034, 1.0);
    let s_stop = state.materialize_snapshot(&base);
    assert!(
        s_stop
            .scheduler
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("graceful stop requested"))
    );

    // At t=1038: worker stopped (stop_reason), api exited (0).
    state.seek_to_unix(1038, 1.0);
    let s_exited = state.materialize_snapshot(&base);
    assert_eq!(s_exited.services[0].status.as_deref(), Some("exited"));
    assert_eq!(s_exited.services[1].status.as_deref(), Some("stopped"));

    // At t=1044: attempt 1 signal_received while api running.
    state.seek_to_unix(1044, 1.0);
    let s_sig = state.materialize_snapshot(&base);
    assert_eq!(s_sig.attempt, Some(1));
    assert!(
        s_sig
            .scheduler
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("signal received"))
    );

    // At t=1050: job.finished with exit_code 137 (no explicit job_status) -> FAILED.
    state.seek_to_unix(1050, 1.0);
    let s_end = state.materialize_snapshot(&base);
    assert_eq!(s_end.scheduler.state, "FAILED");
    assert!(s_end.scheduler.terminal);
    assert!(s_end.scheduler.failed);

    // 3. step clamping & keyframe_timestamps downsampling (with ticks, events-only, and empty fallback).
    let ticks: Vec<TelemetryTickSample> = (0..20u64)
        .map(|i| TelemetryTickSample {
            at: Some(1000 + i * 5),
            gpu_util_pct: Some(50.0),
            ..TelemetryTickSample::default()
        })
        .collect();
    let mut tick_state = crate::watch_ui::replay::ArchiveReplayState::new(
        ticks,
        events,
        Vec::new(),
        1000,
        1105,
        true,
    );
    let kf = tick_state.keyframe_timestamps(5);
    assert!(kf.len() <= 5);
    assert_eq!(kf.first().copied(), Some(1000));
    assert_eq!(kf.last().copied(), Some(1105));
    assert!(!tick_state.step(0));
    assert!(!tick_state.step(-1)); // clamped at t0
    assert!(tick_state.step(1));
    assert!(tick_state.step(100)); // advances to last tick / t_end
    let _ = tick_state.step(1); // advances to t_end_unix when last tick < t_end_unix
    assert_eq!(tick_state.cursor_unix(), 1105);
    assert!(tick_state.step(-1));

    // Empty ticks + empty events -> 5s step clamping.
    let mut empty_state = crate::watch_ui::replay::ArchiveReplayState::new(
        Vec::new(),
        Vec::new(),
        Vec::new(),
        1000,
        1012,
        true,
    );
    assert!(empty_state.step(1));
    assert_eq!(empty_state.cursor_unix(), 1005);
    assert!(empty_state.step(10));
    assert_eq!(empty_state.cursor_unix(), 1012);
    assert!(!empty_state.step(1));
    assert!(empty_state.step(-10));
    assert_eq!(empty_state.cursor_unix(), 1000);
}

#[test]
fn log_tail_delete_truncate_seed_missing_dir_and_distinct_service_labels() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log_path = tmpdir.path().join("svc.log");

    // 1. seed_log_tail on empty path, missing file, directory, and empty file.
    let (lines, _) = seed_log_tail(Path::new(""), 10).unwrap();
    assert!(lines.is_empty());
    let (lines, _) = seed_log_tail(&log_path, 10).unwrap();
    assert!(lines.is_empty());
    let (lines, _) = seed_log_tail(tmpdir.path(), 10).unwrap();
    assert!(lines.is_empty());
    fs::write(&log_path, "").unwrap();
    let (lines, _) = seed_log_tail(&log_path, 10).unwrap();
    assert!(lines.is_empty());

    // 2. LogTail::poll on directory (non-file), delete, truncate, and head rewrite.
    let mut dir_tail = LogTail::new(tmpdir.path().to_path_buf());
    assert_eq!(dir_tail.poll().unwrap(), TailRead::default());

    fs::write(&log_path, "alpha-line\nbeta-line\n").unwrap();
    let (seeded, mut tail) = seed_log_tail(&log_path, 10).unwrap();
    assert_eq!(seeded, vec!["alpha-line", "beta-line"]);

    // In-place truncation shorter than offset -> LogRestart::Truncated.
    fs::write(&log_path, "short\n").unwrap();
    let read = tail.poll().unwrap();
    assert_eq!(read.restarted, Some(LogRestart::Truncated));
    assert_eq!(read.lines, vec!["short"]);

    // Same-length head rewrite in place -> LogRestart::Truncated.
    fs::write(&log_path, "other\n").unwrap();
    let read = tail.poll().unwrap();
    assert_eq!(read.restarted, Some(LogRestart::Truncated));
    assert_eq!(read.lines, vec!["other"]);

    // Delete file -> clean empty TailRead resetting offset; recreate -> reads fresh.
    fs::remove_file(&log_path).unwrap();
    assert_eq!(tail.poll().unwrap(), TailRead::default());
    fs::write(&log_path, "reborn\n").unwrap();
    let read = tail.poll().unwrap();
    assert_eq!(read.lines, vec!["reborn"]);

    // 3. distinct_service_labels collision numbering and width clamping.
    let g = Glyphs::for_style(&plain_style());
    let labels = distinct_service_labels(
        &[
            "distributed-worker-alpha-rank0",
            "distributed-worker-beta-rank0",
        ],
        10,
        &g,
    );
    assert_eq!(labels.len(), 2);
    assert_ne!(labels[0], labels[1]);
    assert!(labels[0].starts_with("1:"), "{labels:?}");
    assert!(labels[1].starts_with("2:"), "{labels:?}");
}

#[test]
fn app_loop_switch_job_withdraw_notify_exit_text_archive_config_and_terminal_helpers() {
    // 1. Scripted WatchEventSource loop: SwitchJob carrying command_hint + ExitTargets + notify_on_change.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let rec1 = write_local_watch_job_as(tmpdir.path(), "job-a", "COMPLETED", None);
    let rec2 = write_local_watch_job_as(tmpdir.path(), "job-b", "COMPLETED", None);
    let options = missing_scheduler_options();
    let snap1 =
        build_ps_snapshot_with_status(&rec1.compose_file, Some(&rec1.job_id), &options, None)
            .unwrap();
    let listed = vec![
        ListedJob {
            record: rec1.clone(),
            name: "job-a".into(),
            state: ListedJobState::Completed,
            state_at_unix: Some(100),
        },
        ListedJob {
            record: rec2.clone(),
            name: "job-b".into(),
            state: ListedJobState::Completed,
            state_at_unix: Some(200),
        },
    ];
    let mut harness = WatchHarness::new(snap1);
    harness.jobs = listed;
    harness.prefs.assume_new_submission = true;
    harness.prefs.notify = crate::term::TerminalNotificationMode::Off;
    let run = harness.run([
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::Stats),
        normal(WatchKey::NextJob),
        normal(WatchKey::Quit),
    ]);
    assert_eq!(
        run.result.targets,
        Some(ExitTargets {
            last_viewed: "job-b".into(),
            invoked: "job-a".into(),
        })
    );
    assert_eq!(run.result.hint_job.as_deref(), Some("job-a"));
    let exit_lines = exit_text_lines(&run.result, &plain_style());
    assert!(
        exit_lines
            .iter()
            .any(|l| l.contains("next command (job job-a):"))
    );
    assert!(
        exit_lines
            .iter()
            .any(|l| l.contains("Originally invoked: job job-a"))
    );

    // exit_text_lines with ANSI log tail + color enabled vs plain.
    let mut with_tail = run.result;
    with_tail.exit_tail = Some(ExitLogTail {
        service: "api".into(),
        lines: vec!["\x1b[31mred error\x1b[0m".into(), "plain line".into()],
    });
    let colored = exit_text_lines(&with_tail, &StyleContext::for_test(true, false));
    assert!(colored.iter().any(|l| l.contains("Last viewed: job job-b")));
    assert!(colored.iter().any(|l| l.contains(ANSI_RESET_ALL)));
    let plain = exit_text_lines(&with_tail, &plain_style());
    assert!(plain.iter().any(|l| l.contains("  red error")));

    // 2. prepare_archive_watch_config without a PTY.
    let mut archive_prefs = test_prefs();
    archive_prefs.archive_root = Some(tmpdir.path().to_path_buf());
    let cfg = crate::watch_ui::app::prepare_archive_watch_config(
        &rec1,
        Some("api"),
        40,
        archive_prefs,
        &options,
    )
    .expect("prepare archive config");
    assert!(cfg.prefs.archive_mode);
    assert!(cfg.prefs.readonly);
    assert_eq!(cfg.hold_on_exit, HoldOnExit::Always);
    assert_eq!(cfg.initial_service, Some("api"));
    assert!(!cfg.jobs.is_empty());

    // 3. HPC_COMPOSE_DISABLE_WATCH_UI=1 rejects run_watch_ui and run_watch_archive_ui before TTY entry.
    {
        struct EnvGuard {
            prev: Option<std::ffi::OsString>,
        }
        impl Drop for EnvGuard {
            fn drop(&mut self) {
                // SAFETY: guarded by global env_lock() for the lifetime of this block.
                unsafe {
                    match self.prev.take() {
                        Some(v) => {
                            std::env::set_var(crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV, v)
                        }
                        None => {
                            std::env::remove_var(crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV)
                        }
                    }
                }
            }
        }
        let _lock = crate::test_support::env_lock()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prev = std::env::var_os(crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV);
        let _restore = EnvGuard { prev };
        // SAFETY: guarded by global env_lock().
        unsafe {
            std::env::set_var(crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV, "1");
        }
        assert!(crate::watch_ui::terminal::watch_ui_disabled());
        let err1 =
            run_watch_ui(&rec1, &options, None, 10, HoldOnExit::Always, test_prefs()).unwrap_err();
        assert!(err1.to_string().contains("watch UI disabled"));
        let err2 = crate::watch_ui::app::run_watch_archive_ui(rec1.clone(), None, 10, test_prefs())
            .unwrap_err();
        assert!(err2.to_string().contains("watch UI disabled"));
    }

    // 4. terminal.rs pure helpers: signals, exit_request, WatchTerminatedBySignal, finish_post_entry_result, guard.
    #[cfg(unix)]
    {
        let sigint_bit = signal_bit(libc::SIGINT);
        let sigterm_bit = signal_bit(libc::SIGTERM);
        let sighup_bit = signal_bit(libc::SIGHUP);
        assert_eq!(signal_bit(libc::SIGUSR1), 0);
        assert_eq!(
            signal_from_mask(sigint_bit | sighup_bit | sigterm_bit),
            Some(libc::SIGTERM)
        );
        assert_eq!(
            signal_from_mask(sigint_bit | sighup_bit),
            Some(libc::SIGHUP)
        );
        assert_eq!(signal_from_mask(sigint_bit), Some(libc::SIGINT));
        assert_eq!(signal_from_mask(0), None);
        assert_eq!(clear_interrupt_bit(sigint_bit | sigterm_bit), sigterm_bit);
        assert_eq!(
            exit_status_for_signal(libc::SIGHUP),
            Some(128 + libc::SIGHUP)
        );
        assert_eq!(
            exit_status_for_signal(libc::SIGTERM),
            Some(128 + libc::SIGTERM)
        );
        assert_eq!(exit_status_for_signal(libc::SIGINT), None);
        assert_eq!(exit_request(sigterm_bit, false), Some(libc::SIGTERM));
        assert_eq!(exit_request(sighup_bit, false), Some(libc::SIGHUP));
        assert_eq!(exit_request(0, true), Some(libc::SIGHUP));
        assert_eq!(exit_request(sigint_bit, false), None);
    }
    let sig_err = WatchTerminatedBySignal { signum: 15 };
    assert_eq!(sig_err.to_string(), "watch UI terminated by signal 15");
    let wrapped = finish_post_entry_result::<()>(Err(anyhow::anyhow!("boom"))).unwrap_err();
    assert!(is_post_entry_watch_error(&wrapped));
    let passthrough = finish_post_entry_result::<()>(Err(wrapped)).unwrap_err();
    assert!(is_post_entry_watch_error(&passthrough));
    let guard = TerminalGuard::enter(false).unwrap();
    assert!(guard.panic_restore_armed());
    drop(guard);
    assert!(!TERMINAL_RESTORE_ARMED.load(Ordering::SeqCst));
    assert_eq!(fallback_terminal_size(Some("100"), Some("40")), (100, 40));
    assert_eq!(
        fallback_terminal_size(Some("bad"), None),
        (DEFAULT_WIDTH, DEFAULT_HEIGHT)
    );
    assert!(force_watch_ui_from_value(Some(OsStr::new("1"))));
    assert!(!force_watch_ui_from_value(Some(OsStr::new("0"))));
    assert!(!watch_ui_available(false, false, Some("dumb"), true, true));
    assert!(watch_ui_available(true, false, Some("dumb"), false, false));
}

#[test]
fn overlays_cover_help_confirm_collector_status_evidence_files_copy_and_job_picker_branches() {
    use crate::insight::patterns::{PatternFinding, PatternSeverity};
    use crate::watch_ui::overlays::{
        overlay_confirm, overlay_copy_menu, overlay_evidence, overlay_files_drawer, overlay_help,
        overlay_job_picker, scrolled_rows,
    };
    use crate::watch_ui::telemetry::PartialStretch;

    let g = Glyphs::for_style(&plain_style());
    let style = plain_style();

    // 1. help_entries + overlay_help: StopJob, failed job debug key, tiny terminal & scroll.
    let mut help_model = sample_watch_model();
    help_model.quit_action = QuitAction::StopJob;
    help_model.snapshot.scheduler.failed = true;
    let help_fm = WatchFrameModel::from(&help_model);
    let entries = help_entries(&help_fm);
    assert!(entries.iter().any(|(_, desc)| *desc == "stop job & quit"));
    assert!(entries.iter().any(|(key, _)| *key == "d"));
    let (tiny_help, _) = overlay_help(vec![String::new(); 3], &help_fm, &g, 20);
    assert_eq!(tiny_help.len(), 3);
    let (rows_small, first) = scrolled_rows(
        vec!["a".into(), "b".into(), "c".into(), "d".into()],
        2,
        10,
        &g,
        &style,
    );
    assert_eq!(rows_small, vec!["c".to_string(), "d".to_string()]);
    assert_eq!(first, 2);

    // 2. overlay_confirm: missing service target, cluster profile suffix, and tiny terminal.
    let mut confirm_model = sample_watch_model();
    confirm_model.hint_context.profile = Some("horeka".to_string());
    let confirm_fm = WatchFrameModel::from(&confirm_model);
    let (_, ok) = overlay_confirm(
        vec![String::new(); 12],
        &confirm_fm,
        ConfirmAction::RestartService,
        &g,
        60,
    );
    assert!(!ok);
    let (framed, ok) = overlay_confirm(
        vec![String::new(); 12],
        &confirm_fm,
        ConfirmAction::GracefulCancel,
        &g,
        60,
    );
    assert!(ok);
    assert!(framed.iter().any(|line| line.contains("horeka")));
    let (too_small, ok) = overlay_confirm(
        vec![String::new(); 1],
        &confirm_fm,
        ConfirmAction::GracefulCancel,
        &g,
        12,
    );
    assert!(!ok);
    assert!(too_small[0].contains("Too small"));

    // 3. collector_status_lines: complete-now-gaps-earlier, complete-running, complete-finished,
    //    and long reason truncated to 2 lines with ellipsis.
    let mk_cov =
        |degraded: bool, currently_degraded: bool, reason: Option<&str>| CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 2,
                degraded,
                currently_degraded: Some(currently_degraded),
                degraded_ticks: degraded.then_some(3),
                reason: reason.map(str::to_string),
            },
        };
    let recovered = collector_status_lines(
        &mk_cov(
            true,
            false,
            Some("transient sampling timeout across multiple compute nodes during high IO load"),
        ),
        true,
        &g,
        &style,
        24,
    );
    assert!(
        recovered
            .iter()
            .any(|line| line.contains("complete now, gaps earlier")),
        "{recovered:?}"
    );
    assert!(
        recovered.last().is_some_and(|l| l.contains(g.ellipsis)),
        "{recovered:?}"
    );
    let clean_running = collector_status_lines(&mk_cov(false, false, None), true, &g, &style, 60);
    assert!(clean_running.iter().any(|line| line.contains("complete")));
    let clean_done = collector_status_lines(&mk_cov(false, false, None), false, &g, &style, 60);
    assert!(clean_done.iter().any(|line| line.contains("complete")));

    // 4. overlay_evidence: >3 partial stretches overflow note + Critical/Warning/Info pattern severities
    //    + one-line wrap fallback on a short body.
    let mut ev_model = sample_watch_model();
    ev_model.telemetry.finished = Some(FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(90.0),
            largest_gap_s: 15.0,
            unobserved_seconds: Some(10.0),
            interval_seconds: 5,
            sample_count: 20,
            observed_nodes: 2,
            expected_nodes: 2,
            allocation_evidence: Some(AllocationEvidence::Complete),
        },
        findings: vec![
            PatternFinding {
                id: "crit".into(),
                severity: PatternSeverity::Critical,
                title: "Critical stall".into(),
                short_summary: "gpu stalled".into(),
                summary: "GPU stayed at zero for a long stretch during training".into(),
                window_rel_s: Some((10.0, 40.0)),
                evidence: Vec::new(),
            },
            PatternFinding {
                id: "info".into(),
                severity: PatternSeverity::Info,
                title: "Steady utilization".into(),
                short_summary: "steady".into(),
                summary: "Steady GPU utilization across the run".into(),
                window_rel_s: None,
                evidence: Vec::new(),
            },
        ],
        pattern_interval_seconds: 5,
        gpu_util: None,
        cpu_util: None,
        energy_wh: Some(12.0),
        energy_evidence: AllocationEvidence::Complete,
        idle_gpu_seconds: Some(5.0),
        idle_evidence: AllocationEvidence::Complete,
        partial_stretches: (0..5)
            .map(|i| PartialStretch {
                start_rel_s: (i * 10) as f64,
                end_rel_s: (i * 10 + 5) as f64,
                observed_nodes: 1,
                expected_nodes: 2,
            })
            .collect(),
        coverage_windows: Vec::new(),
        wall_seconds: Some(100),
        t0_unix: 1_000,
        t_end_unix: 1_100,
        ticks: Vec::new(),
    });
    let ev_fm = WatchFrameModel::from(&ev_model);
    let (ev_lines, _) = overlay_evidence(vec![String::new(); 18], &ev_fm, &g, 80, Some(5));
    let ev_text = ev_lines.join("\n");
    assert!(ev_text.contains("+2 more partial stretches"), "{ev_text}");
    assert!(ev_text.contains("Critical stall"), "{ev_text}");
    let (ev_tall, _) = overlay_evidence(vec![String::new(); 26], &ev_fm, &g, 80, Some(5));
    assert!(ev_tall.join("\n").contains("Steady utilization"));

    // 5. overlay_files_drawer: height < 4 early return, orphan bundle artifact, unknown kind,
    //    and omitted_artifact_files with no existing Artifacts group.
    let mut files_model = sample_watch_model();
    files_model.overlays.files = Some(JobFilesInventory {
        entries: vec![
            file_entry("artifact", "out/model.bin", Some("orphan-bundle")),
            file_entry("custom_kind", "misc/notes.txt", None),
        ],
        omitted_artifact_files: 0,
        truncated: false,
        quick_commands: Vec::new(),
    });
    let files_fm = WatchFrameModel::from(&files_model);
    let (short_drawer, scroll) = overlay_files_drawer(vec![String::new(); 3], &files_fm, &g, 60);
    assert_eq!(short_drawer.len(), 3);
    assert_eq!(scroll, 0);
    let (drawer, _) = overlay_files_drawer(vec![String::new(); 16], &files_fm, &g, 80);
    let drawer_text = drawer.join("\n");
    assert!(drawer_text.contains("orphan-bundle"), "{drawer_text}");
    assert!(drawer_text.contains("Other"), "{drawer_text}");

    files_model.overlays.files = Some(JobFilesInventory {
        entries: vec![file_entry("script", "job.sbatch", None)],
        omitted_artifact_files: 4,
        truncated: false,
        quick_commands: Vec::new(),
    });
    let files_fm2 = WatchFrameModel::from(&files_model);
    let (drawer2, _) = overlay_files_drawer(vec![String::new(); 16], &files_fm2, &g, 80);
    assert!(drawer2.join("\n").contains("Artifacts"));

    // 6. overlay_copy_menu: cursor line label, disabled entries (Err reason), and short-terminal 2-col layout.
    let mut copy_model = sample_watch_model();
    copy_model.archive_mode = true;
    copy_model.logs.lines = vec!["first line".to_string(), "second line".to_string()];
    copy_model.logs.cursor = Some(0);
    let copy_fm = WatchFrameModel::from(&copy_model);
    let tall_copy = overlay_copy_menu(vec![String::new(); 16], &copy_fm, None, &g, 80);
    assert!(tall_copy.join("\n").contains("cursor line"));
    let short_copy = overlay_copy_menu(vec![String::new(); 5], &copy_fm, None, &g, 60);
    assert_eq!(short_copy.len(), 5);

    // 7. overlay_job_picker: empty list, distinct project@profile places, and compact age prefix.
    let mut picker_model = sample_watch_model();
    picker_model.jobs.jobs = Vec::new();
    let picker_empty = overlay_job_picker(
        vec![String::new(); 10],
        &WatchFrameModel::from(&picker_model),
        &g,
        60,
    );
    assert!(picker_empty.join("\n").contains("no tracked jobs found"));

    let mut rec_a = picker_model.snapshot.record.clone();
    rec_a.job_id = "9001".to_string();
    rec_a.cluster_profile = Some("alpha".to_string());
    let mut rec_b = picker_model.snapshot.record.clone();
    rec_b.job_id = "9002".to_string();
    rec_b.cluster_profile = None;
    picker_model.jobs.jobs = vec![
        ListedJob {
            record: rec_a,
            name: "train".to_string(),
            state: ListedJobState::Running,
            state_at_unix: Some(940),
        },
        ListedJob {
            record: rec_b,
            name: "eval".to_string(),
            state: ListedJobState::Running,
            state_at_unix: Some(940),
        },
    ];
    picker_model.jobs.total = 2;
    let picker_fm = WatchFrameModel::from(&picker_model);
    let picker_lines = overlay_job_picker(vec![String::new(); 10], &picker_fm, &g, 52);
    let picker_text = picker_lines.join("\n");
    assert!(picker_text.contains("@alpha"), "{picker_text}");
}

#[test]
fn sampler_and_metrics_tail_cover_restart_truncation_watchdog_merge_and_coverage_branches() {
    use crate::watch_ui::sampler::WatchMetricsTail;

    let tmp = tempfile::tempdir().expect("tmpdir");

    // 1. read_sampler_lines: file deleted after partial read => Restart; path beneath regular file => at_end = false.
    let log_file = tmp.path().join("sample.jsonl");
    fs::write(&log_file, "line1\n").expect("write");
    let mut cursor = SamplerFileCursor::default();
    assert!(matches!(
        read_sampler_lines(&log_file, &mut cursor),
        SamplerFileRead::Lines(ref lines) if lines == &vec!["line1".to_string()]
    ));
    fs::remove_file(&log_file).expect("remove");
    assert!(matches!(
        read_sampler_lines(&log_file, &mut cursor),
        SamplerFileRead::Restart
    ));

    let blocker = tmp.path().join("blocker");
    fs::write(&blocker, "x").expect("write blocker");
    let mut err_cursor = SamplerFileCursor::default();
    assert!(matches!(
        read_sampler_lines(&blocker.join("child.jsonl"), &mut err_cursor),
        SamplerFileRead::Lines(ref lines) if lines.is_empty()
    ));
    assert!(!err_cursor.at_end);

    // 2. WatchMetricsTail: watchdog phase window extraction + meta.json removal + truncation restart across files.
    let mut record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let compose_with_watchdog = tmp.path().join("watchdog-compose.yaml");
    fs::write(
        &compose_with_watchdog,
        r#"
version: "2"
slurm:
  cache_dir: /scratch/cache
  watchdog:
    enabled: true
    gpu:
      window: 40m
  phases:
    - name: train
      enter:
        type: marker
        name: train_start
      watchdog:
        gpu:
          window: 90m
services:
  app:
    image: alpine:3.20
    command: ["sh", "-c", "sleep 1"]
"#,
    )
    .expect("write compose");
    record.compose_file = compose_with_watchdog;
    record.config_snapshot_yaml = None;

    let job_root = runtime_job_root_for_record(&record);
    let metrics_dir = job_root.join("attempts").join("0").join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        metrics_dir.join("meta.json"),
        r#"{"schema_version":1,"interval_seconds":5,"collectors":["gpu","cpu","slurm"]}"#,
    )
    .expect("meta.json");
    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let gpu_line = |s: u64| {
        format!(
            "{{\"sampled_at\":\"2026-12-10T10:00:{s:02}Z\",\"node\":\"n1\",\"index\":\"0\",\"utilization_gpu\":\"50\"}}\n"
        )
    };
    let cpu_line = |s: u64, node: &str| {
        format!(
            "{{\"sampled_at\":\"2026-12-10T10:00:{s:02}Z\",\"node\":\"{node}\",\"cpu_pct\":\"25.0\",\"rss_mib\":\"100\"}}\n"
        )
    };
    let cov_line = |s: u64, collector: &str| {
        format!(
            "{{\"ts\":{},\"collector\":\"{collector}\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1}}\n",
            start + s
        )
    };
    let slurm_line = |s: u64| format!("{{\"ts\":{},\"step\":\"0\",\"rss_mib\":100}}\n", start + s);

    fs::write(metrics_dir.join("gpu.jsonl"), gpu_line(0)).expect("gpu");
    fs::write(metrics_dir.join("cpu.jsonl"), cpu_line(0, "n1")).expect("cpu");
    fs::write(metrics_dir.join("coverage.jsonl"), cov_line(0, "gpu")).expect("cov");
    fs::write(metrics_dir.join("slurm.jsonl"), slurm_line(0)).expect("slurm");

    let mut metrics_tail = WatchMetricsTail::new(record.clone());
    let stats_opts = crate::job::StatsOptions::default();
    let sched = sample_snapshot().scheduler;
    let obs = crate::job::observations::JobObservation::for_polling(&record, start + 10);
    let _ = metrics_tail.poll_live_stats(start + 10, &stats_opts, sched.clone(), &obs);

    // Truncate each of gpu, cpu, coverage, slurm in turn to trigger WatchMetricsTail restart paths.
    for file_name in ["gpu.jsonl", "cpu.jsonl", "coverage.jsonl", "slurm.jsonl"] {
        fs::write(metrics_dir.join(file_name), "").expect("truncate");
        let _ = metrics_tail.poll_live_stats(start + 15, &stats_opts, sched.clone(), &obs);
        // Repopulate so the next file has offset > 0 before truncation.
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_line(5)).expect("gpu");
        fs::write(metrics_dir.join("cpu.jsonl"), cpu_line(5, "n1")).expect("cpu");
        fs::write(metrics_dir.join("coverage.jsonl"), cov_line(5, "gpu")).expect("cov");
        fs::write(metrics_dir.join("slurm.jsonl"), slurm_line(5)).expect("slurm");
        let _ = metrics_tail.poll_live_stats(start + 20, &stats_opts, sched.clone(), &obs);
    }

    // Remove meta.json to hit meta_stamp clearing, then replace with directory to hit !meta.is_file().
    fs::remove_file(metrics_dir.join("meta.json")).expect("rm meta");
    let _ = metrics_tail.poll_live_stats(start + 25, &stats_opts, sched.clone(), &obs);
    fs::create_dir(metrics_dir.join("meta.json")).expect("dir meta");
    let _ = metrics_tail.poll_live_stats(start + 30, &stats_opts, sched, &obs);
    fs::remove_dir(metrics_dir.join("meta.json")).expect("rmdir meta");

    // 3. SamplerTail: meta interval refresh, malformed lines, overlapping GPU/CPU/coverage ticks
    //    within interval/2 (testing can_merge_with false branches), CPU per-node gap tracking,
    //    and non-gpu primary_coverage fallback.
    let record2 = write_local_watch_job_as(tmp.path(), "local-watch-ui-124", "RUNNING", None);
    let dir2 = runtime_job_root_for_record(&record2)
        .join("attempts")
        .join("0")
        .join("metrics");
    fs::create_dir_all(&dir2).expect("dir2");
    fs::write(dir2.join("meta.json"), r#"{"interval_seconds":6}"#).expect("meta2");
    fs::write(
        dir2.join("coverage.jsonl"),
        format!(
            "not-json\n{}\n{}\n",
            cov_line(0, "slurm").trim_end(),
            cov_line(1, "slurm").trim_end(),
        ),
    )
    .expect("cov2");
    fs::write(
        dir2.join("cpu.jsonl"),
        format!(
            "bad-json\n{{\"sampled_at\":\"bad-ts\",\"node\":\"n1\"}}\n{}{}{}",
            cpu_line(0, "n1"),
            cpu_line(1, "n1"),
            cpu_line(25, "n1"),
        ),
    )
    .expect("cpu2");
    let mut tail2 = SamplerTail::new(record2);
    let emitted = tail2.poll(true);
    assert!(!emitted.is_empty());
    // Update meta.json and re-poll in the same directory to hit interval refresh.
    fs::write(dir2.join("meta.json"), r#"{"interval_seconds":8}"#).expect("meta2 update");
    // Write overlapping GPU rows + bad GPU rows and truncate cpu.jsonl to hit cpu restart branch.
    fs::write(
        dir2.join("gpu.jsonl"),
        format!(
            "bad-json\n{{\"sampled_at\":\"bad-ts\",\"node\":\"n1\",\"index\":\"0\"}}\n{}{}",
            gpu_line(30),
            gpu_line(31),
        ),
    )
    .expect("gpu2");
    fs::write(dir2.join("cpu.jsonl"), "").expect("truncate cpu2");
    let _ = tail2.poll(true);
    assert!(tail2.max_per_node_gap_seconds(false, Some(start + 80)) > 0);
}
