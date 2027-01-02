//! Preferences, terminal plumbing, phase strip, and action helper tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// Preferences, terminal plumbing, and helpers
// ---------------------------------------------------------------------------

#[test]
fn env_refresh_interval_opt_parses_and_clamps() {
    assert_eq!(env_refresh_interval_opt(None, 100, 60_000), None);
    assert_eq!(env_refresh_interval_opt(Some("nope"), 100, 60_000), None);
    assert_eq!(
        env_refresh_interval_opt(Some("10"), 100, 60_000),
        Some(Duration::from_millis(100))
    );
    assert_eq!(
        env_refresh_interval_opt(Some("999999"), 100, 60_000),
        Some(Duration::from_millis(60_000))
    );
    assert_eq!(
        env_refresh_interval_opt(Some(" 2500 "), 100, 60_000),
        Some(Duration::from_millis(2500))
    );
}

#[test]
fn watch_prefs_resolve_reads_settings_and_defaults_to_adaptive_refresh() {
    use crate::context::WatchSettings;
    let prefs = WatchPrefs::resolve(&WatchSettings {
        sort: Some("triage".into()),
        wrap: Some(true),
        refresh_ms: Some(250),
        metrics_refresh_ms: Some(2000),
        mouse: Some(true),
    });
    assert_eq!(prefs.sort, ServiceSort::Triage);
    assert!(prefs.wrap);
    assert_eq!(prefs.data_refresh, Some(Duration::from_millis(250)));
    assert_eq!(prefs.metrics_refresh, Duration::from_millis(2000));
    assert!(prefs.mouse);
    assert_eq!(prefs.quit_action, QuitAction::Detach);

    let defaults = WatchPrefs::resolve(&WatchSettings::default());
    assert_eq!(defaults.sort, ServiceSort::Spec);
    assert!(!defaults.wrap);
    assert_eq!(defaults.data_refresh, None);
    assert_eq!(defaults.metrics_refresh, METRICS_REFRESH_INTERVAL);
}

#[test]
fn env_and_terminal_helpers_cover_force_and_fallback_paths() {
    assert!(force_watch_ui_from_value(Some(OsStr::new("1"))));
    assert!(!force_watch_ui_from_value(Some(OsStr::new("0"))));
    assert!(!force_watch_ui_from_value(None));

    assert!(watch_ui_available(true, false, Some("dumb"), false, false));
    assert!(watch_ui_available(
        false,
        false,
        Some("xterm-256color"),
        true,
        true
    ));
    assert!(!watch_ui_available(false, false, Some("dumb"), true, true));
    assert!(!watch_ui_available(false, false, Some("DUMB"), true, true));
    assert!(!watch_ui_available(
        false,
        false,
        Some("xterm-256color"),
        true,
        false
    ));
    assert!(!watch_ui_available(true, true, None, true, true));

    assert_eq!(fallback_terminal_size(Some("101"), Some("33")), (101, 33));
    assert_eq!(
        fallback_terminal_size(Some("bad"), Some("also-bad")),
        (DEFAULT_WIDTH, DEFAULT_HEIGHT)
    );
    assert_eq!(parse_terminal_env_size(Some("72"), DEFAULT_WIDTH), 72);
}

#[test]
fn command_hints_preserve_conditional_shell_quoting_and_exact_bytes() {
    let mut record = sample_snapshot().record;
    record.compose_file = PathBuf::from("/tmp/team dir/demo'spec.yaml");
    record.job_id = "job:17".into();

    assert_eq!(
        command_hint_for_key(CopyKey::Debug, &record, None),
        "hpc-compose debug -f '/tmp/team dir/demo'\\''spec.yaml' --job-id job:17"
    );
    assert_eq!(
        command_hint_for_key(CopyKey::Logs, &record, Some("api worker's")),
        "hpc-compose logs -f '/tmp/team dir/demo'\\''spec.yaml' --job-id job:17 --service 'api worker'\\''s' --lines 200"
    );
    assert_eq!(
        command_hint_for_key(CopyKey::Logs, &record, None),
        "hpc-compose logs -f '/tmp/team dir/demo'\\''spec.yaml' --job-id job:17 --lines 200"
    );
    assert_eq!(
        command_hint_for_key(CopyKey::Stats, &record, None),
        "hpc-compose stats -f '/tmp/team dir/demo'\\''spec.yaml' --job-id job:17"
    );
}

#[test]
fn base64_and_osc52_match_rfc4648_vectors() {
    assert_eq!(base64_encode(b""), "");
    assert_eq!(base64_encode(b"f"), "Zg==");
    assert_eq!(base64_encode(b"fo"), "Zm8=");
    assert_eq!(base64_encode(b"foo"), "Zm9v");
    assert_eq!(base64_encode(b"foob"), "Zm9vYg==");
    assert_eq!(base64_encode(b"fooba"), "Zm9vYmE=");
    assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
    assert_eq!(osc52_sequence("hi"), "\u{1b}]52;c;aGk=\u{7}");
}

#[test]
fn should_hold_on_exit_matches_policy_and_terminal_outcome() {
    let terminal = |state: &str, failed: bool| SchedulerStatus {
        state: state.into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed,
        detail: None,
    };
    let completed = WatchOutcome::Completed(terminal("COMPLETED", false));
    let failed = WatchOutcome::Failed(terminal("FAILED", true));
    let unknown = WatchOutcome::Unknown(terminal("unknown", false));
    let interrupted = WatchOutcome::Interrupted(terminal("RUNNING", false));

    for outcome in [&completed, &failed, &unknown, &interrupted] {
        assert!(!should_hold_on_exit(HoldOnExit::Never, outcome));
    }
    assert!(!should_hold_on_exit(HoldOnExit::Failure, &completed));
    assert!(should_hold_on_exit(HoldOnExit::Failure, &failed));
    assert!(should_hold_on_exit(HoldOnExit::Always, &completed));
    assert!(should_hold_on_exit(HoldOnExit::Always, &failed));
    assert!(!should_hold_on_exit(HoldOnExit::Always, &unknown));
}

#[test]
fn watch_opens_on_the_failing_service_when_no_service_is_named() {
    let mut snapshot = sample_snapshot();
    let worker = snapshot
        .services
        .iter_mut()
        .position(|row| row.service_name == "worker")
        .expect("worker row");
    assert_eq!(initial_selected_index(&snapshot, None).expect("default"), 0);
    snapshot.services[worker].status = Some("failed".into());
    snapshot.services[worker].last_exit_code = Some(137);
    assert_eq!(
        initial_selected_index(&snapshot, None).expect("default"),
        worker
    );
    // A named service still wins over the failing one.
    assert_eq!(
        initial_selected_index(&snapshot, Some(&snapshot.services[0].service_name.clone()))
            .expect("named"),
        0
    );
}

#[test]
fn an_ended_service_is_not_shown_waiting_for_its_probe() {
    let mut model = sample_watch_model();
    let index = model.snapshot.services.len() - 1;
    let row = &mut model.snapshot.services[index];
    row.status = Some("exited".into());
    row.last_exit_code = Some(0);
    row.readiness_configured = Some(true);
    row.healthy = Some(false);
    let name = row.service_name.clone();
    // Not ranked as a failing probe, so `watch` does not open on it.
    assert_eq!(service_triage_rank(&model.snapshot.services[index]), 2);
    model.selected_index = index;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 150, 46));
    let table_row = lines
        .iter()
        .find(|line| line.contains(&format!(" {name} ")) && line.contains("probe"))
        .unwrap_or_else(|| panic!("{name} row:\n{}", lines.join("\n")));
    assert!(table_row.contains("probe \u{2014}"), "{table_row}");
    assert!(!table_row.contains('\u{2026}'), "{table_row}");
    assert_eq!(
        readiness_label(&model.snapshot.services[index]),
        "- (ended)"
    );
}

#[test]
fn selection_helpers_clamp_filter_and_preserve_names() {
    let snapshot = sample_snapshot();
    assert_eq!(initial_selected_index(&snapshot, None).expect("default"), 0);
    assert_eq!(
        initial_selected_index(&snapshot, Some("worker")).expect("worker"),
        1
    );
    assert!(
        initial_selected_index(&snapshot, Some("missing"))
            .expect_err("missing")
            .to_string()
            .contains("service 'missing' not found in tracked job")
    );
    assert_eq!(filtered_services(&snapshot.services, None).len(), 2);
    assert_eq!(filtered_services(&snapshot.services, Some("work")).len(), 1);
    assert_eq!(
        preserve_selected_index(
            &snapshot.services,
            None,
            ServiceSort::Spec,
            Some("worker"),
            0
        ),
        1
    );
    assert_eq!(apply_watch_key(0, 3, WatchKey::Up), 0);
    assert_eq!(apply_watch_key(2, 3, WatchKey::Down), 2);
    assert_eq!(apply_watch_key(1, 3, WatchKey::Last), 2);
    assert_eq!(apply_watch_key(1, 0, WatchKey::Down), 0);
}

#[test]
fn request_service_restart_writes_named_request() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut record = sample_snapshot().record;
    record.submit_dir = tmpdir.path().to_path_buf();
    assert!(restart_supported(
        &record,
        &status("RUNNING", SchedulerSource::Squeue)
    ));
    let slurm_path = request_service_restart(&record, "api").expect("write slurm request");
    assert!(
        slurm_path.to_string_lossy().contains("/control/restart/"),
        "{}",
        slurm_path.display()
    );
    assert_eq!(
        fs::read_to_string(&slurm_path).expect("read request"),
        "api\n"
    );

    record.backend = SubmissionBackend::Local;
    assert!(restart_supported(
        &record,
        &status("RUNNING", SchedulerSource::Squeue)
    ));
    let local_path = request_service_restart(&record, "api").expect("write local request");
    assert_eq!(
        fs::read_to_string(&local_path).expect("read request"),
        "api\n"
    );
}

#[test]
fn log_severity_and_match_helpers() {
    assert_eq!(log_severity("[ERROR] boom"), Some(LogSeverity::Error));
    assert_eq!(log_severity("level=warn retrying"), Some(LogSeverity::Warn));
    assert_eq!(
        log_severity("thread 'main' panicked"),
        Some(LogSeverity::Error)
    );
    assert_eq!(log_severity("terror is not a level"), None);

    let lines = [
        "api ok".to_string(),
        "\x1b[1mAPI\x1b[0m ready".to_string(),
        "db idle".to_string(),
    ];
    assert_eq!(count_log_matches(&lines, "api"), 2);
    assert_eq!(count_log_matches(&lines, ""), 0);
    let colored = StyleContext::for_test(true, true);
    assert!(highlight_matches("nothing here", "zzz", &colored).is_none());
    assert!(highlight_matches("hello", "hello", &plain_style()).is_none());
    let highlighted = highlight_matches("hello WORLD", "world", &colored).expect("match");
    assert_eq!(strip_ansi_for_snapshot(&highlighted), "hello WORLD");
}

#[test]
fn terminal_cell_helpers_preserve_graphemes_and_ansi_styles() {
    assert_eq!(visible_width("e\u{301}x"), 2);
    assert_eq!(truncate_cell("e\u{301}x", 1), "e\u{301}");
    assert_eq!(truncate_cell("A漢B", 3), "A漢");
    let truncated = fit_line("\x1b[31mabcdef\x1b[39m", 4);
    assert_eq!(visible_width(&truncated), 4);
    assert!(truncated.ends_with(ANSI_RESET_ALL));
    assert_eq!(pad_line("漢字", 3), "漢 ");
    assert_eq!(
        wrap_cells("漢字ab", 4),
        vec!["漢字".to_string(), "ab".to_string()]
    );
    assert_eq!(wrap_cells("e\u{301}fg", 4), vec!["e\u{301}fg".to_string()]);
    assert_eq!(skip_cells("abcdef", 2), "cdef");
    assert_eq!(skip_cells("漢字ab", 2), "字ab");
    assert_eq!(format_compact_duration(45), "45s");
    assert_eq!(format_compact_duration(725), "12m05");
    assert_eq!(format_compact_duration(11_040), "3h04");
}

#[test]
fn frame_renderer_tracks_rows_and_handles_resize() {
    let mut renderer = FrameRenderer::new();
    renderer.render("a\nb\nc", (3, 3)).expect("initial paint");
    assert_eq!(renderer.previous_lines, vec!["a", "b", "c"]);
    renderer.render("a\nb\nc", (3, 3)).expect("identical paint");
    renderer.render("a\nb", (3, 3)).expect("shorter paint");
    assert_eq!(renderer.previous_lines, vec!["a", "b"]);
    renderer.render("x\ny", (2, 2)).expect("resized paint");
    assert_eq!(renderer.last_size, Some((2, 2)));
}

#[test]
fn ctrl_c_during_the_startup_probe_returns_before_the_watch_ui_starts() {
    let running = status("RUNNING", SchedulerSource::Squeue);
    let mut finished = status("COMPLETED", SchedulerSource::Sacct);
    finished.terminal = true;
    let mut crashed = status("FAILED", SchedulerSource::Sacct);
    crashed.terminal = true;
    crashed.failed = true;
    assert_eq!(startup_interrupt_outcome(&running), None);
    {
        let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();
        // A live job is detached from; a finished one reports its outcome.
        assert_eq!(
            startup_interrupt_outcome(&running),
            Some(WatchOutcome::Interrupted(running.clone()))
        );
        assert_eq!(
            startup_interrupt_outcome(&finished),
            Some(WatchOutcome::Completed(finished.clone()))
        );
        assert_eq!(
            startup_interrupt_outcome(&crashed),
            Some(WatchOutcome::Failed(crashed))
        );
    }

    // End to end: a running local job returns at once instead of entering the
    // event loop. The run happens on its own thread so a regression fails
    // this test instead of hanging it on terminal input.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmpdir.path(), "RUNNING", Some(std::process::id()));
    let (done_tx, done_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();
        let outcome = run_watch_ui(
            &record,
            &missing_scheduler_options(),
            None,
            5,
            HoldOnExit::Always,
            test_prefs(),
        )
        .map_err(|err| format!("{err:#}"));
        let _ = done_tx.send(outcome);
    });
    let outcome = done_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("Ctrl-C before startup must not enter the watch UI")
        .expect("run watch ui");
    assert!(
        matches!(&outcome, WatchOutcome::Interrupted(status) if status.state == "RUNNING"),
        "{outcome:?}"
    );
}

#[test]
fn terminal_guard_and_run_watch_ui_cover_interactive_paths() {
    let guard = TerminalGuard::enter(false).expect("enter terminal guard");
    assert!(guard.panic_restore_armed());
    drop(guard);
    assert!(!TERMINAL_RESTORE_ARMED.load(Ordering::SeqCst));

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmpdir.path(), "COMPLETED", None);

    // The worker builds snapshots through the prefetched-status path.
    let options = missing_scheduler_options();
    let snapshot =
        build_ps_snapshot_with_status(&record.compose_file, Some(&record.job_id), &options, None)
            .expect("snapshot");
    assert!(snapshot.services.len() >= 2);
    assert!(snapshot.scheduler.terminal);

    let outcome = run_watch_ui(&record, &options, None, 5, HoldOnExit::Never, test_prefs())
        .expect("run watch ui");
    assert!(matches!(outcome, WatchOutcome::Completed(_)));

    // Navigation against a real record and runtime state.
    let second = snapshot.services[1].service_name.clone();
    let run = WatchHarness::new(snapshot).run([normal(WatchKey::Down)]);
    assert!(matches!(run.result.outcome, WatchOutcome::Completed(_)));
    assert_eq!(
        run.result.state.selected_service.as_deref(),
        Some(second.as_str())
    );
}

#[test]
fn confirm_modal_requires_y_only_and_readonly_blocks_mutations() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let restart_dir = runtime_job_root_for_record(&record)
        .join("control")
        .join("restart");
    let stop_file = runtime_job_root_for_record(&record)
        .join("control")
        .join("stop.request");

    // Enter in Confirm mode intentionally maps to None (does nothing).
    assert_eq!(
        map_key_event(
            key(KeyCode::Enter, KeyModifiers::NONE),
            InputMode::Confirm(ConfirmAction::RestartService),
        ),
        None
    );
    assert_eq!(
        map_key_event(
            key(KeyCode::Char('y'), KeyModifiers::NONE),
            InputMode::Confirm(ConfirmAction::RestartService),
        ),
        Some(WatchInput::Confirm(ConfirmKey::Yes))
    );
    assert_eq!(
        map_key_event(
            key(KeyCode::Char('n'), KeyModifiers::NONE),
            InputMode::Confirm(ConfirmAction::RestartService),
        ),
        Some(WatchInput::Confirm(ConfirmKey::Cancel))
    );

    // `r` followed by cancel does NOT write a restart file.
    let cancelled = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Cancel),
    ]);
    assert_eq!(
        cancelled.result.state.notice.as_deref(),
        Some("Restart dismissed. No request sent.")
    );
    assert!(!restart_dir.exists());

    // `c` followed by `y` on a running job writes control/stop.request
    // (graceful stop, never scancel).
    let stopped = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::GracefulCancel),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    assert!(
        stopped
            .result
            .state
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("graceful stop requested"))
    );
    assert!(stop_file.is_file());

    // `--readonly` blocks both `r` and `c` without entering confirm mode.
    let mut ro_harness = WatchHarness::new(snapshot);
    ro_harness.prefs.readonly = true;
    let ro = ro_harness.run([normal(WatchKey::Restart)]);
    assert_eq!(ro.result.state.input_mode, InputMode::Normal);
    assert_eq!(
        ro.result.state.notice.as_deref(),
        Some("read-only mode: mutating controls disabled")
    );
}

#[test]
fn hint_context_preserves_overlays_profile_remote_and_yank_sets_exit_hint() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.record.overlay_files = vec![tmpdir.path().join("haicore.yaml")];
    snapshot.record.cluster_profile = Some("haicore".to_string());

    let mut harness = WatchHarness::new(snapshot);
    harness.prefs.hint_remote = Some("user@haicore".to_string());
    let run = harness.run([normal(WatchKey::Yank), WatchInput::Copy(CopyKey::Logs)]);
    let hint = run.result.command_hint.expect("y l must set command_hint");
    assert!(hint.contains("--remote=user@haicore"), "{hint}");
    assert!(hint.contains("haicore.yaml"), "{hint}");
    assert!(hint.contains("--profile haicore"), "{hint}");
    assert!(hint.contains("--service api"), "{hint}");
    assert!(
        run.result
            .state
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("OSC 52")),
        "{:?}",
        run.result.state.notice
    );
}

#[test]
fn golden_frames_cover_short_narrow_standard_wide_and_ascii_breakpoints() {
    let mut model = sample_watch_model();
    model.snapshot.services[0].status = Some("stopped".into());
    model.snapshot.services[1].status = Some("restarting".into());
    // The allocation spans three nodes; node03 sends no GPU samples.
    model.snapshot.services[0].nodelist = Some("node01".into());
    model.snapshot.services[1].nodelist = Some("node[01-03]".into());
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        cpu_util_pct: Some(55.0),
        max_rss_bytes: Some(8 * 1024 * 1024 * 1024),
        sample_age_seconds: Some(75),
        warnings: vec!["TELEMETRY DEGRADED: gpu covers 2/3 nodes".into()],
        collector_coverages: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: crate::job::CollectorCoverage {
                scope: crate::job::CollectorCoverageScope::Allocation,
                expected_nodes: 3,
                observed_nodes: 2,
                degraded: true,
                currently_degraded: None,
                degraded_ticks: Some(4),
                reason: Some("node03 timed out".into()),
            },
        }],
        watchdog_summary: Some("idle GPUs".into()),
        expected_nodes: 3,
        terminal_summary: Some(WatchTerminalSummary {
            duration_seconds: Some(125),
            gpu_energy_wh: Some(42.5),
            gpu_idle_seconds: Some(30),
            uptime_pct: Some(67.0),
            gap_seconds: Some(41),
            supports_allocation_conclusions: Some(false),
            ..WatchTerminalSummary::default()
        }),
        ..WatchTelemetry::default()
    });
    model.telemetry.history = vec![
        TelemetryTickSample {
            gpu_util_pct: Some(25.0),
            vram_pct: Some(40.0),
            power_w: Some(200.0),
            cpu_util_pct: Some(50.0),
            ..TelemetryTickSample::default()
        },
        TelemetryTickSample {
            degraded_or_missing: true,
            ..TelemetryTickSample::default()
        },
    ];

    for unicode in [true, false] {
        let mut m = model.clone();
        m.style = plain_style().with_unicode(unicode);
        // Short 80x8: alert count chip in title row.
        let short8 = render_watch_frame(&m, 80, 8);
        assert_frame_fits(&short8, 80, 8);
        let lines8 = canonical_frame_lines(&short8);
        assert!(
            lines8[0].contains(if unicode { "\u{25b2}" } else { "!" }),
            "short 80x8 must show alert chip in title: {}",
            lines8[0]
        );
        // Narrow 80x24: STOP & RESTRT labels + dedicated attention row.
        let narrow = render_watch_frame(&m, 80, 24);
        assert_frame_fits(&narrow, 80, 24);
        assert!(narrow.contains("STOP"));
        assert!(narrow.contains("RESTRT"));
        assert!(narrow.contains("TELEMETRY DEGRADED"));
        // Standard 120x36: with `worker` (`node[01-03]`) selected, the silent
        // node in its nodelist surfaces first, by name, with the hatch.
        let mut on_worker = m.clone();
        on_worker.selected_index = 1;
        let std = render_watch_frame(&on_worker, 120, 36);
        assert_frame_fits(&std, 120, 36);
        assert!(
            std.contains(if unicode {
                "node03   \u{2571} no samples"
            } else {
                "node03   / no samples"
            }),
            "{}",
            canonical_frame_lines(&std).join("\n")
        );
        // Without a node list naming it on the selected service (or any service),
        // the silent allocation node is counted under "Allocation GPUs".
        let mut unnamed = m.clone();
        unnamed.selected_index = 1;
        unnamed.snapshot.services[1].nodelist = None;
        assert!(render_watch_frame(&unnamed, 120, 36).contains(if unicode {
            "+1 node  \u{2571} no samples"
        } else {
            "+1 node  / no samples"
        }));
        // Wide 160x45: synchronized telemetry band + missing-bucket hatch + phase strip.
        let wide = render_watch_frame(&m, 160, 45);
        assert_frame_fits(&wide, 160, 45);
        assert!(wide.contains("queue "), "the stage trail");
        assert!(wide.contains("GPU %"));
        assert!(wide.contains("NODES"));
        assert!(wide.contains(if unicode { "\u{2571}" } else { "/" }));
    }

    // Evidence overlay (`v`) and Archive replay mode.
    let mut ev = model.clone();
    ev.overlays.active_overlay = ActiveOverlay::Evidence;
    ev.archive_mode = true;
    ev.readonly = true;
    let ev_frame = render_watch_frame(&ev, 120, 30);
    assert_frame_fits(&ev_frame, 120, 30);
    assert!(ev_frame.contains("\u{25b6} ARCHIVE \u{00b7} offline replay"));
    assert!(ev_frame.contains("Data Quality & Patterns"));
    // Totals the telemetry cannot fully support read as lower bounds.
    assert!(
        ev_frame.contains("GPU energy \u{2265}42.5 Wh · lower bound"),
        "{ev_frame}"
    );
    assert!(
        ev_frame.contains("Idle GPU time \u{2265}30 GPU-s · lower bound"),
        "{ev_frame}"
    );
}

#[test]
fn power_navigation_keys_jump_pause_toggle_evidence_and_cycle_band() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let run = WatchHarness::new(snapshot).run([
        normal(WatchKey::SelectNumber(2)),
        normal(WatchKey::TogglePause),
        normal(WatchKey::ToggleEvidence),
        normal(WatchKey::CycleBandMode),
    ]);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
    assert!(!run.result.state.follow_logs);
    assert!(run.result.state.active_overlay == ActiveOverlay::Evidence);
    assert_eq!(run.result.state.band_mode, BandMode::On);
}

#[test]
fn render_phase_strip_displays_declared_phases_overruns_and_overlays() {
    let mut model = sample_watch_model();
    model.overlays.band_mode = BandMode::On;
    model.snapshot.phase_strip = Some(crate::job::LivePhaseStrip {
        main_phases: vec![
            crate::job::LivePhaseStripItem {
                name: "model_load".into(),
                state: crate::job::LivePhaseStripItemState::Completed,
                iteration: 1,
                expected_count: None,
                elapsed_seconds: Some(18),
                expect_seconds: Some(60),
                warn_after_seconds: Some(300),
            },
            crate::job::LivePhaseStripItem {
                name: "epoch".into(),
                state: crate::job::LivePhaseStripItemState::Overrun,
                iteration: 3,
                expected_count: Some(10),
                elapsed_seconds: Some(612),
                expect_seconds: Some(120),
                warn_after_seconds: Some(600),
            },
        ],
        active_overlays: vec![crate::job::LivePhaseOverlayItem {
            track: "io".into(),
            name: "checkpoint_flush".into(),
            elapsed_seconds: 5,
            overrun: false,
        }],
    });
    let frame = render_watch_frame(&model, 140, 26);
    assert_frame_fits(&frame, 140, 26);
    // Durations in the one human form: `18s / 1m`, `10m 12s / 2m`.
    assert!(frame.contains("model_load 18s / 1m"), "frame:\n{frame}");
    assert!(
        frame.contains("epoch 3/10 10m 12s / 2m (warn after 10m)"),
        "frame:\n{frame}"
    );
    assert!(
        frame.contains("[io:checkpoint_flush 5s]"),
        "frame:\n{frame}"
    );
}

#[test]
fn phase_strip_fits_80_columns_by_dropping_completed_limits_first() {
    let mut model = sample_watch_model();
    model.overlays.band_mode = BandMode::On;
    model.snapshot.phase_strip = Some(train_phase_strip());
    let strip_at = |width: usize| {
        let lines = canonical_frame_lines(&render_watch_frame(&model, width, 30));
        lines[anchor_line(&lines, "PHASE ")].trim_end().to_string()
    };
    // Wide: every phase with elapsed time and limit.
    let wide = strip_at(160);
    assert!(wide.contains("stage_weights 3m 58s / 5m"), "{wide}");
    assert!(wide.contains("train 4h 15m / 5h"), "{wide}");
    // 80 columns: completed phases give up their limits first; the active
    // phase keeps every number whole.
    let narrow = strip_at(80);
    assert!(visible_width(&narrow) <= 80, "{narrow}");
    assert!(narrow.contains("train 4h 15m / 5h"), "{narrow}");
    assert!(!narrow.contains("/ 5m"), "{narrow}");
    assert_eq!(
        narrow,
        "PHASE \u{2713} stage_weights \u{25b8} \u{2713} warmup_compile \u{25b8} \u{25cf} train 4h 15m / 5h \u{25b8} · evaluate"
    );
    // Narrower still: the completed phases are counted, not cut.
    let narrower = strip_at(60);
    assert!(
        narrower.starts_with("PHASE \u{2713} 2 done \u{25b8} \u{25cf} train 4h 15m / 5h"),
        "{narrower}"
    );
}

#[test]
fn post_entry_error_preserves_cause_chain_and_passes_through_ok_and_signal_results() {
    assert_eq!(
        finish_post_entry_result(Ok::<usize, anyhow::Error>(42)).expect("ok passthrough"),
        42
    );

    let signal_err =
        finish_post_entry_result::<()>(Err(anyhow::Error::new(WatchTerminatedBySignal {
            signum: 2,
        })))
        .expect_err("signal passthrough");
    assert_eq!(
        signal_err.downcast_ref::<WatchTerminatedBySignal>(),
        Some(&WatchTerminatedBySignal { signum: 2 })
    );
    assert_eq!(signal_err.chain().count(), 1);

    let root = std::io::Error::new(std::io::ErrorKind::BrokenPipe, "pipe closed");
    let chained = anyhow::Error::new(root).context("while flushing watch frame");
    let wrapped = finish_post_entry_result::<()>(Err(chained)).expect_err("wrapped post-entry");
    assert!(is_post_entry_watch_error(&wrapped));
    let messages: Vec<String> = wrapped.chain().map(ToString::to_string).collect();
    assert_eq!(messages, ["while flushing watch frame", "pipe closed"]);

    // Wrapping an already-wrapped post-entry error must not nest another layer.
    let unwrapped_again =
        finish_post_entry_result::<()>(Err(wrapped)).expect_err("single post-entry layer");
    let again_messages: Vec<String> = unwrapped_again.chain().map(ToString::to_string).collect();
    assert_eq!(
        again_messages,
        ["while flushing watch frame", "pipe closed"]
    );
}

#[test]
fn watch_ui_availability_and_terminal_size_honor_env_overrides_and_fallbacks() {
    struct EnvRestore(Vec<(&'static str, Option<std::ffi::OsString>)>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (key, value) in self.0.drain(..) {
                // SAFETY: caller holds `crate::test_support::env_lock()`.
                unsafe {
                    match value {
                        Some(val) => std::env::set_var(key, val),
                        None => std::env::remove_var(key),
                    }
                }
            }
        }
    }

    let _lock = crate::test_support::env_lock()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _restore = EnvRestore(vec![
        (
            "HPC_COMPOSE_FORCE_WATCH_UI",
            std::env::var_os("HPC_COMPOSE_FORCE_WATCH_UI"),
        ),
        (
            crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV,
            std::env::var_os(crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV),
        ),
        ("TERM", std::env::var_os("TERM")),
        ("COLUMNS", std::env::var_os("COLUMNS")),
        ("LINES", std::env::var_os("LINES")),
    ]);

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::set_var("HPC_COMPOSE_FORCE_WATCH_UI", "1");
        std::env::set_var(crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV, "0");
        std::env::set_var("TERM", "dumb");
    }
    assert!(!crate::watch_ui::terminal::watch_ui_disabled());
    assert!(
        crate::watch_ui::terminal::can_use_watch_ui(),
        "force override enables watch UI even without a TTY or with TERM=dumb"
    );

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::set_var(crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV, "1");
    }
    assert!(crate::watch_ui::terminal::watch_ui_disabled());
    assert!(
        !crate::watch_ui::terminal::can_use_watch_ui(),
        "disable override wins over force"
    );

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::remove_var("HPC_COMPOSE_FORCE_WATCH_UI");
        std::env::remove_var(crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV);
        std::env::set_var("TERM", "dumb");
        std::env::set_var("COLUMNS", "132");
        std::env::set_var("LINES", "41");
    }
    assert!(!crate::watch_ui::terminal::can_use_watch_ui());

    set_watch_test_terminal_size(None);
    let (cols, rows) = crate::watch_ui::terminal::terminal_size();
    assert!(cols > 0 && rows > 0, "terminal_size={cols}x{rows}");
    assert_eq!(crate::watch_ui::terminal::pending_terminal_signal(), None);
    crate::watch_ui::terminal::set_mouse_capture(true).expect("enable mouse hook");
    crate::watch_ui::terminal::set_mouse_capture(false).expect("disable mouse hook");
}
