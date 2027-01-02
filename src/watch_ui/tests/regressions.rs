//! Mutating actions, confirmation safety, navigation, and resize regression tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// UI review regressions: mutating actions, data honesty, navigation
// ---------------------------------------------------------------------------

/// One step of a scripted session that can resize the fake terminal.
enum Step {
    Key(WatchInput),
    Resize(usize, usize),
    /// A tick without input, so the loop draws the current size.
    Idle,
}

/// Scripted input that resizes the fake display between keys. A resize
/// takes effect right before the next step, like a terminal resized just
/// before a key arrives; the loop must notice it before handling the key.
struct ResizingEvents {
    steps: std::collections::VecDeque<Step>,
}

impl WatchEventSource for ResizingEvents {
    fn poll_event(&mut self, _timeout: Duration, _mode: InputMode) -> Result<Option<WatchInput>> {
        loop {
            match self.steps.pop_front() {
                Some(Step::Resize(width, height)) => {
                    set_watch_test_terminal_size(Some((width, height)));
                }
                Some(Step::Idle) => return Ok(None),
                Some(Step::Key(input)) => return Ok(Some(input)),
                None => return Ok(Some(WatchInput::Normal(WatchKey::Interrupt))),
            }
        }
    }
}

/// Runs the watch loop on `snapshot` from `size` through `steps`.
fn run_with_steps(
    snapshot: PsSnapshot,
    size: (usize, usize),
    prefs: WatchPrefs,
    steps: Vec<Step>,
) -> LoopRun {
    let record = snapshot.record.clone();
    let options = missing_scheduler_options();
    let mut events = ResizingEvents {
        steps: steps.into(),
    };
    let (result, frames) = with_watch_test_display(size, || {
        run_watch_ui_loop(
            &record,
            &options,
            WatchLoopConfig {
                initial: WatchObservation::live(snapshot),
                initial_service: None,
                lines: 200,
                hold_on_exit: HoldOnExit::Always,
                prefs,
                style: plain_style(),
                service_graph: None,
                jobs: Vec::new(),
                jobs_total: 0,
            },
            &mut events,
        )
    });
    LoopRun {
        result: result.expect("watch loop runs"),
        frames,
    }
}

/// A local snapshot whose services have long sibling names, in a private
/// temporary job root (never a real control directory).
fn long_named_snapshot(root: &Path) -> PsSnapshot {
    let mut snapshot = local_snapshot(root);
    let names = [
        "distributed-evaluation-worker-a",
        "distributed-evaluation-worker-b",
    ];
    for (service, name) in snapshot.services.iter_mut().zip(names) {
        service.service_name = name.to_string();
        service.path = snapshot.log_dir.join(format!("{name}.log"));
        service.log_path = Some(service.path.clone());
    }
    snapshot
}

#[test]
fn mutating_shortcuts_cannot_be_armed_below_the_usable_size() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    for key in [WatchKey::Restart, WatchKey::GracefulCancel] {
        let run = run_with_steps(
            snapshot.clone(),
            (18, 6),
            test_prefs(),
            vec![
                Step::Key(normal(key)),
                Step::Key(WatchInput::Confirm(ConfirmKey::Yes)),
            ],
        );
        assert_eq!(run.result.state.input_mode, InputMode::Normal);
        let notice = run.result.state.notice.clone().unwrap_or_default();
        assert!(notice.contains("enlarge the terminal first"), "{notice}");
        let frame = run.last_frame_text();
        assert!(!frame.contains("y restart"), "{frame}");
    }
    assert!(control_requests(&record).is_empty());
}

#[test]
fn shrinking_the_terminal_dismisses_an_open_confirmation_without_sending() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    for (key, what) in [
        (WatchKey::Restart, "Restart"),
        (WatchKey::GracefulCancel, "Stop"),
    ] {
        // The resize lands right before `y`, with no frame drawn between.
        let run = run_with_steps(
            snapshot.clone(),
            (80, 24),
            test_prefs(),
            vec![
                Step::Key(normal(key)),
                Step::Resize(18, 6),
                Step::Key(WatchInput::Confirm(ConfirmKey::Yes)),
                Step::Resize(80, 24),
                Step::Key(WatchInput::Confirm(ConfirmKey::Yes)),
            ],
        );
        assert_eq!(
            run.result.state.notice.as_deref(),
            Some(format!("{what} dismissed (terminal too small). No request sent.").as_str())
        );
        assert_eq!(run.result.state.input_mode, InputMode::Normal);
    }
    assert!(control_requests(&record).is_empty());
}

#[test]
fn confirmation_shows_the_whole_target_or_is_dismissed() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = long_named_snapshot(tmpdir.path());
    snapshot.record.job_id = "123456789012".into();
    let service = snapshot.services[0].service_name.clone();
    let record = snapshot.record.clone();
    for size in [(20, 7), (40, 12), (80, 24), (120, 36)] {
        let run = run_with_steps(
            snapshot.clone(),
            size,
            test_prefs(),
            vec![Step::Key(normal(WatchKey::Restart)), Step::Idle],
        );
        let frame = run.last_frame();
        assert_frame_fits(run.frames.last().expect("frame"), size.0, size.1);
        if run.result.state.input_mode == InputMode::Confirm(ConfirmAction::RestartService) {
            // Shown: the service and the job are on screen in full, whether
            // on one row or wrapped over several.
            let joined = frame
                .iter()
                .map(|line| line.trim_matches(|c: char| c == '|' || c.is_whitespace()))
                .collect::<String>();
            assert!(joined.contains(&service), "{size:?}: {frame:#?}");
            assert!(joined.contains("123456789012"), "{size:?}: {frame:#?}");
            assert!(frame.iter().any(|line| line.contains("y restart")));
        } else {
            let notice = run.result.state.notice.clone().unwrap_or_default();
            assert!(notice.contains("No request sent"), "{size:?}: {notice}");
        }
    }
    assert!(control_requests(&record).is_empty());
}

#[test]
fn confirmation_rechecks_the_job_before_sending() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    session.handle_key(WatchKey::Restart);
    assert_eq!(
        session.overlays.input_mode,
        InputMode::Confirm(ConfirmAction::RestartService)
    );
    session.after_render(None, true, None);
    // The job finished after the prompt opened.
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("state dir");
    fs::write(&state_path, r#"{"job_finished_at": 1000, "services": []}"#).expect("state");
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart: job already terminal; no request sent")
    );
    assert!(control_requests(&record).is_empty());
}

#[test]
fn a_confirmation_names_its_keys_once() {
    let mut model = sample_watch_model();
    model.overlays.input_mode = InputMode::Confirm(ConfirmAction::GracefulCancel);
    let g = Glyphs::for_style(&model.style);
    assert_eq!(footer_status(&WatchFrameModel::from(&model), &g), None);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let frame = lines.join("\n");
    assert_eq!(frame.matches("n/Esc keep").count(), 1, "{frame}");
    // `q` answers the prompt here, so the key row does not offer to quit.
    assert_eq!(lines.last().map(String::as_str), Some("Ctrl-C quit"));
}

#[test]
fn declining_a_prompt_or_closing_copy_never_says_cancelled() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::GracefulCancel),
        WatchInput::Confirm(ConfirmKey::Cancel),
    ]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("Stop dismissed. No request sent.")
    );
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Cancel),
    ]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("Restart dismissed. No request sent.")
    );
    // Copy closes quietly, and a dismissal notice does not outlive the next
    // operation.
    let run = WatchHarness::new(snapshot).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Cancel),
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::Cancel),
    ]);
    assert_eq!(run.result.state.notice, None);
    assert!(control_requests(&record).is_empty());
}

#[test]
fn dev_quit_at_the_smallest_size_says_it_stops_the_job() {
    let mut prefs = test_prefs();
    prefs.quit_action = QuitAction::StopJob;
    let run = run_with_steps(sample_snapshot(), (18, 6), prefs.clone(), vec![Step::Idle]);
    let frame = run.last_frame_text();
    assert!(frame.contains("q stops job"), "{frame}");
    let run = run_with_steps(sample_snapshot(), (18, 6), test_prefs(), vec![Step::Idle]);
    assert!(run.last_frame_text().contains("q detach"));

    // Narrower than the warning, `q` waits for a resize; Ctrl-C still leaves.
    let snapshot = sample_snapshot();
    let record = snapshot.record.clone();
    let mut prefs = test_prefs();
    prefs.quit_action = QuitAction::StopJob;
    let mut session = WatchSession::new(
        &record,
        WatchLoopConfig {
            initial: WatchObservation::live(snapshot),
            initial_service: None,
            lines: 200,
            hold_on_exit: HoldOnExit::Always,
            prefs,
            style: plain_style(),
            service_graph: None,
            jobs: Vec::new(),
            jobs_total: 0,
        },
    )
    .expect("session");
    session.note_terminal_size(10, 6);
    assert!(matches!(
        session.handle_key(WatchKey::Quit),
        InputEffect::None
    ));
    assert!(matches!(
        session.handle_key(WatchKey::Interrupt),
        InputEffect::Exit(_)
    ));
    session.note_terminal_size(18, 6);
    assert!(matches!(
        session.handle_key(WatchKey::Quit),
        InputEffect::Exit(_)
    ));
}

/// Raw ticks alternating idle and saturated GPU readings, one per 5 s.
fn alternating_ticks(count: usize) -> Vec<TelemetryTickSample> {
    (0..count)
        .map(|index| TelemetryTickSample {
            at: Some(1_000 + 5 * index as u64),
            gpu_util_pct: Some(if index % 2 == 0 { 0.0 } else { 100.0 }),
            nodes_reporting: if index % 3 == 0 { 1 } else { 2 },
            nodes_expected: 2,
            ..TelemetryTickSample::default()
        })
        .collect()
}

#[test]
fn live_whole_run_statistics_do_not_change_when_the_chart_compacts() {
    for count in [239, 240, 241, 242, 479, 480, 481, 482] {
        let ticks = alternating_ticks(count);
        let mut history = Vec::new();
        let mut stats = LiveRunStats::default();
        for tick in &ticks {
            stats.push(tick);
            push_telemetry_sample(&mut history, tick.clone());
        }
        stats.refresh();
        let raw = ticks
            .iter()
            .filter_map(|tick| tick.gpu_util_pct)
            .collect::<Vec<_>>();
        let (mean, p95, peak) = stats.summary(LiveSeries::GpuUtil);
        let raw_mean = raw.iter().sum::<f64>() / raw.len() as f64;
        assert!((mean.expect("mean") - raw_mean).abs() < 1e-9, "{count}");
        assert_eq!(p95, percentile_linear(&raw, 95.0), "{count}");
        assert_eq!(peak, Some(100.0));
        assert!(!stats.approximate());

        // Uptime counts the missing node's share per tick, merged or not.
        let raw_uptime = live_uptime_for(&ticks, 5, None, None, 0).expect("raw uptime");
        let interval = telemetry_history_interval(&history, Some(5));
        let merged = live_uptime_for(&history, interval, None, None, 0).expect("merged uptime");
        assert!(
            (raw_uptime.percent - merged.percent).abs() < 0.5,
            "{count}: raw {} merged {}",
            raw_uptime.percent,
            merged.percent
        );
    }
}

#[test]
fn log_follow_survives_replacement_and_truncation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("svc.log");
    let replace = |contents: &str| {
        let staged = tmpdir.path().join("svc.log.new");
        fs::write(&staged, contents).expect("staged");
        fs::rename(&staged, &path).expect("rename over");
    };
    fs::write(&path, "a1\na2\n").expect("write");
    let mut tail = LogTail::new(path.clone());
    assert_eq!(tail.poll().expect("poll").lines, vec!["a1", "a2"]);

    // Same size, different file: the new lines are read, not skipped.
    replace("b1\nb2\n");
    let read = tail.poll().expect("poll");
    assert_eq!(read.restarted, Some(LogRestart::Replaced));
    assert_eq!(read.lines, vec!["b1", "b2"]);

    // Larger replacement with an unterminated tail.
    replace("c1\nc2\nc3\npart");
    let read = tail.poll().expect("poll");
    assert_eq!(read.restarted, Some(LogRestart::Replaced));
    assert_eq!(read.lines, vec!["c1", "c2", "c3"]);
    assert_eq!(read.partial.as_deref(), Some("part"));

    // Shorter replacement drops the old partial line.
    replace("d1\n");
    let read = tail.poll().expect("poll");
    assert_eq!(read.restarted, Some(LogRestart::Replaced));
    assert_eq!(read.lines, vec!["d1"]);
    assert_eq!(read.partial, None);

    // Truncated in place.
    fs::write(&path, "").expect("truncate");
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .and_then(|mut file| std::io::Write::write_all(&mut file, b"e1\n"))
        .expect("append");
    let read = tail.poll().expect("poll");
    assert!(read.restarted.is_some());
    assert_eq!(read.lines, vec!["e1"]);

    // Missing, then back.
    fs::remove_file(&path).expect("remove");
    let read = tail.poll().expect("poll missing");
    assert!(read.lines.is_empty());
    fs::write(&path, "f1\n").expect("rewrite");
    let read = tail.poll().expect("poll");
    assert_eq!(read.restarted, Some(LogRestart::Replaced));
    assert_eq!(read.lines, vec!["f1"]);

    // Plain appends do not restart.
    append_log(&path, "f2\n");
    let read = tail.poll().expect("poll");
    assert_eq!(read.restarted, None);
    assert_eq!(read.lines, vec!["f2"]);
}

#[test]
fn service_log_marks_where_a_replaced_file_starts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let path = write_log(&snapshot, "api", "old1\nold2\n");
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    let staged = path.with_extension("new");
    fs::write(&staged, "new1\nnew2\n").expect("staged");
    fs::rename(&staged, &path).expect("rename");
    session.tail_logs();
    let badge = test_badge();
    let model = session.frame_model(1_000, None, &badge);
    let lines = model
        .logs
        .lines
        .iter()
        .map(|line| strip_ansi(line))
        .collect::<Vec<_>>();
    let marker = lines
        .iter()
        .position(|line| line.contains("log file replaced"))
        .expect("marker");
    assert_eq!(lines[marker + 1..], ["new1", "new2"]);
}

#[test]
fn an_unreadable_state_read_keeps_the_last_snapshot_and_blocks_actions() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot.clone());
    let before = session.snapshot.services.clone();
    let now = Instant::now();
    session.apply_worker(
        DrainedWorker {
            snapshot: Some(Err("state.json could not be read: EOF".into())),
            ..DrainedWorker::default()
        },
        now,
    );
    assert_eq!(session.snapshot.services.len(), before.len());
    assert_eq!(
        session.snapshot.services[0].status, before[0].status,
        "the last good rows stay"
    );
    session.note_terminal_size(120, 36);
    session.handle_key(WatchKey::Restart);
    assert_eq!(session.overlays.input_mode, InputMode::Normal);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart unavailable: job state cannot be read right now")
    );
    let badge = test_badge();
    let model = session.frame_model(1_000, None, &badge);
    assert!(model.status.state_age_seconds.is_some());
    let frame = canonical_frame_lines(&render_watch_frame_model(&model, 120, 36).text).join("\n");
    assert!(frame.contains("state.json could not be read"), "{frame}");
    assert!(frame.contains("showing state from"), "{frame}");
    assert_eq!(
        frame.matches("state.json could not be read").count(),
        1,
        "the reason is stated once: {frame}"
    );

    // Recovery clears the error and the age.
    session.apply_worker(
        DrainedWorker {
            snapshot: Some(Ok(Box::new(snapshot))),
            ..DrainedWorker::default()
        },
        now,
    );
    let badge = test_badge();
    let model = session.frame_model(1_000, None, &badge);
    assert_eq!(model.status.state_age_seconds, None);
    assert!(control_requests(&record).is_empty());
}

#[test]
fn a_corrupt_state_file_is_reported_without_a_terminal_warning() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("state dir");
    fs::write(&state_path, "{\"services\": [").expect("partial write");
    let muted =
        crate::job::observations::ServiceRuntimeStateFile::mute_read_warnings_on_this_thread();
    let observation = crate::job::observations::JobObservation::for_polling(&record, 1_000);
    assert!(observation.runtime_state().is_none());
    let failure = muted.take_read_failure().expect("the read failure is kept");
    assert!(!failure.is_empty());
    // Taken once; a later good read reports nothing.
    assert_eq!(muted.take_read_failure(), None);
    fs::write(&state_path, r#"{"services": []}"#).expect("complete write");
    let _ = crate::job::observations::JobObservation::for_polling(&record, 1_000);
    assert_eq!(muted.take_read_failure(), None);
}

#[test]
fn live_badge_states_collector_age_apart_from_scheduler_age() {
    let mut model = sample_watch_model();
    model.telemetry.current = Some(WatchTelemetry {
        sampled_at: Some(model.now - 30),
        sample_age_seconds: Some(30),
        interval_seconds: Some(5),
        ..WatchTelemetry::default()
    });
    let badge = strip_ansi(&data_state_badge(
        &WatchFrameModel::from(&model),
        &Glyphs::for_style(&model.style),
    ))
    .into_owned();
    assert!(badge.contains("metrics 30s old"), "{badge}");
    assert!(!badge.contains("updated"), "{badge}");
}

#[test]
fn selection_survives_an_empty_filter_and_overlay_movement() {
    let mut snapshot = sample_snapshot();
    snapshot
        .services
        .push(service_fixture("inference", "running"));
    let selected = snapshot.services[1].service_name.clone();
    let run = WatchHarness::new(snapshot.clone()).run(
        [
            vec![normal(WatchKey::Down), normal(WatchKey::Search)],
            typed("zzz"),
            vec![search(SearchKey::Submit), normal(WatchKey::Escape)],
        ]
        .concat(),
    );
    assert_eq!(
        run.result.state.selected_service.as_deref(),
        Some(selected.as_str())
    );

    for overlay in [
        WatchKey::Help,
        WatchKey::ToggleEvidence,
        WatchKey::ToggleFiles,
    ] {
        let run = WatchHarness::new(snapshot.clone()).run([
            normal(WatchKey::Down),
            normal(overlay),
            normal(WatchKey::Down),
            normal(WatchKey::Down),
            normal(WatchKey::Last),
            normal(WatchKey::SelectNumber(1)),
            normal(WatchKey::Escape),
        ]);
        assert_eq!(
            run.result.state.selected_service.as_deref(),
            Some(selected.as_str()),
            "{overlay:?}"
        );
    }
}

#[test]
fn an_explicit_service_stays_selected_when_the_job_fails() {
    let mut snapshot = sample_snapshot();
    snapshot.scheduler.state = "FAILED".into();
    snapshot.scheduler.terminal = true;
    snapshot.scheduler.failed = true;
    snapshot.services[1].status = Some("failed".into());
    snapshot.services[1].last_exit_code = Some(1);
    let healthy = snapshot.services[0].service_name.clone();
    let mut harness = WatchHarness::new(snapshot);
    harness.initial_service = Some(healthy.clone());
    let run = harness.run([normal(WatchKey::Redraw)]);
    assert_eq!(
        run.result.state.selected_service.as_deref(),
        Some(healthy.as_str())
    );
}

#[test]
fn help_scrolls_to_its_last_binding_at_80x24() {
    let mut model = sample_watch_model();
    model.overlays.help_open = true;
    let entries = help_entries(&WatchFrameModel::from(&model));
    let last_key = entries.last().expect("entries").0;
    for height in [12, 24] {
        let mut reached = false;
        for scroll in 0..entries.len() * 2 {
            model.overlays.scroll = scroll;
            let frame = render_watch_frame_model(&WatchFrameModel::from(&model), 80, height);
            let text = canonical_frame_lines(&frame.text).join("\n");
            assert!(!text.contains("resize taller"), "{text}");
            if text.contains(last_key) && text.contains("drag") {
                reached = true;
                break;
            }
        }
        assert!(reached, "the last help entry is reachable at 80x{height}");
    }
}

#[test]
fn job_picker_says_how_many_recent_jobs_it_lists() {
    let mut model = sample_watch_model();
    let job = |id: &str| ListedJob {
        record: {
            let mut record = model.snapshot.record.clone();
            record.job_id = id.into();
            record
        },
        name: "train".into(),
        state: ListedJobState::Running,
        state_at_unix: None,
    };
    model.jobs.jobs = (0..12)
        .map(|index| job(&format!("9000{index:02}")))
        .collect();
    model.jobs.total = 23;
    model.overlays.input_mode = InputMode::JobPicker;
    let frame = render_watch_frame(&model, 100, 30);
    assert!(frame.contains("Recent jobs · 12 of 23"), "{frame}");
    assert!(
        frame.contains("all tracked jobs: hpc-compose jobs list"),
        "{frame}"
    );
}

#[test]
fn merged_log_labels_keep_long_sibling_names_apart() {
    let g = Glyphs::for_style(&plain_style());
    let names = [
        "distributed-evaluation-worker-a",
        "distributed-evaluation-worker-b",
        "api",
    ];
    let labels = distinct_service_labels(&names, 16, &g);
    assert_eq!(labels.len(), 3);
    assert_ne!(labels[0], labels[1]);
    assert!(
        labels[0].ends_with('a') && labels[1].ends_with('b'),
        "{labels:?}"
    );
    assert_eq!(labels[2], "api");
    assert!(labels.iter().all(|label| visible_width(label) <= 16));
}

#[test]
fn archive_help_and_copy_list_only_working_keys() {
    let mut model = sample_watch_model();
    model.archive_mode = true;
    model.readonly = true;
    let entries = help_entries(&WatchFrameModel::from(&model));
    assert!(
        entries
            .iter()
            .all(|(key, _)| !key.split_whitespace().any(|key| key == "X")),
        "{entries:?}"
    );
    model.overlays.input_mode = InputMode::CopyMenu;
    let frame = render_watch_frame(&model, 120, 30);
    assert!(!frame.contains("live only"), "{frame}");
    assert!(!frame.contains(" pull "), "{frame}");
}

#[test]
fn replay_log_pane_never_promises_more_output() {
    let mut model = sample_watch_model();
    model.archive_mode = true;
    model.readonly = true;
    model.snapshot.services[0].present = false;
    let frame = render_watch_frame(&model, 120, 30);
    assert!(frame.contains("END OF RECORDED LOG"), "{frame}");
    assert!(!frame.contains("FOLLOW"), "{frame}");
    assert!(!frame.contains("waiting for"), "{frame}");
}

#[test]
fn exit_text_names_the_job_each_line_is_about() {
    let result = WatchLoopResult {
        outcome: WatchOutcome::Interrupted(sample_snapshot().scheduler),
        command_hint: Some("hpc-compose stats --job-id 82003".into()),
        hint_job: Some("82003".into()),
        exit_tail: None,
        targets: Some(ExitTargets {
            last_viewed: "82003".into(),
            invoked: "82001".into(),
        }),
        state: WatchHarness::new(sample_snapshot()).run([]).result.state,
    };
    let lines = exit_target_lines(&result);
    assert_eq!(
        lines[0],
        "next command (job 82003): hpc-compose stats --job-id 82003"
    );
    assert!(
        lines[1].starts_with("Originally invoked: job 82001"),
        "{lines:?}"
    );
}

#[test]
fn a_failed_job_does_not_show_unstarted_services_as_run() {
    let mut model = sample_watch_model();
    model.snapshot.scheduler.state = "FAILED".into();
    model.snapshot.scheduler.terminal = true;
    model.snapshot.scheduler.failed = true;
    for service in &mut model.snapshot.services {
        service.status = Some("unknown".into());
        service.started_at = None;
        service.ready_at = None;
        service.finished_at = None;
        service.launcher_pid = None;
        service.last_exit_code = None;
        service.healthy = None;
        service.completed_successfully = None;
    }
    let frame = render_watch_frame(&model, 120, 36);
    assert!(frame.contains("NOTRUN"), "{frame}");
    assert!(frame.contains("2 not started"), "{frame}");

    // A dependent left unstarted by a service that ran and failed is NOTRUN;
    // the stage trail stops at the stage the job failed in.
    model.snapshot.services[0].status = Some("failed".into());
    model.snapshot.services[0].started_at = Some(900);
    model.snapshot.services[0].last_exit_code = Some(137);
    model.snapshot.services[1].status = Some("failed".into());
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 36));
    assert!(row_in(&lines, "api").contains("FAIL"), "{lines:#?}");
    assert!(row_in(&lines, "worker").contains("NOTRUN"), "{lines:#?}");
    assert!(
        lines[2].ends_with("\u{2713} queue \u{25b8} \u{2717} start \u{25b8} · run \u{25b8} · stop"),
        "{}",
        lines[2]
    );

    // A service whose own launch failed, with nothing else failing, keeps
    // its failure.
    model.snapshot.services[0].status = Some("unknown".into());
    model.snapshot.services[0].started_at = None;
    model.snapshot.services[0].last_exit_code = None;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 36));
    assert!(row_in(&lines, "worker").contains("FAIL"), "{lines:#?}");
}

/// The services-table row of `name` in a rendered frame.
fn row_in(lines: &[String], name: &str) -> String {
    lines
        .iter()
        .filter(|line| line.starts_with("| "))
        .map(|line| panel_cells(line)[0].clone())
        .find(|cell| {
            cell.chars()
                .nth(1)
                .is_some_and(|ch| ch.is_ascii_digit() || ch == '▸')
                && cell.contains(&format!(" {name} "))
        })
        .unwrap_or_default()
}

#[test]
fn the_focused_pane_is_bracketed_with_and_without_colour() {
    for colour in [false, true] {
        let style = StyleContext::for_test(colour, true);
        let title =
            strip_ansi(&crate::watch_ui::services::pane_title(&style, "Logs", true)).into_owned();
        assert_eq!(title, "[Logs]");
    }
}

/// First line number of the log pane's "lines A–B of N" title.
fn first_log_line_shown(frame: &str) -> Option<usize> {
    let rest = &frame[frame.find("lines ")? + "lines ".len()..];
    rest.split('\u{2013}').next()?.parse().ok()
}

#[test]
fn inspecting_a_service_keeps_the_paused_log_position_and_copy_target() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let keys = [
        normal(WatchKey::Home),
        normal(WatchKey::ShowDetail),
        normal(WatchKey::Escape),
    ];
    for (width, height) in [(80, 24), (120, 36)] {
        let mut harness = paging_harness(tmpdir.path());
        harness.size = (width, height);
        let run = harness.run(keys);
        let frame = run.last_frame_text();
        assert!(frame.contains("PAUSED"), "{width}x{height}:\n{frame}");
        assert_eq!(
            first_log_line_shown(&frame),
            Some(1),
            "{width}x{height}: details must not move the paused view:\n{frame}"
        );
        assert!(frame.contains("line 000"), "{frame}");

        // The copy menu offers a line that is on screen, never the tail.
        let mut harness = paging_harness(tmpdir.path());
        harness.size = (width, height);
        let mut keys = keys.to_vec();
        keys.push(normal(WatchKey::Yank));
        let run = harness.run(keys);
        let frame = run.last_frame_text();
        let row = frame
            .lines()
            .find(|line| line.contains("last line on screen"))
            .unwrap_or_else(|| panic!("copy row names its line:\n{frame}"));
        let copied: usize = row[row.find("line 0").expect("preview") + 5..][..3]
            .parse()
            .expect("line number");
        assert!(
            copied < 30,
            "{width}x{height}: copies line {copied}:\n{frame}"
        );
        assert!(!frame.contains("line 099"), "{frame}");
    }
}

#[test]
fn a_paused_log_keeps_its_top_line_through_resize_and_rewrap() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let long: String = (0..100)
        .map(|index| format!("line {index:03} {}\n", "x".repeat(90)))
        .collect();
    write_log(&snapshot, "api", &long);
    let steps = vec![
        Step::Key(normal(WatchKey::PageUp)),
        Step::Key(normal(WatchKey::PageUp)),
        Step::Idle,
        Step::Resize(80, 24),
        Step::Idle,
        Step::Key(normal(WatchKey::ToggleWrap)),
        Step::Resize(120, 36),
        Step::Idle,
        Step::Resize(40, 12),
        Step::Idle,
        Step::Key(normal(WatchKey::ToggleWrap)),
        Step::Resize(120, 30),
        Step::Idle,
    ];
    let run = run_with_steps(snapshot, (120, 30), test_prefs(), steps);
    // The record on the first log row (the title's range is cut at 40
    // columns, so read the row itself).
    let tops: Vec<Option<usize>> = run
        .frames
        .iter()
        .map(|frame| {
            let lines = canonical_frame_lines(frame);
            let title = lines.iter().position(|line| line.contains("Logs \u{b7}"))?;
            let row = &lines[title + 1];
            row[row.find("line ")? + 5..][..3].parse().ok()
        })
        .collect();
    // Frames: initial, two pages up, then the paused view at each size.
    let anchored = tops[2].expect("paused view shows its lines");
    assert!(anchored > 1 && anchored < 80, "{tops:?}");
    for (index, top) in tops.iter().enumerate().skip(3) {
        assert_eq!(*top, Some(anchored), "frame {index}: {tops:?}");
    }
    assert!(!run.result.state.follow_logs);
    assert!(run.result.state.log_wrap == test_prefs().wrap);
}

#[test]
fn job_picker_says_how_old_other_jobs_states_are() {
    let mut model = sample_watch_model();
    let current = model.snapshot.record.clone();
    let mut sibling = listed(&current, "90001", "train", ListedJobState::Running);
    sibling.state_at_unix = Some(model.now - 180);
    let mut unread = listed(&current, "90002", "eval", ListedJobState::Unknown);
    unread.state_at_unix = Some(model.now - 60);
    let mut watched = listed(&current, &current.job_id, "demo", ListedJobState::Running);
    watched.state_at_unix = Some(model.now - 600);
    model.jobs.jobs = vec![watched, sibling, unread];
    model.overlays.input_mode = InputMode::JobPicker;
    let frame = render_watch_frame(&model, 100, 30);
    let row = |id: &str| {
        frame
            .lines()
            .find(|line| line.contains(id) && !line.starts_with("JOBS"))
            .unwrap_or_else(|| panic!("row {id}:\n{frame}"))
            .to_string()
    };
    assert!(row("90001").contains("running   as of 3m ago"), "{frame}");
    assert!(!row("90002").contains("as of"), "{frame}");
    let watched_row = row(&format!("{} demo  running", current.job_id));
    assert!(watched_row.contains("watching"), "{frame}");
    assert!(!watched_row.contains("as of"), "{frame}");
}

#[test]
fn merged_logs_say_they_are_not_time_sorted() {
    let mut model = sample_watch_model();
    model.logs.view_mode = LogViewMode::All;
    model.logs.lines = vec!["[api]    a1".into(), "[worker] w1".into()];
    for (width, height) in [(80, 24), (120, 36)] {
        let frame = render_watch_frame(&model, width, height);
        assert!(
            frame.contains("arrival order, not time-sorted"),
            "{width}x{height}:\n{frame}"
        );
    }
    // A narrow pane keeps the short form.
    model.logs.lines = (0..30).map(|index| format!("[api] step {index}")).collect();
    let frame = render_watch_frame(&model, 64, 20);
    assert!(frame.contains("not time-sorted"), "{frame}");
    model.logs.view_mode = LogViewMode::Selected;
    assert!(!render_watch_frame(&model, 120, 36).contains("not time-sorted"));
}

#[test]
fn help_spells_out_the_abbreviated_table_columns() {
    for archive in [false, true] {
        let mut model = sample_watch_model();
        model.archive_mode = archive;
        let entries = help_entries(&WatchFrameModel::from(&model));
        let (_, meaning) = entries
            .iter()
            .find(|(key, _)| *key == "RST EXT")
            .expect("help names the RST and EXT columns");
        assert!(meaning.contains("restarts") && meaning.contains("exit code"));
        model.overlays.help_open = true;
        let frame = render_watch_frame(&model, 120, 36);
        assert!(frame.contains("last exit code"), "{frame}");
    }
}

/// The telemetry model with three services, two of them long siblings.
fn long_named_telemetry_model() -> WatchModel {
    let mut model = telemetry_model();
    let template = model.snapshot.services[1].clone();
    model.snapshot.services.push(template);
    let names = [
        "distributed-evaluation-worker-a",
        "distributed-evaluation-reporter",
        "inference-gateway",
    ];
    for (service, name) in model.snapshot.services.iter_mut().zip(names) {
        service.service_name = name.to_string();
    }
    model.logs.lines = (0..60).map(|index| format!("step {index:03}")).collect();
    model
}

#[test]
fn compact_layout_condenses_telemetry_to_one_row_and_keeps_the_log() {
    let mut model = long_named_telemetry_model();
    let lines = canonical_frame_lines(&render_watch_frame(&model, 80, 24));
    let digest = lines
        .iter()
        .find(|line| line.starts_with("TELEMETRY"))
        .unwrap_or_else(|| panic!("a telemetry row at 80x24:\n{}", lines.join("\n")));
    assert!(digest.contains("GPU p95 90%"), "{digest}");
    assert!(digest.contains("telemetry uptime"), "{digest}");
    assert!(digest.ends_with("P graphs"), "{digest}");
    assert!(!lines.iter().any(|line| line.contains("Telemetry ·")));
    let log_rows = lines
        .iter()
        .skip_while(|line| !line.contains("Logs ·"))
        .skip(1)
        .take_while(|line| line.starts_with('|'))
        .count();
    assert!(log_rows >= 9, "{log_rows} log rows:\n{}", lines.join("\n"));

    // `P` forces the panel instead; with it off, neither shows.
    model.overlays.band_mode = BandMode::On;
    let text = render_watch_frame(&model, 80, 24);
    assert!(
        text.contains("Telemetry ·") && !text.contains("TELEMETRY "),
        "{text}"
    );
    model.overlays.band_mode = BandMode::Off;
    let text = render_watch_frame(&model, 80, 24);
    assert!(
        !text.contains("Telemetry ·") && !text.contains("TELEMETRY "),
        "{text}"
    );
    // Where the panel fits, it replaces the row.
    model.overlays.band_mode = BandMode::Auto;
    let text = render_watch_frame(&model, 120, 36);
    assert!(
        text.contains("Telemetry ·") && !text.contains("TELEMETRY "),
        "{text}"
    );
}

#[test]
fn long_service_names_shrink_before_node_and_up_columns_drop() {
    let model = long_named_telemetry_model();
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 36));
    let header = lines
        .iter()
        .find(|line| line.contains("STATE  SERVICE"))
        .expect("table header");
    assert!(
        header.contains(" NODE ") && header.contains(" UP "),
        "{header}"
    );
    let shown = ["worker-a", "reporter", "gateway"]
        .iter()
        .map(|end| {
            lines
                .iter()
                .find(|line| line.starts_with("| ") && line.contains(end))
                .unwrap_or_else(|| panic!("row ending {end}:\n{}", lines.join("\n")))
                .clone()
        })
        .collect::<Vec<_>>();
    assert!(shown[0].contains("node001"), "{shown:?}");
}

#[test]
fn manual_scroll_after_error_jump_stays_put_across_redraws() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let mut contents = String::new();
    for index in 0..100 {
        if index == 10 || index == 95 {
            contents.push_str(&format!("ERROR: failure at line {index:03}\n"));
        } else {
            contents.push_str(&format!("line {index:03}\n"));
        }
    }
    write_log(&snapshot, "api", &contents);
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    let badge = test_badge();

    // Draw initial frame so log viewport geometry is populated.
    let f1 = render_watch_frame_model(&session.frame_model(1_000, None, &badge), 120, 30);
    session.after_render(f1.log_view, f1.confirm_shown, f1.overlay_scroll);

    // Jump to the latest error (line 95), draw, then PageUp away from it.
    session.handle_input(normal(WatchKey::ErrorOlder));
    assert_eq!(
        session.frame_model(1_000, None, &badge).logs.cursor,
        Some(95)
    );
    let f2 = render_watch_frame_model(&session.frame_model(1_000, None, &badge), 120, 30);
    session.after_render(f2.log_view, f2.confirm_shown, f2.overlay_scroll);

    session.handle_input(normal(WatchKey::PageUp));
    assert_eq!(session.frame_model(1_000, None, &badge).logs.cursor, None);
    let f3 = render_watch_frame_model(&session.frame_model(1_000, None, &badge), 120, 30);
    session.after_render(f3.log_view, f3.confirm_shown, f3.overlay_scroll);
    let scrolled_first = f3.log_view.expect("log view").first_line;
    assert!(
        scrolled_first < 70,
        "expected PageUp above error: {scrolled_first}"
    );

    // A second redraw (e.g. next 1s clock tick) must not snap back to the error.
    let f4 = render_watch_frame_model(&session.frame_model(1_001, None, &badge), 120, 30);
    session.after_render(f4.log_view, f4.confirm_shown, f4.overlay_scroll);
    assert_eq!(f4.log_view.expect("log view").first_line, scrolled_first);

    // Jumping to the earlier error (line 10) and scrolling newer also clears the cursor
    // and stays put on the next redraw.
    session.handle_input(normal(WatchKey::ErrorOlder));
    assert_eq!(
        session.frame_model(1_001, None, &badge).logs.cursor,
        Some(10)
    );
    let f5 = render_watch_frame_model(&session.frame_model(1_001, None, &badge), 120, 30);
    session.after_render(f5.log_view, f5.confirm_shown, f5.overlay_scroll);

    session.handle_input(normal(WatchKey::PageDown));
    assert_eq!(session.frame_model(1_001, None, &badge).logs.cursor, None);
    let f6 = render_watch_frame_model(&session.frame_model(1_001, None, &badge), 120, 30);
    session.after_render(f6.log_view, f6.confirm_shown, f6.overlay_scroll);
    let newer_first = f6.log_view.expect("log view").first_line;
    assert!(
        newer_first > 10,
        "expected PageDown past line 10: {newer_first}"
    );

    let f7 = render_watch_frame_model(&session.frame_model(1_002, None, &badge), 120, 30);
    session.after_render(f7.log_view, f7.confirm_shown, f7.overlay_scroll);
    assert_eq!(f7.log_view.expect("log view").first_line, newer_first);
}

#[test]
fn exit_target_lines_sanitizes_untrusted_command_hints() {
    let base_state = WatchHarness::new(sample_snapshot()).run([]).result.state;
    let payload =
        "hpc-compose logs --job-id 42 --service 'evil\x1b]52;c;YQ==\x07\x1b[31m\u{202e}x'";
    let switched = WatchLoopResult {
        outcome: WatchOutcome::Interrupted(sample_snapshot().scheduler),
        command_hint: Some(payload.into()),
        hint_job: Some("42\x1b[2J".into()),
        exit_tail: None,
        targets: Some(ExitTargets {
            last_viewed: "42".into(),
            invoked: "41\x1b[0m".into(),
        }),
        state: base_state.clone(),
    };
    let switched_lines = exit_target_lines(&switched);
    assert_eq!(switched_lines.len(), 2);
    for line in &switched_lines {
        assert!(!line.contains('\x1b'), "raw ESC leaked: {line:?}");
        assert!(!line.contains('\x07'), "raw BEL leaked: {line:?}");
        assert!(
            !line.contains('\u{202e}'),
            "raw bidi control leaked: {line:?}"
        );
    }
    assert!(switched_lines[0].starts_with("next command (job 42): "));

    let direct = WatchLoopResult {
        outcome: WatchOutcome::Interrupted(sample_snapshot().scheduler),
        command_hint: Some(payload.into()),
        hint_job: None,
        exit_tail: None,
        targets: None,
        state: base_state,
    };
    let direct_lines = exit_target_lines(&direct);
    assert_eq!(direct_lines.len(), 1);
    assert!(!direct_lines[0].contains('\x1b'), "{direct_lines:?}");
    assert!(!direct_lines[0].contains('\x07'), "{direct_lines:?}");
    assert!(!direct_lines[0].contains('\u{202e}'), "{direct_lines:?}");
    assert!(direct_lines[0].starts_with("next command: "));
}
