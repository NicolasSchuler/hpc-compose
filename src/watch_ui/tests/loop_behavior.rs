//! Watch event-loop interaction, search, scrolling, and exit behavior tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// Watch loop behavior
// ---------------------------------------------------------------------------

#[test]
fn page_up_uses_visible_rows_and_clamps_to_the_oldest_line() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // 120x30: 3 header rows, 2 footer rows, 2 frame rows -> 23 log rows.
    let run = paging_harness(tmpdir.path()).run([normal(WatchKey::PageUp); 3]);
    assert_eq!(run.result.state.log_scroll, 69);
    assert!(!run.result.state.follow_logs);
    assert!(run.last_frame_text().contains("lines 9\u{2013}31 of 100"));

    let run = paging_harness(tmpdir.path()).run([normal(WatchKey::PageUp); 10]);
    assert_eq!(
        run.result.state.log_scroll, 77,
        "clamped to the oldest page"
    );
    assert!(run.last_frame_text().contains("lines 1\u{2013}23 of 100"));

    let mut keys = vec![normal(WatchKey::PageUp); 10];
    keys.push(normal(WatchKey::PageDown));
    let run = paging_harness(tmpdir.path()).run(keys);
    assert_eq!(
        run.result.state.log_scroll, 54,
        "one page down from the clamped top, not from an overshoot"
    );

    let run =
        paging_harness(tmpdir.path()).run([normal(WatchKey::PageUp), normal(WatchKey::PageDown)]);
    assert!(
        run.result.state.follow_logs,
        "paging back to the end resumes follow"
    );
}

#[test]
fn home_and_end_jump_to_the_oldest_and_live_lines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let run = paging_harness(tmpdir.path()).run([normal(WatchKey::Home)]);
    assert_eq!(run.result.state.log_scroll, 77);
    assert!(!run.result.state.follow_logs);

    let run = paging_harness(tmpdir.path()).run([normal(WatchKey::Home), normal(WatchKey::End)]);
    assert_eq!(run.result.state.log_scroll, 0);
    assert!(run.result.state.follow_logs);
    assert!(run.last_frame_text().contains("FOLLOW"));
}

#[test]
fn redraw_key_keeps_state_and_the_loop_running() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let run = WatchHarness::new(completed(local_snapshot(tmpdir.path())))
        .run([normal(WatchKey::Redraw), normal(WatchKey::Down)]);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
    assert!(run.frames.len() >= 3);
}

#[test]
fn frame_renderer_invalidate_forces_a_full_redraw() {
    with_watch_test_display((10, 2), || {
        let mut renderer = FrameRenderer::new();
        renderer.render("a\nb", (10, 2)).expect("render");
        assert!(!renderer.needs_full_redraw);
        renderer.invalidate();
        assert!(renderer.needs_full_redraw);
        renderer.render("a\nb", (10, 2)).expect("render again");
        assert!(!renderer.needs_full_redraw);
    });
}

#[test]
fn tab_moves_focus_and_routes_navigation_to_the_log_pane() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let run = paging_harness(tmpdir.path()).run([
        normal(WatchKey::FocusNext),
        normal(WatchKey::Up),
        normal(WatchKey::Up),
        normal(WatchKey::Up),
    ]);
    assert_eq!(run.result.state.focus, PaneFocus::Logs);
    assert_eq!(run.result.state.log_scroll, 3);
    assert!(!run.result.state.follow_logs);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("api"));
    let frame = run.last_frame_text();
    assert!(
        frame.contains("[Logs · api]"),
        "focused pane title is marked"
    );
    assert!(frame.contains("Services (2)"));
    assert!(!frame.contains("[Services]"));

    let run = paging_harness(tmpdir.path()).run([
        normal(WatchKey::FocusNext),
        normal(WatchKey::Up),
        normal(WatchKey::FocusNext),
        normal(WatchKey::Down),
    ]);
    assert_eq!(run.result.state.focus, PaneFocus::Services);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
    assert!(
        run.result.state.follow_logs,
        "switching service follows again"
    );
}

#[test]
fn zoom_fills_the_body_with_the_focused_pane() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    write_log(&snapshot, "api", "ERROR: boom\nok\n");

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::Zoom)]);
    assert!(run.result.state.zoomed);
    let frame = run.last_frame_text();
    assert!(frame.contains("[Services] (2)"));
    assert!(!frame.contains("Logs ·"));

    let run =
        WatchHarness::new(snapshot).run([normal(WatchKey::FocusNext), normal(WatchKey::Zoom)]);
    let lines = run.last_frame();
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("\u{256d}\u{2500} [Logs · api]"))
    );
    assert!(!run.last_frame_text().contains("STATE  SERVICE"));
    // No severity rail in the zoomed log so copied text is clean.
    assert!(
        lines
            .iter()
            .any(|line| panel_cells(line) == ["ERROR: boom"])
    );
}

#[test]
fn escape_closes_overlays_then_clears_search_then_unzooms() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));

    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::ShowDetail),
        normal(WatchKey::Help),
        normal(WatchKey::Escape),
    ]);
    assert!(!run.result.state.help_open);
    assert!(run.result.state.body_view == BodyView::ServiceDetail);

    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::ShowDetail),
        normal(WatchKey::Help),
        normal(WatchKey::Escape),
        normal(WatchKey::Escape),
    ]);
    assert!(!run.result.state.help_open);
    assert!(run.result.state.body_view != BodyView::ServiceDetail);

    let mut keys = vec![normal(WatchKey::Search)];
    keys.extend(typed("w"));
    keys.extend([
        search(SearchKey::Submit),
        normal(WatchKey::Zoom),
        normal(WatchKey::Escape),
    ]);
    let run = WatchHarness::new(snapshot.clone()).run(keys.clone());
    assert_eq!(run.result.state.filter, None, "Esc clears the filter first");
    assert!(run.result.state.zoomed);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));

    keys.push(normal(WatchKey::Escape));
    let run = WatchHarness::new(snapshot).run(keys);
    assert!(!run.result.state.zoomed, "then Esc unzooms");
}

#[test]
fn ctrl_c_quits_even_while_typing_a_query() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut keys = vec![normal(WatchKey::LogSearch)];
    keys.extend(typed("q"));
    keys.push(normal(WatchKey::Quit));
    // Anything scripted after Ctrl-C must never run.
    keys.push(normal(WatchKey::Down));
    let run = WatchHarness::new(completed(local_snapshot(tmpdir.path()))).run(keys);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("api"));
    assert_eq!(run.result.state.log_query.as_deref(), Some("q"));
}

#[test]
fn service_filter_applies_while_typing_and_cancel_restores_it() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));

    let mut keys = vec![normal(WatchKey::Search)];
    keys.extend(typed("wor"));
    let run = WatchHarness::new(snapshot.clone()).run(keys.clone());
    let frame = run.last_frame_text();
    assert!(frame.contains("filter services: wor"));
    assert!(frame.contains("filter: wor"));
    assert!(!frame.contains("READY"), "api is filtered out while typing");

    keys.push(search(SearchKey::Cancel));
    let run = WatchHarness::new(snapshot.clone()).run(keys);
    assert_eq!(run.result.state.filter, None);

    let mut keys = vec![normal(WatchKey::Search)];
    keys.extend(typed("wor"));
    keys.push(search(SearchKey::Submit));
    let run = WatchHarness::new(snapshot).run(keys);
    assert_eq!(run.result.state.filter.as_deref(), Some("wor"));
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
}

fn search_harness(root: &Path) -> WatchHarness {
    let snapshot = completed(local_snapshot(root));
    write_log(
        &snapshot,
        "api",
        "start\nhit one\nx\nhit two\ny\nhit three\nz\n",
    );
    WatchHarness::new(snapshot)
}

fn find_keys(query: &str) -> Vec<WatchInput> {
    let mut keys = vec![normal(WatchKey::LogSearch)];
    keys.extend(typed(query));
    keys.push(search(SearchKey::Submit));
    keys
}

#[test]
fn log_find_jumps_to_the_newest_match_and_marks_the_rail() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let run = search_harness(tmpdir.path()).run(find_keys("hit"));
    assert_eq!(run.result.state.log_query.as_deref(), Some("hit"));
    assert_eq!(run.result.state.log_cursor, Some(5));
    assert!(!run.result.state.follow_logs);
    let frame = run.last_frame_text();
    assert!(frame.contains("\u{25b6} hit three"), "{frame}");
    assert!(frame.contains("/ hit two"));
    assert!(frame.contains("/hit 3 matches"));

    // Cancelling an in-progress find restores the previous view.
    let mut keys = vec![normal(WatchKey::LogSearch)];
    keys.extend(typed("hit"));
    keys.push(search(SearchKey::Cancel));
    let run = search_harness(tmpdir.path()).run(keys);
    assert_eq!(run.result.state.log_query, None);
    assert_eq!(run.result.state.log_cursor, None);
    assert!(run.result.state.follow_logs);
}

#[test]
fn n_and_shift_n_step_through_matches_and_wrap() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let run_with = |extra: &[WatchKey]| {
        let mut keys = find_keys("hit");
        keys.extend(extra.iter().copied().map(normal));
        search_harness(tmpdir.path()).run(keys).result.state
    };
    assert_eq!(run_with(&[WatchKey::MatchOlder]).log_cursor, Some(3));
    assert_eq!(
        run_with(&[WatchKey::MatchOlder, WatchKey::MatchOlder]).log_cursor,
        Some(1)
    );
    let wrapped = run_with(&[WatchKey::MatchOlder; 3]);
    assert_eq!(wrapped.log_cursor, Some(5));
    assert_eq!(
        wrapped.notice.as_deref(),
        Some("search wrapped to the newest lines")
    );
    let newer = run_with(&[
        WatchKey::MatchOlder,
        WatchKey::MatchOlder,
        WatchKey::MatchNewer,
    ]);
    assert_eq!(newer.log_cursor, Some(3));
    let wrapped = run_with(&[WatchKey::MatchNewer]);
    assert_eq!(wrapped.log_cursor, Some(1));
    assert_eq!(
        wrapped.notice.as_deref(),
        Some("search wrapped to the oldest lines")
    );

    let run = search_harness(tmpdir.path()).run([normal(WatchKey::MatchOlder)]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("no active search; press f to find in logs")
    );
}

#[test]
fn e_and_shift_e_jump_between_error_lines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let harness = || {
        let snapshot = completed(local_snapshot(tmpdir.path()));
        write_log(
            &snapshot,
            "api",
            "ok\nERROR: boom\nfine\nwarning: low disk\nTraceback (most recent call last)\ndone\n",
        );
        WatchHarness::new(snapshot)
    };
    let run = harness().run([normal(WatchKey::ErrorOlder)]);
    assert_eq!(run.result.state.log_cursor, Some(4));
    let frame = run.last_frame_text();
    assert!(frame.contains("\u{25b6} Traceback (most recent call last)"));
    assert!(frame.contains("E ERROR: boom"), "{frame}");
    assert!(frame.contains("W warning: low disk"));

    let run = harness().run([normal(WatchKey::ErrorOlder), normal(WatchKey::ErrorOlder)]);
    assert_eq!(run.result.state.log_cursor, Some(1));
    let run = harness().run([
        normal(WatchKey::ErrorOlder),
        normal(WatchKey::ErrorOlder),
        normal(WatchKey::ErrorNewer),
    ]);
    assert_eq!(run.result.state.log_cursor, Some(4));
}

#[test]
fn all_logs_view_is_built_on_demand() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    write_log(&snapshot, "api", "hello api\n");
    write_log(&snapshot, "worker", "hello worker\n");

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::ToggleAllLogs)]);
    assert_eq!(run.result.state.log_view_mode, LogViewMode::All);
    let frame = run.last_frame_text();
    assert!(frame.contains("Logs · all services"));
    assert!(frame.contains("[api]    hello api"));
    assert!(frame.contains("[worker] hello worker"));

    let run = WatchHarness::new(snapshot).run([
        normal(WatchKey::ToggleAllLogs),
        normal(WatchKey::ToggleAllLogs),
    ]);
    assert_eq!(run.result.state.log_view_mode, LogViewMode::Selected);
}

#[test]
fn wrap_and_sort_toggles_keep_the_selected_service() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::Down),
        normal(WatchKey::ToggleWrap),
        normal(WatchKey::CycleSort),
    ]);
    assert!(run.result.state.log_wrap);
    assert_eq!(run.result.state.sort_mode, ServiceSort::Triage);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
    assert!(run.last_frame_text().contains("WRAP"));
    assert!(run.last_frame_text().contains("triage"));

    let mut harness = WatchHarness::new(snapshot);
    harness.prefs.sort = ServiceSort::Triage;
    harness.initial_service = Some("worker".into());
    let run = harness.run([]);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
}

#[test]
fn d_copies_the_debug_command_only_after_a_failure() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::CopyDebug)]);
    assert_eq!(run.result.command_hint, None);
    assert_eq!(run.result.state.notice.as_deref(), Some(COPY_MOVED));

    let mut failed = snapshot;
    failed.scheduler.state = "FAILED".into();
    failed.scheduler.terminal = true;
    failed.scheduler.failed = true;
    let expected = command_hint_for_key(CopyKey::Debug, &failed.record, None);
    let mut harness = WatchHarness::new(failed);
    harness.hold_on_exit = HoldOnExit::Failure;
    let run = harness.run([normal(WatchKey::CopyDebug)]);
    assert_eq!(run.result.command_hint.as_deref(), Some(expected.as_str()));
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("sent debug command to clipboard (OSC 52)")
    );
}

/// Keys people learned before keep telling them where the action went, and
/// never do something else.
#[test]
fn retired_keys_name_their_replacement() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    for (code, replacement) in [
        ('l', "y"),
        ('s', "y"),
        ('x', "y"),
        ('X', "y"),
        ('p', "Space"),
        ('R', "Ctrl-L"),
    ] {
        let input = map_key_event(
            key(KeyCode::Char(code), KeyModifiers::NONE),
            InputMode::Normal,
        )
        .expect("a mapped key");
        let run = WatchHarness::new(snapshot.clone()).run([input]);
        assert_eq!(run.result.command_hint, None, "{code}");
        assert!(
            run.result
                .state
                .notice
                .as_deref()
                .is_some_and(|notice| notice.ends_with(replacement)),
            "{code}: {:?}",
            run.result.state.notice
        );
    }
}

#[test]
fn footer_says_what_quit_does() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    // Wide terminals explain that detaching leaves the job running.
    let mut harness = WatchHarness::new(snapshot.clone());
    harness.size = (160, 30);
    let run = harness.run([]);
    let footer = run.last_frame().last().cloned().unwrap_or_default();
    assert!(
        footer.ends_with("? help  q detach (job keeps running)"),
        "{footer}"
    );
    assert!(footer.starts_with("NAV "), "{footer}");
    assert!(
        footer.contains("VIEW D dag  F files  v quality  L pager"),
        "{footer}"
    );
    // Narrower ones keep every keycap and give up the group labels and the
    // explanation first.
    let run = WatchHarness::new(snapshot.clone()).run([]);
    let footer = run.last_frame().last().cloned().unwrap_or_default();
    assert!(footer.contains("v quality"), "{footer}");
    assert!(footer.contains("r restart  c stop"), "{footer}");
    assert!(footer.ends_with("? help  q detach"), "{footer}");

    let mut harness = WatchHarness::new(snapshot);
    harness.prefs.quit_action = QuitAction::StopJob;
    let run = harness.run([]);
    let footer = run.last_frame().last().cloned().unwrap_or_default();
    assert!(footer.ends_with("? help  q stop & quit"), "{footer}");
}

#[test]
fn pager_key_opens_the_selected_log_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    take_pager_requests();

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::OpenPager)]);
    assert!(take_pager_requests().is_empty());
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("no log file yet for api")
    );

    let log = write_log(&snapshot, "api", "hello\n");
    WatchHarness::new(snapshot).run([normal(WatchKey::OpenPager)]);
    assert_eq!(take_pager_requests(), vec![log]);
}

#[test]
fn pager_command_defaults_to_less_at_the_end() {
    assert_eq!(
        pager_command(None),
        ("less".to_string(), vec!["-R".to_string(), "+G".to_string()])
    );
    assert_eq!(
        pager_command(Some("  ")),
        ("less".to_string(), vec!["-R".to_string(), "+G".to_string()])
    );
    assert_eq!(
        pager_command(Some("most -s")),
        ("most".to_string(), vec!["-s".to_string()])
    );
}

#[test]
fn pager_handoff_restores_both_terminal_modes_and_reports_the_first_error() {
    let calls = RefCell::new(Vec::new());
    let step = |name: &'static str, result: Result<()>| {
        let calls = &calls;
        move || {
            calls.borrow_mut().push(name);
            result
        }
    };
    let pager = |outcome: PagerOutcome| {
        let calls = &calls;
        move || {
            calls.borrow_mut().push("pager");
            outcome
        }
    };
    let failing = |message: &'static str| Err(anyhow::anyhow!(message));

    // Normal round trip.
    let outcome = hand_terminal_to_pager(
        step("leave", Ok(())),
        pager(PagerOutcome::Closed),
        step("raw", Ok(())),
        step("screen", Ok(())),
    )
    .expect("clean handoff");
    assert_eq!(outcome, PagerOutcome::Closed);
    assert_eq!(calls.take(), ["leave", "pager", "raw", "screen"]);

    // A failing pager command is not a terminal error.
    let outcome = hand_terminal_to_pager(
        step("leave", Ok(())),
        pager(PagerOutcome::CommandFailed(
            "pager 'less' exited with 1".into(),
        )),
        step("raw", Ok(())),
        step("screen", Ok(())),
    )
    .expect("pager failure is not a terminal error");
    assert_eq!(
        outcome,
        PagerOutcome::CommandFailed("pager 'less' exited with 1".into())
    );
    assert_eq!(calls.take(), ["leave", "pager", "raw", "screen"]);

    // Re-entry attempts both steps and reports the first failure.
    let err = hand_terminal_to_pager(
        step("leave", Ok(())),
        pager(PagerOutcome::Closed),
        step("raw", failing("raw mode lost")),
        step("screen", Ok(())),
    )
    .expect_err("raw mode failure is fatal");
    assert_eq!(err.to_string(), "raw mode lost");
    assert_eq!(calls.take(), ["leave", "pager", "raw", "screen"]);
    let err = hand_terminal_to_pager(
        step("leave", Ok(())),
        pager(PagerOutcome::Closed),
        step("raw", failing("raw mode lost")),
        step("screen", failing("alternate screen lost")),
    )
    .expect_err("both re-entry steps failed");
    assert_eq!(err.to_string(), "raw mode lost");
    assert_eq!(calls.take(), ["leave", "pager", "raw", "screen"]);
    let err = hand_terminal_to_pager(
        step("leave", Ok(())),
        pager(PagerOutcome::Closed),
        step("raw", Ok(())),
        step("screen", failing("alternate screen lost")),
    )
    .expect_err("alternate screen failure is fatal");
    assert_eq!(err.to_string(), "alternate screen lost");
    assert_eq!(calls.take(), ["leave", "pager", "raw", "screen"]);

    // Failing to leave the watch UI never starts the pager.
    let err = hand_terminal_to_pager(
        step("leave", failing("cooked mode refused")),
        pager(PagerOutcome::Closed),
        step("raw", Ok(())),
        step("screen", Ok(())),
    )
    .expect_err("leave failure is fatal");
    assert_eq!(err.to_string(), "cooked mode refused");
    assert_eq!(calls.take(), ["leave"]);
}

#[test]
fn pager_command_failure_is_a_notice_and_terminal_errors_end_the_loop() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let log = write_log(&snapshot, "api", "hello\n");
    take_pager_requests();

    let run = with_scripted_pager(
        ScriptedPager::Outcome(PagerOutcome::CommandFailed(
            "pager 'less' exited with exit status: 2".into(),
        )),
        || WatchHarness::new(snapshot.clone()).run([normal(WatchKey::OpenPager)]),
    );
    assert_eq!(take_pager_requests(), vec![log.clone()]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("pager: pager 'less' exited with exit status: 2")
    );

    // A terminal leave/re-enter error must not leave the loop drawing frames
    // onto the cooked screen: it ends the loop so the guard restores.
    let (result, frames) = with_scripted_pager(
        ScriptedPager::TerminalError("failed to re-enter the watch UI after the pager"),
        || {
            WatchHarness::new(snapshot).try_run([
                normal(WatchKey::OpenPager),
                normal(WatchKey::Down),
                normal(WatchKey::Down),
            ])
        },
    );
    assert_eq!(take_pager_requests(), vec![log]);
    let err = result.expect_err("terminal error ends the loop");
    assert_eq!(
        err.to_string(),
        "failed to re-enter the watch UI after the pager"
    );
    assert_eq!(
        frames.len(),
        1,
        "no frame is drawn after the terminal error"
    );
}

#[test]
fn mouse_toggle_and_refresh_report_through_notices() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::ToggleMouse)]);
    assert!(run.result.state.mouse_enabled);
    assert!(
        run.result
            .state
            .notice
            .as_deref()
            .is_some_and(|notice| notice.starts_with("mouse capture on"))
    );
    assert!(run.last_frame_text().contains("MOUSE"));

    let mut harness = WatchHarness::new(snapshot.clone());
    harness.prefs.mouse = true;
    let run = harness.run([normal(WatchKey::ToggleMouse)]);
    assert!(!run.result.state.mouse_enabled);

    let run = WatchHarness::new(snapshot).run([normal(WatchKey::Redraw)]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("refreshing job state")
    );
}

#[test]
fn failed_job_holds_on_the_failing_service_with_remediation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.scheduler.state = "FAILED".into();
    snapshot.scheduler.terminal = true;
    snapshot.scheduler.failed = true;
    snapshot.services[1].status = Some("failed".into());
    snapshot.services[1].last_exit_code = Some(1);
    write_log(&snapshot, "worker", "Traceback (most recent call last)\n");

    let mut harness = WatchHarness::new(snapshot);
    harness.hold_on_exit = HoldOnExit::Failure;
    let run = harness.run([]);
    assert!(matches!(run.result.outcome, WatchOutcome::Failed(_)));
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
    let lines = run.last_frame();
    assert!(
        lines[2].starts_with("\u{2717} FAILED · worker exit 1 "),
        "{lines:#?}"
    );
    // Only the log explains an ordinary exit code, so the advice leads there.
    assert!(
        lines[3].starts_with("Next   read the failing log: e "),
        "{lines:#?}"
    );
    let footer = lines.last().cloned().unwrap_or_default();
    // A failed job offers the debug command first; quitting just exits
    // because the job already ended.
    assert!(footer.contains("d copy debug  L log"), "{footer}");
    assert!(!footer.contains("ACT "), "{footer}");
    assert!(footer.ends_with("? help  q exit"), "{footer}");
    let exit_tail = run.result.exit_tail.expect("exit tail");
    assert_eq!(exit_tail.service, "worker");
    assert_eq!(exit_tail.lines, vec!["Traceback (most recent call last)"]);
}

#[test]
fn exit_tail_keeps_the_last_twenty_lines_including_the_live_line() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    write_log(
        &snapshot,
        "api",
        &format!("{}progress 7%", numbered_lines(30)),
    );
    let run = WatchHarness::new(snapshot).run([]);
    let tail = run.result.exit_tail.expect("exit tail");
    assert_eq!(tail.lines.len(), EXIT_LOG_TAIL_LINES);
    assert_eq!(tail.lines.first().map(String::as_str), Some("line 011"));
    assert_eq!(tail.lines.last().map(String::as_str), Some("progress 7%"));
}

#[test]
fn exit_tail_lines_strip_color_when_stdout_has_none() {
    let tail = ExitLogTail {
        service: "api".into(),
        lines: vec!["\x1b[31mred\x1b[0m".into(), "plain".into()],
    };
    assert_eq!(
        exit_log_tail_lines(&tail, &plain_style()),
        vec!["Last log lines (api):", "  red", "  plain"]
    );
    let colored = exit_log_tail_lines(&tail, &StyleContext::for_test(true, true));
    assert_eq!(colored[1], format!("  \x1b[31mred\x1b[0m{ANSI_RESET_ALL}"));
    assert!(
        exit_log_tail_lines(
            &ExitLogTail {
                service: "api".into(),
                lines: Vec::new()
            },
            &plain_style()
        )
        .is_empty()
    );
}

#[test]
fn exit_tail_rereads_output_flushed_after_the_last_tail_tick() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.scheduler.state = "FAILED".into();
    snapshot.scheduler.terminal = true;
    snapshot.scheduler.failed = true;
    let failed = WatchOutcome::Failed(snapshot.scheduler.clone());
    let log = write_log(&snapshot, "api", "Traceback (most recent call last)\n");
    let record = snapshot.record.clone();
    let expected = vec![
        "Traceback (most recent call last)",
        "RuntimeError: boom",
        "exit 1",
    ];

    // The crash lines land after the view last tailed the log.
    let session = session_for(&record, snapshot.clone());
    append_log(&log, "RuntimeError: boom\nexit 1");
    let tail = session
        .into_result(failed.clone())
        .exit_tail
        .expect("exit tail");
    assert_eq!(tail.service, "api");
    assert_eq!(tail.lines, expected);

    // A log that disappeared falls back to what the view already held.
    let session = session_for(&record, snapshot);
    fs::remove_file(&log).expect("remove log");
    let tail = session.into_result(failed).exit_tail.expect("exit tail");
    assert_eq!(tail.lines, expected);
}

#[test]
fn exit_tail_suffix_is_byte_bounded() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    let mut contents = numbered_lines(5);
    contents.push_str(&"p\r".repeat(MAX_SEED_BYTES as usize));
    contents.push_str("final 100%");
    fs::write(&path, &contents).expect("log");
    let lines = read_log_suffix(&path, EXIT_LOG_TAIL_LINES).expect("suffix");
    assert_eq!(lines.last().map(String::as_str), Some("final 100%"));
    assert!(
        lines
            .first()
            .is_some_and(|line| line.contains("older output not shown")),
        "{lines:?}"
    );
    assert!(read_log_suffix(&tmpdir.path().join("missing.log"), 5).is_some_and(|l| l.is_empty()));
}

#[test]
fn restart_writes_a_request_for_local_and_slurm_jobs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    // Pressing `r` enters confirmation mode; only `y` writes the restart file.
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("restart requested: api (job 12345)")
    );
    let restart_dir = runtime_job_root_for_record(&record)
        .join("control")
        .join("restart");
    assert_eq!(fs::read_dir(&restart_dir).expect("restart dir").count(), 1);

    // Local `dev` jobs that pre-created `dev-control/` keep using `dev-control/restart`.
    let dev_control_dir = runtime_job_root_for_record(&record).join("dev-control");
    fs::create_dir_all(&dev_control_dir).expect("dev-control");
    let run_dev = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    assert_eq!(
        run_dev.result.state.notice.as_deref(),
        Some("restart requested: api (job 12345)")
    );
    assert_eq!(
        fs::read_dir(dev_control_dir.join("restart"))
            .expect("dev-control restart dir")
            .count(),
        1
    );

    // Live Slurm jobs write restart requests under `<job-root>/control/restart`.
    let slurm_tmp = tempfile::tempdir().expect("slurm tmpdir");
    let mut slurm = local_snapshot(slurm_tmp.path());
    slurm.record.backend = SubmissionBackend::Slurm;
    let slurm_record = slurm.record.clone();
    let run_slurm = WatchHarness::new(slurm).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    assert_eq!(
        run_slurm.result.state.notice.as_deref(),
        Some("restart requested: api (job 12345)")
    );
    let slurm_restart_dir = runtime_job_root_for_record(&slurm_record)
        .join("control")
        .join("restart");
    assert_eq!(
        fs::read_dir(&slurm_restart_dir)
            .expect("slurm restart dir")
            .count(),
        1
    );
}

#[test]
fn run_watch_archive_ui_rejects_unknown_service_after_guard_entry_as_post_entry_error() {
    struct RestoreDisableEnv(Option<std::ffi::OsString>);
    impl Drop for RestoreDisableEnv {
        fn drop(&mut self) {
            // SAFETY: caller holds `crate::test_support::env_lock()`.
            unsafe {
                match self.0.take() {
                    Some(val) => {
                        std::env::set_var(crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV, val)
                    }
                    None => std::env::remove_var(crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV),
                }
            }
        }
    }

    let _env_guard = crate::test_support::env_lock()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let _restore = RestoreDisableEnv(std::env::var_os(
        crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV,
    ));
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::remove_var(crate::watch_ui::terminal::DISABLE_WATCH_UI_ENV);
    }

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmpdir.path(), "COMPLETED", None);
    let mut prefs = test_prefs();
    prefs.archive_root = Some(tmpdir.path().to_path_buf());

    let err =
        crate::watch_ui::app::run_watch_archive_ui(record, Some("nonexistent-service"), 20, prefs)
            .expect_err("unknown service fails archive watch");
    assert!(
        is_post_entry_watch_error(&err),
        "failure after TerminalGuard::enter must be marked post-entry: {err:#}"
    );
    assert!(err.to_string().contains("nonexistent-service"), "{err:#}");
}

#[test]
fn exit_target_lines_formats_unswitched_command_hint_without_job_qualifier() {
    let state = WatchHarness::new(sample_snapshot()).run([]).result.state;
    let result = WatchLoopResult {
        outcome: WatchOutcome::Completed(completed(sample_snapshot()).scheduler),
        command_hint: Some("hpc-compose stats --job-id 12345".into()),
        hint_job: None,
        exit_tail: None,
        targets: None,
        state,
    };
    assert_eq!(
        exit_target_lines(&result),
        vec!["next command: hpc-compose stats --job-id 12345"]
    );
}

#[test]
fn watch_loop_keeps_current_session_when_job_switch_fails() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let first = write_local_watch_job_as(tmpdir.path(), "local-ok", "COMPLETED", None);
    let options = missing_scheduler_options();
    let snapshot =
        build_ps_snapshot_with_status(&first.compose_file, Some(&first.job_id), &options, None)
            .expect("snapshot");

    // A second tracked Slurm job whose record cannot be loaded because its
    // compose file does not exist and Slurm binaries are missing.
    let mut broken_record = first.clone();
    broken_record.job_id = "slurm-broken".into();
    broken_record.backend = SubmissionBackend::Slurm;
    broken_record.compose_file = tmpdir.path().join("missing-compose.yaml");

    // Archive mode without `archive_root` causes `switch_config`'s observation
    // load to return an error, exercising the failed-switch recovery path.
    let mut harness = WatchHarness::new(snapshot);
    harness.prefs.archive_mode = true;
    harness.prefs.archive_root = None;
    harness.jobs = vec![
        listed(&first, "local-ok", "demo", ListedJobState::Completed),
        ListedJob {
            record: broken_record,
            name: "broken".into(),
            state: ListedJobState::Running,
            state_at_unix: None,
        },
    ];
    let run = harness.run([normal(WatchKey::NextJob)]);
    assert_eq!(run.result.state.job_id, "local-ok");
    assert!(
        run.result
            .state
            .notice
            .as_deref()
            .is_some_and(|n| n.starts_with("switch to job slurm-broken failed:")),
        "{:?}",
        run.result.state.notice
    );
}

#[test]
fn watch_loop_advances_archive_replay_timer_and_handles_live_pager_and_pre_key_resize() {
    // 1. Archive replay loop advances the DVR cursor when REPLAY_TICK_INTERVAL elapses
    //    and handles Ctrl-L as InputEffect::Redraw.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = finished_job_with_telemetry(tmpdir.path());
    let options = missing_scheduler_options();
    let mut archive_prefs = test_prefs();
    archive_prefs.archive_root = Some(tmpdir.path().to_path_buf());
    archive_prefs.archive_replay = true;
    let config = crate::watch_ui::app::prepare_archive_watch_config(
        &record,
        None,
        50,
        archive_prefs,
        &options,
    )
    .expect("archive config");

    struct TimedReplayEvents {
        step: usize,
    }
    impl WatchEventSource for TimedReplayEvents {
        fn poll_event(
            &mut self,
            _timeout: Duration,
            _mode: InputMode,
        ) -> Result<Option<WatchInput>> {
            self.step += 1;
            match self.step {
                1 => Ok(Some(normal(WatchKey::TogglePause))),
                2 => {
                    std::thread::sleep(Duration::from_millis(95));
                    Ok(None)
                }
                3 => Ok(Some(normal(WatchKey::Redraw))),
                _ => Ok(Some(normal(WatchKey::Quit))),
            }
        }
    }

    let mut events = TimedReplayEvents { step: 0 };
    let (archive_res, archive_frames) = with_watch_test_display((120, 30), || {
        run_watch_ui_loop(&record, &options, config, &mut events)
    });
    let archive_res = archive_res.expect("archive replay loop");
    assert!(archive_frames.len() >= 2, "expected multiple replay frames");
    assert!(
        archive_frames.iter().any(|f| f.contains("REPLAY")),
        "archive replay header rendered"
    );
    assert!(
        matches!(archive_res.outcome, WatchOutcome::Interrupted(_)),
        "quitting mid-replay exits cleanly: {:?}",
        archive_res.outcome
    );

    // 2. Live running job (with background WatchWorker): OpenPager pauses & resumes
    //    the worker, resize occurring before a key triggers pre-key redraw, and
    //    all-ready services exercise notifier seeding & loop notifications.
    let live_dir = tempfile::tempdir().expect("live tmpdir");
    let mut live_snap = local_snapshot(live_dir.path());
    live_snap.services[0].readiness_configured = Some(true);
    live_snap.services[0].healthy = Some(true);
    let log_file = write_log(&live_snap, "api", "ready\n");
    take_pager_requests();

    struct ResizeAndPagerEvents {
        step: usize,
    }
    impl WatchEventSource for ResizeAndPagerEvents {
        fn poll_event(
            &mut self,
            _timeout: Duration,
            _mode: InputMode,
        ) -> Result<Option<WatchInput>> {
            self.step += 1;
            match self.step {
                1 => Ok(Some(normal(WatchKey::OpenPager))),
                2 => {
                    // Simulate terminal resize arriving before the next key press.
                    set_watch_test_terminal_size(Some((100, 26)));
                    Ok(Some(normal(WatchKey::ToggleMouse)))
                }
                _ => Ok(Some(normal(WatchKey::Quit))),
            }
        }
    }

    let live_record = live_snap.record.clone();
    let mut live_events = ResizeAndPagerEvents { step: 0 };
    let (live_res, _live_frames) = with_watch_test_display((120, 30), || {
        run_watch_ui_loop(
            &live_record,
            &options,
            WatchLoopConfig {
                initial: WatchObservation::live(live_snap),
                initial_service: None,
                lines: 50,
                hold_on_exit: HoldOnExit::Always,
                prefs: test_prefs(),
                style: plain_style(),
                service_graph: None,
                jobs: Vec::new(),
                jobs_total: 0,
            },
            &mut live_events,
        )
    });
    let live_res = live_res.expect("live watch loop");
    assert_eq!(take_pager_requests(), vec![log_file]);
    assert!(live_res.state.mouse_enabled);
}

#[test]
fn watch_loop_adopts_finished_run_when_live_job_reaches_terminal_state() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = finished_job_with_telemetry(tmpdir.path());
    let options = missing_scheduler_options();
    // Start with a non-terminal snapshot while disk state is COMPLETED with telemetry,
    // so the worker's first tick transitions the session to terminal and loads the finished run.
    let mut initial_snap =
        build_ps_snapshot_with_status(&record.compose_file, Some(&record.job_id), &options, None)
            .expect("snapshot");
    initial_snap.scheduler.state = "RUNNING".into();
    initial_snap.scheduler.terminal = false;

    struct WaitForTerminalEvents {
        started: Instant,
        refreshed: bool,
        seen_frames: Vec<String>,
    }
    impl WatchEventSource for WaitForTerminalEvents {
        fn poll_event(
            &mut self,
            _timeout: Duration,
            _mode: InputMode,
        ) -> Result<Option<WatchInput>> {
            // Drain captured frames so we quit immediately once the held COMPLETED
            // view has rendered, while allowing up to 3s under heavy CI/llvm-cov load.
            self.seen_frames.extend(display_test_hooks::take_capture());
            display_test_hooks::begin_capture();
            if self.seen_frames.iter().any(|f| f.contains("COMPLETED"))
                || self.started.elapsed() >= Duration::from_secs(3)
            {
                return Ok(Some(normal(WatchKey::Quit)));
            }
            if !self.refreshed {
                self.refreshed = true;
                return Ok(Some(normal(WatchKey::Redraw)));
            }
            std::thread::sleep(Duration::from_millis(20));
            Ok(None)
        }
    }

    let mut prefs = test_prefs();
    prefs.data_refresh = Some(Duration::from_millis(30));
    let mut events = WaitForTerminalEvents {
        started: Instant::now(),
        refreshed: false,
        seen_frames: Vec::new(),
    };
    let (res, trailing_frames) = with_watch_test_display((120, 30), || {
        run_watch_ui_loop(
            &record,
            &options,
            WatchLoopConfig {
                initial: WatchObservation::live(initial_snap),
                initial_service: None,
                lines: 50,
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
    let res = res.expect("terminal transition loop");
    events.seen_frames.extend(trailing_frames);
    assert!(
        events.seen_frames.iter().any(|f| f.contains("COMPLETED")),
        "expected held terminal COMPLETED frame before quit"
    );
    assert!(
        matches!(res.outcome, WatchOutcome::Completed(_)),
        "{:?}",
        res.outcome
    );
}

#[test]
fn watch_loop_recovers_from_initial_state_error_and_exits_on_terminal_with_hold_never() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmpdir.path(), "RUNNING", Some(std::process::id()));
    let state_path = state_path_for_record(&record);
    // Start with a corrupt state.json so initial WatchObservation records status_error.
    fs::write(&state_path, "{ corrupt json").expect("corrupt state");
    let options = missing_scheduler_options();
    let initial = WatchObservation::load(&record, &test_prefs(), &options).expect("load obs");
    assert!(initial.state_error.is_some());

    struct RecoverThenFinishEvents {
        state_path: PathBuf,
        started: Instant,
        repaired: bool,
    }
    impl WatchEventSource for RecoverThenFinishEvents {
        fn poll_event(
            &mut self,
            _timeout: Duration,
            _mode: InputMode,
        ) -> Result<Option<WatchInput>> {
            if !self.repaired {
                self.repaired = true;
                // Repair state.json to COMPLETED and nudge the worker with Ctrl-L so it
                // recovers immediately, clears status_error (invalidating the renderer),
                // and HoldOnExit::Never exits automatically.
                fs::write(
                    &self.state_path,
                    serde_json::json!({
                        "backend": SubmissionBackend::Local,
                        "job_status": "COMPLETED",
                        "job_exit_code": 0,
                        "services": []
                    })
                    .to_string(),
                )
                .expect("write recovered state");
                return Ok(Some(normal(WatchKey::Redraw)));
            }
            if self.started.elapsed() < Duration::from_secs(3) {
                std::thread::sleep(Duration::from_millis(20));
                Ok(None)
            } else {
                Ok(Some(normal(WatchKey::Quit)))
            }
        }
    }

    let mut prefs = test_prefs();
    prefs.data_refresh = Some(Duration::from_millis(25));
    let mut events = RecoverThenFinishEvents {
        state_path,
        started: Instant::now(),
        repaired: false,
    };
    let (res, _frames) = with_watch_test_display((120, 30), || {
        run_watch_ui_loop(
            &record,
            &options,
            WatchLoopConfig {
                initial,
                initial_service: None,
                lines: 20,
                hold_on_exit: HoldOnExit::Never,
                prefs,
                style: plain_style(),
                service_graph: None,
                jobs: Vec::new(),
                jobs_total: 0,
            },
            &mut events,
        )
    });
    let res = res.expect("recovery loop");
    assert!(
        matches!(res.outcome, WatchOutcome::Completed(_)),
        "{:?}",
        res.outcome
    );
}
