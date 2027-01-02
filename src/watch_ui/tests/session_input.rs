//! Edge-case behavioral tests for watch session input routing, modals,
//! confirmation re-checks, search prompts, and overlay controls.

use super::fixtures::*;
use crate::job::lifecycle::WithdrawOutcome;

fn session_with_prefs<'r>(
    record: &'r SubmissionRecord,
    snapshot: PsSnapshot,
    prefs: WatchPrefs,
) -> WatchSession<'r> {
    WatchSession::new(
        record,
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
    .expect("session")
}

fn apply_service_filter(session: &mut WatchSession<'_>, text: &str) {
    session.handle_key(WatchKey::Search);
    for ch in text.chars() {
        session.handle_input(search(SearchKey::Char(ch)));
    }
    session.handle_input(search(SearchKey::Submit));
}

#[test]
fn modal_input_routing_ignores_mismatched_modal_events_and_preserves_global_keys() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    write_log(&snapshot, "api", &numbered_lines(30));
    let record = snapshot.record.clone();
    let badge = test_badge();
    let mut session = session_for(&record, snapshot);
    session.note_terminal_size(120, 30);
    session.logs.viewport = LogViewport {
        visible_rows: 10,
        total_rows: 30,
        end_line: 30,
        text_width: 80,
        ..LogViewport::default()
    };

    // Modal inputs arriving in Normal mode are ignored cleanly.
    for input in [
        WatchInput::Search(SearchKey::Char('a')),
        WatchInput::Confirm(ConfirmKey::Yes),
        WatchInput::Copy(CopyKey::Stats),
        WatchInput::Picker(PickerKey::Down),
    ] {
        assert_eq!(session.handle_input(input), InputEffect::None);
        assert_eq!(session.overlays.input_mode, InputMode::Normal);
    }

    // While typing a search query, non-global normal keys are ignored while
    // mouse scroll and Ctrl-L redraw still act.
    session.handle_key(WatchKey::Search);
    assert_eq!(session.overlays.input_mode, InputMode::Search);
    let selected_before = session.frame_model(1_000, None, &badge).selected_index;
    assert_eq!(
        session.handle_input(normal(WatchKey::Down)),
        InputEffect::None
    );
    assert_eq!(
        session.frame_model(1_000, None, &badge).selected_index,
        selected_before
    );
    assert_eq!(
        session.handle_input(normal(WatchKey::ScrollUp)),
        InputEffect::None
    );
    assert!(!session.logs.follow);
    assert_eq!(
        session.handle_input(normal(WatchKey::Redraw)),
        InputEffect::Refresh
    );
    // Notice is NOT overwritten by Ctrl-L while a modal prompt is open.
    assert_eq!(session.notices.notice, None);
    session.handle_input(search(SearchKey::Cancel));
    assert_eq!(session.overlays.input_mode, InputMode::Normal);
}

#[test]
fn copy_menu_handles_cancel_empty_log_line_unselected_logs_and_archive_restrictions() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot.clone());
    session.set_notice("stale notice");

    // Cancelling the copy menu clears any existing notice and leaves no hint.
    session.handle_key(WatchKey::Yank);
    assert_eq!(session.overlays.input_mode, InputMode::CopyMenu);
    session.handle_input(WatchInput::Copy(CopyKey::Cancel));
    assert_eq!(session.overlays.input_mode, InputMode::Normal);
    assert_eq!(session.notices.notice, None);
    assert_eq!(session.command_hint, None);

    // Copying a log line when the log pane has no lines surfaces an error notice.
    session.handle_key(WatchKey::Yank);
    session.handle_input(WatchInput::Copy(CopyKey::LogLine));
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("no log line")),
        "{:?}",
        session.notices.notice
    );
    assert_eq!(session.command_hint, None);

    // Copying a log line once lines exist copies via OSC 52 without setting command_hint.
    write_log(&snapshot, "api", "first line\nsecond line\n");
    session.tail_logs();
    session.handle_key(WatchKey::Yank);
    session.handle_input(WatchInput::Copy(CopyKey::LogLine));
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("OSC 52")),
        "{:?}",
        session.notices.notice
    );
    assert_eq!(
        session.command_hint, None,
        "copying a log line must not set next-command hint"
    );

    // Copying logs when a filter leaves zero selected services omits `--service`.
    apply_service_filter(&mut session, "no-such-service");
    session.handle_key(WatchKey::Yank);
    session.handle_input(WatchInput::Copy(CopyKey::Logs));
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("sent logs command to clipboard")),
        "{:?}",
        session.notices.notice
    );
    assert!(
        session
            .command_hint
            .as_deref()
            .is_some_and(|hint| !hint.contains("--service")),
        "{:?}",
        session.command_hint
    );

    // Archive mode rejects live-only copy items (`pull`, `shell`) with a notice.
    let mut archive_prefs = test_prefs();
    archive_prefs.archive_mode = true;
    archive_prefs.readonly = true;
    let mut archive_session = session_with_prefs(&record, snapshot, archive_prefs);
    for live_key in [CopyKey::Pull, CopyKey::Shell] {
        archive_session.handle_key(WatchKey::Yank);
        archive_session.handle_input(WatchInput::Copy(live_key));
        assert!(
            archive_session
                .notices
                .notice
                .as_deref()
                .is_some_and(|n| n.contains("archive")),
            "{live_key:?}: {:?}",
            archive_session.notices.notice
        );
    }
}

#[test]
fn confirm_rechecks_blockers_and_filesystem_errors_before_dispatching_actions() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.record.backend = SubmissionBackend::Slurm;
    let record = snapshot.record.clone();

    // 1. Terminal transition while confirmation is open blocks dispatch.
    let mut session = session_for(&record, snapshot.clone());
    session.note_terminal_size(120, 30);
    session.handle_key(WatchKey::Restart);
    session.after_render(None, true, None);
    session.snapshot.scheduler.terminal = true;
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart: job already terminal; no request sent")
    );

    // 2. Status error appearing while confirmation is open blocks dispatch.
    let mut session = session_for(&record, snapshot.clone());
    session.note_terminal_size(120, 30);
    session.handle_key(WatchKey::Restart);
    session.after_render(None, true, None);
    session.notices.status_error = Some("squeue timed out".into());
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("job state could not be checked (squeue timed out)")),
        "{:?}",
        session.notices.notice
    );

    // 3. Requeued job (`PENDING`) blocks an already-open GracefulCancel confirmation.
    let mut session = session_for(&record, snapshot.clone());
    session.note_terminal_size(120, 30);
    session.handle_key(WatchKey::GracefulCancel);
    session.after_render(None, true, None);
    session.snapshot.scheduler = status("PENDING", SchedulerSource::Squeue);
    session.handle_confirm_key(ConfirmAction::GracefulCancel, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("the job is queued again")),
        "{:?}",
        session.notices.notice
    );

    // 4. Non-stoppable transition (`COMPLETING`) blocks an already-open GracefulCancel.
    let mut session = session_for(&record, snapshot.clone());
    session.note_terminal_size(120, 30);
    session.handle_key(WatchKey::GracefulCancel);
    session.after_render(None, true, None);
    session.snapshot.scheduler = status("COMPLETING", SchedulerSource::Squeue);
    session.handle_confirm_key(ConfirmAction::GracefulCancel, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("no request sent")),
        "{:?}",
        session.notices.notice
    );

    // 5. Corrupt `state.json` written while prompt is open blocks dispatch.
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state parent")).expect("mkdir state");
    fs::write(&state_path, "{ not valid json").expect("write corrupt state");
    let mut session = session_for(&record, snapshot.clone());
    session.note_terminal_size(120, 30);
    session.handle_key(WatchKey::Restart);
    session.after_render(None, true, None);
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("job state could not be checked")),
        "{:?}",
        session.notices.notice
    );

    // 6. `state.json` with `job_finished_at` set blocks dispatch even before scheduler poll.
    fs::write(
        &state_path,
        serde_json::json!({
            "backend": SubmissionBackend::Slurm,
            "job_status": "COMPLETED",
            "job_finished_at": 1_700_000_500u64,
            "services": []
        })
        .to_string(),
    )
    .expect("write finished state");
    let mut session = session_for(&record, snapshot.clone());
    session.note_terminal_size(120, 30);
    session.handle_key(WatchKey::Restart);
    session.after_render(None, true, None);
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart: job already terminal; no request sent")
    );

    // 7. Missing `pending_confirm_service` blocks RestartService cleanly.
    fs::remove_file(&state_path).expect("remove state");
    let mut session = session_for(&record, snapshot.clone());
    session.note_terminal_size(120, 30);
    session.handle_key(WatchKey::Restart);
    session.after_render(None, true, None);
    session.overlays.pending_confirm_service = None;
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart: no service selected; no request sent")
    );

    // 8. Fresh `state.json` listing only `worker` blocks restart of `api`.
    fs::write(
        &state_path,
        serde_json::json!({
            "backend": SubmissionBackend::Slurm,
            "job_status": "RUNNING",
            "services": [{ "service_name": "worker", "status": "running" }]
        })
        .to_string(),
    )
    .expect("write worker-only state");
    let mut session = session_for(&record, snapshot.clone());
    session.note_terminal_size(120, 30);
    session.handle_key(WatchKey::Restart);
    session.after_render(None, true, None);
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart: service api is no longer part of the job; no request sent")
    );
    fs::remove_file(&state_path).expect("remove state");

    // 9. Dismissing a WithdrawQueued confirmation names "Withdrawal".
    let mut queued = snapshot.clone();
    queued.scheduler = status("PENDING", SchedulerSource::Squeue);
    let mut session = session_for(&record, queued);
    session.note_terminal_size(120, 30);
    session.handle_key(WatchKey::GracefulCancel);
    assert_eq!(
        session.overlays.input_mode,
        InputMode::Confirm(ConfirmAction::WithdrawQueued)
    );
    session.handle_confirm_key(ConfirmAction::WithdrawQueued, ConfirmKey::Cancel);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("Withdrawal dismissed. No request sent.")
    );

    // 10. Filesystem write failure on `control` surfaces clear failure notices for both actions.
    let blocker_dir = tempfile::tempdir().expect("blocker tmpdir");
    let mut fail_snap = local_snapshot(blocker_dir.path());
    fail_snap.record.backend = SubmissionBackend::Slurm;
    let fail_rec = fail_snap.record.clone();
    let control_path = runtime_job_root_for_record(&fail_rec).join("control");
    fs::create_dir_all(control_path.parent().expect("job root")).expect("mkdir job root");
    fs::write(&control_path, "not-a-directory").expect("create blocking file");

    let mut session = session_for(&fail_rec, fail_snap);
    session.note_terminal_size(120, 30);
    session.handle_key(WatchKey::Restart);
    session.after_render(None, true, None);
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.starts_with("restart failed:")),
        "{:?}",
        session.notices.notice
    );

    session.handle_key(WatchKey::GracefulCancel);
    session.after_render(None, true, None);
    session.handle_confirm_key(ConfirmAction::GracefulCancel, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.starts_with("graceful stop failed:")),
        "{:?}",
        session.notices.notice
    );
}

#[test]
fn request_controls_report_readonly_empty_selection_and_all_withdrawal_outcomes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();

    // Readonly blocks graceful stop without arming confirmation.
    let mut ro_prefs = test_prefs();
    ro_prefs.readonly = true;
    let mut ro = session_with_prefs(&record, snapshot.clone(), ro_prefs);
    ro.handle_key(WatchKey::GracefulCancel);
    assert_eq!(ro.overlays.input_mode, InputMode::Normal);
    assert_eq!(
        ro.notices.notice.as_deref(),
        Some("read-only mode: mutating controls disabled")
    );

    // Empty filtered service list reports "no service selected" for restart and pager.
    let mut session = session_for(&record, snapshot);
    session.note_terminal_size(120, 30);
    apply_service_filter(&mut session, "does-not-match");
    session.handle_key(WatchKey::Restart);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart: no service selected")
    );
    assert_eq!(session.handle_key(WatchKey::OpenPager), InputEffect::None);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("pager: no service selected")
    );

    // Every WithdrawOutcome variant formats an explicit state-based notice.
    session.report_withdrawal(Ok(WithdrawOutcome::Withdrawn));
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("job 12345 withdrawn from the queue")
    );
    session.report_withdrawal(Ok(WithdrawOutcome::AlreadyStarted {
        state: "RUNNING".into(),
    }));
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("job 12345 had already started (RUNNING); nothing was withdrawn")
    );
    session.report_withdrawal(Ok(WithdrawOutcome::AlreadyEnded {
        state: "COMPLETED".into(),
    }));
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("job 12345 had already ended (COMPLETED); nothing was withdrawn")
    );
    session.report_withdrawal(Ok(WithdrawOutcome::Unconfirmed));
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("withdrawal of job 12345 sent; waiting for Slurm to confirm")
    );
    session.report_withdrawal(Err(anyhow::anyhow!("scancel unreachable")));
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("withdraw failed: scancel unreachable")
    );
}

#[test]
fn view_toggles_search_edge_cases_wrap_anchor_and_escape_cursor_clearing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    write_log(
        &snapshot,
        "api",
        &format!("alpha {}\nERROR: beta\ngamma\n", "x".repeat(90)),
    );
    let record = snapshot.record.clone();
    let badge = test_badge();
    let mut session = session_for(&record, snapshot);
    session.note_terminal_size(120, 30);

    // Pressing the same view/overlay toggle twice opens then closes it cleanly.
    session.handle_key(WatchKey::ShowDetail);
    assert_eq!(
        session.frame_model(1_000, None, &badge).overlays.body_view,
        BodyView::ServiceDetail
    );
    session.handle_key(WatchKey::ShowDetail);
    assert_eq!(
        session.frame_model(1_000, None, &badge).overlays.body_view,
        BodyView::Panes
    );

    // Zoom from ServiceDetail returns to Panes while toggling zoom on.
    session.handle_key(WatchKey::ShowDetail);
    session.handle_key(WatchKey::Zoom);
    let fm = session.frame_model(1_000, None, &badge);
    assert_eq!(fm.overlays.body_view, BodyView::Panes);
    assert!(fm.overlays.zoomed);
    session.handle_key(WatchKey::Zoom);
    assert!(!session.frame_model(1_000, None, &badge).overlays.zoomed);

    session.handle_key(WatchKey::ToggleEvidence);
    assert_eq!(
        session
            .frame_model(1_000, None, &badge)
            .overlays
            .active_overlay,
        ActiveOverlay::Evidence
    );
    session.handle_key(WatchKey::ToggleEvidence);
    assert_eq!(
        session
            .frame_model(1_000, None, &badge)
            .overlays
            .active_overlay,
        ActiveOverlay::None
    );

    session.handle_key(WatchKey::ToggleDag);
    assert_eq!(
        session.frame_model(1_000, None, &badge).overlays.body_view,
        BodyView::Dag
    );
    session.handle_key(WatchKey::ToggleDag);
    assert_eq!(
        session.frame_model(1_000, None, &badge).overlays.body_view,
        BodyView::Panes
    );

    session.handle_key(WatchKey::ToggleFiles);
    assert_eq!(
        session
            .frame_model(1_000, None, &badge)
            .overlays
            .active_overlay,
        ActiveOverlay::Files
    );
    session.handle_key(WatchKey::ToggleFiles);
    assert_eq!(
        session
            .frame_model(1_000, None, &badge)
            .overlays
            .active_overlay,
        ActiveOverlay::None
    );

    // Out-of-range numeric shortcut leaves selection unchanged.
    assert_eq!(session.frame_model(1_000, None, &badge).selected_index, 0);
    session.handle_key(WatchKey::SelectNumber(9));
    assert_eq!(session.frame_model(1_000, None, &badge).selected_index, 0);

    // Replay keys outside archive mode are harmless no-ops.
    for replay_key in [
        WatchKey::ReplayBack,
        WatchKey::ReplayForward,
        WatchKey::ReplayFaster,
        WatchKey::ReplaySlower,
    ] {
        session.handle_key(replay_key);
    }
    assert_eq!(session.notices.notice, None);

    // Pressing `/` while focused on the Logs pane enters LogSearch directly.
    session.handle_key(WatchKey::FocusNext);
    assert_eq!(
        session.frame_model(1_000, None, &badge).overlays.focus,
        PaneFocus::Logs
    );

    // Pause logs, establish a wrapped anchor via render, then toggle wrap and
    // verify the anchor resets its intra-line row to 0.
    session.handle_key(WatchKey::ToggleWrap);
    session.handle_key(WatchKey::TogglePause);
    let rendered = render_watch_frame_model(&session.frame_model(1_000, None, &badge), 80, 12);
    session.after_render(
        rendered.log_view,
        rendered.confirm_shown,
        rendered.overlay_scroll,
    );
    session.handle_key(WatchKey::ToggleWrap);
    if let Some(anchor) = session.frame_model(1_000, None, &badge).logs.anchor {
        assert_eq!(anchor.row, 0, "rewrapping resets intra-line anchor row");
    }

    // Jump to the ERROR line (sets logs.cursor = Some(1)), open LogSearch via `/`,
    // type a non-matching query, and verify saved cursor/scroll are preserved.
    session.handle_key(WatchKey::ErrorOlder);
    assert_eq!(
        session.frame_model(1_000, None, &badge).logs.cursor,
        Some(1)
    );
    let scroll_before = session.logs.scroll;
    session.handle_key(WatchKey::Search);
    assert_eq!(session.overlays.input_mode, InputMode::LogSearch);
    for ch in "no-match-xyz".chars() {
        session.handle_input(search(SearchKey::Char(ch)));
    }
    assert_eq!(
        session.frame_model(1_000, None, &badge).logs.cursor,
        Some(1)
    );
    assert_eq!(session.logs.scroll, scroll_before);
    session.handle_input(search(SearchKey::Cancel));
    assert_eq!(session.overlays.input_mode, InputMode::Normal);

    // Esc clears a lone log cursor once overlays, filter, query, and zoom are inactive.
    assert_eq!(
        session.frame_model(1_000, None, &badge).logs.cursor,
        Some(1)
    );
    session.handle_key(WatchKey::Escape);
    assert_eq!(session.frame_model(1_000, None, &badge).logs.cursor, None);

    // Picker boundary clamping at first and last jobs.
    session.jobs.jobs = vec![
        listed(&record, "12345", "api", ListedJobState::Running),
        listed(&record, "12346", "worker", ListedJobState::Completed),
    ];
    session.handle_key(WatchKey::JobPicker);
    assert_eq!(
        session.frame_model(1_000, None, &badge).jobs.picker_index,
        0
    );
    session.handle_input(WatchInput::Picker(PickerKey::Up));
    assert_eq!(
        session.frame_model(1_000, None, &badge).jobs.picker_index,
        0
    );
    session.handle_input(WatchInput::Picker(PickerKey::Down));
    session.handle_input(WatchInput::Picker(PickerKey::Down));
    assert_eq!(
        session.frame_model(1_000, None, &badge).jobs.picker_index,
        1
    );
    session.handle_input(WatchInput::Picker(PickerKey::Close));
    assert_eq!(session.overlays.input_mode, InputMode::Normal);

    // Accepting a service filter that hides the anchored service updates the
    // explicit selection anchor so clearing the filter stays on the new choice.
    session.handle_key(WatchKey::FocusNext); // back to Services pane
    session.handle_key(WatchKey::SelectNumber(1)); // anchor "api"
    apply_service_filter(&mut session, "work");
    session.handle_key(WatchKey::Escape); // clear filter
    assert_eq!(
        session.frame_model(1_000, None, &badge).selected_index,
        1,
        "clearing filter preserves the submitted filtered selection 'worker'"
    );
}
