//! Telemetry chart visuals, hues, coverage alignment, and help-group tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// Telemetry visuals: chart height, hues, coverage, help groups
// ---------------------------------------------------------------------------

/// Rows of the telemetry panel from its title to its bottom border.
fn telemetry_panel_rows(frame: &str) -> Vec<String> {
    let rows = frame.split('\n').collect::<Vec<_>>();
    let title = rows
        .iter()
        .position(|row| strip_ansi(row).contains(" Telemetry "))
        .expect("telemetry panel");
    let height = rows[title..]
        .iter()
        .position(|row| {
            let row = strip_ansi(row);
            row.starts_with('\u{2570}') || (row.starts_with("+-") && !row.contains("Telemetry"))
        })
        .expect("panel bottom");
    rows[title..=title + height]
        .iter()
        .map(|row| (*row).to_string())
        .collect()
}

#[test]
fn telemetry_charts_grow_with_the_terminal_in_every_glyph_mode() {
    // Borders, the node track, and the ruler, plus four charts.
    for (height, chart_rows) in [(30, 1), (35, 1), (36, 2), (49, 2), (50, 3), (60, 3)] {
        for (color, unicode) in [(true, true), (false, true), (true, false), (false, false)] {
            let mut model = telemetry_model();
            model.style = StyleContext::for_test(color, unicode);
            let frame = render_watch_frame(&model, 160, height);
            assert_frame_fits(&frame, 160, height);
            assert_eq!(
                telemetry_panel_rows(&frame).len(),
                4 + 4 * chart_rows,
                "height {height}:\n{frame}"
            );
            assert_eq!(frame.contains('\x1b'), color);
            if !unicode {
                assert!(frame.is_ascii(), "{frame}");
            }
        }
    }
}

#[test]
fn tall_waveforms_stack_the_block_ramp_across_rows() {
    let mut model = telemetry_model();
    // A steady 60% on a three-row chart: a full row, a partial row, a blank.
    for sample in &mut model.telemetry.history {
        sample.gpu_util_pct = Some(60.0);
        sample.nodes_reporting = 2;
    }
    for (style, full, partial) in [
        (plain_style(), '\u{2588}', '\u{2587}'),
        (StyleContext::plain(), '#', '*'),
    ] {
        model.style = style;
        let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 50));
        let baseline = anchor_line(&lines, "GPU %  ");
        // `panel_cells` trims, so count the drawn cells.
        let drawn = |line: &str, glyph: char| {
            let wave = waveform_of(line);
            assert!(wave.chars().all(|cell| cell == glyph), "{wave}");
            wave.chars().count()
        };
        assert_eq!(drawn(&lines[baseline], full), 81);
        assert_eq!(drawn(&lines[baseline - 1], partial), 81);
        assert_eq!(waveform_of(&lines[baseline - 2]), "");
    }
}

#[test]
fn each_telemetry_series_has_its_own_hue() {
    let mut model = telemetry_model();
    model.style = StyleContext::for_test(true, true);
    for sample in &mut model.telemetry.history {
        sample.vram_pct = Some(50.0);
        sample.power_w = Some(300.0);
    }
    let frame = render_watch_frame(&model, 120, 30);
    let rows = telemetry_panel_rows(&frame);
    for (label, hue) in [
        ("GPU %", "\x1b[32m"),
        ("VRAM", "\x1b[34m"),
        ("POWER", "\x1b[35m"),
        ("CPU %", "\x1b[2m"),
    ] {
        let row = rows
            .iter()
            .find(|row| strip_ansi(row).contains(&format!("{label} ")))
            .expect("series row");
        // The meter and the waveform share the hue.
        assert!(row.contains(&format!("{hue}\u{2584}")), "{label}: {row:?}");
        assert!(
            ["\u{2581}", "\u{2584}", "\u{2585}", "\u{2588}"]
                .iter()
                .any(|bar| row
                    .rsplit_once("\u{00b7}")
                    .is_some_and(|(_, wave)| wave.contains(&format!("{hue}{bar}")))),
            "{label}: {row:?}"
        );
        assert!(!row.contains("\x1b[36m"), "{label}: {row:?}");
    }
}

#[test]
fn observed_coverage_is_dim_and_only_gaps_are_amber() {
    let mut model = telemetry_model();
    model.style = StyleContext::for_test(true, true);
    let nodes_row = |model: &WatchModel| {
        telemetry_panel_rows(&render_watch_frame(model, 120, 30))
            .into_iter()
            .find(|row| strip_ansi(row).contains("NODES "))
            .expect("node track")
    };
    let row = nodes_row(&model);
    assert!(row.contains("\x1b[2m\u{2500}"), "{row:?}");
    assert!(row.contains("\x1b[33m\u{2571}"), "{row:?}");
    assert!(row.contains("\x1b[33m\u{2592}"), "{row:?}");
    assert!(!row.contains("\x1b[32m"), "{row:?}");

    // Full coverage carries no alarm at all.
    for sample in &mut model.telemetry.history {
        sample.gpu_util_pct = Some(50.0);
        sample.nodes_reporting = 2;
    }
    let row = nodes_row(&model);
    assert!(!row.contains("\x1b[33m"), "{row:?}");
}

#[test]
fn telemetry_uptime_has_one_tone_at_every_size() {
    let mut model = telemetry_model();
    model.style = StyleContext::for_test(true, true);
    let warned = |model: &WatchModel, width: usize, height: usize| {
        let frame = render_watch_frame(model, width, height);
        let row = frame
            .split('\n')
            .find(|row| {
                let plain = strip_ansi(row);
                plain.contains("telemetry uptime")
                    && (plain.contains("NODES") || plain.contains("TELEMETRY"))
            })
            .unwrap_or_else(|| panic!("coverage at {width}x{height}:\n{frame}"));
        row.contains("\x1b[33m2/2")
    };
    let sizes = [(80, 24), (120, 40), (200, 60)];
    // 95% measured: calm. The same run with a long outage: a warning.
    for (width, height) in sizes {
        assert!(!warned(&model, width, height), "{width}x{height}");
    }
    for sample in &mut model.telemetry.history[40..70] {
        sample.gpu_util_pct = None;
        sample.cpu_util_pct = None;
    }
    for (width, height) in sizes {
        assert!(warned(&model, width, height), "{width}x{height}");
    }
}

#[test]
fn state_glyphs_are_the_design_tokens() {
    let all_tokens = crate::design_tokens::design_tokens();
    let tokens = &all_tokens.glyphs;
    let telemetry = &all_tokens.telemetry_glyphs;
    let unicode = Glyphs::for_style(&StyleContext::for_test(false, true));
    let ascii = Glyphs::for_style(&StyleContext::for_test(false, false));
    for (glyphs, is_unicode) in [(unicode, true), (ascii, false)] {
        assert_eq!(glyphs.fail, tokens.action_required.select(is_unicode));
        assert_eq!(glyphs.warn, tokens.degraded.select(is_unicode));
        assert_eq!(glyphs.active, tokens.healthy.select(is_unicode));
        assert_eq!(glyphs.live, tokens.healthy.select(is_unicode));
        assert_eq!(glyphs.delayed, tokens.healthy.select_hollow(is_unicode));
        assert_eq!(glyphs.starting, tokens.progressing.select(is_unicode));
        assert_eq!(glyphs.full, telemetry.useful_compute.select(is_unicode));
        assert_eq!(glyphs.shade, telemetry.declared_idle.select(is_unicode));
        assert_eq!(glyphs.hatch, telemetry.not_observed.select(is_unicode));
        assert_eq!(glyphs.ge, telemetry.lower_bound_prefix.select(is_unicode));
    }
    assert_eq!(unicode.ok, tokens.completed.unicode);
    assert_eq!(
        ascii.ok,
        tokens.completed.tui_2col.as_deref().expect("tui_2col")
    );
    assert_eq!(unicode.none, all_tokens.typography.null_placeholder);
    assert_eq!(ascii.none, "--");
    assert_eq!(unicode.nav_vertical, "\u{2191}\u{2193}");
    assert_eq!(ascii.nav_vertical, "j/k");
    assert_eq!(unicode.replay_step, "\u{2190}/\u{2192}");
    assert_eq!(ascii.replay_step, "[/]");
    assert!(ascii.nav_vertical.is_ascii());
    assert!(ascii.replay_step.is_ascii());

    // The status row and the jobs strip mark a failed job alike.
    for unicode in [true, false] {
        let mut model = sample_watch_model();
        model.style = StyleContext::for_test(false, unicode);
        model.snapshot.scheduler = SchedulerStatus {
            state: "FAILED".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: None,
        };
        let job = |id: &str| ListedJob {
            record: SubmissionRecord {
                job_id: id.into(),
                ..model.snapshot.record.clone()
            },
            name: "train".into(),
            state: ListedJobState::Failed,
            state_at_unix: None,
        };
        model.jobs.jobs = vec![job("12345"), job("12300")];
        model.jobs.total = 2;
        let fail = if unicode { "\u{2717}" } else { "x" };
        for (width, height) in [(80, 24), (120, 40), (200, 60)] {
            let lines = canonical_frame_lines(&render_watch_frame(&model, width, height));
            assert!(
                lines
                    .iter()
                    .any(|line| line.starts_with(&format!("{fail} FAILED"))),
                "{width}x{height}: {lines:#?}"
            );
            if height == 24 {
                // The advice for the failure takes the strip's room.
                assert!(lines[4].starts_with("Fix "), "{lines:#?}");
                continue;
            }
            let strip = &lines[anchor_line(&lines, "JOBS  ")];
            assert!(strip.contains(&format!("[{fail} 12345")), "{strip}");
            assert!(strip.contains(&format!("{fail} 12300")), "{strip}");
        }
    }
}

#[test]
fn the_phase_strip_sits_directly_above_the_charts() {
    let mut model = telemetry_model();
    model.snapshot.phase_strip = Some(train_phase_strip());
    let job = |id: &str| ListedJob {
        record: SubmissionRecord {
            job_id: id.into(),
            ..model.snapshot.record.clone()
        },
        name: "train".into(),
        state: ListedJobState::Running,
        state_at_unix: None,
    };
    model.jobs.jobs = vec![job("12345"), job("12300")];
    model.jobs.total = 2;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 40));
    let phase = anchor_line(&lines, "PHASE ");
    assert_eq!(phase + 1, anchor_line(&lines, " Telemetry "), "{lines:#?}");
    // `PHASE` lines up with the chart labels below it.
    let column = |line: &str, label: &str| line.find(label).expect("label");
    assert_eq!(
        column(&lines[phase], "PHASE"),
        column(&lines[anchor_line(&lines, "GPU %  ")], "GPU %"),
    );
}

#[test]
fn help_groups_the_keybindings_under_titles() {
    let mut model = sample_watch_model();
    model.overlays.help_open = true;
    const TITLES: [&str; 5] = ["NAV", "LOGS", "TELEMETRY", "ACTIONS", "COPY"];
    let heading = |title: &str| format!("{title} \u{2500}\u{2500}");

    // Wide: NAV and LOGS head two columns.
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 40));
    let top = anchor_line(&lines, &heading("NAV"));
    assert!(lines[top].contains(&heading("LOGS")), "{}", lines[top]);
    for title in TITLES {
        anchor_line(&lines, &heading(title));
    }
    // Keys that differ only in case are told apart by their group.
    let row = |needle: &str| anchor_line(&lines, needle);
    assert!(row("f           find in logs") < row(&heading("TELEMETRY")));
    assert!(row("P           cycle telemetry panel") > row(&heading("TELEMETRY")));
    assert!(row("D F         service DAG / files") > row(&heading("ACTIONS")));
    assert!(row("y           copy a command or line") > row(&heading("COPY")));

    // Narrow and tall: one column, the groups in reading order.
    let lines = canonical_frame_lines(&render_watch_frame(&model, 80, 50));
    let rows = TITLES.map(|title| anchor_line(&lines, &heading(title)));
    assert!(rows.is_sorted(), "{rows:?}");

    // The jobs keys still leave every binding on one 80x24 screen.
    let job = |id: &str| ListedJob {
        record: SubmissionRecord {
            job_id: id.into(),
            ..model.snapshot.record.clone()
        },
        name: "train".into(),
        state: ListedJobState::Running,
        state_at_unix: None,
    };
    model.jobs.jobs = vec![job("12345"), job("12300")];
    let frame = render_watch_frame(&model, 80, 24);
    assert_frame_fits(&frame, 80, 24);
    assert!(!frame.contains("more below"), "{frame}");
    model.style = StyleContext::plain();
    assert!(render_watch_frame(&model, 80, 24).is_ascii());
}

#[test]
fn merged_logs_color_services_by_name_order() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let style = StyleContext::for_test(true, true);
    // Dependency order lists the server first; `logs` lists names in order.
    let services = ["server", "client"].map(|name| {
        let mut row = service_fixture(name, "running");
        row.path = tmpdir.path().join(format!("{name}.log"));
        fs::write(&row.path, "line\n").expect("log");
        row
    });
    let logs = AllLogs::build(&services, 10, &style);
    let text = logs.ring.lines().join("\n");
    assert!(
        text.contains(&style.service_log_prefix_indexed("client", 0)),
        "{text:?}"
    );
    assert!(
        text.contains(&style.service_log_prefix_indexed("server", 1)),
        "{text:?}"
    );
}

#[test]
fn finished_run_populates_per_node_gpu_nodes_on_each_tick_for_multi_node_replay() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = finished_job_with_telemetry(tmpdir.path());
    let run = load_finished_run(&record, None).expect("finished run");
    let full_two_node_ticks = run
        .ticks
        .iter()
        .filter(|tick| tick.gpu_nodes.len() == 2)
        .count();
    let partial_one_node_ticks = run
        .ticks
        .iter()
        .filter(|tick| tick.gpu_nodes.len() == 1)
        .count();
    assert!(
        full_two_node_ticks > 0,
        "multi-node finished run must populate per-node gpu_nodes on fully observed ticks"
    );
    assert!(
        partial_one_node_ticks > 0,
        "multi-node finished run must reflect single-node coverage on partial ticks"
    );
}

/// Fake `squeue` and `scancel` around one state file: `scancel` records its
/// arguments and, like Slurm, cancels only a job its `--state` filter matches.
#[cfg(unix)]
struct FakeQueue {
    root: tempfile::TempDir,
}

#[cfg(unix)]
impl FakeQueue {
    fn new(state: &str) -> Self {
        let queue = Self {
            root: tempfile::tempdir().expect("tmpdir"),
        };
        fs::write(queue.path("state"), state).expect("state");
        queue.script("squeue", "echo \"$(cat \"$dir/state\")|Priority|N/A\"");
        queue.script(
            "scancel",
            "echo \"$*\" >> \"$dir/scancel.log\"\n\
             if [[ \"$(cat \"$dir/state\")\" == PENDING ]]; then printf CANCELLED > \"$dir/state\"; fi",
        );
        queue
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn script(&self, name: &str, body: &str) {
        use std::os::unix::fs::PermissionsExt;
        let path = self.path(name);
        let text = format!(
            "#!/bin/bash\nset -euo pipefail\ndir='{}'\n{body}\n",
            self.root.path().display()
        );
        fs::write(&path, text).expect("script");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("mode");
    }

    fn scancel_calls(&self) -> String {
        fs::read_to_string(self.path("scancel.log")).unwrap_or_default()
    }

    /// A watched Slurm job that was queued when the screen last heard of it.
    fn harness(&self) -> WatchHarness {
        let mut snapshot = local_snapshot(self.root.path());
        snapshot.record.backend = SubmissionBackend::Slurm;
        snapshot.scheduler = status("PENDING", SchedulerSource::Squeue);
        let mut harness = WatchHarness::new(snapshot);
        harness.options.squeue_bin = self.path("squeue").display().to_string();
        harness.prefs.scancel_bin = self.path("scancel").display().to_string();
        harness
    }
}

#[cfg(unix)]
#[test]
fn stopping_a_queued_job_withdraws_it_and_never_reports_a_graceful_stop() {
    let queue = FakeQueue::new("PENDING");
    let harness = queue.harness();
    let record = harness.snapshot.record.clone();
    let run = harness.run([
        normal(WatchKey::GracefulCancel),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    let frames = run.frames.join("\n");
    assert!(frames.contains("Withdraw queued job"), "{frames}");
    assert!(!frames.contains("graceful stop"), "{frames}");
    assert_eq!(queue.scancel_calls(), "--state=PENDING 12345\n");
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("job 12345 withdrawn from the queue")
    );
    // No control request is left for a supervisor that does not exist.
    assert!(control_requests(&record).is_empty());
}

#[cfg(unix)]
#[test]
fn withdrawing_a_job_that_just_started_leaves_it_running_and_says_so() {
    // The screen still says PENDING while Slurm has started the job.
    let queue = FakeQueue::new("RUNNING");
    let run = queue.harness().run([
        normal(WatchKey::GracefulCancel),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    assert_eq!(queue.scancel_calls(), "--state=PENDING 12345\n");
    assert_eq!(
        fs::read_to_string(queue.path("state")).expect("state"),
        "RUNNING"
    );
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("job 12345 had already started (RUNNING); nothing was withdrawn")
    );
}

#[test]
fn a_job_that_leaves_the_queue_during_the_prompt_is_not_withdrawn() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.record.backend = SubmissionBackend::Slurm;
    snapshot.scheduler = status("PENDING", SchedulerSource::Squeue);
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    session.handle_key(WatchKey::GracefulCancel);
    assert_eq!(
        session.overlays.input_mode,
        InputMode::Confirm(ConfirmAction::WithdrawQueued)
    );
    session.after_render(None, true, None);
    session.snapshot.scheduler = status("RUNNING", SchedulerSource::Squeue);
    let effect = session.handle_confirm_key(ConfirmAction::WithdrawQueued, ConfirmKey::Yes);
    assert_eq!(effect, InputEffect::None);
    let notice = session.notices.notice.clone().unwrap_or_default();
    assert!(notice.contains("the job has started"), "{notice}");
    assert!(notice.contains("no request sent"), "{notice}");
}

#[test]
fn a_job_without_a_supervisor_offers_no_restart_and_no_graceful_stop() {
    for (state, offers_withdraw, notice) in [
        ("PENDING", true, "restart: the job is not running yet"),
        ("REQUEUE_HOLD", true, "restart: the job is not running yet"),
        ("CONFIGURING", false, "restart: the job is not running yet"),
        (
            "WAITING_FOR_SCHEDULER",
            false,
            "restart: the job is not running yet",
        ),
        (
            "WAITING_FOR_ACCOUNTING",
            false,
            "restart: the job is not running yet",
        ),
        ("COMPLETING", false, "restart: the job is not running yet"),
        ("STAGE_OUT", false, "restart: the job is not running yet"),
        ("SUSPENDED", false, "restart: the job is not running yet"),
        ("STOPPED", false, "restart: the job is not running yet"),
        ("UNKNOWN", false, "restart: the job is not running yet"),
    ] {
        let mut model = sample_watch_model();
        model.snapshot.scheduler = status(state, SchedulerSource::Squeue);
        let footer = render_watch_frame(&model, 120, 30)
            .lines()
            .last()
            .unwrap_or_default()
            .to_string();
        assert!(!footer.contains("r restart"), "{state}: {footer}");
        assert!(!footer.contains("c stop"), "{state}: {footer}");
        assert_eq!(
            footer.contains("c withdraw"),
            offers_withdraw,
            "{state}: {footer}"
        );

        let record = model.snapshot.record.clone();
        let mut session = session_for(&record, model.snapshot.clone());
        session.handle_key(WatchKey::Restart);
        assert_eq!(session.overlays.input_mode, InputMode::Normal);
        assert_eq!(session.notices.notice.as_deref(), Some(notice));
        session.handle_key(WatchKey::GracefulCancel);
        assert_ne!(
            session.overlays.input_mode,
            InputMode::Confirm(ConfirmAction::GracefulCancel)
        );
        assert!(control_requests(&record).is_empty());
    }
}

/// How much a person has to read before the panes on a small terminal.
#[test]
fn the_small_screen_stays_within_its_text_limits() {
    let running = sample_watch_model();
    let mut failed = sample_watch_model();
    failed.snapshot.scheduler = SchedulerStatus {
        state: "OUT_OF_MEMORY".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: None,
    };
    failed.snapshot.services[0].status = Some("failed".into());
    failed.snapshot.services[0].last_exit_code = Some(137);
    let mut busy = telemetry_model();
    busy.snapshot.phase_strip = Some(train_phase_strip());
    let job = |id: &str| ListedJob {
        record: SubmissionRecord {
            job_id: id.into(),
            ..busy.snapshot.record.clone()
        },
        name: "train".into(),
        state: ListedJobState::Running,
        state_at_unix: None,
    };
    busy.jobs.jobs = vec![job("12345"), job("12300")];
    busy.jobs.total = 2;
    for (name, model, header_rows) in [
        ("running", &running, 4),
        ("failed", &failed, 5),
        ("busy", &busy, 4),
    ] {
        let lines = canonical_frame_lines(&render_watch_frame(model, 80, 24));
        let panes = anchor_line(&lines, "[Services]");
        assert!(panes <= header_rows, "{name}: {lines:#?}");
        let hints = lines[23].split("  ").filter(|hint| !hint.trim().is_empty());
        assert!(hints.count() <= 8, "{name}: {}", lines[23]);
    }

    let mut model = running.clone();
    model.overlays.help_open = true;
    let help = render_watch_frame(&model, 80, 24);
    assert!(!help.contains("more below"), "{help}");

    for action in [
        ConfirmAction::RestartService,
        ConfirmAction::GracefulCancel,
        ConfirmAction::WithdrawQueued,
    ] {
        let mut model = running.clone();
        model.overlays.input_mode = InputMode::Confirm(action);
        model.overlays.pending_confirm_service = Some("api".into());
        let lines = canonical_frame_lines(&render_watch_frame(&model, 80, 24));
        let top = anchor_line(&lines, " Confirm ");
        let text = (1..lines.len() - top)
            .map(|offset| boxed_line(&lines, top, offset))
            .take_while(|line| !line.starts_with('\u{2500}'))
            .filter(|line| !line.is_empty())
            .count();
        assert!((2..=4).contains(&text), "{action:?}: {text} lines");
    }
}

#[test]
fn centered_overlays_emit_no_ansi_under_plain_style_and_dim_both_margins_in_color() {
    for (title, setup) in [
        (
            " Keybindings ",
            (|m: &mut WatchModel| m.overlays.help_open = true) as fn(&mut WatchModel),
        ),
        (" Copy to clipboard ", |m: &mut WatchModel| {
            m.overlays.input_mode = InputMode::CopyMenu
        }),
        (" Confirm ", |m: &mut WatchModel| {
            m.overlays.input_mode = InputMode::Confirm(ConfirmAction::GracefulCancel);
        }),
    ] {
        let mut plain = sample_watch_model();
        plain.style = plain_style();
        setup(&mut plain);
        let plain_frame = render_watch_frame(&plain, 120, 30);
        assert!(
            !plain_frame.contains('\x1b'),
            "NO_COLOR overlay {title} leaked ANSI escape:\n{plain_frame:?}"
        );

        let mut colored = sample_watch_model();
        colored.style = StyleContext::for_test(true, true);
        setup(&mut colored);
        let color_frame = render_watch_frame(&colored, 120, 30);
        // The modal's top border row should dim its left margin when left >= 6.
        let border_row = color_frame
            .lines()
            .find(|line| line.contains(title))
            .unwrap_or_else(|| panic!("missing framed overlay title {title}:\n{color_frame}"));
        let left_margin = border_row
            .split('\u{250c}')
            .next()
            .expect("left margin before border");
        assert!(
            left_margin.starts_with("\u{1b}[2m"),
            "expected dimmed left margin beside {title} modal: {left_margin:?}"
        );
    }
}

#[test]
fn copy_menu_compacts_on_short_terminals_and_labels_archive_export_as_verify() {
    let mut short = sample_watch_model();
    short.overlays.input_mode = InputMode::CopyMenu;
    let frame = render_watch_frame(&short, 80, 14);
    assert!(frame.contains("x export"), "{frame}");
    assert!(frame.contains("y "), "{frame}");

    let mut archive = sample_watch_model();
    archive.archive_mode = true;
    archive.hint_context.archive_root = Some("/tmp/archive".into());
    archive.overlays.input_mode = InputMode::CopyMenu;
    let frame = render_watch_frame(&archive, 100, 24);
    assert!(frame.contains("x verify"), "{frame}");
    assert!(frame.contains("--verify"), "{frame}");
    let (_, label) = crate::watch_ui::actions::copy_menu_command(
        CopyKey::Export,
        &archive.snapshot.record,
        None,
        &archive.hint_context,
        true,
    )
    .expect("archive verify copy command");
    assert_eq!(label, "verify command");
}

#[test]
fn queued_help_and_narrow_queued_log_pane_stay_clean_and_truthful() {
    let mut queued = sample_watch_model();
    queued.snapshot.scheduler = status("PENDING", SchedulerSource::Squeue);
    queued.telemetry.requested_resources = vec![
        "2 nodes".into(),
        "4 tasks per node".into(),
        "8 CPUs per task".into(),
        "1 GPU per task".into(),
    ];
    queued.overlays.help_open = true;
    let help = render_watch_frame(&queued, 100, 24);
    assert!(help.contains("detach (stays queued)"), "{help}");
    assert!(!help.contains("detach (job runs on)"), "{help}");

    queued.overlays.help_open = false;
    // At narrow width 21 (content_width 17 < 18), lynx must be hidden and prose must wrap cleanly.
    let narrow = render_watch_frame(&queued, 21, 28);
    assert!(!narrow.contains("z Z"), "{narrow}");
    assert!(narrow.contains("queue."), "{narrow}");
    // At width 40 (content_width 36), prose wraps cleanly without chopping "place in the queue."
    let mid = render_watch_frame(&queued, 40, 24);
    assert!(mid.contains("place in"), "{mid}");
    assert!(mid.contains("queue."), "{mid}");
}

#[test]
fn newly_ready_highlight_prunes_failed_services_and_preserves_staggered_ready() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.services.truncate(1);
    snapshot.services[0].service_name = "db".into();
    snapshot.services[0].healthy = Some(false);
    let mut api = snapshot.services[0].clone();
    api.service_name = "api".into();
    api.healthy = Some(false);
    snapshot.services.push(api);
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot.clone());

    let t0 = Instant::now();
    // t0: db becomes ready.
    let mut snap1 = snapshot.clone();
    snap1.services[0].healthy = Some(true);
    session.apply_worker(
        crate::watch_ui::worker::DrainedWorker {
            snapshot: Some(Ok(Box::new(snap1.clone()))),
            ..crate::watch_ui::worker::DrainedWorker::default()
        },
        t0,
    );
    assert_eq!(session.notices.newly_ready, vec!["db".to_string()]);

    // t0 + 500ms: api becomes ready while db is still ready -> both stay highlighted.
    let mut snap2 = snap1.clone();
    snap2.services[1].healthy = Some(true);
    session.apply_worker(
        crate::watch_ui::worker::DrainedWorker {
            snapshot: Some(Ok(Box::new(snap2.clone()))),
            ..crate::watch_ui::worker::DrainedWorker::default()
        },
        t0 + Duration::from_millis(500),
    );
    assert_eq!(
        session.notices.newly_ready,
        vec!["db".to_string(), "api".to_string()]
    );

    // t0 + 700ms: db fails -> db is immediately pruned from newly_ready, api stays.
    let mut snap3 = snap2;
    snap3.services[0].status = Some("failed".into());
    snap3.services[0].last_exit_code = Some(1);
    session.apply_worker(
        crate::watch_ui::worker::DrainedWorker {
            snapshot: Some(Ok(Box::new(snap3))),
            ..crate::watch_ui::worker::DrainedWorker::default()
        },
        t0 + Duration::from_millis(700),
    );
    assert_eq!(session.notices.newly_ready, vec!["api".to_string()]);
}

#[test]
fn widened_finished_chart_aligns_nodes_track_with_waveform_gaps() {
    let mut model = telemetry_model();
    model.style = plain_style();
    model.snapshot.scheduler = SchedulerStatus {
        state: "COMPLETED".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: false,
        detail: None,
    };
    let make_tick = |ts: u64, util: f64| TelemetryTickSample {
        at: Some(ts),
        gpu_util_pct: Some(util),
        vram_pct: Some(25.0),
        power_w: Some(150.0),
        cpu_util_pct: Some(20.0),
        nodes_reporting: 1,
        nodes_expected: 1,
        ..TelemetryTickSample::default()
    };
    let ticks = vec![make_tick(1_000, 80.0), make_tick(1_020, 80.0)];
    model.telemetry.finished = Some(FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(60.0),
            largest_gap_s: 15.0,
            unobserved_seconds: Some(10.0),
            interval_seconds: 5,
            sample_count: 2,
            observed_nodes: 1,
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
        // Exercise the live-nodes-track fallback on a finished run with a 15s gap.
        coverage_windows: Vec::new(),
        wall_seconds: Some(25),
        t0_unix: 1_000,
        t_end_unix: 1_025,
        ticks,
    });
    let g = Glyphs::for_style(&model.style);
    let fm = WatchFrameModel::from(&model);
    let panel = crate::watch_ui::charts::render_telemetry_panel(&fm, &g, 100, false, 1);
    let gpu_row = panel
        .rows
        .iter()
        .find(|row| row.contains("GPU %"))
        .expect("GPU row");
    let nodes_row = panel
        .rows
        .iter()
        .find(|row| row.contains("NODES"))
        .expect("NODES row");
    let hatch = g.hatch.chars().next().expect("hatch glyph");
    let gpu_gap_cols: Vec<usize> = gpu_row
        .chars()
        .enumerate()
        .filter_map(|(i, ch)| (ch == hatch).then_some(i))
        .collect();
    let nodes_gap_cols: Vec<usize> = nodes_row
        .chars()
        .enumerate()
        .filter_map(|(i, ch)| (ch == hatch).then_some(i))
        .collect();
    assert!(
        !gpu_gap_cols.is_empty(),
        "expected gap in GPU row:\n{gpu_row}"
    );
    assert_eq!(
        gpu_gap_cols, nodes_gap_cols,
        "widened NODES track must align gap cells with GPU waveform:\n{gpu_row}\n{nodes_row}"
    );
}

#[test]
fn failed_finished_run_retains_uptime_in_telemetry_nodes_text() {
    let mut model = telemetry_model();
    model.snapshot.scheduler = SchedulerStatus {
        state: "FAILED".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: None,
    };
    model.telemetry.finished = Some(FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(72.0),
            largest_gap_s: 28.0,
            unobserved_seconds: Some(28.0),
            interval_seconds: 5,
            sample_count: 14,
            observed_nodes: 1,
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
        wall_seconds: Some(100),
        t0_unix: 1_000,
        t_end_unix: 1_100,
        ticks: Vec::new(),
    });
    let g = Glyphs::for_style(&model.style);
    let fm = WatchFrameModel::from(&model);
    let text = telemetry_nodes_text(&fm, &g);
    assert!(text.contains("telemetry uptime 72%"), "{text}");
}

#[test]
fn requested_resources_formats_tasks_per_node_and_gpus_per_task() {
    let mut record = sample_watch_model().snapshot.record;
    record.config_snapshot_yaml = Some(
        r#"
version: "2"
slurm:
  nodes: 2
  ntasks_per_node: 4
  cpus_per_task: 8
  gpus_per_task: 1
  mem: 64G
services:
  app:
    image: alpine:3.20
    command: ["true"]
"#
        .to_string(),
    );
    let items = crate::watch_ui::telemetry::requested_resources(&record);
    assert!(items.contains(&"2 nodes".to_string()), "{items:?}");
    assert!(items.contains(&"4 tasks per node".to_string()), "{items:?}");
    assert!(items.contains(&"8 CPUs per task".to_string()), "{items:?}");
    assert!(items.contains(&"1 GPU per task".to_string()), "{items:?}");
}

#[test]
fn withdraw_already_ended_and_overlay_only_phase_strip_render_cleanly() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    session.report_withdrawal(Ok(crate::job::lifecycle::WithdrawOutcome::AlreadyEnded {
        state: "DEADLINE".into(),
    }));
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("job 12345 had already ended (DEADLINE); nothing was withdrawn")
    );

    let mut model = sample_watch_model();
    model.snapshot.phase_strip = Some(crate::job::LivePhaseStrip {
        main_phases: Vec::new(),
        active_overlays: vec![crate::job::LivePhaseOverlayItem {
            track: "io".into(),
            name: "checkpoint".into(),
            elapsed_seconds: 12,
            overrun: false,
        }],
    });
    let g = Glyphs::for_style(&plain_style());
    let fm = WatchFrameModel::from(&model);
    let strip = crate::watch_ui::header::render_phase_strip(&fm, &g, 100).expect("overlay strip");
    assert!(strip.contains("PHASE [io:checkpoint 12s]"), "{strip:?}");
    assert!(!strip.contains("PHASE  "), "{strip:?}");
    let status_row = crate::watch_ui::header::header_status_row(&fm, &g, 100);
    assert!(!status_row.contains("queue"), "{status_row:?}");
}

#[test]
fn selected_detail_lines_omits_orphan_divider_and_dash_node() {
    let mut model = sample_watch_model();
    model.snapshot.services[0].nodelist = None;
    model.snapshot.services[0].nodes = Some(1);
    model.snapshot.services[0].ntasks = Some(1);
    model.snapshot.services[0].failure_policy_mode = None;
    model.snapshot.services[0].launcher_pid = None;
    let frame = render_watch_frame(&model, 120, 30);
    assert!(!frame.contains("node   -"), "{frame}");
}

#[cfg(unix)]
#[test]
fn ctrl_c_interrupts_slow_queued_job_withdrawal() {
    let queue = FakeQueue::new("PENDING");
    queue.script("scancel", "sleep 10");
    let started = Instant::now();
    let run = queue.harness().run([
        normal(WatchKey::GracefulCancel),
        WatchInput::Confirm(ConfirmKey::Yes),
        normal(WatchKey::Interrupt),
    ]);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "Ctrl-C should interrupt withdrawal promptly, took {:?}",
        started.elapsed()
    );
    assert!(matches!(run.result.outcome, WatchOutcome::Interrupted(_)));
}

#[test]
fn session_key_handling_overlays_search_navigation_confirm_and_worker_updates() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.services[0].healthy = Some(false);
    write_log(
        &snapshot,
        "api",
        "info startup ok\nWARN slow cache\nERROR connection refused\ninfo recovered\nERROR timeout on shard 2\n",
    );
    write_log(&snapshot, "worker", "worker boot\nERROR worker crash\n");
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot.clone());
    session.note_terminal_size(120, 30);

    // 1. CycleBandMode, CycleTelemetryWindow, CycleSort, ToggleWrap, ToggleMouse, Moved.
    assert_eq!(
        session.handle_key(WatchKey::CycleBandMode),
        InputEffect::None
    );
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("telemetry band: on")
    );
    session.handle_key(WatchKey::CycleBandMode);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("telemetry band: off")
    );
    session.handle_key(WatchKey::CycleBandMode);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("telemetry band: auto")
    );

    session.handle_key(WatchKey::CycleTelemetryWindow);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .unwrap_or("")
            .starts_with("telemetry window:")
    );
    let before_sort = session.sort_mode;
    session.handle_key(WatchKey::CycleSort);
    assert_ne!(session.sort_mode, before_sort);
    let before_wrap = session.logs.wrap;
    session.handle_key(WatchKey::ToggleWrap);
    assert_ne!(session.logs.wrap, before_wrap);
    let effect = session.handle_key(WatchKey::ToggleMouse);
    assert_eq!(effect, InputEffect::SetMouse(session.mouse_enabled));
    session.handle_key(WatchKey::Moved("moved hint"));
    assert_eq!(session.notices.notice.as_deref(), Some("moved hint"));

    // 2. Overlays & scroll_overlay + escape precedence.
    session.handle_key(WatchKey::ShowDetail);
    session.handle_key(WatchKey::ToggleDag);
    session.handle_key(WatchKey::ToggleEvidence);
    session.handle_key(WatchKey::ToggleFiles);
    session.handle_key(WatchKey::Help);
    for key in [
        WatchKey::Down,
        WatchKey::ScrollDown,
        WatchKey::PageDown,
        WatchKey::Up,
        WatchKey::ScrollUp,
        WatchKey::PageUp,
        WatchKey::Last,
        WatchKey::First,
        WatchKey::Home,
        WatchKey::End,
        WatchKey::SelectNumber(1),
    ] {
        assert_eq!(session.handle_key(key), InputEffect::None);
    }
    // Esc closes help, then files, then filter/query, then zoom.
    session.handle_key(WatchKey::Escape);
    session.handle_key(WatchKey::Escape);
    session.handle_key(WatchKey::ToggleDag);
    session.handle_key(WatchKey::Escape);
    session.handle_key(WatchKey::ShowDetail);
    session.handle_key(WatchKey::Escape);
    session.handle_key(WatchKey::Zoom);
    session.handle_key(WatchKey::Escape);

    // 3. Log navigation, mouse scroll, and search (service filter + log search + cancel/submit).
    session.logs.viewport = LogViewport {
        first_line: 0,
        end_line: 5,
        first_row: 0,
        total_rows: 20,
        visible_rows: 5,
        scroll: 0,
        text_width: 40,
    };
    session.handle_key(WatchKey::FocusNext);
    for key in [
        WatchKey::PageUp,
        WatchKey::PageDown,
        WatchKey::ScrollUp,
        WatchKey::ScrollDown,
        WatchKey::Up,
        WatchKey::Down,
        WatchKey::First,
        WatchKey::Home,
        WatchKey::Last,
        WatchKey::End,
    ] {
        session.handle_key(key);
    }
    // Match nav without query sets notice; error nav finds & wraps.
    session.handle_key(WatchKey::MatchOlder);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("no active search; press f to find in logs")
    );
    session.handle_key(WatchKey::ErrorOlder);
    session.handle_key(WatchKey::ErrorOlder);
    session.handle_key(WatchKey::ErrorOlder);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("wrapped")),
        "{:?}",
        session.notices.notice
    );
    session.handle_key(WatchKey::ErrorNewer);
    session.handle_key(WatchKey::ErrorNewer);

    // Log search incremental typing, backspace, clear, cancel, submit.
    session.handle_key(WatchKey::LogSearch);
    assert_eq!(session.overlays.input_mode, InputMode::LogSearch);
    session.handle_input(WatchInput::Search(SearchKey::Char('z')));
    session.handle_input(WatchInput::Search(SearchKey::Backspace));
    session.handle_input(WatchInput::Search(SearchKey::Char('E')));
    session.handle_input(WatchInput::Search(SearchKey::Clear));
    session.handle_input(WatchInput::Search(SearchKey::Char('W')));
    session.handle_input(WatchInput::Search(SearchKey::Cancel));
    assert_eq!(session.overlays.input_mode, InputMode::Normal);

    session.handle_key(WatchKey::LogSearch);
    for ch in "ERROR".chars() {
        session.handle_input(WatchInput::Search(SearchKey::Char(ch)));
    }
    session.handle_input(WatchInput::Search(SearchKey::Submit));
    session.handle_key(WatchKey::MatchOlder);
    session.handle_key(WatchKey::MatchNewer);
    session.handle_key(WatchKey::Escape); // clears log_query

    // Service filter search submit & cancel + SelectNumber.
    session.handle_key(WatchKey::FocusNext); // back to Services
    session.handle_key(WatchKey::Search);
    assert_eq!(session.overlays.input_mode, InputMode::Search);
    session.handle_input(WatchInput::Search(SearchKey::Char('w')));
    session.handle_input(WatchInput::Search(SearchKey::Submit));
    session.handle_key(WatchKey::Escape); // clears filter
    session.handle_key(WatchKey::Search);
    session.handle_input(WatchInput::Search(SearchKey::Char('a')));
    session.handle_input(WatchInput::Search(SearchKey::Cancel));
    session.handle_key(WatchKey::SelectNumber(2));

    // 4. OpenPager (file present / missing), CopyDebug (non-failed vs failed), ToggleAllLogs + apply_snapshot rebuild.
    assert!(matches!(
        session.handle_key(WatchKey::OpenPager),
        InputEffect::OpenPager(_)
    ));
    session.handle_key(WatchKey::CopyDebug);
    assert_eq!(session.notices.notice.as_deref(), Some(COPY_MOVED));
    session.handle_key(WatchKey::ToggleAllLogs);
    assert_eq!(session.handle_key(WatchKey::PrevJob), InputEffect::None);
    assert_eq!(session.handle_key(WatchKey::JobPicker), InputEffect::None);

    // apply_worker: service-set change rebuilds all_logs, newly_ready tracks + expires, status_error sets/clears.
    let mut next_snap = snapshot.clone();
    next_snap.services[0].healthy = Some(true);
    let mut extra_row = next_snap.services[0].clone();
    extra_row.service_name = "metrics".into();
    extra_row.path = tmpdir.path().join("metrics.log");
    next_snap.services.push(extra_row);
    let now = Instant::now();
    let changed = session.apply_worker(
        DrainedWorker {
            snapshot: Some(Ok(Box::new(next_snap))),
            telemetry: Some(Some(Box::new(WatchTelemetry {
                interval_seconds: Some(5),
                ..WatchTelemetry::default()
            }))),
            probes: vec![ProbeEvent::Started],
            ..DrainedWorker::default()
        },
        now,
    );
    assert!(changed);
    assert!(session.notices.newly_ready.contains(&"api".to_string()));
    assert!(session.expire_transients(now + Duration::from_secs(60)));
    assert!(session.notices.newly_ready.is_empty());

    // Error from worker sets status_error -> arming_blocker prevents restart/cancel.
    assert!(session.apply_worker(
        DrainedWorker {
            snapshot: Some(Err("state unreadable".into())),
            ..DrainedWorker::default()
        },
        now + Duration::from_secs(1),
    ));
    session.handle_key(WatchKey::Restart);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("restart unavailable"))
    );
    session.handle_key(WatchKey::GracefulCancel);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("stop unavailable"))
    );

    // Clear status_error and test confirm_blocker + handle_confirm_key branches.
    session.notices.status_error = None;
    session.note_terminal_size(10, 5); // too narrow -> arming_blocker
    session.handle_key(WatchKey::Restart);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("enlarge the terminal"))
    );
    session.note_terminal_size(120, 30);

    // Arm restart & cancel with Cancel key, then arm & confirm with !confirm_visible, then valid confirm.
    session.handle_key(WatchKey::Restart);
    assert_eq!(
        session.overlays.input_mode,
        InputMode::Confirm(ConfirmAction::RestartService)
    );
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Cancel);
    assert_eq!(session.overlays.input_mode, InputMode::Normal);

    session.handle_key(WatchKey::Restart);
    // confirm_visible is false before after_render(..., true, ...)
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("not fully on screen"))
    );

    // Make confirm_visible = true via after_render, then confirm with missing service & with valid service.
    session.handle_key(WatchKey::Restart);
    session.after_render(Some(session.logs.viewport), true, None);
    session.overlays.pending_confirm_service = Some("vanished-service".into());
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("no longer part of the job"))
    );

    session.handle_key(WatchKey::Restart);
    session.after_render(Some(session.logs.viewport), true, None);
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("restart requested"))
    );

    // GracefulCancel confirmation writes graceful stop request.
    session.handle_key(WatchKey::GracefulCancel);
    assert_eq!(
        session.overlays.input_mode,
        InputMode::Confirm(ConfirmAction::GracefulCancel)
    );
    session.after_render(Some(session.logs.viewport), true, None);
    session.handle_confirm_key(ConfirmAction::GracefulCancel, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("graceful stop requested"))
    );

    // Terminal / readonly / archive guards on request_restart & request_graceful_cancel.
    session.snapshot.scheduler.terminal = true;
    session.handle_key(WatchKey::Restart);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart: job already terminal")
    );
    session.handle_key(WatchKey::GracefulCancel);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("graceful stop: job already terminal")
    );
}
