//! Responsive frame layout, help, and detail rendering tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// Frames
// ---------------------------------------------------------------------------

#[test]
fn wide_frame_uses_the_split_mission_control_layout() {
    let frame = render_watch_frame(&sample_watch_model(), 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    assert!(
        lines[0].starts_with("hpc-compose | tmp/compose.yaml | job 12345 | [RUNNING]"),
        "{}",
        lines[0]
    );
    assert!(
        lines[0].ends_with(" \u{25cf} LIVE \u{00b7} updated 2s ago"),
        "{}",
        lines[0]
    );
    assert_eq!(lines[1], "WALL 00:10:00");
    // The status row ends with the stage the job is in.
    assert!(
        lines[2].starts_with("\u{2713} 1 ready · 1 running  "),
        "{}",
        lines[2]
    );
    assert!(
        lines[2].ends_with("\u{25b8} \u{25cf} run \u{25b8} · stop"),
        "{}",
        lines[2]
    );
    // Framed panels start right below the header: no hairline in between.
    assert!(
        lines[3].starts_with("\u{256d}\u{2500} [Services] (2) \u{2500}"),
        "{}",
        lines[3]
    );
    assert!(
        lines[3].contains("\u{256e} \u{256d}\u{2500} Logs · api  FOLLOW \u{2500}"),
        "{}",
        lines[3]
    );
    assert_eq!(
        panel_cells(&lines[4]),
        [
            "   STATE  SERVICE READY   NODE    UP    RST   EXT",
            "no log lines yet"
        ]
    );
    assert_eq!(
        panel_cells(&lines[5])[0],
        "\u{25b8}1 READY  api     probe \u{2713} node001 -     1/3   -"
    );
    assert_eq!(
        panel_cells(&lines[6])[0],
        " 2 RUN    worker  -       -       -     -     -"
    );
    let detail = anchor_line(&lines, "\u{2500} api \u{2500}");
    let detail_line = |offset: usize| panel_cells(&lines[detail + offset])[0].clone();
    // Only what the table above does not say.
    assert_eq!(detail_line(1), "policy restart_on_failure");
    assert_eq!(detail_line(2), "pid    4242");
    assert_eq!(detail_line(3), "");
    assert!(lines[27].starts_with("\u{2570}\u{2500}"), "{}", lines[27]);
    assert_eq!(lines[28], "\u{2500}".repeat(120));
    assert_eq!(
        lines[29],
        format!(
            "{:<104}? help  q detach",
            "NAV ↑↓ svc  Tab pane | VIEW D dag  F files  v quality  L pager | COPY y\u{2026} cmds | ACT r restart  c stop"
        )
    );
}

#[test]
fn standard_terminal_frame_stacks_services_above_logs() {
    let mut model = sample_watch_model();
    model.logs.lines = (0..40).map(|index| format!("log {index}")).collect();
    let frame = render_watch_frame(&model, 80, 24);
    assert_frame_fits(&frame, 80, 24);
    let lines = canonical_frame_lines(&frame);
    assert!(
        lines[3].starts_with("\u{256d}\u{2500} [Services] (2) \u{2500}"),
        "{}",
        lines[3]
    );
    assert_eq!(
        panel_cells(&lines[4])[0],
        "   STATE  SERVICE READY   NODE    UP    RST   EXT"
    );
    assert!(panel_cells(&lines[5])[0].starts_with("\u{25b8}1 READY  api"));
    assert!(panel_cells(&lines[6])[0].starts_with(" 2 RUN    worker"));
    assert!(lines[7].starts_with("\u{2570}\u{2500}"), "{}", lines[7]);
    assert!(
        lines[8]
            .starts_with("\u{256d}\u{2500} Logs · api  FOLLOW  lines 29\u{2013}40 of 40 \u{2500}"),
        "{}",
        lines[8]
    );
    assert_eq!(panel_cells(&lines[20])[0], "  log 39");
    assert!(lines[21].starts_with("\u{2570}\u{2500}"), "{}", lines[21]);
    assert!(
        !lines[4..].iter().any(|line| line.contains(" | | ")),
        "no split pane below the header"
    );
}

#[test]
fn frames_are_padded_to_the_terminal_at_every_size() {
    let mut model = sample_watch_model();
    model.logs.lines = (0..60)
        .map(|index| {
            format!(
                "\x1b[3{}mline {index} {}\x1b[0m",
                index % 7,
                "x".repeat(index * 3)
            )
        })
        .collect();
    model.logs.partials = vec!["progress 40%".into()];
    let sizes = [
        (20, 7),
        (24, 8),
        (40, 9),
        (60, 12),
        (80, 24),
        (89, 20),
        (90, 20),
        (120, 30),
        (200, 60),
    ];
    for (width, height) in sizes {
        for (help, detail, zoomed, wrap) in [
            (false, false, false, false),
            (true, false, false, false),
            (false, true, false, false),
            (false, false, true, true),
        ] {
            let mut model = model.clone();
            model.overlays.help_open = help;
            model.overlays.body_view = if detail {
                BodyView::ServiceDetail
            } else {
                BodyView::Panes
            };
            model.overlays.zoomed = zoomed;
            model.logs.wrap = wrap;
            assert_frame_fits(&render_watch_frame(&model, width, height), width, height);
            let colored = WatchModel {
                style: StyleContext::for_test(true, false),
                ..model
            };
            assert_frame_fits(&render_watch_frame(&colored, width, height), width, height);
        }
    }
}

#[test]
fn tiny_terminals_say_how_much_room_is_needed() {
    let model = sample_watch_model();
    let frame = render_watch_frame(&model, 19, 7);
    assert!(frame.contains("need 20x7"), "{frame}");
    assert!(frame.contains("have 19x7"), "{frame}");
    assert!(render_watch_frame(&model, 40, 5).contains("need 20x7, have 40x5"));
    // The hint names what `q` does in this session.
    assert!(frame.contains("q detach | resize"), "{frame}");
    assert!(render_watch_frame(&model, 20, 6).contains("terminal too small"));
    assert!(!render_watch_frame(&model, 20, 7).contains("terminal too small"));
    let one_row = render_watch_frame(&model, 40, 1);
    assert_eq!(one_row.split('\n').count(), 1);
}

#[test]
fn long_log_lines_are_cut_with_a_marker_and_rows_carry_a_severity_rail() {
    let mut model = sample_watch_model();
    model.logs.lines = vec![
        format!("ERROR {}", "e".repeat(200)),
        "warning: disk".into(),
        "fine".into(),
    ];
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let error = anchor_line(&lines, "E ERROR");
    let log_cell = |line: &str| panel_cells(line)[1].clone();
    assert!(
        log_cell(&lines[error]).ends_with("\u{203a}"),
        "{}",
        lines[error]
    );
    assert_eq!(log_cell(&lines[error + 1]), "W warning: disk");
    assert_eq!(log_cell(&lines[error + 2]), "  fine");
}

#[test]
fn colored_frames_highlight_the_selection_and_reset_log_colors() {
    let mut model = WatchModel {
        style: StyleContext::for_test(true, true),
        ..sample_watch_model()
    };
    model.logs.lines = vec!["\x1b[31mred".into()];
    let frame = render_watch_frame(&model, 120, 30);
    let row = frame
        .split('\n')
        .find(|line| line.contains("\u{25b8}1"))
        .expect("selected row");
    assert!(row.contains("\x1b[7m"), "selected row is reverse video");
    let log_row = frame
        .split('\n')
        .find(|line| line.contains("red"))
        .expect("log row");
    assert!(log_row.contains(ANSI_RESET_ALL), "log color never bleeds");
    // The focused pane title is bracketed; cyan only reinforces it.
    assert!(strip_ansi(&frame).contains("[Services]"));
}

#[test]
fn queued_job_shows_queue_context_instead_of_empty_logs() {
    let mut model = sample_watch_model();
    model.snapshot.scheduler = status("PENDING", SchedulerSource::Squeue);
    model.snapshot.queue_diagnostics = Some(QueueDiagnostics {
        pending_reason: Some("Priority".into()),
        eligible_time: None,
        start_time: None,
    });
    model.snapshot.record.submitted_at = 1_000;
    model.now = 1_125;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(lines[0].contains("[PENDING 00:02:05]"), "{}", lines[0]);
    assert_eq!(lines[1], "WALL 00:10:00 requested");
    assert!(
        lines[2].starts_with("\u{2026} Queued behind higher-priority jobs  "),
        "{}",
        lines[2]
    );
    let row = anchor_line(&lines, "1 QUEUED api");
    assert!(
        panel_cells(&lines[row])[0].starts_with("\u{25b8}1 QUEUED api"),
        "{}",
        lines[row]
    );
    let frame = lines.join("\n");
    assert!(frame.contains("Logs appear here when the job starts."));
    assert!(frame.contains("z Z"), "{frame}");
    // The request joins the text, whole, and the lynx gives way to it.
    model.telemetry.requested_resources =
        ["2 nodes", "4 GPUs per node", "64G memory", "partition gpu"]
            .map(String::from)
            .to_vec();
    for (width, height, lynx) in [(80, 24, true), (120, 30, true), (80, 18, false)] {
        let shown = render_watch_frame(&model, width, height);
        for part in ["Requested 2 nodes", "partition gpu"] {
            assert_eq!(shown.matches(part).count(), 1, "{part}: {shown}");
        }
        assert_eq!(shown.contains("z Z"), lynx, "{shown}");
        // Nothing runs yet, so nothing can keep running.
        assert!(!shown.contains("keeps running"), "{shown}");
    }
    // Each fact once: the reason, and the time waited so far.
    for fact in ["higher-priority jobs", "00:02:05"] {
        assert_eq!(frame.matches(fact).count(), 1, "{fact}: {frame}");
    }
}

#[test]
fn requested_resources_read_the_tracked_spec_in_plain_words() {
    let mut record = sample_snapshot().record;
    let mut request = |yaml: &str| {
        record.config_snapshot_yaml = Some(yaml.to_string());
        requested_resources(&record).join(" - ")
    };
    assert_eq!(
        request(
            "slurm: {nodes: 2, gpus_per_node: 4, ntasks: 8, cpus_per_task: 6, mem: 64G, partition: gpu, time: '01:00:00'}\nservices: {}\n"
        ),
        "2 nodes - 4 GPUs per node - 8 tasks - 6 CPUs per task - 64G memory - partition gpu"
    );
    assert_eq!(
        request("slurm: {gpus: 1, cpus_per_task: 8}\nservices: {}\n"),
        "1 GPU - 8 CPUs"
    );
    // Nothing requested, or nothing readable: the line is left out.
    assert_eq!(request("slurm: {time: '01:00:00'}\nservices: {}\n"), "");
    assert_eq!(request("not: [valid"), "");
}

#[test]
fn a_service_that_becomes_ready_lights_up_only_with_colour() {
    let mut model = sample_watch_model();
    let after = model.snapshot.services.clone();
    let mut before = after.clone();
    before[0].healthy = Some(false);
    let name = after[0].service_name.clone();
    let mut ready = after.clone();
    ready[0].healthy = Some(true);
    assert_eq!(newly_ready(&before, &ready), std::slice::from_ref(&name));
    // Already ready, or never seen before: no news.
    assert!(newly_ready(&ready, &ready).is_empty());
    assert!(newly_ready(&[], &ready).is_empty());

    model.snapshot.services = ready;
    model.selected_index = 1;
    let row = |model: &WatchModel| {
        render_watch_frame(model, 120, 30)
            .lines()
            .find(|line| {
                strip_ansi(line).contains(&format!("1 READY {name}"))
                    || strip_ansi(line).contains(&format!(" {name} "))
            })
            .expect("service row")
            .to_string()
    };
    model.style = StyleContext::for_test(true, true);
    let calm = row(&model);
    model.status.newly_ready = vec![name.clone()];
    let lit = row(&model);
    assert!(
        !calm.contains("\u{1b}[7m") && lit.contains("\u{1b}[7m"),
        "{lit:?}"
    );
    assert_eq!(
        strip_ansi(&calm),
        strip_ansi(&lit),
        "only the colour changes"
    );
    model.style = plain_style();
    let plain = row(&model);
    model.status.newly_ready.clear();
    assert_eq!(plain, row(&model), "nothing changes without colour");
}

#[test]
fn running_job_header_counts_from_the_job_start_and_never_from_submission() {
    // Submitted at 400 and started at 1 000 after ten minutes in the queue.
    // Without a requested walltime the header cannot borrow the gauge's
    // elapsed time, so it has to resolve the start itself.
    let mut model = sample_watch_model();
    model.snapshot.record.requested_walltime = None;
    model.snapshot.record.submitted_at = 400;
    model.snapshot.job_started_at_unix = Some(1_000);
    model.now = 1_125;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(lines[0].contains("[RUNNING 00:02:05]"), "{}", lines[0]);

    // A running job whose start is not known shows no elapsed time instead
    // of the 00:12:05 since submission, which includes the queue time.
    model.snapshot.job_started_at_unix = None;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(lines[0].contains("| [RUNNING] "), "{}", lines[0]);
    assert!(!lines[0].contains("00:12:05"), "{}", lines[0]);

    // The same holds once the scheduler reports the allocation finishing.
    model.snapshot.scheduler = status("COMPLETING", SchedulerSource::Squeue);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(lines[0].contains("| [COMPLETING] "), "{}", lines[0]);
    model.snapshot.job_started_at_unix = Some(1_000);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(lines[0].contains("[COMPLETING 00:02:05]"), "{}", lines[0]);
}

#[test]
fn job_that_has_not_started_shows_the_time_since_submission() {
    for state in ["PENDING", "CONFIGURING", "WAITING_FOR_SCHEDULER"] {
        let mut model = sample_watch_model();
        model.snapshot.scheduler = status(state, SchedulerSource::Squeue);
        model.snapshot.record.submitted_at = 1_000;
        model.now = 1_125;
        let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
        assert!(
            lines[0].contains(&format!("[{state} 00:02:05]")),
            "{}",
            lines[0]
        );
    }
}

#[test]
fn watch_loop_counts_the_gauge_and_the_header_from_the_snapshot_job_start() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let now = crate::time_util::unix_timestamp_now();

    // Submitted an hour ago and started two minutes ago. The scheduler
    // reports no start time, so only the snapshot's resolved start (here the
    // supervisor's) can feed the ten-minute walltime gauge.
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.record.submitted_at = now - 3_600;
    snapshot.job_started_at_unix = Some(now - 125);
    let run = WatchHarness::new(snapshot.clone()).run([]);
    let lines = run.last_frame();
    assert!(lines[0].contains("[RUNNING 00:02:0"), "{}", lines[0]);
    assert!(
        lines[1].starts_with("WALL ") && lines[1].contains("% \u{00b7} 7m 5"),
        "{}",
        lines[1]
    );

    // Without any known start there is no gauge and no elapsed time: the
    // hour since submission is never shown as run time.
    snapshot.job_started_at_unix = None;
    let run = WatchHarness::new(snapshot).run([]);
    let lines = run.last_frame();
    assert!(lines[0].contains("| [RUNNING] "), "{}", lines[0]);
    assert_eq!(lines[1], "WALL 00:10:00");
}

#[test]
fn failure_banner_explains_the_terminal_state() {
    let mut model = sample_watch_model();
    model.snapshot.scheduler = SchedulerStatus {
        state: "OUT_OF_MEMORY".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: None,
    };
    model.snapshot.services[0].status = Some("failed".into());
    model.snapshot.services[0].last_exit_code = Some(137);
    model.hold_state = Some(WatchHoldState { failed: true });
    let lines = canonical_frame_lines(&render_watch_frame(&model, 200, 30));
    assert!(lines[0].contains("[OUT_OF_MEMORY]"));
    let diagnosis =
        crate::terminal_state::diagnose_run("OUT_OF_MEMORY", Some(137), None).expect("diagnosis");
    assert!(
        lines[2].starts_with("\u{2717} OUT_OF_MEMORY · api exit 137  "),
        "{}",
        lines[2]
    );
    assert_eq!(lines[3], format!("Cause  {}", diagnosis.likely_cause));
    assert_eq!(
        lines[4],
        format!("Fix    {}", diagnosis.fix.replace('`', ""))
    );
    let row = anchor_line(&lines, "1 FAIL   api");
    let cell = panel_cells(&lines[row])[0].clone();
    assert!(cell.starts_with("\u{25b8}1 FAIL   api"), "{cell}");
    assert!(cell.contains(" 137"), "{cell}");
    assert!(
        lines[29].starts_with("NEXT d copy debug  L log"),
        "{}",
        lines[29]
    );
    assert!(lines[29].ends_with("? help  q exit"), "{}", lines[29]);
}

#[test]
fn services_without_probes_are_neutral_in_triage_and_details() {
    let mut snapshot = sample_snapshot();
    let mut db = service_fixture("db", "starting");
    db.readiness_configured = Some(true);
    db.healthy = Some(false);
    let mut batch = service_fixture("batch", "exited");
    batch.last_exit_code = Some(2);
    snapshot.services.extend([db, batch]);

    let triage = effective_services(&snapshot.services, None, ServiceSort::Triage)
        .iter()
        .map(|service| service.service_name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(triage, ["batch", "db", "api", "worker"]);
    assert_eq!(service_triage_rank(&snapshot.services[1]), 2, "no probe");

    assert_eq!(readiness_label(&snapshot.services[1]), "- (no probe)");
    assert_eq!(readiness_label(&snapshot.services[0]), "yes");
    assert_eq!(readiness_label(&snapshot.services[2]), "not yet");

    let model = WatchModel {
        snapshot,
        ..sample_watch_model()
    };
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(
        lines[2].starts_with("\u{25b2} 1 of 4 failing: batch (exit 2)  "),
        "failures outrank starting services: {}",
        lines[2]
    );
}

#[test]
fn starting_services_are_named_in_the_banner() {
    let mut model = sample_watch_model();
    let mut db = service_fixture("db", "starting");
    db.readiness_configured = Some(true);
    model.snapshot.services.push(db);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(
        lines[2].starts_with("\u{25d0} 1 of 3 starting: db  "),
        "{}",
        lines[2]
    );
    assert!(lines.iter().any(|line| line.contains("START  db")));
}

#[test]
fn overflowing_service_lists_show_how_many_are_hidden() {
    let mut model = sample_watch_model();
    for index in 0..30 {
        model
            .snapshot
            .services
            .push(service_fixture(&format!("svc{index:02}"), "running"));
    }
    model.selected_index = 25;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 80, 24));
    assert!(
        lines
            .iter()
            .any(|line| line.contains("(+") && line.contains("more)"))
    );
    assert!(
        lines
            .iter()
            .any(|line| panel_cells(line)[0].starts_with("\u{25b8}  RUN    svc23")),
        "the selected service stays visible: {lines:#?}"
    );
}

#[test]
fn help_is_a_centered_two_column_overlay_that_fits_80x24() {
    for (width, height) in [(120, 30), (80, 24)] {
        let mut model = sample_watch_model();
        model.overlays.help_open = true;
        let frame = render_watch_frame(&model, width, height);
        assert_frame_fits(&frame, width, height);
        let lines = canonical_frame_lines(&frame);
        let top = anchor_line(&lines, "Keybindings");
        let column = lines[top]
            .chars()
            .position(|ch| ch == '\u{250c}')
            .expect("corner");
        let box_width = lines[top]
            .chars()
            .skip(column)
            .take_while(|ch| *ch != '\u{2510}')
            .count()
            + 1;
        assert_eq!(column, (width - box_width) / 2, "horizontally centered");
        let help = lines.join("\n");
        for expected in [
            "Tab         focus Services / Logs",
            "f           find in logs (live)",
            "n N         older / newer match",
            "e E         older / newer error",
            "z           zoom pane (clean copy)",
            "L           open log in $PAGER",
            "Ctrl-L      refresh and redraw",
            "q           detach (job runs on)",
        ] {
            assert!(
                help.contains(expected),
                "{expected} missing at {width}x{height}:\n{help}"
            );
        }
        assert!(!help.contains("more: resize taller"));
        // Every binding is listed, the telemetry window included; long
        // actions wrap under their own text.
        for (key, action) in help_entries(&WatchFrameModel::from(&model)) {
            let first_word = action.split_whitespace().next().unwrap_or_default();
            assert!(
                help.contains(&format!("{key:<11} {first_word}")),
                "{key} missing at {width}x{height}:\n{help}"
            );
        }
        assert!(help.contains("t           telemetry window"), "{help}");
        assert!(
            help.contains("restart service"),
            "Slurm jobs support file-based restart:\n{help}"
        );
        assert!(
            lines
                .last()
                .is_some_and(|line| line.starts_with("? close help"))
        );
    }
}

#[test]
fn detail_view_replaces_the_body() {
    let mut model = sample_watch_model();
    model.overlays.body_view = BodyView::ServiceDetail;
    let frame = canonical_frame_lines(&render_watch_frame(&model, 100, 24)).join("\n");
    assert!(frame.contains("nodelist    node001"));
    assert!(!frame.contains("STATE  SERVICE"));
}

#[test]
fn render_service_detail_surfaces_table_omitted_fields() {
    let model = sample_watch_model();
    let frame_model = WatchFrameModel::from(&model);
    let detail =
        render_service_detail(&frame_model, &model.snapshot.services[0], 80, 40).join("\n");
    let visible = strip_ansi_for_snapshot(&detail);
    assert!(visible.contains("[ api ]"));
    assert!(visible.contains("pid         4242"));
    assert!(visible.contains("placement   primary"));
    assert!(visible.contains("nodelist    node001"));
    assert!(visible.contains("restarts    1/3"));

    let mut combining = model.snapshot.services[0].clone();
    combining.step_name = Some("e\u{301}-step".into());
    let detail = render_service_detail(&frame_model, &combining, 80, 40).join("\n");
    assert!(detail.contains("step        e\u{301}-step"));
}
