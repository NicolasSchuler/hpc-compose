//! Services panel, DAG view, files drawer, copy menu, and evidence tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// Services panel, DAG view, files drawer, and copy menu
// ---------------------------------------------------------------------------

const GRAPH_COMPOSE: &str = "name: train-job
slurm:
  complete_on: [worker]
services:
  db:
    image: postgres:16
    readiness: { type: tcp, port: 5432 }
  api:
    image: api:1
    depends_on:
      db:
        condition: service_healthy
    readiness: { type: http, url: http://127.0.0.1:8000/health }
  worker:
    image: worker:1
    depends_on:
      api:
        condition: service_started
";

/// The sample model with a `db → api → worker` dependency chain.
fn graph_model() -> WatchModel {
    let mut model = sample_watch_model();
    model.snapshot.record.config_snapshot_yaml = Some(GRAPH_COMPOSE.into());
    let mut db = service_fixture("db", "running");
    db.readiness_configured = Some(true);
    db.healthy = Some(true);
    db.started_at = Some(900);
    db.ready_at = Some(905);
    model.snapshot.services.insert(0, db);
    model.snapshot.services[1].started_at = Some(905);
    model.snapshot.services[1].ready_at = Some(930);
    model.snapshot.services[2].started_at = Some(931);
    let names = model
        .snapshot
        .services
        .iter()
        .map(|service| service.service_name.clone())
        .collect::<Vec<_>>();
    model.service_graph = Some(build_service_graph(&model.snapshot.record, &names));
    model
}

#[test]
fn services_panel_shows_dependency_connectors_readiness_and_the_job_ending_service() {
    let model = graph_model();
    let frame = render_watch_frame(&model, 160, 40);
    assert_frame_fits(&frame, 160, 40);
    let lines = canonical_frame_lines(&frame);
    let header = anchor_line(&lines, "STATE  SERVICE NEEDS");
    assert_eq!(
        panel_cells(&lines[header])[0],
        "   STATE  SERVICE NEEDS  READY       NODE    UP    RST   EXT"
    );
    // Service rows start with the selection marker and the row number.
    let row = |name: &str| {
        lines
            .iter()
            .filter(|line| line.starts_with("| "))
            .map(|line| panel_cells(line)[0].clone())
            .find(|cell| {
                cell.chars().nth(1).is_some_and(|ch| ch.is_ascii_digit())
                    && cell.contains(&format!(" {name} "))
            })
            .unwrap_or_default()
    };
    assert!(row("db").contains("tcp:5432 \u{2713}"), "{}", row("db"));
    assert!(row("api").contains("db \u{2550}\u{25b6}"), "{}", row("api"));
    assert!(row("api").contains("http:8000 \u{2713}"), "{}", row("api"));
    assert!(
        row("worker").contains("api \u{2500}\u{25b6}"),
        "{}",
        row("worker")
    );
    assert!(row("worker").ends_with("ends job"), "{}", row("worker"));

    // ASCII connectors come from the same design tokens.
    let mut ascii = graph_model();
    ascii.style = StyleContext::plain();
    let text = canonical_frame_lines(&render_watch_frame(&ascii, 160, 40)).join("\n");
    assert!(text.contains("db =>") && text.contains("api ->"), "{text}");

    // Narrow panes drop the least useful columns first.
    let columns = table_columns(
        &WatchFrameModel::from(&model),
        &model.snapshot.services.iter().collect::<Vec<_>>(),
        40,
        &Glyphs::for_style(&model.style),
    );
    assert!(!columns.ends && !columns.up && columns.node == 0);
    assert!(columns.after > 0, "dependencies outlive node and uptime");
}

#[test]
fn services_follow_dependency_order_and_completed_edges_use_the_dotted_connector() {
    let mut record = sample_snapshot().record;
    record.config_snapshot_yaml = Some(
        "services:\n  report:\n    image: r\n    depends_on:\n      prep:\n        condition: service_completed_successfully\n  prep:\n    image: p\n"
            .into(),
    );
    let graph = build_service_graph(&record, &[]);
    let mut services = vec![
        service_fixture("report", "running"),
        service_fixture("prep", "exited"),
    ];
    order_services_topologically(&mut services, Some(&graph));
    assert_eq!(services[0].service_name, "prep");
    let mut model = sample_watch_model();
    model.snapshot.record = record;
    model.snapshot.services = services;
    model.service_graph = Some(graph);
    let text = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    assert!(text.contains("prep \u{2504}\u{25b6}"), "{text}");
}

#[test]
fn dag_view_lists_layers_edges_and_a_lifecycle_timeline() {
    let mut model = graph_model();
    model.overlays.body_view = BodyView::Dag;
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let top = anchor_line(&lines, "Service DAG & lifecycle");
    assert!(
        lines[top].contains("Service DAG & lifecycle · train-job"),
        "{}",
        lines[top]
    );
    assert!(
        lines[top]
            .contains("\u{2500}\u{25b6} started  \u{2550}\u{25b6} healthy  \u{2504}\u{25b6} done"),
        "{}",
        lines[top]
    );
    let cell = |needle: &str| panel_cells(&lines[anchor_line(&lines, needle)])[0].clone();
    assert!(cell("LAYER SERVICE").starts_with("  LAYER SERVICE   STATE  READY"));
    let db = cell("0     db");
    assert!(db.starts_with("\u{25b8} 0     db"), "selected first: {db}");
    assert!(db.ends_with("\u{2550}\u{25b6} api"), "{db}");
    assert!(cell("1     api").ends_with("\u{2500}\u{25b6} worker"));
    assert!(cell("2     worker").ends_with("ends job"));
    let ruler = cell("LIFECYCLE");
    assert!(ruler.contains("+0:00"), "{ruler}");
    // Lifecycle rows start with the service name; DAG rows with the layer.
    let track = |name: &str| {
        lines
            .iter()
            .map(|line| panel_cells(line)[0].clone())
            .find(|cell| cell.starts_with(&format!("  {name:<9} ")))
            .unwrap_or_default()
    };
    let db_track = track("db");
    assert!(
        db_track.contains("\u{2591}\u{2588}"),
        "starting, then ready: {db_track}"
    );
    assert!(db_track.ends_with("ready after 5s"), "{db_track}");
    assert!(
        track("api").ends_with("ready after 25s"),
        "{}",
        track("api")
    );
    assert!(track("worker").ends_with("running"), "{}", track("worker"));
    assert!(
        lines
            .last()
            .is_some_and(|line| line.starts_with("D close DAG"))
    );

    // Without a readable compose file the view still lists the services.
    let mut flat = sample_watch_model();
    flat.overlays.body_view = BodyView::Dag;
    let text = canonical_frame_lines(&render_watch_frame(&flat, 120, 30)).join("\n");
    assert!(text.contains("dependency graph unavailable"), "{text}");
    assert!(
        text.contains("lifecycle: no service has started yet"),
        "{text}"
    );
}

#[test]
fn dag_and_files_keys_toggle_their_views() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmpdir.path(), "COMPLETED", None);
    let snapshot = build_ps_snapshot_with_status(
        &record.compose_file,
        Some(&record.job_id),
        &missing_scheduler_options(),
        None,
    )
    .expect("snapshot");
    let service = snapshot.services[0].clone();
    write_log(&snapshot, &service.service_name, "ERROR boom\nok\n");

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::ToggleDag)]);
    assert!(run.result.state.body_view == BodyView::Dag);
    assert!(run.last_frame_text().contains("Service DAG & lifecycle"));
    let run = WatchHarness::new(snapshot.clone())
        .run([normal(WatchKey::ToggleDag), normal(WatchKey::Escape)]);
    assert!(
        run.result.state.body_view != BodyView::Dag,
        "Esc closes the DAG"
    );

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::ToggleFiles)]);
    assert!(run.result.state.active_overlay == ActiveOverlay::Files);
    let text = run.last_frame_text();
    assert!(text.contains("Files, Artifacts & Logs"), "{text}");
    assert!(
        text.contains(&format!("{}.log", service.service_name)),
        "{text}"
    );
    assert!(text.contains("View logs"), "{text}");
    // Opening the files drawer closes the DAG and the other way round.
    let run = WatchHarness::new(snapshot)
        .run([normal(WatchKey::ToggleDag), normal(WatchKey::ToggleFiles)]);
    assert!(
        run.result.state.active_overlay == ActiveOverlay::Files
            && run.result.state.body_view != BodyView::Dag
    );
}

#[test]
fn files_drawer_lists_sizes_digests_errors_and_commands() {
    let mut model = sample_watch_model();
    model.overlays.active_overlay = ActiveOverlay::Files;
    let mut log = file_entry("log", ".hpc-compose/12345/logs/api.log", None);
    log.error_lines = Some(2);
    log.warning_lines = Some(14);
    let mut clean = file_entry("log", ".hpc-compose/12345/logs/db.log", None);
    clean.error_lines = Some(0);
    clean.warning_lines = Some(0);
    let mut script = file_entry("script", "job.sbatch", None);
    script.size_bytes = None;
    script.sha256 = None;
    model.overlays.files = Some(JobFilesInventory {
        entries: vec![log, clean, script],
        omitted_artifact_files: 0,
        truncated: false,
        quick_commands: vec![(
            "View logs".into(),
            "hpc-compose logs --job-id 12345 --lines 200".into(),
        )],
    });
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let top = anchor_line(&lines, "Files, Artifacts & Logs · job 12345");
    assert!(lines[top].contains("3 entries · F close"), "{}", lines[top]);
    let cell = |offset: usize| panel_cells(&lines[top + offset])[0].clone();
    assert!(cell(1).starts_with("  PATH"), "{}", cell(1));
    // The counts column is headed by the glyphs its rows use.
    assert!(
        cell(1).ends_with("SIZE      SHA-256      \u{2717} · \u{25b2}"),
        "{}",
        cell(1)
    );
    assert_eq!(cell(2), "Logs (2)");
    // Sizes sit next to the longest path; a log row ends with its error
    // and warning counts, and a log counted clean says so in words.
    assert_eq!(
        cell(3),
        "  .hpc-compose/12345/logs/api.log 2.0K      abcdef012345 \u{2717} 2 · \u{25b2} 14"
    );
    assert_eq!(
        cell(4),
        "  .hpc-compose/12345/logs/db.log  2.0K      abcdef012345 none"
    );
    assert_eq!(cell(5), "Batch script (1)");
    assert!(cell(6).starts_with("  job.sbatch "), "{}", cell(6));
    assert!(cell(6).trim_end().ends_with("-         -"), "{}", cell(6));
    assert_eq!(cell(7), "Commands (y opens the copy menu)");
    assert_eq!(
        cell(8),
        "View logs hpc-compose logs --job-id 12345 --lines 200"
    );
    assert!(
        lines
            .last()
            .is_some_and(|line| line.starts_with("F close files"))
    );

    model.overlays.files = None;
    let text = canonical_frame_lines(&render_watch_frame(&model, 120, 30)).join("\n");
    assert!(text.contains("no file inventory loaded"));
}

#[test]
fn files_drawer_groups_artifacts_by_bundle_and_scrolls_to_every_file() {
    let mut model = sample_watch_model();
    model.overlays.active_overlay = ActiveOverlay::Files;
    let mut entries = Vec::new();
    for index in 0..6 {
        entries.push(file_entry(
            "log",
            &format!(".hpc-compose/12345/logs/svc{index}.log"),
            None,
        ));
    }
    let mut bundle = file_entry("bundle", "results/checkpoints", Some("checkpoints"));
    bundle.size_bytes = Some(3 * 1024 * 1024 * 1024);
    entries.push(bundle);
    for index in 0..5 {
        entries.push(file_entry(
            "artifact",
            &format!("results/checkpoints/step-{index}.pt"),
            Some("checkpoints"),
        ));
    }
    entries.push(file_entry("artifact", "results/loose.txt", None));
    for name in ["gpu.jsonl", "cpu.jsonl", "coverage.jsonl"] {
        entries.push(file_entry(
            "telemetry",
            &format!(".hpc-compose/12345/metrics/{name}"),
            None,
        ));
    }
    entries.push(file_entry("script", "job.sbatch", None));
    model.overlays.files = Some(JobFilesInventory {
        entries,
        omitted_artifact_files: 21,
        truncated: false,
        quick_commands: Vec::new(),
    });
    // The drawer scrolls instead of folding files into `+N more`: gather
    // its rows page by page until nothing is below.
    let mut cells: Vec<String> = Vec::new();
    let mut scroll = 0;
    loop {
        model.overlays.scroll = scroll;
        let frame = render_watch_frame(&model, 120, 44);
        assert_frame_fits(&frame, 120, 44);
        let lines = canonical_frame_lines(&frame);
        let top = anchor_line(&lines, "Files, Artifacts & Logs · job 12345");
        let page = lines[top + 1..]
            .iter()
            .take_while(|line| !line.starts_with('+') && !line.starts_with('\u{2570}'))
            .map(|line| panel_cells(line)[0].trim_end().to_string())
            .collect::<Vec<_>>();
        let more_below = page.iter().any(|cell| cell.contains("more below"));
        for cell in page {
            if !cell.contains("more below")
                && !cell.contains("more above")
                && !cells.contains(&cell)
            {
                cells.push(cell);
            }
        }
        if !more_below {
            break;
        }
        scroll += 5;
        assert!(scroll < 200, "the drawer reaches its end");
    }
    let headers = cells
        .iter()
        .filter(|cell| !cell.starts_with(' '))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(
        headers,
        [
            "Logs (6)",
            "Artifacts · checkpoints · 3.0G (5)",
            "Artifacts · not in a bundle (22)",
            "Telemetry (3)",
            "Batch script (1)",
        ],
        "{cells:#?}"
    );
    let group = |title: &str| {
        let start = cells
            .iter()
            .position(|cell| cell.starts_with(title))
            .expect(title);
        cells[start + 1..]
            .iter()
            .take_while(|cell| cell.starts_with(' '))
            .cloned()
            .collect::<Vec<_>>()
    };
    // Every listed file is reachable.
    let logs = group("Logs");
    assert_eq!(logs.len(), 6, "{logs:?}");
    assert!(logs[5].starts_with("  .hpc-compose/12345/logs/svc5.log"));
    assert_eq!(group("Artifacts · checkpoints").len(), 5);
    // The 21 artifact files beyond the listing cap are counted, in words.
    let loose = group("Artifacts · not in a bundle");
    assert!(loose[0].starts_with("  results/loose.txt"), "{loose:?}");
    assert_eq!(
        loose.last().map(|cell| cell.trim()),
        Some("+21 not listed by the inventory")
    );
    assert!(group("Batch script")[0].starts_with("  job.sbatch"));
}

#[test]
fn copy_menu_keys_copy_commands_and_the_selected_log_line() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    write_log(&snapshot, "api", "first\n\x1b[31msecond\x1b[0m\n");
    let copy = |keys: Vec<WatchInput>| WatchHarness::new(snapshot.clone()).run(keys);

    for (key, subcommand, label) in [
        (CopyKey::Logs, "logs", "logs command for api"),
        (CopyKey::Artifacts, "artifacts", "artifacts command"),
        (CopyKey::Pull, "pull", "pull command"),
        (CopyKey::Stats, "stats", "stats command"),
        (CopyKey::Debug, "debug", "debug command"),
        (CopyKey::Shell, "shell", "shell command"),
        (CopyKey::Export, "jobs export", "export command"),
    ] {
        let run = copy(vec![normal(WatchKey::Yank), WatchInput::Copy(key)]);
        let hint = run.result.command_hint.clone().unwrap_or_default();
        assert!(
            hint.starts_with(&format!("hpc-compose {subcommand} ")),
            "{hint}"
        );
        assert_eq!(
            run.result.state.notice.as_deref(),
            Some(format!("sent {label} to clipboard (OSC 52)").as_str())
        );
    }
    let run = copy(vec![
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::Artifacts),
    ]);
    assert!(
        run.result
            .command_hint
            .as_deref()
            .is_some_and(|hint| hint.ends_with("--tarball"))
    );

    // `y y` copies the newest log line without color and keeps the hint;
    // the notice names which line it was.
    let run = copy(vec![
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::LogLine),
    ]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("sent latest line to clipboard (OSC 52)")
    );
    assert_eq!(run.result.command_hint, None);

    let run = copy(vec![
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::Cancel),
    ]);
    // Closing the copy menu is quiet: no notice that could read as a job
    // outcome.
    assert_eq!(run.result.state.notice, None);
    assert_eq!(run.result.command_hint, None);

    // Archive replay cannot pull or open a shell on the cluster.
    let mut harness = WatchHarness::new(completed(snapshot.clone()));
    harness.prefs.archive_mode = true;
    let run = harness.run([normal(WatchKey::Yank), WatchInput::Copy(CopyKey::Pull)]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("archive replay: live cluster actions disabled")
    );
}

#[test]
fn copy_menu_overlay_previews_every_command() {
    let mut model = sample_watch_model();
    model.overlays.input_mode = InputMode::CopyMenu;
    model.logs.lines = vec!["\x1b[32mstep 9 loss 0.1\x1b[0m".into()];
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let top = anchor_line(&lines, " Copy to clipboard ");
    let row = |offset: usize| boxed_line(&lines, top, offset);
    assert!(
        row(1).starts_with("l logs       hpc-compose logs "),
        "{}",
        row(1)
    );
    assert!(row(1).ends_with("--service api --lines 200"), "{}", row(1));
    assert!(row(2).starts_with("a artifacts  hpc-compose artifacts "));
    assert!(row(3).starts_with("p pull       hpc-compose pull "));
    assert!(row(4).starts_with("s stats      hpc-compose stats "));
    assert!(row(5).starts_with("d debug      hpc-compose debug "));
    assert!(row(6).starts_with("h shell      hpc-compose shell "));
    assert!(row(7).starts_with("x export     hpc-compose jobs export "));
    // The log row names the line it copies.
    assert_eq!(row(8), "y latest line step 9 loss 0.1");
    // The menu lists its keys, so the footer does not repeat them.
    assert_eq!(lines.last().map(String::as_str), Some("Esc cancel"));

    // An archive replay lists only the commands that work offline.
    let mut archive = model.clone();
    archive.archive_mode = true;
    let lines = canonical_frame_lines(&render_watch_frame(&archive, 120, 30));
    let top = anchor_line(&lines, " Copy to clipboard ");
    let row = |offset: usize| boxed_line(&lines, top, offset);
    assert!(
        row(1).starts_with("l logs       hpc-compose logs "),
        "{}",
        row(1)
    );
    assert!(row(2).starts_with("s stats      hpc-compose stats "));
    assert!(row(3).starts_with("d debug      hpc-compose debug "));
    assert!(row(4).starts_with("x export     hpc-compose jobs export "));
    assert_eq!(row(5), "y latest line step 9 loss 0.1");
    let text = lines.join("\n");
    assert!(
        !text.contains("live only") && !text.contains("p pull"),
        "{text}"
    );
}

#[test]
fn copy_menu_cuts_long_commands_in_the_middle_of_their_longest_word() {
    let glyphs = Glyphs::for_style(&StyleContext::for_test(false, true));
    let command = "hpc-compose logs -f /private/var/folders/cz/abc/watch-world/projects/finetune/compose.yaml --job-id 4242137 --service api";
    let short = ellipsize_command(command, 80, &glyphs);
    assert_eq!(visible_width(&short), 80, "{short}");
    assert!(
        short.starts_with("hpc-compose logs -f /private/"),
        "{short}"
    );
    assert!(
        short.ends_with("/compose.yaml --job-id 4242137 --service api"),
        "{short}"
    );
    assert!(short.contains('\u{2026}'), "{short}");
    // Already short enough: unchanged.
    assert_eq!(
        ellipsize_command("hpc-compose ps", 80, &glyphs),
        "hpc-compose ps"
    );
}

#[test]
fn quality_overlay_reports_uptime_and_heuristic_patterns() {
    let mut model = telemetry_model();
    // Ten idle minutes before the GPUs start, then steady load.
    model.telemetry.history = (0..240u64)
        .map(|index| TelemetryTickSample {
            at: Some(10_000 + index * 5),
            gpu_util_pct: Some(if index < 60 { 1.0 } else { 95.0 }),
            nodes_reporting: 2,
            nodes_expected: 2,
            ..TelemetryTickSample::default()
        })
        .collect();
    model.overlays.active_overlay = ActiveOverlay::Evidence;
    with_live_findings(&mut model);
    let frame = render_watch_frame(&model, 160, 45);
    assert_frame_fits(&frame, 160, 45);
    let text = canonical_frame_lines(&frame).join("\n");
    assert!(text.contains("Data Quality & Patterns"), "{text}");
    // A live run states its history so far in the finished run's words,
    // with the sampler's interval and the chart resolution apart.
    assert!(
        text.contains("  telemetry uptime 100% · no gaps · nodes 2/2"),
        "{text}"
    );
    assert!(text.contains("  sampled every 5s · charts: "), "{text}");
    assert!(text.contains("charts: one point per "), "{text}");
    assert!(text.contains("Patterns (heuristic, run so far)"));
    assert!(
        text.contains("\u{25b2} Slow GPU start · +0:00\u{2013}+5:00"),
        "{text}"
    );
    assert!(!text.to_lowercase().contains("coverage"), "{text}");

    // Ticks where one of two nodes reported are unobserved node-time, so
    // the run is never said to have no gaps.
    let mut partial = model.clone();
    for sample in partial.telemetry.history.iter_mut().skip(200) {
        sample.nodes_reporting = 1;
    }
    let text = canonical_frame_lines(&render_watch_frame(&partial, 160, 45)).join("\n");
    assert!(
        text.contains("  telemetry uptime 91% · 1m 40s unobserved · nodes 2/2"),
        "{text}"
    );
    assert!(!text.contains("no gaps"), "{text}");

    let mut quiet = sample_watch_model();
    quiet.overlays.active_overlay = ActiveOverlay::Evidence;
    let text = canonical_frame_lines(&render_watch_frame(&quiet, 120, 30)).join("\n");
    assert!(
        text.contains("needs at least 3 telemetry samples"),
        "{text}"
    );
}

/// Sets the live findings the session would compute from `model`'s history.
fn with_live_findings(model: &mut WatchModel) {
    let origin = live_chart_origin(&model.snapshot, &model.telemetry.history);
    model.telemetry.live_findings = live_pattern_findings(
        &model.telemetry.history,
        model
            .telemetry
            .current
            .as_ref()
            .and_then(|t| t.interval_seconds),
        origin,
        &[],
    );
}

/// Writes `rows` as the `metrics/gpu.jsonl` of a local job under `root` and
/// returns the telemetry history `watch` seeds from it: the sampler-file
/// reader's ticks, folded into the whole-run history.
fn seeded_gpu_history(root: &Path, rows: &[serde_json::Value]) -> Vec<TelemetryTickSample> {
    let record = write_local_watch_job(root, "RUNNING", None);
    let metrics_dir = runtime_job_root_for_record(&record).join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let lines: String = rows.iter().map(|row| format!("{row}\n")).collect();
    fs::write(metrics_dir.join("gpu.jsonl"), lines).expect("gpu.jsonl");
    let mut history = Vec::new();
    for sample in SamplerTail::new(record).poll(true) {
        push_telemetry_sample(&mut history, sample);
    }
    history
}

#[test]
fn quality_overlay_names_the_lagging_gpu_by_node_and_index_and_never_by_uuid() {
    // Two nodes of four GPUs as the sampler writes them, with an index and
    // a UUID in every row. GPU 2 of the second node lags.
    let mut rows = Vec::new();
    for tick in 0..24_u64 {
        let at = format!("2026-01-10T10:{:02}:{:02}Z", tick * 5 / 60, tick * 5 % 60);
        for (node_number, node) in ["haicn0301", "haicn0302"].into_iter().enumerate() {
            for index in 0..4_u64 {
                let lagging = node == "haicn0302" && index == 2;
                rows.push(serde_json::json!({
                    "sampled_at": at,
                    "node": node,
                    "index": index.to_string(),
                    "uuid": format!("GPU-{node_number}{index}3c2a1b-7f4e-4d6a-9b1c-0a1b2c3d4e5f"),
                    "utilization_gpu": if lagging { "58" } else { "89" },
                }));
            }
        }
    }
    let tmp = tempfile::tempdir().expect("tmpdir");
    let history = seeded_gpu_history(tmp.path(), &rows);
    assert_eq!(history.len(), 24);
    // The shared key (the UUID) identifies the device; people read its
    // display name.
    assert_eq!(
        history[0].devices[6],
        TickDevice {
            node: "haicn0302".into(),
            device: "GPU-123c2a1b-7f4e-4d6a-9b1c-0a1b2c3d4e5f".into(),
            name: "GPU 2".into(),
            index: Some(2),
            util_pct: 58.0,
        }
    );

    let mut model = telemetry_model();
    model.telemetry.history = history;
    model.overlays.active_overlay = ActiveOverlay::Evidence;
    with_live_findings(&mut model);
    let frame = render_watch_frame(&model, 160, 45);
    assert_frame_fits(&frame, 160, 45);
    let lines = canonical_frame_lines(&frame);
    let title = lines
        .iter()
        .position(|line| line.contains("Uneven GPU utilization"))
        .unwrap_or_else(|| panic!("no uneven-utilization finding in\n{}", lines.join("\n")));
    // With room to spare the full summary wraps under its title.
    let top = anchor_line(&lines, " Data Quality & Patterns ");
    let summary = (title + 1 - top..lines.len() - top)
        .map(|offset| boxed_line(&lines, top, offset))
        .take_while(|line| !line.is_empty() && !line.starts_with('\u{25b2}'))
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        summary.starts_with("haicn0302 GPU 2 averages 58%, 31 pp below the median GPU (89%)"),
        "{summary}"
    );
    assert!(!summary.contains("GPU-"), "{summary}");
    assert!(!summary.contains("haicn0302/"), "{summary}");

    // At 80 columns the finding takes its one-line form.
    let narrow = canonical_frame_lines(&render_watch_frame(&model, 80, 40)).join("\n");
    assert!(
        narrow.contains("haicn0302 GPU 2 runs 31 pp below median"),
        "{narrow}"
    );
}

#[test]
fn tick_devices_take_the_shared_key_and_name_and_live_refreshes_add_no_devices() {
    let row = |fields: serde_json::Value| {
        let mut row = serde_json::json!({
            "sampled_at": "2026-01-10T10:00:00Z", "node": "n1", "utilization_gpu": "80",
        });
        row.as_object_mut()
            .expect("object")
            .extend(fields.as_object().expect("object").clone());
        row
    };
    let tmp = tempfile::tempdir().expect("tmpdir");
    let history = seeded_gpu_history(
        tmp.path(),
        &[
            row(serde_json::json!({ "uuid": "GPU-5d3c2a1b-7f4e-4d6a-9b1c-0a1b2c3d4e5f" })),
            // Neither an index nor a UUID: the shared key `gpu:0`.
            row(serde_json::json!({})),
            row(serde_json::json!({ "index": "10", "uuid": "GPU-0a1b2c3d" })),
        ],
    );
    assert_eq!(history.len(), 1);
    let named: Vec<(&str, &str, Option<u64>)> = history[0]
        .devices
        .iter()
        .map(|device| (device.device.as_str(), device.name.as_str(), device.index))
        .collect();
    assert_eq!(
        named,
        [
            (
                "GPU-5d3c2a1b-7f4e-4d6a-9b1c-0a1b2c3d4e5f",
                "GPU-5d3c2a1b-7f4e-4d6a-9b1c-0a1b2c3d4e5f",
                None
            ),
            ("gpu:0", "GPU 0", None),
            ("GPU-0a1b2c3d", "GPU 10", Some(10)),
        ]
    );
    // Merging buckets keeps each device's name.
    assert_eq!(
        merge_tick_samples(&history[0], &history[0]).devices,
        history[0].devices
    );

    // A live refresh carries one mean per node, which is no single GPU: it
    // adds no device to the history.
    let live = WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        ..WatchTelemetry::default()
    }
    .to_tick_sample();
    assert!(live.devices.is_empty(), "{:?}", live.devices);
}

#[test]
fn seeded_history_and_live_refreshes_name_a_real_gpu_and_never_all_gpus() {
    // Sampler rows for two nodes of four GPUs; GPU 2 of the second node
    // lags. Live refreshes (per-node means from `sstat`-era stats) arrive
    // in between, as they do while the watch runs.
    let mut rows = Vec::new();
    for tick in 0..24_u64 {
        let at = format!("2026-01-10T10:{:02}:{:02}Z", tick * 5 / 60, tick * 5 % 60);
        for node in ["haicn0301", "haicn0302"] {
            for index in 0..4_u64 {
                let lagging = node == "haicn0302" && index == 2;
                rows.push(serde_json::json!({
                    "sampled_at": at,
                    "node": node,
                    "index": index.to_string(),
                    "utilization_gpu": if lagging { "40" } else { "90" },
                }));
            }
        }
    }
    let tmp = tempfile::tempdir().expect("tmpdir");
    let mut history = seeded_gpu_history(tmp.path(), &rows);
    let first = history[0].at.expect("first tick");
    let refresh = WatchTelemetry {
        gpu_nodes: vec![
            GpuNodeSummary {
                avg_utilization_gpu: Some(90.0),
                ..gpu_nodes()[0].clone()
            },
            GpuNodeSummary {
                node: Some("haicn0302".into()),
                avg_utilization_gpu: Some(77.5),
                ..gpu_nodes()[1].clone()
            },
        ],
        ..WatchTelemetry::default()
    };
    for offset in 1..=6_u64 {
        let mut sample = refresh.to_tick_sample();
        sample.at = Some(first + 120 + offset * 5);
        push_telemetry_sample(&mut history, sample);
    }
    let findings = live_pattern_findings(&history, Some(5), Some(first), &[]);
    let uneven = findings
        .iter()
        .find(|finding| finding.id == "gpu_imbalance")
        .unwrap_or_else(|| panic!("no uneven-GPU finding in {findings:#?}"));
    assert!(
        uneven.summary.contains("haicn0302 GPU 2"),
        "{}",
        uneven.summary
    );
    for finding in &findings {
        assert!(!finding.summary.contains("all GPUs"), "{}", finding.summary);
        assert!(
            !finding.short_summary.contains("all GPUs"),
            "{}",
            finding.short_summary
        );
    }
}

#[test]
fn narrow_footers_keep_quit_visible_and_drop_keycaps_by_priority() {
    let model = sample_watch_model();
    let footer = |width: usize| {
        canonical_frame_lines(&render_watch_frame(&model, width, 24))
            .last()
            .cloned()
            .unwrap_or_default()
    };
    let at_80 = footer(80);
    assert!(
        at_80.starts_with("↑↓ svc  Tab pane  D dag  F files"),
        "{at_80}"
    );
    assert!(at_80.ends_with("? help  q detach"), "{at_80}");
    let at_40 = footer(40);
    assert!(at_40.starts_with("↑↓ svc  Tab pane"), "{at_40}");
    assert!(at_40.ends_with("? help  q detach"), "{at_40}");
    // Too narrow to pin anything: quit comes first so it is never cut off.
    let at_30 = footer(30);
    assert!(at_30.starts_with("q detach  Tab pane  ? help"), "{at_30}");
}

#[cfg(unix)]
#[test]
fn hangup_terminate_and_a_closed_terminal_end_the_watch_with_their_exit_status() {
    assert_eq!(exit_status_for_signal(libc::SIGHUP), Some(129));
    assert_eq!(exit_status_for_signal(libc::SIGTERM), Some(143));
    // SIGINT keeps its own path: it is re-raised, it has no status here.
    assert_eq!(exit_status_for_signal(libc::SIGINT), None);

    let pending = |signum: libc::c_int| signal_bit(signum);
    assert_eq!(exit_request(0, false), None);
    assert_eq!(exit_request(pending(libc::SIGINT), false), None);
    assert_eq!(
        exit_request(pending(libc::SIGTERM), false),
        Some(libc::SIGTERM)
    );
    assert_eq!(
        exit_request(pending(libc::SIGHUP), false),
        Some(libc::SIGHUP)
    );
    // A terminal that hung up counts as SIGHUP, and a pending signal keeps
    // its own status.
    assert_eq!(exit_request(0, true), Some(libc::SIGHUP));
    assert_eq!(
        exit_request(pending(libc::SIGINT), true),
        Some(libc::SIGHUP)
    );
    assert_eq!(
        exit_request(pending(libc::SIGTERM), true),
        Some(libc::SIGTERM)
    );
    // Bitmask: SIGINT + SIGTERM never drops SIGTERM, and clearing SIGINT
    // leaves SIGTERM intact.
    let combined = pending(libc::SIGINT) | pending(libc::SIGTERM);
    assert_eq!(exit_request(combined, false), Some(libc::SIGTERM));
    assert_eq!(
        signal_from_mask(clear_interrupt_bit(combined)),
        Some(libc::SIGTERM)
    );
    assert_eq!(clear_interrupt_bit(pending(libc::SIGINT)), 0);
}

#[test]
fn sampler_tail_hands_out_each_complete_tick_once_and_restarts_on_truncation_and_requeue() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let job_root = runtime_job_root_for_record(&record);
    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let gpu = |second: u64, util: u32| {
        format!(
            "{{\"sampled_at\":\"2026-12-10T10:00:{second:02}Z\",\"node\":\"n1\",\"index\":\"0\",\"utilization_gpu\":\"{util}\"}}\n"
        )
    };
    let coverage = |second: u64| {
        format!(
            "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1}}\n",
            start + second
        )
    };
    let ticks = |samples: Vec<TelemetryTickSample>| {
        samples
            .iter()
            .map(|sample| (sample.at.unwrap_or(0) - start, sample.gpu_util_pct))
            .collect::<Vec<_>>()
    };
    let append = |path: &Path, text: &str| {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(path)
            .expect("open for append");
        std::io::Write::write_all(&mut file, text.as_bytes()).expect("append");
    };

    // Tick 0 is complete; the data row of tick 5 is still being written.
    let first = job_root.join("attempts").join("0").join("metrics");
    fs::create_dir_all(&first).expect("attempt 0 metrics");
    let partial = gpu(5, 60);
    fs::write(
        first.join("gpu.jsonl"),
        format!("{}{}", gpu(0, 50), partial.trim_end()),
    )
    .expect("gpu.jsonl");
    fs::write(first.join("coverage.jsonl"), coverage(0)).expect("coverage.jsonl");
    let mut tail = SamplerTail::new(record.clone());
    assert_eq!(ticks(tail.poll(false)), [(0, Some(50.0))]);

    // The unterminated line was not consumed: once it ends and its coverage
    // row follows, tick 5 is handed out, and only once.
    append(&first.join("gpu.jsonl"), "\n");
    append(&first.join("coverage.jsonl"), &coverage(5));
    assert_eq!(ticks(tail.poll(false)), [(5, Some(60.0))]);
    assert!(tail.poll(false).is_empty());

    // A truncated file starts the reader over; ticks already handed out stay
    // handed out.
    fs::write(first.join("gpu.jsonl"), gpu(10, 70)).expect("truncated gpu.jsonl");
    fs::write(first.join("coverage.jsonl"), coverage(10)).expect("truncated coverage.jsonl");
    assert_eq!(ticks(tail.poll(false)), [(10, Some(70.0))]);

    // A requeue attempt writes into its own directory: the reader follows
    // it and skips rows of ticks it already handed out.
    let second = job_root.join("attempts").join("1").join("metrics");
    fs::create_dir_all(&second).expect("attempt 1 metrics");
    fs::write(
        second.join("gpu.jsonl"),
        format!("{}{}", gpu(5, 99), gpu(15, 80)),
    )
    .expect("gpu.jsonl");
    fs::write(
        second.join("coverage.jsonl"),
        format!("{}{}", coverage(5), coverage(15)),
    )
    .expect("coverage.jsonl");
    assert_eq!(ticks(tail.poll(false)), [(15, Some(80.0))]);
    assert!(tail.poll(true).is_empty());
}

#[test]
fn sampler_tail_summarizes_gpu_nodes_for_the_newest_tick_of_a_poll_only() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let metrics = runtime_job_root_for_record(&record)
        .join("attempts")
        .join("0")
        .join("metrics");
    fs::create_dir_all(&metrics).expect("metrics");
    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let (mut gpu, mut coverage) = (String::new(), String::new());
    for (second, util) in [(0u64, 50u32), (5, 60)] {
        for (node, index) in [("n1", "0"), ("n1", "1"), ("n2", "0")] {
            gpu.push_str(&format!(
                "{{\"sampled_at\":\"2026-12-10T10:00:{second:02}Z\",\"node\":\"{node}\",\"index\":\"{index}\",\"utilization_gpu\":\"{util}\",\"memory_used_mib\":\"1000\",\"memory_total_mib\":\"80000\",\"power_draw_w\":\"200\"}}\n"
            ));
        }
        coverage.push_str(&format!(
            "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2}}\n",
            start + second
        ));
    }
    fs::write(metrics.join("gpu.jsonl"), gpu).expect("gpu.jsonl");
    fs::write(metrics.join("coverage.jsonl"), coverage).expect("coverage.jsonl");

    let ticks = SamplerTail::new(record).poll(false);
    assert_eq!(ticks.len(), 2);
    assert!(ticks[0].gpu_nodes.is_empty(), "only the newest tick");
    let nodes = ticks[1]
        .gpu_nodes
        .iter()
        .map(|node| {
            (
                node.node.as_deref(),
                node.gpu_count,
                node.avg_utilization_gpu,
                node.power_draw_w,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        nodes,
        [
            (Some("n1"), 2, Some(60.0), Some(400.0)),
            (Some("n2"), 1, Some(60.0), Some(200.0)),
        ]
    );
}

#[test]
fn t_cycles_the_telemetry_window_and_the_panel_title_and_ruler_name_it() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // Each press moves on and says where it is.
    for (presses, label) in [(1, "last 15 min"), (2, "last 5 min"), (3, "whole run")] {
        let run = WatchHarness::new(local_snapshot(tmpdir.path())).run(vec![
            normal(
                WatchKey::CycleTelemetryWindow
            );
            presses
        ]);
        let notice = format!("telemetry window: {label}");
        assert!(
            run.last_frame().iter().any(|line| line.contains(&notice)),
            "{notice}: {:#?}",
            run.last_frame()
        );
    }

    let mut model = telemetry_model();
    model.now = 10_450;
    let title_and_ruler = |model: &WatchModel| {
        let lines = canonical_frame_lines(&render_watch_frame(model, 120, 30));
        let title = lines[anchor_line(&lines, " Telemetry ")].clone();
        let ruler = panel_cells(&lines[anchor_line(&lines, "now · p95 · peak")])[0].clone();
        (title, ruler.trim_end().to_string())
    };
    let (title, ruler) = title_and_ruler(&model);
    assert!(title.contains("Telemetry · whole run · "), "{title}");
    assert!(ruler.contains("+0:00"), "{ruler}");
    // A window counts back from now; the run so far is shorter than 15 min.
    model.telemetry.window = TelemetryWindow::Last15Min;
    let (title, ruler) = title_and_ruler(&model);
    assert!(title.contains("Telemetry · last 15 min · "), "{title}");
    assert!(
        ruler.contains(" -7:30") && ruler.ends_with("now"),
        "{ruler}"
    );
    model.telemetry.window = TelemetryWindow::Last5Min;
    let (title, ruler) = title_and_ruler(&model);
    assert!(title.contains("Telemetry · last 5 min · "), "{title}");
    assert!(
        ruler.contains(" -5:00") && ruler.ends_with("now"),
        "{ruler}"
    );
}

#[test]
fn node_columns_keep_the_end_of_long_node_names() {
    assert_eq!(node_column_width(["n1"].into_iter()), NODE_COLUMN_MIN_WIDTH);
    assert_eq!(NODE_COLUMN_MAX_WIDTH, 14);
    assert_eq!(node_column_width(["haicore-gpu-node-0312"].into_iter()), 14);
    let mut model = sample_watch_model();
    model.snapshot.services[0].nodelist = Some("haicore-gpu-node-0312".into());
    let text = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    // The distinguishing tail survives, the shared prefix goes.
    assert!(text.contains("\u{2026}gpu-node-0312"), "{text}");
}

#[test]
fn services_waiting_on_a_dependency_read_wait_in_rows_detail_and_counts() {
    let mut model = graph_model();
    // db runs but is not healthy yet; api needs it healthy and worker needs
    // api started, so neither has been launched.
    {
        let db = &mut model.snapshot.services[0];
        db.status = Some("starting".into());
        db.healthy = None;
        db.ready_at = None;
    }
    for service in &mut model.snapshot.services[1..] {
        service.status = Some("starting".into());
        service.started_at = None;
        service.ready_at = None;
        service.launcher_pid = None;
        service.healthy = None;
        service.last_exit_code = None;
        service.finished_at = None;
        service.completed_successfully = None;
    }
    let lines = canonical_frame_lines(&render_watch_frame(&model, 160, 40));
    let text = lines.join("\n");
    // A waiting service is never also counted as starting.
    assert!(
        text.contains("1 of 3 starting: db · api waiting for db (+1 more waiting)"),
        "{text}"
    );
    let row = |name: &str| {
        lines
            .iter()
            .filter(|line| line.starts_with("| "))
            .map(|line| panel_cells(line)[0].clone())
            .find(|cell| {
                cell.chars().nth(1).is_some_and(|ch| ch.is_ascii_digit())
                    && cell.contains(&format!(" {name} "))
            })
            .unwrap_or_default()
    };
    assert!(row("db").contains("START"), "{}", row("db"));
    assert!(row("api").contains("WAIT"), "{}", row("api"));
    assert!(row("worker").contains("WAIT"), "{}", row("worker"));
    // The counts read the same labels as the rows.
    let frame_model = WatchFrameModel::from(&model);
    assert_eq!(
        factual_service_counts(&frame_model, &Glyphs::for_style(&model.style)),
        "\u{2713} 1 starting · 2 waiting"
    );

    // The detail under the table and the full-screen detail say what for.
    model.selected_index = 1;
    let text = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    assert!(text.contains("needs  waiting for db"), "{text}");
    model.overlays.body_view = BodyView::ServiceDetail;
    let text = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    assert!(text.contains("[ api ]  WAIT"), "{text}");
    assert!(text.contains("status      waiting for db"), "{text}");
}

#[test]
fn cpu_only_jobs_chart_cpu_per_node_and_no_gpu_rows() {
    let mut model = sample_watch_model();
    model.telemetry.gpu_requested = Some(false);
    model.telemetry.current = Some(WatchTelemetry {
        interval_seconds: Some(5),
        expected_nodes: 2,
        cpu_util_pct: Some(40.0),
        ..WatchTelemetry::default()
    });
    model.telemetry.history = (0..60u64)
        .map(|index| TelemetryTickSample {
            at: Some(10_000 + index * 5),
            cpu_util_pct: Some(40.0),
            cpu_nodes: vec![("devn01".into(), 30.0), ("devn02".into(), 50.0)],
            nodes_reporting: 2,
            nodes_expected: 2,
            ..TelemetryTickSample::default()
        })
        .collect();
    model.now = 10_300;
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let cpu = panel_cells(&lines[anchor_line(&lines, "CPU %  ")])[0].clone();
    assert!(cpu.contains("40% · 40% · 40%"), "{cpu}");
    let first = panel_cells(&lines[anchor_line(&lines, "devn01 ")])[0].clone();
    assert!(first.contains("30% · 30% · 30%"), "{first}");
    anchor_line(&lines, "devn02 ");
    anchor_line(&lines, "NODES  ");
    let text = lines.join("\n");
    for absent in ["GPU %", "VRAM ", "POWER ", "GPU per node"] {
        assert!(
            !text.contains(absent),
            "{absent} in a CPU-only frame:\n{text}"
        );
    }
}

#[test]
fn statistics_column_grows_to_its_widest_entry_instead_of_cutting_it() {
    let mut model = telemetry_model();
    for (index, sample) in model.telemetry.history.iter_mut().enumerate() {
        if sample.gpu_util_pct.is_some() {
            sample.power_w = Some(2_500.0 + index as f64);
            sample.power_limit_w = Some(5_600.0);
        }
    }
    let observed = model
        .telemetry
        .history
        .iter()
        .filter_map(|sample| sample.power_w)
        .collect::<Vec<_>>();
    let p95 = percentile_linear(&observed, 95.0).expect("p95");
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let power = panel_cells(&lines[anchor_line(&lines, "POWER  ")])[0].clone();
    assert!(
        power.contains(&format!("2589W · {p95:.0}W · 2589W ")),
        "{power}"
    );
    assert!(!power.contains('\u{2026}'), "{power}");
}

#[test]
fn walltime_past_the_limit_says_by_how_much_and_never_zero_left() {
    let mut model = sample_watch_model();
    model.walltime_progress = Some(WalltimeProgress {
        original: "00:10:00".into(),
        elapsed_seconds: 600,
        total_seconds: 600,
        remaining_seconds: 0,
    });
    model.snapshot.job_started_at_unix = Some(1_000);
    model.now = 1_000 + 600 + 125;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(
        lines[1].starts_with("WALL ▄▄▄▄▄▄▄▄ 100% · over by 2m 05s"),
        "{}",
        lines[1]
    );
    // Full chrome already renders the overrun gauge on Row 1, so Row 2 does
    // not repeat it (keeping telemetry warnings & service counts visible).
    assert!(
        !lines[2].contains("walltime 100%"),
        "full chrome should not duplicate overrun walltime on row 2: {}",
        lines[2]
    );
    let text = lines.join("\n");
    assert!(
        !text.contains("00:00:00 left") && !text.contains("0s left"),
        "{text}"
    );
    // Compact chrome (< 12 rows, no Row 1 gauge) still surfaces the overrun
    // warning on the attention row.
    let compact = canonical_frame_lines(&render_watch_frame(&model, 120, 10));
    assert!(
        compact[1].contains("walltime 100% · over the limit by 2m 05s"),
        "{}",
        compact[1]
    );
}

#[test]
fn a_recovered_telemetry_gap_warns_only_once_the_run_is_over() {
    let summary = |observed: u32, currently_degraded: bool| CollectorCoverageSummary {
        collector: "gpu".into(),
        coverage: CollectorCoverage {
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 2,
            observed_nodes: observed,
            degraded: true,
            currently_degraded: Some(currently_degraded),
            degraded_ticks: Some(27),
            reason: None,
        },
    };
    // Recovered: no current problem while the job runs, the full warning
    // once it is over.
    let recovered = [summary(2, false)];
    assert!(collector_warnings(&recovered, true).is_empty());
    let finished = collector_warnings(&recovered, false);
    assert_eq!(finished.len(), 1, "{finished:?}");
    assert!(finished[0].contains("interrupted earlier"), "{finished:?}");
    // Incomplete right now: warned while running, too.
    let incomplete = [summary(1, true)];
    let live = collector_warnings(&incomplete, true);
    assert_eq!(live.len(), 1, "{live:?}");
    for warning in live.iter().chain(&finished) {
        assert!(!warning.to_lowercase().contains("coverage"), "{warning}");
    }
}
