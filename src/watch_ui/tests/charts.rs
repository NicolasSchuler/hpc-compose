//! Whole-run telemetry history, resampling, and telemetry panel tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// Whole-run telemetry history and the telemetry panel
// ---------------------------------------------------------------------------

#[test]
fn history_keeps_whole_runs_in_uniform_buckets_without_hiding_gaps() {
    // A re-delivered tick replaces the newest raw bucket.
    let mut history = Vec::new();
    push_telemetry_sample(&mut history, tick(1_000, Some(10.0)));
    push_telemetry_sample(&mut history, tick(1_000, Some(20.0)));
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].gpu_util_pct, Some(20.0));

    // 1000 ticks every 5 s, each delivered twice, with a 20 s gap.
    let mut history = Vec::new();
    for index in 0..1_000u64 {
        let gap = (100..104).contains(&index);
        let util = if index < 500 { 20.0 } else { 80.0 };
        for _ in 0..2 {
            push_telemetry_sample(
                &mut history,
                tick(1_000 + index * 5, (!gap).then_some(util)),
            );
        }
    }
    assert!(history.len() <= TELEMETRY_RING_CAPACITY);
    assert_eq!(history[0].at, Some(1_000), "the start of the run is kept");
    let bucket = history[0].tick_count();
    assert_eq!(bucket, 8);
    assert!(
        history.iter().all(|sample| sample.tick_count() == bucket),
        "every bucket spans the same number of ticks"
    );
    assert_eq!(
        history
            .iter()
            .map(TelemetryTickSample::tick_count)
            .sum::<u32>(),
        1_000,
        "re-delivered ticks are never counted twice"
    );
    assert_eq!(
        history
            .iter()
            .map(TelemetryTickSample::gap_tick_count)
            .sum::<u32>(),
        4
    );
    let interval = telemetry_history_interval(&history, Some(5));
    assert_eq!(interval, 40);
    // Merging the gap into a bucket with readings does not hide it.
    let (uptime, gap) = live_uptime(&history, interval)
        .map(|uptime| (uptime.percent, uptime.missing_seconds))
        .expect("uptime");
    assert!((uptime - 99.6).abs() < 1e-9, "{uptime}");
    assert_eq!(gap, 20);
    // Readings are weighted by observed ticks, so the halves stay apart.
    assert_eq!(history[0].gpu_util_pct, Some(20.0));
    assert_eq!(
        history[12].gpu_util_pct,
        Some(20.0),
        "gap ticks carry no weight"
    );
    assert_eq!(
        history.last().and_then(|sample| sample.gpu_util_pct),
        Some(80.0)
    );
}

#[test]
fn telemetry_uptime_counts_pauses_between_buckets() {
    let history = vec![
        tick(0, Some(1.0)),
        tick(5, Some(1.0)),
        // The sampler stopped for 30 s.
        tick(40, Some(1.0)),
        tick(45, None),
    ];
    let interval = telemetry_history_interval(&history, None);
    assert_eq!(interval, 5);
    // Span 50 s: 30 s pause plus one 5 s gap tick are missing.
    let (uptime, gap) = live_uptime(&history, interval)
        .map(|uptime| (uptime.percent, uptime.missing_seconds))
        .expect("uptime");
    assert!((uptime - 30.0).abs() < 1e-9, "{uptime}");
    assert_eq!(gap, 35);
    assert_eq!(live_uptime(&[], 5), None);
}

#[test]
fn ticks_with_cpu_but_no_gpu_readings_count_as_not_observed_in_a_gpu_job() {
    // The GPU collector went silent for 20 s while the CPU collector kept
    // reporting. As in the shared run telemetry derivation, a GPU job's
    // uptime and node track go by its GPU samples.
    let mut model = telemetry_model();
    for sample in &mut model.telemetry.history[40..44] {
        sample.cpu_util_pct = Some(40.0);
    }
    let interval = telemetry_history_interval(&model.telemetry.history, Some(5));
    let uptime = live_uptime(&model.telemetry.history, interval).expect("uptime");
    assert_eq!(uptime.largest_gap_seconds, 20);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let nodes_row = &lines[anchor_line(&lines, "NODES  ")];
    assert!(
        panel_cells(nodes_row)[0].contains("2/2 · telemetry uptime 95%"),
        "{nodes_row}"
    );
    let cpu_wave = waveform_of(&lines[anchor_line(&lines, "CPU %  ")]);
    assert!(!cpu_wave.contains('\u{2571}'), "{cpu_wave}");
    let track = waveform_of(nodes_row);
    assert!(track.contains('\u{2571}'), "{track}");

    // A job without GPU readings goes by its CPU samples instead.
    let mut cpu_only = model.telemetry.history.clone();
    for sample in &mut cpu_only {
        sample.gpu_util_pct = None;
    }
    let uptime = live_uptime(&cpu_only, interval).expect("uptime");
    assert_eq!(uptime.largest_gap_seconds, 0);
    assert!(uptime.percent > 99.0, "{}", uptime.percent);
}

#[test]
fn telemetry_panel_plots_whole_run_waveforms_node_track_and_ruler() {
    let model = telemetry_model();
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let title = anchor_line(&lines, " Telemetry ");
    // The title states the window and the chart resolution; the right
    // border carries the legend.
    assert!(
        lines[title].starts_with("\u{256d}\u{2500} Telemetry · whole run · 6s per column \u{2500}"),
        "{}",
        lines[title]
    );
    assert!(
        lines[title].ends_with(" \u{2571} not observed · \u{2592} partial \u{2500}\u{256e}"),
        "{}",
        lines[title]
    );
    let gpu_row = &lines[anchor_line(&lines, "GPU %  ")];
    assert!(
        panel_cells(gpu_row)[0].starts_with("GPU %  ▄▄▄▄▄▄▄▄▄░ 90% · 90% · 90%  "),
        "{gpu_row}"
    );
    // Resampled to the full plot width, left-aligned, never padded with
    // blanks; the gap is hatched.
    let wave = waveform_of(gpu_row);
    assert_eq!(wave.chars().count(), 116 - (6 + 10 + 16 + 3), "{wave}");
    assert!(
        wave.chars()
            .all(|cell| ('\u{2581}'..='\u{2588}').contains(&cell) || cell == '\u{2571}'),
        "{wave}"
    );
    assert!(wave.starts_with(|cell: char| cell != '\u{2571}'));
    assert!(wave.contains('\u{2571}'));
    for label in ["VRAM   ", "POWER  ", "CPU %  "] {
        anchor_line(&lines, label);
    }
    // Nothing recorded for VRAM: its meter is hatched and its statistics
    // are not stated, never zero.
    let vram = panel_cells(&lines[anchor_line(&lines, "VRAM   ")])[0].clone();
    assert!(
        vram.starts_with("VRAM   \u{2571}\u{2571}\u{2571}\u{2571}\u{2571}\u{2571}\u{2571}\u{2571}\u{2571}\u{2571} \u{2014} · \u{2014} · \u{2014}"),
        "{vram}"
    );

    // Uptime is node-time: the 20 s gap and the tick one node missed.
    let nodes = panel_cells(&lines[anchor_line(&lines, "NODES  ")])[0].clone();
    assert!(nodes.contains("2/2 · telemetry uptime 95%"), "{nodes}");
    let track = waveform_of(&lines[anchor_line(&lines, "NODES  ")]);
    assert!(track.contains('\u{2500}') && track.contains('\u{2592}') && track.contains('\u{2571}'));

    let ruler = panel_cells(&lines[anchor_line(&lines, "now · p95 · peak")])[0].clone();
    assert!(
        ruler.contains("+0:00") && ruler.ends_with("+7:30"),
        "{ruler}"
    );

    // ASCII terminals get a ramp waveform and `/` gaps.
    let mut ascii = telemetry_model();
    ascii.style = StyleContext::plain();
    let lines = canonical_frame_lines(&render_watch_frame(&ascii, 120, 30));
    let title = anchor_line(&lines, " Telemetry ");
    assert!(
        lines[title].starts_with("+- Telemetry - whole run - 6s per column -"),
        "{}",
        lines[title]
    );
    let wave = waveform_of(&lines[anchor_line(&lines, "GPU %  ")]);
    assert_eq!(wave.chars().count(), 81);
    assert!(
        wave.chars().all(|cell| "_.:-=+*#/".contains(cell)),
        "{wave}"
    );
    assert!(wave.contains('/'));
}

#[test]
fn telemetry_panel_follows_the_panel_mode_and_terminal_size() {
    let shows = |model: &WatchModel, width: usize, height: usize| {
        canonical_frame_lines(&render_watch_frame(model, width, height))
            .iter()
            .any(|line| line.contains(" Telemetry "))
    };
    let mut model = telemetry_model();
    assert!(shows(&model, 100, 30));
    assert!(!shows(&model, 99, 30), "auto needs 100 columns");
    assert!(!shows(&model, 120, 29), "auto needs 30 rows");
    model.overlays.band_mode = BandMode::On;
    assert!(shows(&model, 60, 20));
    assert!(!shows(&model, 59, 20));
    model.overlays.band_mode = BandMode::Off;
    assert!(!shows(&model, 200, 60));
    // Nothing to plot: no panel.
    let mut empty = sample_watch_model();
    empty.overlays.band_mode = BandMode::On;
    assert!(!shows(&empty, 120, 30));
}

#[test]
fn terminal_attention_row_reports_telemetry_uptime_and_nodes() {
    let mut model = telemetry_model();
    model.snapshot = completed(model.snapshot);
    if let Some(telemetry) = model.telemetry.current.as_mut() {
        telemetry.terminal_summary = Some(WatchTerminalSummary {
            duration_seconds: Some(450),
            uptime_pct: Some(83.0),
            gap_seconds: Some(20),
            ..WatchTerminalSummary::default()
        });
        telemetry.collector_coverages = vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 1,
                observed_nodes: 1,
                degraded: false,
                currently_degraded: None,
                degraded_ticks: None,
                reason: None,
            },
        }];
    }
    let frame = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    assert!(
        frame.contains("telemetry uptime 83% · 20s unobserved · nodes 1/1"),
        "{frame}"
    );
    assert!(!frame.contains("largest gap"), "{frame}");
    assert!(!frame.to_lowercase().contains("coverage"), "{frame}");
    assert!(!frame.contains("COVER"));
}

#[test]
fn archive_session_freezes_time_and_telemetry_at_the_recorded_end_without_a_worker() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmp.path()).expect("canonical tmpdir");
    let record = finished_job_with_telemetry(&root);
    let mut prefs = test_prefs();
    prefs.archive_mode = true;
    prefs.archive_root = Some(root);
    let options = missing_scheduler_options();
    let initial = WatchObservation::load(&record, &prefs, &options).expect("archived observation");
    let finished_at = parse_rfc3339_utc_unix("2026-12-10T10:10:00Z").expect("end");
    assert_eq!(initial.archive_time, Some(finished_at));
    assert_eq!(
        initial
            .telemetry
            .as_ref()
            .and_then(|t| t.sample_age_seconds),
        Some(5)
    );
    assert_eq!(
        initial
            .finished_run
            .as_ref()
            .expect("chart history")
            .t_end_unix,
        finished_at
    );
    assert!(
        WatchWorker::start(&initial.snapshot, &prefs, &options)
            .expect("offline")
            .is_none()
    );
    let mut session = WatchSession::new(
        &record,
        WatchLoopConfig {
            initial,
            initial_service: None,
            lines: 20,
            hold_on_exit: HoldOnExit::Always,
            prefs,
            style: plain_style(),
            service_graph: None,
            jobs: Vec::new(),
            jobs_total: 0,
        },
    )
    .expect("archive session");
    assert_eq!(session.observation_time(), finished_at);
    // Nothing on the cluster is read for an archive: Ctrl-L only redraws.
    assert_eq!(
        session.handle_input(normal(WatchKey::Redraw)),
        InputEffect::Redraw
    );
    assert_eq!(session.observation_time(), finished_at);
}

#[test]
fn live_session_requests_a_refresh_without_accessing_the_scheduler() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    assert_eq!(
        session.handle_input(normal(WatchKey::Redraw)),
        InputEffect::Refresh
    );
}

#[test]
fn finished_run_header_and_overlay_state_the_shared_headline() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    // The run summary only reads files inside the submit directory, so the
    // fixture lives under the resolved path (macOS links /var to /private/var).
    let root = fs::canonicalize(tmp.path()).expect("canonical tmpdir");
    let record = finished_job_with_telemetry(&root);
    let loaded = load_run_telemetry(&record, None).expect("run telemetry");
    let headline = loaded.headline();
    let run = finished_run_from_loaded(&loaded);
    assert_eq!(run.headline, headline);

    let mut model = sample_watch_model();
    model.snapshot = completed(model.snapshot);
    model.snapshot.record = record;
    model.snapshot.record.requested_walltime = Some(RequestedWalltime {
        original: "02:00:00".to_string(),
        seconds: 7_200,
    });
    let (history, recent) = finished_run_history(&run);
    model.telemetry.history = history;
    model.telemetry.recent = recent;
    let gpu = run.gpu_util.clone().expect("gpu utilization");
    let (idle, idle_evidence) = (run.idle_gpu_seconds.expect("idle"), run.idle_evidence);
    model.telemetry.finished = Some(run);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 160, 46));
    let header = &lines[2];
    let uptime = headline.telemetry_uptime_pct.expect("uptime");
    assert!(
        header.contains(&format!("telemetry uptime {}%", floor_percent(uptime))),
        "{header}"
    );
    assert!(
        header.contains(&format!(
            "largest gap {}",
            crate::time_util::format_duration_human(headline.largest_gap_s.round() as u64)
        )),
        "{header}"
    );
    // Ticks 40..58 are missing: 95 s between samples, 90 s beyond one interval.
    assert!(header.contains("largest gap 1m 30s"), "{header}");
    let unobserved = headline.unobserved_seconds.expect("unobserved").round() as u64;
    assert!(
        header.contains(&format!(
            "{} unobserved",
            crate::time_util::format_duration_human(unobserved)
        )),
        "{header}"
    );
    assert!(header.contains("nodes 2/2"), "{header}");

    // The gauges state the run's mean and peak and its totals with their
    // evidence class: a lower bound, since part of the run was not observed.
    let gauges = &lines[1];
    // The limit reads as a limit, never as a bare clock that looks like the
    // time the job took (that is on the summary line).
    assert!(gauges.contains("WALL limit 2h"), "{gauges}");
    assert!(!gauges.contains("02:00:00"), "{gauges}");
    let (mean, peak) = (gpu.mean.expect("mean"), gpu.max.expect("peak"));
    assert!(
        gauges.contains(&format!("mean {mean:.0}% · peak {peak:.0}%")),
        "{gauges}"
    );
    assert_eq!(idle_evidence, AllocationEvidence::LowerBound);
    assert!(
        gauges.contains(&format!(
            "IDLE \u{2265}{}",
            crate::time_util::format_gpu_time(idle)
        )),
        "{gauges}"
    );
    assert!(gauges.contains("ENERGY \u{2265}"), "{gauges}");
    // The panel's whole-run statistics are the shared run summary's.
    let gpu_row = panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0].clone();
    assert!(
        gpu_row.contains(&format!(
            "{mean:.0}% · {:.0}% · {peak:.0}%",
            gpu.p95.expect("p95")
        )),
        "{gpu_row}"
    );

    // The quality overlay states the same numbers, the sampler's interval,
    // and the partial stretch as its own state.
    model.overlays.active_overlay = ActiveOverlay::Evidence;
    let text = canonical_frame_lines(&render_watch_frame(&model, 160, 46)).join("\n");
    let segments = headline_segments(&headline, &Glyphs::for_style(&model.style)).join(" · ");
    assert!(text.contains(&format!("  {segments}")), "{text}");
    assert!(
        text.contains(&format!(
            "  sampled every 5s ({} samples)",
            headline.sample_count
        )),
        "{text}"
    );
    assert!(
        text.contains("Partial telemetry (1 of 2 nodes) · +6:40"),
        "{text}"
    );
    // At 80 columns every statement stays whole.
    let narrow = canonical_frame_lines(&render_watch_frame(&model, 80, 24));
    for segment in headline_segments(&headline, &Glyphs::for_style(&model.style)) {
        assert!(
            narrow.iter().any(|line| line.contains(&segment)),
            "{segment}: {narrow:#?}"
        );
    }
}

#[test]
fn overlay_statements_wrap_between_segments_and_are_never_cut() {
    let g = Glyphs::for_style(&StyleContext::for_test(false, true));
    let segments = [
        "telemetry uptime 97%",
        "largest gap 1m 30s",
        "1m 53s unobserved",
        "nodes 2/2",
    ]
    .map(String::from);
    assert_eq!(
        segment_lines(&segments, " · ", 74, &g),
        [
            "  telemetry uptime 97% · largest gap 1m 30s · 1m 53s unobserved",
            "    nodes 2/2",
        ]
    );
    assert_eq!(
        segment_lines(&segments, " · ", 120, &g),
        ["  telemetry uptime 97% · largest gap 1m 30s · 1m 53s unobserved · nodes 2/2"]
    );
    // A statement wider than a line keeps an ellipsis, never a silent cut.
    let long = segment_lines(&["x".repeat(40)], " · ", 20, &g);
    assert_eq!(long.len(), 1);
    assert!(long[0].ends_with('\u{2026}'), "{long:?}");
}

#[test]
fn gauges_count_devices_exactly_and_hide_an_unlimited_wall_once_final() {
    let mut model = sample_watch_model();
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        expected_nodes: 3,
        ..WatchTelemetry::default()
    });
    let lines = canonical_frame_lines(&render_watch_frame(&model, 160, 30));
    // Two of three nodes reported 6 GPUs: never `≥6×` on a device count.
    assert!(lines[1].contains("GPU 6/9 "), "{}", lines[1]);
    assert!(!lines[1].contains("\u{2265}6"), "{}", lines[1]);

    model.snapshot.record.requested_walltime = None;
    let live = canonical_frame_lines(&render_watch_frame(&model, 160, 30));
    assert!(live[1].starts_with("WALL "), "{}", live[1]);
    model.snapshot = completed(model.snapshot);
    let finished = canonical_frame_lines(&render_watch_frame(&model, 160, 30));
    assert!(!finished[1].contains("WALL"), "{}", finished[1]);
    let mut archive = sample_watch_model();
    archive.archive_mode = true;
    archive.snapshot.record.requested_walltime = None;
    let replay = canonical_frame_lines(&render_watch_frame(&archive, 160, 30));
    assert!(!replay[1].contains("WALL"), "{}", replay[1]);
}

#[test]
fn phase_strip_marks_a_completed_overrun_phase_in_amber() {
    use crate::job::{LivePhaseStrip, LivePhaseStripItem, LivePhaseStripItemState};
    let mut model = sample_watch_model();
    model.snapshot.phase_strip = Some(LivePhaseStrip {
        main_phases: vec![LivePhaseStripItem {
            name: "warmup".into(),
            state: LivePhaseStripItemState::CompletedOverrun,
            iteration: 1,
            expected_count: None,
            elapsed_seconds: Some(90),
            expect_seconds: Some(60),
            warn_after_seconds: None,
        }],
        active_overlays: Vec::new(),
    });
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let strip = &lines[anchor_line(&lines, "PHASE ")];
    assert!(strip.contains("\u{25b2} warmup"), "{strip}");
    model.style = StyleContext::for_test(true, true);
    let frame = render_watch_frame(&model, 120, 30);
    let strip = frame
        .split('\n')
        .find(|line| line.contains("warmup"))
        .expect("phase strip");
    assert!(
        strip.contains("\x1b[33m\u{25b2}") || strip.contains("\x1b[33m\u{25b2} warmup"),
        "{strip:?}"
    );
}
