//! Attention rows, coverage/sampler regressions, and overlay exclusivity tests.

use super::fixtures::*;

#[test]
fn attention_rows_colour_their_glyph_and_keep_the_text_plain() {
    let mut model = sample_watch_model();
    model.style = StyleContext::for_test(true, true);
    model.snapshot.services[1].status = Some("failed".into());
    model.snapshot.services[1].last_exit_code = Some(137);
    let frame = render_watch_frame(&model, 120, 30);
    let row = frame.lines().nth(2).expect("attention row");
    let plain = strip_ansi_for_snapshot(row);
    assert!(
        plain.contains("1 of 2 failing: worker (exit 137)"),
        "{plain}"
    );
    // The glyph carries the colour; the words after it carry none.
    let text_start = row.find("1 of 2 failing").expect("text");
    let text_end = row.find("(exit 137)").expect("text");
    assert!(row[..text_start].contains("\x1b[31m"), "{row:?}");
    assert!(!row[text_start..text_end].contains("\x1b[3"), "{row:?}");

    // Nearly full GPU memory gets a glyph; the numbers stay plain.
    let g = Glyphs::for_style(&model.style);
    let full = memory_usage_text(&model.style, 94, "603/640 GiB", &g);
    assert_eq!(strip_ansi_for_snapshot(&full), "\u{25b2} 603/640 GiB");
    let text_start = full.find("603").expect("text");
    assert!(full[..text_start].contains("\x1b[31m"), "{full:?}");
    assert!(!full[text_start..].contains("\x1b[3"), "{full:?}");
    assert_eq!(
        memory_usage_text(&model.style, 89, "570/640 GiB", &g),
        "570/640 GiB"
    );

    // So does the status line's refresh error.
    model.status.error_banner = Some("state.json is unreadable".into());
    let frame = render_watch_frame(&model, 120, 30);
    let banner = frame
        .lines()
        .find(|line| line.contains("showing last known state"))
        .expect("status line");
    let text_start = banner.find("state.json").expect("text");
    assert!(banner[..text_start].contains("\x1b[31m"), "{banner:?}");
    assert!(!banner[text_start..].contains("\x1b[3"), "{banner:?}");
}

#[test]
fn live_findings_use_the_default_idle_threshold_and_skip_declared_idle_phases() {
    // Ten idle minutes (4% is below the shared default threshold), then load.
    let history = (0..240u64)
        .map(|index| TelemetryTickSample {
            at: Some(10_000 + index * 5),
            gpu_util_pct: Some(if index < 120 { 4.0 } else { 95.0 }),
            nodes_reporting: 1,
            nodes_expected: 1,
            ..TelemetryTickSample::default()
        })
        .collect::<Vec<_>>();
    const { assert!(4.0 < DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT) };
    let ids = |declared: &[PhaseInterval]| {
        live_pattern_findings(&history, Some(5), Some(10_000), declared)
            .into_iter()
            .map(|finding| finding.id)
            .collect::<Vec<_>>()
    };
    assert!(
        ids(&[]).iter().any(|id| id == "startup_idle"),
        "{:?}",
        ids(&[])
    );
    // A phase that declares its GPUs idle (weights loading) is no finding.
    let loading = PhaseInterval {
        name: "stage_weights".into(),
        track: "main".into(),
        start_unix: 10_000,
        end_unix: 10_600,
        expect_idle_gpu: true,
        expect_idle_cpu: false,
    };
    let declared = ids(std::slice::from_ref(&loading));
    assert!(
        !declared.iter().any(|id| id == "startup_idle"),
        "{declared:?}"
    );
}

#[test]
fn whole_run_peaks_stay_exact_after_ticks_are_merged_into_buckets() {
    let raw = |index: u64, util: f64| TelemetryTickSample {
        at: Some(10_000 + index * 5),
        gpu_util_pct: Some(util),
        cpu_util_pct: Some(40.0),
        nodes_reporting: 2,
        nodes_expected: 2,
        ..TelemetryTickSample::default()
    };
    let mut history = Vec::new();
    for index in 0..1_000u64 {
        push_telemetry_sample(
            &mut history,
            raw(index, if index == 333 { 100.0 } else { 20.0 }),
        );
    }
    // The one-tick spike is averaged away in its bucket's mean ...
    assert!(
        history
            .iter()
            .all(|bucket| bucket.gpu_util_pct.is_some_and(|util| util < 100.0))
    );
    let mut model = telemetry_model();
    model.telemetry.history = history;
    model.telemetry.recent = vec![raw(999, 20.0)];
    model.now = 10_000 + 1_000 * 5;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let gpu = panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0].clone();
    // ... but the peak is the tick's, and never below the newest reading.
    assert!(gpu.contains(" 20% · 20% · 100%"), "{gpu}");
}

#[test]
fn live_header_node_rows_and_panel_read_the_same_newest_tick() {
    let mut model = sample_watch_model();
    // The service runs on both nodes, so its detail lists GPU rows for each.
    let selected = model.selected_index;
    model.snapshot.services[selected].nodelist = Some("node[01-02]".into());
    // The last stats refresh, at t=1000: node01 80 %, node02 50 %, so the
    // fleet reads 60 %, 400/1500 W and CPU 55 %.
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        cpu_util_pct: Some(55.0),
        sampled_at: Some(1_000),
        expected_nodes: 2,
        ..WatchTelemetry::default()
    });
    // The newest sampler tick, 5 s later: node01 20 %, node02 38.75 %, so the
    // fleet mean over six GPUs is 32.5 %. Power (900.5 W) and CPU (12.5 %)
    // are halves too: every place must round them alike (`{:.0}` alone
    // rounds halves to even).
    let mut tick_nodes = gpu_nodes();
    tick_nodes[0].avg_utilization_gpu = Some(20.0);
    tick_nodes[0].power_draw_w = Some(300.0);
    tick_nodes[1].avg_utilization_gpu = Some(38.75);
    tick_nodes[1].power_draw_w = Some(600.5);
    let newer = TelemetryTickSample {
        at: Some(1_005),
        gpu_util_pct: Some(32.5),
        vram_pct: Some(4_000.0 * 100.0 / 120_000.0),
        vram_used_mib: Some(4_000.0),
        vram_total_mib: Some(120_000.0),
        power_w: Some(900.5),
        power_limit_w: Some(1_500.0),
        cpu_util_pct: Some(12.5),
        nodes_reporting: 2,
        nodes_expected: 2,
        gpu_nodes: tick_nodes,
        ..TelemetryTickSample::default()
    };
    let frame = |model: &WatchModel| canonical_frame_lines(&render_watch_frame(model, 150, 46));
    let header = |lines: &[String]| {
        lines
            .iter()
            .find(|line| line.starts_with("WALL"))
            .expect("gauge row")
            .clone()
    };
    let node_row = |lines: &[String], node: &str| {
        lines
            .iter()
            .find(|line| line.contains(&format!("{node} ")) && line.contains('×'))
            .unwrap_or_else(|| panic!("{node} row:\n{}", lines.join("\n")))
            .clone()
    };

    // A newer tick with every node reporting: header, node rows and panel
    // all read it.
    model.telemetry.recent = vec![newer.clone()];
    let lines = frame(&model);
    let row = header(&lines);
    assert!(row.contains(" 33% · "), "{row}");
    assert!(row.contains("901/1500W"), "{row}");
    assert!(row.contains("CPU 13%"), "{row}");
    assert!(!row.contains("60%"), "{row}");
    assert!(node_row(&lines, "node01").contains("20%"), "{lines:#?}");
    assert!(node_row(&lines, "node02").contains("39%"), "{lines:#?}");
    assert!(node_row(&lines, "node02").contains("601 W"), "{lines:#?}");
    let panel = &panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0];
    assert!(panel.contains(" 33% · "), "{panel}");
    let panel = &panel_cells(&lines[anchor_line(&lines, "POWER  ")])[0];
    assert!(panel.contains(" 901W · "), "{panel}");
    let panel = &panel_cells(&lines[anchor_line(&lines, "CPU %  ")])[0];
    assert!(panel.contains(" 13% · "), "{panel}");

    // A partial tick has no fleet sums: the frame keeps the refresh for BOTH
    // header and telemetry panel `now`.
    model.telemetry.recent = vec![TelemetryTickSample {
        nodes_reporting: 1,
        degraded_or_missing: true,
        power_w: None,
        vram_used_mib: None,
        ..newer.clone()
    }];
    let lines = frame(&model);
    let row = header(&lines);
    assert!(row.contains(" 60% "), "{row}");
    assert!(row.contains("400/1500W"), "{row}");
    assert!(row.contains("CPU 55%"), "{row}");
    assert!(node_row(&lines, "node02").contains("50%"), "{lines:#?}");
    let panel = &panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0];
    assert!(panel.contains(" 60% · "), "{panel}");

    // An older tick than the refresh: the refresh is the newer reading in both
    // the header and telemetry panel `now`.
    model.telemetry.recent = vec![TelemetryTickSample {
        at: Some(995),
        ..newer.clone()
    }];
    let lines = frame(&model);
    assert!(header(&lines).contains(" 60% "));
    let panel = &panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0];
    assert!(panel.contains(" 60% · "), "{panel}");

    // A tick without per-node rows never wipes the refresh's GPU rows, and
    // header + panel agree on the refresh.
    model.telemetry.recent = vec![TelemetryTickSample {
        gpu_nodes: Vec::new(),
        ..newer
    }];
    let lines = frame(&model);
    assert!(header(&lines).contains(" 60% "));
    assert!(node_row(&lines, "node02").contains("50%"), "{lines:#?}");
    let panel = &panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0];
    assert!(panel.contains(" 60% · "), "{panel}");
}

#[test]
fn collector_reasons_wrap_under_their_status_instead_of_running_off_the_box() {
    let mut model = sample_watch_model();
    model.telemetry.current = Some(WatchTelemetry {
        expected_nodes: 2,
        collector_coverages: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 1,
                degraded: true,
                currently_degraded: Some(true),
                degraded_ticks: Some(654),
                reason: Some("node_timeout: no sample from haicn0215 within 5s".into()),
            },
        }],
        ..WatchTelemetry::default()
    });
    model.overlays.active_overlay = ActiveOverlay::Evidence;
    let frame = render_watch_frame(&model, 80, 24);
    assert_frame_fits(&frame, 80, 24);
    let lines = canonical_frame_lines(&frame);
    let status = anchor_line(&lines, " gpu   ");
    assert!(
        lines[status].contains("incomplete now · nodes 1/2 · 654 degraded ticks"),
        "{}",
        lines[status]
    );
    assert!(!lines[status].contains("node_timeout"), "{}", lines[status]);
    assert!(
        lines[status + 1].contains("node_timeout: no sample from haicn0215"),
        "{}",
        lines.join("\n")
    );
    // At full width the reason stays on the status row.
    let wide = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    assert!(
        wide.contains("654 degraded ticks · node_timeout: no sample from haicn0215 within 5s"),
        "{wide}"
    );
}

#[test]
fn live_cpu_coverage_ignores_an_unavailable_gpu_collector_but_keeps_real_outages() {
    let tmp = tempfile::tempdir().unwrap();
    let record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let metrics = runtime_job_root_for_record(&record).join("attempts/0/metrics");
    fs::create_dir_all(&metrics).unwrap();
    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").unwrap();
    let mut coverage = String::new();
    let mut cpu = Vec::new();
    for offset in [0, 5, 10] {
        for (collector, observed) in [("gpu", 0), ("cpu", 1)] {
            coverage.push_str(&format!(
                "{{\"ts\":{},\"collector\":\"{collector}\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":{observed}}}\n",
                start + offset
            ));
        }
        // A coverage-only positive CPU event must not create a phantom gap.
        if offset < 10 {
            cpu.extend_from_slice(format!(
                "{{\"sampled_at\":\"2026-12-10T10:00:{offset:02}Z\",\"node\":\"n1\",\"cpu_util_pct\":45}}\n"
            ).as_bytes());
        }
        if offset == 0 {
            // Lossy conversion of invalid UTF-8 would turn this into a valid
            // row and contaminate the CPU average.
            cpu.extend_from_slice(b"{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"\xff\",\"cpu_util_pct\":99}\n");
        }
    }
    fs::write(metrics.join("coverage.jsonl"), &coverage).unwrap();
    fs::write(metrics.join("cpu.jsonl"), cpu).unwrap();
    let mut tail = SamplerTail::new(record.clone());
    let ticks = tail.poll(false);
    assert_eq!(ticks.len(), 2);
    assert!(
        ticks
            .iter()
            .all(|t| t.cpu_util_pct == Some(45.0) && !t.is_partial())
    );
    assert_eq!(live_uptime(&ticks, 5).unwrap().percent, 100.0);
    assert!(tail.poll(false).is_empty());

    let collector = |name: &str, observed| CollectorCoverageSummary {
        collector: name.into(),
        coverage: CollectorCoverage {
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 1,
            observed_nodes: observed,
            degraded: observed == 0,
            currently_degraded: None,
            degraded_ticks: None,
            reason: None,
        },
    };
    let mut model = sample_watch_model();
    model.telemetry.history = ticks;
    model.telemetry.current = Some(WatchTelemetry {
        collector_coverages: vec![collector("gpu", 0), collector("cpu", 1)],
        cpu_util_pct: Some(45.0),
        ..WatchTelemetry::default()
    });
    model.snapshot.job_started_at_unix = Some(start);
    model.now = start + 5;
    let nodes = |model: &WatchModel| {
        telemetry_nodes_text(
            &WatchFrameModel::from(model),
            &Glyphs::for_style(&plain_style()),
        )
    };
    assert_eq!(nodes(&model), "1/1 · telemetry uptime 100%");
    assert!(
        !model
            .telemetry
            .current
            .as_ref()
            .unwrap()
            .to_tick_sample()
            .is_partial()
    );

    // The identical CPU stream must not mask a GPU outage in a GPU job.
    fs::write(metrics.join("gpu.jsonl"), "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n1\",\"index\":\"0\",\"utilization_gpu\":\"80\"}\n").unwrap();
    let coverage = coverage.replacen("\"observed_nodes\":0", "\"observed_nodes\":1", 1);
    fs::write(
        metrics.join("coverage.jsonl"),
        coverage
            .lines()
            .take(4)
            .map(|line| format!("{line}\n"))
            .collect::<String>(),
    )
    .unwrap();
    model.telemetry.history = SamplerTail::new(record).poll(false);
    assert_eq!(model.telemetry.history[1].nodes_reporting, 0);
    assert_eq!(nodes(&model), "0/1 · telemetry uptime 50%");
}

#[test]
fn sampler_tail_coalesces_staggered_ticks_skips_phantom_coverage_and_bounds_lag() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let metrics = runtime_job_root_for_record(&record)
        .join("attempts")
        .join("0")
        .join("metrics");
    fs::create_dir_all(&metrics).expect("metrics");
    fs::write(
        metrics.join("meta.json"),
        r#"{"interval_seconds":5,"collectors":[]}"#,
    )
    .expect("meta.json");

    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let ts_str = |offset: u64| format!("2026-12-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
    let gpu_line = |offset: u64, node: &str, util: u32| {
        format!(
            "{{\"sampled_at\":\"{}\",\"node\":\"{node}\",\"index\":\"0\",\"utilization_gpu\":\"{util}\"}}\n",
            ts_str(offset)
        )
    };
    let cpu_line = |offset: u64, node: &str, util: f64| {
        format!(
            "{{\"sampled_at\":\"{}\",\"node\":\"{node}\",\"cpu_util_pct\":{util}}}\n",
            ts_str(offset)
        )
    };
    let cov_line = |offset: u64, collector: &str, obs: u32, exp: u32| {
        format!(
            "{{\"ts\":{},\"collector\":\"{collector}\",\"scope\":\"allocation\",\"expected_nodes\":{exp},\"observed_nodes\":{obs}}}\n",
            start + offset
        )
    };

    // Cycle 0: GPU at t=0 (staggered across n1 at t=0, n2 at t=1), CPU at t=1,
    // coverage at t=2 (within interval/2 = 2s).
    // Stray coverage-only row at t=8 with observed_nodes=2 (must NOT emit a gap).
    // Real outage at t=15 with observed_nodes=0 (MUST emit a gap tick).
    // Stalled coverage: GPU rows at t=20 and t=35 with no coverage -> lag > 2*5=10s
    // forces t=20 to emit as incomplete rather than pinning pending indefinitely.
    fs::write(
        metrics.join("gpu.jsonl"),
        format!(
            "{}{}{}{}",
            gpu_line(0, "n1", 40),
            gpu_line(1, "n2", 60),
            gpu_line(20, "n1", 70),
            gpu_line(35, "n1", 80),
        ),
    )
    .expect("gpu.jsonl");
    fs::write(
        metrics.join("cpu.jsonl"),
        format!("{}{}", cpu_line(1, "n1", 30.0), cpu_line(1, "n2", 50.0)),
    )
    .expect("cpu.jsonl");
    fs::write(
        metrics.join("coverage.jsonl"),
        format!(
            "{}{}{}{}{}{}",
            cov_line(2, "gpu", 2, 2),
            cov_line(2, "cpu", 2, 2),
            cov_line(8, "gpu", 2, 2),
            cov_line(8, "cpu", 2, 2),
            cov_line(15, "gpu", 0, 2),
            cov_line(15, "cpu", 0, 2),
        ),
    )
    .expect("coverage.jsonl");

    let mut tail = SamplerTail::new(record);
    let emitted = tail.poll(false);
    let offsets: Vec<u64> = emitted
        .iter()
        .map(|sample| sample.at.expect("ts") - start)
        .collect();
    // t=0 coalesced, t=8 phantom skipped, t=15 outage emitted, t=20 emitted via lag bound.
    assert_eq!(offsets, vec![0, 15, 20], "{emitted:#?}");
    assert_eq!(emitted[0].gpu_util_pct, Some(50.0));
    assert_eq!(emitted[0].cpu_util_pct, Some(40.0));
    assert_eq!(emitted[0].nodes_reporting, 2);
    assert_eq!(emitted[0].nodes_expected, 2);
    assert!(!emitted[0].degraded_or_missing);

    assert!(emitted[1].is_gap(), "t=15 observed_nodes=0 must be a gap");
    assert_eq!(emitted[1].nodes_reporting, 0);
    assert_eq!(emitted[1].nodes_expected, 2);

    assert_eq!(emitted[2].gpu_util_pct, Some(70.0));
    assert!(
        emitted[2].degraded_or_missing,
        "lag-emitted tick without coverage must be marked incomplete"
    );
    assert_eq!(emitted[2].nodes_expected, 2);
}

#[test]
fn sampler_tail_flush_does_not_advance_last_emitted_past_unread_chunks() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmp.path(), "COMPLETED", None);
    let mut tail = SamplerTail::new(record);
    tail.gap_state.interval_seconds = 5;
    tail.collectors.insert("gpu".into());
    // Simulate a small coverage file already at EOF (ts=1020) while a >16 MiB
    // gpu.jsonl only finished its first chunk up to ts=1005 (`at_end = false`).
    tail.coverage.at_end = true;
    tail.coverage.newest_ts = Some(1020);
    tail.cpu.at_end = true;
    tail.gpu.at_end = false;
    tail.gpu.newest_ts = Some(1005);

    tail.pending
        .entry(1000)
        .or_default()
        .coverage
        .insert("gpu".into(), (1, 1));
    let gpu_row: GpuDeviceSampleRow = serde_json::from_str(
        r#"{"sampled_at":"2026-12-10T10:16:40Z","node":"n1","index":"0","utilization_gpu":"50"}"#,
    )
    .expect("gpu row");
    tail.pending.entry(1000).or_default().gpu_rows.push(gpu_row);
    tail.pending
        .entry(1010)
        .or_default()
        .coverage
        .insert("gpu".into(), (0, 1));
    tail.pending
        .entry(1020)
        .or_default()
        .coverage
        .insert("gpu".into(), (0, 1));

    // Even with `flush = true`, only ts=1000 (where gpu.newest_ts 1005 > 1000 + 2)
    // may emit; ts=1010 and ts=1020 must wait for the unread GPU chunk.
    let flushed = tail.take_complete(true);
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].at, Some(1000));
    assert_eq!(tail.last_emitted, Some(1000));
    assert!(tail.pending.contains_key(&1010));
    assert!(tail.pending.contains_key(&1020));
}

#[test]
fn telemetry_panel_empty_window_hides_stale_now_and_finished_nodes_track_uses_coverage_windows() {
    // 1. Empty `last 5 min` window must never show stale 20-min-old `now = 95%`.
    let mut model = telemetry_model();
    model.telemetry.recent = vec![TelemetryTickSample {
        at: Some(10_445),
        gpu_util_pct: Some(95.0),
        cpu_util_pct: Some(80.0),
        nodes_reporting: 2,
        nodes_expected: 2,
        ..TelemetryTickSample::default()
    }];
    model.now = 11_700; // >20 min after 10_445
    model.telemetry.window = TelemetryWindow::Last5Min;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let gpu_row = panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0].clone();
    assert!(
        gpu_row.contains("— · — · —"),
        "empty last 5 min window must show —, not stale 95%: {gpu_row}"
    );
    assert!(!gpu_row.contains("95%"), "{gpu_row}");

    // 2. Live GPU-primary NODES track ignores staggered standalone CPU-only ticks
    //    within `< nominal_interval` so no phantom gap hatches appear.
    let mut staggered = sample_watch_model();
    staggered.now = 10_050;
    staggered.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        interval_seconds: Some(5),
        expected_nodes: 2,
        ..WatchTelemetry::default()
    });
    let mut hist = Vec::new();
    for step in 0..10u64 {
        let base = 10_000 + step * 5;
        hist.push(TelemetryTickSample {
            at: Some(base),
            gpu_util_pct: Some(75.0),
            nodes_reporting: 2,
            nodes_expected: 2,
            ..TelemetryTickSample::default()
        });
        hist.push(TelemetryTickSample {
            at: Some(base + 1),
            cpu_util_pct: Some(40.0),
            nodes_reporting: 2,
            nodes_expected: 2,
            ..TelemetryTickSample::default()
        });
    }
    staggered.telemetry.history = hist;
    let lines = canonical_frame_lines(&render_watch_frame(&staggered, 120, 30));
    let track = waveform_of(&lines[anchor_line(&lines, "NODES  ")]);
    assert!(
        !track.contains('\u{2571}'),
        "staggered CPU-only tick 1s from GPU tick must not hatch NODES: {track}"
    );

    // 3. Finished-run NODES track derives directly from `coverage_windows`.
    let mut finished_model = sample_watch_model();
    finished_model.snapshot = completed(finished_model.snapshot);
    let t0 = 20_000u64;
    let run = FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(75.0),
            largest_gap_s: 30.0,
            unobserved_seconds: Some(30.0),
            interval_seconds: 5,
            sample_count: 18,
            observed_nodes: 2,
            expected_nodes: 2,
            allocation_evidence: Some(AllocationEvidence::LowerBound),
        },
        findings: Vec::new(),
        pattern_interval_seconds: 5,
        gpu_util: Some(UtilizationSummary {
            mean: Some(80.0),
            p95: Some(90.0),
            max: Some(95.0),
            min: Some(60.0),
            sample_count: 18,
        }),
        cpu_util: None,
        energy_wh: Some(50.0),
        energy_evidence: AllocationEvidence::LowerBound,
        idle_gpu_seconds: None,
        idle_evidence: AllocationEvidence::LowerBound,
        partial_stretches: Vec::new(),
        coverage_windows: vec![
            CoverageWindow {
                start_unix: t0,
                end_unix: t0 + 30,
                start_rel_s: 0.0,
                end_rel_s: 30.0,
                observed_fraction: 1.0,
                collector: "gpu".into(),
                scope: "allocation".into(),
                degraded: false,
                reason: None,
            },
            // Gap from t0+30..t0+60 (no window).
            CoverageWindow {
                start_unix: t0 + 60,
                end_unix: t0 + 90,
                start_rel_s: 60.0,
                end_rel_s: 90.0,
                observed_fraction: 0.5,
                collector: "gpu".into(),
                scope: "allocation".into(),
                degraded: true,
                reason: None,
            },
            CoverageWindow {
                start_unix: t0 + 90,
                end_unix: t0 + 120,
                start_rel_s: 90.0,
                end_rel_s: 120.0,
                observed_fraction: 1.0,
                collector: "gpu".into(),
                scope: "allocation".into(),
                degraded: false,
                reason: None,
            },
        ],
        wall_seconds: Some(120),
        t0_unix: t0,
        t_end_unix: t0 + 120,
        ticks: vec![
            TelemetryTickSample {
                at: Some(t0),
                gpu_util_pct: Some(80.0),
                ..TelemetryTickSample::default()
            },
            TelemetryTickSample {
                at: Some(t0 + 120),
                gpu_util_pct: Some(80.0),
                ..TelemetryTickSample::default()
            },
        ],
    };
    finished_model.telemetry.history = run.ticks.clone();
    finished_model.telemetry.finished = Some(run);
    let lines = canonical_frame_lines(&render_watch_frame(&finished_model, 120, 30));
    let track = waveform_of(&lines[anchor_line(&lines, "NODES  ")]);
    assert!(track.contains('\u{2500}'), "full coverage missing: {track}");
    assert!(track.contains('\u{2571}'), "gap window missing: {track}");
    assert!(
        track.contains('\u{2592}'),
        "partial window missing: {track}"
    );
}

#[test]
fn sanitize_plain_text_log_and_renderer_strip_all_unsafe_escapes_controls_and_bidi() {
    let bidi_all = "\u{202A}\u{202B}\u{202C}\u{202D}\u{202E}\u{2066}\u{2067}\u{2068}\u{2069}\u{200E}\u{200F}\u{061C}";
    let hostile = format!(
        "\x1b[31mred\x1b[0m\x1b[2J\x1b]52;c;ZXZpbA==\x07\x1b]0;title\x1b\\\x1bPdcs\x1b\\\x1b_apc\x1b\\\x1b7a\rb\nc\td\x00\u{85}{bidi_all}ok"
    );
    assert_eq!(sanitize_plain_text(&hostile), "reda b c dok");

    // Log lines keep SGR color codes but strip all 12 Bidi_Control chars.
    let log = format!("\x1b[32mhi{bidi_all}there\x1b[0m");
    assert_eq!(sanitize_log_line(&log), "\x1b[32mhithere\x1b[0m");

    // Defense-in-depth in truncate_cell: ONLY SGR passes through; OSC, 2-byte,
    // non-SGR CSI, bare ESC, CR/LF, and Bidi are dropped/scrubbed.
    let cell = truncate_cell(
        "\x1b[31mA\x1b]52;c;evil\x07\x1b[2J\x1b7\r\n\u{202E}C\x1b[0m\x1b",
        10,
    );
    assert_eq!(cell, "\x1b[31mA C\x1b[0m");
    assert!(!cell.contains("\x1b]"));
    assert!(!cell.contains('\u{202E}'));

    // FrameRenderer scrubs hostile rows before storing or writing them.
    let mut renderer = FrameRenderer::new();
    renderer
        .render(
            "safe\x1b[32mgreen\x1b[0m\x1b]52;c;bad\x07\r\u{202E}tail\nrow2\x1b",
            (40, 2),
        )
        .expect("render");
    assert_eq!(
        renderer.previous_lines,
        vec!["safe\x1b[32mgreen\x1b[0m tail", "row2"]
    );

    // Untrusted external metadata injected into a WatchModel cannot break row count
    // or inject OSC/Bidi/control sequences into the rendered frame.
    let mut model = sample_watch_model();
    model.snapshot.record.job_id = "123\x1b]52;c;evil\x07\n456\u{202E}".into();
    model.snapshot.scheduler.state = "RUNNING\x1b[2J\rFAKE".into();
    model.snapshot.services[0].service_name = "api\x1b[31m\nspoof\u{2066}".into();
    model.snapshot.services[0].nodelist = Some("node01\x1b]0;pwn\x07".into());
    model.status.notice = Some("note\x1b_apc\x1b\\\r\nline".into());
    let frame = render_watch_frame(&model, 120, 24);
    assert_frame_fits(&frame, 120, 24);
    assert_eq!(frame.split('\n').count(), 24);
    assert!(!frame.contains("\x1b]"));
    assert!(!frame.contains('\r'));
    assert!(!frame.contains('\u{202E}'));
    assert!(!frame.contains('\u{2066}'));
}

#[test]
fn post_entry_watch_errors_pager_signal_guard_and_worker_disconnect_work_cleanly() {
    let pre_entry = anyhow::anyhow!("failed to reach scheduler before entering TUI");
    assert!(!is_post_entry_watch_error(&pre_entry));

    let sig_err = anyhow::Error::new(WatchTerminatedBySignal { signum: 15 });
    assert!(is_post_entry_watch_error(&sig_err));
    assert!(is_post_entry_watch_error(&sig_err.context("outer context")));
    assert_eq!(
        WatchTerminatedBySignal { signum: 15 }.to_string(),
        "watch UI terminated by signal 15"
    );

    let post_entry =
        finish_post_entry_result::<()>(Err(anyhow::anyhow!("stdout broken"))).unwrap_err();
    assert!(is_post_entry_watch_error(&post_entry));
    assert_eq!(post_entry.to_string(), "stdout broken");

    // When a terminal exit signal arrived during pager execution, skip re-entering
    // raw mode and alternate screen and return `WatchTerminatedBySignal`.
    let calls: RefCell<Vec<&'static str>> = RefCell::new(Vec::new());
    let err = hand_terminal_to_pager_with_signal_check(
        || {
            calls.borrow_mut().push("leave");
            Ok(())
        },
        || {
            calls.borrow_mut().push("pager");
            PagerOutcome::Closed
        },
        || Some(15),
        || {
            calls.borrow_mut().push("raw");
            Ok(())
        },
        || {
            calls.borrow_mut().push("screen");
            Ok(())
        },
    )
    .expect_err("pending signal skips re-entry");
    assert_eq!(calls.take(), ["leave", "pager"]);
    assert_eq!(
        err.downcast_ref::<WatchTerminatedBySignal>(),
        Some(&WatchTerminatedBySignal { signum: 15 })
    );

    // Worker disconnect detection distinguishes live idle channel from panicked/dropped worker.
    let (tx, rx) = mpsc::channel::<WatchWorkerMsg>();
    let (_, disconnected) = drain_worker_channel(&rx);
    assert!(!disconnected);
    drop(tx);
    let (_, disconnected) = drain_worker_channel(&rx);
    assert!(disconnected);
}

#[test]
fn per_node_gap_survives_compaction_and_live_uptime_detects_stalls_and_floors_100() {
    // 1. SamplerTail tracks per-node gaps across a partial-node outage in O(nodes).
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let metrics = runtime_job_root_for_record(&record)
        .join("attempts")
        .join("0")
        .join("metrics");
    fs::create_dir_all(&metrics).expect("metrics");
    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let mut gpu = String::new();
    let mut cov = String::new();
    for tick in 0..10u64 {
        let sec = tick * 5;
        let at = format!("2026-12-10T10:{:02}:{:02}Z", sec / 60, sec % 60);
        gpu.push_str(&format!(
            "{{\"sampled_at\":\"{at}\",\"node\":\"n1\",\"index\":\"0\",\"utilization_gpu\":\"80\"}}\n"
        ));
        // n2 drops out for ticks 2..=6 (25s silent) and returns at tick 7.
        let n2_up = !(2..=6).contains(&tick);
        if n2_up {
            gpu.push_str(&format!(
                "{{\"sampled_at\":\"{at}\",\"node\":\"n2\",\"index\":\"0\",\"utilization_gpu\":\"80\"}}\n"
            ));
        }
        cov.push_str(&format!(
            "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":{}}}\n",
            start + sec,
            if n2_up { 2 } else { 1 }
        ));
    }
    fs::write(metrics.join("gpu.jsonl"), gpu).expect("gpu.jsonl");
    fs::write(metrics.join("coverage.jsonl"), cov).expect("coverage.jsonl");
    let mut tail = SamplerTail::new(record);
    let ticks = tail.poll(true);
    let max_node_gap = tail.max_per_node_gap_seconds(true, Some(start + 45));
    assert_eq!(max_node_gap, 25);

    let uptime =
        live_uptime_for(&ticks, 5, Some(start), Some(start + 45), max_node_gap).expect("uptime");
    assert_eq!(uptime.largest_gap_seconds, 25);
    assert!(uptime.percent < 100.0);

    // 2. Active sampler stall & startup delay (> 2 * interval) are never "100% · no gaps".
    let steady = vec![
        TelemetryTickSample {
            at: Some(1_030), // 30s startup delay after origin=1_000
            gpu_util_pct: Some(50.0),
            nodes_reporting: 1,
            nodes_expected: 1,
            ..TelemetryTickSample::default()
        },
        TelemetryTickSample {
            at: Some(1_035),
            gpu_util_pct: Some(50.0),
            nodes_reporting: 1,
            nodes_expected: 1,
            ..TelemetryTickSample::default()
        },
    ];
    let stalled = live_uptime_for(&steady, 5, Some(1_000), Some(1_080), 0).expect("stalled");
    assert!(stalled.percent < 100.0, "{stalled:?}");
    assert!(stalled.missing_seconds >= 70, "{stalled:?}");
    assert!(stalled.largest_gap_seconds >= 40, "{stalled:?}");

    // 3. Floor helper never displays 100% when any unobserved time exists.
    assert_eq!(floor_uptime_percent(99.99, 1.0), 99);
    assert_eq!(floor_uptime_percent(100.0, 5.0), 99);
    assert_eq!(floor_uptime_percent(100.0, 0.0), 100);
}

#[test]
fn valid_reading_gpu_util_denominator_and_current_vs_historical_evidence_gating() {
    // 1. Valid-reading denominator: node1 has 4 GPUs (only 1 valid = 40%), node2
    //    has 1 GPU (valid = 100%) -> valid-reading mean is 70.0% (not 52.0%).
    let dev = |node: &str, idx: &str, util: Option<&str>| crate::job::GpuDeviceSample {
        node: Some(node.into()),
        rank: None,
        local_rank: None,
        service: None,
        collector: Some("nvidia-smi".into()),
        vendor: Some("nvidia".into()),
        device_kind: Some("physical".into()),
        parent_uuid: None,
        mig_gi_id: None,
        mig_ci_id: None,
        mig_profile: None,
        index: Some(idx.into()),
        uuid: Some(format!("GPU-{node}-{idx}")),
        name: Some("H100".into()),
        utilization_gpu: util.map(str::to_string),
        utilization_memory: None,
        memory_used_mib: None,
        memory_total_mib: None,
        temperature_c: None,
        power_draw_w: None,
        power_limit_w: None,
    };
    let fleet_util = fleet_gpu_util_from_devices(&[
        dev("n1", "0", Some("40")),
        dev("n1", "1", Some("N/A")),
        dev("n1", "2", None),
        dev("n1", "3", Some("N/A")),
        dev("n2", "0", Some("100")),
    ]);
    assert_eq!(fleet_util, Some(70.0));

    // 2. Recovered historical gap must NOT put `≥` on live VRAM or live POWER;
    //    current partial coverage MUST put `≥` on BOTH live VRAM and live POWER.
    let mut recovered = sample_watch_model();
    recovered.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        expected_nodes: 2,
        collector_coverages: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 2,
                degraded: true,
                currently_degraded: Some(false),
                degraded_ticks: Some(3),
                reason: None,
            },
        }],
        ..WatchTelemetry::default()
    });
    let lines = canonical_frame_lines(&render_watch_frame(&recovered, 140, 30));
    assert!(
        !lines[1].contains('\u{2265}'),
        "recovered gap: {}",
        lines[1]
    );

    let mut active_partial = recovered.clone();
    active_partial
        .telemetry
        .current
        .as_mut()
        .expect("tel")
        .expected_nodes = 3;
    active_partial
        .telemetry
        .current
        .as_mut()
        .expect("tel")
        .collector_coverages[0]
        .coverage
        .expected_nodes = 3;
    active_partial
        .telemetry
        .current
        .as_mut()
        .expect("tel")
        .collector_coverages[0]
        .coverage
        .currently_degraded = Some(true);
    let lines = canonical_frame_lines(&render_watch_frame(&active_partial, 140, 30));
    assert!(lines[1].contains("\u{2265}4/117 GiB"), "{}", lines[1]);
    assert!(lines[1].contains("\u{2265}400/1500W"), "{}", lines[1]);

    // 3. `collector_status_lines` uses `is_incomplete_now()` (BatchNode on 2-node job
    //    is incomplete now even if `currently_degraded` is Some(false)).
    let batch_only = CollectorCoverageSummary {
        collector: "gpu".into(),
        coverage: CollectorCoverage {
            scope: CollectorCoverageScope::BatchNode,
            expected_nodes: 2,
            observed_nodes: 1,
            degraded: false,
            currently_degraded: Some(false),
            degraded_ticks: None,
            reason: None,
        },
    };
    let g = Glyphs::for_style(&plain_style());
    let status = collector_status_lines(&batch_only, true, &g, &plain_style(), 80).join("\n");
    assert!(status.contains("incomplete now"), "{status}");

    // 4. Fallback `terminal_summary` renders `—` for PartialNodeScope and hides
    //    ENERGY/IDLE on CPU-only jobs.
    let mut partial_scope = sample_watch_model();
    partial_scope.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        expected_nodes: 2,
        terminal_summary: Some(WatchTerminalSummary {
            gpu_energy_wh: Some(42.0),
            gpu_idle_seconds: Some(30),
            energy_evidence: Some(AllocationEvidence::PartialNodeScope),
            idle_evidence: Some(AllocationEvidence::PartialNodeScope),
            ..WatchTerminalSummary::default()
        }),
        ..WatchTelemetry::default()
    });
    let lines = canonical_frame_lines(&render_watch_frame(&partial_scope, 160, 30));
    assert!(lines[1].contains("ENERGY —"), "{}", lines[1]);
    assert!(lines[1].contains("IDLE —"), "{}", lines[1]);

    let mut cpu_only = sample_watch_model();
    cpu_only.telemetry.gpu_requested = Some(false);
    cpu_only.telemetry.current = Some(WatchTelemetry {
        cpu_util_pct: Some(50.0),
        terminal_summary: Some(WatchTerminalSummary {
            gpu_energy_wh: Some(10.0),
            gpu_idle_seconds: Some(20),
            ..WatchTerminalSummary::default()
        }),
        ..WatchTelemetry::default()
    });
    let lines = canonical_frame_lines(&render_watch_frame(&cpu_only, 160, 30));
    assert!(!lines[1].contains("ENERGY"), "{}", lines[1]);
    assert!(!lines[1].contains("IDLE"), "{}", lines[1]);
}

#[test]
fn gpu_node_lines_filters_selected_service_reads_node_coverage_and_unifies_truncation() {
    let mut model = sample_watch_model();
    model.snapshot.services[0].nodelist = Some("node01".into());
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        expected_nodes: 0, // intentionally 0: node_coverage() must supply expected=3
        collector_coverages: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 3,
                observed_nodes: 2,
                degraded: true,
                currently_degraded: Some(true),
                degraded_ticks: None,
                reason: None,
            },
        }],
        ..WatchTelemetry::default()
    });
    let g = Glyphs::for_style(&plain_style());
    let fm = WatchFrameModel::from(&model);

    // Selected service on `node01` scopes to `node01` only, titled "GPU per node".
    let scoped = gpu_node_lines(&fm, Some(&model.snapshot.services[0]), &g, 60, 12, true);
    assert_eq!(scoped[0], "GPU per node");
    assert_eq!(scoped.len(), 2, "{scoped:#?}");
    assert!(scoped[1].starts_with("node01 "));

    // Selected service with no nodelist falls back to blank separator + "Allocation GPUs"
    // and reads expected=3 from `node_coverage()` (surfacing +1 silent node).
    let alloc = gpu_node_lines(&fm, Some(&model.snapshot.services[1]), &g, 60, 12, true);
    assert_eq!(alloc[0], "");
    assert_eq!(alloc[1], "Allocation GPUs");
    assert!(
        alloc[2].contains("+1 node") && alloc[2].contains("no samples"),
        "{alloc:#?}"
    );

    // Unified truncation under tight height budget (`max_lines = 5`):
    // 2 silent + 5 reporting = 7 total nodes; blank + title = 2 overhead,
    // leaving 3 rows -> 2 visible + `(+5 more nodes)`.
    let mut big = sample_watch_model();
    big.snapshot.services[0].nodelist = Some("node[01-07]".into());
    big.snapshot.services[1].nodelist = None;
    let five_nodes = (1..=5)
        .map(|i| GpuNodeSummary {
            node: Some(format!("node0{i}")),
            gpu_count: 4,
            avg_utilization_gpu: Some(50.0),
            memory_used_mib: Some(1024),
            memory_total_mib: Some(40960),
            power_draw_w: Some(200.0),
            power_limit_w: Some(400.0),
        })
        .collect();
    big.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: five_nodes,
        expected_nodes: 7,
        ..WatchTelemetry::default()
    });
    let big_fm = WatchFrameModel::from(&big);
    let truncated = gpu_node_lines(&big_fm, Some(&big.snapshot.services[1]), &g, 60, 5, true);
    assert_eq!(truncated.len(), 5, "{truncated:#?}");
    assert_eq!(truncated[0], "");
    assert_eq!(truncated[1], "Allocation GPUs");
    assert_eq!(truncated[4], "  (+5 more nodes)");
}

#[test]
fn archive_job_ids_does_not_truncate_and_discover_jobs_handles_relative_and_siblings() {
    // 1. >48 jobs in `.hpc-compose/jobs` are all returned without pre-sort truncation.
    let many = tempfile::tempdir().expect("many");
    let jobs_dir = many.path().join(".hpc-compose").join("jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    for idx in 1..=60u32 {
        fs::write(jobs_dir.join(format!("job-{idx:03}.json")), "{}").expect("record");
    }
    let ids = archive_job_ids(many.path());
    assert_eq!(ids.len(), 60);
    assert!(ids.contains(&"job-060".to_string()));

    // 2. Scoped workspace with sibling compose directories (no `.git`) discovers
    //    1-level siblings even when `compose_file` is relative, without recursing
    //    into nested checkpoint subdirectories.
    let tmp = tempfile::tempdir().expect("workspace");
    let workspace = tmp.path().join("experiments");
    let exp_a = workspace.join("exp-a");
    let exp_b = workspace.join("exp-b");
    let nested = exp_a.join("checkpoints").join("deep");
    fs::create_dir_all(&exp_a).expect("exp_a");
    fs::create_dir_all(&exp_b).expect("exp_b");
    fs::create_dir_all(&nested).expect("nested");

    let mut rec_a = write_local_watch_job_as(&exp_a, "job-a", "COMPLETED", None);
    let _rec_b = write_local_watch_job_as(&exp_b, "job-b", "COMPLETED", None);
    let _rec_nested = write_local_watch_job_as(&nested, "job-nested", "COMPLETED", None);

    // Relative compose_file (`PathBuf::from("compose.yaml")`) must anchor on submit_dir.
    rec_a.compose_file = PathBuf::from("compose.yaml");
    rec_a.submit_dir = exp_a.clone();
    let discovered = discover_jobs(&rec_a, None);
    let found_ids: Vec<&str> = discovered
        .iter()
        .map(|j| j.record.job_id.as_str())
        .collect();
    assert!(found_ids.contains(&"job-a"), "{found_ids:?}");
    assert!(found_ids.contains(&"job-b"), "{found_ids:?}");
    assert!(
        !found_ids.contains(&"job-nested"),
        "must not recursively walk subdirectories: {found_ids:?}"
    );
}

#[test]
fn watch_dag_navigation_overlay_exclusivity_confirm_recheck_log_partials_and_finished_cpu_nodes() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmp.path());

    // 1. In DAG view with Logs pane focused, j/k/g/G still navigate services.
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::FocusNext),
        normal(WatchKey::ToggleDag),
        normal(WatchKey::Down),
    ]);
    assert!(run.result.state.body_view == BodyView::Dag);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));

    // 2. Mutually exclusive overlays (`D`, `F`, `v`, `Enter`) clear each other,
    //    while `?` stays stackable over `show_detail`.
    let run = WatchHarness::new(snapshot.clone())
        .run([normal(WatchKey::ToggleDag), normal(WatchKey::ToggleFiles)]);
    assert!(run.result.state.body_view != BodyView::Dag);
    assert!(run.result.state.active_overlay == ActiveOverlay::Files);
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::ToggleFiles),
        normal(WatchKey::ToggleEvidence),
    ]);
    assert!(run.result.state.active_overlay != ActiveOverlay::Files);
    assert!(run.result.state.active_overlay == ActiveOverlay::Evidence);
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::ToggleEvidence),
        normal(WatchKey::ShowDetail),
        normal(WatchKey::Help),
    ]);
    assert!(run.result.state.active_overlay != ActiveOverlay::Evidence);
    assert!(run.result.state.body_view == BodyView::ServiceDetail);
    assert!(run.result.state.help_open);

    // 3. Restart confirmation rechecks terminal state before writing a request.
    let mut session = session_for(&snapshot.record, snapshot.clone());
    session.overlays.pending_confirm_service = Some("api".into());
    session.overlays.input_mode = InputMode::Confirm(ConfirmAction::RestartService);
    session.snapshot.scheduler.terminal = true;
    // The prompt was on screen in full.
    session.after_render(None, true, None);
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart: job already terminal; no request sent")
    );

    // 4. `footer_status` in `InputMode::LogSearch` counts matches in `log_partials`.
    let mut model = sample_watch_model();
    model.overlays.input_mode = InputMode::LogSearch;
    model.logs.query = Some("hit".into());
    model.overlays.search_buffer = "hit".into();
    model.logs.lines = vec!["one hit".into()];
    model.logs.partials = vec!["partial hit".into()];
    let g = Glyphs::for_style(&plain_style());
    let status = footer_status(&WatchFrameModel::from(&model), &g).expect("status");
    assert!(status.contains("2 matching lines"), "{status}");

    // 5. `help_entries` gates `q exit` and `r`/`c` on archive/hold/terminal.
    let mut archive = sample_watch_model();
    archive.archive_mode = true;
    let entries = help_entries(&WatchFrameModel::from(&archive));
    assert!(entries.iter().any(|&(k, a)| k == "q" && a == "exit"));
    assert!(!entries.iter().any(|&(k, _)| k == "r" || k == "c"));

    let mut held = sample_watch_model();
    held.hold_state = Some(WatchHoldState { failed: false });
    let held_entries = help_entries(&WatchFrameModel::from(&held));
    assert!(held_entries.iter().any(|&(k, a)| k == "q" && a == "exit"));
    assert!(!held_entries.iter().any(|&(k, _)| k == "r" || k == "c"));

    // 6. `render_service_detail` respects `queued` and uses `format_duration_human`.
    let mut queued_model = sample_watch_model();
    queued_model.snapshot.scheduler.state = "PENDING".into();
    let mut svc = queued_model.snapshot.services[0].clone();
    svc.status = None;
    svc.healthy = None;
    svc.completed_successfully = None;
    svc.duration_seconds = Some(3_900);
    let detail =
        render_service_detail(&WatchFrameModel::from(&queued_model), &svc, 80, 40).join("\n");
    assert!(detail.contains("[ api ]  QUEUED"), "{detail}");
    assert!(detail.contains("duration    1h 05m"), "{detail}");

    // 7. `finished_run_from_loaded` preserves `cpu_nodes` from `cpu.jsonl`.
    let cpu_tmp = tempfile::tempdir().expect("cpu_tmp");
    let cpu_record = write_local_watch_job(cpu_tmp.path(), "COMPLETED", None);
    let cpu_metrics = metrics_dir_for_record(&cpu_record);
    fs::create_dir_all(&cpu_metrics).expect("cpu metrics");
    let cpu_meta = serde_json::json!({
        "interval_seconds": 5,
        "collectors": [{
            "name": "cpu", "enabled": true, "available": true,
            "coverage": {
                "scope": "allocation", "expected_nodes": 2, "observed_nodes": 2,
                "degraded": false
            }
        }]
    });
    fs::write(cpu_metrics.join("meta.json"), cpu_meta.to_string()).expect("meta.json");
    fs::write(
        cpu_metrics.join("cpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n1\",\"cpu_util_pct\":25.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n2\",\"cpu_util_pct\":75.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:05Z\",\"node\":\"n1\",\"cpu_util_pct\":35.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:05Z\",\"node\":\"n2\",\"cpu_util_pct\":65.0}\n",
        ),
    )
    .expect("cpu.jsonl");
    let run = load_finished_run(&cpu_record, None).expect("finished run");
    assert!(!run.ticks.is_empty());
    assert_eq!(
        run.ticks[0].cpu_nodes,
        vec![("n1".to_string(), 25.0), ("n2".to_string(), 75.0)]
    );
}

#[cfg(unix)]
#[test]
fn log_and_sampler_readers_skip_fifos_without_blocking() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let tmp = tempfile::tempdir().expect("fifo_tmp");
    let fifo = tmp.path().join("pipe.log");
    let c_path = CString::new(fifo.as_os_str().as_bytes()).expect("cstring");
    let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
    assert_eq!(rc, 0, "mkfifo failed");

    let mut log_tail = LogTail::new(fifo.clone());
    let read = log_tail.poll().expect("LogTail::poll must skip FIFO");
    assert!(read.lines.is_empty() && read.partial.is_none());

    let (seeded, _) = seed_log_tail(&fifo, 50).expect("seed_log_tail must skip FIFO");
    assert!(seeded.is_empty());

    let mut cursor = SamplerFileCursor::default();
    match read_sampler_lines(&fifo, &mut cursor) {
        SamplerFileRead::Lines(lines) => {
            assert!(lines.is_empty());
            assert!(cursor.at_end);
        }
        SamplerFileRead::Restart => panic!("FIFO should be skipped, not restarted"),
    }
}
