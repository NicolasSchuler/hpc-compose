use super::*;

#[test]
fn mig_dedup_service_lanes_log_excerpts_and_canonical_phases_cover_branches() {
    // MIG slice + parent dedup & metric parsing edge cases.
    let mig_rows: Vec<GpuDeviceSampleRow> = vec![
        serde_json::from_value(serde_json::json!({
            "sampled_at": "2025-12-07T09:33:20Z",
            "node": "node-01",
            "uuid": "GPU-PARENT",
            "utilization_gpu": "50%",
            "memory_used_mib": "1024 MiB",
            "power_draw_w": "200 W"
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "sampled_at": "2025-12-07T09:33:20Z",
            "node": "node-01",
            "device_kind": "mig",
            "parent_uuid": "GPU-PARENT",
            "uuid": "MIG-1",
            "utilization_gpu": "75%",
            "memory_used_mib": "2048 MiB",
            "power_draw_w": "200 W"
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "sampled_at": "2025-12-07T09:33:25Z",
            "node": "node-01",
            "index": "0",
            "utilization_gpu": "[N/A]",
            "power_draw_w": "N/A"
        }))
        .unwrap(),
    ];
    // The integrator input keeps every row as the job layer reads it:
    // values with a unit suffix are no numbers there, and the MIG rules
    // are left to the integrator.
    let input = build_integrator_input(&mig_rows, &[], 1_765_100_000, Some(5));
    assert_eq!(input.sampler_interval_seconds, Some(5));
    assert_eq!(input.names, ["0", "GPU-PARENT", "MIG-1", "node-01"]);
    let rows: Vec<serde_json::Value> = input
        .gpu_samples
        .iter()
        .map(|sample| serde_json::to_value(sample).unwrap())
        .collect();
    assert_eq!(
        rows,
        [
            serde_json::json!([0, 3, 1, null, null, 0]),
            serde_json::json!([0, 3, 2, null, null, 2, 1]),
            serde_json::json!([5, 3, 0, null, null, 1]),
        ]
    );

    // Service lanes across exited/failed/ready/stopped/running states.
    let state: ServiceRuntimeStateFile = serde_json::from_value(serde_json::json!({
        "state_schema_version": 1,
        "job_started_at": 1000,
        "job_finished_at": 1100,
        "services": [
            { "service_name": "a", "started_at": 1000, "finished_at": 1020, "completed_successfully": true, "last_exit_code": 0 },
            { "service_name": "b", "started_at": 1000, "finished_at": 1030, "last_exit_code": 1 },
            { "service_name": "c", "started_at": 1000, "ready_at": 1010, "healthy": true },
            { "service_name": "d", "started_at": 1000, "finished_at": 1040 },
            { "service_name": "e", "started_at": 1000 }
        ]
    }))
    .unwrap();
    let lanes = build_service_lanes(Some(&state), 1000, 1100);
    assert_eq!(lanes.len(), 5);
    assert_eq!(lanes[0].status, ServiceLaneStatus::Exited);
    assert_eq!(lanes[1].status, ServiceLaneStatus::Failed);
    assert_eq!(lanes[2].status, ServiceLaneStatus::Ready);
    assert_eq!(lanes[3].status, ServiceLaneStatus::Stopped);
    assert_eq!(lanes[4].status, ServiceLaneStatus::Running);

    // Log excerpts within canonical archive boundary.
    let tmp = tempfile::tempdir().unwrap();
    let log_dir = tmp.path().join("1").join("logs");
    fs::create_dir_all(&log_dir).unwrap();
    fs::write(log_dir.join("app.log"), "line1\nline2\nphase-hit\n").unwrap();
    let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "job_id": "1",
        "submitted_at": 1000,
        "compose_file": tmp.path().join("compose.yaml"),
        "submit_dir": tmp.path(),
        "script_path": tmp.path().join("job.sbatch"),
        "cache_dir": tmp.path().join("cache"),
        "runtime_root": tmp.path(),
        "batch_log": tmp.path().join("batch.out"),
        "service_logs": {}
    }))
    .unwrap();
    let ev: JobEvent = serde_json::from_value(serde_json::json!({
        "seq": 1,
        "ts_unix": 1010,
        "attempt": 0,
        "kind": "service.ready",
        "service": "app",
        "log_offset": 12
    }))
    .unwrap();
    let canon = fs::canonicalize(tmp.path()).unwrap();
    let excerpts = build_log_excerpts(&record, None, &canon, false, &[ev]);
    assert_eq!(excerpts.len(), 1);
    assert!(excerpts[0].lines.iter().any(|l| l.contains("phase-hit")));
}

#[test]
fn perf07_merges_contiguous_coverage_windows_and_caps_presentation_ticks() {
    let windows: Vec<CoverageWindow> = (0..100u64)
        .map(|i| {
            let outage = (40..50).contains(&i);
            CoverageWindow {
                start_unix: 1000 + i * 5,
                end_unix: 1000 + (i + 1) * 5,
                start_rel_s: (i * 5) as f64,
                end_rel_s: ((i + 1) * 5) as f64,
                observed_fraction: if outage { 0.0 } else { 1.0 },
                collector: "gpu".to_string(),
                scope: if outage { "unknown" } else { "allocation" }.to_string(),
                degraded: outage,
                reason: outage.then(|| "sampler_timeout".to_string()),
            }
        })
        .collect();
    let merged = merge_coverage_windows(windows.clone());
    assert_eq!(
        merged.len(),
        3,
        "100 contiguous windows collapse into 3 spans"
    );
    assert_eq!((merged[0].start_unix, merged[0].end_unix), (1000, 1200));
    assert_eq!((merged[1].start_unix, merged[1].end_unix), (1200, 1250));
    assert_eq!(merged[1].observed_fraction, 0.0);
    assert_eq!((merged[2].start_unix, merged[2].end_unix), (1250, 1500));

    // 5,000 raw ticks with an explicit gap marker get bucketed cleanly <= 2,000.
    let mut ticks: Vec<AlignedTick> = (0..2_500u64)
        .map(|i| AlignedTick {
            ts_unix: 1000 + i * 5,
            bucket: None,
            rel_s: (i * 5) as f64,
            gpu_util_mean_pct: Some(50.0),
            gpu_util_min_pct: Some(40.0),
            gpu_util_max_pct: Some(60.0),
            vram_used_mib: Some(4096.0),
            gpu_power_total_w: Some(200.0),
            cpu_util_mean_pct: Some(25.0),
        })
        .collect();
    ticks.push(AlignedTick {
        ts_unix: 1000 + 2_500 * 5,
        bucket: None,
        rel_s: (2_500 * 5) as f64,
        gpu_util_mean_pct: None,
        gpu_util_min_pct: None,
        gpu_util_max_pct: None,
        vram_used_mib: None,
        gpu_power_total_w: None,
        cpu_util_mean_pct: None,
    });
    ticks.extend((2_501..5_001u64).map(|i| AlignedTick {
        ts_unix: 1000 + i * 5,
        bucket: None,
        rel_s: (i * 5) as f64,
        gpu_util_mean_pct: Some(80.0),
        gpu_util_min_pct: Some(70.0),
        gpu_util_max_pct: Some(90.0),
        vram_used_mib: Some(8192.0),
        gpu_power_total_w: Some(300.0),
        cpu_util_mean_pct: Some(30.0),
    }));
    let bucketed = prebucket_report_ticks(ticks, &[], REPORT_MAX_PRESENTATION_TICKS);
    assert!(
        bucketed.len() <= REPORT_MAX_PRESENTATION_TICKS + 4,
        "expected <= ~2000 buckets, got {}",
        bucketed.len()
    );
    assert!(
        bucketed.iter().any(AlignedTick::is_gap_marker),
        "explicit gap marker must survive pre-bucketing"
    );
    assert!(
        bucketed
            .iter()
            .filter(|t| !t.is_gap_marker())
            .all(|t| t.bucket.is_some()),
        "every bucketed point carries TickBucket bounds"
    );
}

use super::super::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};

#[test]
fn damaged_telemetry_rows_preserve_valid_neighbours_in_every_recorded_view() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    write_tracked_job(root, &FixtureRun::new("77998"));
    let load = |window| {
        load_single_run_model_from_archive_with_options_in_window(
            root,
            Some("77998"),
            "bundle",
            false,
            window,
        )
        .unwrap()
    };
    let window = Some((FIXTURE_T0 + 2, FIXTURE_T0 + 58));
    let full = load(None);
    let clipped = load(window);
    let metrics = root.join(".hpc-compose/77998/metrics");
    for name in ["gpu.jsonl", "cpu.jsonl", "coverage.jsonl"] {
        let path = metrics.join(name);
        let mut rows = fs::read(&path).unwrap();
        let next_line = rows.iter().position(|&b| b == b'\n').unwrap() + 1;
        rows.splice(next_line..next_line, [0xff, b'\n', b'\n']);
        rows.extend_from_slice(b"{\"truncated\":");
        fs::write(path, rows).unwrap();
    }
    for (clean, damaged) in [(full, load(None)), (clipped, load(window))] {
        let mut expected = clean.stats_output.inner.summary.unwrap();
        expected.skipped_jsonl_lines = 6;
        assert_eq!(damaged.stats_output.inner.summary, Some(expected));
        let sampler = damaged.stats_output.inner.sampler.unwrap();
        assert!(sampler.gpu.is_some());
        assert!(sampler.cpu.is_some());
        assert_eq!(
            damaged.stats_output.inner.phases,
            clean.stats_output.inner.phases
        );
        assert_eq!(damaged.ticks, clean.ticks);
        assert_eq!(damaged.integrator, clean.integrator);
    }
    let record = load_submission_record_from_archive_root(root, Some("77998")).unwrap();
    let measured = MeasuredRun::load(&record, true, Some(root), true, None);
    // All projections use the same observed data, even if a writer
    // replaces the inputs between collection and presentation.
    let before = load(None);
    for file in ["cpu.jsonl", "gpu.jsonl", "coverage.jsonl", "meta.json"] {
        fs::write(metrics.join(file), "").unwrap();
    }
    fs::write(metrics.parent().unwrap().join("events.jsonl"), "").unwrap();
    fs::write(metrics.parent().unwrap().join("state.json"), "").unwrap();
    let loaded = run_telemetry_from_measurement(&record, measured).unwrap();
    assert_eq!(loaded.snapshot.summary, before.stats_output.inner.summary);
    assert_eq!(loaded.snapshot.phases, before.stats_output.inner.phases);
    assert_eq!(loaded.telemetry.ticks, before.ticks);
    assert_eq!(loaded.events.len(), 5);
    assert_eq!(loaded.runtime_state.as_ref().unwrap().services.len(), 2);
    let nodes = loaded.cpu_nodes_by_tick();
    assert_eq!(nodes.len(), 13);
    assert_eq!(nodes[12], [("node-01".to_string(), 45.0)]);
}

#[test]
fn clipped_run_and_phase_uptime_select_the_same_collector_inside_the_window() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut run = FixtureRun::new("77996");
    run.with_outage = true;
    write_tracked_job(root, &run);
    let path = root.join(".hpc-compose/77996/metrics/coverage.jsonl");
    let mut coverage = fs::read_to_string(&path).unwrap();
    // The GPU outage dominates the full minute. Only the CPU misses
    // node-time in the first phase, including both clipped edges.
    for offset in (0..=60).step_by(5) {
        let partial = offset < 15;
        let node_count = if partial { 1 } else { 2 };
        coverage.push_str(&format!(
            "{}\n",
            serde_json::json!({
                "ts": FIXTURE_T0 + offset, "collector":"cpu", "scope":"allocation",
                "expected_nodes":2, "observed_nodes":node_count, "degraded":partial
            })
        ));
    }
    fs::write(path, coverage).unwrap();
    let load = |window| {
        load_single_run_model_from_archive_with_options_in_window(
            root,
            Some("77996"),
            "bundle",
            false,
            window,
        )
        .unwrap()
        .stats_output
        .inner
    };
    let full = load(None);
    assert_eq!(full.summary.unwrap().observed_seconds, 40.0);
    assert_eq!(
        full.phases
            .unwrap()
            .phases
            .iter()
            .find(|row| row.name == "model_load")
            .unwrap()
            .coverage_ratio,
        Some(1.0)
    );
    let clipped = load(Some((FIXTURE_T0 + 1, FIXTURE_T0 + 14)));
    let summary = clipped.summary.unwrap();
    assert_eq!(summary.observed_seconds, 6.5);
    assert_eq!(summary.coverage_ratio, Some(0.5));
    assert_eq!(
        clipped
            .phases
            .unwrap()
            .phases
            .iter()
            .find(|row| row.name == "model_load")
            .unwrap()
            .coverage_ratio,
        summary.coverage_ratio
    );
}

#[test]
fn relocated_open_archive_uses_latest_observation_across_overlapping_services() {
    use std::time::{Duration, UNIX_EPOCH};

    let tmp = tempfile::tempdir().unwrap();
    let original = tmp.path().join("first");
    let relocated = tmp.path().join("second");
    write_tracked_job(&original, &FixtureRun::new("77997"));
    let job_dir = original.join(".hpc-compose/77997");
    let state_path = job_dir.join("state.json");
    let mut state: serde_json::Value =
        serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
    state["job_status"] = "running".into();
    state["lifecycle_stage"] = "running".into();
    state["updated_at_unix"] = (FIXTURE_T0 + 90).into();
    state["job_finished_at"] = serde_json::Value::Null;
    state["services"][0]["finished_at"] = (FIXTURE_T0 + 20).into();
    state["services"][1]["finished_at"] = serde_json::Value::Null;
    state["services"][1]["completed_successfully"] = false.into();
    state["services"][1]["last_exit_code"] = serde_json::Value::Null;
    fs::write(&state_path, state.to_string()).unwrap();
    let events_path = job_dir.join("events.jsonl");
    let events = fs::read_to_string(&events_path).unwrap();
    fs::write(
        events_path,
        events.lines().take(4).collect::<Vec<_>>().join("\n"),
    )
    .unwrap();
    let render = |root: &Path| {
        let model = load_single_run_model_from_archive_with_options(
            root,
            Some("77997"),
            replay_archive_label(root),
            false,
        )
        .unwrap();
        assert_eq!(model.t_end_unix, FIXTURE_T0 + 90);
        assert_eq!(model.integrator.execution_span_rel_s, Some([0, 90]));
        let summary = model.stats_output.inner.summary.as_ref().unwrap();
        assert_eq!(summary.wall_seconds, Some(90));
        assert_eq!(summary.observed_seconds, 60.0);
        assert_eq!(summary.uncovered_seconds, 30.0);
        assert!(!summary.unobserved_tail_known);
        let phases = &model.stats_output.inner.phases.as_ref().unwrap().phases;
        let eval = phases.iter().find(|phase| phase.name == "eval").unwrap();
        assert_eq!(eval.duration_seconds, 75.0);
        let command = "hpc-compose stats --archive-root '<archive-root>' --job-id 77997";
        (
            super::super::html::render_single_run_html(&model, command),
            super::super::svg::render_single_run_svg(&model, command),
        )
    };
    let first = render(&original);
    fs::rename(&original, &relocated).unwrap();
    let state = fs::File::open(relocated.join(".hpc-compose/77997/state.json")).unwrap();
    state
        .set_modified(UNIX_EPOCH + Duration::from_secs(FIXTURE_T0 + 86_400 * 730))
        .unwrap();
    let second = render(&relocated);
    if first.0 != second.0 {
        let diff_at = first
            .0
            .bytes()
            .zip(second.0.bytes())
            .position(|(a, b)| a != b)
            .unwrap_or_else(|| first.0.len().min(second.0.len()));
        let start = first.0.floor_char_boundary(diff_at.saturating_sub(80));
        let first_end = first
            .0
            .ceil_char_boundary((diff_at + 120).min(first.0.len()));
        let second_end = second
            .0
            .ceil_char_boundary((diff_at + 120).min(second.0.len()));
        panic!(
            "relocation changed report HTML at byte {diff_at}:\nfirst:  {:?}\nsecond: {:?}",
            &first.0[start..first_end],
            &second.0[start..second_end]
        );
    }
    assert!(first.1 == second.1, "relocation changed report SVG");
}

fn load_fixture(run: &FixtureRun, label: &str) -> (tempfile::TempDir, SingleRunReportModel) {
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), run);
    let model = load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some(&run.job_id),
        label,
        false,
    )
    .unwrap();
    (tmp, model)
}

#[test]
fn archive_model_states_sampling_limits_percentiles_and_outage_findings() {
    let mut run = FixtureRun::new("77001");
    run.with_outage = true;
    let (_tmp, model) = load_fixture(&run, "bundle");

    assert_eq!(model.display_name, "fixture-bench");
    assert_eq!(model.wall_seconds, Some(60.0));
    let sampling = &model.sampling;
    assert_eq!(sampling.nominal_dt_s, 5);
    assert_eq!(sampling.median_dt_s, 5.0);
    assert_eq!(sampling.max_dt_s, 25.0);
    assert_eq!(
        sampling.sample_count, 9,
        "13 ticks minus 4 lost to the outage"
    );
    assert_eq!(sampling.nyquist_period_s, 10.0);
    assert_eq!(sampling.largest_gap_s, 20.0);
    assert_eq!(sampling.observed_nodes, 1);
    assert!(sampling.telemetry_uptime_pct.is_some_and(|pct| pct < 100.0));

    let pct = &model.percentiles;
    assert_eq!(pct.gpu_p50, Some(85.0));
    assert_eq!(pct.gpu_peak, Some(85.0));
    assert_eq!(pct.vram_used_peak_gib, Some(4.0));
    assert_eq!(pct.vram_total_gib, Some(80.0));
    assert_eq!(pct.power_limit_w, Some(400.0));
    assert_eq!(pct.power_peak, Some(200.0));
    assert_eq!(pct.cpu_p95, Some(45.0));

    let ids: Vec<&str> = model.diagnostics.iter().map(|f| f.id.as_str()).collect();
    assert!(ids.contains(&"startup_idle"), "{ids:?}");
    assert!(ids.contains(&"telemetry_gaps"), "{ids:?}");
    let gaps = model
        .diagnostics
        .iter()
        .find(|f| f.id == "telemetry_gaps")
        .unwrap();
    assert_eq!(gaps.window_rel_s, Some((25.0, 45.0)));

    assert!(
        model
            .verdict_sentence
            .starts_with("Completed in 1m; GPUs averaged"),
        "{}",
        model.verdict_sentence
    );
    assert!(model.verdict_sentence.contains("used ≥"));
    assert!(model.verdict_sentence.contains("; top issue: "));
    assert!(model.verdict_sentence.ends_with('.'));

    let graph = &model.service_graph;
    assert_eq!(graph.nodes.len(), 2);
    assert_eq!(graph.node("app").map(|n| n.layer), Some(1));
    assert!(graph.node("app").is_some_and(|n| n.completes_job));
    assert_eq!(graph.edges.len(), 1);
    assert_eq!(graph.edges[0].condition, "healthy");

    assert_eq!(model.device_heatmap.len(), 1);
    let row = &model.device_heatmap[0];
    assert_eq!(row.label, "node-01 · GPU 0");
    assert_eq!(row.buckets.len(), 12);
    assert_eq!(row.buckets[0], Some(2.0));
    assert_eq!(row.buckets[6], None, "+30 s lies inside the outage");
    assert_eq!(row.buckets[11], Some(85.0));
    assert!(!row.lagging);

    let labels: Vec<&str> = model
        .files_inventory
        .quick_commands
        .iter()
        .map(|(label, _)| label.as_str())
        .collect();
    assert_eq!(
        labels,
        [
            "View logs",
            "Verify archive",
            "Stats",
            "Lifecycle events",
            "Debug"
        ]
    );
    assert!(
        model
            .files_inventory
            .quick_commands
            .iter()
            .all(|(_, cmd)| cmd.contains("--archive-root bundle --job-id 77001"))
    );
    assert!(
        model
            .files_inventory
            .entries
            .iter()
            .any(|e| e.kind == "telemetry" && e.relative_path.ends_with("gpu.jsonl"))
    );
}

#[test]
fn live_model_flags_lagging_gpu_and_offers_cluster_commands_only() {
    let mut run = FixtureRun::new("77002");
    run.gpus = 2;
    run.failed = true;
    let (_tmp, model) = load_fixture(&run, LIVE_ARCHIVE_LABEL);

    assert_eq!(model.device_heatmap.len(), 2);
    assert!(!model.device_heatmap[0].lagging);
    assert!(model.device_heatmap[1].lagging);
    // The fixture's second GPU: index 1, exported under the pseudonym
    // `gpu-02`. The row and the finding name it by its index.
    assert_eq!(model.device_heatmap[0].label, "node-01 · GPU 0");
    assert_eq!(model.device_heatmap[1].label, "node-01 · GPU 1");
    // GPU 1 runs at 2 % while the model loads (+0 s to +10 s) and at 30 %
    // from +15 s on. The heatmap states the mean over the active window,
    // the same mean the uneven-utilization finding quotes; the whole-run
    // mean would be 23.54 %.
    assert_eq!(model.device_heatmap[0].mean_pct, Some(85.0));
    assert_eq!(model.device_heatmap[1].mean_pct, Some(30.0));
    assert_eq!(model.device_heatmap[1].p95_pct, Some(30.0));
    let imbalance = model
        .diagnostics
        .iter()
        .find(|f| f.id == "gpu_imbalance")
        .expect("uneven GPU utilization reported");
    assert!(
        imbalance
            .summary
            .starts_with("node-01 GPU 1 averages 30%, "),
        "{}",
        imbalance.summary
    );
    assert!(
        imbalance
            .evidence
            .contains(&("lagging".to_string(), "node-01 GPU 1".to_string())),
        "{:?}",
        imbalance.evidence
    );
    assert!(model.verdict_sentence.starts_with("Failed after 1m"));

    let quick = &model.files_inventory.quick_commands;
    let labels: Vec<&str> = quick.iter().map(|(label, _)| label.as_str()).collect();
    assert_eq!(
        labels,
        [
            "View logs",
            "Inspect artifacts",
            "Pull results",
            "Stats",
            "Debug"
        ],
        "terminal jobs get no interactive shell"
    );
    let entries = &model.files_inventory.entries;
    assert!(
        quick
            .iter()
            .map(|(_, cmd)| cmd.as_str())
            .chain(entries.iter().filter_map(|e| e.cli_command.as_deref()))
            .all(|cmd| cmd.starts_with("hpc-compose ") && !cmd.contains("--archive-root"))
    );
    let app_log = entries
        .iter()
        .find(|e| e.kind == "log" && e.label == "app")
        .unwrap();
    assert_eq!(app_log.error_lines, Some(1));
    let batch = entries.iter().find(|e| e.label == "batch");
    assert!(batch.is_none_or(|e| e.cli_command.is_none()));
}

#[test]
fn verdict_sentence_names_outcome_gpu_energy_and_coverage() {
    let (_tmp, model) = load_fixture(&FixtureRun::new("77003"), "bundle");
    let sampling = SamplingSummary {
        telemetry_uptime_pct: Some(100.0),
        ..model.sampling.clone()
    };
    let base = model.stats_output.inner.clone();
    let complete_class = AllocationEvidence::Complete;
    let whole_job = |wall_seconds| VerdictScope {
        wall_seconds,
        window: None,
        lanes: &[],
        metrics_enabled: true,
        sampling_adequacy: None,
    };
    let complete =
        build_verdict_sentence(&base, whole_job(Some(65.0)), &sampling, &[], complete_class);
    assert!(complete.starts_with("Completed in 1m 05s; GPUs averaged"));
    assert!(complete.ends_with("; no telemetry anomalies detected."));
    assert!(complete.contains("(time-weighted p95 "), "{complete}");
    assert!(!complete.contains('≥'));

    // The energy is stated by its evidence class: as a lower bound, or as
    // what the observed GPUs used when no total can be stated.
    let bound = build_verdict_sentence(
        &base,
        whole_job(Some(65.0)),
        &sampling,
        &[],
        AllocationEvidence::LowerBound,
    );
    assert!(bound.contains("; GPUs averaged"), "{bound}");
    assert!(bound.contains(" and used ≥"), "{bound}");
    let observed_only = build_verdict_sentence(
        &base,
        whole_job(Some(65.0)),
        &sampling,
        &[],
        AllocationEvidence::PartialNodeScope,
    );
    assert!(
        observed_only.contains("; observed GPUs averaged"),
        "{observed_only}"
    );
    assert!(!observed_only.contains('≥'), "{observed_only}");

    let mut timeout = base.clone();
    timeout.scheduler.state = "TIMEOUT".to_string();
    timeout.scheduler.failed = true;
    assert!(
        build_verdict_sentence(
            &timeout,
            whole_job(Some(7200.0)),
            &sampling,
            &[],
            complete_class
        )
        .starts_with("Timed out after 2h")
    );

    let mut cancelled = base.clone();
    cancelled.scheduler.state = "CANCELLED by 42".to_string();
    assert!(
        build_verdict_sentence(&cancelled, whole_job(None), &sampling, &[], complete_class)
            .starts_with("Cancelled;")
    );

    let mut running = base.clone();
    running.scheduler.state = "RUNNING".to_string();
    running.scheduler.terminal = false;
    running.scheduler.failed = false;
    assert!(
        build_verdict_sentence(
            &running,
            whole_job(Some(42.0)),
            &sampling,
            &[],
            complete_class
        )
        .starts_with("Running for 42s")
    );

    let mut unknown = base.clone();
    unknown.scheduler.state = "UNKNOWN".to_string();
    unknown.scheduler.failed = false;
    assert!(
        build_verdict_sentence(
            &unknown,
            whole_job(Some(5.0)),
            &sampling,
            &[],
            complete_class
        )
        .starts_with("Job state unknown; observed for 5s")
    );

    let mut cpu_only = base.clone();
    if let Some(summary) = cpu_only.summary.as_mut() {
        summary.gpu_util_pct = None;
        summary.gpu_energy_wh = None;
    }
    let partial = SamplingSummary {
        telemetry_uptime_pct: Some(80.0),
        largest_gap_s: 16.0,
        ..sampling.clone()
    };
    let lower_bound = AllocationEvidence::LowerBound;
    let text = build_verdict_sentence(&cpu_only, whole_job(Some(60.0)), &partial, &[], lower_bound);
    assert!(
        text.contains("; no GPU telemetry was recorded (CPU averaged 45%)"),
        "{text}"
    );
    assert!(
        text.ends_with("; measured 80.0% of the run (largest gap 16s; totals are lower bounds)."),
        "{text}"
    );

    let mut energy_only = base;
    if let Some(summary) = energy_only.summary.as_mut() {
        summary.gpu_util_pct = None;
        summary.gpu_energy_wh = Some(1250.0);
    }
    let finding = PatternFinding {
        id: "periodic_dips".to_string(),
        severity: crate::insight::patterns::PatternSeverity::Warn,
        title: "Periodic GPU utilization dips".to_string(),
        short_summary: String::new(),
        summary: String::new(),
        window_rel_s: None,
        evidence: vec![("period".to_string(), "20s".to_string())],
    };
    let text = build_verdict_sentence(
        &energy_only,
        whole_job(Some(60.0)),
        &partial,
        std::slice::from_ref(&finding),
        lower_bound,
    );
    assert!(text.contains("; GPUs used ≥1.25 kWh"), "{text}");
    assert!(text.ends_with("; top issue: Periodic GPU utilization dips (period 20s)."));
    let text = build_verdict_sentence(
        &energy_only,
        whole_job(Some(60.0)),
        &partial,
        &[finding],
        AllocationEvidence::PartialNodeScope,
    );
    assert!(text.contains("; observed GPUs used 1.25 kWh"), "{text}");
}

fn lane(service: &str, status: ServiceLaneStatus, exit_code: Option<i32>) -> ReportServiceLane {
    ReportServiceLane {
        service: service.to_string(),
        status,
        start_rel_s: 0.0,
        ready_rel_s: None,
        end_rel_s: 60.0,
        exit_code,
        restart_count: 0,
        readiness_probe: Some(true),
    }
}

#[test]
fn windowed_model_keeps_the_job_wall_time_and_the_run_clock() {
    let run = FixtureRun::new("77112");
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &run);
    let whole =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("77112"), "bundle", false)
            .unwrap();
    assert_eq!(whole.run_span_unix, None);
    assert_eq!(whole.job_wall_seconds, None);
    let window = (FIXTURE_T0 + 20, FIXTURE_T0 + 40);
    let model = load_single_run_model_from_archive_with_options_in_window(
        tmp.path(),
        Some("77112"),
        "bundle",
        false,
        Some(window),
    )
    .unwrap();
    assert_eq!(model.t0_unix, window.0);
    let (run_start, _) = model.run_span_unix.expect("run span under a window");
    assert!(run_start <= FIXTURE_T0, "{run_start}");
    assert_eq!(model.job_wall_seconds, whole.wall_seconds);
    // The label names the job's own span and then the window, in the
    // run's clock.
    assert!(
        model
            .run_time_label
            .contains(" · window +00:20–+00:40 (20s)"),
        "{}",
        model.run_time_label
    );
    assert!(
        model
            .verdict_sentence
            .contains("in the window +00:20–+00:40 (20s)"),
        "{}",
        model.verdict_sentence
    );
}

#[test]
fn archive_without_logs_offers_no_command_to_view_them() {
    let run = FixtureRun::new("77111");
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &run);
    let labels = |model: &SingleRunReportModel| -> Vec<String> {
        model
            .files_inventory
            .quick_commands
            .iter()
            .map(|(label, _)| label.clone())
            .collect()
    };
    let load = || {
        load_single_run_model_from_archive_with_options(tmp.path(), Some("77111"), "bundle", false)
            .unwrap()
    };
    assert!(labels(&load()).iter().any(|l| l == QUICK_COMMAND_VIEW_LOGS));
    std::fs::remove_dir_all(tmp.path().join(".hpc-compose/77111/logs")).unwrap();
    let without = labels(&load());
    assert!(
        !without.iter().any(|l| l == QUICK_COMMAND_VIEW_LOGS),
        "{without:?}"
    );
    assert!(without.iter().any(|l| l == "Stats"), "{without:?}");
}

#[test]
fn verdict_names_failed_and_never_started_services_before_telemetry() {
    let (_tmp, model) = load_fixture(&FixtureRun::new("77003"), "bundle");
    let sampling = SamplingSummary {
        telemetry_uptime_pct: Some(100.0),
        ..model.sampling.clone()
    };
    let mut failed = model.stats_output.inner.clone();
    failed.scheduler.state = "FAILED".to_string();
    failed.scheduler.failed = true;
    let lanes = [
        lane("cache", ServiceLaneStatus::Exited, Some(0)),
        lane("inference", ServiceLaneStatus::Failed, Some(137)),
        lane("benchmark", ServiceLaneStatus::NotStarted, None),
    ];
    let text = build_verdict_sentence(
        &failed,
        VerdictScope {
            wall_seconds: Some(300.0),
            window: None,
            lanes: &lanes,
            metrics_enabled: true,
            sampling_adequacy: None,
        },
        &sampling,
        &[],
        AllocationEvidence::Complete,
    );
    assert!(
        text.starts_with(
            "Failed after 5m; inference failed (exit 137), benchmark never started; GPUs"
        ),
        "{text}"
    );

    // Past three services the rest are counted, not named.
    let many: Vec<ReportServiceLane> = (0..5)
        .map(|i| lane(&format!("worker{i}"), ServiceLaneStatus::Failed, Some(1)))
        .collect();
    let clause = service_outcome_clause(&many, true).expect("clause");
    assert!(clause.ends_with("and 2 more"), "{clause}");
    assert_eq!(clause.matches("failed (exit 1)").count(), 3, "{clause}");
    // A job still running has services that have not started yet.
    let waiting = [lane("benchmark", ServiceLaneStatus::NotStarted, None)];
    assert_eq!(
        service_outcome_clause(&waiting, false).as_deref(),
        Some("benchmark not started yet")
    );
}

#[test]
fn windowed_verdict_keeps_the_job_wall_time_and_names_the_window() {
    let (_tmp, model) = load_fixture(&FixtureRun::new("77003"), "bundle");
    let sampling = SamplingSummary {
        telemetry_uptime_pct: Some(100.0),
        ..model.sampling.clone()
    };
    let view = WindowView {
        run_start_unix: 1_000,
        start_unix: 1_050,
        end_unix: 1_160,
        run_span_s: 300.0,
    };
    assert_eq!(view.label(), "+00:50–+02:40 (1m 50s)");
    let text = build_verdict_sentence(
        &model.stats_output.inner,
        VerdictScope {
            wall_seconds: Some(300.0),
            window: Some(&view),
            lanes: &[],
            metrics_enabled: true,
            sampling_adequacy: None,
        },
        &sampling,
        &[],
        AllocationEvidence::Complete,
    );
    assert!(
        text.starts_with("Completed in 5m; in the window +00:50–+02:40 (1m 50s), GPUs"),
        "{text}"
    );
    assert!(!text.contains("Completed in 1m 50s"), "{text}");
}

#[test]
fn verdict_without_samples_claims_no_absence_of_anomalies() {
    let (_tmp, model) = load_fixture(&FixtureRun::new("77003"), "bundle");
    let mut snapshot = model.stats_output.inner.clone();
    snapshot.summary = None;
    let empty = SamplingSummary {
        sample_count: 0,
        telemetry_uptime_pct: None,
        ..model.sampling.clone()
    };
    let text = build_verdict_sentence(
        &snapshot,
        VerdictScope {
            wall_seconds: Some(300.0),
            window: None,
            lanes: &[],
            metrics_enabled: true,
            sampling_adequacy: None,
        },
        &empty,
        &[],
        AllocationEvidence::Complete,
    );
    assert!(
        text.ends_with("no telemetry was recorded to assess."),
        "{text}"
    );
    assert!(!text.contains("anomalies"), "{text}");

    // When metrics were off, state that plainly instead of a telemetry failure.
    let off = build_verdict_sentence(
        &snapshot,
        VerdictScope {
            wall_seconds: Some(300.0),
            window: None,
            lanes: &[],
            metrics_enabled: false,
            sampling_adequacy: None,
        },
        &empty,
        &[],
        AllocationEvidence::Complete,
    );
    assert!(off.ends_with("metrics were off for this run."), "{off}");
    assert!(!off.contains("anomalies"), "{off}");
}

#[test]
fn service_without_any_recorded_start_gets_an_empty_not_started_lane() {
    let state = ServiceRuntimeStateFile {
        services: vec![
            crate::job::ServiceRuntimeStateEntry {
                service_name: "inference".to_string(),
                started_at: Some(1_010),
                finished_at: Some(1_200),
                last_exit_code: Some(137),
                readiness_configured: Some(true),
                ..Default::default()
            },
            crate::job::ServiceRuntimeStateEntry {
                service_name: "benchmark".to_string(),
                readiness_configured: Some(false),
                ..Default::default()
            },
        ],
        ..ServiceRuntimeStateFile::default()
    };
    // An analysis window from 1_050: the start before it keeps its sign.
    let lanes = build_service_lanes(Some(&state), 1_050, 1_160);
    assert_eq!(lanes[0].status, ServiceLaneStatus::Failed);
    assert_eq!(lanes[0].start_rel_s, -40.0);
    assert_eq!(lanes[0].ready_rel_s, None);
    assert_eq!(lanes[1].status, ServiceLaneStatus::NotStarted);
    assert_eq!(lanes[1].start_rel_s, lanes[1].end_rel_s);
}

#[test]
fn totals_evidence_follows_the_summary_class_and_keeps_the_older_reading_without_one() {
    let (_tmp, model) = load_fixture(&FixtureRun::new("77020"), "bundle");
    let mut summary = model
        .stats_output
        .inner
        .summary
        .clone()
        .expect("fixture summary");
    assert_eq!(
        model.totals_evidence,
        TotalsEvidence {
            gpu_energy: AllocationEvidence::Complete,
            idle_gpu: AllocationEvidence::Complete,
        },
        "every tick of the fixture observed its one node"
    );

    // The summary's class decides, whatever the collector scope says.
    for class in [
        AllocationEvidence::Complete,
        AllocationEvidence::LowerBound,
        AllocationEvidence::PartialNodeScope,
    ] {
        summary.allocation_evidence = Some(class);
        for supports in [true, false] {
            assert_eq!(
                totals_evidence(Some(&summary), supports),
                TotalsEvidence {
                    gpu_energy: class,
                    idle_gpu: class,
                }
            );
        }
    }

    // Without a class: gaps make both totals lower bounds, and a GPU
    // collector that did not cover the allocation withholds the idle
    // total only.
    summary.allocation_evidence = None;
    summary.coverage_ratio = Some(1.0);
    assert_eq!(
        totals_evidence(Some(&summary), true),
        TotalsEvidence {
            gpu_energy: AllocationEvidence::Complete,
            idle_gpu: AllocationEvidence::Complete,
        }
    );
    summary.coverage_ratio = Some(0.97);
    assert_eq!(
        totals_evidence(Some(&summary), true),
        TotalsEvidence {
            gpu_energy: AllocationEvidence::LowerBound,
            idle_gpu: AllocationEvidence::LowerBound,
        }
    );
    summary.coverage_ratio = Some(1.0);
    assert_eq!(
        totals_evidence(Some(&summary), false),
        TotalsEvidence {
            gpu_energy: AllocationEvidence::LowerBound,
            idle_gpu: AllocationEvidence::PartialNodeScope,
        }
    );
    assert_eq!(
        totals_evidence(None, true),
        TotalsEvidence {
            gpu_energy: AllocationEvidence::Complete,
            idle_gpu: AllocationEvidence::Complete,
        }
    );
}

#[test]
fn run_time_label_states_the_utc_date_clock_range_and_span() {
    // 2025-12-07T09:33:20Z, the first sample of the fixture.
    assert_eq!(
        utc_date_and_clock(FIXTURE_T0),
        ("2025-12-07".to_string(), "09:33:20".to_string())
    );
    assert_eq!(
        utc_date_and_clock(0),
        ("1970-01-01".to_string(), "00:00:00".to_string())
    );
    // Leap day and the last second of a year.
    assert_eq!(utc_date_and_clock(1_709_164_800).0, "2024-02-29");
    assert_eq!(
        utc_date_and_clock(1_767_225_599),
        ("2025-12-31".to_string(), "23:59:59".to_string())
    );
    assert_eq!(
        run_time_label(FIXTURE_T0, FIXTURE_T0 + 60),
        "2025-12-07 · 09:33:20–09:34:20 UTC · 1m"
    );
    // A run across midnight names both dates.
    assert_eq!(
        run_time_label(1_767_225_000, 1_767_226_200),
        "2025-12-31 23:50:00 – 2026-01-01 00:10:00 UTC · 20m"
    );
    assert_eq!(
        run_time_label(FIXTURE_T0, FIXTURE_T0),
        "2025-12-07 · 09:33:20 UTC"
    );

    let (_tmp, model) = load_fixture(&FixtureRun::new("77021"), "bundle");
    assert_eq!(
        model.run_time_label,
        "2025-12-07 · 09:33:20–09:34:20 UTC · 1m"
    );
    assert_eq!(model.run_time_basis, RunTimeBasis::Job);
}

/// Rewrites the runtime state of a written fixture job: the supervisor
/// started at +0 s, the first service at +3 s, and the job ended at
/// `job_finished_offset` (still running when `None`).
fn rewrite_state_with_a_late_first_service(
    root: &Path,
    job_id: &str,
    job_finished_offset: Option<u64>,
) {
    let finished = job_finished_offset.map(|offset| FIXTURE_T0 + offset);
    let state = serde_json::json!({
        "state_schema_version": 1,
        "revision": 2,
        "updated_at_unix": FIXTURE_T0 + 60,
        "backend": "slurm",
        "job_status": if finished.is_some() { "completed" } else { "running" },
        "job_started_at": FIXTURE_T0,
        "job_finished_at": finished,
        "services": [
            {
                "service_name": "api",
                "started_at": FIXTURE_T0 + 3,
                "ready_at": FIXTURE_T0 + 5,
                "finished_at": finished.map(|end| end - 2),
                "healthy": true
            },
            {
                "service_name": "app",
                "started_at": FIXTURE_T0 + 5,
                "finished_at": finished.map(|end| end - 1),
                "healthy": true
            }
        ]
    });
    fs::write(
        root.join(".hpc-compose").join(job_id).join("state.json"),
        state.to_string(),
    )
    .unwrap();
}

#[test]
fn run_time_label_states_the_stretch_the_wall_time_measures() {
    // The supervisor started three seconds before the first service and
    // the last sample was taken at +60 s, two seconds after the job
    // ended: first to last recorded fact is 60 s, the wall time 55 s.
    let run = FixtureRun::new("77030");
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &run);
    rewrite_state_with_a_late_first_service(tmp.path(), &run.job_id, Some(58));
    let model =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("77030"), ".", false)
            .unwrap();
    assert_eq!(
        (model.t0_unix, model.t_end_unix),
        (FIXTURE_T0, FIXTURE_T0 + 60)
    );
    assert_eq!(model.wall_seconds, Some(55.0));
    assert_eq!(
        model.run_time_label, "2025-12-07 · 09:33:23–09:34:18 UTC · 55s",
        "first service start to job end, with the wall time the tile shows"
    );
    assert_eq!(model.run_time_basis, RunTimeBasis::Job);
    // The figure caption carries the same label.
    let svg = super::super::svg::render_single_run_svg(&model, "cmd");
    assert!(
        svg.contains(">2025-12-07 · 09:33:23–09:34:18 UTC · 55s · "),
        "{svg}"
    );
    assert!(!svg.contains("09:33:20–09:34:20"));

    // A job that has not ended has no end of its own: the label falls
    // back to the first and the last recorded fact.
    rewrite_state_with_a_late_first_service(tmp.path(), &run.job_id, None);
    let model =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("77030"), ".", false)
            .unwrap();
    assert_eq!(
        model.run_time_label,
        "2025-12-07 · 09:33:20–09:34:20 UTC · 1m"
    );
    assert_eq!(model.run_time_basis, RunTimeBasis::Samples);
}

#[test]
fn run_time_window_needs_a_recorded_start_end_and_wall_time() {
    let state = |job_finished_at: Option<u64>, service_finished_at: Option<u64>| {
        serde_json::from_value::<ServiceRuntimeStateFile>(serde_json::json!({
            "job_started_at": 1000,
            "job_finished_at": job_finished_at,
            "services": [
                { "service_name": "a", "started_at": 1003, "finished_at": service_finished_at },
                { "service_name": "b", "started_at": 1010, "finished_at": service_finished_at }
            ]
        }))
        .unwrap()
    };
    let job = |start_unix, end_unix| RunTimeWindow {
        start_unix,
        end_unix,
        basis: RunTimeBasis::Job,
    };
    let samples = RunTimeWindow {
        start_unix: 1000,
        end_unix: 1100,
        basis: RunTimeBasis::Samples,
    };
    // Ended by the supervisor, or by every service having finished.
    assert_eq!(
        run_time_window(Some(&state(Some(1090), None)), Some(87.0), 1000, 1100),
        job(1003, 1090)
    );
    assert_eq!(
        run_time_window(Some(&state(None, Some(1080))), Some(77.0), 1000, 1100),
        job(1003, 1080)
    );
    assert_eq!(
        run_time_window(Some(&state(Some(1090), None)), Some(15.0), 1045, 1060),
        job(1045, 1060)
    );
    // Still running, no wall time, or no runtime state at all.
    assert_eq!(
        run_time_window(Some(&state(None, None)), Some(100.0), 1000, 1100),
        samples
    );
    assert_eq!(
        run_time_window(Some(&state(Some(1090), None)), None, 1000, 1100),
        samples
    );
    assert_eq!(run_time_window(None, Some(100.0), 1000, 1100), samples);
}

/// Rewrites the telemetry of a written fixture job as a two-node run of
/// one GPU per node, sampled every 5 s for 60 s, in which `node-02` did
/// not report from +20 s through +30 s.
fn rewrite_as_two_node_run_with_one_node_missing(root: &Path, job_id: &str) {
    let metrics_dir = root.join(".hpc-compose").join(job_id).join("metrics");
    let iso = |offset: u64| {
        let total = 20 + offset;
        format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60)
    };
    let mut gpu_lines = String::new();
    let mut coverage_lines = String::new();
    for step in (0..=60_u64).step_by(5) {
        let node_two_missing = (20..=30).contains(&step);
        let observed = if node_two_missing { 1 } else { 2 };
        coverage_lines.push_str(&format!(
            "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\
             \"observed_nodes\":{observed},\"degraded\":{node_two_missing}}}\n",
            FIXTURE_T0 + step
        ));
        for (node, uuid) in [("node-01", "gpu-01"), ("node-02", "gpu-02")] {
            if node == "node-02" && node_two_missing {
                continue;
            }
            gpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{}\",\"node\":\"{node}\",\"index\":\"0\",\"uuid\":\"{uuid}\",\
                 \"utilization_gpu\":\"80\",\"memory_used_mib\":\"4096\",\
                 \"memory_total_mib\":\"81920\",\"power_draw_w\":\"200.0\",\
                 \"power_limit_w\":\"400.0\"}}\n",
                iso(step)
            ));
        }
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
    fs::write(metrics_dir.join("coverage.jsonl"), coverage_lines).unwrap();
}

#[test]
fn a_window_only_one_node_reported_is_a_partial_span_with_broken_fleet_sums() {
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &FixtureRun::new("77022"));
    rewrite_as_two_node_run_with_one_node_missing(tmp.path(), "77022");
    let model =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("77022"), "b", false)
            .unwrap();

    assert_eq!(
        model.partial_telemetry,
        [PartialTelemetrySpan {
            start_unix: FIXTURE_T0 + 20,
            end_unix: FIXTURE_T0 + 35,
            start_rel_s: 20.0,
            end_rel_s: 35.0,
            observed_nodes: 1,
            expected_nodes: 2,
        }]
    );
    for tick in &model.ticks {
        let partial = (20.0..35.0).contains(&tick.rel_s);
        // The sums of one node are not the fleet's: no value, so the
        // line breaks instead of dipping to half.
        assert_eq!(tick.vram_used_mib.is_none(), partial, "{tick:?}");
        assert_eq!(tick.gpu_power_total_w.is_none(), partial, "{tick:?}");
        // Utilization is a mean over the GPUs that reported.
        assert_eq!(tick.gpu_util_mean_pct, Some(80.0), "{tick:?}");
        if !partial {
            assert_eq!(tick.vram_used_mib, Some(8192.0));
            assert_eq!(tick.gpu_power_total_w, Some(400.0));
        }
    }
    // The peak and the percentiles describe the whole fleet only.
    assert_eq!(model.percentiles.power_p50, Some(400.0));
    assert_eq!(model.percentiles.vram_used_peak_gib, Some(8.0));
    // The heatmap still shows the device that did report.
    let reporting = &model.device_heatmap[0];
    assert_eq!(reporting.label, "node-01 · GPU 0");
    assert!(reporting.buckets.iter().all(Option::is_some));
    let missing = &model.device_heatmap[1];
    assert!(missing.buckets[5].is_none(), "{:?}", missing.buckets);
    assert_eq!(
        model.totals_evidence.gpu_energy,
        AllocationEvidence::LowerBound
    );

    // A run observed on the same share of its nodes throughout has no
    // partial span: nothing in it was observed any better.
    let single = load_fixture(&FixtureRun::new("77023"), "b").1;
    assert!(single.partial_telemetry.is_empty());
    assert!(single.ticks.iter().all(|t| t.gpu_power_total_w.is_some()));
}

#[test]
fn cpu_chart_gaps_follow_the_cpu_collector_and_never_the_gpu_collector_alone() {
    let load = |tmp: &tempfile::TempDir, job_id: &str| {
        load_single_run_model_from_archive_with_options(tmp.path(), Some(job_id), "b", false)
            .unwrap()
    };
    let metrics_dir = |tmp: &tempfile::TempDir, job_id: &str| {
        tmp.path().join(".hpc-compose").join(job_id).join("metrics")
    };
    let cpu_samples_without = |missing: std::ops::RangeInclusive<u64>| {
        (0..=60_u64)
            .step_by(5)
            .filter(|step| !missing.contains(step))
            .map(|step| {
                let total = 20 + step;
                format!(
                    "{{\"sampled_at\":\"2025-12-07T09:{:02}:{:02}Z\",\"node\":\"node-01\",\
                     \"cpu_util_pct\":45.0}}\n",
                    33 + total / 60,
                    total % 60
                )
            })
            .collect::<String>()
    };

    // The GPU collector alone was out from +25 s through +40 s: the GPU
    // charts are hatched, the CPU chart kept its samples and is not.
    let mut gpu_outage = FixtureRun::new("77040");
    gpu_outage.with_outage = true;
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &gpu_outage);
    let model = load(&tmp, "77040");
    assert_eq!(
        merge_outage_windows(&model.coverage_windows),
        [RelativeSpan {
            start_rel_s: 25.0,
            end_rel_s: 45.0
        }]
    );
    assert_eq!(model.cpu_telemetry_gaps, ChartTelemetryGaps::default());

    // The CPU collector alone lost its samples and recorded no coverage
    // events: the CPU chart is hatched where the samples are missing, from
    // one tick spacing after the last one, and the GPU charts are not.
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &FixtureRun::new("77041"));
    fs::write(
        metrics_dir(&tmp, "77041").join("cpu.jsonl"),
        cpu_samples_without(25..=40),
    )
    .unwrap();
    let model = load(&tmp, "77041");
    assert!(merge_outage_windows(&model.coverage_windows).is_empty());
    assert!(model.partial_telemetry.is_empty());
    assert_eq!(
        model.cpu_telemetry_gaps,
        ChartTelemetryGaps {
            outages: vec![RelativeSpan {
                start_rel_s: 25.0,
                end_rel_s: 45.0
            }],
            partial: Vec::new(),
        }
    );
    // Two tick spacings between CPU samples are not a gap.
    fs::write(
        metrics_dir(&tmp, "77041").join("cpu.jsonl"),
        cpu_samples_without(25..=25),
    )
    .unwrap();
    assert_eq!(
        load(&tmp, "77041").cpu_telemetry_gaps,
        ChartTelemetryGaps::default()
    );

    // With coverage events of the CPU collector, the chart follows them:
    // nobody reported at +10 s and +15 s, one of two nodes from +40 s
    // through +50 s. The samples in `cpu.jsonl` are complete and ignored.
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &FixtureRun::new("77042"));
    let coverage_path = metrics_dir(&tmp, "77042").join("coverage.jsonl");
    let mut coverage_lines = fs::read_to_string(&coverage_path).unwrap();
    for step in (0..=60_u64).step_by(5) {
        let observed = match step {
            10 | 15 => 0,
            40..=50 => 1,
            _ => 2,
        };
        coverage_lines.push_str(&format!(
            "{{\"ts\":{},\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\
             \"observed_nodes\":{observed},\"degraded\":{}}}\n",
            FIXTURE_T0 + step,
            observed < 2
        ));
    }
    fs::write(&coverage_path, coverage_lines).unwrap();
    let model = load(&tmp, "77042");
    assert!(merge_outage_windows(&model.coverage_windows).is_empty());
    assert!(model.partial_telemetry.is_empty());
    assert_eq!(
        model.cpu_telemetry_gaps,
        ChartTelemetryGaps {
            outages: vec![RelativeSpan {
                start_rel_s: 10.0,
                end_rel_s: 20.0
            }],
            partial: vec![PartialTelemetrySpan {
                start_unix: FIXTURE_T0 + 40,
                end_unix: FIXTURE_T0 + 55,
                start_rel_s: 40.0,
                end_rel_s: 55.0,
                observed_nodes: 1,
                expected_nodes: 2,
            }],
        }
    );
}

#[test]
fn a_service_without_a_readiness_probe_runs_from_its_start() {
    let state: ServiceRuntimeStateFile = serde_json::from_value(serde_json::json!({
        "state_schema_version": 1,
        "job_started_at": 1000,
        "job_finished_at": 1100,
        "services": [
            { "service_name": "stage", "started_at": 1000, "finished_at": 1040,
              "readiness_configured": false, "completed_successfully": true, "last_exit_code": 0 },
            { "service_name": "head", "started_at": 1040, "ready_at": 1050, "finished_at": 1100,
              "readiness_configured": true, "healthy": true },
            { "service_name": "stuck", "started_at": 1040, "finished_at": 1100,
              "readiness_configured": true },
            { "service_name": "legacy", "started_at": 1000, "finished_at": 1100 }
        ]
    }))
    .unwrap();
    let lanes = build_service_lanes(Some(&state), 1000, 1100);
    let stated: Vec<(&str, Option<bool>, bool)> = lanes
        .iter()
        .map(|lane| {
            (
                lane.service.as_str(),
                lane.readiness_probe,
                lane.runs_without_readiness_probe(),
            )
        })
        .collect();
    assert_eq!(
        stated,
        [
            ("stage", Some(false), true),
            ("head", Some(true), false),
            // A declared probe that never passed is a boot that never
            // ended, and a state that does not say stays as it was.
            ("stuck", Some(true), false),
            ("legacy", None, false),
        ]
    );
}

#[test]
fn integrator_input_keeps_file_order_raw_values_and_every_collector() {
    let row =
        |value: serde_json::Value| -> GpuDeviceSampleRow { serde_json::from_value(value).unwrap() };
    let rows = vec![
        row(serde_json::json!({
            "sampled_at": "2025-12-07T09:33:25Z", "node": "n2", "uuid": "GPU-B",
            "utilization_gpu": " 40 ", "power_draw_w": "-1"
        })),
        row(serde_json::json!({
            "sampled_at": "2025-12-07T09:33:20Z", "node": "n1", "uuid": "GPU-A",
            "utilization_gpu": "90.5", "power_draw_w": "250.25"
        })),
        row(serde_json::json!({
            "sampled_at": "not a time", "node": "n1", "uuid": "GPU-A",
            "utilization_gpu": "1", "power_draw_w": "1"
        })),
        row(serde_json::json!({
            "sampled_at": "2025-12-07T09:33:20Z", "node": "n1", "device_kind": "mig",
            "parent_uuid": "GPU-A", "uuid": "MIG-A1", "utilization_gpu": null,
            "power_draw_w": null
        })),
        row(serde_json::json!({
            "sampled_at": "2025-12-07T09:33:20Z", "index": " ", "utilization_gpu": "inf"
        })),
    ];
    let events: Vec<CoverageEvent> = [
        ("gpu", "allocation", 2, 1, true),
        ("cpu", "batch_node", 2, 2, false),
    ]
    .into_iter()
    .map(|(collector, scope, expected, observed, degraded)| {
        serde_json::from_value(serde_json::json!({
            "ts": FIXTURE_T0 + 5,
            "collector": collector,
            "scope": scope,
            "expected_nodes": expected,
            "observed_nodes": observed,
            "degraded": degraded
        }))
        .unwrap()
    })
    .collect();
    let input = build_integrator_input(&rows, &events, FIXTURE_T0, None);
    assert_eq!(
        serde_json::to_value(&input).unwrap(),
        serde_json::json!({
            "sampler_interval_seconds": null,
            "names": ["", "0", "GPU-A", "GPU-B", "MIG-A1", "n1", "n2"],
            "gpu_samples": [
                // File order; a negative reading is kept for the
                // integrator to drop, the row without a time is not a
                // sample at all.
                [5, 6, 3, 40.0, -1.0, 0],
                [0, 5, 2, 90.5, 250.25, 0],
                [0, 5, 4, null, null, 2, 2],
                // No node, no UUID, a blank index, a non-finite value.
                [0, 0, 1, null, null, 1],
            ],
            "coverage_events": [
                [5, "gpu", "allocation", 2, 1, 1],
                [5, "cpu", "batch_node", 2, 2, 0],
            ],
        })
    );
}

/// The excerpt lines around `offset` of a log held whole in memory.
fn whole_lines_around(bytes: &[u8], offset: usize) -> Vec<String> {
    LogWindow::whole(bytes).whole_lines_around(offset as u64)
}

#[test]
fn a_log_excerpt_reads_only_its_window_and_gives_the_lines_of_the_whole_log() {
    // 12 000 numbered lines of 20 bytes, one line of 9 000 bytes without
    // a break in the middle, and a last line without a line break.
    let mut log = String::new();
    for n in 1..=6000 {
        log.push_str(&format!("line {n:05} {}\n", "x".repeat(8)));
    }
    let endless_from = log.len();
    log.push_str(&"y".repeat(9000));
    log.push('\n');
    for n in 6001..=12_000 {
        log.push_str(&format!("line {n:05} {}\n", "x".repeat(8)));
    }
    log.push_str("last line without a break");
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("big.log");
    fs::write(&path, &log).unwrap();
    let len = log.len();
    assert!(len > 240_000);

    let reach = LOG_EXCERPT_RADIUS_BYTES + LOG_EXCERPT_LINE_SEARCH_BYTES;
    for offset in [
        0,
        7,
        reach - 1,
        reach,
        reach + 1,
        60_000,
        endless_from - 3,
        endless_from + 4500,
        endless_from + 8990,
        len - reach,
        len - 30,
        len,
        len + 5000,
    ] {
        let window = LogWindow::read_around(&path, offset as u64).unwrap();
        assert!(
            window.bytes.len() <= 2 * reach,
            "offset {offset}: read {} bytes",
            window.bytes.len()
        );
        let lines = window.whole_lines_around(offset as u64);
        assert_eq!(
            lines,
            whole_lines_around(log.as_bytes(), offset),
            "offset {offset}"
        );
        assert!(!lines.is_empty(), "offset {offset}");
    }
    // Spot checks of what the lines are: whole numbered lines in the
    // middle, the cut line marked on both sides, the unterminated end.
    let middle = LogWindow::read_around(&path, 60_000)
        .unwrap()
        .whole_lines_around(60_000);
    assert_eq!(middle.len(), 6);
    assert!(middle.iter().all(|line| line.len() == 19), "{middle:?}");
    assert!(middle.contains(&"line 03001 xxxxxxxx".to_string()));
    let cut = LogWindow::read_around(&path, (endless_from + 4500) as u64)
        .unwrap()
        .whole_lines_around((endless_from + 4500) as u64);
    assert_eq!(cut.len(), 1);
    assert!(cut[0].starts_with('…') && cut[0].ends_with('…'), "{cut:?}");
    let end = LogWindow::read_around(&path, len as u64)
        .unwrap()
        .whole_lines_around(len as u64);
    assert_eq!(
        end.last().map(String::as_str),
        Some("last line without a break")
    );
}

#[cfg(unix)]
#[test]
fn log_text_is_read_only_from_regular_files_inside_the_log_directory() {
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &FixtureRun::new("77050"));
    let outside = tempfile::tempdir().unwrap();
    let job_dir = tmp.path().join(".hpc-compose/77050");
    let logs = job_dir.join("logs");

    // A log outside the log directory that a climbing service name reaches.
    fs::write(
        tmp.path().join(".hpc-compose/outside.log"),
        "ERROR SECRET-CLIMB\n",
    )
    .unwrap();
    // A symlink planted in the log directory that leads out of the archive.
    fs::write(outside.path().join("secret.txt"), "ERROR SECRET-LINK\n").unwrap();
    std::os::unix::fs::symlink(outside.path().join("secret.txt"), logs.join("evil.log")).unwrap();
    // A real log in the log directory of a service the run does not list.
    fs::write(logs.join("ghost.log"), "ERROR SECRET-UNLISTED\n").unwrap();

    let mut events = fs::read_to_string(job_dir.join("events.jsonl")).unwrap();
    for (seq, service) in [
        (6, "../../outside"),
        (7, "evil"),
        (8, "ghost"),
        (9, ".."),
        (10, "logs/api"),
        (11, ""),
        (12, "app"),
    ] {
        events.push_str(&format!(
            "{{\"seq\":{seq},\"ts_unix\":{},\"attempt\":0,\"kind\":\"service.started\",\
             \"service\":{},\"log_offset\":3}}\n",
            FIXTURE_T0 + 20,
            serde_json::json!(service)
        ));
    }
    fs::write(job_dir.join("events.jsonl"), events).unwrap();

    let model =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("77050"), "b", false)
            .unwrap();
    // The listed service keeps its excerpt; nothing else is followed.
    assert_eq!(
        model.log_excerpts,
        [ReportLogExcerpt {
            service: "app".to_string(),
            log_offset: 3,
            lines: vec!["INFO loading model".to_string(), "INFO done".to_string()],
        }]
    );
    assert!(
        model
            .log_findings
            .iter()
            .all(|findings| findings.label != "evil" && findings.label != "ghost")
    );
    let payload = serde_json::to_string(&model).unwrap();
    assert!(!payload.contains("SECRET"), "text from outside the logs");

    // Even a record that lists the planted names as services of the run
    // gets no text through them: the path check alone holds.
    let canonical_root = fs::canonicalize(tmp.path()).unwrap();
    let mut record = load_submission_record_from_archive_root(tmp.path(), Some("77050"))
        .expect("fixture record");
    let canonical_logs = fs::canonicalize(&logs).unwrap();
    record
        .service_logs
        .insert("evil".to_string(), canonical_logs.join("evil.log"));
    record.service_logs.insert(
        "outside".to_string(),
        canonical_logs.join("../../outside.log"),
    );
    let event = |service: &str| -> JobEvent {
        serde_json::from_value(serde_json::json!({
            "seq": 1, "ts_unix": FIXTURE_T0, "attempt": 0, "kind": "service.started",
            "service": service, "log_offset": 3
        }))
        .unwrap()
    };
    let named = [event("evil"), event("../../outside"), event("api")];
    let excerpts = build_log_excerpts(&record, None, &canonical_root, false, &named);
    assert_eq!(excerpts.len(), 1, "{excerpts:?}");
    assert_eq!(excerpts[0].service, "api");
    // The warning and error lines of the planted logs are not listed
    // either, although both files hold an error line.
    let findings = build_log_findings(&record, &canonical_root, false);
    assert!(
        findings
            .iter()
            .all(|found| found.lines.iter().all(|line| !line.text.contains("SECRET"))),
        "{findings:?}"
    );
    assert!(
        findings
            .iter()
            .all(|found| found.label != "evil" && found.label != "outside")
    );

    // The helpers: a directory outside the archive root is no place to
    // read from, and a file counts only directly inside its directory.
    assert!(confined_dir(outside.path(), &canonical_root).is_none());
    assert_eq!(
        confined_dir(&logs, &canonical_root),
        Some(canonical_logs.clone())
    );
    assert_eq!(
        confined_file(&logs.join("app.log"), &canonical_logs),
        Some(canonical_logs.join("app.log"))
    );
    assert!(confined_file(&logs.join("evil.log"), &canonical_logs).is_none());
    assert!(confined_file(&logs.join("../../outside.log"), &canonical_logs).is_none());
    assert!(confined_file(&logs.join("missing.log"), &canonical_logs).is_none());
    assert!(
        confined_file(&logs, &canonical_root.join(".hpc-compose/77050")).is_none(),
        "a directory is not a file"
    );
    for (name, plain) in [
        ("app", true),
        ("a.b-c_d", true),
        ("", false),
        (".", false),
        ("..", false),
        ("a..b", false),
        ("a/b", false),
        ("a\\b", false),
    ] {
        assert_eq!(is_plain_log_name(name), plain, "{name:?}");
    }
}

#[test]
fn log_excerpts_start_and_end_on_line_boundaries() {
    // 40 lines of 20 bytes each; an offset in the middle of line 20.
    let log: String = (1..=40)
        .map(|n| format!("line {n:02} {}\n", "x".repeat(11)))
        .collect();
    assert_eq!(log.len(), 40 * 20);
    let lines = whole_lines_around(log.as_bytes(), 19 * 20 + 7);
    assert_eq!(lines.len(), 6);
    assert!(
        lines
            .iter()
            .all(|line| line.starts_with("line ") && line.len() == 19),
        "{lines:?}"
    );
    assert!(lines.iter().any(|line| line.starts_with("line 20 ")));

    // At the very end of the log: its last lines, whole.
    let tail = whole_lines_around(log.as_bytes(), log.len());
    assert_eq!(tail.last().map(String::as_str), Some("line 40 xxxxxxxxxxx"));
    assert!(
        tail.iter().all(|line| line.starts_with("line ")),
        "{tail:?}"
    );

    // Terminal colors are removed, and a line too long to find its
    // boundaries says where it was cut.
    let colored = b"\x1b[31mERROR\x1b[0m boom\nnext\n";
    assert_eq!(whole_lines_around(colored, 3), ["ERROR boom", "next"]);
    let endless = "y".repeat(10_000);
    let cut = whole_lines_around(endless.as_bytes(), 5_000);
    assert_eq!(cut.len(), 1);
    assert!(cut[0].starts_with('…') && cut[0].ends_with('…'), "{cut:?}");
    assert!(whole_lines_around(b"", 0).is_empty());
}

#[test]
fn log_findings_list_the_first_error_and_warning_lines_with_line_numbers() {
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &FixtureRun::new("77024"));
    let logs = tmp.path().join(".hpc-compose/77024/logs");
    let mut app = String::from("INFO start\n");
    for n in 1..=7 {
        app.push_str(&format!("\u{1b}[33mWARNING\u{1b}[0m slow batch {n}\n"));
    }
    app.push_str(
        "INFO still going\nERROR CUDA out of memory\nTraceback (most recent call last):\n",
    );
    fs::write(logs.join("app.log"), &app).unwrap();
    fs::write(logs.join("batch.out"), "warn: node drained\n").unwrap();

    let model =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("77024"), "b", false)
            .unwrap();
    let labels: Vec<&str> = model
        .log_findings
        .iter()
        .map(|f| f.label.as_str())
        .collect();
    assert_eq!(labels, ["app", "batch"], "the clean api log lists nothing");

    let app = &model.log_findings[0];
    assert_eq!((app.error_lines, app.warning_lines), (2, 7));
    let listed: Vec<(u64, LogSeverity, &str)> = app
        .lines
        .iter()
        .map(|line| (line.line_number, line.severity, line.text.as_str()))
        .collect();
    assert_eq!(
        listed,
        [
            // Both errors, and the first three of the seven warnings.
            (2, LogSeverity::Warn, "WARNING slow batch 1"),
            (3, LogSeverity::Warn, "WARNING slow batch 2"),
            (4, LogSeverity::Warn, "WARNING slow batch 3"),
            (10, LogSeverity::Error, "ERROR CUDA out of memory"),
            (11, LogSeverity::Error, "Traceback (most recent call last):"),
        ]
    );
    let serialized = serde_json::to_value(&app.lines).expect("serialize log lines");
    assert_eq!(serialized[0]["severity"], "warning");
    assert_eq!(serialized[3]["severity"], "error");
    // The counts are the ones the files inventory states for the log.
    let entry = model
        .files_inventory
        .entries
        .iter()
        .find(|entry| entry.kind == "log" && entry.label == "app")
        .unwrap();
    assert_eq!(entry.error_lines, Some(app.error_lines));
    assert_eq!(entry.warning_lines, Some(app.warning_lines));
    assert_eq!(model.log_findings[1].lines[0].text, "warn: node drained");
    assert_eq!(model.log_findings[1].lines[0].line_number, 1);
}

#[test]
fn largest_gap_never_exceeds_the_unobserved_time_of_a_fixture_run() {
    for (job_id, with_outage) in [("77025", false), ("77026", true)] {
        let mut run = FixtureRun::new(job_id);
        run.with_outage = with_outage;
        let (_tmp, model) = load_fixture(&run, "bundle");
        let unobserved = model
            .stats_output
            .inner
            .summary
            .as_ref()
            .map(|summary| summary.uncovered_seconds)
            .expect("fixture summary");
        assert!(
            model.sampling.largest_gap_s <= unobserved,
            "largest gap {} s, unobserved {} s",
            model.sampling.largest_gap_s,
            unobserved
        );
    }
    // The same holds when the sampler wrote nothing from +25 s through
    // +45 s: the stretch between the ticks at +20 s and +50 s is 30 s, of
    // which one 5 s interval is credited to the tick before it.
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &FixtureRun::new("77027"));
    let metrics_dir = tmp.path().join(".hpc-compose/77027/metrics");
    let stalled: Vec<String> = (25..=45_u64)
        .step_by(5)
        .map(|step| {
            format!(
                "2025-12-07T09:{:02}:{:02}Z",
                33 + (20 + step) / 60,
                (20 + step) % 60
            )
        })
        .collect();
    for name in ["gpu.jsonl", "cpu.jsonl", "coverage.jsonl"] {
        let kept: String = fs::read_to_string(metrics_dir.join(name))
            .unwrap()
            .lines()
            .filter(|line| !stalled.iter().any(|at| line.contains(at.as_str())))
            .map(|line| format!("{line}\n"))
            .collect();
        fs::write(metrics_dir.join(name), kept).unwrap();
    }
    let model =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("77027"), "b", false)
            .unwrap();
    let summary = model.stats_output.inner.summary.as_ref().unwrap();
    assert_eq!(model.sampling.largest_gap_s, 25.0);
    assert_eq!(summary.uncovered_seconds, 25.0);
    assert_eq!(summary.coverage_ratio, Some(35.0 / 60.0));
    let stalled_windows: Vec<(f64, f64, f64)> = model
        .coverage_windows
        .iter()
        .filter(|window| window.observed_fraction <= 0.0)
        .map(|window| {
            (
                window.start_rel_s,
                window.end_rel_s,
                window.observed_fraction,
            )
        })
        .collect();
    assert_eq!(stalled_windows, [(25.0, 50.0, 0.0)]);
}

#[test]
fn display_name_skips_generic_compose_stems() {
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &FixtureRun::new("77004"));
    let record = load_submission_record_from_archive_root(tmp.path(), Some("77004")).unwrap();
    let unnamed = ServiceGraph::default();
    let mut specific = record.clone();
    specific.compose_file = PathBuf::from("/x/llm-serving.yaml");
    assert_eq!(report_display_name(&unnamed, &specific), "llm-serving");
    let mut generic = record;
    generic.compose_file = PathBuf::from("/x/docker-compose.yml");
    assert_eq!(report_display_name(&unnamed, &generic), "Job 77004");
    let named = ServiceGraph {
        job_name: Some("  bench  ".to_string()),
        ..ServiceGraph::default()
    };
    assert_eq!(report_display_name(&named, &generic), "bench");
}

#[test]
fn heatmap_buckets_hold_samples_until_gaps_and_label_devices() {
    let grid = HeatmapGrid {
        t0_unix: 1000,
        span: 20.0,
        bucket_count: 4,
        interval: 5.0,
    };
    // 1000 holds to 1005; 1005 holds one interval (next sample is 15 s
    // away); 1020 sits exactly at the span end and counts as a point.
    let buckets = grid.bucket(&[(1000, 10.0), (1005, 30.0), (1020, 90.0)], &[]);
    assert_eq!(buckets, [Some(10.0), Some(30.0), None, Some(90.0)]);
    // An outage between two close samples stops the hold.
    let outage = grid.bucket(&[(1000, 10.0), (1010, 50.0)], &[(4.0, 6.0)]);
    assert_eq!(outage, [Some(10.0), None, Some(50.0), None]);
    // Samples past the span are ignored.
    assert_eq!(grid.bucket(&[(1100, 10.0)], &[]), [None, None, None, None]);

    // A row is labelled with the display name of its device.
    assert_eq!(heatmap_device_label("node-02", "GPU 2"), "node-02 · GPU 2");
    assert_eq!(heatmap_device_label("", "GPU 3"), "GPU 3");
    assert_eq!(
        heatmap_device_label("node-01", "gpu-01"),
        "node-01 · gpu-01"
    );
    assert_eq!(
        heatmap_device_label("n", "GPU 1 slice 0"),
        "n · GPU 1 slice 0"
    );
    // Without a recorded index the name is the UUID, which is shortened.
    assert_eq!(
        heatmap_device_label("n", "GPU-1234567890abcdef"),
        "n · GPU-12345678…"
    );
    assert!(build_device_heatmap(&[], &[], &[], 0, 10, 5, &[]).is_empty());
}

/// A device series of node `n`, keyed by `device` and named by `index`.
fn indexed_series(device: &str, index: u64, samples: &[(u64, f64)]) -> DeviceSeries {
    DeviceSeries {
        node: "n".to_string(),
        device: device.to_string(),
        name: format!("GPU {index}"),
        index: Some(index),
        samples: samples.to_vec(),
    }
}

#[test]
fn heatmap_rows_are_named_by_index_and_flag_the_device_the_finding_names() {
    // Keyed by UUID, listed by index: the order of the series is kept.
    let series = [
        indexed_series("GPU-ffff", 9, &[(1000, 80.0), (1005, 80.0)]),
        indexed_series("GPU-0000", 10, &[(1000, 80.0), (1005, 80.0)]),
    ];
    let imbalance = |lagging: &str| PatternFinding {
        id: "gpu_imbalance".to_string(),
        severity: crate::insight::patterns::PatternSeverity::Warn,
        title: "Uneven GPU utilization".to_string(),
        short_summary: String::new(),
        summary: String::new(),
        window_rel_s: None,
        evidence: vec![("lagging".to_string(), lagging.to_string())],
    };
    let rows = |finding: &PatternFinding| -> Vec<(String, bool)> {
        build_device_heatmap(
            &series,
            &[],
            &[],
            1000,
            1010,
            5,
            std::slice::from_ref(finding),
        )
        .into_iter()
        .map(|row| (row.label, row.lagging))
        .collect()
    };
    // The finding names the device as `device_on_node` does, and the
    // row with that name carries the badge.
    assert_eq!(
        rows(&imbalance(&device_on_node("n", "GPU 10"))),
        [
            ("n · GPU 9".to_string(), false),
            ("n · GPU 10".to_string(), true)
        ]
    );
    // A device key is no name: it flags nothing.
    assert_eq!(
        rows(&imbalance("n/GPU-0000")),
        [
            ("n · GPU 9".to_string(), false),
            ("n · GPU 10".to_string(), false)
        ]
    );
}

#[test]
fn heatmap_takes_mean_p95_and_lagging_from_the_shared_active_means() {
    let series = |device: &str, samples: &[(u64, f64)]| DeviceSeries {
        node: "n".to_string(),
        device: device.to_string(),
        name: device.to_string(),
        index: None,
        samples: samples.to_vec(),
    };
    let active = |device: &str, mean_pct: f64, p95_pct: f64| DeviceActiveMean {
        node: "n".to_string(),
        device: device.to_string(),
        name: device.to_string(),
        index: None,
        mean_pct,
        p95_pct,
        sample_count: 1,
    };
    // Each device idles at +0 s and works at +5 s; only +5 s is active.
    let rows = build_device_heatmap(
        &[
            series("a", &[(1000, 1.0), (1005, 90.0)]),
            series("b", &[(1000, 1.0), (1005, 60.0)]),
            series("c", &[]),
        ],
        &[active("a", 90.0, 90.0), active("b", 60.0, 61.234)],
        &[],
        1000,
        1010,
        5,
        &[],
    );
    let stated: Vec<(Option<f64>, Option<f64>, bool)> = rows
        .iter()
        .map(|row| (row.mean_pct, row.p95_pct, row.lagging))
        .collect();
    assert_eq!(
        stated,
        [
            (Some(90.0), Some(90.0), false),
            // 15 pp below the median of the shared means (75 %).
            (Some(60.0), Some(61.23), true),
            // A device without readings in the active window states none.
            (None, None, false),
        ]
    );
    // The buckets still show the whole run.
    assert_eq!(rows[0].buckets, [Some(1.0), Some(90.0)]);
}

#[test]
fn heatmap_rows_of_mig_enabled_boards_are_marked_and_state_their_slices() {
    // Two MIG-enabled boards on node-01 exactly as the sampler writes
    // them: the board reports memory and power but no utilization, and
    // its slices carry no values. A third GPU is an ordinary one.
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &FixtureRun::new("77060"));
    let metrics_dir = tmp.path().join(".hpc-compose/77060/metrics");
    let mut gpu_lines = String::new();
    for step in (0..=60_u64).step_by(5) {
        let total = 20 + step;
        let at = format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60);
        for (index, uuid, util) in [
            ("0", "gpu-01", serde_json::Value::Null),
            ("1", "gpu-02", serde_json::Value::Null),
            ("2", "gpu-03", serde_json::json!("70")),
        ] {
            gpu_lines.push_str(&format!(
                "{}\n",
                serde_json::json!({
                    "sampled_at": at, "node": "node-01", "device_kind": "physical",
                    "index": index, "uuid": uuid, "utilization_gpu": util,
                    "memory_used_mib": "4096", "memory_total_mib": "81920",
                    "power_draw_w": "200.0", "power_limit_w": "400.0"
                })
            ));
        }
        for (parent, uuid, profile) in [
            ("gpu-01", "mig-01-0", serde_json::json!("3g.40gb")),
            ("gpu-01", "mig-01-1", serde_json::json!("3g.40gb")),
            // The profile of this board's slice was not recorded.
            ("gpu-02", "mig-02-0", serde_json::Value::Null),
        ] {
            gpu_lines.push_str(&format!(
                "{}\n",
                serde_json::json!({
                    "sampled_at": at, "node": "node-01", "device_kind": "mig",
                    "parent_uuid": parent, "mig_profile": profile, "uuid": uuid,
                    "utilization_gpu": null, "memory_used_mib": null,
                    "memory_total_mib": null, "power_draw_w": null, "power_limit_w": null
                })
            ));
        }
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
    let model =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("77060"), "b", false)
            .unwrap();
    let rows: Vec<(&str, bool, Option<&str>, bool)> = model
        .device_heatmap
        .iter()
        .map(|row| {
            (
                row.label.as_str(),
                row.mig_board,
                row.mig_slices.as_deref(),
                row.buckets.iter().all(Option::is_none),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            // Not observed, and marked as a board that cannot report it.
            // A MIG-enabled board is named by its index like any GPU.
            ("node-01 · GPU 0", true, Some("2 × 3g.40gb"), true),
            ("node-01 · GPU 1", true, None, true),
            ("node-01 · GPU 2", false, None, false),
        ]
    );
    // Only the rows of MIG boards carry the two fields in the payload.
    let payload = serde_json::to_value(&model.device_heatmap).unwrap();
    assert_eq!(payload[0]["mig_board"], true);
    assert_eq!(payload[0]["mig_slices"], "2 × 3g.40gb");
    assert!(payload[1].get("mig_slices").is_none());
    assert!(payload[2].get("mig_board").is_none());

    assert_eq!(format_mig_slices(&[]), None);
    assert_eq!(
        format_mig_slices(&[("1g.10gb".to_string(), 2), ("3g.40gb".to_string(), 1)]).as_deref(),
        Some("2 × 1g.10gb + 1 × 3g.40gb")
    );
    // A board is matched by node and device: the same key elsewhere is
    // another GPU.
    let series = |node: &str| DeviceSeries {
        node: node.to_string(),
        device: "GPU-P".to_string(),
        name: "GPU 0".to_string(),
        index: Some(0),
        samples: Vec::new(),
    };
    let devices = [series("n1"), series("n2")];
    let mut rows = build_device_heatmap(&devices, &[], &[], 1000, 1010, 5, &[]);
    mark_mig_boards(
        &mut rows,
        &devices,
        &[MigBoard {
            node: "n2".to_string(),
            device: "GPU-P".to_string(),
            slices_by_profile: vec![("7g.80gb".to_string(), 1)],
        }],
    );
    assert!(!rows[0].mig_board && rows[1].mig_board);
    assert_eq!(rows[1].mig_slices.as_deref(), Some("1 × 7g.80gb"));
}

#[test]
fn live_quick_commands_offer_shell_while_running_and_quote_arguments() {
    let live = report_quick_commands(
        "123",
        ReportSource::from_archive_label(LIVE_ARCHIVE_LABEL),
        Some("my app"),
    );
    let shell = live
        .iter()
        .find(|(label, _)| label == "Interactive shell")
        .unwrap();
    assert_eq!(shell.1, "hpc-compose shell --service 'my app' --job-id 123");
    let archive = report_quick_commands(
        "123",
        ReportSource::from_archive_label("/data/run bundle"),
        None,
    );
    assert!(
        archive[0]
            .1
            .contains("--archive-root '/data/run bundle' --job-id 123")
    );
    // An archive replay names the option with the placeholder: it is an
    // archive command although the label is the one a live report carries.
    let replay =
        report_quick_commands("123", ReportSource::Archive(ARCHIVE_ROOT_PLACEHOLDER), None);
    assert_eq!(
        replay[0].1,
        "hpc-compose logs --archive-root '<archive-root>' --job-id 123 --lines 200"
    );
    assert!(
        replay.iter().all(|(_, command)| {
            command.contains(" --archive-root '<archive-root>' --job-id 123")
        })
    );
}

#[test]
fn replay_label_keeps_a_relative_directory_and_hides_an_absolute_one() {
    // As typed, so the commands run as copied from the same directory.
    assert_eq!(
        replay_archive_label(Path::new("run-archive")),
        "run-archive"
    );
    assert_eq!(replay_archive_label(Path::new(".")), ".");
    assert_eq!(
        replay_archive_label(Path::new("../runs/run 7")),
        "../runs/run 7"
    );
    // An absolute directory is a place on the rendering machine.
    assert_eq!(
        replay_archive_label(Path::new("/srv/archives/run-7")),
        ARCHIVE_ROOT_PLACEHOLDER
    );
    assert_eq!(
        replay_archive_label(Path::new("")),
        ARCHIVE_ROOT_PLACEHOLDER
    );

    let replay = report_quick_commands(
        "123",
        ReportSource::Archive(replay_archive_label(Path::new("../runs/run 7"))),
        None,
    );
    assert_eq!(
        replay[0].1,
        "hpc-compose logs --archive-root '../runs/run 7' --job-id 123 --lines 200"
    );
}

#[test]
fn number_formatting_is_stable() {
    assert_eq!(format_duration_short(44.6), "45s");
    assert_eq!(format_duration_short(65.0), "1m 05s");
    assert_eq!(format_duration_short(8040.0), "2h 14m");
    assert_eq!(format_duration_short(f64::NAN), "—");
    // The report writes durations as the CLI, `watch` and the menu bar
    // do: a zero minor unit is dropped, and days are a unit.
    for seconds in [
        0u64, 59, 60, 2_280, 3_599, 3_600, 7_200, 86_399, 86_400, 183_600,
    ] {
        assert_eq!(
            format_duration_short(seconds as f64),
            crate::time_util::format_duration_human(seconds),
            "{seconds} s"
        );
    }
    assert_eq!(format_duration_short(2_280.0), "38m");
    assert_eq!(format_duration_short(7_200.0), "2h");
    assert_eq!(format_duration_short(183_600.0), "2d 03h");
    assert_eq!(format_energy_wh(2.891), "2.89 Wh");
    assert_eq!(format_energy_wh(12.44), "12.4 Wh");
    assert_eq!(format_energy_wh(340.2), "340.2 Wh");
    assert_eq!(format_energy_wh(1250.0), "1.25 kWh");
    assert_eq!(FIXTURE_T0, 1_765_100_000);
}

#[test]
fn verdict_sentence_floors_sub_100_uptime_and_avoids_largest_gap_0s_on_partial_nodes() {
    let (_tmp, model) = load_fixture(&FixtureRun::new("77090"), "bundle");
    let mut snap = model.stats_output.inner.clone();
    if let Some(summary) = snap.summary.as_mut() {
        summary.uncovered_seconds = 12.0;
    }
    let partial = SamplingSummary {
        telemetry_uptime_pct: Some(99.96),
        largest_gap_s: 0.0,
        ..model.sampling.clone()
    };
    let sentence = build_verdict_sentence(
        &snap,
        VerdictScope {
            wall_seconds: Some(60.0),
            window: None,
            lanes: &[],
            metrics_enabled: true,
            sampling_adequacy: None,
        },
        &partial,
        &[],
        AllocationEvidence::PartialNodeScope,
    );
    assert!(
        sentence.contains(
            "telemetry uptime was 99.9% of node-time (partial node coverage, 12s unobserved)"
        ),
        "{sentence}"
    );
    assert!(!sentence.contains("100.0%"), "{sentence}");
    assert!(!sentence.contains("largest gap 0s"), "{sentence}");

    // LowerBound states lower bounds without mislabeling as partial node coverage.
    let lower = build_verdict_sentence(
        &snap,
        VerdictScope {
            wall_seconds: Some(60.0),
            window: None,
            lanes: &[],
            metrics_enabled: true,
            sampling_adequacy: None,
        },
        &partial,
        &[],
        AllocationEvidence::LowerBound,
    );
    assert!(
        lower.contains("measured 99.9% of the run (12s not measured; totals are lower bounds)"),
        "{lower}"
    );
    assert!(!lower.contains("partial node coverage"), "{lower}");

    // Complete with a short unobserved tail never says partial node coverage or lower bounds.
    if let Some(summary) = snap.summary.as_mut() {
        summary.uncovered_seconds = 4.0;
    }
    let tail = SamplingSummary {
        telemetry_uptime_pct: Some(96.85),
        largest_gap_s: 0.0,
        ..model.sampling.clone()
    };
    let complete_tail = build_verdict_sentence(
        &snap,
        VerdictScope {
            wall_seconds: Some(127.0),
            window: None,
            lanes: &[],
            metrics_enabled: true,
            sampling_adequacy: None,
        },
        &tail,
        &[],
        AllocationEvidence::Complete,
    );
    assert!(
        complete_tail.contains("measured 96.8% of the run (last 4s after sampler stopped)"),
        "{complete_tail}"
    );
    assert!(
        !complete_tail.contains("partial node coverage"),
        "{complete_tail}"
    );
    assert!(!complete_tail.contains("lower bounds"), "{complete_tail}");
}

#[test]
fn repeated_phase_intervals_withhold_multi_iteration_summed_energy() {
    let (_tmp, model) = load_fixture(&FixtureRun::new("77091"), "bundle");
    let mut snap = model.stats_output.inner.clone();
    let phases = snap.phases.as_mut().expect("fixture phases");
    phases.source = PhaseSourceKind::Declared;
    if let Some(eval_row) = phases.phases.iter_mut().find(|r| r.name == "eval") {
        eval_row.iteration_count = 2;
        eval_row.gpu_energy_wh = Some(42.5);
        eval_row.warn_after_seconds = Some(25);
        eval_row.overrun = true;
    }
    let intervals = vec![
        PhaseInterval {
            name: "eval".to_string(),
            track: "main".to_string(),
            start_unix: FIXTURE_T0,
            end_unix: FIXTURE_T0 + 20,
            expect_idle_gpu: false,
            expect_idle_cpu: false,
        },
        PhaseInterval {
            name: "eval".to_string(),
            track: "main".to_string(),
            start_unix: FIXTURE_T0 + 25,
            end_unix: FIXTURE_T0 + 55,
            expect_idle_gpu: false,
            expect_idle_cpu: false,
        },
    ];
    let bands = build_phase_bands(&snap, &intervals, FIXTURE_T0, FIXTURE_T0 + 60);
    assert_eq!(bands.len(), 2);
    assert_eq!(bands[0].gpu_energy_wh, None);
    assert_eq!(bands[1].gpu_energy_wh, None);
    assert!(!bands[0].overrun, "20s <= 25s warn_after");
    assert!(bands[1].overrun, "30s > 25s warn_after");
}

#[test]
fn scan_log_findings_preserves_warning_on_exact_tail_line_boundary_and_skips_partial_prefix() {
    let tmp = tempfile::tempdir().unwrap();
    let tail_len = LOG_FINDING_SCAN_TAIL_BYTES as usize;

    // Warning starts cleanly at `len - LOG_FINDING_SCAN_TAIL_BYTES` right after `\n`.
    let aligned_path = tmp.path().join("aligned.log");
    let prefix = "x".repeat(63) + "\n";
    let warning_line = "WARN: boundary warning must be kept\n";
    let pad_after = "ok\n".repeat((tail_len - warning_line.len()) / 3);
    let remainder = tail_len - warning_line.len() - pad_after.len();
    let mut aligned_content = String::with_capacity(prefix.len() + tail_len);
    aligned_content.push_str(&prefix);
    aligned_content.push_str(warning_line);
    aligned_content.push_str(&pad_after);
    aligned_content.push_str(&".".repeat(remainder));
    assert_eq!(aligned_content.len() - prefix.len(), tail_len);
    fs::write(&aligned_path, &aligned_content).unwrap();
    let aligned = scan_log_findings("app", &aligned_path).unwrap();
    assert_eq!(aligned.warning_lines, 1);
    assert_eq!(aligned.lines.len(), 1);
    assert_eq!(aligned.lines[0].line_number, 0);
    assert_eq!(aligned.lines[0].text, "WARN: boundary warning must be kept");

    // Mid-line start (previous byte is not `\n`): partial first line is skipped,
    // subsequent error is kept.
    let mid_path = tmp.path().join("midline.log");
    let mid_prefix = "x".repeat(64);
    let mid_first = "WARN: partial fragment should be skipped\n";
    let second_err = "ERROR: real failure in tail\n";
    let mid_pad = "ok\n".repeat((tail_len - mid_first.len() - second_err.len()) / 3);
    let mid_rem = tail_len - mid_first.len() - second_err.len() - mid_pad.len();
    let mut mid_content = String::with_capacity(mid_prefix.len() + tail_len);
    mid_content.push_str(&mid_prefix);
    mid_content.push_str(mid_first);
    mid_content.push_str(second_err);
    mid_content.push_str(&mid_pad);
    mid_content.push_str(&".".repeat(mid_rem));
    fs::write(&mid_path, &mid_content).unwrap();
    let mid = scan_log_findings("app", &mid_path).unwrap();
    assert_eq!(mid.warning_lines, 0);
    assert_eq!(mid.error_lines, 1);
    assert_eq!(mid.lines[0].text, "ERROR: real failure in tail");
}

#[test]
fn dataset_sha256_hashes_flat_archives_and_rejects_symlinked_metadata_dir() {
    let empty_digest = hex::encode(Sha256::new().finalize());

    // Flat archive (no `.hpc-compose/`): hashes telemetry/record files while
    // ignoring export-generated metadata files.
    let flat = tempfile::tempdir().unwrap();
    fs::write(flat.path().join("record.json"), r#"{"job_id":"1"}"#).unwrap();
    fs::create_dir_all(flat.path().join("metrics")).unwrap();
    fs::write(flat.path().join("metrics/gpu.jsonl"), "{}\n").unwrap();
    let digest_before = compute_dataset_sha256(flat.path());
    assert_ne!(digest_before, empty_digest);
    fs::write(flat.path().join("report.html"), "<html></html>").unwrap();
    fs::write(flat.path().join("SHA256SUMS"), "abc").unwrap();
    fs::write(flat.path().join("bundle-receipt.json"), "{}").unwrap();
    fs::write(flat.path().join("provenance-statement.json"), "{}").unwrap();
    assert_eq!(compute_dataset_sha256(flat.path()), digest_before);

    // Symlinked `.hpc-compose` root is rejected before walking.
    #[cfg(unix)]
    {
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("secret.txt"), "sensitive").unwrap();
        let linked = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(
            outside.path(),
            linked.path().join(tracked_paths::METADATA_DIR_NAME),
        )
        .unwrap();
        assert_eq!(compute_dataset_sha256(linked.path()), empty_digest);
    }
}

#[test]
fn intentional_stop_reason_marks_companion_service_stopped_not_failed() {
    let state: ServiceRuntimeStateFile = serde_json::from_str(
        r#"{
            "backend": "slurm",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "services": [
                {
                    "service_name": "server",
                    "started_at": 1000,
                    "ready_at": 1009,
                    "finished_at": 1015,
                    "healthy": true,
                    "completed_successfully": false,
                    "readiness_configured": true,
                    "last_exit_code": 143,
                    "stop_reason": "completed_trigger"
                },
                {
                    "service_name": "client",
                    "started_at": 1009,
                    "finished_at": 1013,
                    "completed_successfully": true,
                    "readiness_configured": false,
                    "last_exit_code": 0
                }
            ]
        }"#,
    )
    .unwrap();
    let lanes = build_service_lanes(Some(&state), 1000, 1015);
    assert_eq!(lanes.len(), 2);
    assert_eq!(lanes[0].service, "server");
    assert_eq!(lanes[0].status, ServiceLaneStatus::Stopped);
    assert_eq!(lanes[0].exit_code, Some(143));
    assert_eq!(lanes[0].readiness_probe, Some(true));
    assert_eq!(lanes[1].service, "client");
    assert_eq!(lanes[1].status, ServiceLaneStatus::Exited);
    assert!(service_outcome_clause(&lanes, true).is_none());
}

#[test]
fn requested_vs_used_fields_populate_for_archived_job_205_and_194_and_live_runs() {
    let fixture_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
    let job205 = load_single_run_model_from_archive_with_options(
        &fixture_root,
        Some("205"),
        "tests/fixtures/run-receipts",
        false,
    )
    .expect("load archived job 205");
    assert_eq!(job205.requested_walltime_s, Some(1_800));
    assert_eq!(job205.requested_memory_mib, Some(48 * 1_024));
    // Step 205.0 (20279558144 B) + step 205.1 (2825994240 B) concurrent peak = 22035 MiB (21.5 GiB).
    assert_eq!(job205.peak_rss_mib, Some(22_035));

    let job194 = load_single_run_model_from_archive_with_options(
        &fixture_root,
        Some("194"),
        "tests/fixtures/run-receipts",
        false,
    )
    .expect("load archived job 194");
    assert_eq!(job194.requested_walltime_s, Some(900));
    assert_eq!(job194.requested_memory_mib, Some(32 * 1_024));
    assert_eq!(job194.peak_rss_mib, Some(17_818));

    // Live tracked run with both concurrent and strictly sequential steps.
    let tmp = tempfile::tempdir().expect("tempdir");
    let run = FixtureRun::new("99205");
    write_tracked_job(tmp.path(), &run);
    let rec_path = tmp.path().join(".hpc-compose/jobs/99205.json");
    let mut rec_json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&rec_path).unwrap()).unwrap();
    rec_json["requested_walltime"] = serde_json::json!({
        "original": "01:00:00",
        "seconds": 3600
    });
    rec_json["config_snapshot_yaml"] = serde_json::json!(
        "name: live-mem-check\nslurm:\n  time: 01:00:00\n  mem: 64G\n  complete_on: [app]\nservices:\n  api:\n    image: busybox\n  app:\n    image: busybox\n"
    );
    fs::write(&rec_path, serde_json::to_string_pretty(&rec_json).unwrap()).unwrap();
    // Tick 1: concurrent steps .0 (10 GiB) + .1 (6 GiB) = 16 GiB.
    // Tick 2: sequential step .2 alone (12 GiB) -> must not be added to .0/.1.
    let slurm_path = tmp.path().join(".hpc-compose/99205/metrics/slurm.jsonl");
    fs::write(
        &slurm_path,
        concat!(
            r#"{"sampled_at":"2026-12-10T01:50:18Z","step_id":"99205.0","ntasks":"1","ave_rss":"10G","max_rss":"10G"}"#,
            "\n",
            r#"{"sampled_at":"2026-12-10T01:50:18Z","step_id":"99205.1","ntasks":"1","ave_rss":"6G","max_rss":"6G"}"#,
            "\n",
            r#"{"sampled_at":"2026-12-10T01:50:23Z","step_id":"99205.2","ntasks":"1","ave_rss":"12G","max_rss":"12G"}"#,
            "\n"
        ),
    )
    .unwrap();
    let live_record = load_submission_record_from_archive_root(tmp.path(), Some("99205")).unwrap();
    let live_model =
        load_single_run_model_live_in_window(&live_record, &BTreeSet::new(), false, None)
            .expect("load live model");
    assert_eq!(live_model.requested_walltime_s, Some(3_600));
    assert_eq!(live_model.requested_memory_mib, Some(64 * 1_024));
    assert_eq!(live_model.peak_rss_mib, Some(16 * 1_024));

    // Serialization omits the new fields when None (backward compatible).
    let minimal_tmp = tempfile::tempdir().expect("tempdir");
    let minimal_run = FixtureRun::new("99206");
    write_tracked_job(minimal_tmp.path(), &minimal_run);
    let minimal = load_single_run_model_from_archive_with_options(
        minimal_tmp.path(),
        Some("99206"),
        "bundle",
        false,
    )
    .expect("load minimal");
    assert_eq!(minimal.requested_walltime_s, None);
    assert_eq!(minimal.requested_memory_mib, None);
    assert_eq!(minimal.peak_rss_mib, None);
    let serialized = serde_json::to_value(&minimal).expect("serialize");
    assert!(serialized.get("requested_walltime_s").is_none());
    assert!(serialized.get("requested_memory_mib").is_none());
    assert!(serialized.get("peak_rss_mib").is_none());
}

#[test]
fn live_redaction_scrubs_first_failure_node_gpu_processes_watchdog_phases_events_and_annotations() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut run = FixtureRun::new("99210");
    run.failed = true;
    write_tracked_job(tmp.path(), &run);

    let job_dir = tmp.path().join(".hpc-compose/99210");
    let canary = "canary-secret-token-xyz789";

    // Inject first_failure_node in state.json.
    let state_path = job_dir.join("state.json");
    let mut state_json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    state_json["services"][1]["first_failure_at"] = serde_json::json!(FIXTURE_T0 + 30);
    state_json["services"][1]["first_failure_exit_code"] = serde_json::json!(1);
    state_json["services"][1]["first_failure_node"] = serde_json::json!("secret-fail-node-09");
    state_json["services"][1]["first_failure_rank"] = serde_json::json!("0");
    fs::write(
        &state_path,
        serde_json::to_string_pretty(&state_json).unwrap(),
    )
    .unwrap();

    // Inject host OS PID & process name in gpu_processes.jsonl matching the last GPU tick.
    let (date, clock) = utc_date_and_clock(FIXTURE_T0 + 60);
    let last_iso = format!("{date}T{clock}Z");
    fs::write(
        job_dir.join("metrics/gpu_processes.jsonl"),
        format!(
            "{{\"sampled_at\":\"{last_iso}\",\"node\":\"node-01\",\"gpu_uuid\":\"gpu-01\",\"pid\":\"419827\",\"process_name\":\"/opt/internal/secret_trainer\",\"used_memory_mib\":\"4096\"}}\n"
        ),
    )
    .unwrap();

    // Inject sensitive tokens in events.jsonl (`stop_reason`, `request_id`, `signal`, `phase`, `track`).
    let mut events_raw = fs::read_to_string(job_dir.join("events.jsonl")).unwrap();
    events_raw.push_str(&format!(
        "{{\"seq\":6,\"ts_unix\":{},\"attempt\":0,\"kind\":\"service.exited\",\"service\":\"app\",\"stop_reason\":\"reason-{canary} on secret-fail-node-09\",\"request_id\":\"req-{canary}\",\"signal\":\"SIG-{canary}\",\"phase\":\"phase-{canary}\",\"track\":\"track-{canary}\"}}\n",
        FIXTURE_T0 + 55
    ));
    fs::write(job_dir.join("events.jsonl"), events_raw).unwrap();

    // Inject sensitive tokens across annotation citations, tool_calls, and draft verification_summary.
    let annotation = serde_json::json!({
        "schema_version": 1,
        "id": format!("ann-{canary}"),
        "created_at_unix": FIXTURE_T0 + 65,
        "author": "agent",
        "kind": "triage",
        "trigger": format!("trigger-{canary}"),
        "summary": format!("Observed issue on secret-fail-node-09 with {canary}"),
        "provenance": "model_interpretation",
        "citations": [{
            "token": "c1",
            "call_id": "call-1",
            "json_pointer": "/summary/wall_seconds",
            "provenance": "measured",
            "resolved_value": {"host": "secret-fail-node-09", "secret": canary},
            "formatted": format!("formatted-{canary} secret-fail-node-09")
        }],
        "tool_calls": [{
            "call_id": "call-1",
            "tool": "stats",
            "args_summary": format!("--token {canary} --host secret-fail-node-09"),
            "payload_bytes": 128,
            "included_log_text": false
        }],
        "draft": {
            "kind": "phases",
            "yaml": format!("phases: [{canary}]"),
            "verified_locally": true,
            "verification_summary": format!("verified on secret-fail-node-09 with {canary}")
        }
    });
    fs::write(job_dir.join("annotations.jsonl"), format!("{annotation}\n")).unwrap();

    let record = load_submission_record_from_archive_root(tmp.path(), Some("99210")).unwrap();
    let secrets = BTreeSet::from([canary.to_string()]);
    let mut model = load_single_run_model_live_in_window(&record, &secrets, true, None)
        .expect("load live redacted model");
    assert!(
        model
            .stats_output
            .inner
            .first_failure
            .as_ref()
            .and_then(|ff| ff.node.as_deref())
            .is_some_and(|n| n != "secret-fail-node-09" && n.starts_with("node-")),
        "first_failure.node should be populated and pseudonymized: {:?}",
        model.stats_output.inner.first_failure
    );

    // Also exercise watchdog & phase scrubbing directly via `redact_live_single_run_model`.
    model.stats_output.inner.watchdog = Some(crate::job::WatchdogSnapshot {
        enabled: true,
        action: crate::spec::WatchdogAction::Warn,
        status: crate::job::WatchdogStatus::Warning,
        message: format!("watchdog alert on secret-fail-node-09 token={canary}"),
        grace_period_seconds: 60,
        observations: vec![crate::job::WatchdogObservation {
            resource: crate::job::WatchdogResource::Gpu,
            status: crate::job::WatchdogStatus::Warning,
            classification: crate::job::WatchdogClassification::ResidentIdle,
            window_seconds: 60,
            observed_seconds: 60,
            sample_count: 10,
            mean_compute_pct: Some(1.0),
            max_compute_pct: Some(2.0),
            memory_resident_pct: Some(80.0),
            memory_signal: Some(format!("resident-{canary}")),
            message: format!("obs on secret-fail-node-09 with {canary}"),
        }],
        telemetry_coverage: vec![crate::job::CollectorCoverageSummary {
            collector: "gpu".to_string(),
            coverage: crate::job::CollectorCoverage {
                scope: crate::job::CollectorCoverageScope::Allocation,
                expected_nodes: 1,
                observed_nodes: 1,
                degraded: true,
                currently_degraded: Some(true),
                degraded_ticks: Some(1),
                reason: Some(format!("cov-reason: {canary} on secret-fail-node-09")),
            },
        }],
        confidence_notes: vec![format!("confidence: {canary} on secret-fail-node-09")],
    });
    if let Some(phases) = model.stats_output.inner.phases.as_mut()
        && let Some(first) = phases.phases.first_mut()
    {
        first.name = format!("phase-snap-{canary}");
        first.track = format!("track-snap-{canary}");
    }
    if let Some(first_band) = model.phase_bands.first_mut() {
        first_band.name = format!("band-{canary}");
        first_band.track = format!("band-track-{canary}");
    }
    let extra_hosts = BTreeSet::from(["secret-fail-node-09".to_string()]);
    redact_live_single_run_model(
        &mut model,
        &record,
        &secrets,
        &extra_hosts,
        &BTreeSet::new(),
    );

    assert!(
        model
            .stats_output
            .inner
            .sampler
            .as_ref()
            .and_then(|s| s.gpu.as_ref())
            .is_some_and(|g| g.processes.is_empty()),
        "live redaction must clear gpu.processes so host OS PIDs cannot leak"
    );
    let html = super::super::html::render_single_run_html(&model, "hpc-compose stats");
    for forbidden in ["secret-fail-node-09", "419827", "secret_trainer", canary] {
        assert!(
            !html.contains(forbidden),
            "rendered live HTML leaked `{forbidden}`"
        );
    }
}

#[test]
fn live_redaction_pseudonymizes_dropped_node_hostnames_when_integrator_is_omitted() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let run = FixtureRun::new("99211");
    write_tracked_job(tmp.path(), &run);

    let job_dir = tmp.path().join(".hpc-compose/99211");
    // Remove host.json so raw hostnames only exist inside gpu.jsonl / cpu.jsonl.
    fs::remove_file(job_dir.join("host.json")).expect("remove host.json");

    // Write > MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES rows where `secret-dropped-node-77`
    // appears early and drops out before the final tick (so only `secret-surviving-node-88`
    // appears in `sampler.gpu`, and `model.integrator` is dropped completely).
    let total_ticks = (MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES + 50) as u64;
    let mut gpu_lines = String::with_capacity(total_ticks as usize * 180);
    for i in 0..total_ticks {
        let (date, clock) = utc_date_and_clock(FIXTURE_T0 + i * 5);
        let node = if i < 20 {
            "secret-dropped-node-77"
        } else {
            "secret-surviving-node-88"
        };
        let uuid = if i < 20 {
            "GPU-dropped-uuid-77"
        } else {
            "GPU-surviving-uuid-88"
        };
        gpu_lines.push_str(&format!(
            "{{\"sampled_at\":\"{date}T{clock}Z\",\"node\":\"{node}\",\"index\":\"0\",\"uuid\":\"{uuid}\",\"name\":\"NVIDIA A100\",\"utilization_gpu\":\"50\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"180.0\",\"power_limit_w\":\"400.0\"}}\n"
        ));
    }
    fs::write(job_dir.join("metrics/gpu.jsonl"), gpu_lines).expect("write large gpu.jsonl");
    fs::write(
        job_dir.join("metrics/cpu.jsonl"),
        "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"node\":\"secret-dropped-node-77\",\"cpu_util_pct\":20.0}\n\
         {\"sampled_at\":\"2025-12-07T09:33:25Z\",\"node\":\"secret-surviving-node-88\",\"cpu_util_pct\":30.0}\n",
    )
    .expect("write cpu.jsonl");
    fs::write(job_dir.join("metrics/coverage.jsonl"), "").expect("clear coverage.jsonl");

    let record = load_submission_record_from_archive_root(tmp.path(), Some("99211")).unwrap();
    let model = load_single_run_model_live_in_window(&record, &BTreeSet::new(), false, None)
        .expect("load large live model");
    assert!(
        model.integrator.gpu_samples.is_empty(),
        "test requires > MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES so model.integrator is dropped"
    );
    let html = super::super::html::render_single_run_html(&model, "hpc-compose stats");
    for forbidden in [
        "secret-dropped-node-77",
        "secret-surviving-node-88",
        "GPU-dropped-uuid-77",
        "GPU-surviving-uuid-88",
    ] {
        assert!(
            !html.contains(forbidden),
            "large live HTML leaked dropped/surviving host or UUID `{forbidden}`"
        );
    }
    assert!(
        html.contains("node-01") && html.contains("node-02"),
        "expected both nodes pseudonymized in heatmap/HTML"
    );
}

#[test]
fn live_redaction_covers_overlays_lineage_provenance_integrator_excerpts_annotations_app_metrics_and_json_values()
 {
    let tmp = tempfile::tempdir().expect("tempdir");
    let run = FixtureRun::new("99220");
    write_tracked_job(tmp.path(), &run);
    let mut record =
        load_submission_record_from_archive_root(tmp.path(), Some("99220")).expect("record");

    let canary = "super-secret-canary-99220";
    let cmd_secret = "cmd-secret-token-99220";
    let env_secret = "env-secret-token-99220";
    let overlay_dir = tmp.path().join("private-overlays");
    fs::create_dir_all(&overlay_dir).unwrap();
    record.overlay_files = vec![overlay_dir.join("prod-override.yaml")];
    record.runtime_root = Some(tmp.path().join("private-runtime-root"));
    record.resume_dir = Some(tmp.path().join("private-resume-dir"));
    record.artifact_export_dir = Some(tmp.path().join("private-export").display().to_string());
    record.command_override = Some(vec![
        "python".to_string(),
        "--api-key".to_string(),
        cmd_secret.to_string(),
    ]);
    record.cluster_profile = Some("secret-cluster-profile".to_string());
    record.lineage = Some(
        serde_json::from_value(serde_json::json!({
            "parent_job_id": "99219",
            "root_job_id": "99219",
            "parent_compose_file": tmp.path().join("secret-parent/parent.yaml"),
            "relation": "resume"
        }))
        .unwrap(),
    );
    record.config_snapshot_yaml = Some(format!(
        "version: \"2\"\nslurm:\n  account: secret-acct\n  partition: secret-part\n  qos: secret-qos\n  reservation: secret-res\n  cache_dir: {}\n  runtime_root: {}\n  chdir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n    environment:\n      API_TOKEN: {env_secret}\n",
        tmp.path().join("cfg-cache").display(),
        tmp.path().join("cfg-runtime").display(),
        tmp.path().join("cfg-chdir").display(),
    ));
    record.provenance = Some(
        serde_json::from_value(serde_json::json!({
            "tool_version": "0.5.4",
            "git": {
                "sha": "deadbeef",
                "dirty": false,
                "branch": "secret-branch"
            },
            "image_refs": {
                "app": "nvcr.io/nvidia/pytorch:24.01",
                "helper": "/opt/private/images/helper.sqsh"
            },
            "staged_inputs": {
                "s3://private-bucket/dataset.tar": format!("sha256:abc {canary}")
            },
            "service_wraps": {
                "app": {
                    "label": "nsys profile --secret-flag",
                    "argv_sha256": "0".repeat(64)
                }
            }
        }))
        .unwrap(),
    );

    let mut model = load_single_run_model_live_in_window(&record, &BTreeSet::new(), false, None)
        .expect("load unredacted live model");

    model.stats_output.inner.record = Some(record.clone());
    model.stats_output.inner.resume_dir = Some(PathBuf::from("/private/resume"));
    model.stats_output.inner.reason = Some(format!("reason {canary} secret-acct"));
    model.stats_output.inner.notes = vec![format!("note {env_secret} {cmd_secret}")];
    if let Some(facts) = model.stats_output.inner.host_facts.as_mut() {
        facts.nodelist = Some("secret-node-[01-02]".to_string());
        facts.primary_node = Some("secret-node-01".to_string());
        facts.kernel = Some(format!("6.8-{canary}"));
        facts.slurm_version = Some(format!("24.05-{canary}"));
        facts.runtime_version = Some(format!("enroot-{canary}"));
    }
    if let Some(sampler) = model.stats_output.inner.sampler.as_mut() {
        for col in &mut sampler.collectors {
            col.note = Some(format!("col-note {canary}"));
            if let Some(cov) = col.coverage.as_mut() {
                cov.reason = Some(format!("col-cov {canary}"));
            }
        }
        if let Some(gpu) = sampler.gpu.as_mut() {
            gpu.nodes.push(crate::job::GpuNodeSummary {
                node: Some("secret-gpu-node-03".to_string()),
                gpu_count: 1,
                avg_utilization_gpu: Some(50.0),
                memory_used_mib: Some(1024),
                memory_total_mib: Some(81920),
                power_draw_w: Some(150.0),
                power_limit_w: Some(400.0),
            });
            let gpu_dev: crate::job::GpuDeviceSample = serde_json::from_value(serde_json::json!({
                "node": "secret-gpu-node-03",
                "index": "0",
                "uuid": "MIG-secret-slice-01",
                "parent_uuid": "GPU-secret-parent-01",
                "device_kind": "mig",
                "name": format!("A100 {canary}"),
                "service": format!("svc-{canary}"),
                "utilization_gpu": "50",
                "memory_used_mib": "1024",
                "memory_total_mib": "81920",
                "power_draw_w": "150",
                "power_limit_w": "400"
            }))
            .unwrap();
            gpu.gpus.push(gpu_dev);
        }
        if let Some(cpu) = sampler.cpu.as_mut() {
            cpu.nodes.push(crate::job::CpuNodeSample {
                node: Some("secret-cpu-node-04".to_string()),
                cpu_util_pct: Some(25.0),
                core_count: Some(8),
                loadavg_1m: Some(1.0),
            });
        }
    }
    model.chain_of_custody = Some(ReportChainOfCustody {
        git_sha: Some("deadbeef".to_string()),
        git_dirty: false,
        git_branch: Some("secret-branch".to_string()),
        source_content_hash: None,
        script_sha256: None,
        effective_config_sha256: None,
        services: vec![
            ReportServiceCustody {
                service: "app".to_string(),
                image_ref: Some("nvcr.io/nvidia/pytorch:24.01".to_string()),
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                artifact_sha256: None,
                base_verification: None,
                runtime_verification: None,
                wrap_label: Some("nsys profile --secret".to_string()),
                wrap_argv_sha256: None,
            },
            ReportServiceCustody {
                service: "helper".to_string(),
                image_ref: Some("/opt/private/images/helper.sqsh".to_string()),
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                artifact_sha256: None,
                base_verification: None,
                runtime_verification: None,
                wrap_label: None,
                wrap_argv_sha256: None,
            },
        ],
    });
    model.device_heatmap.push(DeviceHeatmapRow {
        label: "secret-heat-node · GPU 0".to_string(),
        buckets: vec![Some(50.0)],
        mean_pct: Some(50.0),
        p95_pct: Some(50.0),
        lagging: false,
        mig_board: false,
        mig_slices: None,
    });
    model.diagnostics.push(PatternFinding {
        id: "test_finding".to_string(),
        severity: crate::insight::patterns::PatternSeverity::Warn,
        title: format!("Issue on secret-heat-node ({canary})"),
        short_summary: format!("short {canary}"),
        summary: format!("summary {canary}"),
        window_rel_s: None,
        evidence: vec![("host".to_string(), format!("secret-heat-node {canary}"))],
    });
    model.integrator.names = vec![
        "secret-integ-node".to_string(),
        "MIG-integ-child".to_string(),
        "GPU-integ-parent".to_string(),
        format!("other-{canary}"),
    ];
    model.integrator.gpu_samples = vec![
        IntegratorGpuSample {
            rel_s: 0,
            node: 0,
            device: 1,
            util_pct: Some(50.0),
            power_w: Some(100.0),
            kind: IntegratorDeviceKind::MigSlice,
            parent: Some(2),
        },
        IntegratorGpuSample {
            rel_s: 5,
            node: 0,
            device: 3,
            util_pct: Some(50.0),
            power_w: Some(100.0),
            kind: IntegratorDeviceKind::PhysicalWithoutUuid,
            parent: None,
        },
    ];
    model.coverage_windows.push(CoverageWindow {
        collector: "gpu".to_string(),
        start_unix: FIXTURE_T0,
        end_unix: FIXTURE_T0 + 5,
        start_rel_s: 0.0,
        end_rel_s: 5.0,
        observed_fraction: 1.0,
        scope: "allocation".to_string(),
        degraded: false,
        reason: Some(format!("cw-reason {canary}")),
    });
    model.log_excerpts.push(ReportLogExcerpt {
        service: "app".to_string(),
        log_offset: 0,
        lines: vec![format!("excerpt line {canary} on secret-integ-node")],
    });
    model.log_findings.push(ReportLogFindings {
        label: "app".to_string(),
        lines: vec![ReportLogFindingLine {
            line_number: 1,
            severity: LogSeverity::Error,
            text: format!("error {canary} on secret-integ-node"),
        }],
        error_lines: 1,
        warning_lines: 0,
    });
    let ann_record: crate::job::JobAnnotationRecord = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "id": format!("ann-{canary}"),
        "created_at_unix": FIXTURE_T0,
        "author": format!("author-{canary}"),
        "kind": "triage",
        "trigger": format!("trig-{canary}"),
        "model_id": format!("model-{canary}"),
        "summary": format!("summary {canary}"),
        "provenance": "inferred",
        "citations": [{
            "token": format!("tok-{canary}"),
            "call_id": format!("call-{canary}"),
            "json_pointer": format!("/ptr/{canary}"),
            "provenance": "measured",
            "resolved_value": {
                "str": format!("leaf-{canary}"),
                "arr": [format!("arr-{canary}"), 42, true, null],
                "nested": {"inner": format!("inner-{canary}")}
            },
            "formatted": format!("fmt-{canary}")
        }],
        "tool_calls": [{
            "call_id": format!("call-{canary}"),
            "tool": format!("tool-{canary}"),
            "args_summary": format!("args-{canary}"),
            "payload_bytes": 10,
            "included_log_text": false
        }],
        "draft": {
            "kind": "phases",
            "yaml": format!("phases: [{canary}]"),
            "verified_locally": true,
            "verification_summary": format!("draft-{canary}")
        }
    }))
    .unwrap();
    model.annotations.push(VerifiedAnnotationView {
        record: ann_record,
        verification: crate::job::AnnotationVerification {
            valid: false,
            unbound_numbers: vec![format!("unbound-{canary}")],
            dangling_refs: vec![format!("dangling-{canary}")],
        },
    });
    model.app_metrics.push(
        serde_json::from_value(serde_json::json!({
            "name": format!("loss-{canary}"),
            "service": format!("svc-{canary}"),
            "unit": format!("unit-{canary}"),
            "source": "sidecar",
            "time_basis": "wall_clock",
            "count": 1,
            "first": 1.0,
            "last": 1.0,
            "min": 1.0,
            "max": 1.0,
            "mean": 1.0,
            "downsampled": false,
            "points": []
        }))
        .unwrap(),
    );
    model.service_graph.job_name = Some(format!("job-{canary}"));
    model
        .service_graph
        .nodes
        .push(crate::insight::service_graph::ServiceGraphNode {
            name: "helper".to_string(),
            layer: 0,
            image: Some("/opt/private/images/helper.sqsh".to_string()),
            node_placement: None,
            gpus: None,
            readiness_label: None,
            ports: Vec::new(),
            completes_job: false,
        });
    model
        .service_graph
        .nodes
        .push(crate::insight::service_graph::ServiceGraphNode {
            name: "app".to_string(),
            layer: 0,
            image: Some("nvcr.io/nvidia/pytorch:24.01".to_string()),
            node_placement: None,
            gpus: None,
            readiness_label: None,
            ports: Vec::new(),
            completes_job: false,
        });
    model
        .files_inventory
        .entries
        .push(crate::insight::files::JobFileEntry {
            kind: "artifact",
            label: format!("lbl-{canary}"),
            relative_path: "/private/abs/output.bin".to_string(),
            size_bytes: Some(12),
            sha256: None,
            error_lines: None,
            warning_lines: None,
            bundle: None,
            cli_command: Some(format!("cat /private/abs/{canary}")),
        });
    let sa = SamplingAdequacy {
        tier: SamplingAdequacyTier::Coarse,
        interval_seconds: 60,
        sample_count: 2,
        wall_seconds: Some(120),
        interval_to_wall_ratio: Some(0.5),
        too_few_samples: true,
        rapid_burst_aliasing: false,
        rapid_swing_reversals: 0,
        reversal_rate: 0.0,
        warning: Some(format!("warn {canary}")),
        totals_quality_label: "complete (no gaps)",
    };
    model.stats_output.sampling_adequacy =
        Some(crate::output::contract::SamplingAdequacyOutput::from(&sa));

    let secrets = BTreeSet::from([canary.to_string()]);
    redact_live_single_run_model(
        &mut model,
        &record,
        &secrets,
        &BTreeSet::new(),
        &BTreeSet::new(),
    );

    let rec = model.stats_output.inner.record.as_ref().unwrap();
    assert_eq!(
        rec.overlay_files,
        vec![PathBuf::from(ARCHIVE_ROOT_PLACEHOLDER).join("prod-override.yaml")]
    );
    assert_eq!(
        rec.lineage
            .as_ref()
            .and_then(|l| l.parent_compose_file.as_ref()),
        Some(&PathBuf::from("parent.yaml"))
    );
    let prov = rec.provenance.as_ref().unwrap();
    assert_eq!(prov.git.as_ref().and_then(|g| g.branch.as_ref()), None);
    assert_eq!(
        prov.image_refs.get("app").map(String::as_str),
        Some("nvcr.io/nvidia/pytorch:24.01")
    );
    assert_eq!(
        prov.image_refs.get("helper").map(String::as_str),
        Some("<redacted-image:helper>")
    );
    assert!(
        prov.staged_inputs
            .keys()
            .all(|k| !k.contains("private-bucket"))
    );
    assert!(prov.staged_inputs.values().all(|v| !v.contains(canary)));
    assert_eq!(
        model.stats_output.inner.resume_dir.as_deref(),
        Some(Path::new("<redacted-path>"))
    );
    assert!(
        model
            .integrator
            .names
            .iter()
            .all(|n| !n.contains("secret-integ-node")
                && !n.contains("MIG-integ-child")
                && !n.contains("GPU-integ-parent")
                && !n.contains(canary))
    );
    assert!(model.log_excerpts[0].lines[0].contains("<redacted>"));
    assert!(!model.log_findings[0].lines[0].text.contains(canary));
    let ann = &model.annotations[0];
    let cit_val = &ann.record.citations[0].resolved_value;
    assert_eq!(cit_val["arr"][1], serde_json::json!(42));
    assert_eq!(cit_val["arr"][2], serde_json::json!(true));
    assert!(cit_val["arr"][3].is_null());
    assert!(!cit_val.to_string().contains(canary));
    assert!(!ann.record.tool_calls[0].args_summary.contains(canary));
    assert!(!ann.record.draft.as_ref().unwrap().yaml.contains(canary));
    assert!(!ann.verification.unbound_numbers[0].contains(canary));
    assert!(!ann.verification.dangling_refs[0].contains(canary));
    assert!(!model.app_metrics[0].name.contains(canary));
    assert!(model.files_inventory.entries.iter().any(|e| {
        e.relative_path == "<redacted-path>/output.bin"
            && !e.label.contains(canary)
            && e.cli_command
                .as_deref()
                .is_some_and(|c| !c.contains(canary))
    }));
    let serialized = serde_json::to_string(&model).expect("serialize redacted model");
    for forbidden in [
        canary,
        cmd_secret,
        env_secret,
        "secret-acct",
        "secret-part",
        "secret-qos",
        "secret-res",
        "secret-branch",
        "secret-cluster-profile",
        "secret-node-01",
        "secret-gpu-node-03",
        "secret-cpu-node-04",
        "secret-heat-node",
        "secret-integ-node",
        "MIG-secret-slice-01",
        "GPU-secret-parent-01",
        "/opt/private/images/helper.sqsh",
    ] {
        assert!(
            !serialized.contains(forbidden),
            "redacted model leaked `{forbidden}`"
        );
    }

    // Direct unit check on scrub_json_value_strings for all JSON variants.
    let mut redactor = crate::redaction::PublishRedactor::new();
    let mut val = serde_json::json!({
        "s": format!("hello {canary}"),
        "a": [format!("item {canary}"), 7, false, null],
        "o": {"k": format!("nested {canary}")},
        "n": 3.5
    });
    scrub_json_value_strings(&mut val, &mut redactor, &secrets);
    assert!(!val.to_string().contains(canary));
    assert_eq!(val["a"][1], serde_json::json!(7));
    assert_eq!(val["a"][2], serde_json::json!(false));
    assert!(val["a"][3].is_null());
    assert_eq!(val["n"], serde_json::json!(3.5));
}

#[test]
fn requested_memory_walltime_and_peak_rss_cover_all_resolution_fallbacks() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let run = FixtureRun::new("99221");
    write_tracked_job(tmp.path(), &run);
    let mut record =
        load_submission_record_from_archive_root(tmp.path(), Some("99221")).expect("record");

    let loaded_for_snap =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("99221"), "bundle", false)
            .unwrap();
    let mut snap = loaded_for_snap.stats_output.inner;
    snap.steps.clear();
    snap.accounting = None;
    snap.host_facts = None;
    snap.metrics_dir = None;

    let derive_snapshot = |rec: &SubmissionRecord,
                           snap: &StatsSnapshot,
                           boundary: Option<&Path>,
                           window: Option<(u64, u64)>,
                           scan_slurm_jsonl: bool| {
        let mut s = snap.clone();
        s.record = Some(rec.clone());
        derive_requested_vs_used(
            &s,
            &RequestedVsUsedOptions {
                gpu_covers_allocation: true,
                cpu_only_job: false,
                expected_nodes: Some(1),
                archive_boundary: boundary,
                window,
                scan_slurm_jsonl,
                preloaded_slurm_peak: None,
            },
        )
    };

    // 1. requested_walltime_seconds: seconds > 0, seconds == 0 -> original, config_snapshot fallback.
    record.requested_walltime = Some(crate::job::RequestedWalltime {
        original: "00:20:00".to_string(),
        seconds: 1200,
    });
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_walltime_seconds,
        Some(1200)
    );

    record.requested_walltime = Some(crate::job::RequestedWalltime {
        original: "01:30:00".to_string(),
        seconds: 0,
    });
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_walltime_seconds,
        Some(5400)
    );

    record.requested_walltime = Some(crate::job::RequestedWalltime {
        original: "not-a-time".to_string(),
        seconds: 0,
    });
    record.config_snapshot_yaml = Some(
        "version: \"2\"\nslurm:\n  time: \"02:00:00\"\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n"
            .to_string(),
    );
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_walltime_seconds,
        Some(7200)
    );

    // 2. requested_memory_mib: mem_per_gpu * total_gpus (gpus, gpus_per_node, host_facts.gpus),
    // accounting req_tres_map / alloc_tres_map, and step alloc_tres_map.
    record.config_snapshot_yaml = Some(
        "version: \"2\"\nslurm:\n  mem_per_gpu: \"16G\"\n  gpus: 4\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n"
            .to_string(),
    );
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(65_536)
    );

    record.config_snapshot_yaml = Some(
        "version: \"2\"\nslurm:\n  nodes: 2\n  mem_per_gpu: \"8G\"\n  gpus_per_node: 2\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n"
            .to_string(),
    );
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(32_768)
    );

    record.config_snapshot_yaml = Some(
        "version: \"2\"\nslurm:\n  mem_per_gpu: \"4G\"\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n"
            .to_string(),
    );
    snap.host_facts = Some(
        serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "node_count": 2,
            "gpus": [{"index": 0}, {"index": 1}]
        }))
        .unwrap(),
    );
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(16_384)
    );

    // Fallback to accounting req_tres_map, then alloc_tres_map, then steps alloc_tres_map.
    record.config_snapshot_yaml = None;
    let mk_acc_row =
        |job_id_raw: &str, req: BTreeMap<String, String>, alloc: BTreeMap<String, String>| {
            crate::job::AccountingRow {
                job_id_raw: job_id_raw.to_string(),
                job_name: "app".to_string(),
                state: "COMPLETED".to_string(),
                exit_code: "0:0".to_string(),
                elapsed_raw_seconds: Some(60),
                alloc_cpus: Some(4),
                cpu_time_raw_seconds: Some(240),
                total_cpu_seconds: Some(240),
                alloc_tres: String::new(),
                req_tres: String::new(),
                alloc_tres_map: alloc,
                req_tres_map: req,
                max_rss_bytes: None,
                tres_usage_in_tot: String::new(),
                tres_usage_in_tot_map: BTreeMap::new(),
                nnodes: Some(1),
                account: None,
                qos: None,
                partition: None,
                start: None,
                end: None,
            }
        };
    snap.accounting = Some(crate::job::AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".to_string(),
        summary: None,
        rows: vec![
            mk_acc_row(
                "99221",
                BTreeMap::from([("mem".to_string(), "10G".to_string())]),
                BTreeMap::from([("memory".to_string(), "8G".to_string())]),
            ),
            mk_acc_row(
                "99221.0",
                BTreeMap::from([("mem".to_string(), "12G".to_string())]),
                BTreeMap::from([("mem".to_string(), "6G".to_string())]),
            ),
        ],
    });
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(12_288)
    );

    snap.accounting = Some(crate::job::AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".to_string(),
        summary: None,
        rows: vec![mk_acc_row(
            "99221",
            BTreeMap::new(),
            BTreeMap::from([("memory".to_string(), "6G".to_string())]),
        )],
    });
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(6_144)
    );

    snap.accounting = None;
    snap.steps = vec![crate::job::StepStats {
        step_id: "99221.0".to_string(),
        ntasks: "4".to_string(),
        ave_cpu: String::new(),
        ave_rss: "256M".to_string(),
        max_rss: "512M".to_string(),
        alloc_tres: String::new(),
        tres_usage_in_ave: String::new(),
        alloc_tres_map: BTreeMap::from([("mem".to_string(), "3G".to_string())]),
        usage_tres_in_ave_map: BTreeMap::new(),
        gpu_count: None,
        gpu_util: None,
        gpu_mem: None,
    }];
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(3_072)
    );

    // 3. Canonical bounded slurm.jsonl peak-RSS scanner + snapshot fallbacks.
    assert_eq!(
        crate::job::scan_slurm_jsonl_peak_rss_bounded(
            &tmp.path().join("missing.jsonl"),
            None,
            None
        ),
        None
    );
    let slurm_path = tmp.path().join("slurm_rss.jsonl");
    let t1 = "2025-12-07T09:33:20Z"; // FIXTURE_T0
    let t2 = "2025-12-07T09:33:30Z"; // FIXTURE_T0 + 10
    fs::write(
        &slurm_path,
        format!(
            "\nnot-json\n\
             {{\"sampled_at\":\"{t1}\",\"step_id\":\"0\",\"max_rss\":\"100M\",\"ave_rss\":\"80M\",\"ntasks\":\"2\"}}\n\
             {{\"sampled_at\":\"{t1}\",\"step_id\":\"1\",\"max_rss\":\"200M\"}}\n\
             {{\"sampled_at\":\"{t2}\",\"step_id\":\"0\",\"max_rss\":\"500M\"}}\n\
             {{\"sampled_at\":\"\",\"step_id\":\"\",\"max_rss\":\"50M\"}}\n"
        ),
    )
    .unwrap();
    // t1 concurrent sum: max(100M, 80M*2=160M) + 200M = 360 MiB; t2: 500 MiB -> overall peak = 500 MiB.
    assert_eq!(
        crate::job::scan_slurm_jsonl_peak_rss_bounded(&slurm_path, None, None)
            .map(|peak| peak.bytes),
        Some(500 * 1024 * 1024)
    );
    // Window restricting to t1 excludes t2 and blank-timestamp row -> 360 MiB.
    assert_eq!(
        crate::job::scan_slurm_jsonl_peak_rss_bounded(
            &slurm_path,
            None,
            Some((FIXTURE_T0, FIXTURE_T0 + 5))
        )
        .map(|peak| peak.bytes),
        Some(360 * 1024 * 1024)
    );

    // Snapshot-only mode takes max(accounting, steps), and ignores accounting under a window.
    snap.accounting = Some(crate::job::AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".to_string(),
        summary: Some(crate::job::AccountingSummary {
            allocated_cpu_hours: None,
            total_cpu_hours: None,
            allocated_gpu_hours: None,
            allocated_memory_byte_seconds: None,
            max_rss_bytes: Some(2 * 1024 * 1024 * 1024u64),
            memory_basis: "max_rss".to_string(),
        }),
        rows: Vec::new(),
    });
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).peak_rss_mib,
        Some(2048)
    );
    assert_eq!(
        derive_snapshot(
            &record,
            &snap,
            None,
            Some((FIXTURE_T0, FIXTURE_T0 + 10)),
            false
        )
        .peak_rss_mib,
        Some(1024)
    );

    // Bounded disk scan combines slurm.jsonl and accounting via max.
    let metrics_dir = metrics_dir_for_record(&record);
    fs::create_dir_all(&metrics_dir).unwrap();
    fs::copy(
        &slurm_path,
        tracked_paths::MetricsFile::Slurm.path_in(&metrics_dir),
    )
    .unwrap();
    snap.metrics_dir = Some(metrics_dir);
    let canon = fs::canonicalize(tmp.path()).unwrap();
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, true).peak_rss_mib,
        Some(2048)
    );
    assert_eq!(
        derive_snapshot(
            &record,
            &snap,
            Some(&canon),
            Some((FIXTURE_T0, FIXTURE_T0 + 5)),
            true
        )
        .peak_rss_mib,
        Some(360)
    );
}

#[cfg(unix)]
#[test]
fn live_and_archive_reports_reject_symlinked_slurm_jsonl_for_peak_rss() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let outside = tempfile::tempdir().expect("outside tempdir");
    let run = FixtureRun::new("99225");
    write_tracked_job(tmp.path(), &run);

    let external_slurm = outside.path().join("external-slurm.jsonl");
    let slurm_rows = concat!(
        r#"{"sampled_at":"2025-12-07T09:33:25Z","step_id":"99225.0","ntasks":"1","ave_rss":"10G","max_rss":"10G"}"#,
        "\n",
        r#"{"sampled_at":"2025-12-07T09:33:25Z","step_id":"99225.1","ntasks":"1","ave_rss":"6G","max_rss":"6G"}"#,
        "\n"
    );
    fs::write(&external_slurm, slurm_rows).expect("write external slurm.jsonl");

    let metrics_dir = tmp.path().join(".hpc-compose/99225/metrics");
    let slurm_link = tracked_paths::MetricsFile::Slurm.path_in(&metrics_dir);
    std::os::unix::fs::symlink(&external_slurm, &slurm_link).expect("symlink slurm.jsonl");

    let record =
        load_submission_record_from_archive_root(tmp.path(), Some("99225")).expect("record");

    // Case 1: Live report without `slurm` listed in `meta.json` must reject symlinked `slurm.jsonl`.
    let live_no_meta = load_single_run_model_live_in_window(&record, &BTreeSet::new(), false, None)
        .expect("live model without slurm meta");
    assert_eq!(live_no_meta.peak_rss_mib, None);
    assert!(live_no_meta.stats_output.inner.steps.is_empty());

    // Case 2: Live report WITH `slurm` enabled in `meta.json` must still reject symlinked `slurm.jsonl`.
    let meta_path = metrics_dir.join("meta.json");
    let mut meta_json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&meta_path).unwrap()).unwrap();
    meta_json["collectors"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({"name": "slurm", "enabled": true, "available": true}));
    fs::write(&meta_path, meta_json.to_string()).unwrap();

    let live_with_meta =
        load_single_run_model_live_in_window(&record, &BTreeSet::new(), false, None)
            .expect("live model with slurm meta");
    assert_eq!(live_with_meta.peak_rss_mib, None);
    assert!(live_with_meta.stats_output.inner.steps.is_empty());

    // Case 3: Archive report must also reject an intra-archive symlinked `slurm.jsonl`.
    let intra_target = metrics_dir.join("slurm-real.jsonl");
    fs::write(&intra_target, slurm_rows).unwrap();
    fs::remove_file(&slurm_link).unwrap();
    std::os::unix::fs::symlink(&intra_target, &slurm_link).unwrap();

    let archive_symlinked =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("99225"), "bundle", false)
            .expect("archive model with intra-archive symlink");
    assert_eq!(archive_symlinked.peak_rss_mib, None);
    assert!(archive_symlinked.stats_output.inner.steps.is_empty());

    // Case 4: Replacing the symlink with a regular file restores peak RSS detection.
    fs::remove_file(&slurm_link).unwrap();
    fs::write(&slurm_link, slurm_rows).unwrap();
    let live_regular = load_single_run_model_live_in_window(&record, &BTreeSet::new(), false, None)
        .expect("live model with regular slurm.jsonl");
    assert_eq!(live_regular.peak_rss_mib, Some(16 * 1_024));
}

#[test]
fn verdict_sentence_prebucket_metrics_enabled_image_ref_digests_hosts_and_integrator_context() {
    // 1. build_verdict_sentence: coarse sampling, partial coverage + failure, states, unsampled.
    let snap_tmp = tempfile::tempdir().unwrap();
    let snap_run = FixtureRun::new("99222");
    write_tracked_job(snap_tmp.path(), &snap_run);
    let mut base_snap = load_single_run_model_from_archive_with_options(
        snap_tmp.path(),
        Some("99222"),
        "bundle",
        false,
    )
    .unwrap()
    .stats_output
    .inner;
    base_snap.scheduler.state = "COMPLETED".to_string();
    base_snap.scheduler.terminal = true;
    base_snap.scheduler.failed = false;
    if let Some(sum) = base_snap.summary.as_mut() {
        sum.gpu_util_pct = Some(crate::job::UtilizationSummary {
            mean: Some(75.0),
            p95: Some(92.0),
            min: Some(60.0),
            max: Some(95.0),
            sample_count: 3,
        });
        sum.gpu_energy_wh = Some(42.5);
        sum.uncovered_seconds = 12.0;
    }
    let coarse = SamplingAdequacy {
        tier: SamplingAdequacyTier::Coarse,
        interval_seconds: 60,
        sample_count: 3,
        wall_seconds: Some(180),
        interval_to_wall_ratio: Some(0.33),
        too_few_samples: true,
        rapid_burst_aliasing: false,
        rapid_swing_reversals: 0,
        reversal_rate: 0.0,
        warning: Some("coarse".to_string()),
        totals_quality_label: "complete (no gaps)",
    };
    let sampling_95 = SamplingSummary {
        nominal_dt_s: 60,
        median_dt_s: 60.0,
        max_dt_s: 60.0,
        sample_count: 3,
        nyquist_period_s: 120.0,
        telemetry_uptime_pct: Some(95.0),
        largest_gap_s: 10.0,
        observed_nodes: 1,
    };
    let complete_tail_coarse = build_verdict_sentence(
        &base_snap,
        VerdictScope {
            wall_seconds: Some(180.0),
            window: None,
            lanes: &[],
            metrics_enabled: true,
            sampling_adequacy: Some(&coarse),
        },
        &sampling_95,
        &[],
        AllocationEvidence::Complete,
    );
    assert!(complete_tail_coarse.contains("last 12s after sampler stopped"));
    assert!(complete_tail_coarse.contains("coarse sampling (every 60s, 3 samples)"));

    let mut fail_snap = base_snap.clone();
    fail_snap.scheduler.state = "TIMEOUT".to_string();
    fail_snap.scheduler.failed = true;
    let failed_lane = ReportServiceLane {
        service: "trainer".to_string(),
        status: ServiceLaneStatus::Failed,
        start_rel_s: 0.0,
        ready_rel_s: None,
        end_rel_s: 30.0,
        exit_code: Some(137),
        restart_count: 0,
        readiness_probe: None,
    };
    let partial_fail = build_verdict_sentence(
        &fail_snap,
        VerdictScope {
            wall_seconds: Some(180.0),
            window: None,
            lanes: &[failed_lane],
            metrics_enabled: true,
            sampling_adequacy: None,
        },
        &sampling_95,
        &[],
        AllocationEvidence::PartialNodeScope,
    );
    assert!(partial_fail.starts_with("Timed out after 3m"));
    assert!(partial_fail.contains("trainer failed (exit 137)"));
    assert!(partial_fail.contains("observed GPUs averaged 75%"));
    assert!(partial_fail.contains("partial node coverage, 12s unobserved"));

    let mut running_snap = base_snap.clone();
    running_snap.scheduler.state = "RUNNING".to_string();
    running_snap.scheduler.terminal = false;
    running_snap.summary.as_mut().unwrap().gpu_util_pct = None;
    running_snap.summary.as_mut().unwrap().gpu_energy_wh = None;
    running_snap.summary.as_mut().unwrap().cpu_util_pct = Some(crate::job::UtilizationSummary {
        mean: Some(44.0),
        p95: Some(50.0),
        min: Some(40.0),
        max: Some(50.0),
        sample_count: 3,
    });
    let running_no_uptime = build_verdict_sentence(
        &running_snap,
        VerdictScope {
            wall_seconds: Some(60.0),
            window: None,
            lanes: &[],
            metrics_enabled: true,
            sampling_adequacy: Some(&coarse),
        },
        &SamplingSummary {
            nominal_dt_s: 60,
            median_dt_s: 60.0,
            max_dt_s: 60.0,
            sample_count: 3,
            nyquist_period_s: 120.0,
            telemetry_uptime_pct: None,
            largest_gap_s: 0.0,
            observed_nodes: 1,
        },
        &[],
        AllocationEvidence::LowerBound,
    );
    assert!(running_no_uptime.starts_with("Running for 1m"));
    assert!(running_no_uptime.contains("CPU averaged 44%"));
    assert!(running_no_uptime.contains("coarse sampling"));

    // 2. prebucket_report_ticks with GPU outage (`observed_fraction == 0.0`) & partial node coverage.
    let mut ticks = Vec::new();
    for i in 0..30u64 {
        let in_outage = (10..15).contains(&i);
        ticks.push(AlignedTick {
            ts_unix: 1000 + i * 5,
            bucket: None,
            rel_s: (i * 5) as f64,
            gpu_util_mean_pct: (!in_outage).then_some(50.0 + i as f64),
            gpu_util_min_pct: (!in_outage).then_some(40.0),
            gpu_util_max_pct: (!in_outage).then_some(80.0),
            vram_used_mib: (!in_outage).then_some(4096.0),
            gpu_power_total_w: (!in_outage).then_some(200.0),
            cpu_util_mean_pct: Some(25.0),
        });
    }
    let cov_windows = vec![
        CoverageWindow {
            collector: "gpu".to_string(),
            start_unix: 1000,
            end_unix: 1050,
            start_rel_s: 0.0,
            end_rel_s: 50.0,
            observed_fraction: 1.0,
            scope: "allocation".to_string(),
            degraded: false,
            reason: None,
        },
        CoverageWindow {
            collector: "gpu".to_string(),
            start_unix: 1050,
            end_unix: 1075,
            start_rel_s: 50.0,
            end_rel_s: 75.0,
            observed_fraction: 0.0,
            scope: "allocation".to_string(),
            degraded: true,
            reason: Some("stall".to_string()),
        },
        CoverageWindow {
            collector: "gpu".to_string(),
            start_unix: 1075,
            end_unix: 1150,
            start_rel_s: 75.0,
            end_rel_s: 150.0,
            observed_fraction: 0.5,
            scope: "allocation".to_string(),
            degraded: true,
            reason: None,
        },
    ];
    let bucketed = prebucket_report_ticks(ticks, &cov_windows, 8);
    assert!(bucketed.iter().any(|t| t.gpu_util_mean_pct.is_none()));
    assert!(bucketed.iter().any(|t| {
        t.bucket.as_ref().is_some_and(|b| b.partial_coverage)
            && t.vram_used_mib.is_none()
            && t.gpu_power_total_w.is_none()
    }));

    // 3. snapshot_metrics_enabled: bool vs table vs sampler present.
    let mut m_snap = base_snap.clone();
    m_snap.sampler = None;
    m_snap.record = None;
    assert!(!snapshot_metrics_enabled(&m_snap));
    let tmp = tempfile::tempdir().unwrap();
    let run = FixtureRun::new("99223");
    write_tracked_job(tmp.path(), &run);
    let mut rec = load_submission_record_from_archive_root(tmp.path(), Some("99223")).unwrap();
    for (yaml_metrics, expected) in [
        ("true", true),
        ("false", false),
        ("\n    enabled: true", true),
        ("\n    enabled: false", false),
        ("\n    interval_seconds: 5", true),
    ] {
        rec.config_snapshot_yaml = Some(format!(
            "version: \"2\"\nslurm:\n  metrics: {yaml_metrics}\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n"
        ));
        m_snap.record = Some(rec.clone());
        assert_eq!(
            snapshot_metrics_enabled(&m_snap),
            expected,
            "metrics={yaml_metrics}"
        );
    }

    // 4. Shared is_public_image_ref edge cases (bad hex/len, schemes, extensions, paths).
    let good_hex = "0123456789abcdef".repeat(4);
    assert!(crate::redaction::is_public_image_ref(
        "nvcr.io/nvidia/pytorch:24.01"
    ));
    assert!(crate::redaction::is_public_image_ref(&format!(
        "docker://alpine@sha256:{good_hex}"
    )));
    assert!(!crate::redaction::is_public_image_ref(&format!(
        "alpine@sha256:{}z",
        &good_hex[..63]
    )));
    assert!(!crate::redaction::is_public_image_ref(&format!(
        "alpine@sha256:{}",
        &good_hex[..63]
    )));
    assert!(!crate::redaction::is_public_image_ref(
        "oras://registry/img:v1"
    ));
    assert!(!crate::redaction::is_public_image_ref(
        "docker://foo/bar/../baz"
    ));
    assert!(!crate::redaction::is_public_image_ref("docker:///abs/path"));
    assert!(!crate::redaction::is_public_image_ref(
        "/opt/images/train.sqsh"
    ));
    assert!(!crate::redaction::is_public_image_ref(
        "registry.io/img.sif"
    ));
    assert!(!crate::redaction::is_public_image_ref(
        "alpine image:latest"
    ));

    // 5. compute_live_job_digests: hashes tracked files, skips oversized logs and symlinks.
    let archived_sbatch = tmp.path().join(".hpc-compose/jobs/99223.sbatch");
    fs::write(&archived_sbatch, "#!/bin/bash\necho ok\n").unwrap();
    rec.archived_script_path = Some(archived_sbatch);
    let svc_log = tmp.path().join("app.log");
    fs::write(&svc_log, "hello log\n").unwrap();
    rec.service_logs.insert("app".to_string(), svc_log);
    let big_log = tmp.path().join("huge.log");
    {
        let f = fs::File::create(&big_log).unwrap();
        f.set_len(MAX_LIVE_LOG_DIGEST_BYTES + 1).unwrap();
    }
    rec.service_logs.insert("huge".to_string(), big_log.clone());
    let canon = fs::canonicalize(tmp.path()).unwrap();
    let (digest1, map1) = compute_live_job_digests(&rec, &canon);
    let (digest2, _) = compute_live_job_digests(&rec, &canon);
    assert_eq!(digest1, digest2);
    assert_eq!(digest1.len(), 64);
    assert!(
        !map1
            .keys()
            .any(|p| p.file_name().and_then(|n| n.to_str()) == Some("huge.log")),
        "oversized logs must be excluded from live digest map"
    );

    // 6. collect_raw_hosts_and_uuids_from_samples & populate_integrator_context.
    let mut samples = RecordedTelemetry::default();
    samples.gpu_rows = vec![
        serde_json::from_value(serde_json::json!({
            "sampled_at": "2025-12-07T09:33:20Z",
            "node": "  gpu-n1  ",
            "uuid": "MIG-child-1",
            "parent_uuid": "GPU-parent-1",
            "utilization_gpu": "55"
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "sampled_at": "2025-12-07T09:33:25Z",
            "node": "   ",
            "uuid": "",
            "parent_uuid": "  "
        }))
        .unwrap(),
    ];
    samples.cpu_rows = vec![
        serde_json::from_value(serde_json::json!({
            "node": "cpu-n2",
            "sampled_at": "2025-12-07T09:33:25Z",
            "cpu_util_pct": 30.0
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "node": "cpu-n2",
            "sampled_at": "2025-12-07T09:33:20Z",
            "cpu_util_pct": 20.0
        }))
        .unwrap(),
    ];
    let (hosts, uuids) = collect_raw_hosts_and_uuids_from_samples(&samples);
    assert_eq!(
        hosts,
        BTreeSet::from(["gpu-n1".to_string(), "cpu-n2".to_string()])
    );
    assert_eq!(
        uuids,
        BTreeSet::from(["MIG-child-1".to_string(), "GPU-parent-1".to_string()])
    );

    let mut integ = IntegratorInput::default();
    populate_integrator_context(
        &mut integ,
        &samples,
        Some((FIXTURE_T0 + 2, FIXTURE_T0 + 30)),
        FIXTURE_T0,
    );
    assert_eq!(integ.execution_span_rel_s, Some([2, 30]));
    assert_eq!(integ.cpu_sample_rel_s, Some(vec![0, 5]));
    assert_eq!(integ.legacy_coverage_fraction, None);
}
