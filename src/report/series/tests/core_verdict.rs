use std::fs;
use std::path::Path;

use crate::insight::patterns::PatternFinding;
use crate::insight::run_telemetry::{
    AlignedTick, CoverageWindow, SamplingSummary, TotalsEvidence, run_telemetry_from_measurement,
};
use crate::job::{
    AllocationEvidence, GpuDeviceSampleRow, JobEvent, MeasuredRun, ServiceRuntimeStateFile,
    SubmissionRecord, load_submission_record_from_archive_root,
};
use crate::time_util::utc_date_and_clock;

use super::super::super::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};
use super::super::dataset::QUICK_COMMAND_VIEW_LOGS;
use super::super::integrator::{
    build_integrator_input, build_service_lanes, merge_coverage_windows, prebucket_report_ticks,
};
use super::super::logs::build_log_excerpts;
use super::super::model::{
    LIVE_ARCHIVE_LABEL, REPORT_MAX_PRESENTATION_TICKS, ReportServiceLane, RunTimeBasis,
    RunTimeWindow, ServiceLaneStatus, SingleRunReportModel, replay_archive_label,
};
use super::super::verdict::{
    VerdictScope, WindowView, build_verdict_sentence, run_time_label, run_time_window,
    service_outcome_clause, totals_evidence,
};
use super::super::{
    load_single_run_model_from_archive_with_options,
    load_single_run_model_from_archive_with_options_in_window,
};
use super::{lane, load_fixture, rewrite_state_with_a_late_first_service};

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
fn merges_contiguous_coverage_windows_and_caps_presentation_ticks() {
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
            super::super::super::html::render_single_run_html(&model, command),
            super::super::super::svg::render_single_run_svg(&model, command),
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
    let svg = super::super::super::svg::render_single_run_svg(&model, "cmd");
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
