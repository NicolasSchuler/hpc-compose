use std::fs;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::insight::files::LogSeverity;
use crate::insight::patterns::{DeviceActiveMean, PatternFinding, device_on_node};
use crate::insight::run_telemetry::{DeviceSeries, MigBoard, PhaseInterval, SamplingSummary};
use crate::insight::service_graph::ServiceGraph;
use crate::job::{
    AllocationEvidence, CoverageEvent, GpuDeviceSampleRow, JobEvent, PhaseSourceKind,
    ServiceRuntimeStateFile, load_submission_record_from_archive_root,
};
use crate::tracked_paths;

use super::super::super::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};
use super::super::dataset::{compute_dataset_sha256, report_quick_commands};
use super::super::heatmap::{
    HeatmapGrid, build_device_heatmap, format_mig_slices, heatmap_device_label, mark_mig_boards,
};
use super::super::integrator::{
    build_integrator_input, build_phase_bands, build_service_lanes, merge_outage_windows,
};
use super::super::logs::{
    LOG_EXCERPT_LINE_SEARCH_BYTES, LOG_EXCERPT_RADIUS_BYTES, LOG_FINDING_SCAN_TAIL_BYTES,
    LogWindow, build_log_excerpts, build_log_findings, confined_dir, confined_file,
    is_plain_log_name, scan_log_findings,
};
use super::super::model::{
    ARCHIVE_ROOT_PLACEHOLDER, ChartTelemetryGaps, LIVE_ARCHIVE_LABEL, PartialTelemetrySpan,
    RelativeSpan, ReportLogExcerpt, ReportSource, ServiceLaneStatus, format_duration_short,
    replay_archive_label,
};
use super::super::verdict::{
    VerdictScope, build_verdict_sentence, report_display_name, service_outcome_clause,
};
use super::super::{format_energy_wh, load_single_run_model_from_archive_with_options};
use super::{
    indexed_series, load_fixture, rewrite_as_two_node_run_with_one_node_missing, whole_lines_around,
};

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
