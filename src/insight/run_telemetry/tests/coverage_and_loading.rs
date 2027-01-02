use super::*;

#[test]
fn declared_phase_intervals_pair_events_and_keep_open_phases_until_the_end() {
    let phase_row = |name: &str, track: &str, expect_idle: &[&str]| {
        serde_json::json!({
            "name": name,
            "track": track,
            "kind": "declared",
            "iteration_count": 1,
            "active": false,
            "overrun": false,
            "too_short": false,
            "expect_idle": expect_idle,
            "duration_seconds": 0.0,
            "observed_seconds": 0.0,
            "uncovered_seconds": 0.0,
            "degraded_coverage": false,
            "unobserved": false,
            "sub_interval": false
        })
    };
    let report = |source: &str| -> PhaseTelemetryReport {
        serde_json::from_value(serde_json::json!({
            "source": source,
            "sampler_interval_seconds": 5,
            "phases": [
                phase_row("warmup", "main", &["gpu"]),
                phase_row("eval", "main", &[]),
                phase_row("checkpoint", "io", &["cpu"])
            ],
            "conservation": {
                "main_track_duration_seconds": 0.0,
                "unattributed_duration_seconds": 0.0,
                "conserved_within_tolerance": true
            }
        }))
        .unwrap()
    };
    let event = |seq: u64, ts: u64, kind: &str, phase: &str, track: Option<&str>| -> JobEvent {
        let mut event = serde_json::json!({
            "seq": seq,
            "ts_unix": ts,
            "attempt": 0,
            "kind": kind,
            "phase": phase
        });
        if let Some(track) = track {
            event["track"] = serde_json::json!(track);
        }
        serde_json::from_value(event).unwrap()
    };
    let events = vec![
        event(1, 100, "phase.entered", "warmup", Some("main")),
        event(2, 110, "phase.exited", "warmup", Some("main")),
        event(3, 110, "phase.entered", "checkpoint", Some("io")),
        // No track means the `main` track; this phase never exits.
        event(4, 110, "phase.entered", "eval", None),
        event(5, 120, "phase.exited", "checkpoint", Some("io")),
        // An exit without an entry pairs with nothing.
        event(6, 130, "phase.exited", "ghost", Some("main")),
    ];

    let declared = report("declared");
    let intervals = declared_phase_intervals(Some(&declared), &events, 150);
    let interval =
        |name: &str, track: &str, start_unix: u64, end_unix: u64, gpu: bool, cpu: bool| {
            PhaseInterval {
                name: name.to_string(),
                track: track.to_string(),
                start_unix,
                end_unix,
                expect_idle_gpu: gpu,
                expect_idle_cpu: cpu,
            }
        };
    assert_eq!(
        intervals,
        [
            interval("warmup", "main", 100, 110, true, false),
            interval("eval", "main", 110, 150, false, false),
            interval("checkpoint", "io", 110, 120, false, true),
        ]
    );
    assert_eq!(intervals[1].rel_window(100), (10.0, 50.0));

    // Canonical lifecycle phases are not declared intervals.
    let canonical = report("canonical_builtin");
    assert!(declared_phase_intervals(Some(&canonical), &events, 150).is_empty());
    assert!(declared_phase_intervals(None, &events, 150).is_empty());
}

#[test]
fn declared_idle_gpu_intervals_match_the_loaded_run_without_loading_it() {
    let snapshot_yaml = |stage_expect_idle: &str| {
        format!(
            "name: phased\nruntime:\n  backend: pyxis\n  gpu: auto\nx-slurm:\n  cache_dir: /shared/cache\n  phases:\n    - name: stage\n      enter: {{ type: marker }}\n      expect_idle: [{stage_expect_idle}]\n    - name: train\n      enter: {{ type: marker }}\n    - name: flush\n      track: io\n      enter: {{ type: marker }}\n      expect_idle: [cpu]\nservices:\n  app:\n    image: busybox\n    x-slurm:\n      failure_policy:\n        mode: fail_job\n"
        )
    };
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let mut record = write_run_with_an_outage_and_a_missed_stretch(&root, "4243");
    record.config_snapshot_yaml = Some(snapshot_yaml("gpu"));
    assert_eq!(
        load_declared_phases_for_record(None, &record, true).len(),
        3,
        "the snapshot must parse for this test to mean anything"
    );
    let event = |seq: u64, offset: u64, kind: &str, phase: &str, track: Option<&str>| {
        let mut event = serde_json::json!({
            "seq": seq,
            "ts_unix": T0 + offset,
            "attempt": 0,
            "kind": kind,
            "phase": phase
        });
        if let Some(track) = track {
            event["track"] = serde_json::json!(track);
        }
        format!("{event}\n")
    };
    let events = [
        event(1, 0, "phase.entered", "stage", Some("main")),
        event(2, 30, "phase.exited", "stage", Some("main")),
        // No track means the `main` track.
        event(3, 30, "phase.entered", "train", None),
        event(4, 40, "phase.entered", "flush", Some("io")),
        event(5, 45, "phase.exited", "flush", Some("io")),
        event(6, 60, "phase.exited", "train", None),
        // Entered a second time and still open at the end of the run.
        event(7, 60, "phase.entered", "stage", Some("main")),
    ]
    .concat();
    fs::write(
        root.join(".hpc-compose").join("4243").join("events.jsonl"),
        events,
    )
    .unwrap();

    let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
    let expected: Vec<PhaseInterval> = loaded
        .phase_intervals
        .iter()
        .filter(|interval| interval.expect_idle_gpu)
        .cloned()
        .collect();
    let intervals = declared_idle_gpu_intervals(&record, loaded.t_end_unix);
    assert_eq!(intervals, expected);
    assert_eq!(
        intervals
            .iter()
            .map(|interval| (
                interval.name.as_str(),
                interval.start_unix - T0,
                interval.end_unix - T0
            ))
            .collect::<Vec<_>>(),
        [("stage", 0, 30), ("stage", 60, 90)]
    );

    // No declared phase expects an idle GPU: nothing, whatever the events.
    record.config_snapshot_yaml = Some(snapshot_yaml("cpu"));
    assert!(declared_idle_gpu_intervals(&record, loaded.t_end_unix).is_empty());
}

#[test]
fn coverage_windows_follow_the_gpu_collector_and_grade_each_tick() {
    let event = |ts: u64, collector: &str, scope: &str, observed: u32, degraded: bool| {
        serde_json::from_value::<CoverageEvent>(serde_json::json!({
            "ts": ts,
            "collector": collector,
            "scope": scope,
            "expected_nodes": 2,
            "observed_nodes": observed,
            "degraded": degraded
        }))
        .unwrap()
    };
    let events = vec![
        event(T0, "gpu", "allocation", 2, false),
        event(T0, "cpu", "allocation", 2, false),
        event(T0 + 5, "gpu", "allocation", 1, true),
        event(T0 + 10, "gpu", "unknown", 0, true),
        event(T0 + 15, "gpu", "allocation", 2, false),
    ];
    let windows = build_coverage_windows(&events, T0, T0 + 20, Some(5));
    let summary: Vec<(f64, f64, f64, &str)> = windows
        .iter()
        .map(|w| {
            (
                w.start_rel_s,
                w.end_rel_s,
                w.observed_fraction,
                w.collector.as_str(),
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            (0.0, 5.0, 1.0, "gpu"),
            (5.0, 10.0, 0.5, "gpu"),
            (10.0, 15.0, 0.0, "gpu"),
            (15.0, 20.0, 1.0, "gpu"),
        ]
    );
    assert!(build_coverage_windows(&[], T0, T0 + 20, Some(5)).is_empty());
}

#[test]
fn a_ten_minute_hole_between_complete_ticks_is_a_not_observed_coverage_window() {
    let tick = |ts: u64| {
        serde_json::from_value::<CoverageEvent>(serde_json::json!({
            "ts": ts,
            "collector": "gpu",
            "scope": "allocation",
            "expected_nodes": 1,
            "observed_nodes": 1,
            "degraded": false
        }))
        .unwrap()
    };
    // Ticks every 5 s, except that nothing was recorded between +10 s
    // and +610 s.
    let events: Vec<CoverageEvent> = [0, 5, 10, 610, 615, 620]
        .into_iter()
        .map(|offset| tick(T0 + offset))
        .collect();
    let shape = |windows: &[CoverageWindow]| -> Vec<(f64, f64, f64)> {
        windows
            .iter()
            .map(|w| (w.start_rel_s, w.end_rel_s, w.observed_fraction))
            .collect()
    };

    let windows = build_coverage_windows(&events, T0, T0 + 620, Some(5));
    assert_eq!(
        shape(&windows),
        [
            (0.0, 5.0, 1.0),
            (5.0, 10.0, 1.0),
            // The tick at +10 s accounts for one interval ...
            (10.0, 15.0, 1.0),
            // ... and nobody observed the rest of the stretch.
            (15.0, 610.0, 0.0),
            (610.0, 615.0, 1.0),
            (615.0, 620.0, 1.0),
        ]
    );
    assert_eq!(windows[3].reason.as_deref(), Some(SAMPLER_STALL_REASON));
    assert!(windows[3].degraded);
    assert_eq!(longest_outage_seconds(&windows), 595.0);

    // A stretch of exactly two intervals is ordinary jitter, and without
    // a recorded sampler interval nothing is ever a stall.
    let jitter: Vec<CoverageEvent> = [0, 10, 15].into_iter().map(|o| tick(T0 + o)).collect();
    assert_eq!(
        shape(&build_coverage_windows(&jitter, T0, T0 + 15, Some(5))),
        [(0.0, 10.0, 1.0), (10.0, 15.0, 1.0)]
    );
    assert_eq!(
        shape(&build_coverage_windows(&events, T0, T0 + 620, None)),
        [
            (0.0, 5.0, 1.0),
            (5.0, 10.0, 1.0),
            (10.0, 610.0, 1.0),
            (610.0, 615.0, 1.0),
            (615.0, 620.0, 1.0),
        ]
    );
}

#[test]
fn partial_windows_are_those_with_fewer_nodes_than_the_best_covered_ones() {
    let windows = [
        coverage_window(0.0, 10.0, 1.0),
        coverage_window(10.0, 20.0, 0.5),
        coverage_window(20.0, 30.0, 0.0),
        coverage_window(30.0, 40.0, 1.0),
    ];
    let best = best_observed_fraction(&windows);
    assert_eq!(best, 1.0);
    let partial = |offset: u64| tick_has_partial_node_coverage(&windows, best, T0 + offset);
    assert!(!partial(5));
    assert!(partial(12));
    // An outage is not observed at all, which is a different state.
    assert!(!partial(25));
    assert!(!partial(35));

    // A run seen on the same share of its nodes throughout has no
    // partial window: nothing in it was observed any better.
    let batch_node_only = [
        coverage_window(0.0, 10.0, 0.5),
        coverage_window(10.0, 20.0, 0.5),
    ];
    let best = best_observed_fraction(&batch_node_only);
    assert!(!tick_has_partial_node_coverage(
        &batch_node_only,
        best,
        T0 + 5
    ));
    assert_eq!(best_observed_fraction(&[]), 0.0);
}

#[test]
fn outage_lengths_percentiles_and_rounding_are_stable() {
    let windows = [
        coverage_window(0.0, 5.0, 0.0),
        coverage_window(5.0, 10.0, 0.0),
        coverage_window(10.0, 20.0, 1.0),
        coverage_window(20.0, 23.0, 0.0),
    ];
    assert_eq!(longest_outage_seconds(&windows), 10.0);
    assert_eq!(longest_outage_seconds(&[]), 0.0);

    assert_eq!(percentile_linear(&[], 50.0), None);
    assert_eq!(percentile_linear(&[4.0, 1.0, 3.0, 2.0], 50.0), Some(2.5));
    let p95 = percentile_linear(&[1.0, 2.0, 3.0, 4.0, 5.0], 95.0).unwrap();
    assert!((p95 - 4.8).abs() < 1e-9, "{p95}");
    assert_eq!(nearest_distance(&[10, 20, 30], 24), 4);
    assert_eq!(nearest_distance(&[10, 20, 30], 5), 5);
    assert_eq!(nearest_distance(&[10, 20, 30], 40), 10);
    assert_eq!(nearest_distance(&[], 1), u64::MAX);

    assert_eq!(round2(1.005_1), 1.01);
    assert_eq!(round2(-0.001).to_bits(), 0.0_f64.to_bits());
    assert_eq!(round4(0.123_45), 0.1235);
    assert_eq!(parse_metric_f64(Some(" 85 % ")), Some(85.0));
    assert_eq!(parse_metric_f64(Some("4096 MiB")), Some(4096.0));
    assert_eq!(parse_metric_f64(Some("185.5 W")), Some(185.5));
    assert_eq!(parse_metric_f64(Some("[N/A]")), None);
    assert_eq!(parse_metric_f64(Some("N/A")), None);
    assert_eq!(parse_metric_f64(None), None);
}

#[test]
fn headline_states_uptime_gaps_and_sampling_of_a_run_with_an_outage_and_a_missed_stretch() {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let record = write_run_with_an_outage_and_a_missed_stretch(&root, "4242");

    let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
    assert_eq!((loaded.t0_unix, loaded.t_end_unix), (T0, T0 + 90));
    assert!(loaded.phase_intervals.is_empty());
    assert_eq!(loaded.display.gpu_rows.len(), 9);

    let headline = loaded.headline();
    assert_eq!(headline.interval_seconds, 5);
    assert_eq!(headline.sample_count, 9);
    assert_eq!(headline.observed_nodes, 1);
    assert_eq!(headline.expected_nodes, 1);
    // The missed stretch (ticks 35 s apart, so 30 s without a sampler
    // tick) is longer than the recorded outage (20 s). It is a coverage
    // window of its own, not observed, right after the one interval the
    // last tick before it accounts for.
    let stalled: Vec<(f64, f64, f64)> = loaded
        .telemetry
        .coverage_windows
        .iter()
        .filter(|window| window.reason.as_deref() == Some(SAMPLER_STALL_REASON))
        .map(|window| {
            (
                window.start_rel_s,
                window.end_rel_s,
                window.observed_fraction,
            )
        })
        .collect();
    assert_eq!(stalled, [(50.0, 80.0, 0.0)]);
    assert_eq!(
        longest_outage_seconds(&loaded.telemetry.coverage_windows),
        30.0
    );
    assert_eq!(headline.largest_gap_s, 30.0);
    assert_eq!(
        headline.allocation_evidence,
        Some(AllocationEvidence::LowerBound)
    );

    // The run summary counts both as not observed: the recorded outage
    // (20 s) and the missed stretch beyond one interval (30 s), 50 of
    // 90 s. Raw observed ratio 40/90 = 44.44...% floors to 44.4%.
    assert_eq!(headline.unobserved_seconds, Some(50.0));
    assert_eq!(headline.telemetry_uptime_pct, Some(44.4));
    // The largest gap is part of the unobserved time, never more.
    assert!(headline.largest_gap_s <= headline.unobserved_seconds.unwrap());

    // The headline repeats the run summary and the sampling summary; it
    // never recomputes them.
    let summary = loaded.snapshot.summary.as_ref().unwrap();
    assert_eq!(headline.unobserved_seconds, Some(summary.uncovered_seconds));
    assert_eq!(
        headline.telemetry_uptime_pct,
        loaded.telemetry.sampling.telemetry_uptime_pct
    );
    assert_eq!(
        headline.largest_gap_s,
        loaded.telemetry.sampling.largest_gap_s
    );
}

#[test]
fn largest_gap_matches_coverage_outage_when_a_timeout_arrives_with_jitter() {
    // Last healthy sample at +30s; timeout recorded 6s later (+36s, within
    // the 2*dt jitter tolerance) and recovery at +64s (+28s outage). Raw
    // sample spacing is 34s (34 - 5 = 29s), which must not exceed the
    // 28s coverage outage drawn on the chart or the run's uncovered time.
    let gpu_rows = vec![
        gpu_row(&iso(0), "node-01", "gpu-01", "80"),
        gpu_row(&iso(30), "node-01", "gpu-01", "80"),
        gpu_row(&iso(64), "node-01", "gpu-01", "80"),
    ];
    let coverage = vec![
        CoverageEvent {
            ts: T0,
            collector: "gpu".to_string(),
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 1,
            observed_nodes: 1,
            degraded: false,
            reason: None,
        },
        CoverageEvent {
            ts: T0 + 30,
            collector: "gpu".to_string(),
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 1,
            observed_nodes: 1,
            degraded: false,
            reason: None,
        },
        CoverageEvent {
            ts: T0 + 36,
            collector: "gpu".to_string(),
            scope: CollectorCoverageScope::Unknown,
            expected_nodes: 1,
            observed_nodes: 0,
            degraded: true,
            reason: Some("sampler_timeout".to_string()),
        },
        CoverageEvent {
            ts: T0 + 64,
            collector: "gpu".to_string(),
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 1,
            observed_nodes: 1,
            degraded: false,
            reason: None,
        },
    ];
    let derived = derive_run_telemetry(&RunTelemetryInput {
        coverage_events: &coverage,
        ..input(&gpu_rows, T0 + 64, 5)
    });
    assert_eq!(longest_outage_seconds(&derived.coverage_windows), 28.0);
    assert_eq!(derived.sampling.largest_gap_s, 28.0);
}

#[test]
fn telemetry_uptime_pct_floors_raw_ratio_and_never_rounds_gapped_run_to_100() {
    // Direct derivation caps `< 1.0` coverage ratios at 99.9%.
    let derived = derive_run_telemetry(&RunTelemetryInput {
        coverage_ratio: Some(0.9999),
        ..input(&[], T0 + 10_000, 5)
    });
    assert_eq!(derived.sampling.telemetry_uptime_pct, Some(99.9));

    let complete = derive_run_telemetry(&RunTelemetryInput {
        coverage_ratio: Some(1.0),
        ..input(&[], T0 + 10_000, 5)
    });
    assert_eq!(complete.sampling.telemetry_uptime_pct, Some(100.0));

    // End-to-end load: 10,000 s run with a 5 s outage (9995 / 10000 = 99.95%)
    // floors to 99.9% instead of rounding up to 100.0%.
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let record = write_run_with_an_outage_and_a_missed_stretch(&root, "4244");
    let job_dir = root.join(".hpc-compose").join("4244");
    let metrics_dir = job_dir.join("metrics");
    let state = serde_json::json!({
        "state_schema_version": 1,
        "revision": 2,
        "updated_at_unix": T0 + 10_000,
        "backend": "slurm",
        "job_status": "completed",
        "lifecycle": "terminal",
        "job_started_at": T0,
        "job_finished_at": T0 + 10_000,
        "services": [{
            "service_name": "app",
            "started_at": T0,
            "finished_at": T0 + 10_000,
            "completed_successfully": true,
            "last_exit_code": 0
        }]
    });
    fs::write(job_dir.join("state.json"), state.to_string()).unwrap();
    let mut cov = String::new();
    for step in (0..=10_000_u64).step_by(5) {
        let observed = step != 500;
        cov.push_str(&format!(
            "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"{}\",\"expected_nodes\":1,\
             \"observed_nodes\":{},\"degraded\":{}}}\n",
            T0 + step,
            if observed { "allocation" } else { "unknown" },
            u32::from(observed),
            !observed
        ));
    }
    fs::write(metrics_dir.join("coverage.jsonl"), cov).unwrap();
    let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
    assert_eq!(loaded.headline().telemetry_uptime_pct, Some(99.9));
}

#[test]
fn cpu_only_coverage_skips_zero_observation_gpu_collector_and_exposes_unobserved_tail() {
    let cov = |ts: u64, collector: &str, scope: &str, observed: u32, degraded: bool| {
        serde_json::from_value::<CoverageEvent>(serde_json::json!({
            "ts": ts,
            "collector": collector,
            "scope": scope,
            "expected_nodes": 1,
            "observed_nodes": observed,
            "degraded": degraded
        }))
        .unwrap()
    };
    // CPU-only run: GPU collector always reports 0 observed nodes while CPU
    // collector observes node-01 cleanly.
    let cpu_only = vec![
        cov(T0, "gpu", "unknown", 0, true),
        cov(T0, "cpu", "allocation", 1, false),
        cov(T0 + 5, "gpu", "unknown", 0, true),
        cov(T0 + 5, "cpu", "allocation", 1, false),
        cov(T0 + 10, "gpu", "unknown", 0, true),
        cov(T0 + 10, "cpu", "allocation", 1, false),
    ];
    let windows = build_coverage_windows(&cpu_only, T0, T0 + 15, Some(5));
    assert_eq!(windows.len(), 3);
    assert!(windows.iter().all(|w| w.collector == "cpu"));
    assert!(windows.iter().all(|w| w.observed_fraction == 1.0));

    // Unobserved tail (> 2 * interval): last event at +10 s, run ends at +60 s.
    // Credits [10, 15] to the last event and emits an explicit [15, 60] outage tail.
    let tail_windows = build_coverage_windows(&cpu_only, T0, T0 + 60, Some(5));
    let shape: Vec<(f64, f64, f64, Option<&str>)> = tail_windows
        .iter()
        .map(|w| {
            (
                w.start_rel_s,
                w.end_rel_s,
                w.observed_fraction,
                w.reason.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        shape,
        [
            (0.0, 5.0, 1.0, None),
            (5.0, 10.0, 1.0, None),
            (10.0, 15.0, 1.0, None),
            (15.0, 60.0, 0.0, Some(UNOBSERVED_TAIL_REASON)),
        ]
    );
    // Within 2 * interval (+10 s to +20 s), no tail gap is emitted.
    let short_tail = build_coverage_windows(&cpu_only, T0, T0 + 20, Some(5));
    assert!(short_tail.iter().all(|w| w.observed_fraction == 1.0));
}

#[test]
fn pair_phase_events_closes_duplicate_and_same_track_active_phases() {
    let ev = |seq: u64, ts: u64, kind: &str, phase: &str, track: &str| -> JobEvent {
        serde_json::from_value(serde_json::json!({
            "seq": seq,
            "ts_unix": ts,
            "attempt": 0,
            "kind": kind,
            "phase": phase,
            "track": track
        }))
        .unwrap()
    };
    let events = vec![
        ev(1, 100, "phase.entered", "train", "main"),
        // Duplicate `phase.entered` for the same phase closes [100, 120].
        ev(2, 120, "phase.entered", "train", "main"),
        // Entering a peer phase on the same track closes [120, 140].
        ev(3, 140, "phase.entered", "eval", "main"),
        // A different track stays independent and does not close `eval`.
        ev(4, 150, "phase.entered", "ckpt", "io"),
        ev(5, 160, "phase.exited", "ckpt", "io"),
    ];
    let intervals = pair_phase_events(&events, 180, |_, _| &[]);
    let summary: Vec<(&str, &str, u64, u64)> = intervals
        .iter()
        .map(|iv| {
            (
                iv.name.as_str(),
                iv.track.as_str(),
                iv.start_unix,
                iv.end_unix,
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            ("train", "main", 100, 120),
            ("train", "main", 120, 140),
            ("eval", "main", 140, 180),
            ("ckpt", "io", 150, 160),
        ]
    );
}

#[test]
fn load_run_telemetry_in_window_clips_series_and_supports_external_runtime_root() {
    let tmp = tempfile::tempdir().unwrap();
    let submit_dir = tmp.path().join("submit");
    let external_runtime = tmp.path().join("external-runtime");
    fs::create_dir_all(&submit_dir).unwrap();
    fs::create_dir_all(&external_runtime).unwrap();
    let mut record = write_run_with_an_outage_and_a_missed_stretch(&external_runtime, "4245");
    // Point `submit_dir` elsewhere while `runtime_root` holds the tracked job files.
    record.submit_dir = submit_dir.clone();
    record.compose_file = submit_dir.join("compose.yaml");
    record.runtime_root = Some(external_runtime.join(".hpc-compose"));
    record.config_snapshot_yaml = Some(
        "name: windowed\nruntime:\n  backend: pyxis\n  gpu: auto\nx-slurm:\n  cache_dir: /shared/cache\n  phases:\n    - name: stage\n      enter: { type: marker }\n      expect_idle: [gpu]\n    - name: train\n      enter: { type: marker }\nservices:\n  app:\n    image: busybox\n    x-slurm:\n      failure_policy:\n        mode: fail_job\n"
            .to_string(),
    );
    let events = format!(
        "{}\n{}\n{}\n",
        serde_json::json!({
            "seq": 1, "ts_unix": T0, "attempt": 0, "kind": "phase.entered",
            "phase": "stage", "track": "main"
        }),
        serde_json::json!({
            "seq": 2, "ts_unix": T0 + 30, "attempt": 0, "kind": "phase.exited",
            "phase": "stage", "track": "main"
        }),
        serde_json::json!({
            "seq": 3, "ts_unix": T0 + 30, "attempt": 0, "kind": "phase.entered",
            "phase": "train", "track": "main"
        }),
    );
    fs::write(
        external_runtime.join(".hpc-compose/4245/events.jsonl"),
        events,
    )
    .unwrap();

    // Live load (`archive_root = None`) must resolve external `runtime_root`.
    let full = load_run_telemetry(&record, None).unwrap();
    assert_eq!(full.display.gpu_rows.len(), 9);
    assert_eq!(full.telemetry.percentiles.vram_used_peak_gib, Some(4.0));

    // Windowed load clips bounds, rows, coverage events, and phase intervals.
    let windowed = load_run_telemetry_in_window(&record, None, Some((T0 + 10, T0 + 45))).unwrap();
    assert_eq!((windowed.t0_unix, windowed.t_end_unix), (T0 + 10, T0 + 45));
    assert!(windowed.display.gpu_rows.iter().all(|r| {
        let ts = parse_rfc3339_utc_unix(&r.sampled_at).unwrap();
        (T0 + 10..=T0 + 45).contains(&ts)
    }));
    assert!(
        windowed
            .display
            .coverage_events
            .iter()
            .all(|ev| (T0 + 10..=T0 + 45).contains(&ev.ts))
    );
    assert_eq!(windowed.phase_intervals.len(), 2);
    assert_eq!(
        (
            windowed.phase_intervals[0].start_unix,
            windowed.phase_intervals[0].end_unix
        ),
        (T0 + 10, T0 + 30)
    );
    assert_eq!(
        (
            windowed.phase_intervals[1].start_unix,
            windowed.phase_intervals[1].end_unix
        ),
        (T0 + 30, T0 + 45)
    );
}

#[test]
fn telemetry_reader_rejects_directories_outside_boundary_and_fifos() {
    let tmp = tempfile::tempdir().unwrap();
    let archive = tmp.path().join("archive");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(&archive).unwrap();
    fs::create_dir_all(&outside).unwrap();
    let outside_file = outside.join("cpu.jsonl");
    fs::write(
        &outside_file,
        format!("{{\"sampled_at\":\"{}\",\"cpu_util_pct\":50.0}}\n", iso(0)),
    )
    .unwrap();
    let inside_file = archive.join("cpu.jsonl");
    fs::write(
        &inside_file,
        format!(
            "{{\"sampled_at\":\"{}\",\"cpu_util_pct\":42.0}}\nnot json\n\n",
            iso(0)
        ),
    )
    .unwrap();

    let (rows, skipped) = read_telemetry_jsonl::<CpuSampleRow>(&inside_file, Some(&archive));
    assert_eq!(skipped, 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].cpu_util_pct, Some(42.0));
    assert!(
        read_telemetry_jsonl::<CpuSampleRow>(&archive, Some(&archive))
            .0
            .is_empty()
    );
    assert!(
        read_telemetry_jsonl::<CpuSampleRow>(&outside_file, Some(&archive))
            .0
            .is_empty()
    );

    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        let fifo = archive.join("pipe.jsonl");
        let c_path = CString::new(fifo.as_os_str().as_bytes()).unwrap();
        let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo");
        assert!(
            read_telemetry_jsonl::<CpuSampleRow>(&fifo, None)
                .0
                .is_empty(),
            "FIFO must be rejected without blocking"
        );
    }
}

#[test]
fn telemetry_brief_matches_loaded_run_uptime_and_ignores_minor_jitter() {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let record = write_run_with_an_outage_and_a_missed_stretch(&root, "4246");
    let loaded = load_run_telemetry(&record, Some(&root)).unwrap();

    let metrics_dir = root.join(".hpc-compose/4246/metrics");
    let tail_of = |name: &str| {
        let path = metrics_dir.join(name);
        let lines = fs::read_to_string(&path)
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect();
        MetricsTail {
            lines,
            reaches_file_start: true,
        }
    };
    let gpu_tail = tail_of("gpu.jsonl");
    let cpu_tail = tail_of("cpu.jsonl");
    let cov_tail = tail_of("coverage.jsonl");

    let brief = telemetry_brief(
        &gpu_tail,
        &cpu_tail,
        &cov_tail,
        &TelemetryBriefInputs {
            expected_nodes: 1,
            interval_seconds: Some(5),
            window: Some((T0, T0 + 90)),
            known_wall_seconds: Some(90),
            patterns: None,
        },
    )
    .expect("telemetry brief");
    assert_eq!(
        brief.telemetry_uptime_pct,
        loaded.headline().telemetry_uptime_pct,
        "telemetry_brief and load_run_telemetry must agree on uptime"
    );
    assert_eq!(brief.telemetry_uptime_pct, Some(44.4));

    // 1.6x interval jitter (8s spacing on a 5s nominal cadence) must NOT
    // drop uptime below 100%.
    let jitter_cov: Vec<CoverageEvent> = [0_u64, 8, 16, 24]
        .into_iter()
        .map(|offset| CoverageEvent {
            ts: T0 + offset,
            collector: "gpu".to_string(),
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 1,
            observed_nodes: 1,
            degraded: false,
            reason: None,
        })
        .collect();
    let jitter_uptime = compute_telemetry_uptime(
        &[],
        &[],
        &jitter_cov,
        Some(5),
        Some((T0, T0 + 24)),
        Some(24),
        false,
    )
    .expect("jitter uptime");
    assert_eq!(jitter_uptime.floored_pct, 100.0);
}

#[test]
fn totals_evidence_overall_and_coverage_at_follow_strict_ordering() {
    let complete = AllocationEvidence::Complete;
    let lower = AllocationEvidence::LowerBound;
    let partial = AllocationEvidence::PartialNodeScope;

    assert_eq!(
        TotalsEvidence {
            gpu_energy: complete,
            idle_gpu: complete,
        }
        .overall(),
        complete
    );
    assert_eq!(
        TotalsEvidence {
            gpu_energy: lower,
            idle_gpu: complete,
        }
        .overall(),
        lower
    );
    assert_eq!(
        TotalsEvidence {
            gpu_energy: complete,
            idle_gpu: lower,
        }
        .overall(),
        lower
    );
    assert_eq!(
        TotalsEvidence {
            gpu_energy: lower,
            idle_gpu: partial,
        }
        .overall(),
        partial
    );
    assert_eq!(
        TotalsEvidence {
            gpu_energy: partial,
            idle_gpu: complete,
        }
        .overall(),
        partial
    );

    let windows = vec![
        CoverageWindow {
            start_unix: 100,
            end_unix: 120,
            start_rel_s: 0.0,
            end_rel_s: 20.0,
            observed_fraction: 1.0,
            collector: "gpu".to_string(),
            scope: "allocation".to_string(),
            degraded: false,
            reason: None,
        },
        CoverageWindow {
            start_unix: 140,
            end_unix: 160,
            start_rel_s: 40.0,
            end_rel_s: 60.0,
            observed_fraction: 0.5,
            collector: "gpu".to_string(),
            scope: "allocation".to_string(),
            degraded: true,
            reason: Some("partial".to_string()),
        },
    ];
    assert!(coverage_at(&windows, 99).is_none());
    assert_eq!(coverage_at(&windows, 100).map(|w| w.start_unix), Some(100));
    assert_eq!(coverage_at(&windows, 120).map(|w| w.start_unix), Some(100));
    assert!(coverage_at(&windows, 121).is_none());
    assert_eq!(coverage_at(&windows, 150).map(|w| w.start_unix), Some(140));
    assert!(coverage_at(&windows, 161).is_none());
}

#[test]
fn compute_telemetry_uptime_covers_single_tick_duplicates_rolling_tail_and_gpu_cpu_fallbacks() {
    let cov = |ts: u64, collector: &str, expected: u32, observed: u32| CoverageEvent {
        ts,
        collector: collector.to_string(),
        scope: CollectorCoverageScope::Allocation,
        expected_nodes: expected,
        observed_nodes: observed,
        degraded: observed < expected,
        reason: None,
    };

    // 1. Single coverage event (ticks.len() == 1) with partial fraction 1/2.
    let single = vec![cov(T0, "gpu", 2, 1)];
    let u_single_wall = compute_telemetry_uptime(&[], &[], &single, Some(5), None, Some(20), false)
        .expect("single tick with wall");
    assert_eq!(u_single_wall.observed_seconds, 10.0);
    assert_eq!(u_single_wall.uncovered_seconds, 10.0);
    assert_eq!(u_single_wall.floored_pct, 50.0);

    let u_single_open = compute_telemetry_uptime(&[], &[], &single, Some(5), None, None, false)
        .expect("single tick rolling");
    assert_eq!(u_single_open.observed_seconds, 2.5);
    assert_eq!(u_single_open.uncovered_seconds, 2.5);

    // 2. Duplicate coverage timestamps take conservative minimum fraction, zero-observed GPU
    //    falls back to active CPU, and rolling tail (wall_seconds=None) credits final tick.
    let multi_cov = vec![
        cov(T0, "gpu", 2, 0),
        cov(T0, "cpu", 2, 2),
        cov(T0, "cpu", 2, 1), // duplicate ts -> min(1.0, 0.5) = 0.5
        cov(T0 + 5, "cpu", 2, 2),
        cov(T0 + 10, "cpu", 2, 2),
    ];
    let rolling = compute_telemetry_uptime(&[], &[], &multi_cov, Some(5), None, None, false)
        .expect("rolling cpu coverage");
    // [0,5]: 5*0.5 obs + 2.5 uncov; [5,10]: 5 obs; tail: 5*1.0 obs => 12.5 / 15.0 = 83.3%
    assert_eq!(rolling.observed_seconds, 12.5);
    assert_eq!(rolling.uncovered_seconds, 2.5);
    assert_eq!(rolling.floored_pct, 83.3);

    // Closed span larger than accounted stretch adds trailing time to uncovered.
    let closed_short =
        compute_telemetry_uptime(&[], &[], &multi_cov, Some(5), None, Some(25), false)
            .expect("closed stretch");
    assert_eq!(closed_short.observed_seconds, 7.5);
    assert_eq!(closed_short.uncovered_seconds, 17.5);

    // 3. GPU sample-timestamp fallback (legacy runs without coverage.jsonl):
    //    single valid tick -> 100%, single invalid tick -> 0%.
    let one_gpu_ok = vec![gpu_row(&iso(0), "n1", "g1", "75")];
    let u_gpu1 = compute_telemetry_uptime(&one_gpu_ok, &[], &[], Some(5), None, Some(10), false)
        .expect("single gpu ok");
    assert_eq!(u_gpu1.floored_pct, 100.0);
    let one_gpu_na = vec![gpu_row(&iso(0), "n1", "g1", "[N/A]")];
    let u_gpu_na = compute_telemetry_uptime(&one_gpu_na, &[], &[], Some(5), None, None, false)
        .expect("single gpu na");
    assert_eq!(u_gpu_na.floored_pct, 0.0);

    // Multi-sample GPU fallback with invalid timestamp skipped, duplicate timestamp OR-merged,
    // an invalid-util tick, a stall gap (>2x interval), and both closed and rolling tails.
    let gpu_series = vec![
        gpu_row("not-a-timestamp", "n1", "g1", "50"),
        gpu_row(&iso(0), "n1", "g1", "[N/A]"),
        gpu_row(&iso(0), "n1", "g2", "80"), // merges with ts=0 -> true
        gpu_row(&iso(5), "n1", "g1", "[N/A]"), // start_ok = false
        gpu_row(&iso(25), "n1", "g1", "60"), // 20s stretch (>10s) -> 5s credited (false) + 15s stall
        gpu_row(&iso(30), "n1", "g1", "[N/A]"), // rolling tail with last ok=false
    ];
    let gpu_closed =
        compute_telemetry_uptime(&gpu_series, &[], &[], Some(5), None, Some(40), false)
            .expect("gpu closed");
    assert_eq!(gpu_closed.observed_seconds, 10.0);
    assert_eq!(gpu_closed.uncovered_seconds, 30.0);
    assert_eq!(gpu_closed.floored_pct, 25.0);

    let gpu_rolling = compute_telemetry_uptime(&gpu_series, &[], &[], Some(5), None, None, false)
        .expect("gpu rolling");
    assert_eq!(gpu_rolling.observed_seconds, 10.0);
    assert_eq!(gpu_rolling.uncovered_seconds, 25.0);

    // 4. CPU sample fallback when GPU rows are empty.
    let cpu_row = |at: Option<&str>, pct: Option<f64>| -> CpuSampleRow {
        serde_json::from_value(serde_json::json!({
            "sampled_at": at,
            "node": "n1",
            "cpu_util_pct": pct
        }))
        .expect("cpu row")
    };
    let cpu_rows = vec![
        cpu_row(None, Some(50.0)),
        cpu_row(Some(&iso(0)), Some(40.0)),
        cpu_row(Some(&iso(5)), None),
        cpu_row(Some(&iso(10)), Some(60.0)),
    ];
    // Disabled CPU fallback returns None; enabled computes uptime with rolling ok tail.
    assert!(compute_telemetry_uptime(&[], &cpu_rows, &[], Some(5), None, None, false).is_none());
    assert!(compute_telemetry_uptime(&[], &[], &[], Some(5), None, None, true).is_none());
    let cpu_u = compute_telemetry_uptime(&[], &cpu_rows, &[], Some(5), None, None, true)
        .expect("cpu fallback uptime");
    // [0,5]: 5 obs; [5,10]: 5 uncov; rolling tail at 10 (ok=true): 5 obs => 10 / 15 = 66.6%
    assert_eq!(cpu_u.observed_seconds, 10.0);
    assert_eq!(cpu_u.uncovered_seconds, 5.0);
    assert_eq!(cpu_u.floored_pct, 66.6);

    // 5. build_cpu_coverage_windows isolates CPU collector events and emits stalls/tails;
    //    longest_outage_seconds tracks a later longer outage.
    let mixed_events = vec![
        cov(T0, "gpu", 1, 1),
        cov(T0, "cpu", 1, 1),
        cov(T0 + 25, "cpu", 1, 1), // 20s stall after 5s credit
    ];
    let cpu_windows = build_cpu_coverage_windows(&mixed_events, T0, T0 + 50, Some(5));
    assert!(cpu_windows.iter().all(|w| w.collector == "cpu"));
    assert!(
        cpu_windows
            .iter()
            .any(|w| w.reason.as_deref() == Some(SAMPLER_STALL_REASON))
    );
    assert!(
        cpu_windows
            .iter()
            .any(|w| w.reason.as_deref() == Some(UNOBSERVED_TAIL_REASON))
    );
    assert!(build_cpu_coverage_windows(&[cov(T0, "gpu", 1, 1)], T0, T0 + 10, Some(5)).is_empty());

    let outages = [
        coverage_window(0.0, 5.0, 0.0),
        coverage_window(5.0, 10.0, 1.0),
        coverage_window(10.0, 30.0, 0.0),
    ];
    assert_eq!(longest_outage_seconds(&outages), 20.0);
}
