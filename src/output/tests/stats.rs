use super::{kv_value, normalized_lines};
use crate::job::{
    CollectorCoverage, CollectorCoverageScope, CollectorStatus, CpuNodeSample, CpuSnapshot,
    CpuSummary, GpuDeviceSample, GpuProcessSample, GpuSnapshot, SamplerSnapshot, SchedulerSource,
    SchedulerStatus, StatsSnapshot,
};
use crate::output::layout::{csv_field_quoted as csv_field, format_decimal};
use crate::output::stats::{
    StatsTextContext, format_optional_f64, format_tres_map, write_stats_snapshot,
    write_stats_snapshot_csv, write_stats_snapshot_csv_with_window, write_stats_snapshot_jsonl,
    write_stats_snapshot_with_context,
};
use crate::term::StyleContext;

#[test]
fn stats_snapshot_surfaces_cpu_nodes_and_multi_node_summary() {
    let cpu = CpuSnapshot {
        sampled_at: "2026-04-05T10:00:10Z".into(),
        nodes: vec![
            CpuNodeSample {
                node: Some("node01".into()),
                cpu_util_pct: Some(40.0),
                core_count: Some(64),
                loadavg_1m: Some(12.5),
            },
            CpuNodeSample {
                node: Some("node02".into()),
                cpu_util_pct: Some(60.0),
                core_count: Some(32),
                loadavg_1m: Some(8.0),
            },
        ],
        summary: CpuSummary {
            node_count: 2,
            mean_util_pct: Some(50.0),
            max_util_pct: Some(60.0),
            total_core_count: Some(96),
        },
    };
    let stats = StatsSnapshot {
        job_id: "12345".into(),
        record: None,
        metrics_dir: None,
        scheduler: SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        },
        available: true,
        reason: None,
        source: "sampler".into(),
        notes: vec![],
        sampler: Some(SamplerSnapshot {
            interval_seconds: 5,
            collectors: vec![],
            gpu: None,
            slurm: None,
            cpu: Some(cpu),
        }),
        steps: vec![],
        accounting: None,
        first_failure: None,
        watchdog: None,
        summary: None,
        phases: None,
        host_facts: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
    };

    let mut stats_out = Vec::new();
    write_stats_snapshot(&mut stats_out, &StyleContext::plain(), &stats).expect("stats");
    let text = String::from_utf8(stats_out).expect("utf8");
    let lines = normalized_lines(&text);
    for expected in [
        "CPU snapshot 2026-04-05T10:00:10Z",
        "NODE UTIL CORES LOAD 1M",
        "node01 40.0% 64 12.50",
        "node02 60.0% 32 8.00",
        "2 nodes mean util 50.0% max util 60.0% 96 cores",
    ] {
        assert!(
            lines.iter().any(|line| line == expected),
            "{expected}:\n{text}"
        );
    }

    let mut jsonl_out = Vec::new();
    write_stats_snapshot_jsonl(&mut jsonl_out, &stats).expect("jsonl");
    let jsonl = String::from_utf8(jsonl_out).expect("utf8");
    assert!(jsonl.contains("\"record_type\":\"cpu_node\""));
    assert!(jsonl.contains("\"record_type\":\"cpu_summary\""));
    assert!(jsonl.contains("\"cpu_util_pct\":40.0"));

    // stats --format json (serde) exposes the new nested cpu fields.
    let json = serde_json::to_value(&stats).expect("json");
    let summary = &json["sampler"]["cpu"]["summary"];
    assert_eq!(summary["mean_util_pct"], 50.0);
    assert_eq!(summary["total_core_count"], 96);
    assert_eq!(json["sampler"]["cpu"]["nodes"][0]["core_count"], 64);
}

/// A stats snapshot of a finished run that carries nothing but the given
/// run summary, per-phase report and sampler snapshot.
fn stats_snapshot_of(
    summary: Option<crate::job::RunTelemetrySummary>,
    phases: Option<crate::job::PhaseTelemetryReport>,
    sampler: Option<SamplerSnapshot>,
) -> StatsSnapshot {
    StatsSnapshot {
        job_id: "12345".into(),
        record: None,
        metrics_dir: None,
        scheduler: SchedulerStatus {
            state: "COMPLETED".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: None,
        },
        available: true,
        reason: None,
        source: "sampler".into(),
        notes: vec![],
        sampler,
        steps: vec![],
        accounting: None,
        first_failure: None,
        watchdog: None,
        summary,
        phases,
        host_facts: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
    }
}

fn stats_text(snapshot: &StatsSnapshot, style: &StyleContext) -> String {
    let mut out = Vec::new();
    write_stats_snapshot(&mut out, style, snapshot).expect("stats");
    String::from_utf8(out).expect("utf8")
}

/// Run summary of a 55-minute run on eight GPUs: 8975 GPU-seconds idle and
/// 1523.2538 Wh, with the given fields added or replaced.
fn run_summary_with(fields: serde_json::Value) -> crate::job::RunTelemetrySummary {
    let mut summary = serde_json::json!({
        "observed_seconds": 3197.5,
        "uncovered_seconds": 112.5,
        "coverage_ratio": 0.97,
        "idle_gpu_seconds": 8975.0,
        "idle_gpu_threshold_pct": 5.0,
        "idle_gpu_basis": "observed_gpu_intervals",
        "gpu_energy_joules": 5_483_713.75,
        "gpu_energy_wh": 1523.2538,
        "gpu_power_mean_w": 214.88,
        "wall_seconds": 3309
    });
    for (key, value) in fields.as_object().expect("fields object") {
        summary[key.as_str()] = value.clone();
    }
    serde_json::from_value(summary).expect("run summary")
}

/// Sampler snapshot whose only collector is a GPU collector with the given
/// node scope and node counts.
fn sampler_with_gpu_collector(
    scope: CollectorCoverageScope,
    expected_nodes: u32,
    observed_nodes: u32,
) -> SamplerSnapshot {
    SamplerSnapshot {
        interval_seconds: 5,
        collectors: vec![CollectorStatus {
            name: "gpu".into(),
            enabled: true,
            available: true,
            note: None,
            last_sampled_at: Some("2026-04-05T10:00:10Z".into()),
            coverage: Some(CollectorCoverage {
                scope,
                expected_nodes,
                observed_nodes,
                degraded: observed_nodes < expected_nodes,
                currently_degraded: None,
                degraded_ticks: None,
                reason: None,
            }),
        }],
        gpu: None,
        slurm: None,
        cpu: None,
    }
}

#[test]
fn stats_process_table_names_a_gpu_by_its_index_on_the_node_and_keeps_the_uuid_otherwise() {
    let device = |node: &str, index: Option<&str>, uuid: &str| GpuDeviceSample {
        node: Some(node.into()),
        rank: None,
        local_rank: None,
        service: None,
        collector: Some("nvidia-smi".into()),
        vendor: None,
        device_kind: None,
        parent_uuid: None,
        mig_gi_id: None,
        mig_ci_id: None,
        mig_profile: None,
        index: index.map(Into::into),
        uuid: Some(uuid.into()),
        name: Some("A100".into()),
        utilization_gpu: Some("87".into()),
        utilization_memory: Some("73".into()),
        memory_used_mib: Some("4096".into()),
        memory_total_mib: Some("8192".into()),
        temperature_c: Some("55".into()),
        power_draw_w: Some("220".into()),
        power_limit_w: Some("300".into()),
    };
    let process = |pid: &str, node: &str, gpu_uuid: Option<&str>| GpuProcessSample {
        node: Some(node.into()),
        rank: None,
        local_rank: None,
        service: None,
        collector: Some("nvidia-smi".into()),
        gpu_uuid: gpu_uuid.map(Into::into),
        pid: Some(pid.into()),
        process_name: Some("python".into()),
        used_memory_mib: Some("2048".into()),
    };
    let snapshot = stats_snapshot_of(
        None,
        None,
        Some(SamplerSnapshot {
            interval_seconds: 5,
            collectors: vec![],
            gpu: Some(GpuSnapshot {
                sampled_at: "2026-04-05T10:00:10Z".into(),
                nodes: vec![],
                gpus: vec![
                    device("node01", Some("2"), "GPU-aaaa"),
                    device("node02", Some("0"), "GPU-bbbb"),
                    device("node02", None, "GPU-cccc"),
                    device("node02", Some(" "), "GPU-eeee"),
                ],
                processes: vec![
                    process("101", "node01", Some("GPU-aaaa")),
                    process("102", "node02", Some("GPU-bbbb")),
                    // The UUID of a device on another node names no GPU here.
                    process("103", "node02", Some("GPU-aaaa")),
                    // Devices that recorded no index (or a blank one).
                    process("104", "node02", Some("GPU-cccc")),
                    process("105", "node02", Some("GPU-eeee")),
                    // No sampled device carries this UUID.
                    process("106", "node02", Some("GPU-dddd")),
                    process("107", "node02", None),
                ],
            }),
            slurm: None,
            cpu: None,
        }),
    );
    let text = stats_text(&snapshot, &StyleContext::plain());
    let lines = normalized_lines(&text);
    for expected in [
        "PID PROCESS SERVICE GPU MEMORY",
        "101 python - GPU 2 2048 MiB",
        "102 python - GPU 0 2048 MiB",
        "103 python - GPU-aaaa 2048 MiB",
        "104 python - GPU-cccc 2048 MiB",
        "105 python - GPU-eeee 2048 MiB",
        "106 python - GPU-dddd 2048 MiB",
        "107 python - - 2048 MiB",
    ] {
        assert!(
            lines.iter().any(|line| line == expected),
            "{expected}:\n{text}"
        );
    }

    // The machine-readable forms keep the UUID.
    let json = serde_json::to_value(&snapshot).expect("json");
    let processes = json["sampler"]["gpu"]["processes"]
        .as_array()
        .expect("processes");
    assert_eq!(processes[0]["gpu_uuid"], "GPU-aaaa");
    assert_eq!(processes[1]["gpu_uuid"], "GPU-bbbb");
    assert!(!json.to_string().contains("GPU 2"));
    let mut jsonl_out = Vec::new();
    write_stats_snapshot_jsonl(&mut jsonl_out, &snapshot).expect("jsonl");
    let jsonl = String::from_utf8(jsonl_out).expect("utf8");
    let process_rows: Vec<serde_json::Value> = jsonl
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|row| row["record_type"] == "gpu_process")
        .collect();
    assert_eq!(process_rows.len(), 7);
    assert_eq!(process_rows[0]["process"]["gpu_uuid"], "GPU-aaaa");
    assert_eq!(process_rows[1]["process"]["gpu_uuid"], "GPU-bbbb");
    assert!(
        !jsonl.contains("GPU 2") && !jsonl.contains("GPU 0"),
        "{jsonl}"
    );
}

#[test]
fn stats_summary_names_telemetry_uptime_and_prints_durations_and_gpu_time_in_the_shared_style() {
    let complete = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "observed_seconds": 3310.0,
            "uncovered_seconds": 0.0,
            "coverage_ratio": 1.0,
            "allocation_evidence": "complete"
        }))),
        None,
        None,
    );
    let text = stats_text(&complete, &StyleContext::plain());
    assert_eq!(
        kv_value(&text, "telemetry uptime").as_deref(),
        Some("100.0% (55m 10s observed, 0s not observed; complete (no gaps))"),
        "{text}"
    );
    // GPU time (GPU count x time) reads in its natural unit, and a complete
    // total is stated plainly without raw internal basis strings.
    assert_eq!(
        kv_value(&text, "GPU idle").as_deref(),
        Some("2.5 GPU-h (GPU busy <= 5%)"),
        "{text}"
    );
    assert_eq!(
        kv_value(&text, "GPU energy").as_deref(),
        Some("1.52 kWh (average 215 W)"),
        "{text}"
    );
    let lowercase = text.to_ascii_lowercase();
    assert!(!lowercase.contains("coverage"), "{text}");
    assert!(!lowercase.contains("uncovered"), "{text}");
    assert!(!lowercase.contains("observed_gpu_intervals"), "{text}");
    assert!(!lowercase.contains("exact"), "{text}");

    // Fractional seconds are rounded to whole seconds; without a ratio the
    // line states the two durations alone.
    let without_ratio = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "coverage_ratio": null,
            "allocation_evidence": "complete"
        }))),
        None,
        None,
    );
    assert_eq!(
        kv_value(
            &stats_text(&without_ratio, &StyleContext::plain()),
            "telemetry uptime"
        )
        .as_deref(),
        Some("53m 18s observed, 1m 53s not observed; complete")
    );

    // The machine-readable forms keep the recorded numbers.
    let json = serde_json::to_value(&complete).expect("json");
    assert_eq!(json["summary"]["observed_seconds"], 3310.0);
    assert_eq!(json["summary"]["uncovered_seconds"], 0.0);
    assert_eq!(json["summary"]["coverage_ratio"], 1.0);
    assert_eq!(json["summary"]["idle_gpu_seconds"], 8975.0);
    assert_eq!(json["summary"]["gpu_energy_joules"], 5_483_713.75);
}

#[test]
fn stats_summary_states_the_allocation_wide_totals_by_their_evidence_class() {
    let text_for = |fields: serde_json::Value, sampler: Option<SamplerSnapshot>, unicode: bool| {
        stats_text(
            &stats_snapshot_of(Some(run_summary_with(fields)), None, sampler),
            &StyleContext::for_test(false, unicode),
        )
    };
    let idle_and_energy = |text: &str| {
        (
            kv_value(text, "GPU idle").expect("GPU idle line"),
            kv_value(text, "GPU energy").expect("GPU energy line"),
        )
    };

    // A lower bound carries the sign and the words, and names the telemetry
    // uptime the bound comes from.
    let lower_bound = text_for(
        serde_json::json!({"allocation_evidence": "lower_bound"}),
        None,
        true,
    );
    assert_eq!(
        idle_and_energy(&lower_bound),
        (
            "≥ 2.5 GPU-h (lower bound, telemetry uptime 97.0%; GPU busy <= 5%)".to_string(),
            "≥ 1.52 kWh (lower bound, telemetry uptime 97.0%; average 215 W)".to_string()
        ),
        "{lower_bound}"
    );
    // A terminal without Unicode gets the ASCII form of the sign.
    let ascii = text_for(
        serde_json::json!({"allocation_evidence": "lower_bound"}),
        None,
        false,
    );
    assert!(
        idle_and_energy(&ascii)
            .0
            .starts_with(">= 2.5 GPU-h (lower bound, "),
        "{ascii}"
    );
    assert!(!ascii.contains('≥'), "{ascii}");
    // Without a recorded ratio the bound still says why it is one.
    let no_ratio = text_for(
        serde_json::json!({"allocation_evidence": "lower_bound", "coverage_ratio": null}),
        None,
        true,
    );
    assert_eq!(
        idle_and_energy(&no_ratio).1,
        "≥ 1.52 kWh (lower bound, gaps excluded; average 215 W)",
        "{no_ratio}"
    );

    // An allocation that was never observed as a whole gets no total, only
    // what the observed GPUs showed.
    let partial = text_for(
        serde_json::json!({"allocation_evidence": "partial_node_scope"}),
        None,
        true,
    );
    assert_eq!(
        idle_and_energy(&partial),
        (
            "not stated (allocation only partly observed; the observed GPUs were idle for 2.5 GPU-h; GPU busy <= 5%)"
                .to_string(),
            "not stated (allocation only partly observed; the observed GPUs used 1.52 kWh; average 215 W)"
                .to_string()
        ),
        "{partial}"
    );

    // A summary without a class (no per-tick coverage events) keeps the
    // older reading: gaps make both totals lower bounds ...
    let gaps_without_class = text_for(serde_json::json!({}), None, true);
    let (idle, energy) = idle_and_energy(&gaps_without_class);
    assert!(idle.starts_with("≥ 2.5 GPU-h (lower bound, "), "{idle}");
    assert!(energy.starts_with("≥ 1.52 kWh (lower bound, "), "{energy}");
    // ... a run without gaps states them as they are ...
    let complete_without_class = text_for(
        serde_json::json!({"coverage_ratio": 1.0, "uncovered_seconds": 0.0}),
        Some(sampler_with_gpu_collector(
            CollectorCoverageScope::Allocation,
            2,
            2,
        )),
        true,
    );
    assert_eq!(
        idle_and_energy(&complete_without_class),
        (
            "2.5 GPU-h (GPU busy <= 5%)".to_string(),
            "1.52 kWh (average 215 W)".to_string()
        ),
        "{complete_without_class}"
    );
    // ... and a GPU collector that sampled the batch node only supports a
    // lower bound for the energy and no idle total.
    let batch_node_without_class = text_for(
        serde_json::json!({"coverage_ratio": 1.0, "uncovered_seconds": 0.0}),
        Some(sampler_with_gpu_collector(
            CollectorCoverageScope::BatchNode,
            2,
            1,
        )),
        true,
    );
    let (idle, energy) = idle_and_energy(&batch_node_without_class);
    assert!(
        idle.starts_with("not stated (allocation only partly observed; "),
        "{idle}"
    );
    assert!(
        energy.starts_with("≥ 1.52 kWh (lower bound, telemetry uptime 100.0%; "),
        "{energy}"
    );
}

#[test]
fn stats_text_and_the_report_take_the_evidence_class_from_one_rule() {
    use crate::job::{AllocationEvidence, allocation_totals_evidence};

    let classes = [
        None,
        Some(AllocationEvidence::Complete),
        Some(AllocationEvidence::LowerBound),
        Some(AllocationEvidence::PartialNodeScope),
    ];
    for class in classes {
        for ratio in [None, Some(0.5), Some(0.998), Some(0.999), Some(1.0)] {
            for gpu_covers_allocation in [true, false] {
                let mut summary = run_summary_with(serde_json::json!({}));
                summary.allocation_evidence = class;
                summary.coverage_ratio = ratio;
                summary.uncovered_seconds = if ratio.is_some_and(|r| r < 0.999) {
                    112.5
                } else {
                    0.0
                };
                let shared = allocation_totals_evidence(Some(&summary), gpu_covers_allocation);
                let report =
                    crate::report::series::totals_evidence(Some(&summary), gpu_covers_allocation);
                assert_eq!(
                    shared,
                    (report.gpu_energy, report.idle_gpu),
                    "class {class:?}, ratio {ratio:?}, GPU collector covers the allocation: {gpu_covers_allocation}"
                );
                // The class the summary names wins; without one, gaps or a
                // collector that missed part of the allocation lower it.
                let expected = match class {
                    Some(class) => (class, class),
                    None if !gpu_covers_allocation => (
                        AllocationEvidence::LowerBound,
                        AllocationEvidence::PartialNodeScope,
                    ),
                    None if ratio.is_some_and(|ratio| ratio < 0.999) => (
                        AllocationEvidence::LowerBound,
                        AllocationEvidence::LowerBound,
                    ),
                    None => (AllocationEvidence::Complete, AllocationEvidence::Complete),
                };
                assert_eq!(shared, expected, "class {class:?}, ratio {ratio:?}");
            }
        }
    }
}

#[test]
fn stats_phase_table_prints_durations_gpu_time_and_telemetry_uptime() {
    let phase = |name: &str, fields: serde_json::Value| {
        let mut row = serde_json::json!({
            "name": name,
            "track": "main",
            "kind": "declared",
            "iteration_count": 1,
            "active": false,
            "overrun": false,
            "too_short": false,
            "duration_seconds": 0.0,
            "observed_seconds": 0.0,
            "uncovered_seconds": 0.0,
            "degraded_coverage": false,
            "unobserved": false,
            "sub_interval": false
        });
        for (key, value) in fields.as_object().expect("fields object") {
            row[key.as_str()] = value.clone();
        }
        row
    };
    let report_with = |sampler_interval_seconds: u64, residual_wh: f64| {
        let report = serde_json::json!({
            "source": "declared",
            "sampler_interval_seconds": sampler_interval_seconds,
            "phases": [
                phase("queue", serde_json::json!({
                    "duration_seconds": 44.0,
                    "uncovered_seconds": 44.0,
                    "coverage_ratio": 0.0,
                    "degraded_coverage": true,
                    "unobserved": true
                })),
                phase("stage_weights", serde_json::json!({
                    "overrun": true,
                    "duration_seconds": 1009.0,
                    "observed_seconds": 1009.0,
                    "coverage_ratio": 1.0,
                    "gpu_util_pct": {"min": 0.0, "mean": 0.59, "p95": 1.0, "max": 1.0, "sample_count": 1624},
                    "declared_idle_gpu_seconds": 8072.0,
                    "undeclared_idle_gpu_seconds": 0.0,
                    "gpu_energy_wh": 132.3374
                })),
                phase("train", serde_json::json!({
                    "duration_seconds": 2280.0,
                    "observed_seconds": 2167.5,
                    "uncovered_seconds": 112.5,
                    "coverage_ratio": 0.95,
                    "degraded_coverage": true,
                    "gpu_util_pct": {"min": 0.0, "mean": 74.3, "p95": 91.0, "max": 95.0, "sample_count": 3000},
                    "declared_idle_gpu_seconds": 0.0,
                    "undeclared_idle_gpu_seconds": 743.0,
                    "gpu_energy_wh": 1388.0499
                })),
                phase("checkpoint", serde_json::json!({
                    "duration_seconds": 3.0,
                    "observed_seconds": 3.0,
                    "coverage_ratio": 1.0,
                    "sub_interval": true
                }))
            ],
            "conservation": {
                "main_track_duration_seconds": 3289.0,
                "unattributed_duration_seconds": 65.0,
                "gpu_energy_wh_total": 1523.2538,
                "partial_coverage_residual_gpu_energy_wh": residual_wh,
                "conserved_within_tolerance": true
            }
        });
        serde_json::from_value::<crate::job::PhaseTelemetryReport>(report).expect("phase report")
    };

    let text = stats_text(
        &stats_snapshot_of(None, Some(report_with(5, 0.0)), None),
        &StyleContext::plain(),
    );
    let lines = normalized_lines(&text);
    for expected in [
        "Phases (declared; sampled every 5s):",
        "PHASE TRACK DUR TELEMETRY UPTIME GPU MEAN IDLE (PLANNED/UNPLANNED) ENERGY WH FLAGS",
        "queue main 44s unobserved - - - —",
        "stage_weights main 16m 49s 100% 0.6% 2.2 GPU-h / 0 GPU-s 132.34 overrun",
        "train main 38m 95% 74.3% 0 GPU-s / 12 GPU-min 1388.05 partly measured",
        "checkpoint main 3s 100% - - — (<5s) too short to measure",
        "phases add up to the run total (1.52 kWh); 1m 05s unattributed",
    ] {
        assert!(
            lines.iter().any(|line| line == expected),
            "{expected}:\n{text}"
        );
    }
    let lowercase = text.to_ascii_lowercase();
    assert!(!lowercase.contains("coverage"), "{text}");
    assert!(!lowercase.contains("partial_cov"), "{text}");

    // A sampler interval of a minute or more reads as a duration too, and a
    // residual left by partly observed phases is named in plain language.
    let slow_sampler = stats_text(
        &stats_snapshot_of(None, Some(report_with(90, 0.5)), None),
        &StyleContext::plain(),
    );
    let lines = normalized_lines(&slow_sampler);
    for expected in [
        "Phases (declared; sampled every 1m 30s):",
        "checkpoint main 3s 100% - - — (<1m 30s) too short to measure",
        "phases add up to the run total (1.52 kWh); 0.50 Wh residual from partly measured phases; 1m 05s unattributed",
    ] {
        assert!(
            lines.iter().any(|line| line == expected),
            "{expected}:\n{slow_sampler}"
        );
    }

    // Keep percentages on the same side of the inclusion threshold while
    // retaining enough digits to recover each raw ratio in CSV.
    let mut fractional = report_with(5, 0.0);
    fractional.phases[1].coverage_ratio = Some(0.998);
    fractional.phases[2].coverage_ratio = Some(0.946);
    let fractional = stats_snapshot_of(None, Some(fractional), None);
    let phase_text = stats_text(&fractional, &StyleContext::plain());
    assert!(
        phase_text.contains("99.8%") && phase_text.contains("94.6%"),
        "{phase_text}"
    );
    let mut precise_csv = Vec::new();
    write_stats_snapshot_csv(&mut precise_csv, &fractional).unwrap();
    let precise_csv = String::from_utf8(precise_csv).unwrap();
    assert!(
        precise_csv.contains("\"0.998\"") && precise_csv.contains("\"0.946\""),
        "{precise_csv}"
    );

    // The CSV form keeps the seconds and its header.
    let mut csv_out = Vec::new();
    write_stats_snapshot_csv(
        &mut csv_out,
        &stats_snapshot_of(None, Some(report_with(5, 0.0)), None),
    )
    .expect("csv");
    let csv = String::from_utf8(csv_out).expect("utf8");
    assert!(
        csv.starts_with(
            "job_id,phase,track,kind,iterations,duration_seconds,observed_seconds,uncovered_seconds,coverage_ratio,"
        ),
        "{csv}"
    );
    assert!(
        csv.lines().any(|line| line
            == "\"12345\",\"train\",\"main\",\"declared\",1,2280.00,2167.50,112.50,\"0.95\",\"74.30\",\"91.00\",\"\",\"\",\"\",\"0.00\",\"743.00\",\"1388.0499\",\"\",false,false,false"),
        "{csv}"
    );
}

#[test]
fn csv_field_and_format_tres_map_quote_and_join() {
    assert_eq!(csv_field("plain"), "\"plain\"");
    assert_eq!(csv_field("a\"b"), "\"a\"\"b\"");
    assert_eq!(csv_field(""), "\"\"");

    let mut map = std::collections::BTreeMap::new();
    map.insert("gres/gpu".to_string(), "1".to_string());
    map.insert("cpu".to_string(), "4".to_string());
    assert_eq!(format_tres_map(&map), "cpu=4;gres/gpu=1");
    assert_eq!(format_tres_map(&std::collections::BTreeMap::new()), "");
}

#[test]
fn csv_floats_keep_six_decimals_while_text_uses_two() {
    assert_eq!(format_optional_f64(None), None);
    assert_eq!(format_optional_f64(Some(1.5)).as_deref(), Some("1.500000"));
    assert_eq!(format_optional_f64(Some(0.0)).as_deref(), Some("0.000000"));
    assert_eq!(format_decimal(1.5), "1.50");
}

#[test]
fn stats_summary_floors_near_100_uptime_when_unobserved_seconds_exist() {
    let near_full = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "observed_seconds": 996.0,
            "uncovered_seconds": 4.0,
            "coverage_ratio": 0.9998,
            "allocation_evidence": "lower_bound"
        }))),
        None,
        None,
    );
    let text = stats_text(&near_full, &StyleContext::plain());
    assert_eq!(
        kv_value(&text, "telemetry uptime").as_deref(),
        Some("99.9% (16m 36s observed, 4s not observed)"),
        "{text}"
    );
}

#[test]
fn stats_text_context_surfaces_cpu_breakdown_sampling_warning_window_and_no_metrics() {
    use crate::insight::run_telemetry::{
        SamplingAdequacy, SamplingAdequacyTier, derive_cpu_breakdown,
    };

    let summary = run_summary_with(serde_json::json!({
        "observed_seconds": 120.0,
        "uncovered_seconds": 0.0,
        "coverage_ratio": 1.0,
        "allocation_evidence": "complete",
        "queue_wait_seconds": 15,
        "time_to_ready_seconds": 58,
        "wall_seconds": 60,
        "peak_gpu_memory_mib": 21042,
        "cpu_util_pct": {"min": 1.0, "mean": 2.1, "p95": 3.0, "max": 4.0, "sample_count": 20},
        "gpu_energy_joules": 22091.4,
        "gpu_energy_wh": 6.1365,
        "gpu_power_mean_w": 179.6
    }));
    let snapshot = stats_snapshot_of(Some(summary), None, None);
    let breakdown = derive_cpu_breakdown(Some(2.1), Some(32), Some(55.0), Some(99), Some(4));
    let adequacy = SamplingAdequacy {
        tier: SamplingAdequacyTier::Coarse,
        sample_count: 6,
        interval_seconds: 30,
        wall_seconds: Some(120),
        interval_to_wall_ratio: Some(0.25),
        too_few_samples: true,
        rapid_burst_aliasing: false,
        rapid_swing_reversals: 0,
        reversal_rate: 0.0,
        warning: Some(
            "Only 6 samples (every 30s) for a 2m job: short bursts can be missed.".into(),
        ),
        totals_quality_label: "complete (no gaps)",
    };

    let mut out = Vec::new();
    write_stats_snapshot_with_context(
        &mut out,
        &StyleContext::plain(),
        &snapshot,
        &StatsTextContext {
            cpu_breakdown: Some(&breakdown),
            sampling_adequacy: Some(&adequacy),
            cpu_only_job: false,
            windowed: true,
            details: true,
            ..StatsTextContext::default()
        },
    )
    .expect("windowed stats");
    let text = String::from_utf8(out).expect("utf8");
    assert_eq!(
        kv_value(&text, "window length").as_deref(),
        Some("1m"),
        "{text}"
    );
    assert!(kv_value(&text, "wall time").is_none(), "{text}");
    assert!(kv_value(&text, "queue wait").is_none(), "{text}");
    assert!(kv_value(&text, "time to ready").is_none(), "{text}");
    assert_eq!(
        kv_value(&text, "CPU").as_deref(),
        Some("about 0.6 of 4 booked cores busy (14%)"),
        "{text}"
    );
    assert!(
        kv_value(&text, "node CPU (all 32 cores)").is_some(),
        "{text}"
    );
    assert_eq!(
        kv_value(&text, "peak VRAM").as_deref(),
        Some("20.5 GiB"),
        "{text}"
    );
    assert!(
        text.contains("Only 6 samples (every 30s) for a 2m job"),
        "{text}"
    );

    // Summary CSV emits metric,value,unit,notes rows and honors windowed mode.
    let mut csv_out = Vec::new();
    write_stats_snapshot_csv_with_window(&mut csv_out, &snapshot, true).expect("summary csv");
    let csv = String::from_utf8(csv_out).expect("utf8");
    assert!(csv.starts_with("metric,value,unit,notes\n"), "{csv}");
    assert!(
        csv.contains("\"window_length_seconds\",\"60\",\"s\",\"window\""),
        "{csv}"
    );
    assert!(!csv.contains("\"queue_wait_seconds\""), "{csv}");
    assert!(
        csv.contains("\"peak_gpu_memory_mib\",\"21042\",\"MiB\",\"20.5 GiB\""),
        "{csv}"
    );

    // No-metrics run says "metrics were off for this run" instead of 0.0% telemetry uptime.
    let no_metrics = stats_snapshot_of(
        Some(
            serde_json::from_value(serde_json::json!({
                "observed_seconds": 0.0,
                "uncovered_seconds": 600.0,
                "coverage_ratio": 0.0,
                "idle_gpu_threshold_pct": 5.0,
                "wall_seconds": 600,
                "parsed_jsonl_lines": 0
            }))
            .expect("no-metrics summary"),
        ),
        None,
        None,
    );
    let no_metrics_text = stats_text(&no_metrics, &StyleContext::plain());
    assert_eq!(
        kv_value(&no_metrics_text, "telemetry").as_deref(),
        Some("metrics were off for this run"),
        "{no_metrics_text}"
    );
    assert!(
        kv_value(&no_metrics_text, "telemetry uptime").is_none(),
        "{no_metrics_text}"
    );

    // Lower-bound idle GPU of 0 seconds prints "unknown (only X% measured)".
    let zero_idle_lb = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "observed_seconds": 40.0,
            "uncovered_seconds": 60.0,
            "coverage_ratio": 0.4,
            "allocation_evidence": "lower_bound",
            "idle_gpu_seconds": 0.0
        }))),
        None,
        None,
    );
    let zero_idle_text = stats_text(&zero_idle_lb, &StyleContext::plain());
    assert_eq!(
        kv_value(&zero_idle_text, "GPU idle").as_deref(),
        Some("unknown (only 40.0% measured)"),
        "{zero_idle_text}"
    );

    // CPU-only run suppresses GPU degraded warnings.
    let cpu_only_snap = stats_snapshot_of(
        None,
        None,
        Some(sampler_with_gpu_collector(
            CollectorCoverageScope::Unknown,
            1,
            0,
        )),
    );
    let mut cpu_only_out = Vec::new();
    write_stats_snapshot_with_context(
        &mut cpu_only_out,
        &StyleContext::plain(),
        &cpu_only_snap,
        &StatsTextContext {
            cpu_only_job: true,
            ..StatsTextContext::default()
        },
    )
    .expect("cpu-only stats");
    let cpu_only_text = String::from_utf8(cpu_only_out).expect("utf8");
    assert!(
        !cpu_only_text.contains("TELEMETRY DEGRADED"),
        "{cpu_only_text}"
    );
}

#[test]
fn requested_vs_used_gpu_memory_uses_fleet_peak_and_falls_back_to_per_gpu_capacity() {
    let four_gpu_host = crate::job::HostFacts {
        schema_version: 1,
        captured_at_unix: None,
        nodelist: Some("node-01".into()),
        node_count: Some(1),
        primary_node: Some("node-01".into()),
        kernel: None,
        arch: None,
        slurm_version: None,
        runtime_backend: None,
        runtime_version: None,
        gpus: (0..4)
            .map(|_| crate::job::HostGpuFact {
                vendor: Some("nvidia".into()),
                name: Some("NVIDIA A100-80GB".into()),
                driver_version: None,
                memory_total_mib: Some(81_920),
                mig_mode: None,
                mig_profile: None,
            })
            .collect(),
    };

    // Fleet peak (240 GiB) vs 4x80 GiB fleet total (320 GiB) = 75%.
    let mut fleet_snap = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "peak_gpu_memory_mib": 61_440,
            "peak_fleet_gpu_memory_mib": 245_760
        }))),
        None,
        None,
    );
    fleet_snap.host_facts = Some(four_gpu_host.clone());
    let fleet_text = stats_text(&fleet_snap, &StyleContext::plain());
    assert_eq!(
        kv_value(&fleet_text, "GPU memory").as_deref(),
        Some("240.0 of 320.0 GiB (75%)"),
        "{fleet_text}"
    );

    // Legacy summary without `peak_fleet_gpu_memory_mib` compares single-device
    // peak against single-GPU capacity and labels it `per GPU`.
    let mut legacy_snap = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "peak_gpu_memory_mib": 40_960
        }))),
        None,
        None,
    );
    legacy_snap.host_facts = Some(four_gpu_host);
    let legacy_text = stats_text(&legacy_snap, &StyleContext::plain());
    assert_eq!(
        kv_value(&legacy_text, "GPU memory").as_deref(),
        Some("40.0 of 80.0 GiB (50%, per GPU)"),
        "{legacy_text}"
    );
}

#[test]
fn telemetry_summary_csv_and_text_omit_no_gaps_when_uncovered_seconds_is_nonzero() {
    let gapped_complete = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "observed_seconds": 300.0,
            "uncovered_seconds": 10.0,
            "coverage_ratio": 0.9677,
            "allocation_evidence": "complete"
        }))),
        None,
        None,
    );
    let text = stats_text(&gapped_complete, &StyleContext::plain());
    assert!(text.contains("; complete)"), "{text}");
    assert!(!text.contains("complete (no gaps)"), "{text}");

    let mut csv_buf = Vec::new();
    write_stats_snapshot_csv(&mut csv_buf, &gapped_complete).expect("csv");
    let csv = String::from_utf8(csv_buf).expect("utf8");
    assert!(csv.contains(",\"complete\"\n"), "{csv}");
    assert!(!csv.contains("complete (no gaps)"), "{csv}");
}

#[test]
fn sampler_telemetry_only_labels_after_work_ended_when_sample_reaches_work_end() {
    let sampler = SamplerSnapshot {
        interval_seconds: 5,
        collectors: Vec::new(),
        gpu: Some(crate::job::GpuSnapshot {
            sampled_at: "2026-12-10T10:05:00Z".into(),
            nodes: Vec::new(),
            gpus: Vec::new(),
            processes: Vec::new(),
        }),
        cpu: Some(crate::job::CpuSnapshot {
            sampled_at: "2026-12-10T10:05:00Z".into(),
            nodes: Vec::new(),
            summary: crate::job::CpuSummary {
                node_count: 1,
                mean_util_pct: Some(50.0),
                max_util_pct: Some(50.0),
                total_core_count: Some(8),
            },
        }),
        slurm: None,
    };

    // Sample predates teardown/work end (unobserved tail > 0): plain "Last sample".
    let mut early_summary = run_summary_with(serde_json::json!({
        "unobserved_tail_seconds": 300
    }));
    early_summary.unobserved_tail_known = true;
    let early_snap = stats_snapshot_of(Some(early_summary), None, Some(sampler.clone()));
    let early_text = stats_text(&early_snap, &StyleContext::plain());
    assert!(
        early_text.contains("Last sample 2026-12-10T10:05:00Z"),
        "{early_text}"
    );
    assert!(
        early_text.contains("Last CPU sample 2026-12-10T10:05:00Z"),
        "{early_text}"
    );
    assert!(
        !early_text.contains("(after the work ended)"),
        "{early_text}"
    );

    // Sample at/after work end (unobserved_tail_known && tail == 0): "(after the work ended)".
    let mut after_summary = run_summary_with(serde_json::json!({}));
    after_summary.unobserved_tail_known = true;
    after_summary.unobserved_tail_seconds = None;
    let after_snap = stats_snapshot_of(Some(after_summary), None, Some(sampler));
    let after_text = stats_text(&after_snap, &StyleContext::plain());
    assert!(
        after_text.contains("Last sample (after the work ended) 2026-12-10T10:05:00Z"),
        "{after_text}"
    );
    assert!(
        after_text.contains("Last CPU sample (after the work ended) 2026-12-10T10:05:00Z"),
        "{after_text}"
    );
}
