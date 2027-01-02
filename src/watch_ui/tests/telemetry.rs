//! Telemetry aggregation, warnings, and gauge rendering tests.

use super::fixtures::*;

// ---------------------------------------------------------------------------
// Telemetry
// ---------------------------------------------------------------------------

#[test]
fn watch_telemetry_collects_cpu_rss_and_warnings() {
    let cpu = CpuSnapshot {
        sampled_at: "2026-04-05T10:00:10Z".into(),
        nodes: vec![CpuNodeSample {
            node: Some("nodeA".into()),
            cpu_util_pct: Some(42.7),
            core_count: Some(64),
            loadavg_1m: Some(12.5),
        }],
        summary: CpuSummary {
            node_count: 1,
            mean_util_pct: Some(42.7),
            max_util_pct: Some(42.7),
            total_core_count: Some(64),
        },
    };
    let mut snapshot = stats_snapshot_with_cpu(Some(cpu), true);
    snapshot.steps = vec![step_with_max_rss("2048K"), step_with_max_rss("1.5G")];
    snapshot.watchdog = Some(WatchdogSnapshot {
        enabled: true,
        action: WatchdogAction::Warn,
        status: WatchdogStatus::Warning,
        message: "low GPU compute with resident VRAM".into(),
        grace_period_seconds: 1,
        observations: vec![WatchdogObservation {
            resource: WatchdogResource::Gpu,
            status: WatchdogStatus::Warning,
            classification: WatchdogClassification::ResidentIdle,
            window_seconds: 120,
            observed_seconds: 120,
            sample_count: 2,
            mean_compute_pct: Some(0.0),
            max_compute_pct: Some(0.0),
            memory_resident_pct: Some(75.0),
            memory_signal: Some("gpu_memory_used_total".into()),
            message: "low GPU compute with resident VRAM".into(),
        }],
        telemetry_coverage: Vec::new(),
        confidence_notes: Vec::new(),
    });

    let telemetry = watch_telemetry_from_stats(&snapshot, 0, false).expect("telemetry");
    assert_eq!(telemetry.cpu_util_pct, Some(42.7));
    assert_eq!(telemetry.max_rss_bytes, Some(1_610_612_736));
    assert_eq!(
        telemetry.warnings,
        vec!["watchdog: low GPU compute with resident VRAM"]
    );

    assert_eq!(
        watch_telemetry_from_stats(&stats_snapshot_with_cpu(None, false), 0, false),
        None
    );
}

#[test]
fn watch_telemetry_leads_with_plain_coverage_warnings() {
    let mut snapshot = stats_snapshot_with_cpu(None, true);
    snapshot.sampler.as_mut().expect("sampler").collectors = vec![CollectorStatus {
        name: "gpu".into(),
        enabled: true,
        available: true,
        note: Some("fanout failed".into()),
        last_sampled_at: Some("2026-04-05T10:00:10Z".into()),
        coverage: Some(CollectorCoverage {
            scope: CollectorCoverageScope::BatchNode,
            expected_nodes: 4,
            observed_nodes: 1,
            degraded: true,
            currently_degraded: None,
            degraded_ticks: Some(1),
            reason: Some("fanout failed".into()),
        }),
    }];
    let telemetry = watch_telemetry_from_stats(&snapshot, 0, false).expect("telemetry");
    assert!(
        telemetry.warnings[0].starts_with("TELEMETRY DEGRADED: GPU covers batch node only (1/4)"),
        "{:?}",
        telemetry.warnings
    );
}

#[test]
fn slurm_memory_and_byte_formatting() {
    use crate::memory::parse_memory_bytes;

    assert_eq!(parse_memory_bytes("1452K"), Some(1452 * 1024));
    assert_eq!(parse_memory_bytes("2.5G"), Some(2_684_354_560));
    assert_eq!(parse_memory_bytes("512"), Some(512));
    assert_eq!(parse_memory_bytes("4KiB"), Some(4 * 1024));
    assert_eq!(parse_memory_bytes("2GiB"), Some(2 * 1024 * 1024 * 1024));
    assert_eq!(parse_memory_bytes("1P"), Some(1024_u64.pow(5)));
    assert_eq!(parse_memory_bytes(""), None);
    assert_eq!(parse_memory_bytes("n/a"), None);
    assert_eq!(format_bytes_compact(41 * 1024 * 1024 * 1024), "41G");
    assert_eq!(format_bytes_compact(1_610_612_736), "1.5G");
    assert_eq!(format_bytes_compact(512), "512B");

    // End-to-end check: `watch_telemetry_from_stats` uses shared `parse_memory_bytes`,
    // handling `KiB`, `GiB`, and `P` suffixes cleanly.
    let mut snapshot = stats_snapshot_with_cpu(None, false);
    snapshot.steps = vec![
        step_with_max_rss("4096KiB"),
        step_with_max_rss("2GiB"),
        step_with_max_rss("1P"),
    ];
    let telemetry = watch_telemetry_from_stats(&snapshot, 0, false).expect("telemetry");
    assert_eq!(telemetry.max_rss_bytes, Some(1024_u64.pow(5)));
}

#[test]
fn aggregate_gpu_nodes_sums_the_fleet() {
    let aggregate = aggregate_gpu_nodes(&gpu_nodes());
    assert_eq!(aggregate.gpu_count, 6);
    // Device-weighted mean: (80*2 + 50*4) / 6 = 60.
    assert_eq!(aggregate.avg_utilization_gpu, Some(60.0));
    assert_eq!(aggregate.memory_used_mib, Some(4000));
    assert_eq!(aggregate.memory_total_mib, Some(120000));
    assert_eq!(aggregate.power_draw_w, Some(400.0));
}

#[test]
fn header_and_details_show_gpu_cpu_and_rss_gauges() {
    let mut model = sample_watch_model();
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        cpu_util_pct: Some(42.7),
        max_rss_bytes: Some(41 * 1024 * 1024 * 1024),
        sample_age_seconds: Some(5),
        warnings: vec!["watchdog: idle GPUs".into()],
        ..WatchTelemetry::default()
    });
    model.walltime_progress = Some(WalltimeProgress {
        original: "00:10:00".into(),
        elapsed_seconds: 300,
        total_seconds: 600,
        remaining_seconds: 300,
    });
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert_eq!(
        lines[1],
        "WALL ▄▄▄▄░░░░ 50% · 5m left | GPU 6/6 ▄▄▄▄▄░░░ 60% · 4/117 GiB | 400/1500W | CPU 43% | RSS 41G"
    );
    assert!(
        lines[2].contains("watchdog: idle GPUs") && lines[2].contains("v quality"),
        "warnings must live in dedicated attention row: {}",
        lines[2]
    );
    // Selected service `api` is on `node001` (not matching `node01`/`node02`),
    // so the panel falls back to an allocation-wide section titled "Allocation GPUs"
    // separated from the selected service details by a blank line.
    let gpu_title = anchor_line(&lines, "Allocation GPUs");
    assert!(
        panel_cells(&lines[gpu_title - 1])[0].trim().is_empty(),
        "expected blank separator before Allocation GPUs: {lines:#?}"
    );
    assert_eq!(
        panel_cells(&lines[gpu_title + 1])[0],
        "node01   2× ▄▄▄▄▄▄▄▄░░ 80%  · 1/39 GiB · 100 W",
        "{lines:#?}"
    );
    assert_eq!(
        panel_cells(&lines[gpu_title + 2])[0],
        "node02   4× ▄▄▄▄▄░░░░░ 50%  · 3/78 GiB · 300 W"
    );
    // Before the first history sample, the telemetry panel plots the
    // current reading instead of an empty, all-gap chart.
    let gpu_row = anchor_line(&lines, "GPU %  ");
    assert!(
        panel_cells(&lines[gpu_row])[0].starts_with("GPU %  ▄▄▄▄▄▄░░░░ 60% · 60% · 60%"),
        "{}",
        lines[gpu_row]
    );
}
