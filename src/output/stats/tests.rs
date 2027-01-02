use std::collections::BTreeMap;
use std::fs;

use super::super::common::OUTPUT_SCHEMA_VERSION;
use super::csv::{write_phase_telemetry_csv, write_telemetry_summary_csv};
use super::telemetry::{write_phase_telemetry_report, write_telemetry_rollup_summary};
use super::text::{
    format_step_cpu_time, format_step_memory, parse_slurm_elapsed_seconds,
    stats_note_duplicates_reason, write_accounting_summary, write_host_facts_summary,
};
use super::*;
use crate::insight::run_telemetry::{
    RequestedVsUsedOptions, derive_requested_vs_used, work_end_unix,
};
use crate::job::{
    StatsOptions, build_stats_snapshot_from_record_bounded,
    load_submission_record_from_archive_root, scan_slurm_jsonl_peak_rss_bounded,
};
use crate::tracked_paths::MetricsFile;

fn load_archived_snapshot(job_id: &str) -> StatsSnapshot {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
    let record =
        load_submission_record_from_archive_root(&root, Some(job_id)).expect("load fixture record");
    let options = StatsOptions {
        summary: true,
        by_phase: true,
        ..StatsOptions::default()
    };
    let canon_root = fs::canonicalize(&root).expect("canonical fixture root");
    build_stats_snapshot_from_record_bounded(record, &options, true, Some(&canon_root))
        .expect("build archived stats snapshot")
}

#[test]
fn stats_text_prints_requested_vs_used_with_early_finish_note_for_job_205() {
    let snapshot = load_archived_snapshot("205");
    let mut out = Vec::new();
    write_stats_snapshot_with_context(
        &mut out,
        &StyleContext::for_test(false, true),
        &snapshot,
        &StatsTextContext::default(),
    )
    .expect("write stats");
    let text = String::from_utf8(out).expect("utf8");
    assert!(text.contains("\nRequested vs used:\n"), "{text}");
    assert!(
        text.contains("2m 07s of 30m (7%) — Ended 27m 53s before the 30m limit"),
        "{text}"
    );
    assert!(
        text.contains("21.5 of 48.0 GiB peak (45%; sum of 2 concurrent step peaks)"),
        "{text}"
    );
    assert!(text.contains("20.5 of 24.0 GiB (86%)"), "{text}");

    // ASCII terminal style uses `--` instead of Unicode em-dash.
    let mut ascii_out = Vec::new();
    write_stats_snapshot_with_context(
        &mut ascii_out,
        &StyleContext::plain(),
        &snapshot,
        &StatsTextContext::default(),
    )
    .expect("write ascii stats");
    let ascii_text = String::from_utf8(ascii_out).expect("utf8");
    assert!(
        ascii_text.contains("2m 07s of 30m (7%) -- Ended 27m 53s before the 30m limit"),
        "{ascii_text}"
    );
}

#[test]
fn stats_requested_vs_used_handles_timeout_running_windowed_and_preserves_json_csv() {
    let mut snapshot = load_archived_snapshot("205");
    snapshot.scheduler.state = "TIMEOUT".to_string();
    snapshot.scheduler.terminal = true;
    snapshot.scheduler.failed = true;
    if let Some(summary) = snapshot.summary.as_mut() {
        summary.wall_seconds = Some(1_800);
    }
    if let Some(phases) = snapshot.phases.as_mut() {
        phases.conservation.wall_seconds_total = Some(1_800);
    }
    let mut timeout_out = Vec::new();
    write_stats_snapshot_with_context(
        &mut timeout_out,
        &StyleContext::plain(),
        &snapshot,
        &StatsTextContext::default(),
    )
    .expect("timeout stats");
    let timeout_text = String::from_utf8(timeout_out).expect("utf8");
    assert!(
        timeout_text.contains("30m of 30m (100%) -- Hit the time limit"),
        "{timeout_text}"
    );

    // Running job omits "Ended ... before the ... limit".
    snapshot.scheduler.state = "RUNNING".to_string();
    snapshot.scheduler.terminal = false;
    snapshot.scheduler.failed = false;
    if let Some(summary) = snapshot.summary.as_mut() {
        summary.wall_seconds = Some(127);
    }
    if let Some(phases) = snapshot.phases.as_mut() {
        phases.conservation.wall_seconds_total = Some(127);
    }
    let mut running_out = Vec::new();
    write_stats_snapshot_with_context(
        &mut running_out,
        &StyleContext::plain(),
        &snapshot,
        &StatsTextContext::default(),
    )
    .expect("running stats");
    let running_text = String::from_utf8(running_out).expect("utf8");
    assert!(
        running_text.contains("2m 07s of 30m (7%)"),
        "{running_text}"
    );
    assert!(!running_text.contains("Ended "), "{running_text}");

    // Windowed mode omits Requested vs used completely.
    let mut win_out = Vec::new();
    write_stats_snapshot_with_context(
        &mut win_out,
        &StyleContext::plain(),
        &snapshot,
        &StatsTextContext {
            windowed: true,
            ..StatsTextContext::default()
        },
    )
    .expect("windowed stats");
    let win_text = String::from_utf8(win_out).expect("utf8");
    assert!(!win_text.contains("Requested vs used:"), "{win_text}");

    // JSON serialization stays unchanged.
    let json = serde_json::to_value(&snapshot).expect("json");
    assert_eq!(json["job_id"], "205");
    assert!(json.get("requested_vs_used").is_none());
}

#[test]
fn stats_helper_parsers_formatters_and_duplicate_note_detection() {
    // format_step_memory
    assert_eq!(format_step_memory(""), PLACEHOLDER);
    assert_eq!(format_step_memory("   "), PLACEHOLDER);
    assert_eq!(format_step_memory("1024K"), "1.0 MiB");
    assert_eq!(format_step_memory("unknown-unit"), "unknown-unit");

    // parse_slurm_elapsed_seconds
    assert_eq!(parse_slurm_elapsed_seconds(""), None);
    assert_eq!(parse_slurm_elapsed_seconds("02:30"), Some(150));
    assert_eq!(parse_slurm_elapsed_seconds("01:02:03"), Some(3_723));
    assert_eq!(
        parse_slurm_elapsed_seconds("2-01:00:05.6"),
        Some(2 * 86_400 + 3_606)
    );
    assert_eq!(parse_slurm_elapsed_seconds("1:2:3:4"), None);
    assert_eq!(parse_slurm_elapsed_seconds("-5:00"), None);
    assert_eq!(parse_slurm_elapsed_seconds("00:NaN"), None);

    // format_step_cpu_time
    assert_eq!(format_step_cpu_time(""), PLACEHOLDER);
    assert_eq!(format_step_cpu_time("01:02:03"), "1h 02m");
    assert_eq!(format_step_cpu_time("weird"), "weird");

    // format_one_decimal_metric & format_seconds_human
    assert_eq!(format_one_decimal_metric("55.64"), "55.6");
    assert_eq!(format_one_decimal_metric("N/A"), "N/A");
    assert_eq!(format_one_decimal_metric("NaN"), "NaN");
    assert_eq!(format_seconds_human(f64::NAN), PLACEHOLDER);
    assert_eq!(format_seconds_human(61.4), "1m 01s");

    // stats_note_duplicates_reason
    assert!(!stats_note_duplicates_reason("anything", None));
    assert!(!stats_note_duplicates_reason("", Some("reason")));
    assert!(!stats_note_duplicates_reason("note", Some("   ")));
    assert!(stats_note_duplicates_reason("exact", Some("EXACT")));
    assert!(stats_note_duplicates_reason(
        "prefix exact suffix",
        Some("exact")
    ));
    assert!(stats_note_duplicates_reason(
        "exact",
        Some("prefix exact suffix")
    ));
    assert!(stats_note_duplicates_reason(
        "sstat binary not found on PATH",
        Some("sstat is unavailable on this host")
    ));
    assert!(stats_note_duplicates_reason(
        "sstat failed: no such file",
        Some("sstat not available")
    ));
    assert!(!stats_note_duplicates_reason(
        "gpu collector degraded",
        Some("sstat not available")
    ));
}

#[test]
fn stats_requested_memory_walltime_gpu_memory_and_metrics_off_fallbacks() {
    use crate::job::{
        AccountingRow, AccountingSnapshot, CollectorCoverage, CollectorCoverageScope,
        CollectorStatus, GpuDeviceSample, GpuNodeSummary, GpuSnapshot, HostFacts, HostGpuFact,
        RequestedWalltime, SamplerSnapshot, StepStats,
    };

    let mut snap = load_archived_snapshot("205");

    let derive = |snap: &StatsSnapshot, gpu_covers_allocation: bool| {
        derive_requested_vs_used(
            snap,
            &RequestedVsUsedOptions {
                gpu_covers_allocation,
                scan_slurm_jsonl: true,
                ..RequestedVsUsedOptions::default()
            },
        )
    };

    // metrics_explicitly_off
    if let Some(rec) = snap.record.as_mut() {
        rec.config_snapshot_yaml = Some("slurm:\n  metrics: false\nservices: {}\n".into());
    }
    assert!(metrics_explicitly_off(&snap));
    if let Some(rec) = snap.record.as_mut() {
        rec.config_snapshot_yaml =
            Some("slurm:\n  metrics:\n    enabled: false\nservices: {}\n".into());
    }
    assert!(metrics_explicitly_off(&snap));
    if let Some(rec) = snap.record.as_mut() {
        rec.config_snapshot_yaml = Some("slurm:\n  metrics: true\nservices: {}\n".into());
    }
    assert!(!metrics_explicitly_off(&snap));

    // requested_walltime_seconds: seconds > 0, seconds == 0 + original, config_snapshot fallback
    if let Some(rec) = snap.record.as_mut() {
        rec.requested_walltime = Some(RequestedWalltime {
            original: "00:10:00".into(),
            seconds: 600,
        });
    }
    assert_eq!(derive(&snap, true).requested_walltime_seconds, Some(600));
    if let Some(rec) = snap.record.as_mut() {
        rec.requested_walltime = Some(RequestedWalltime {
            original: "00:15:00".into(),
            seconds: 0,
        });
    }
    assert_eq!(derive(&snap, true).requested_walltime_seconds, Some(900));
    if let Some(rec) = snap.record.as_mut() {
        rec.requested_walltime = None;
        rec.config_snapshot_yaml = Some("slurm:\n  time: '00:20:00'\nservices: {}\n".into());
    }
    assert_eq!(derive(&snap, true).requested_walltime_seconds, Some(1_200));

    // requested_memory_mib: slurm.mem * nodes, mem_per_gpu via gpus / gpus_per_node / host_facts,
    // accounting req_tres_map & alloc_tres_map, steps alloc_tres_map
    if let Some(rec) = snap.record.as_mut() {
        rec.config_snapshot_yaml = Some("slurm:\n  nodes: 2\n  mem: 4G\nservices: {}\n".into());
    }
    assert_eq!(derive(&snap, true).requested_memory_mib, Some(8 * 1024));

    if let Some(rec) = snap.record.as_mut() {
        rec.config_snapshot_yaml =
            Some("slurm:\n  gpus: 3\n  mem_per_gpu: 2G\nservices: {}\n".into());
    }
    assert_eq!(derive(&snap, true).requested_memory_mib, Some(6 * 1024));

    if let Some(rec) = snap.record.as_mut() {
        rec.config_snapshot_yaml = Some(
            "slurm:\n  nodes: 2\n  gpus_per_node: 2\n  mem_per_gpu: 1G\nservices: {}\n".into(),
        );
    }
    assert_eq!(derive(&snap, true).requested_memory_mib, Some(4 * 1024));

    // mem_per_gpu falling back to host_facts.gpus
    snap.host_facts = Some(HostFacts {
        schema_version: 1,
        captured_at_unix: None,
        nodelist: Some("n[01-02]".into()),
        node_count: Some(2),
        primary_node: Some("n01".into()),
        kernel: None,
        arch: None,
        slurm_version: None,
        runtime_backend: None,
        runtime_version: None,
        gpus: vec![HostGpuFact {
            vendor: Some("nvidia".into()),
            name: Some("A100".into()),
            driver_version: Some("550.0".into()),
            memory_total_mib: Some(40_960),
            mig_mode: Some("enabled".into()),
            mig_profile: None,
        }],
    });
    if let Some(rec) = snap.record.as_mut() {
        rec.config_snapshot_yaml = Some("slurm:\n  mem_per_gpu: 4G\nservices: {}\n".into());
    }
    assert_eq!(derive(&snap, true).requested_memory_mib, Some(8 * 1024));

    // Accounting req_tres_map then alloc_tres_map then steps fallback
    snap.record = None;
    let empty_row = AccountingRow {
        job_id_raw: "205".into(),
        job_name: "demo".into(),
        state: "COMPLETED".into(),
        exit_code: "0:0".into(),
        elapsed_raw_seconds: Some(10),
        alloc_cpus: Some(4),
        cpu_time_raw_seconds: Some(40),
        total_cpu_seconds: Some(20),
        alloc_tres: String::new(),
        req_tres: String::new(),
        alloc_tres_map: BTreeMap::from([("mem".into(), "3G".into())]),
        req_tres_map: BTreeMap::from([("memory".into(), "5G".into())]),
        max_rss_bytes: None,
        tres_usage_in_tot: String::new(),
        tres_usage_in_tot_map: BTreeMap::new(),
        nnodes: Some(1),
        account: None,
        qos: None,
        partition: None,
        start: None,
        end: None,
    };
    snap.accounting = Some(AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".into(),
        summary: None,
        rows: vec![empty_row.clone()],
    });
    assert_eq!(derive(&snap, true).requested_memory_mib, Some(5 * 1024));

    let mut alloc_only_row = empty_row;
    alloc_only_row.req_tres_map.clear();
    snap.accounting.as_mut().expect("acc").rows = vec![alloc_only_row];
    assert_eq!(derive(&snap, true).requested_memory_mib, Some(3 * 1024));

    snap.accounting = None;
    snap.steps = vec![StepStats {
        step_id: "205.0".into(),
        ntasks: "2".into(),
        ave_cpu: "00:00:10".into(),
        ave_rss: "512M".into(),
        max_rss: "1024M".into(),
        alloc_tres: "mem=2G".into(),
        tres_usage_in_ave: String::new(),
        gpu_count: None,
        gpu_util: None,
        gpu_mem: None,
        alloc_tres_map: BTreeMap::from([("mem".into(), "2G".into())]),
        usage_tres_in_ave_map: BTreeMap::new(),
    }];
    assert_eq!(derive(&snap, true).requested_memory_mib, Some(2 * 1024));

    // GPU memory capacity via fleet host_facts & single-GPU fallback
    assert_eq!(derive(&snap, true).gpu_memory_capacity_mib, Some(81_920));
    if let Some(summary) = snap.summary.as_mut() {
        summary.peak_fleet_gpu_memory_mib = None;
    }
    let single_from_host = derive(&snap, true);
    assert_eq!(single_from_host.gpu_memory_capacity_mib, Some(40_960));
    assert!(single_from_host.gpu_memory_per_gpu_fallback);
    if let Some(summary) = snap.summary.as_mut() {
        summary.peak_fleet_gpu_memory_mib = Some(10_000);
    }

    // Partial coverage on multi-node skips host_facts and falls back to sampler gpu.nodes -> gpu.gpus (skipping MIG)
    snap.sampler = Some(SamplerSnapshot {
        interval_seconds: 5,
        collectors: vec![CollectorStatus {
            name: "gpu".into(),
            enabled: true,
            available: true,
            note: None,
            last_sampled_at: None,
            coverage: Some(CollectorCoverage {
                scope: CollectorCoverageScope::BatchNode,
                observed_nodes: 1,
                expected_nodes: 2,
                degraded: true,
                currently_degraded: Some(true),
                degraded_ticks: Some(1),
                reason: None,
            }),
        }],
        gpu: Some(GpuSnapshot {
            sampled_at: "2026-01-01T00:00:00Z".into(),
            nodes: vec![GpuNodeSummary {
                node: Some("n01".into()),
                gpu_count: 2,
                avg_utilization_gpu: Some(50.0),
                memory_used_mib: Some(10_000),
                memory_total_mib: Some(48_000),
                power_draw_w: None,
                power_limit_w: None,
            }],
            gpus: vec![
                GpuDeviceSample {
                    index: Some("0".into()),
                    node: Some("n01".into()),
                    rank: None,
                    local_rank: None,
                    service: None,
                    collector: None,
                    vendor: None,
                    device_kind: None,
                    parent_uuid: None,
                    mig_gi_id: None,
                    mig_ci_id: None,
                    mig_profile: None,
                    uuid: Some("GPU-0".into()),
                    name: Some("H100".into()),
                    utilization_gpu: Some("50".into()),
                    utilization_memory: Some("40".into()),
                    memory_used_mib: Some("5000".into()),
                    memory_total_mib: Some("24000".into()),
                    temperature_c: None,
                    power_draw_w: None,
                    power_limit_w: None,
                },
                GpuDeviceSample {
                    index: Some("0.0".into()),
                    node: Some("n01".into()),
                    rank: None,
                    local_rank: None,
                    service: None,
                    collector: None,
                    vendor: None,
                    device_kind: Some("mig".into()),
                    parent_uuid: None,
                    mig_gi_id: None,
                    mig_ci_id: None,
                    mig_profile: Some("1g.10gb".into()),
                    uuid: Some("MIG-0".into()),
                    name: Some("MIG".into()),
                    utilization_gpu: None,
                    utilization_memory: None,
                    memory_used_mib: None,
                    memory_total_mib: Some("99999".into()),
                    temperature_c: None,
                    power_draw_w: None,
                    power_limit_w: None,
                },
            ],
            processes: Vec::new(),
        }),
        cpu: None,
        slurm: None,
    });
    // gpu_covers_allocation = false & node_count = 2 -> falls through to gpu.nodes (48_000)
    assert_eq!(derive(&snap, false).gpu_memory_capacity_mib, Some(48_000));
    // Clear host_facts & peak_fleet -> single_gpu uses non-MIG gpu.gpus (24_000, ignores 99999 MIG)
    snap.host_facts = None;
    if let Some(summary) = snap.summary.as_mut() {
        summary.peak_fleet_gpu_memory_mib = None;
    }
    assert_eq!(derive(&snap, true).gpu_memory_capacity_mib, Some(24_000));
    // Restore peak_fleet & clear gpu.nodes -> total_gpu uses non-MIG gpu.gpus (24_000)
    if let Some(summary) = snap.summary.as_mut() {
        summary.peak_fleet_gpu_memory_mib = Some(10_000);
    }
    snap.sampler
        .as_mut()
        .unwrap()
        .gpu
        .as_mut()
        .unwrap()
        .nodes
        .clear();
    assert_eq!(derive(&snap, true).gpu_memory_capacity_mib, Some(24_000));
    // Clear gpu.gpus & peak_fleet and restore gpu.nodes -> single_gpu divides node total / gpu_count
    if let Some(summary) = snap.summary.as_mut() {
        summary.peak_fleet_gpu_memory_mib = None;
    }
    snap.sampler
        .as_mut()
        .unwrap()
        .gpu
        .as_mut()
        .unwrap()
        .gpus
        .clear();
    snap.sampler
        .as_mut()
        .unwrap()
        .gpu
        .as_mut()
        .unwrap()
        .nodes
        .push(GpuNodeSummary {
            node: Some("n01".into()),
            gpu_count: 2,
            avg_utilization_gpu: None,
            memory_used_mib: None,
            memory_total_mib: Some(64_000),
            power_draw_w: None,
            power_limit_w: None,
        });
    assert_eq!(derive(&snap, true).gpu_memory_capacity_mib, Some(32_000));
}

#[test]
fn stats_scan_slurm_jsonl_peak_rss_and_work_end_unix_cover_fallbacks_and_symlinks() {
    use crate::job::{
        AccountingSnapshot, AccountingSummary, ServiceRuntimeStateEntry, ServiceRuntimeStateFile,
        StepStats,
    };
    use std::os::unix::fs::symlink;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let slurm_file = tmpdir.path().join("slurm.jsonl");
    fs::write(
        &slurm_file,
        "\nnot-json\n{\"sampled_at\":\"t1\",\"step_id\":\"1.0\",\"max_rss\":\"200M\",\"ave_rss\":\"100M\",\"ntasks\":\"1\"}\n{\"sampled_at\":\"t1\",\"step_id\":\"1.1\",\"ave_rss\":\"150M\",\"ntasks\":\"2\"}\n{\"max_rss\":\"100M\"}\n{\"sampled_at\":\"t2\",\"step_id\":\"1.0\",\"max_rss\":\"0\"}\n",
    )
    .expect("write slurm jsonl");
    // t1 has 200M + (150M * 2) = 500M across 2 steps
    let peak = scan_slurm_jsonl_peak_rss_bounded(&slurm_file, None, None).expect("peak");
    assert_eq!(peak.step_count, 2);
    assert!(peak.bytes >= 500 * 1_000_000, "peak_bytes={}", peak.bytes);

    // Symlink and directory are refused
    let link = tmpdir.path().join("link.jsonl");
    symlink(&slurm_file, &link).expect("symlink");
    assert!(scan_slurm_jsonl_peak_rss_bounded(&link, None, None).is_none());
    assert!(scan_slurm_jsonl_peak_rss_bounded(tmpdir.path(), None, None).is_none());

    // Requested-vs-used peak RSS: accounting > slurm, slurm > accounting, fallback to steps
    let metrics_dir = tmpdir.path().join("job/metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::copy(&slurm_file, MetricsFile::Slurm.path_in(&metrics_dir)).expect("copy");
    let mut snap = load_archived_snapshot("205");
    snap.metrics_dir = Some(metrics_dir.clone());
    snap.accounting = Some(AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".into(),
        summary: Some(AccountingSummary {
            allocated_cpu_hours: Some(1.0),
            total_cpu_hours: Some(0.5),
            allocated_gpu_hours: None,
            allocated_memory_byte_seconds: Some(3_600.0 * crate::memory::GIB as f64),
            max_rss_bytes: Some(2 * crate::memory::GIB),
            memory_basis: "alloc".into(),
        }),
        rows: Vec::new(),
    });
    let rvu = |s: &StatsSnapshot, boundary: Option<&Path>| {
        derive_requested_vs_used(
            s,
            &RequestedVsUsedOptions {
                gpu_covers_allocation: true,
                archive_boundary: boundary,
                scan_slurm_jsonl: true,
                ..RequestedVsUsedOptions::default()
            },
        )
    };
    let high_acc = rvu(&snap, None);
    assert_eq!(
        (high_acc.peak_rss_mib, high_acc.peak_rss_step_count),
        (Some(2048), Some(1))
    );
    // Lower accounting than slurm -> picks slurm (2 steps)
    snap.accounting
        .as_mut()
        .unwrap()
        .summary
        .as_mut()
        .unwrap()
        .max_rss_bytes = Some(1024);
    assert_eq!(rvu(&snap, None).peak_rss_step_count, Some(2));
    // Archive boundary outside metrics_dir rejects the slurm.jsonl scan during text rendering.
    let other_root = tempfile::tempdir().expect("other archive root");
    let mut bounded_out = Vec::new();
    snap.accounting = None;
    snap.steps.clear();
    write_stats_snapshot_with_context(
        &mut bounded_out,
        &StyleContext::plain(),
        &snap,
        &StatsTextContext {
            archive_boundary: Some(other_root.path()),
            ..StatsTextContext::default()
        },
    )
    .expect("bounded stats render");
    let bounded_text = String::from_utf8(bounded_out).expect("utf8");
    assert!(
        !bounded_text.contains("concurrent step peaks"),
        "archive boundary must reject external slurm.jsonl: {bounded_text}"
    );
    // Neither slurm nor accounting -> falls back to snapshot.steps
    snap.metrics_dir = None;
    snap.steps = vec![StepStats {
        step_id: "0".into(),
        ntasks: "2".into(),
        ave_cpu: "00:00:01".into(),
        ave_rss: "256M".into(),
        max_rss: "100M".into(),
        alloc_tres: String::new(),
        tres_usage_in_ave: String::new(),
        gpu_count: None,
        gpu_util: None,
        gpu_mem: None,
        alloc_tres_map: BTreeMap::new(),
        usage_tres_in_ave_map: BTreeMap::new(),
    }];
    assert_eq!(rvu(&snap, None).peak_rss_step_count, Some(1));

    // work_end_unix: teardown start_unix -> active_run end_unix -> state.json non-stopped -> job_finished_at -> stopped-only
    snap.phases = Some(crate::job::PhaseTelemetryReport {
        source: crate::job::PhaseSourceKind::Declared,
        sampler_interval_seconds: 5,
        phases: vec![crate::job::PhaseTelemetryRow {
            name: "teardown".into(),
            track: "main".into(),
            kind: "builtin".into(),
            iteration_count: 1,
            expected_count: None,
            start_unix: Some(2000),
            end_unix: Some(2010),
            not_before_unix: None,
            boundary_uncertainty_seconds: None,
            boundary_energy_uncertainty_wh: None,
            active: false,
            overrun: false,
            too_short: false,
            expect_seconds: None,
            warn_after_seconds: None,
            min_seconds: None,
            expect_idle: Vec::new(),
            duration_seconds: 10.0,
            observed_seconds: 10.0,
            uncovered_seconds: 0.0,
            coverage_ratio: Some(1.0),
            degraded_coverage: false,
            unobserved: false,
            sub_interval: false,
            cpu_util_pct: None,
            gpu_util_pct: None,
            peak_gpu_memory_mib: None,
            idle_gpu_seconds: None,
            declared_idle_gpu_seconds: None,
            undeclared_idle_gpu_seconds: None,
            gpu_energy_joules: None,
            gpu_energy_wh: None,
            gpu_power_mean_w: None,
        }],
        conservation: crate::job::PhaseConservationSummary {
            wall_seconds_total: Some(10),
            main_track_duration_seconds: 10.0,
            unattributed_duration_seconds: 0.0,
            idle_gpu_seconds_total: None,
            main_track_idle_gpu_seconds: None,
            declared_idle_gpu_seconds_total: None,
            undeclared_idle_gpu_seconds_total: None,
            unattributed_idle_gpu_seconds: None,
            idle_gpu_residual_seconds: None,
            gpu_energy_wh_total: None,
            main_track_gpu_energy_wh: None,
            unattributed_gpu_energy_wh: None,
            withheld_sub_interval_gpu_energy_wh: None,
            partial_coverage_residual_gpu_energy_wh: None,
            conserved_within_tolerance: true,
        },
    });
    assert_eq!(work_end_unix(&snap, None, None), Some(2000));
    snap.phases.as_mut().unwrap().phases[0].name = "active_run".into();
    assert_eq!(work_end_unix(&snap, None, None), Some(2010));

    // State file fallbacks
    snap.phases = None;
    snap.metrics_dir = Some(metrics_dir.clone());
    let state_path = metrics_dir
        .parent()
        .unwrap()
        .join(crate::tracked_paths::STATE_FILE_NAME);
    let write_state = |state: &ServiceRuntimeStateFile| {
        fs::write(&state_path, serde_json::to_string(state).unwrap()).unwrap();
    };
    write_state(&ServiceRuntimeStateFile {
        job_finished_at: Some(3000),
        services: vec![ServiceRuntimeStateEntry {
            service_name: "app".into(),
            finished_at: Some(2900),
            stop_reason: None,
            ..ServiceRuntimeStateEntry::default()
        }],
        ..ServiceRuntimeStateFile::default()
    });
    assert_eq!(work_end_unix(&snap, None, None), Some(2900));
    assert_eq!(work_end_unix(&snap, None, Some(other_root.path())), None);

    write_state(&ServiceRuntimeStateFile {
        job_finished_at: Some(3000),
        services: vec![ServiceRuntimeStateEntry {
            service_name: "app".into(),
            finished_at: Some(2900),
            stop_reason: Some(crate::job::StopReason::Cleanup),
            ..ServiceRuntimeStateEntry::default()
        }],
        ..ServiceRuntimeStateFile::default()
    });
    assert_eq!(work_end_unix(&snap, None, None), Some(3000));

    write_state(&ServiceRuntimeStateFile {
        job_finished_at: None,
        services: vec![ServiceRuntimeStateEntry {
            service_name: "app".into(),
            finished_at: Some(2950),
            stop_reason: Some(crate::job::StopReason::Cleanup),
            ..ServiceRuntimeStateEntry::default()
        }],
        ..ServiceRuntimeStateFile::default()
    });
    assert_eq!(work_end_unix(&snap, None, None), Some(2950));
}

#[test]
fn stats_jsonl_csv_host_accounting_phase_and_rollup_cover_all_branches() {
    use crate::job::{
        AccountingRow, AccountingSnapshot, AccountingSummary, CollectorCoverage,
        CollectorCoverageScope, CollectorStatus, CpuNodeSample, CpuSnapshot, CpuSummary,
        GpuDeviceSample, GpuProcessSample, GpuSnapshot, HostFacts, HostGpuFact,
        PhaseConservationSummary, PhaseSourceKind, PhaseTelemetryReport, PhaseTelemetryRow,
        RunTelemetrySummary, SamplerSnapshot, StepStats, UtilizationSummary,
        WatchdogClassification, WatchdogObservation, WatchdogResource, WatchdogSnapshot,
        WatchdogStatus,
    };

    let mut snap = load_archived_snapshot("205");
    snap.accounting = Some(AccountingSnapshot {
        available: false,
        reason: Some("sacct unavailable".into()),
        source: "sacct".into(),
        summary: Some(AccountingSummary {
            allocated_cpu_hours: Some(2.5),
            total_cpu_hours: None,
            allocated_gpu_hours: Some(1.0),
            allocated_memory_byte_seconds: Some(3_600.0 * crate::memory::GIB as f64),
            max_rss_bytes: Some(512 * 1024 * 1024),
            memory_basis: "alloc".into(),
        }),
        rows: vec![AccountingRow {
            job_id_raw: "205".into(),
            job_name: "demo".into(),
            state: "COMPLETED".into(),
            exit_code: "0:0".into(),
            elapsed_raw_seconds: Some(120),
            alloc_cpus: Some(4),
            cpu_time_raw_seconds: Some(480),
            total_cpu_seconds: Some(200),
            alloc_tres: "cpu=4".into(),
            req_tres: "cpu=4".into(),
            alloc_tres_map: BTreeMap::new(),
            req_tres_map: BTreeMap::new(),
            max_rss_bytes: Some(512 * 1024 * 1024),
            tres_usage_in_tot: String::new(),
            tres_usage_in_tot_map: BTreeMap::new(),
            nnodes: Some(1),
            account: None,
            qos: None,
            partition: None,
            start: None,
            end: None,
        }],
    });
    snap.notes = vec!["custom note".into()];
    snap.watchdog = Some(WatchdogSnapshot {
        enabled: true,
        action: crate::spec::WatchdogAction::Warn,
        status: WatchdogStatus::Warning,
        message: "idle gpu".into(),
        grace_period_seconds: 60,
        observations: vec![WatchdogObservation {
            resource: WatchdogResource::Gpu,
            status: WatchdogStatus::Warning,
            classification: WatchdogClassification::Idle,
            window_seconds: 300,
            observed_seconds: 120,
            sample_count: 10,
            mean_compute_pct: Some(0.5),
            max_compute_pct: Some(1.0),
            memory_resident_pct: None,
            memory_signal: None,
            message: "low util".into(),
        }],
        telemetry_coverage: Vec::new(),
        confidence_notes: Vec::new(),
    });
    snap.sampler = Some(SamplerSnapshot {
        interval_seconds: 5,
        collectors: vec![CollectorStatus {
            name: "gpu".into(),
            enabled: true,
            available: true,
            note: None,
            last_sampled_at: Some("2026-01-01T00:00:00Z".into()),
            coverage: Some(CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                observed_nodes: 1,
                expected_nodes: 1,
                degraded: false,
                currently_degraded: Some(false),
                degraded_ticks: Some(0),
                reason: None,
            }),
        }],
        gpu: Some(GpuSnapshot {
            sampled_at: "2026-01-01T00:00:00Z".into(),
            nodes: Vec::new(),
            gpus: vec![GpuDeviceSample {
                index: Some("0".into()),
                node: Some("n01".into()),
                rank: None,
                local_rank: None,
                service: Some("app".into()),
                collector: None,
                vendor: None,
                device_kind: None,
                parent_uuid: None,
                mig_gi_id: None,
                mig_ci_id: None,
                mig_profile: None,
                uuid: Some("GPU-0".into()),
                name: Some("A100".into()),
                utilization_gpu: Some("80".into()),
                utilization_memory: Some("50".into()),
                memory_used_mib: Some("10000".into()),
                memory_total_mib: Some("40000".into()),
                temperature_c: Some("55.2".into()),
                power_draw_w: Some("200.4".into()),
                power_limit_w: Some("400.0".into()),
            }],
            processes: vec![GpuProcessSample {
                node: Some("n01".into()),
                rank: None,
                local_rank: None,
                service: Some("app".into()),
                collector: None,
                pid: Some("1234".into()),
                process_name: Some("python".into()),
                gpu_uuid: Some("GPU-0".into()),
                used_memory_mib: Some("9000".into()),
            }],
        }),
        cpu: Some(CpuSnapshot {
            sampled_at: "2026-01-01T00:00:00Z".into(),
            nodes: vec![CpuNodeSample {
                node: Some("n01".into()),
                cpu_util_pct: Some(45.0),
                core_count: Some(16),
                loadavg_1m: Some(2.5),
            }],
            summary: CpuSummary {
                node_count: 1,
                mean_util_pct: Some(45.0),
                max_util_pct: Some(45.0),
                total_core_count: Some(16),
            },
        }),
        slurm: None,
    });
    snap.steps = vec![StepStats {
        step_id: "205.0".into(),
        ntasks: "1".into(),
        ave_cpu: "00:01:00".into(),
        ave_rss: "512M".into(),
        max_rss: "1G".into(),
        alloc_tres: "cpu=4".into(),
        tres_usage_in_ave: String::new(),
        gpu_count: Some("1".into()),
        gpu_util: Some("80%".into()),
        gpu_mem: Some("10G".into()),
        alloc_tres_map: BTreeMap::from([("cpu".into(), "4".into())]),
        usage_tres_in_ave_map: BTreeMap::new(),
    }];

    // Populated JSONL emits every record_type, stamps schema_version on summary,
    // and preserves existing summary fields such as `accounting`.
    let mut jsonl_out = Vec::new();
    write_stats_snapshot_jsonl(&mut jsonl_out, &snap).expect("jsonl");
    let jsonl = String::from_utf8(jsonl_out).expect("utf8");
    let parsed_lines: Vec<serde_json::Value> = jsonl
        .lines()
        .map(|line| serde_json::from_str(line).expect("valid jsonl object"))
        .collect();
    let summary_line = parsed_lines
        .first()
        .expect("summary record must be emitted first");
    assert_eq!(summary_line["record_type"], "summary");
    assert_eq!(summary_line["schema_version"], OUTPUT_SCHEMA_VERSION);
    assert!(
        summary_line
            .get("accounting")
            .is_some_and(|v| v.is_object()),
        "summary record must preserve existing accounting field: {summary_line}"
    );
    for rtype in [
        "\"record_type\":\"summary\"",
        "\"record_type\":\"accounting_summary\"",
        "\"record_type\":\"accounting_row\"",
        "\"record_type\":\"host_facts\"",
        "\"record_type\":\"telemetry_summary\"",
        "\"record_type\":\"phase\"",
        "\"record_type\":\"phase_conservation\"",
        "\"record_type\":\"note\"",
        "\"record_type\":\"watchdog\"",
        "\"record_type\":\"watchdog_observation\"",
        "\"record_type\":\"collector\"",
        "\"record_type\":\"gpu_device\"",
        "\"record_type\":\"gpu_process\"",
        "\"record_type\":\"cpu_node\"",
        "\"record_type\":\"cpu_summary\"",
        "\"record_type\":\"step\"",
    ] {
        assert!(jsonl.contains(rtype), "missing {rtype} in JSONL:\n{jsonl}");
    }

    // Accounting summary & CSV
    let mut acc_out = Vec::new();
    write_accounting_summary(
        &mut acc_out,
        &StyleContext::plain(),
        snap.accounting.as_ref().unwrap(),
    )
    .expect("accounting summary");
    let acc_text = String::from_utf8(acc_out).expect("utf8");
    assert!(acc_text.contains("sacct unavailable"), "{acc_text}");
    assert!(acc_text.contains("GiB-hours"), "{acc_text}");
    let mut acc_csv = Vec::new();
    write_stats_snapshot_csv_with_window(&mut acc_csv, &snap, false).expect("acc csv");
    assert!(
        String::from_utf8(acc_csv)
            .expect("utf8")
            .contains("accounting_available")
    );

    // Host facts summary: empty, arch-only + node_count-only, full with MIG + bare GPU
    let mut empty_host = Vec::new();
    write_host_facts_summary(
        &mut empty_host,
        &StyleContext::plain(),
        &HostFacts {
            schema_version: 1,
            captured_at_unix: None,
            nodelist: None,
            node_count: None,
            primary_node: None,
            kernel: None,
            arch: None,
            slurm_version: None,
            runtime_backend: None,
            runtime_version: None,
            gpus: Vec::new(),
        },
    )
    .expect("empty host");
    assert!(
        String::from_utf8(empty_host)
            .expect("utf8")
            .contains("no host facts recorded")
    );

    let mut full_host = Vec::new();
    write_host_facts_summary(
        &mut full_host,
        &StyleContext::plain(),
        &HostFacts {
            schema_version: 1,
            captured_at_unix: None,
            nodelist: Some("node[01-02]".into()),
            node_count: Some(2),
            primary_node: Some("node01".into()),
            kernel: Some("6.6.0".into()),
            arch: Some("x86_64".into()),
            slurm_version: Some("23.11".into()),
            runtime_backend: Some("pyxis".into()),
            runtime_version: Some("0.19".into()),
            gpus: vec![
                HostGpuFact {
                    vendor: Some("nvidia".into()),
                    name: Some("H100".into()),
                    driver_version: Some("550.54".into()),
                    memory_total_mib: Some(81_920),
                    mig_mode: Some("enabled".into()),
                    mig_profile: None,
                },
                HostGpuFact {
                    vendor: None,
                    name: None,
                    driver_version: None,
                    memory_total_mib: None,
                    mig_mode: None,
                    mig_profile: None,
                },
            ],
        },
    )
    .expect("full host");
    let full_host_text = String::from_utf8(full_host).expect("utf8");
    assert!(full_host_text.contains("pyxis (0.19)"), "{full_host_text}");
    assert!(
        full_host_text.contains("6.6.0 (x86_64)"),
        "{full_host_text}"
    );
    assert!(
        full_host_text.contains("node[01-02] (2 nodes)"),
        "{full_host_text}"
    );
    assert!(full_host_text.contains("MIG enabled"), "{full_host_text}");

    let mut arch_only = Vec::new();
    write_host_facts_summary(
        &mut arch_only,
        &StyleContext::plain(),
        &HostFacts {
            schema_version: 1,
            captured_at_unix: None,
            nodelist: None,
            node_count: Some(1),
            primary_node: None,
            kernel: None,
            arch: Some("aarch64".into()),
            slurm_version: None,
            runtime_backend: None,
            runtime_version: None,
            gpus: Vec::new(),
        },
    )
    .expect("arch only");
    let arch_text = String::from_utf8(arch_only).expect("utf8");
    assert!(arch_text.contains("aarch64"), "{arch_text}");

    // Phase telemetry report & CSV covering all flags & conservation branches
    let phase_report = PhaseTelemetryReport {
        source: PhaseSourceKind::Declared,
        sampler_interval_seconds: 10,
        phases: vec![
            PhaseTelemetryRow {
                name: "epoch".into(),
                track: "main".into(),
                kind: "declared".into(),
                iteration_count: 3,
                expected_count: None,
                start_unix: Some(100),
                end_unix: Some(160),
                not_before_unix: None,
                boundary_uncertainty_seconds: None,
                boundary_energy_uncertainty_wh: None,
                active: true,
                overrun: true,
                too_short: false,
                expect_seconds: None,
                warn_after_seconds: Some(30),
                min_seconds: None,
                expect_idle: Vec::new(),
                duration_seconds: 60.0,
                observed_seconds: 50.0,
                uncovered_seconds: 10.0,
                coverage_ratio: Some(0.83),
                degraded_coverage: true,
                unobserved: false,
                sub_interval: false,
                cpu_util_pct: Some(UtilizationSummary {
                    min: Some(10.0),
                    mean: Some(30.0),
                    p95: Some(50.0),
                    max: Some(60.0),
                    sample_count: 5,
                }),
                gpu_util_pct: Some(UtilizationSummary {
                    min: Some(40.0),
                    mean: Some(75.0),
                    p95: Some(90.0),
                    max: Some(95.0),
                    sample_count: 5,
                }),
                peak_gpu_memory_mib: Some(8192),
                idle_gpu_seconds: Some(10.0),
                declared_idle_gpu_seconds: Some(4.0),
                undeclared_idle_gpu_seconds: Some(6.0),
                gpu_energy_joules: Some(3600.0),
                gpu_energy_wh: Some(1.0),
                gpu_power_mean_w: Some(60.0),
            },
            PhaseTelemetryRow {
                name: "blink".into(),
                track: "aux".into(),
                kind: "declared".into(),
                iteration_count: 1,
                expected_count: None,
                start_unix: None,
                end_unix: None,
                not_before_unix: None,
                boundary_uncertainty_seconds: None,
                boundary_energy_uncertainty_wh: None,
                active: false,
                overrun: false,
                too_short: true,
                expect_seconds: None,
                warn_after_seconds: None,
                min_seconds: Some(5),
                expect_idle: Vec::new(),
                duration_seconds: 2.0,
                observed_seconds: 0.0,
                uncovered_seconds: 2.0,
                coverage_ratio: None,
                degraded_coverage: false,
                unobserved: true,
                sub_interval: true,
                cpu_util_pct: None,
                gpu_util_pct: None,
                peak_gpu_memory_mib: None,
                idle_gpu_seconds: None,
                declared_idle_gpu_seconds: None,
                undeclared_idle_gpu_seconds: None,
                gpu_energy_joules: None,
                gpu_energy_wh: None,
                gpu_power_mean_w: None,
            },
        ],
        conservation: PhaseConservationSummary {
            wall_seconds_total: Some(70),
            main_track_duration_seconds: 60.0,
            unattributed_duration_seconds: 10.0,
            idle_gpu_seconds_total: None,
            main_track_idle_gpu_seconds: None,
            declared_idle_gpu_seconds_total: None,
            undeclared_idle_gpu_seconds_total: None,
            unattributed_idle_gpu_seconds: None,
            idle_gpu_residual_seconds: None,
            gpu_energy_wh_total: Some(1.5),
            main_track_gpu_energy_wh: Some(1.0),
            unattributed_gpu_energy_wh: None,
            withheld_sub_interval_gpu_energy_wh: Some(0.125),
            partial_coverage_residual_gpu_energy_wh: Some(0.25),
            conserved_within_tolerance: false,
        },
    };
    let mut phase_out = Vec::new();
    write_phase_telemetry_report(&mut phase_out, &StyleContext::plain(), &phase_report)
        .expect("phase report");
    let phase_text = String::from_utf8(phase_out).expect("utf8");
    for needle in [
        "declared; sampled every 10s",
        "epoch ×3",
        "active, overrun, partly measured",
        "too short, too short to measure",
        "unobserved",
        "phase energy residual against run total",
        "0.125 Wh in phases too short to measure",
        "0.25 Wh residual from partly measured phases",
        "10s unattributed",
    ] {
        assert!(
            phase_text.contains(needle),
            "missing {needle:?} in:\n{phase_text}"
        );
    }
    let mut phase_csv = Vec::new();
    write_phase_telemetry_csv(&mut phase_csv, "205", &phase_report).expect("phase csv");
    assert!(
        String::from_utf8(phase_csv)
            .expect("utf8")
            .contains("\"epoch\",\"main\",\"declared\",3")
    );

    // write_telemetry_summary_csv: windowed, metrics off, full rows + all AllocationEvidence variants
    let full_summary = RunTelemetrySummary {
        queue_wait_seconds: Some(12),
        time_to_ready_seconds: Some(8),
        wall_seconds: Some(100),
        attempt_scope: Some("attempt 1".into()),
        observed_seconds: 100.0,
        uncovered_seconds: 0.0,
        coverage_ratio: Some(1.0),
        unobserved_tail_seconds: Some(5),
        unobserved_tail_known: true,
        parsed_jsonl_lines: 20,
        skipped_jsonl_lines: 1,
        gpu_util_pct: Some(UtilizationSummary {
            min: Some(20.0),
            mean: Some(70.0),
            p95: Some(90.0),
            max: Some(95.0),
            sample_count: 10,
        }),
        cpu_util_pct: Some(UtilizationSummary {
            min: Some(5.0),
            mean: Some(25.0),
            p95: Some(40.0),
            max: Some(50.0),
            sample_count: 10,
        }),
        peak_gpu_memory_mib: Some(12_288),
        peak_fleet_gpu_memory_mib: Some(12_288),
        idle_gpu_seconds: Some(5.0),
        idle_gpu_threshold_pct: 5.5,
        gpu_energy_wh: Some(2.5),
        gpu_energy_joules: Some(9000.0),
        gpu_power_mean_w: Some(90.0),
        allocation_evidence: None,
        idle_gpu_basis: None,
        gpu_power_paired_wall_seconds: Some(100.0),
        gpu_energy_basis: None,
        summarized_attempt: None,
        total_attempts: None,
    };
    let mut csv_complete = Vec::new();
    write_telemetry_summary_csv(&mut csv_complete, &snap, &full_summary, false)
        .expect("csv complete");
    let csv_text = String::from_utf8(csv_complete).expect("utf8");
    for needle in [
        "\"queue_wait_seconds\",\"12\",\"s\",\"\"",
        "\"time_to_ready_seconds\",\"8\",\"s\",\"\"",
        "\"wall_seconds\",\"100\",\"s\",\"\"",
        "complete (no gaps)",
        "\"gpu_util_p95_pct\",\"90.00\",\"%\",\"time-weighted\"",
        "\"cpu_util_mean_pct\",\"25.00\",\"%\",\"node CPU\"",
        "\"peak_gpu_memory_mib\",\"12288\",\"MiB\",",
        "\"idle_gpu_seconds\",\"5.00\",\"GPU-s\",",
        "\"gpu_energy_wh\",\"2.5000\",\"Wh\",",
        "\"gpu_energy_joules\",\"9000.00\",\"J\",",
        "\"gpu_power_mean_w\",\"90.00\",\"W\",",
    ] {
        assert!(
            csv_text.contains(needle),
            "missing {needle:?} in:\n{csv_text}"
        );
    }

    // Windowed + LowerBound evidence
    let mut lower_summary = full_summary.clone();
    lower_summary.observed_seconds = 50.0;
    lower_summary.uncovered_seconds = 50.0;
    lower_summary.coverage_ratio = Some(0.5);
    let mut csv_win = Vec::new();
    write_telemetry_summary_csv(&mut csv_win, &snap, &lower_summary, true).expect("csv win");
    let csv_win_text = String::from_utf8(csv_win).expect("utf8");
    assert!(
        csv_win_text.contains("\"window_length_seconds\",\"100\",\"s\",\"window\""),
        "{csv_win_text}"
    );
    assert!(csv_win_text.contains("lower bound"), "{csv_win_text}");

    // PartialNodeScope evidence
    snap.sampler.as_mut().unwrap().collectors[0].coverage = Some(CollectorCoverage {
        scope: CollectorCoverageScope::BatchNode,
        observed_nodes: 1,
        expected_nodes: 2,
        degraded: true,
        currently_degraded: Some(true),
        degraded_ticks: Some(1),
        reason: None,
    });
    let mut csv_partial = Vec::new();
    write_telemetry_summary_csv(&mut csv_partial, &snap, &full_summary, false)
        .expect("csv partial");
    assert!(
        String::from_utf8(csv_partial)
            .expect("utf8")
            .contains("partial node coverage")
    );

    // Metrics off CSV
    let mut off_snap = snap.clone();
    off_snap.sampler = None;
    let off_summary = RunTelemetrySummary {
        queue_wait_seconds: None,
        time_to_ready_seconds: None,
        wall_seconds: Some(10),
        attempt_scope: None,
        observed_seconds: 0.0,
        uncovered_seconds: 0.0,
        coverage_ratio: None,
        unobserved_tail_seconds: None,
        unobserved_tail_known: false,
        parsed_jsonl_lines: 0,
        skipped_jsonl_lines: 0,
        gpu_util_pct: None,
        cpu_util_pct: None,
        peak_gpu_memory_mib: None,
        peak_fleet_gpu_memory_mib: None,
        idle_gpu_seconds: None,
        idle_gpu_threshold_pct: 5.0,
        gpu_energy_wh: None,
        gpu_energy_joules: None,
        gpu_power_mean_w: None,
        allocation_evidence: None,
        idle_gpu_basis: None,
        gpu_power_paired_wall_seconds: None,
        gpu_energy_basis: None,
        summarized_attempt: None,
        total_attempts: None,
    };
    let mut csv_off = Vec::new();
    write_telemetry_summary_csv(&mut csv_off, &off_snap, &off_summary, false).expect("csv off");
    assert!(
        String::from_utf8(csv_off)
            .expect("utf8")
            .contains("metrics were off for this run")
    );

    // write_telemetry_rollup_summary: LowerBound with idle=0 & coverage_ratio None, joules fallback, cpu breakdown 1 core, details=true unobserved tail
    let mut rollup_summary = lower_summary;
    rollup_summary.idle_gpu_seconds = Some(0.0);
    rollup_summary.coverage_ratio = None;
    rollup_summary.gpu_energy_wh = None;
    let breakdown = CpuUtilizationBreakdown {
        node_cpu_label: "node CPU".into(),
        requested_cpus: Some(1),
        job_busy_cores: Some(0.8),
        job_cpu_util_pct: Some(80.0),
        node_cpu_util_pct: Some(25.0),
        node_core_count: Some(16),
        total_step_cpu_seconds: Some(80.0),
    };
    let mut rollup_out = Vec::new();
    write_telemetry_rollup_summary(
        &mut rollup_out,
        &StyleContext::plain(),
        &snap,
        &rollup_summary,
        true,
        &StatsTextContext {
            cpu_breakdown: Some(&breakdown),
            details: true,
            ..StatsTextContext::default()
        },
    )
    .expect("rollup");
    let rollup_text = String::from_utf8(rollup_out).expect("utf8");
    assert!(
        rollup_text.contains("about 0.8 of 1 booked core busy (80%)"),
        "{rollup_text}"
    );
    assert!(
        rollup_text.contains("unknown (partially measured)"),
        "{rollup_text}"
    );
    assert!(rollup_text.contains("after sampler stop"), "{rollup_text}");
    assert!(rollup_text.contains("1 malformed skipped"), "{rollup_text}");
}
