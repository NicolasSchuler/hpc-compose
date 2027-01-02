use std::collections::BTreeMap;
use std::fs;

use crate::job::model::SchedulerSource;
use crate::job::phases::{MainPhaseWatchdogInterval, PhaseWatchdogContext};
use crate::job::sampler_protocol::{CpuSampleRow, RecordedTelemetry};
use crate::job::scheduler::SchedulerStatus;
use crate::job::telemetry::{CollectorCoverage, CollectorCoverageScope};
use crate::spec::{EffectiveWatchdogConfig, EffectiveWatchdogResourceConfig, WatchdogAction};

use super::super::classify::{classify_watchdog_for_record, classify_watchdog_for_record_with_end};
use super::super::terminal::{
    TerminalScanContext, classify_terminal_watchdog_for_record, find_earliest_terminal_warning,
};
use super::super::*;
use super::*;

#[test]
fn watchdog_prefers_slurm_job_cpu_over_node_wide_proc_stat() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut record = two_node_record(tmpdir.path());
    record.config_snapshot_yaml = Some(
            "name: cpu-watchdog\nslurm:\n  cpus_per_task: 4\nservices:\n  app:\n    image: alpine:3.20\n"
                .to_string(),
        );
    let metrics_dir = tmpdir.path().join(".hpc-compose/4242/metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        metrics_dir.join("meta.json"),
        serde_json::json!({
            "sampler_protocol": 1,
            "interval_seconds": 60,
            "collectors": [{
                "name": "cpu",
                "enabled": true,
                "available": true,
                "coverage": {
                    "scope": "allocation",
                    "expected_nodes": 1,
                    "observed_nodes": 1,
                    "degraded": false
                }
            }]
        })
        .to_string(),
    )
    .expect("meta.json");

    // Case A (partial-node allocation): 1 of 4 requested cores busy on a
    // 32-core node => `/proc/stat` reports 3.1% (< 5%), while Slurm
    // `ave_cpu` increases 60s per 60s wall => 25% of 4 requested cores.
    // Watchdog must prefer job CPU and report Ok (no false alarm).
    fs::write(
            metrics_dir.join("cpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"node\":\"n0\",\"cpu_util_pct\":3.1,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:01:00Z\",\"node\":\"n0\",\"cpu_util_pct\":3.1,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:02:00Z\",\"node\":\"n0\",\"cpu_util_pct\":3.1,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:03:00Z\",\"node\":\"n0\",\"cpu_util_pct\":3.1,\"core_count\":32}\n",
            ),
        )
        .expect("cpu.jsonl");
    fs::write(
            metrics_dir.join("slurm.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:01:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:01:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:02:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:02:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:03:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:03:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
            ),
        )
        .expect("slurm.jsonl");

    let running = SchedulerStatus {
        source: SchedulerSource::Squeue,
        state: "RUNNING".to_string(),
        terminal: false,
        failed: false,
        detail: None,
    };
    let config = EffectiveWatchdogConfig {
        enabled: true,
        action: WatchdogAction::Warn,
        grace_period: 60,
        gpu: policy(),
        cpu: policy(),
    };
    let start = idle_run_start_unix();
    let phase_ctx = PhaseWatchdogContext::default();
    let active_snap = classify_watchdog_for_record(
        &WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: None,
            config: config.clone(),
            expected_nodes: 1,
            phase_ctx: &phase_ctx,
            archive_boundary: None,
            source: HistorySource::Files,
        },
        &running,
        start + 180,
    );
    assert_eq!(
        active_snap.status,
        WatchdogStatus::Ok,
        "25% job CPU on 4 allocated cores must not trigger false alarm despite 3.1% node CPU: {active_snap:?}"
    );

    // Case B (shared-node neighbor load): `/proc/stat` is 50% due to other
    // jobs on the node, while this job's `ave_cpu` stays flat at 0s with
    // 50% resident RSS => job CPU is 0% and watchdog MUST warn!
    fs::write(
            metrics_dir.join("cpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"node\":\"n0\",\"cpu_util_pct\":50.0,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:01:00Z\",\"node\":\"n0\",\"cpu_util_pct\":50.0,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:02:00Z\",\"node\":\"n0\",\"cpu_util_pct\":50.0,\"core_count\":32}\n",
                "{\"sampled_at\":\"2026-04-10T10:03:00Z\",\"node\":\"n0\",\"cpu_util_pct\":50.0,\"core_count\":32}\n",
            ),
        )
        .expect("cpu.jsonl");
    fs::write(
            metrics_dir.join("slurm.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:01:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:02:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:03:00Z\",\"step_id\":\"4242.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"max_rss\":\"512M\",\"alloc_tres\":\"cpu=4,mem=1G\"}\n",
            ),
        )
        .expect("slurm.jsonl");
    let idle_snap = classify_watchdog_for_record(
        &WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: None,
            config,
            expected_nodes: 1,
            phase_ctx: &phase_ctx,
            archive_boundary: None,
            source: HistorySource::Files,
        },
        &running,
        start + 180,
    );
    assert_eq!(
        idle_snap.status,
        WatchdogStatus::Warning,
        "neighbor load on shared node must not mask 0% job CPU: {idle_snap:?}"
    );
}

#[test]
fn terminal_job_watchdog_never_emits_pending_and_reports_retrospective_outcome() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = two_node_record(tmpdir.path());
    let start = idle_run_start_unix();
    let mk_terminal = |state: &str, failed: bool| SchedulerStatus {
        source: SchedulerSource::Sacct,
        state: state.to_string(),
        terminal: true,
        failed,
        detail: None,
    };
    let config = EffectiveWatchdogConfig {
        enabled: true,
        action: WatchdogAction::Warn,
        grace_period: 600,
        gpu: policy(),
        cpu: policy(),
    };

    // 1. Short completed job ending before the 10m grace period.
    let phase_ctx = PhaseWatchdogContext::default();
    let short = classify_watchdog_for_record_with_end(
        &WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: Some(start + 120),
            config: config.clone(),
            expected_nodes: 1,
            phase_ctx: &phase_ctx,
            archive_boundary: None,
            source: HistorySource::Files,
        },
        &mk_terminal("COMPLETED", false),
        start + 900,
    );
    assert_ne!(short.status, WatchdogStatus::Pending);
    assert!(!short.message.contains("waits for RUNNING"));
    assert_eq!(
        short.message,
        "did not run: job ended before the 10m grace period"
    );

    // 2. Completed run that sat GPU-idle past grace period + window -> "would have warned at +...".
    let metrics_dir = tmpdir.path().join(".hpc-compose/4242/metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        metrics_dir.join("meta.json"),
        serde_json::json!({
            "sampler_protocol": 1,
            "interval_seconds": 60,
            "collectors": [{
                "name": "gpu",
                "enabled": true,
                "available": true,
                "coverage": {
                    "scope": "allocation",
                    "expected_nodes": 1,
                    "observed_nodes": 1,
                    "degraded": false
                }
            }]
        })
        .to_string(),
    )
    .expect("meta.json");
    let mut gpu_lines = String::new();
    for minute in 0..=15_u64 {
        let stamp = format!("2026-04-10T10:{minute:02}:00Z");
        gpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{stamp}\",\"node\":\"n0\",\"index\":\"0\",\"uuid\":\"GPU-0\",\
                 \"utilization_gpu\":\"0\",\"memory_used_mib\":\"40960\",\"memory_total_mib\":\"81920\"}}\n"
            ));
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).expect("gpu.jsonl");

    let warned = classify_watchdog_for_record_with_end(
        &WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: Some(start + 900),
            config: config.clone(),
            expected_nodes: 1,
            phase_ctx: &phase_ctx,
            archive_boundary: None,
            source: HistorySource::Files,
        },
        &mk_terminal("COMPLETED", false),
        start + 1200,
    );
    assert_eq!(warned.status, WatchdogStatus::Warning);
    assert!(
        warned.message.starts_with("would have warned at +"),
        "unexpected retrospective warning message: {:?}",
        warned.message
    );
    assert!(!warned.message.contains("waits for RUNNING"));

    // 3. Completed run that stayed busy past grace period -> "no warning during the run".
    let mut busy_lines = String::new();
    for minute in 0..=15_u64 {
        let stamp = format!("2026-04-10T10:{minute:02}:00Z");
        busy_lines.push_str(&format!(
                "{{\"sampled_at\":\"{stamp}\",\"node\":\"n0\",\"index\":\"0\",\"uuid\":\"GPU-0\",\
                 \"utilization_gpu\":\"85\",\"memory_used_mib\":\"40960\",\"memory_total_mib\":\"81920\"}}\n"
            ));
    }
    fs::write(metrics_dir.join("gpu.jsonl"), busy_lines).expect("busy gpu.jsonl");
    for (state, failed) in [
        ("COMPLETED", false),
        ("FAILED", true),
        ("TIMEOUT", true),
        ("CANCELLED", true),
    ] {
        let clean = classify_watchdog_for_record_with_end(
            &WatchdogEvalContext {
                record: &record,
                started_at: Some(start),
                finished_at: Some(start + 900),
                config: config.clone(),
                expected_nodes: 1,
                phase_ctx: &phase_ctx,
                archive_boundary: None,
                source: HistorySource::Files,
            },
            &mk_terminal(state, failed),
            start + 1200,
        );
        assert_eq!(clean.status, WatchdogStatus::Ok, "state={state}");
        assert_eq!(clean.message, "no warning during the run", "state={state}");
    }

    // 4. Disabled watchdog on terminal job stays absent (`None`).
    let mut disabled_rec = record;
    disabled_rec.config_snapshot_yaml = Some(
            "name: off\nslurm:\n  watchdog:\n    enabled: false\nservices:\n  app:\n    image: alpine:3.20\n"
                .to_string(),
        );
    let disabled = build_watchdog_snapshot_bounded(
        &disabled_rec.compose_file,
        &disabled_rec,
        &mk_terminal("COMPLETED", false),
        Some(start),
        start + 1200,
        Some(tmpdir.path()),
        true,
    );
    assert!(disabled.snapshot.is_none());
}

#[test]
fn retrospective_watchdog_preserves_early_warning_despite_late_teardown_coverage_drop() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let run = IdleGpuRun {
        trailing_tick_without_samples: true,
        run_wide_degraded: true,
        ..IdleGpuRun::without_gaps()
    };
    write_two_node_idle_gpu_run(tmpdir.path(), run);
    let record = two_node_record(tmpdir.path());
    let start = idle_run_start_unix();
    let terminal = SchedulerStatus {
        state: "COMPLETED".into(),
        source: crate::job::model::SchedulerSource::Sacct,
        terminal: true,
        failed: false,
        detail: None,
    };
    let config = EffectiveWatchdogConfig {
        enabled: true,
        action: WatchdogAction::Warn,
        grace_period: 60,
        gpu: policy(),
        cpu: policy(),
    };
    let phase_ctx = PhaseWatchdogContext::default();
    let snap = classify_watchdog_for_record_with_end(
        &WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: Some(start + IDLE_RUN_LAST_OFFSET_SECONDS + 20),
            config,
            expected_nodes: 2,
            phase_ctx: &phase_ctx,
            archive_boundary: None,
            source: HistorySource::Files,
        },
        &terminal,
        start + IDLE_RUN_LAST_OFFSET_SECONDS + 30,
    );
    assert_eq!(
        snap.status,
        WatchdogStatus::Warning,
        "late teardown coverage drop must not erase earlier complete idle warning: {snap:?}"
    );
    assert!(snap.message.contains("would have warned"), "{snap:?}");
}

#[test]
fn observed_watchdog_ignores_partial_service_finished_at_for_timeout_jobs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut record = two_node_record(tmpdir.path());
    record.config_snapshot_yaml = Some(
        concat!(
            "name: timeout-watchdog\n",
            "slurm:\n",
            "  watchdog:\n",
            "    enabled: true\n",
            "    action: warn\n",
            "    grace_period: 60\n",
            "    gpu:\n",
            "      window: 120\n",
            "      compute_below_pct: 5\n",
            "      memory_resident_above_pct: 50\n",
            "    cpu:\n",
            "      window: 120\n",
            "      compute_below_pct: 5\n",
            "      memory_resident_above_pct: 50\n",
            "services:\n",
            "  init:\n",
            "    image: alpine:3.20\n",
            "  train:\n",
            "    image: alpine:3.20\n",
        )
        .to_string(),
    );
    write_two_node_idle_gpu_run(tmpdir.path(), IdleGpuRun::without_gaps());
    let start = idle_run_start_unix();
    // `init` finished after 10s (before grace period), while `train` was
    // killed by TIMEOUT before the supervisor wrote `job_finished_at` or `train.finished_at`.
    let state = serde_json::json!({
        "job_started_at": start,
        "job_finished_at": null,
        "services": [
            { "service_name": "init", "status": "exited", "finished_at": start + 10, "last_exit_code": 0 },
            { "service_name": "train", "status": "running", "finished_at": null }
        ]
    });
    fs::write(
        tmpdir.path().join(".hpc-compose/4242/state.json"),
        state.to_string(),
    )
    .expect("write state");
    let observation = JobObservation::for_stats(&record, false, false, None);
    let timeout_status = SchedulerStatus {
        state: "TIMEOUT".into(),
        source: crate::job::model::SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: None,
    };
    let outcome = build_observed_watchdog(
        &record.compose_file,
        &record,
        &timeout_status,
        Some(start),
        &observation,
        HistorySource::Files,
    );
    let snap = outcome.snapshot.expect("watchdog snapshot");
    assert_eq!(
        snap.status,
        WatchdogStatus::Warning,
        "partial service finished_at must not trigger false 'ended before grace period': {snap:?}"
    );
    assert!(
        !snap.message.contains("ended before"),
        "unexpected grace short-circuit: {}",
        snap.message
    );
}

#[test]
fn terminal_watchdog_applies_per_phase_policy_overrides() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = two_node_record(tmpdir.path());
    let metrics_dir = tmpdir.path().join(".hpc-compose/4242/metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics");
    fs::write(
            metrics_dir.join("meta.json"),
            serde_json::json!({
                "interval_seconds": 10,
                "collectors": [{
                    "name": "gpu",
                    "enabled": true,
                    "available": true,
                    "coverage": { "scope": "allocation", "expected_nodes": 1, "observed_nodes": 1, "degraded": false }
                }]
            })
            .to_string(),
        )
        .expect("meta");
    // GPU runs at 10% throughout (above base 5% threshold, below phase override 20% threshold).
    let mut gpu_rows = String::new();
    for offset in (0..=180u64).step_by(10) {
        let sampled_at = format!("2026-04-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
        gpu_rows.push_str(
            &serde_json::json!({
                "sampled_at": sampled_at,
                "node": "node01",
                "index": "0",
                "uuid": "GPU-0",
                "utilization_gpu": "10",
                "memory_used_mib": "1000",
                "memory_total_mib": "10000"
            })
            .to_string(),
        );
        gpu_rows.push('\n');
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_rows).expect("gpu");

    let start = idle_run_start_unix();
    let base_config = EffectiveWatchdogConfig {
        enabled: true,
        action: WatchdogAction::Warn,
        grace_period: 20,
        gpu: EffectiveWatchdogResourceConfig {
            window: 600,
            compute_below_pct: 5,
            memory_resident_above_pct: 20,
        },
        cpu: policy(),
    };
    let phase_ctx = PhaseWatchdogContext {
        main_phase_intervals: vec![MainPhaseWatchdogInterval {
            start: start + 60,
            end: start + 180,
            open: false,
            watchdog: Some(crate::spec::PhaseWatchdogOverride {
                gpu: Some(WatchdogResourceConfig {
                    window: Some(crate::spec::SpecDuration(30)),
                    compute_below_pct: Some(20),
                    memory_resident_above_pct: None,
                }),
                cpu: None,
            }),
        }],
        ..PhaseWatchdogContext::default()
    };
    let terminal = SchedulerStatus {
        state: "COMPLETED".into(),
        source: crate::job::model::SchedulerSource::Sacct,
        terminal: true,
        failed: false,
        detail: None,
    };
    let snap = classify_watchdog_for_record_with_end(
        &WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: Some(start + 180),
            config: base_config,
            expected_nodes: 1,
            phase_ctx: &phase_ctx,
            archive_boundary: None,
            source: HistorySource::Files,
        },
        &terminal,
        start + 200,
    );
    assert_eq!(
        snap.status,
        WatchdogStatus::Warning,
        "per-phase override (20% threshold, 30s window) must trigger terminal warning: {snap:?}"
    );
}

#[test]
fn classify_terminal_watchdog_covers_no_warning_grace_and_gpu_cpu_tie_breaks() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = two_node_record(tmp.path());
    let config = EffectiveWatchdogConfig {
        enabled: true,
        action: WatchdogAction::Warn,
        grace_period: 60,
        gpu: EffectiveWatchdogResourceConfig {
            window: 60,
            compute_below_pct: 5,
            memory_resident_above_pct: 20,
        },
        cpu: EffectiveWatchdogResourceConfig {
            window: 60,
            compute_below_pct: 5,
            memory_resident_above_pct: 20,
        },
    };
    let start = parse_scheduler_timestamp("2026-04-10T10:00:00Z").unwrap();

    // 1. No timestamps & no samples -> Ok ("no warning during the run")
    let empty_telemetry = RecordedTelemetry::default();
    let default_phase = PhaseWatchdogContext::default();
    let empty_snap = classify_terminal_watchdog_for_record(&WatchdogEvalContext {
        record: &record,
        started_at: None,
        finished_at: None,
        config: config.clone(),
        expected_nodes: 1,
        phase_ctx: &default_phase,
        archive_boundary: None,
        source: HistorySource::Recorded(&empty_telemetry),
    });
    assert_eq!(empty_snap.status, WatchdogStatus::Ok);
    assert_eq!(empty_snap.message, "no warning during the run");

    // 2. Telemetry-derived bounds shorter than grace period -> Ok ("did not run...")
    let short_telemetry = RecordedTelemetry {
        cpu_rows: vec![
            CpuSampleRow::from_json_line(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","cpu_util_pct":0.0}"#,
            )
            .unwrap(),
            CpuSampleRow::from_json_line(
                r#"{"sampled_at":"2026-04-10T10:00:30Z","node":"n0","cpu_util_pct":0.0}"#,
            )
            .unwrap(),
        ],
        ..RecordedTelemetry::default()
    };
    let short_snap = classify_terminal_watchdog_for_record(&WatchdogEvalContext {
        record: &record,
        started_at: None,
        finished_at: None,
        config: config.clone(),
        expected_nodes: 1,
        phase_ctx: &default_phase,
        archive_boundary: None,
        source: HistorySource::Recorded(&short_telemetry),
    });
    assert_eq!(short_snap.status, WatchdogStatus::Ok);
    assert!(short_snap.message.contains("did not run: job ended before"));

    // 3. Both GPU and CPU warn with t_g == t_c (t_g <= t_c picks GPU as primary message)
    let meta = serde_json::from_str(r#"{"interval_seconds":30,"collectors":[]}"#).unwrap();
    let tie_telemetry = RecordedTelemetry {
            meta: Some(meta),
            gpu_rows: vec![
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:01:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":0.0,"memory_used_mib":100,"memory_total_mib":16000}"#,
                )
                .unwrap(),
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:01:30Z","node":"n0","uuid":"GPU-1","utilization_gpu":0.0,"memory_used_mib":100,"memory_total_mib":16000}"#,
                )
                .unwrap(),
            ],
            cpu_rows: vec![
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:01:00Z","node":"n0","cpu_util_pct":0.0}"#,
                )
                .unwrap(),
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:01:30Z","node":"n0","cpu_util_pct":0.0}"#,
                )
                .unwrap(),
            ],
            ..RecordedTelemetry::default()
        };
    let gpu_tie = classify_terminal_watchdog_for_record(&WatchdogEvalContext {
        record: &record,
        started_at: Some(start),
        finished_at: Some(start + 180),
        config: config.clone(),
        expected_nodes: 1,
        phase_ctx: &default_phase,
        archive_boundary: None,
        source: HistorySource::Recorded(&tie_telemetry),
    });
    assert_eq!(gpu_tie.status, WatchdogStatus::Warning);
    assert_eq!(gpu_tie.observations.len(), 2);
    assert!(
        gpu_tie.message.contains("low GPU compute"),
        "t_g <= t_c must select GPU observation as primary: {}",
        gpu_tie.message
    );

    // 4. Both GPU and CPU warn with t_c < t_g -> CPU selected as primary message
    let meta2 = serde_json::from_str(r#"{"interval_seconds":30,"collectors":[]}"#).unwrap();
    let cpu_earlier_telemetry = RecordedTelemetry {
            meta: Some(meta2),
            gpu_rows: vec![
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:01:30Z","node":"n0","uuid":"GPU-1","utilization_gpu":0.0,"memory_used_mib":100,"memory_total_mib":16000}"#,
                )
                .unwrap(),
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:02:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":0.0,"memory_used_mib":100,"memory_total_mib":16000}"#,
                )
                .unwrap(),
            ],
            cpu_rows: vec![
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:00:30Z","node":"n0","cpu_util_pct":0.0}"#,
                )
                .unwrap(),
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:01:00Z","node":"n0","cpu_util_pct":0.0}"#,
                )
                .unwrap(),
            ],
            ..RecordedTelemetry::default()
        };
    let cpu_first = classify_terminal_watchdog_for_record(&WatchdogEvalContext {
        record: &record,
        started_at: Some(start),
        finished_at: Some(start + 180),
        config: config.clone(),
        expected_nodes: 1,
        phase_ctx: &default_phase,
        archive_boundary: None,
        source: HistorySource::Recorded(&cpu_earlier_telemetry),
    });
    assert_eq!(cpu_first.status, WatchdogStatus::Warning);
    assert_eq!(cpu_first.observations.len(), 2);
    assert!(
        cpu_first.message.contains("low CPU compute"),
        "t_c < t_g must select CPU observation as primary: {}",
        cpu_first.message
    );

    // 5. Active run with no warning -> Ok ("no warning during the run")
    let meta3 = serde_json::from_str(r#"{"interval_seconds":30,"collectors":[]}"#).unwrap();
    let active_telemetry = RecordedTelemetry {
            meta: Some(meta3),
            gpu_rows: vec![
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:01:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":80.0,"memory_used_mib":4000,"memory_total_mib":16000}"#,
                )
                .unwrap(),
            ],
            cpu_rows: vec![
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:01:00Z","node":"n0","cpu_util_pct":50.0}"#,
                )
                .unwrap(),
            ],
            ..RecordedTelemetry::default()
        };
    let no_warn = classify_terminal_watchdog_for_record(&WatchdogEvalContext {
        record: &record,
        started_at: Some(start),
        finished_at: Some(start + 180),
        config,
        expected_nodes: 1,
        phase_ctx: &default_phase,
        archive_boundary: None,
        source: HistorySource::Recorded(&active_telemetry),
    });
    assert_eq!(no_warn.status, WatchdogStatus::Ok);
    assert_eq!(no_warn.message, "no warning during the run");
}

#[test]
fn find_earliest_terminal_warning_and_build_watchdog_disabled_cover_edge_cases() {
    // Empty samples -> None
    let full_cov = CollectorCoverage {
        scope: CollectorCoverageScope::Allocation,
        expected_nodes: 1,
        observed_nodes: 1,
        degraded: false,
        currently_degraded: Some(false),
        degraded_ticks: Some(0),
        reason: None,
    };
    let base_policy = policy();
    let empty = BTreeMap::new();
    assert!(
        find_earliest_terminal_warning(&TerminalScanContext {
            resource: WatchdogResource::Gpu,
            base_policy: &base_policy,
            samples: &empty,
            interval_seconds: Some(60),
            grace_end_ts: 0,
            coverage: &full_cov,
            expected_nodes: 1,
            coverage_events: &[],
            main_phase_intervals: &[],
            skip_coverage_suppression: true,
        })
        .is_none()
    );

    // Active spike resets low streak; unparseable timestamp is skipped; phase boundary resets streak
    let samples = BTreeMap::from([
        ("2026-04-10T10:00:00Z".to_string(), sample(0.5, Some(1.0))),
        ("2026-04-10T10:01:00Z".to_string(), sample(50.0, Some(1.0))),
        ("2026-04-10T10:02:00Z".to_string(), sample(0.5, Some(1.0))),
        ("not-a-date".to_string(), sample(0.5, Some(1.0))),
        ("2026-04-10T10:03:00Z".to_string(), sample(0.5, Some(1.0))),
    ]);
    let hit = find_earliest_terminal_warning(&TerminalScanContext {
        resource: WatchdogResource::Gpu,
        base_policy: &base_policy,
        samples: &samples,
        interval_seconds: Some(60),
        grace_end_ts: parse_scheduler_timestamp("2026-04-10T10:00:00Z").unwrap(),
        coverage: &full_cov,
        expected_nodes: 1,
        coverage_events: &[],
        main_phase_intervals: &[],
        skip_coverage_suppression: true,
    });
    let (warn_ts, obs) = hit.expect("should warn at 10:03 after reset at 10:01");
    assert_eq!(
        warn_ts,
        parse_scheduler_timestamp("2026-04-10T10:03:00Z").unwrap()
    );
    assert_eq!(obs.status, WatchdogStatus::Warning);

    // build_watchdog when watchdog is explicitly disabled returns snapshot: None with no notes
    let tmp = tempfile::tempdir().expect("tmpdir");
    let mut record = two_node_record(tmp.path());
    record.config_snapshot_yaml = Some(
            "name: disabled-wd\nslurm:\n  watchdog:\n    enabled: false\n    action: warn\n    grace_period: 60\n    gpu:\n      window: 120\n      compute_below_pct: 2\n      memory_resident_above_pct: 20\n    cpu:\n      window: 120\n      compute_below_pct: 2\n      memory_resident_above_pct: 20\nservices:\n  app:\n    image: alpine:3.21\n    command: sleep 10\n"
                .to_string(),
        );
    let sched = SchedulerStatus {
        state: "RUNNING".into(),
        source: crate::job::model::SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let outcome = build_watchdog(
        &record.compose_file,
        &record,
        &sched,
        Some(1_700_000_000),
        WatchdogInputs {
            now: 1_700_000_500,
            finished_at: None,
            archive_boundary: None,
            archive_mode: false,
            events: Some(&[]),
            history: HistorySource::Recorded(&RecordedTelemetry::default()),
        },
    );
    assert!(outcome.snapshot.is_none());
    assert!(outcome.notes.is_empty());

    // Corrupt snapshot in archive_mode records note and returns None without reading external spec
    record.config_snapshot_yaml = Some(":::invalid-yaml:::".to_string());
    let archive_outcome = build_watchdog(
        &record.compose_file,
        &record,
        &sched,
        Some(1_700_000_000),
        WatchdogInputs {
            now: 1_700_000_500,
            finished_at: None,
            archive_boundary: Some(tmp.path()),
            archive_mode: true,
            events: Some(&[]),
            history: HistorySource::Recorded(&RecordedTelemetry::default()),
        },
    );
    assert!(archive_outcome.snapshot.is_none());
    assert!(
        archive_outcome
            .notes
            .iter()
            .any(|n| n.contains("watchdog config snapshot unavailable"))
    );
}
