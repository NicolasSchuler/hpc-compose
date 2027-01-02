mod history_tests;
mod terminal_tests;
mod window_tests;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::job::model::SubmissionRecord;
use crate::job::phases::PhaseWatchdogContext;
use crate::job::scheduler::SchedulerStatus;
use crate::spec::{EffectiveWatchdogConfig, EffectiveWatchdogResourceConfig, WatchdogAction};
use crate::time_util::parse_rfc3339_utc_unix;

use super::classify::classify_watchdog_for_record;
use super::history::ResourceWindowSample;
use super::*;

fn policy() -> EffectiveWatchdogResourceConfig {
    EffectiveWatchdogResourceConfig {
        window: 120,
        compute_below_pct: 2,
        memory_resident_above_pct: 20,
    }
}

fn sample(compute: f64, memory: Option<f64>) -> ResourceWindowSample {
    ResourceWindowSample {
        compute_values_pct: vec![compute],
        memory_resident_pct: memory,
        memory_signal: memory.map(|_| "test"),
    }
}

const TWO_NODE_JOB_ID: &str = "4242";

const IDLE_RUN_LAST_OFFSET_SECONDS: u64 = 300;

fn two_node_record(submit_dir: &Path) -> SubmissionRecord {
    SubmissionRecord {
        schema_version: crate::job::model::SUBMISSION_SCHEMA_VERSION,
        backend: crate::job::model::SubmissionBackend::Slurm,
        kind: crate::job::model::SubmissionKind::Main,
        job_id: TWO_NODE_JOB_ID.into(),
        submitted_at: 0,
        compose_file: submit_dir.join("compose.yaml"),
        overlay_files: Vec::new(),
        submit_dir: submit_dir.to_path_buf(),
        script_path: submit_dir.join("job.sbatch"),
        cache_dir: submit_dir.join("cache"),
        runtime_root: None,
        batch_log: submit_dir.join(format!("hpc-compose-{TWO_NODE_JOB_ID}.out")),
        batch_log_managed: false,
        service_logs: BTreeMap::new(),
        artifact_export_dir: None,
        resume_dir: None,
        service_name: None,
        command_override: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: None,
        cached_artifacts: Vec::new(),
        provenance: None,
        script_sha256: None,
        archived_script_path: None,
        lineage: None,
        cluster_profile: None,
    }
}

fn idle_run_start_unix() -> u64 {
    parse_rfc3339_utc_unix("2026-04-10T10:00:00Z").expect("fixture start")
}

/// One recorded two-node run whose GPUs sit idle, sampled every 10 s from
/// 10:00:00 to 10:05:00 (written by [`write_two_node_idle_gpu_run`]). With
/// the 120 s watchdog window of [`policy`], the evaluation window starts
/// at the sample stamped 10:03:10 (offset 190).
#[derive(Clone, Copy)]
struct IdleGpuRun {
    /// Offset of the one tick that sampled node01 only, if any.
    gap_offset_seconds: Option<u64>,
    /// Seconds from the gap tick's sample timestamp to its coverage
    /// event; every other tick's event follows its samples by one second.
    gap_event_delay_seconds: u64,
    /// Adds one more tick after the newest sample that found no GPU
    /// telemetry at all: it appends a coverage event and no sample.
    trailing_tick_without_samples: bool,
    /// Whether `coverage.jsonl` exists; runs recorded before per-tick
    /// coverage events have none.
    with_coverage_events: bool,
    /// The sampler's sticky run-wide `degraded` flag in `meta.json`.
    run_wide_degraded: bool,
}

impl IdleGpuRun {
    /// A run in which every tick sampled both nodes.
    fn without_gaps() -> Self {
        Self {
            gap_offset_seconds: None,
            gap_event_delay_seconds: 1,
            trailing_tick_without_samples: false,
            with_coverage_events: true,
            run_wide_degraded: false,
        }
    }

    /// A run whose tick at `gap_offset_seconds` missed node02, which the
    /// sampler also remembers in its sticky run-wide flag.
    fn with_gap_at(gap_offset_seconds: u64) -> Self {
        Self {
            gap_offset_seconds: Some(gap_offset_seconds),
            run_wide_degraded: true,
            ..Self::without_gaps()
        }
    }
}

fn write_two_node_idle_gpu_run(submit_dir: &Path, run: IdleGpuRun) {
    let metrics_dir = submit_dir
        .join(".hpc-compose")
        .join(TWO_NODE_JOB_ID)
        .join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let meta = serde_json::json!({
        "interval_seconds": 10,
        "collectors": [{
            "name": "gpu",
            "enabled": true,
            "available": true,
            "note": null,
            "last_sampled_at": null,
            "coverage": {
                "scope": "allocation",
                "expected_nodes": 2,
                "observed_nodes": 2,
                "degraded": run.run_wide_degraded,
                "degraded_ticks": run.run_wide_degraded.then_some(1),
                "reason": run.run_wide_degraded.then_some("node02 sampler timeout")
            }
        }]
    });
    fs::write(metrics_dir.join("meta.json"), meta.to_string()).expect("meta");

    let start = idle_run_start_unix();
    let mut gpu_rows = String::new();
    let mut coverage_rows = String::new();
    for offset in (0..=IDLE_RUN_LAST_OFFSET_SECONDS).step_by(10) {
        let sampled_at = format!("2026-04-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
        let gap = run.gap_offset_seconds == Some(offset);
        let nodes: &[&str] = if gap {
            &["node01"]
        } else {
            &["node01", "node02"]
        };
        let event_delay_seconds = if gap { run.gap_event_delay_seconds } else { 1 };
        for node in nodes {
            let row = serde_json::json!({
                "sampled_at": sampled_at,
                "node": node,
                "index": "0",
                "uuid": format!("GPU-{node}"),
                "utilization_gpu": "0",
                "memory_used_mib": "100",
                "memory_total_mib": "10000"
            });
            gpu_rows.push_str(&row.to_string());
            gpu_rows.push('\n');
        }
        let event = serde_json::json!({
            "ts": start + offset + event_delay_seconds,
            "collector": "gpu",
            "scope": "allocation",
            "expected_nodes": 2,
            "observed_nodes": nodes.len(),
            "degraded": gap,
            "reason": gap.then_some("node02 sampler timeout")
        });
        coverage_rows.push_str(&event.to_string());
        coverage_rows.push('\n');
    }
    if run.trailing_tick_without_samples {
        let event = serde_json::json!({
            "ts": start + IDLE_RUN_LAST_OFFSET_SECONDS + 11,
            "collector": "gpu",
            "scope": "unknown",
            "expected_nodes": 2,
            "observed_nodes": 0,
            "degraded": true,
            "reason": "nvidia-smi unavailable"
        });
        coverage_rows.push_str(&event.to_string());
        coverage_rows.push('\n');
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_rows).expect("gpu samples");
    if run.with_coverage_events {
        fs::write(
            crate::tracked_paths::coverage_metrics_path(&metrics_dir),
            coverage_rows,
        )
        .expect("coverage events");
    }
}

fn classify_two_node_idle_gpu_run(run: IdleGpuRun) -> WatchdogObservation {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_two_node_idle_gpu_run(tmpdir.path(), run);
    let record = two_node_record(tmpdir.path());
    let scheduler = SchedulerStatus {
        state: "RUNNING".into(),
        source: crate::job::model::SchedulerSource::Squeue,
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
    let snapshot = classify_watchdog_for_record(
        &WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: None,
            config,
            expected_nodes: 2,
            phase_ctx: &phase_ctx,
            archive_boundary: None,
            source: HistorySource::Files,
        },
        &scheduler,
        start + IDLE_RUN_LAST_OFFSET_SECONDS + 20,
    );
    snapshot
        .observations
        .into_iter()
        .find(|observation| observation.resource == WatchdogResource::Gpu)
        .expect("gpu observation")
}

fn assert_idle_warning_stands(observation: &WatchdogObservation) {
    assert_eq!(
        observation.status,
        WatchdogStatus::Warning,
        "{}",
        observation.message
    );
    assert_eq!(observation.classification, WatchdogClassification::Idle);
}

fn assert_idle_warning_blocked(observation: &WatchdogObservation) {
    assert_eq!(
        observation.status,
        WatchdogStatus::Unavailable,
        "{}",
        observation.message
    );
    assert_eq!(
        observation.classification,
        WatchdogClassification::MissingComputeSignal
    );
    assert!(observation.message.contains("cannot support"));
    assert!(
        !observation
            .message
            .to_ascii_lowercase()
            .contains("coverage"),
        "user-facing notes name telemetry, not coverage: {}",
        observation.message
    );
}
