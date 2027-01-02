use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use super::devices::{build_device_series, build_mig_boards};
use super::load::{declared_phase_intervals, pair_phase_events};
use super::series::{
    PREBUCKET_TARGET_BUCKETS, PREBUCKET_TICK_THRESHOLD, build_aligned_ticks,
    build_metric_percentiles, build_pattern_inputs, fleet_capacity_by_ts, median_tick_spacing,
    nearest_distance, prebucket_aligned_ticks,
};
use super::uptime::{
    SAMPLER_STALL_REASON, UNOBSERVED_TAIL_REASON, build_coverage_windows,
    build_cpu_coverage_windows, longest_outage_seconds,
};
use super::*;
use crate::job::{
    AllocationEvidence, CollectorCoverageScope, CoverageEvent, CpuSampleRow, GpuDeviceSampleRow,
    JobEvent, MetricsTail, PhaseTelemetryReport, SubmissionRecord, is_mig_slice_row,
    is_undersampled_for_energy, load_declared_phases_for_record, read_telemetry_jsonl,
};
use crate::time_util::parse_rfc3339_utc_unix;

mod coverage_and_loading;
mod health_and_resources;
mod series_and_devices;

/// Unix time of `iso(0)` (2025-12-07T09:33:20Z).
const T0: u64 = 1_765_100_000;

fn iso(offset: u64) -> String {
    let total = 20 + offset;
    format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60)
}

fn gpu_row(at: &str, node: &str, uuid: &str, util: &str) -> GpuDeviceSampleRow {
    serde_json::from_value(serde_json::json!({
        "sampled_at": at,
        "node": node,
        "uuid": uuid,
        "utilization_gpu": util,
        "memory_used_mib": "1024",
        "memory_total_mib": "40960",
        "power_draw_w": "100",
        "power_limit_w": "300"
    }))
    .unwrap()
}

/// A physical GPU row with the fields the `nvidia-smi` sampler writes.
fn sampler_physical_row(
    at: &str,
    node: &str,
    uuid: &str,
    util: Option<&str>,
    memory_used_mib: &str,
) -> GpuDeviceSampleRow {
    serde_json::from_value(serde_json::json!({
        "sampled_at": at,
        "node": node,
        "rank": null,
        "local_rank": null,
        "service": null,
        "collector": "nvidia-smi",
        "vendor": "nvidia",
        "device_kind": "physical",
        "index": "0",
        "uuid": uuid,
        "name": "NVIDIA A100-SXM4-80GB",
        "utilization_gpu": util,
        "utilization_memory": null,
        "memory_used_mib": memory_used_mib,
        "memory_total_mib": "81920",
        "temperature_c": "55",
        "power_draw_w": "185.5",
        "power_limit_w": "400.0"
    }))
    .unwrap()
}

/// A MIG slice row exactly as the `nvidia-smi` sampler writes it: it names
/// its physical GPU and carries no metric values.
fn sampler_mig_row(at: &str, node: &str, parent_uuid: &str, uuid: &str) -> GpuDeviceSampleRow {
    serde_json::from_value(serde_json::json!({
        "sampled_at": at,
        "node": node,
        "rank": null,
        "local_rank": null,
        "service": null,
        "collector": "nvidia-smi",
        "vendor": "nvidia",
        "device_kind": "mig",
        "parent_uuid": parent_uuid,
        "mig_gi_id": null,
        "mig_ci_id": null,
        "mig_profile": "3g.40gb",
        "index": "0:0",
        "uuid": uuid,
        "name": "NVIDIA A100-SXM4-80GB (MIG 3g.40gb)",
        "utilization_gpu": null,
        "utilization_memory": null,
        "memory_used_mib": null,
        "memory_total_mib": null,
        "temperature_c": null,
        "power_draw_w": null,
        "power_limit_w": null
    }))
    .unwrap()
}

fn coverage_window(start_rel_s: f64, end_rel_s: f64, observed_fraction: f64) -> CoverageWindow {
    CoverageWindow {
        start_unix: T0 + start_rel_s as u64,
        end_unix: T0 + end_rel_s as u64,
        start_rel_s,
        end_rel_s,
        observed_fraction,
        collector: "gpu".to_string(),
        scope: if observed_fraction > 0.0 {
            "allocation".to_string()
        } else {
            "unknown".to_string()
        },
        degraded: observed_fraction < 1.0,
        reason: (observed_fraction <= 0.0).then(|| "sampler_timeout".to_string()),
    }
}

fn input<'a>(
    gpu_rows: &'a [GpuDeviceSampleRow],
    t_end_unix: u64,
    interval_seconds: u64,
) -> RunTelemetryInput<'a> {
    RunTelemetryInput {
        gpu_rows,
        cpu_rows: &[],
        coverage_events: &[],
        t0_unix: T0,
        t_end_unix,
        interval_seconds,
        sampler_interval_seconds: Some(interval_seconds),
        coverage_ratio: None,
        declared_idle_gpu_windows: &[],
    }
}

/// A physical GPU row with the given index and UUID (`None` writes
/// `null`, as the sampler does for a value it could not read).
fn indexed_row(
    offset: u64,
    node: &str,
    index: Option<&str>,
    uuid: Option<&str>,
    util: &str,
) -> GpuDeviceSampleRow {
    let mut row = gpu_row(&iso(offset), node, uuid.unwrap_or_default(), util);
    row.index = index.map(str::to_string);
    row.uuid = uuid.map(str::to_string);
    row
}

/// Writes a 90-second single-GPU run sampled every 5 s as a tracked job
/// under `root/.hpc-compose`, with one recorded outage (+20 s to +40 s:
/// the sampler ran and saw no node) and one missed stretch (+45 s to
/// +80 s: the sampler recorded nothing at all).
fn write_run_with_an_outage_and_a_missed_stretch(root: &Path, job_id: &str) -> SubmissionRecord {
    let job_dir = root.join(".hpc-compose").join(job_id);
    let metrics_dir = job_dir.join("metrics");
    let logs_dir = job_dir.join("logs");
    for dir in [&metrics_dir, &logs_dir] {
        fs::create_dir_all(dir).unwrap();
    }
    let state = serde_json::json!({
        "state_schema_version": 1,
        "revision": 2,
        "updated_at_unix": T0 + 90,
        "backend": "slurm",
        "job_status": "completed",
        "lifecycle": "terminal",
        "job_started_at": T0,
        "job_finished_at": T0 + 90,
        "services": [{
            "service_name": "app",
            "started_at": T0,
            "finished_at": T0 + 90,
            "completed_successfully": true,
            "last_exit_code": 0
        }]
    });
    fs::write(job_dir.join("state.json"), state.to_string()).unwrap();
    let started = serde_json::json!({
        "seq": 1,
        "ts_unix": T0,
        "attempt": 0,
        "kind": "job.started"
    });
    fs::write(job_dir.join("events.jsonl"), format!("{started}\n")).unwrap();
    let meta = serde_json::json!({
        "interval_seconds": 5,
        "collectors": [{
            "name": "gpu",
            "enabled": true,
            "available": true,
            "coverage": {
                "scope": "allocation",
                "expected_nodes": 1,
                "observed_nodes": 1,
                "degraded": true,
                "notes": []
            }
        }]
    });
    fs::write(metrics_dir.join("meta.json"), meta.to_string()).unwrap();

    let mut gpu_lines = String::new();
    let mut coverage_lines = String::new();
    for step in (0..=90_u64).step_by(5) {
        if (50..=75).contains(&step) {
            continue;
        }
        let observed = !(20..=35).contains(&step);
        let coverage = serde_json::json!({
            "sampled_at": iso(step),
            "ts": T0 + step,
            "collector": "gpu",
            "scope": if observed { "allocation" } else { "unknown" },
            "expected_nodes": 1,
            "observed_nodes": u32::from(observed),
            "degraded": !observed
        });
        coverage_lines.push_str(&format!("{coverage}\n"));
        if observed {
            let row = serde_json::json!({
                "sampled_at": iso(step),
                "node": "node-01",
                "index": "0",
                "uuid": "gpu-01",
                "utilization_gpu": "85",
                "memory_used_mib": "4096",
                "memory_total_mib": "81920",
                "power_draw_w": "200.0",
                "power_limit_w": "400.0"
            });
            gpu_lines.push_str(&format!("{row}\n"));
        }
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
    fs::write(metrics_dir.join("coverage.jsonl"), coverage_lines).unwrap();

    serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "backend": "slurm",
        "kind": "main",
        "job_id": job_id,
        "submitted_at": T0,
        "compose_file": root.join("compose.yaml"),
        "submit_dir": root,
        "script_path": root.join("job.sbatch"),
        "cache_dir": root.join("cache"),
        "batch_log": logs_dir.join("batch.out"),
        "service_logs": { "app": logs_dir.join("app.log") },
        "config_snapshot_yaml": "name: headline\nservices:\n  app:\n    image: busybox\n"
    }))
    .unwrap()
}
