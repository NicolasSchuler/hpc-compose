use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::job::model::{
    SUBMISSION_SCHEMA_VERSION, SubmissionBackend, SubmissionKind, SubmissionRecord,
};
use crate::job::record::write_submission_record;
use crate::job::sampler_protocol::{GpuDeviceSampleRow, SamplerMetaFile};
use crate::job::telemetry::{CollectorCoverageScope, CoverageEvent};

mod evidence;
mod integration;
mod stalls;

fn sample_record(tmpdir: &Path, job_id: &str, submitted_at: u64) -> SubmissionRecord {
    let compose = tmpdir.join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
    let record = SubmissionRecord {
        schema_version: SUBMISSION_SCHEMA_VERSION,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: job_id.into(),
        submitted_at,
        compose_file: compose,
        overlay_files: Vec::new(),
        submit_dir: tmpdir.to_path_buf(),
        script_path: tmpdir.join("job.sbatch"),
        cache_dir: tmpdir.join("cache"),
        runtime_root: None,
        batch_log: tmpdir.join(format!("hpc-compose-{job_id}.out")),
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
    };
    write_submission_record(&record).expect("write record");
    record
}

fn coverage_tick(
    collector: &str,
    scope: CollectorCoverageScope,
    expected_nodes: u32,
    observed_nodes: u32,
    degraded: bool,
) -> CoverageEvent {
    CoverageEvent {
        ts: 1_765_100_000,
        collector: collector.into(),
        scope,
        expected_nodes,
        observed_nodes,
        degraded,
        reason: None,
    }
}

fn gpu_rows_on(nodes: &[&str]) -> Vec<GpuDeviceSampleRow> {
    nodes
        .iter()
        .map(|node| {
            serde_json::from_value(serde_json::json!({
                "sampled_at": "2025-12-07T07:46:40Z",
                "node": node,
                "utilization_gpu": "0"
            }))
            .expect("gpu row")
        })
        .collect()
}

fn unnamed_gpu_rows(count: usize) -> Vec<GpuDeviceSampleRow> {
    (0..count)
        .map(|_| {
            serde_json::from_value(serde_json::json!({
                "sampled_at": "2025-12-07T07:46:40Z",
                "utilization_gpu": "0"
            }))
            .expect("gpu row without a node name")
        })
        .collect()
}

fn complete_gpu_tick(ts: u64) -> CoverageEvent {
    CoverageEvent {
        ts,
        ..coverage_tick("gpu", CollectorCoverageScope::Allocation, 1, 1, false)
    }
}

fn sampler_meta(interval_seconds: u64) -> SamplerMetaFile {
    serde_json::from_value(serde_json::json!({
        "interval_seconds": interval_seconds,
        "collectors": []
    }))
    .expect("sampler meta")
}

/// `sampled_at` of a sample `offset` seconds after the stall runs start
/// (2025-12-07T09:33:20Z, Unix 1 765 100 000).
fn stall_run_iso(offset: u64) -> String {
    let total = 20 + offset;
    format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60)
}

/// Writes one run for the stall tests and returns its record: `samples`
/// are `(offset, node, device, util %, board W)`, `ticks` are `(offset,
/// expected nodes, observed nodes, degraded)` GPU coverage events, offsets
/// in seconds after the start, and one service ran for `wall_seconds`.
/// No `meta.json` is written, see [`write_sampler_interval`].
fn write_stall_run(
    tmpdir: &Path,
    job_id: &str,
    samples: &[(u64, &str, &str, u32, f64)],
    ticks: &[(u64, u32, u32, bool)],
    wall_seconds: u64,
) -> SubmissionRecord {
    const START: u64 = 1_765_100_000;
    let record = sample_record(tmpdir, job_id, START);
    let job_root = tmpdir.join(".hpc-compose").join(job_id);
    let metrics_dir = job_root.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        job_root.join("state.json"),
        serde_json::json!({
            "backend": "slurm",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "services": [{
                "service_name": "app",
                "started_at": START,
                "finished_at": START + wall_seconds,
                "completed_successfully": true
            }]
        })
        .to_string(),
    )
    .expect("state");
    let coverage: String = ticks
        .iter()
        .map(|&(offset, expected, observed, degraded)| {
            format!(
                "{}\n",
                serde_json::json!({
                    "ts": START + offset,
                    "collector": "gpu",
                    "scope": "allocation",
                    "expected_nodes": expected,
                    "observed_nodes": observed,
                    "degraded": degraded
                })
            )
        })
        .collect();
    fs::write(metrics_dir.join("coverage.jsonl"), coverage).expect("coverage.jsonl");
    let gpu: String = samples
        .iter()
        .map(|&(offset, node, device, util, power)| {
            format!(
                "{}\n",
                serde_json::json!({
                    "sampled_at": stall_run_iso(offset),
                    "node": node,
                    "vendor": "nvidia",
                    "device_kind": "physical",
                    "uuid": device,
                    "utilization_gpu": util.to_string(),
                    "memory_used_mib": "1000",
                    "power_draw_w": format!("{power:.1}")
                })
            )
        })
        .collect();
    fs::write(metrics_dir.join("gpu.jsonl"), gpu).expect("gpu.jsonl");
    record
}

/// Records the sampler interval of a run written by [`write_stall_run`].
fn write_sampler_interval(record: &SubmissionRecord, interval_seconds: u64) {
    fs::write(
        record
            .submit_dir
            .join(".hpc-compose")
            .join(&record.job_id)
            .join("metrics/meta.json"),
        serde_json::json!({ "interval_seconds": interval_seconds, "collectors": [] }).to_string(),
    )
    .expect("meta.json");
}

/// One GPU on one node, sampled every 5 s, silent between +10 s and
/// +610 s; every tick that exists is complete. Idle (2 %) before the
/// stall, busy (90 %) after it.
const TEN_MINUTE_STALL_SAMPLES: [(u64, &str, &str, u32, f64); 6] = [
    (0, "n0", "GPU-0", 2, 100.0),
    (5, "n0", "GPU-0", 2, 120.0),
    (10, "n0", "GPU-0", 2, 200.0),
    (610, "n0", "GPU-0", 90, 400.0),
    (615, "n0", "GPU-0", 90, 300.0),
    (620, "n0", "GPU-0", 90, 300.0),
];
const TEN_MINUTE_STALL_TICKS: [(u64, u32, u32, bool); 6] = [
    (0, 1, 1, false),
    (5, 1, 1, false),
    (10, 1, 1, false),
    (610, 1, 1, false),
    (615, 1, 1, false),
    (620, 1, 1, false),
];

fn one_stalled_node_samples() -> Vec<(u64, &'static str, &'static str, u32, f64)> {
    let mut samples: Vec<_> = (0..=12u64)
        .map(|step| (step * 5, "n0", "GPU-0", 50, 100.0))
        .collect();
    samples.extend([
        (0, "n1", "GPU-1", 3, 200.0),
        (5, "n1", "GPU-1", 3, 200.0),
        (10, "n1", "GPU-1", 3, 240.0),
        (50, "n1", "GPU-1", 80, 400.0),
        (55, "n1", "GPU-1", 80, 400.0),
        (60, "n1", "GPU-1", 80, 400.0),
    ]);
    samples
}
