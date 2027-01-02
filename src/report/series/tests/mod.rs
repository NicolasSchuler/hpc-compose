mod core_verdict;
mod live_redaction_and_rss;
mod logs_heatmap;

use std::fs;
use std::path::Path;

use crate::insight::run_telemetry::DeviceSeries;

use super::super::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};
use super::load_single_run_model_from_archive_with_options;
use super::logs::LogWindow;
use super::model::{ReportServiceLane, ServiceLaneStatus, SingleRunReportModel};

pub(super) fn load_fixture(
    run: &FixtureRun,
    label: &str,
) -> (tempfile::TempDir, SingleRunReportModel) {
    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), run);
    let model = load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some(&run.job_id),
        label,
        false,
    )
    .unwrap();
    (tmp, model)
}

pub(super) fn lane(
    service: &str,
    status: ServiceLaneStatus,
    exit_code: Option<i32>,
) -> ReportServiceLane {
    ReportServiceLane {
        service: service.to_string(),
        status,
        start_rel_s: 0.0,
        ready_rel_s: None,
        end_rel_s: 60.0,
        exit_code,
        restart_count: 0,
        readiness_probe: Some(true),
    }
}

/// Rewrites the runtime state of a written fixture job: the supervisor
/// started at +0 s, the first service at +3 s, and the job ended at
/// `job_finished_offset` (still running when `None`).
pub(super) fn rewrite_state_with_a_late_first_service(
    root: &Path,
    job_id: &str,
    job_finished_offset: Option<u64>,
) {
    let finished = job_finished_offset.map(|offset| FIXTURE_T0 + offset);
    let state = serde_json::json!({
        "state_schema_version": 1,
        "revision": 2,
        "updated_at_unix": FIXTURE_T0 + 60,
        "backend": "slurm",
        "job_status": if finished.is_some() { "completed" } else { "running" },
        "job_started_at": FIXTURE_T0,
        "job_finished_at": finished,
        "services": [
            {
                "service_name": "api",
                "started_at": FIXTURE_T0 + 3,
                "ready_at": FIXTURE_T0 + 5,
                "finished_at": finished.map(|end| end - 2),
                "healthy": true
            },
            {
                "service_name": "app",
                "started_at": FIXTURE_T0 + 5,
                "finished_at": finished.map(|end| end - 1),
                "healthy": true
            }
        ]
    });
    fs::write(
        root.join(".hpc-compose").join(job_id).join("state.json"),
        state.to_string(),
    )
    .unwrap();
}

/// Rewrites the telemetry of a written fixture job as a two-node run of
/// one GPU per node, sampled every 5 s for 60 s, in which `node-02` did
/// not report from +20 s through +30 s.
pub(super) fn rewrite_as_two_node_run_with_one_node_missing(root: &Path, job_id: &str) {
    let metrics_dir = root.join(".hpc-compose").join(job_id).join("metrics");
    let iso = |offset: u64| {
        let total = 20 + offset;
        format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60)
    };
    let mut gpu_lines = String::new();
    let mut coverage_lines = String::new();
    for step in (0..=60_u64).step_by(5) {
        let node_two_missing = (20..=30).contains(&step);
        let observed = if node_two_missing { 1 } else { 2 };
        coverage_lines.push_str(&format!(
            "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\
             \"observed_nodes\":{observed},\"degraded\":{node_two_missing}}}\n",
            FIXTURE_T0 + step
        ));
        for (node, uuid) in [("node-01", "gpu-01"), ("node-02", "gpu-02")] {
            if node == "node-02" && node_two_missing {
                continue;
            }
            gpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{}\",\"node\":\"{node}\",\"index\":\"0\",\"uuid\":\"{uuid}\",\
                 \"utilization_gpu\":\"80\",\"memory_used_mib\":\"4096\",\
                 \"memory_total_mib\":\"81920\",\"power_draw_w\":\"200.0\",\
                 \"power_limit_w\":\"400.0\"}}\n",
                iso(step)
            ));
        }
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
    fs::write(metrics_dir.join("coverage.jsonl"), coverage_lines).unwrap();
}

/// The excerpt lines around `offset` of a log held whole in memory.
pub(super) fn whole_lines_around(bytes: &[u8], offset: usize) -> Vec<String> {
    LogWindow::whole(bytes).whole_lines_around(offset as u64)
}

/// A device series of node `n`, keyed by `device` and named by `index`.
pub(super) fn indexed_series(device: &str, index: u64, samples: &[(u64, f64)]) -> DeviceSeries {
    DeviceSeries {
        node: "n".to_string(),
        device: device.to_string(),
        name: format!("GPU {index}"),
        index: Some(index),
        samples: samples.to_vec(),
    }
}
