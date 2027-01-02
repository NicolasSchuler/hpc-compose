mod factors_and_tolerances;
mod overlay_and_experiments;
mod verdict_and_stats;

use std::fs;
use std::path::Path;

use crate::job::{AllocationEvidence, JobMatrixRow};

use super::super::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};
use super::experiments::analyze_selection;
use super::model::{
    CollectorMeasurementEvidence, FactorHint, RunInclusionStatus, RunMeasurementEvidence,
    SelectionAnalysis,
};

pub(super) fn clean_evidence() -> RunMeasurementEvidence {
    RunMeasurementEvidence {
        telemetry_uptime_ratio: Some(1.0),
        wall_seconds: Some(1000),
        sampler_interval_seconds: Some(5),
        sample_count: Some(200),
        unobserved_tail_seconds: Some(0),
        parsed_jsonl_lines: Some(2000),
        skipped_jsonl_lines: Some(0),
        collectors: vec![collector("gpu", 1, 1, false, Some(0))],
    }
}

pub(super) fn collector(
    name: &str,
    expected: u32,
    observed: u32,
    degraded: bool,
    ticks: Option<u64>,
) -> CollectorMeasurementEvidence {
    CollectorMeasurementEvidence {
        collector: name.to_string(),
        scope: "allocation".to_string(),
        expected_nodes: expected,
        observed_nodes: observed,
        degraded,
        degraded_ticks: ticks,
    }
}

pub(super) fn mk_inc(job_id: &str, cov: f64, wh: f64, included: bool) -> RunInclusionStatus {
    RunInclusionStatus {
        job_id: job_id.to_string(),
        factor_value: Some("tp2".to_string()),
        included_by_default: included,
        exclusion_reasons: Vec::new(),
        coverage_ratio: Some(cov),
        supports_allocation_conclusions: true,
        expected_nodes: 1,
        observed_nodes: 1,
        scheduler_state: Some("COMPLETED".to_string()),
        gpu_energy_evidence: AllocationEvidence::Complete,
        idle_gpu_evidence: AllocationEvidence::Complete,
        gpu_energy_wh: Some(wh),
        gpu_util_mean_pct: Some(80.0),
        idle_gpu_seconds: Some(5.0),
        wall_seconds: Some(100.0),
        time_to_ready_s: Some(10.0),
        peak_vram_gib: Some(4.0),
        evidence: RunMeasurementEvidence {
            telemetry_uptime_ratio: Some(cov),
            ..clean_evidence()
        },
    }
}

/// Included (or excluded) run at `level` with the given wall time.
pub(super) fn level_run(
    job_id: &str,
    level: &str,
    wall: f64,
    included: bool,
) -> RunInclusionStatus {
    RunInclusionStatus {
        factor_value: Some(level.to_string()),
        wall_seconds: Some(wall),
        gpu_energy_wh: Some(wall / 10.0),
        gpu_util_mean_pct: Some(80.0),
        ..mk_inc(job_id, 1.0, 0.0, included)
    }
}

pub(super) fn matrix_row(section: &str, path: &str, values: &[Option<&str>]) -> JobMatrixRow {
    JobMatrixRow {
        section: section.to_string(),
        path: path.to_string(),
        values: values.iter().map(|v| v.map(str::to_string)).collect(),
    }
}

/// Two config settings that differ, as `--factor` hints.
pub(super) fn two_candidates() -> FactorHint<'static> {
    static PATHS: std::sync::LazyLock<[String; 2]> = std::sync::LazyLock::new(|| {
        [
            "services.app.environment.TP".to_string(),
            "services.app.image".to_string(),
        ]
    });
    FactorHint {
        candidates: PATHS.as_slice(),
        rejected: None,
        has_redacted_snapshots: false,
        script_sha256_differs: false,
    }
}

/// Analysis of the runs counted by default.
pub(super) fn analyze(
    factor: Option<&str>,
    inclusions: &[RunInclusionStatus],
    rows: &[JobMatrixRow],
) -> SelectionAnalysis {
    let selection: Vec<bool> = inclusions.iter().map(|r| r.included_by_default).collect();
    analyze_selection(rows, factor, two_candidates(), inclusions, &selection)
}

pub(super) const TP: Option<&str> = Some("services.app.environment.TP");

/// Three runs per level whose wall times are clearly apart.
pub(super) fn separated() -> Vec<RunInclusionStatus> {
    vec![
        level_run("1", "1", 100.0, true),
        level_run("2", "1", 102.0, true),
        level_run("3", "1", 98.0, true),
        level_run("4", "2", 50.0, true),
        level_run("5", "2", 52.0, true),
        level_run("6", "2", 48.0, true),
    ]
}

/// Two runs of level 1 and one of level 2.
pub(super) fn few() -> Vec<RunInclusionStatus> {
    vec![
        level_run("1", "1", 100.0, true),
        level_run("2", "1", 104.0, true),
        level_run("3", "2", 50.0, true),
    ]
}

pub(super) fn rewrite_as_two_node_run(
    root: &Path,
    job_id: &str,
    node_two_reports: fn(u64) -> bool,
) {
    let meta = root.join(".hpc-compose");
    let record_path = meta.join("jobs").join(format!("{job_id}.json"));
    let record = fs::read_to_string(&record_path).unwrap();
    assert!(record.contains("x-slurm:\\n  complete_on"));
    fs::write(
        &record_path,
        record.replace(
            "x-slurm:\\n  complete_on",
            "x-slurm:\\n  nodes: 2\\n  complete_on",
        ),
    )
    .unwrap();
    let metrics_dir = meta.join(job_id).join("metrics");
    let iso = |offset: u64| {
        let total = 20 + offset;
        format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60)
    };
    let ever = (0..=60_u64).step_by(5).any(node_two_reports);
    let always = (0..=60_u64).step_by(5).all(node_two_reports);
    let mut gpu_lines = String::new();
    let mut coverage_lines = String::new();
    for step in (0..=60_u64).step_by(5) {
        let both = node_two_reports(step);
        coverage_lines.push_str(&format!(
            "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\
             \"observed_nodes\":{},\"degraded\":{}}}\n",
            FIXTURE_T0 + step,
            if both { 2 } else { 1 },
            !both
        ));
        for (node, uuid) in [("node-01", "gpu-01"), ("node-02", "gpu-02")] {
            if node == "node-02" && !both {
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
    let meta_json = serde_json::json!({
        "interval_seconds": 5,
        "collectors": [{
            "name": "gpu", "enabled": true, "available": true,
            "coverage": {
                "scope": "allocation",
                "expected_nodes": 2,
                "observed_nodes": if ever { 2 } else { 1 },
                "degraded": !always,
                "notes": []
            }
        }]
    });
    fs::write(metrics_dir.join("meta.json"), meta_json.to_string()).unwrap();
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
    fs::write(metrics_dir.join("coverage.jsonl"), coverage_lines).unwrap();
}

pub(super) fn write_named_runs(root: &Path, runs: &[(&str, &str, &str, f64)]) -> Vec<String> {
    for (job_id, name, tp_size, power_w) in runs {
        let mut run = FixtureRun::new(job_id);
        run.tp_size = (*tp_size).to_string();
        run.power_w = *power_w;
        write_tracked_job(root, &run);
        let path = root.join(format!(".hpc-compose/jobs/{job_id}.json"));
        let raw = fs::read_to_string(&path).unwrap();
        fs::write(&path, raw.replace("fixture-bench", name)).unwrap();
    }
    runs.iter().map(|run| run.0.to_string()).collect()
}
