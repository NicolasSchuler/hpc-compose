use std::fs;

use super::super::*;
use super::{
    TEN_MINUTE_STALL_SAMPLES, sample_record, stall_run_iso, write_sampler_interval, write_stall_run,
};
use crate::job::sampler_protocol::{
    CpuSampleRow, GpuDeviceSampleRow, RecordedTelemetry, SamplerMetaFile,
};
use crate::job::telemetry::{CollectorCoverageScope, CoverageEvent};
use crate::job::{MeasuredRun, summarize_run_telemetry};

#[test]
fn telemetry_summary_integrates_transient_coverage_and_time_weighted_gpu_metrics() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9001", 1_765_100_000);
    let job_root = tmpdir.path().join(".hpc-compose/9001");
    let metrics_dir = job_root.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");

    fs::write(
        job_root.join("state.json"),
        serde_json::json!({
            "backend": "slurm",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "services": [
                {
                    "service_name": "server",
                    "started_at": 1_765_100_010u64,
                    "ready_at": 1_765_100_025u64,
                    "finished_at": 1_765_100_050u64,
                    "stop_reason": "completed_trigger"
                },
                {
                    "service_name": "client",
                    "started_at": 1_765_100_025u64,
                    "finished_at": 1_765_100_045u64,
                    "completed_successfully": true
                }
            ]
        })
        .to_string(),
    )
    .expect("state");

    // full (10s) -> partial 1/2 (10s) -> full (20s) = 35s observed, 5s uncovered
    fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765100010,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false,\"reason\":null}\n",
                "{\"ts\":1765100020,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true,\"reason\":\"GPU samples covered 1/2 allocation nodes\"}\n",
                "{\"ts\":1765100030,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false,\"reason\":null}\n",
                "{\"ts\":1765100050,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false,\"reason\":null}\n"
            ),
        )
        .expect("coverage.jsonl");

    // GPU samples at t=10 (2% idle for 15s), t=25 (80% busy for 20s), t=45 (90%)
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"utilization_gpu\":\"2\",\"memory_used_mib\":\"1024\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:05Z\",\"node\":\"n0\",\"utilization_gpu\":\"80\",\"memory_used_mib\":\"12000\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:25Z\",\"node\":\"n0\",\"utilization_gpu\":\"90\",\"memory_used_mib\":\"10000\"}\n"
            ),
        )
        .expect("gpu.jsonl");

    let summary = summarize_run_telemetry(&record).expect("summary");
    assert_eq!(summary.queue_wait_seconds, Some(10));
    assert_eq!(summary.time_to_ready_seconds, Some(15));
    assert_eq!(summary.wall_seconds, Some(40));
    assert_eq!(summary.observed_seconds, 35.0);
    assert_eq!(summary.uncovered_seconds, 5.0);
    assert_eq!(summary.coverage_ratio, Some(0.875));
    assert_eq!(summary.peak_gpu_memory_mib, Some(12000));
    assert_eq!(summary.idle_gpu_seconds, Some(15.0));
    assert!(
        summary
            .idle_gpu_basis
            .as_deref()
            .is_some_and(|b| b.contains("observed_gpu_intervals"))
    );
    let gpu = summary.gpu_util_pct.expect("gpu util");
    assert_eq!(gpu.min, Some(2.0));
    assert_eq!(gpu.max, Some(90.0));
    // time-weighted mean = (2*15 + 80*20) / 35 = 1630 / 35 = 46.57
    assert_eq!(gpu.mean, Some(46.57));
    assert_eq!(gpu.p95, Some(80.0));
    assert_eq!(gpu.sample_count, 3);
    // The GPU rows name only n0 of the two expected nodes.
    assert_eq!(
        summary.allocation_evidence,
        Some(AllocationEvidence::PartialNodeScope)
    );
}

#[test]
fn telemetry_summary_returns_none_when_no_data_exists() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9002", 0);
    assert_eq!(summarize_run_telemetry(&record), None);
}

#[test]
fn telemetry_summary_cpu_interval_weighting_uses_preceding_delta_interval() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9003", 1_765_100_000);
    let metrics_dir = tmpdir.path().join(".hpc-compose/9003/metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    // (0, null), (1, 100), (31, 0) -> 1s at 100%, 30s at 0% => mean = 100/31 = 3.23%, p95 = 0.0%
    fs::write(
        metrics_dir.join("cpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"cpu_util_pct\":null}\n",
            "{\"sampled_at\":\"2025-12-07T07:46:41Z\",\"node\":\"n0\",\"cpu_util_pct\":100.0}\n",
            "{\"sampled_at\":\"2025-12-07T07:47:11Z\",\"node\":\"n0\",\"cpu_util_pct\":0.0}\n"
        ),
    )
    .expect("cpu.jsonl");
    let summary = summarize_run_telemetry(&record).expect("summary");
    let cpu = summary.cpu_util_pct.expect("cpu summary");
    assert_eq!(cpu.mean, Some(3.23));
    assert_eq!(cpu.p95, Some(0.0));
    assert_eq!(cpu.min, Some(0.0));
    assert_eq!(cpu.max, Some(100.0));
    assert_eq!(cpu.sample_count, 2);
}

#[test]
fn telemetry_summary_multi_gpu_idle_seconds_sums_per_device_and_excludes_outages() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9004", 1_765_100_000);
    let metrics_dir = tmpdir.path().join(".hpc-compose/9004/metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    // 2 GPUs over [t=0, t=10]: GPU-0 at 0% (idle 10s), GPU-1 at 100% (idle 0s) => 10.0 idle GPU-s.
    // Then [t=10, t=20] is a recorded GPU outage (observed_nodes=0) so must NOT count as idle.
    // Then [t=20, t=30]: both GPUs at 0% => +20.0 idle GPU-s => total 30.0 idle GPU-s.
    fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093610,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true}\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093630,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"100\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\"}\n"
            ),
        )
        .expect("gpu.jsonl");
    let summary = summarize_run_telemetry(&record).expect("summary");
    assert_eq!(summary.idle_gpu_seconds, Some(30.0));
    // One node with one recorded outage tick: totals are lower bounds.
    assert_eq!(
        summary.allocation_evidence,
        Some(AllocationEvidence::LowerBound)
    );
}

#[test]
fn telemetry_summary_cpu_only_node_ignores_unobserved_gpu_collector_and_handles_clock_skew() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9005", 1_765_100_100);
    let job_root = tmpdir.path().join(".hpc-compose/9005");
    let metrics_dir = job_root.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    // Clock skew: started_at (100050) < submitted_at (100100) must not panic!
    fs::write(
        job_root.join("state.json"),
        r#"{"services":[{"service_name":"app","started_at":1765100050,"finished_at":1765100070}]}"#,
    )
    .expect("state");
    fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765100050,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true}\n",
                "{\"ts\":1765100070,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true}\n",
                "{\"ts\":1765100050,\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765100070,\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");
    let summary = summarize_run_telemetry(&record).expect("summary");
    assert_eq!(summary.queue_wait_seconds, None);
    assert_eq!(summary.observed_seconds, 20.0);
    assert_eq!(summary.uncovered_seconds, 0.0);
    assert_eq!(summary.coverage_ratio, Some(1.0));
    assert_eq!(
        summary.allocation_evidence,
        Some(AllocationEvidence::Complete),
        "the evidence class follows the same collector as the coverage ratio"
    );
}

#[test]
fn telemetry_summary_uses_host_captured_at_over_delayed_service_start_for_queue_wait() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9006", 1_765_100_000);
    let job_root = tmpdir.path().join(".hpc-compose/9006");
    fs::create_dir_all(&job_root).expect("job root");
    // Allocation started at +12s (host.json), stage-in took 60s, service started at +72s.
    fs::write(
        job_root.join("host.json"),
        r#"{"schema_version":1,"captured_at_unix":1765100012}"#,
    )
    .expect("host.json");
    fs::write(
        job_root.join("state.json"),
        r#"{"services":[{"service_name":"app","started_at":1765100072,"finished_at":1765100102}]}"#,
    )
    .expect("state");
    let summary = summarize_run_telemetry(&record).expect("summary");
    assert_eq!(summary.queue_wait_seconds, Some(12));
}

#[test]
fn telemetry_summary_integrates_trapezoidal_gpu_energy_excludes_outages_and_deduplicates_mig() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9007", 1_765_093_600);
    let metrics_dir = tmpdir.path().join(".hpc-compose/9007/metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");

    // Coverage: [0,10] covered, [10,20] outage (observed_nodes=0), [20,30] covered.
    fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093610,\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true,\"reason\":\"sampler_timeout\"}\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093630,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");

    // Physical board GPU-0 has power_draw_w 100 -> 200 -> 300 -> 300 W.
    // Two child MIG slices also emit synthetic power_draw_w that MUST be ignored
    // so board energy is never multiplied by MIG slice count.
    // Energy: [0,10] = 0.5*(100+200)*10 = 1500 J; [10,20] excluded (outage);
    // [20,30] = 0.5*(300+300)*10 = 3000 J => total 4500.0 J (1.25 Wh), mean 225.0 W.
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\",\"power_draw_w\":\"300.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-1\",\"utilization_gpu\":\"60\",\"memory_used_mib\":\"20000\",\"power_draw_w\":\"300.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");

    let summary = summarize_run_telemetry(&record).expect("summary");
    assert_eq!(summary.gpu_energy_joules, Some(4500.0));
    assert_eq!(summary.gpu_energy_wh, Some(1.25));
    assert_eq!(summary.gpu_power_mean_w, Some(225.0));
    let basis = summary.gpu_energy_basis.as_deref().unwrap_or_default();
    assert!(
        basis.contains("trapezoidal_power_draw_w_covered")
            && basis.contains("1 physical GPU(s)")
            && basis.contains("outage_excluded"),
        "unexpected gpu_energy_basis: {basis}"
    );
    // MIG deduplication: parent physical GPU's util/mem are skipped when child MIG slices report them.
    assert_eq!(summary.peak_gpu_memory_mib, Some(20000));
    let util = summary.gpu_util_pct.expect("gpu util");
    assert_eq!(util.mean, Some(50.0));
}

#[test]
fn gpu_energy_and_idle_break_unobserved_remote_node_across_batch_only_fallback_tick() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9902", 1_765_093_600);
    let metrics_dir = record
        .submit_dir
        .join(".hpc-compose")
        .join(&record.job_id)
        .join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        metrics_dir.join("sampler_meta.json"),
        r#"{"schema_version":1,"interval_seconds":10,"collectors":["gpu"]}"#,
    )
    .expect("sampler_meta.json");

    // 2-node job:
    // t=0: n0 + n1 observed (allocation)
    // t=10: n0 only (batch_node degraded fallback -> n1 unobserved!)
    // t=20: n0 + n1 observed (allocation)
    // t=30: n0 + n1 observed (allocation)
    //
    // Expected energy:
    // - n0 (100W continuously over 0..10..20..30 = 30s): 3000 J
    // - n1 (200W at 0, gap at 10 so [0,20] is EXCLUDED, then [20,30] = 10s): 2000 J
    // Total = 5000 J (NOT 9000 J which would erroneously integrate n1 over [0,20]!).
    // Idle GPU seconds (all samples at 1% util <= 5%):
    // - n0: 30s, n1: 10s => total 40s (NOT 60s!).
    fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
                "{\"ts\":1765093610,\"collector\":\"gpu\",\"scope\":\"batch_node\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true}\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
                "{\"ts\":1765093630,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n1\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n1\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n0\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:47:10Z\",\"node\":\"n1\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1000\",\"power_draw_w\":\"200.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");

    let summary = summarize_run_telemetry(&record).expect("summary");
    assert_eq!(summary.gpu_energy_joules, Some(5000.0));
    assert_eq!(summary.idle_gpu_seconds, Some(40.0));
    assert!(
        summary
            .gpu_energy_basis
            .as_deref()
            .unwrap_or_default()
            .contains("outage_excluded")
    );
}

#[test]
fn a_missing_tail_is_no_tail_only_when_the_job_end_and_the_last_sample_are_known() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9098", 1_765_093_590);
    let job_root = tmpdir.path().join(".hpc-compose/9098");
    let metrics_dir = job_root.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");

    // No end time anywhere: the tail is not known, not zero.
    let unknown = summarize_run_telemetry(&record).expect("summary without an end");
    assert_eq!(unknown.unobserved_tail_seconds, None);
    assert!(!unknown.unobserved_tail_known);

    // The job ends exactly at the last sample: a known tail of zero.
    fs::write(
        job_root.join("state.json"),
        serde_json::json!({
            "backend": "slurm",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "job_finished_at": 1_765_093_620u64,
            "services": [
                {
                    "service_name": "app",
                    "started_at": 1_765_093_600u64,
                    "finished_at": 1_765_093_620u64,
                    "last_exit_code": 0
                }
            ]
        })
        .to_string(),
    )
    .expect("state.json");
    let zero = summarize_run_telemetry(&record).expect("summary with an end");
    assert_eq!(zero.unobserved_tail_seconds, None);
    assert!(zero.unobserved_tail_known);

    // The flag is internal: the serialized summary is unchanged.
    let json = serde_json::to_value(&zero).expect("summary json");
    assert!(json.get("unobserved_tail_known").is_none(), "{json}");
}

#[test]
fn telemetry_summary_counts_skipped_jsonl_unobserved_tail_and_attempt_scope() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9099", 1_765_093_590);
    let job_root = tmpdir.path().join(".hpc-compose/9099");
    let attempt0 = job_root.join("attempts/0");
    let attempt1 = job_root.join("attempts/1");
    let metrics_dir = attempt1.join("metrics");
    fs::create_dir_all(&attempt0).expect("attempt0");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        attempt1.join("state.json"),
        serde_json::json!({
            "backend": "slurm",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "attempt": 1,
            "is_resume": true,
            "job_finished_at": 1_765_093_635u64,
            "services": [
                {
                    "service_name": "app",
                    "started_at": 1_765_093_600u64,
                    "ready_at": 1_765_093_605u64,
                    "finished_at": 1_765_093_622u64,
                    "last_exit_code": 0
                }
            ]
        })
        .to_string(),
    )
    .expect("state.json");
    fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{corrupt-coverage-line\n",
                "{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
            ),
        )
        .expect("coverage.jsonl");
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"power_draw_w\":\"200.0\"}\n",
                "not-json-at-all\n",
                "{\"sampled_at\":\"2025-12-07T07:47:00Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"power_draw_w\":\"200.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");
    fs::write(metrics_dir.join("cpu.jsonl"), "broken-cpu-row\n").expect("cpu.jsonl");

    let summary = summarize_run_telemetry(&record).expect("summary");
    assert_eq!(summary.parsed_jsonl_lines, 4);
    assert_eq!(summary.skipped_jsonl_lines, 3);
    assert_eq!(summary.wall_seconds, Some(35));
    assert_eq!(summary.unobserved_tail_seconds, Some(15));
    assert!(summary.unobserved_tail_known);
    assert_eq!(summary.summarized_attempt, Some(2));
    assert_eq!(summary.total_attempts, Some(2));
    assert_eq!(
        summary.attempt_scope.as_deref(),
        Some("attempt 2 of 2 only")
    );
}

#[test]
fn unobserved_tail_legacy_stall_exact_coverage_ratio_and_mig_fractional_ts() {
    // 1. 100 s run with only 0 s & 5 s healthy ticks MUST classify as LowerBound, not Complete.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let rec_tail = write_stall_run(
        tmpdir.path(),
        "9201",
        &[(0, "n0", "GPU-0", 80, 200.0), (5, "n0", "GPU-0", 80, 200.0)],
        &[(0, 1, 1, false), (5, 1, 1, false)],
        100,
    );
    write_sampler_interval(&rec_tail, 5);
    let tail_summary = summarize_run_telemetry(&rec_tail).expect("tail summary");
    assert_eq!(tail_summary.unobserved_tail_seconds, Some(95));
    assert_eq!(tail_summary.observed_seconds, 5.0);
    assert_eq!(tail_summary.uncovered_seconds, 95.0);
    assert_eq!(
        tail_summary.allocation_evidence,
        Some(AllocationEvidence::LowerBound)
    );

    // 2. Legacy archive without coverage.jsonl applies stall cap and sets LowerBound.
    let rec_legacy = write_stall_run(tmpdir.path(), "9202", &TEN_MINUTE_STALL_SAMPLES, &[], 620);
    fs::remove_file(
        tmpdir
            .path()
            .join(".hpc-compose/9202/metrics/coverage.jsonl"),
    )
    .expect("remove coverage.jsonl");
    write_sampler_interval(&rec_legacy, 5);
    let legacy_summary = summarize_run_telemetry(&rec_legacy).expect("legacy summary");
    assert_eq!(legacy_summary.observed_seconds, 25.0);
    assert_eq!(legacy_summary.uncovered_seconds, 595.0);
    assert_eq!(
        legacy_summary.allocation_evidence,
        Some(AllocationEvidence::LowerBound)
    );

    // 3. Preserve the measured ratio. Only the displayed percentage is capped.
    let rec_cap = write_stall_run(
        tmpdir.path(),
        "9203",
        &[
            (0, "n0", "GPU-0", 50, 100.0),
            (500, "n0", "GPU-0", 50, 100.0),
            (999, "n0", "GPU-0", 50, 100.0),
        ],
        &[(0, 1, 1, false), (500, 1, 1, false), (999, 1, 1, false)],
        1000,
    );
    let cap_summary = summarize_run_telemetry(&rec_cap).expect("cap summary");
    assert_eq!(cap_summary.observed_seconds, 999.0);
    assert_eq!(cap_summary.uncovered_seconds, 1.0);
    assert_eq!(cap_summary.coverage_ratio, Some(0.999));
    let mut no_ev_summary = cap_summary.clone();
    no_ev_summary.allocation_evidence = None;
    no_ev_summary.coverage_ratio = Some(1.0);
    assert_eq!(
        allocation_totals_evidence(Some(&no_ev_summary), true),
        (
            AllocationEvidence::LowerBound,
            AllocationEvidence::LowerBound
        )
    );
    assert_eq!(format_uptime_pct_floor(100.0, 0.0), 100.0);
    assert_eq!(format_uptime_pct_floor(100.0, 1.0), 99.9);
    assert_eq!(format_uptime_pct_floor(99.96, 1.0), 99.9);
    assert_eq!(format_uptime_pct_floor(0.29 * 100.0, 5.0), 29.0);
    assert_eq!(format_uptime_pct_floor(f64::NAN, 0.0), 0.0);

    // 4. MIG parent dedup normalizes `:00Z` vs `:00.000Z` to identical Unix seconds.
    let rec_mig = sample_record(tmpdir.path(), "9204", 1_765_093_600);
    let mig_metrics = tmpdir.path().join(".hpc-compose/9204/metrics");
    fs::create_dir_all(&mig_metrics).expect("mig metrics");
    fs::write(
            mig_metrics.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T07:46:40Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:40.000Z\",\"node\":\"n0\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50.000Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"99\",\"memory_used_mib\":\"80000\"}\n",
                "{\"sampled_at\":\"2025-12-07T07:46:50Z\",\"node\":\"n0\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-0\",\"uuid\":\"MIG-0\",\"utilization_gpu\":\"40\",\"memory_used_mib\":\"10000\"}\n"
            ),
        )
        .expect("mig gpu.jsonl");
    let mig_summary = summarize_run_telemetry(&rec_mig).expect("mig summary");
    assert_eq!(mig_summary.peak_gpu_memory_mib, Some(10000));
    assert_eq!(mig_summary.gpu_util_pct.expect("util").mean, Some(40.0));
}

#[test]
fn windowed_summary_clips_straddling_intervals_wall_seconds_and_tail() {
    const START: u64 = 1_765_100_000;
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_stall_run(
        tmpdir.path(),
        "9205",
        &[
            (0, "n0", "GPU-0", 10, 100.0),
            (10, "n0", "GPU-0", 80, 200.0),
            (20, "n0", "GPU-0", 90, 200.0),
        ],
        &[(0, 1, 1, false), (10, 1, 1, false), (20, 1, 1, false)],
        30,
    );
    // meta.json has last_sampled_at outside the requested [START+5, START+15] window.
    fs::write(
        tmpdir.path().join(".hpc-compose/9205/metrics/meta.json"),
        serde_json::json!({
            "interval_seconds": 10,
            "collectors": [{
                "name": "gpu",
                "enabled": true,
                "available": true,
                "last_sampled_at": stall_run_iso(20)
            }]
        })
        .to_string(),
    )
    .expect("meta.json");

    // Window [5, 15] straddles [0, 10] and [10, 20], ends BEFORE job_end (30).
    let mid = MeasuredRun::load(&record, true, None, false, Some((START + 5, START + 15)))
        .summary
        .expect("mid window");
    assert_eq!(mid.wall_seconds, Some(10));
    assert_eq!(mid.observed_seconds, 10.0);
    assert_eq!(mid.uncovered_seconds, 0.0);
    assert_eq!(mid.coverage_ratio, Some(1.0));
    assert_eq!(mid.unobserved_tail_seconds, None);
    assert!(!mid.unobserved_tail_known);
    // Straddling GPU util: 5 s at 10% + 5 s at 80% => mean 45.0%.
    assert_eq!(mid.gpu_util_pct.expect("gpu util").mean, Some(45.0));
    // Straddling energy: [5,10] linearly 150->200 W (875 J) + [10,15] 200 W (1000 J) = 1875 J.
    assert_eq!(mid.gpu_energy_joules, Some(1875.0));
    assert_eq!(mid.allocation_evidence, Some(AllocationEvidence::Complete));

    // Window [15, 35] covers job_end (30): wall clips to [15, 30] = 15 s,
    // last_observed_ts = 20, effective end = 30 => unobserved_tail = 10 s.
    let tail = MeasuredRun::load(&record, true, None, false, Some((START + 15, START + 35)))
        .summary
        .expect("tail window");
    assert_eq!(tail.wall_seconds, Some(15));
    assert_eq!(tail.unobserved_tail_seconds, Some(10));
    assert!(tail.unobserved_tail_known);
    assert_eq!(tail.observed_seconds, 5.0);
    assert_eq!(tail.uncovered_seconds, 10.0);
}

#[test]
fn energy_integrated_seconds_and_power_denominator_note_flag_interior_gaps_and_parse_unit_suffixes()
{
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_stall_run(tmpdir.path(), "9206", &[], &[], 10);
    let meta: SamplerMetaFile = serde_json::from_str(
            r#"{"sampler_protocol":1,"interval_seconds":10,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
        )
        .expect("meta");

    // Unit-suffixed GPU rows ("85 %", "4096 MiB", "200.0 W") and "[N/A]"
    // parse cleanly, and a gapless run needs no denominator note.
    let clean = RecordedTelemetry::from_lines(
            Some(meta.clone()),
            &[
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"85 %","memory_used_mib":"4096 MiB","memory_total_mib":"81920 MiB","power_draw_w":"200.0 W"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"85 %","memory_used_mib":"4096 MiB","memory_total_mib":"81920 MiB","power_draw_w":"200.0 W"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"[N/A]","memory_used_mib":"n/a","power_draw_w":"[N/A]"}"#.to_string(),
            ],
            &[],
            &[],
        );
    let clean_view = TelemetryView::new(&clean, None);
    let clean_summary =
        summarize_observations(&record, None, None, (None, None), None, &clean_view, None)
            .summary
            .expect("clean summary");
    assert_eq!(
        clean_summary.gpu_util_pct.as_ref().and_then(|d| d.mean),
        Some(85.0)
    );
    assert_eq!(clean_summary.gpu_energy_joules, Some(2000.0));
    assert_eq!(clean_summary.gpu_energy_integrated_seconds(), Some(10.0));
    assert_eq!(clean_summary.power_denominator_note(), None);

    // Explicit interior outage at 10:00:20 (`observed_nodes: 0`) splits the
    // sample pair (10:00:10, 10:00:30), so trapezoidal power integrates
    // [0, 10] + [30, 40] = 20s while coverage credits [0, 10] + [10, 20] + [30, 40] = 30s.
    let gapped = RecordedTelemetry::from_lines(
            Some(meta),
            &[
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:30Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:40Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
            ],
            &[],
            &[
                r#"{"ts":1775815200,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815210,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815220,"collector":"gpu","scope":"unknown","expected_nodes":1,"observed_nodes":0,"degraded":true,"reason":"sampler_timeout"}"#.to_string(),
                r#"{"ts":1775815230,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815240,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
            ],
        );
    let gapped_view = TelemetryView::new(&gapped, None);
    let gapped_summary =
        summarize_observations(&record, None, None, (None, None), None, &gapped_view, None)
            .summary
            .expect("gapped summary");
    assert_eq!(gapped_summary.observed_seconds, 30.0);
    assert_eq!(gapped_summary.gpu_energy_integrated_seconds(), Some(20.0));
    let note = gapped_summary
        .power_denominator_note()
        .expect("expected denominator note when integrated < observed");
    assert!(note.contains("20s") && note.contains("30s"), "{note}");
}

#[test]
fn multi_gpu_summary_tracks_peak_fleet_memory_and_compares_paired_wall_seconds_not_gpu_seconds() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_stall_run(tmpdir.path(), "9207", &[], &[], 10);
    let meta: SamplerMetaFile = serde_json::from_str(
            r#"{"sampler_protocol":1,"interval_seconds":10,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
        )
        .expect("meta");

    // Gapless 4-GPU run for 20s wall: 4 * 20s = 80 GPU-seconds, 20s paired wall-seconds.
    // GPU 0..3 hold 10000, 12000, 15000, 20000 MiB at tick 1 -> single-GPU peak 20000, fleet peak 57000.
    let clean_multi = RecordedTelemetry::from_lines(
            Some(meta.clone()),
            &[
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","memory_used_mib":"10000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","memory_used_mib":"12000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"2","uuid":"GPU-2","utilization_gpu":"80","memory_used_mib":"15000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"3","uuid":"GPU-3","utilization_gpu":"80","memory_used_mib":"20000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","memory_used_mib":"8000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","memory_used_mib":"8000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"2","uuid":"GPU-2","utilization_gpu":"80","memory_used_mib":"8000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"3","uuid":"GPU-3","utilization_gpu":"80","memory_used_mib":"8000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:20Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","memory_used_mib":"5000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:20Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","memory_used_mib":"5000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:20Z","node":"n0","index":"2","uuid":"GPU-2","utilization_gpu":"80","memory_used_mib":"5000","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:20Z","node":"n0","index":"3","uuid":"GPU-3","utilization_gpu":"80","memory_used_mib":"5000","power_draw_w":"200.0"}"#.to_string(),
            ],
            &[],
            &[],
        );
    let view = TelemetryView::new(&clean_multi, None);
    let summary = summarize_observations(&record, None, None, (None, None), None, &view, None)
        .summary
        .expect("summary");
    assert_eq!(summary.peak_gpu_memory_mib, Some(20_000));
    assert_eq!(summary.peak_fleet_gpu_memory_mib, Some(57_000));
    assert_eq!(summary.observed_seconds, 20.0);
    assert_eq!(summary.gpu_energy_integrated_seconds(), Some(80.0));
    assert_eq!(summary.gpu_power_paired_wall_seconds, Some(20.0));
    assert_eq!(
        summary.power_denominator_note(),
        None,
        "gapless multi-GPU run must not emit a bogus GPU-seconds vs wall-seconds note"
    );

    // Gapped 2-GPU run: 30s wall observed, 20s paired wall (40 GPU-seconds!).
    // Must STILL emit the gap note (comparing 20s paired wall vs 30s observed wall).
    let gapped_multi = RecordedTelemetry::from_lines(
            Some(meta),
            &[
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:10Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:30Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:30Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:40Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
                r#"{"sampled_at":"2026-04-10T10:00:40Z","node":"n0","index":"1","uuid":"GPU-1","utilization_gpu":"80","power_draw_w":"200.0"}"#.to_string(),
            ],
            &[],
            &[
                r#"{"ts":1775815200,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815210,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815220,"collector":"gpu","scope":"unknown","expected_nodes":1,"observed_nodes":0,"degraded":true,"reason":"sampler_timeout"}"#.to_string(),
                r#"{"ts":1775815230,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
                r#"{"ts":1775815240,"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}"#.to_string(),
            ],
        );
    let gapped_view = TelemetryView::new(&gapped_multi, None);
    let gapped_summary =
        summarize_observations(&record, None, None, (None, None), None, &gapped_view, None)
            .summary
            .expect("gapped multi summary");
    assert_eq!(gapped_summary.observed_seconds, 30.0);
    assert_eq!(gapped_summary.gpu_power_paired_wall_seconds, Some(20.0));
    let note = gapped_summary
        .power_denominator_note()
        .expect("gapped multi-GPU run must report paired wall-seconds shortfall");
    assert!(note.contains("20s") && note.contains("30s"), "{note}");
}

#[test]
fn primary_collector_sample_count_uses_min_per_node_on_staggered_multinode_runs() {
    // 4 nodes × 8 staggered timestamps = 32 global distinct timestamps,
    // but each node only recorded 8 samples (< 11 -> undersampled).
    let mut staggered_gpu = Vec::new();
    for node_idx in 0..4_u64 {
        for tick in 0..8_u64 {
            let offset = tick * 30 + node_idx;
            let ts = format!("2026-04-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
            staggered_gpu.push(
                serde_json::from_value::<GpuDeviceSampleRow>(serde_json::json!({
                    "sampled_at": ts,
                    "node": format!("gpu-{node_idx:02}"),
                    "index": "0",
                    "uuid": format!("GPU-{node_idx}"),
                    "utilization_gpu": "80",
                    "power_draw_w": "200.0"
                }))
                .expect("gpu row"),
            );
        }
    }
    assert_eq!(primary_collector_sample_count(&staggered_gpu, &[]), 8);
    assert!(is_undersampled_for_energy(8, 30, Some(240)));

    // Asymmetric per-node counts take the conservative minimum (5 on gpu-01 vs 12 on gpu-00).
    let mut asymmetric_gpu = Vec::new();
    for tick in 0..12_u64 {
        let ts = format!(
            "2026-04-10T10:{:02}:{:02}Z",
            (tick * 5) / 60,
            (tick * 5) % 60
        );
        asymmetric_gpu.push(
            serde_json::from_value::<GpuDeviceSampleRow>(serde_json::json!({
                "sampled_at": ts,
                "node": "gpu-00",
                "index": "0",
                "utilization_gpu": "70"
            }))
            .expect("gpu-00 row"),
        );
        if tick < 5 {
            asymmetric_gpu.push(
                serde_json::from_value::<GpuDeviceSampleRow>(serde_json::json!({
                    "sampled_at": ts,
                    "node": "gpu-01",
                    "index": "0",
                    "utilization_gpu": "70"
                }))
                .expect("gpu-01 row"),
            );
        }
    }
    assert_eq!(primary_collector_sample_count(&asymmetric_gpu, &[]), 5);

    // Legacy rows without non-empty node names fall back to global distinct count.
    let nameless_gpu: Vec<GpuDeviceSampleRow> = (0..6_u64)
        .map(|tick| {
            let ts = format!("2026-04-10T10:00:{:02}Z", tick * 5);
            serde_json::from_value(serde_json::json!({
                "sampled_at": ts,
                "node": if tick % 2 == 0 { None } else { Some("   ") },
                "index": "0",
                "utilization_gpu": "50"
            }))
            .expect("nameless gpu row")
        })
        .collect();
    assert_eq!(primary_collector_sample_count(&nameless_gpu, &[]), 6);

    // CPU-only fallback also uses minimum per-node distinct timestamps.
    let mut staggered_cpu = Vec::new();
    for node_idx in 0..4_u64 {
        for tick in 0..8_u64 {
            let offset = tick * 30 + node_idx;
            let ts = format!("2026-04-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
            staggered_cpu.push(
                serde_json::from_value::<CpuSampleRow>(serde_json::json!({
                    "sampled_at": ts,
                    "node": format!("cpu-{node_idx:02}"),
                    "cpu_util_pct": 42.0
                }))
                .expect("cpu row"),
            );
        }
    }
    assert_eq!(primary_collector_sample_count(&[], &staggered_cpu), 8);
}

#[test]
fn shared_coverage_fraction_quantile_and_stall_helpers_cover_boundary_cases() {
    let full = CoverageEvent {
        ts: 100,
        collector: "gpu".into(),
        scope: CollectorCoverageScope::Allocation,
        expected_nodes: 4,
        observed_nodes: 4,
        degraded: false,
        reason: None,
    };
    assert_eq!(coverage_event_observed_fraction(&full), 1.0);

    let partial = CoverageEvent {
        observed_nodes: 2,
        degraded: true,
        ..full.clone()
    };
    assert_eq!(coverage_event_observed_fraction(&partial), 0.5);

    let unknown_scope = CoverageEvent {
        scope: CollectorCoverageScope::Unknown,
        observed_nodes: 2,
        degraded: true,
        ..full.clone()
    };
    assert_eq!(coverage_event_observed_fraction(&unknown_scope), 0.0);

    let zero_nodes = CoverageEvent {
        observed_nodes: 0,
        degraded: true,
        ..full
    };
    assert_eq!(coverage_event_observed_fraction(&zero_nodes), 0.0);

    assert_eq!(time_weighted_quantile(&[], 0.95), None);
    assert_eq!(
        time_weighted_quantile(&[(10.0, 0.0), (20.0, -5.0)], 0.5),
        None
    );
    let pairs = [(80.0, 10.0), (20.0, 80.0), (95.0, 10.0)];
    assert_eq!(time_weighted_quantile(&pairs, 0.50), Some(20.0));
    assert_eq!(time_weighted_quantile(&pairs, 0.85), Some(80.0));
    assert_eq!(time_weighted_quantile(&pairs, 0.95), Some(95.0));

    assert_eq!(credited_stretch_f64(0.0, 5.0), 0.0);
    assert_eq!(credited_stretch_f64(-3.0, 5.0), 0.0);
    assert_eq!(credited_stretch_f64(10.0, 5.0), 10.0);
    assert_eq!(credited_stretch_f64(10.01, 5.0), 5.0);
    assert_eq!(credited_stretch_f64(600.0, 5.0), 5.0);
    assert_eq!(credited_stretch_f64(600.0, 0.0), 600.0);
}
