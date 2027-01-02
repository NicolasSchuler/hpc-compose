use std::path::Path;

use super::recorded::compact_historical_gpu_rows;
use super::slurm::{
    parse_slurm_cpu_seconds, peak_rss_from_slurm_rows, requested_cpus_from_snapshot,
    scan_slurm_jsonl_peak_rss_with_limits, total_slurm_step_cpu_seconds,
};
use super::{
    CURRENT_SAMPLER_PROTOCOL, CpuSampleRow, DeviceKind, FleetTick, GpuDeviceSampleRow,
    GpuProcessSampleRow, MetricReading, RecordedTelemetry, SamplerMetaFile, SlurmSampleRow,
    slurm_job_cpu_utilization_series,
};

#[test]
fn sampler_wire_rows_preserve_required_and_optional_fields() {
    let meta = serde_json::from_str::<SamplerMetaFile>(
        r#"{
            "interval_seconds": 15,
            "collectors": [{
                "name": "gpu",
                "enabled": true,
                "available": true,
                "note": null,
                "last_sampled_at": "2026-08-12T12:00:00Z"
            }]
        }"#,
    )
    .expect("sampler metadata should deserialize");
    assert_eq!(meta.sampler_protocol, None);
    assert_eq!(meta.protocol_version_warning(), None);
    assert_eq!(meta.interval_seconds, 15);
    assert_eq!(meta.collectors.len(), 1);
    assert_eq!(meta.collectors[0].name, "gpu");

    let v1_meta = serde_json::from_str::<SamplerMetaFile>(
        r#"{"sampler_protocol": 1, "interval_seconds": 5, "collectors": []}"#,
    )
    .expect("v1 meta");
    assert_eq!(v1_meta.sampler_protocol, Some(CURRENT_SAMPLER_PROTOCOL));
    assert_eq!(v1_meta.protocol_version_warning(), None);

    let future_meta = serde_json::from_str::<SamplerMetaFile>(
        r#"{"sampler_protocol": 2, "interval_seconds": 5, "collectors": []}"#,
    )
    .expect("future meta");
    assert_eq!(future_meta.sampler_protocol, Some(2));
    let warning = future_meta
        .protocol_version_warning()
        .expect("warning for newer protocol");
    assert!(warning.contains("version 2") && warning.contains("supported version 1"));

    let gpu = serde_json::from_str::<GpuDeviceSampleRow>(
        r#"{"sampled_at":"2026-08-12T12:00:00Z","node":"n1","uuid":"GPU-1"}"#,
    )
    .expect("GPU device row should deserialize");
    assert_eq!(gpu.sampled_at, "2026-08-12T12:00:00Z");
    assert_eq!(gpu.node.as_deref(), Some("n1"));
    assert_eq!(gpu.uuid.as_deref(), Some("GPU-1"));

    let process = serde_json::from_str::<GpuProcessSampleRow>(
        r#"{"sampled_at":"2026-08-12T12:00:00Z","pid":"42","cgroup":"0::/job"}"#,
    )
    .expect("GPU process row should deserialize");
    assert_eq!(process.pid.as_deref(), Some("42"));
    assert_eq!(process.cgroup.as_deref(), Some("0::/job"));

    let cpu = serde_json::from_str::<CpuSampleRow>(
        r#"{"node":"n1","cpu_util_pct":37.5,"core_count":8,"loadavg_1m":2.5}"#,
    )
    .expect("CPU row should deserialize");
    assert_eq!(cpu.node.as_deref(), Some("n1"));
    assert_eq!(cpu.cpu_util_pct, Some(37.5));

    let slurm = serde_json::from_str::<SlurmSampleRow>(
        r#"{"sampled_at":"2026-08-12T12:00:00Z","step_id":"42.0","ntasks":"8"}"#,
    )
    .expect("Slurm row should deserialize");
    assert_eq!(slurm.step_id.as_deref(), Some("42.0"));
    assert_eq!(slurm.ntasks.as_deref(), Some("8"));
}

#[test]
fn sampler_wire_rows_keep_current_missing_field_semantics() {
    let gpu =
        serde_json::from_str::<GpuDeviceSampleRow>(r#"{"sampled_at":"2026-08-12T12:00:00Z"}"#)
            .expect("optional GPU fields should default to null");
    assert!(gpu.node.is_none());
    assert!(gpu.uuid.is_none());

    let process =
        serde_json::from_str::<GpuProcessSampleRow>(r#"{"sampled_at":"2026-08-12T12:00:00Z"}"#)
            .expect("optional GPU process fields should default to null");
    assert!(process.pid.is_none());
    assert!(process.cgroup.is_none());

    let cpu =
        serde_json::from_str::<CpuSampleRow>("{}").expect("all CPU fields should default to null");
    assert!(cpu.node.is_none());
    assert!(cpu.cpu_util_pct.is_none());

    assert!(serde_json::from_str::<GpuDeviceSampleRow>("{}").is_err());
    assert!(serde_json::from_str::<GpuProcessSampleRow>("{}").is_err());
    assert!(serde_json::from_str::<SlurmSampleRow>("{}").is_err());
    assert!(serde_json::from_str::<SamplerMetaFile>(r#"{"collectors":[]}"#).is_err());
}

#[test]
fn metric_reading_parses_numbers_units_sentinels_and_missing_uniformly() {
    assert_eq!(
        MetricReading::parse_str(Some("85")),
        MetricReading::Value(85.0)
    );
    assert_eq!(
        MetricReading::parse_str(Some("88.5 %")),
        MetricReading::Value(88.5)
    );
    assert_eq!(
        MetricReading::parse_str(Some("4096 MiB")),
        MetricReading::Value(4096.0)
    );
    assert_eq!(
        MetricReading::parse_str(Some("185.5 W")),
        MetricReading::Value(185.5)
    );
    assert_eq!(
        MetricReading::parse_str(Some("n/a")),
        MetricReading::NotAvailable
    );
    assert_eq!(
        MetricReading::parse_str(Some("[N/A]")),
        MetricReading::NotAvailable
    );
    assert_eq!(
        MetricReading::parse_str(Some("[Not Supported]")),
        MetricReading::NotAvailable
    );
    assert_eq!(
        MetricReading::parse_str(Some("N/A")),
        MetricReading::NotAvailable
    );
    assert_eq!(MetricReading::parse_str(None), MetricReading::Missing);
    assert_eq!(MetricReading::parse_str(Some("")), MetricReading::Missing);
    assert_eq!(
        MetricReading::parse_str(Some("NaN")),
        MetricReading::Missing
    );
    assert_eq!(MetricReading::parse_str(Some("-5")).value(), Some(-5.0));
    assert_eq!(MetricReading::parse_str(Some("-5")).non_negative(), None);
    assert_eq!(
        MetricReading::parse_str(Some("4096 MiB")).as_u64_rounded(),
        Some(4096)
    );

    assert_eq!(
        MetricReading::parse_json(Some(&serde_json::json!(60))),
        MetricReading::Value(60.0)
    );
    assert_eq!(
        MetricReading::parse_json(Some(&serde_json::json!("4096 MiB"))),
        MetricReading::Value(4096.0)
    );
    assert_eq!(
        MetricReading::parse_json(Some(&serde_json::json!("[N/A]"))),
        MetricReading::NotAvailable
    );
    assert_eq!(
        MetricReading::parse_json(Some(&serde_json::Value::Null)),
        MetricReading::Missing
    );

    // Numeric JSON fields decode seamlessly into GpuDeviceSampleRow and CpuSampleRow.
    let numeric_gpu = GpuDeviceSampleRow::from_json_line(
        r#"{"sampled_at":"2026-12-01T10:00:05Z","node":"n0","utilization_gpu":60,"memory_used_mib":"4096 MiB","power_draw_w":185.5}"#,
    )
    .expect("numeric gpu row");
    assert_eq!(
        numeric_gpu.utilization_gpu_reading(),
        MetricReading::Value(60.0)
    );
    assert_eq!(
        numeric_gpu.memory_used_mib_reading(),
        MetricReading::Value(4096.0)
    );
    assert_eq!(
        numeric_gpu.power_draw_w_reading(),
        MetricReading::Value(185.5)
    );
    let string_cpu = CpuSampleRow::from_json_line(
        r#"{"sampled_at":"2026-12-01T10:00:05Z","node":"n0","cpu_util_pct":"42.5 %"}"#,
    )
    .expect("string cpu row");
    assert_eq!(string_cpu.cpu_util_pct, Some(42.5));
}

#[test]
fn fleet_tick_deduplicates_mig_parents_and_keeps_board_power_physical() {
    assert_eq!(DeviceKind::from_raw(Some("mig")), DeviceKind::Mig);
    assert_eq!(DeviceKind::from_raw(Some("physical")), DeviceKind::Physical);
    assert_eq!(DeviceKind::from_raw(None), DeviceKind::Physical);

    let parent = GpuDeviceSampleRow::from_json_line(
        r#"{"sampled_at":"2026-12-01T10:00:00Z","node":"n0","device_kind":"physical","uuid":"GPU-P","utilization_gpu":"40","memory_used_mib":"10000 MiB","memory_total_mib":"81920 MiB","power_draw_w":"200 W","power_limit_w":"400 W"}"#,
    )
    .unwrap();
    let slice = GpuDeviceSampleRow::from_json_line(
        r#"{"sampled_at":"2026-12-01T10:00:00Z","node":"n0","device_kind":"mig","parent_uuid":"GPU-P","uuid":"MIG-1","utilization_gpu":"80 %","memory_used_mib":"4096 MiB","memory_total_mib":"40960 MiB","power_draw_w":"200 W","power_limit_w":"400 W"}"#,
    )
    .unwrap();
    let plain = GpuDeviceSampleRow::from_json_line(
        r#"{"sampled_at":"2026-12-01T10:00:00Z","node":"n1","device_kind":"physical","uuid":"GPU-2","utilization_gpu":"20","memory_used_mib":"1024","memory_total_mib":"40960","power_draw_w":"100","power_limit_w":"300"}"#,
    )
    .unwrap();

    let tick = FleetTick::from_gpu_rows(&[parent, slice, plain]);
    assert_eq!(tick.compute_device_count, 2);
    assert_eq!(tick.gpu_util_mean_pct(), Some(50.0));
    assert_eq!(tick.gpu_util_min_pct(), Some(20.0));
    assert_eq!(tick.gpu_util_max_pct(), Some(80.0));
    assert_eq!(tick.vram_used_mib, Some(5120.0));
    assert_eq!(tick.vram_total_mib, Some(81920.0));
    assert_eq!(tick.power_draw_w, Some(300.0));
    assert_eq!(tick.power_limit_w, Some(700.0));
    assert_eq!(tick.observed_node_count(), 2);
}

#[test]
fn slurm_job_cpu_parser_and_series_compute_busy_cores_against_requested_cpus() {
    assert_eq!(parse_slurm_cpu_seconds("00:00:55"), Some(55.0));
    assert_eq!(parse_slurm_cpu_seconds("01:02:03.500"), Some(3723.5));
    assert_eq!(parse_slurm_cpu_seconds("1-00:00:10"), Some(86_410.0));
    assert_eq!(parse_slurm_cpu_seconds("05:30"), Some(330.0));
    assert_eq!(parse_slurm_cpu_seconds("N/A"), None);

    let snap = "slurm:\n  cpus_per_task: 4\nservices:\n  app:\n    image: alpine:3.20\n";
    assert_eq!(requested_cpus_from_snapshot(snap), Some(4));

    // 1 of 4 requested cores running at 100% -> 25% job CPU utilization.
    let rows = vec![
        SlurmSampleRow {
            sampled_at: "2026-12-01T10:00:00Z".into(),
            step_id: Some("100.0".into()),
            ntasks: Some("1".into()),
            ave_cpu: Some("00:00:10".into()),
            ave_rss: None,
            max_rss: None,
            alloc_tres: None,
            tres_usage_in_ave: None,
        },
        SlurmSampleRow {
            sampled_at: "2026-12-01T10:00:10Z".into(),
            step_id: Some("100.0".into()),
            ntasks: Some("1".into()),
            ave_cpu: Some("00:00:20".into()),
            ave_rss: None,
            max_rss: None,
            alloc_tres: None,
            tres_usage_in_ave: None,
        },
    ];
    let series = slurm_job_cpu_utilization_series(&rows, 4);
    assert_eq!(series.get("2026-12-01T10:00:10Z"), Some(&25.0));
    assert_eq!(total_slurm_step_cpu_seconds(&rows, None), Some(20.0));
}

#[test]
fn coverage_summary_complete_flag_skips_coverage_jsonl_and_compacts_historical_gpu_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let meta_path = dir.path().join("meta.json");
    let cov_path = dir.path().join("coverage.jsonl");
    std::fs::write(&cov_path, "{\"ts\":100,\"collector\":\"gpu\"}\n").expect("cov");
    // Write meta.json after coverage.jsonl so its mtime is >= coverage.jsonl.
    std::fs::write(
        &meta_path,
        r#"{
            "sampler_protocol": 1,
            "interval_seconds": 5,
            "coverage_summary_complete": true,
            "collectors": [{"name":"gpu","enabled":true,"available":true}]
        }"#,
    )
    .expect("meta");
    let meta: SamplerMetaFile =
        serde_json::from_str(&std::fs::read_to_string(&meta_path).unwrap()).expect("parse meta");
    assert!(super::coverage_summary_is_current(
        &meta, &meta_path, &cov_path
    ));

    // Legacy meta without `coverage_summary_complete` always falls back to reading coverage.jsonl.
    let legacy: SamplerMetaFile = serde_json::from_str(
        r#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
    )
    .expect("legacy meta");
    assert!(!super::coverage_summary_is_current(
        &legacy, &meta_path, &cov_path
    ));

    // Historical GPU row compaction clears snapshot-only fields on earlier ticks
    // while keeping the latest tick's full metadata intact.
    let mut rows: Vec<GpuDeviceSampleRow> = vec![
        serde_json::from_str(
            r#"{"sampled_at":"2026-01-01T00:00:00Z","node":"n1","uuid":"GPU-1","collector":"nvidia-smi","vendor":"nvidia","temperature_c":"55","utilization_gpu":"80","power_draw_w":"200"}"#,
        )
        .unwrap(),
        serde_json::from_str(
            r#"{"sampled_at":"2026-01-01T00:00:05Z","node":"n1","uuid":"GPU-1","collector":"nvidia-smi","vendor":"nvidia","temperature_c":"60","utilization_gpu":"90","power_draw_w":"220"}"#,
        )
        .unwrap(),
    ];
    compact_historical_gpu_rows(&mut rows);
    assert!(rows[0].temperature_c.is_none());
    assert!(rows[0].vendor.is_none());
    assert_eq!(rows[0].utilization_gpu.as_deref(), Some("80"));
    assert_eq!(rows[0].power_draw_w.as_deref(), Some("200"));
    assert_eq!(rows[1].temperature_c.as_deref(), Some("60"));
    assert_eq!(rows[1].vendor.as_deref(), Some("nvidia"));
}

#[test]
fn coverage_summary_is_current_checks_coverage_bytes_even_when_mtime_matches() {
    let dir = tempfile::tempdir().expect("tempdir");
    let meta_path = dir.path().join("meta.json");
    let cov_path = dir.path().join("coverage.jsonl");
    let initial = "{\"ts\":100,\"collector\":\"gpu\"}\n";
    std::fs::write(&cov_path, initial).expect("cov");
    let expected_len = initial.len() as u64;
    std::fs::write(
        &meta_path,
        format!(
            r#"{{"sampler_protocol":1,"interval_seconds":5,"coverage_summary_complete":true,"coverage_bytes":{expected_len},"collectors":[{{"name":"gpu","enabled":true,"available":true}}]}}"#
        ),
    )
    .expect("meta");
    let meta: SamplerMetaFile =
        serde_json::from_str(&std::fs::read_to_string(&meta_path).unwrap()).expect("meta");
    assert!(super::coverage_summary_is_current(
        &meta, &meta_path, &cov_path
    ));

    // Append a same-second line so file length grows while coarse mtime may stay equal.
    std::fs::write(
        &cov_path,
        format!("{initial}{{\"ts\":105,\"collector\":\"gpu\",\"degraded\":true}}\n"),
    )
    .expect("append cov");
    assert!(
        !super::coverage_summary_is_current(&meta, &meta_path, &cov_path),
        "byte-length mismatch must invalidate cached summary even within the same mtime tick"
    );
}

#[test]
fn append_incremental_lines_uses_full_retained_events_and_preserves_sticky_degraded_across_eviction()
 {
    let mut telemetry = RecordedTelemetry::new_incremental();
    let clean_meta = r#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false}}]}"#;
    telemetry.update_meta_json(Path::new("meta.json"), clean_meta);

    // Tick 1: degraded.
    telemetry.append_incremental_lines(
        &[],
        &[],
        &[r#"{"ts":100,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":1,"degraded":true,"reason":"node02 timeout"}"#.to_string()],
        &[],
        None,
    );
    let cov = telemetry.reconciled_collectors()[0]
        .coverage
        .clone()
        .expect("cov");
    assert!(cov.degraded);
    assert_eq!(cov.currently_degraded, Some(true));

    // Tick 2: single clean tick must NOT clear `currently_degraded` yet (needs 3 consecutive clean ticks).
    telemetry.append_incremental_lines(
        &[],
        &[],
        &[r#"{"ts":105,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false}"#.to_string()],
        &[],
        None,
    );
    let cov = telemetry.reconciled_collectors()[0]
        .coverage
        .clone()
        .expect("cov");
    assert_eq!(
        cov.currently_degraded,
        Some(true),
        "single clean tick must not clear currently_degraded prematurely"
    );

    // Ticks 3 & 4: clean -> now 3 consecutive clean ticks clear `currently_degraded`, keeping sticky `degraded: true`.
    telemetry.append_incremental_lines(
        &[],
        &[],
        &[
            r#"{"ts":110,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false}"#.to_string(),
            r#"{"ts":115,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false}"#.to_string(),
        ],
        &[],
        None,
    );
    let cov = telemetry.reconciled_collectors()[0]
        .coverage
        .clone()
        .expect("cov");
    assert!(cov.degraded);
    assert_eq!(cov.currently_degraded, Some(false));
    assert_eq!(cov.degraded_ticks, Some(1));

    // Advance >30 minutes so earlier events are evicted, then refresh clean meta.json.
    telemetry.append_incremental_lines(
        &[],
        &[],
        &[r#"{"ts":3000,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false}"#.to_string()],
        &[],
        Some(1200),
    );
    telemetry.update_meta_json(Path::new("meta.json"), clean_meta);
    let cov = telemetry.reconciled_collectors()[0]
        .coverage
        .clone()
        .expect("cov after eviction");
    assert!(cov.degraded, "sticky degraded must survive 30-min eviction");
    assert_eq!(cov.degraded_ticks, Some(1));
    assert_eq!(cov.reason.as_deref(), Some("node02 timeout"));
    assert_eq!(cov.currently_degraded, Some(false));
}

#[test]
fn total_slurm_step_cpu_seconds_uses_pre_window_baseline_for_single_and_multi_sample_windows() {
    let mk_row = |ts: &str, cpu: &str| SlurmSampleRow {
        sampled_at: ts.into(),
        step_id: Some("100.0".into()),
        ntasks: Some("2".into()),
        ave_cpu: Some(cpu.into()),
        ave_rss: None,
        max_rss: None,
        alloc_tres: None,
        tres_usage_in_ave: None,
    };
    // Cumulative step CPU (ave_cpu * 2 tasks):
    // 10:00:00 -> 100s, 10:00:10 -> 120s, 10:00:20 -> 150s
    let rows = vec![
        mk_row("2026-12-01T10:00:00Z", "00:00:50"),
        mk_row("2026-12-01T10:00:10Z", "00:01:00"),
        mk_row("2026-12-01T10:00:20Z", "00:01:15"),
    ];
    let t0 = crate::time_util::parse_rfc3339_utc_unix("2026-12-01T10:00:00Z").unwrap();
    // Single-sample window [t0 + 5, t0 + 15] has only t0 + 10 (120s); baseline is t0 (100s) -> delta 20s!
    assert_eq!(
        total_slurm_step_cpu_seconds(&rows, Some((t0 + 5, t0 + 15))),
        Some(20.0)
    );
    // Multi-sample window [t0 + 5, t0 + 25] has t0 + 10 (120s) and t0 + 20 (150s); baseline is t0 (100s) -> delta 50s!
    assert_eq!(
        total_slurm_step_cpu_seconds(&rows, Some((t0 + 5, t0 + 25))),
        Some(50.0)
    );
    // Unwindowed full run returns max cumulative 150s.
    assert_eq!(total_slurm_step_cpu_seconds(&rows, None), Some(150.0));
}

#[test]
fn metric_reading_device_kind_and_slurm_cpu_helpers_cover_edge_cases() {
    // MetricReading::parse_json non-number/non-string -> Missing; DeviceKind::Physical.
    assert_eq!(
        MetricReading::parse_json(Some(&serde_json::json!(true))),
        MetricReading::Missing
    );
    assert_eq!(
        MetricReading::parse_json(Some(&serde_json::json!([1]))),
        MetricReading::Missing
    );
    assert!(MetricReading::parse_json(Some(&serde_json::json!("42.5%"))).value() == Some(42.5));
    assert_eq!(DeviceKind::from_raw(None), DeviceKind::Physical);
    assert_ne!(DeviceKind::from_raw(Some("mig")), DeviceKind::Physical);

    // parse_slurm_cpu_seconds error branches.
    assert_eq!(parse_slurm_cpu_seconds("1:2:3:4"), None);
    assert_eq!(parse_slurm_cpu_seconds("00:-5.0"), None);
    assert_eq!(parse_slurm_cpu_seconds("1-00:00:10"), Some(86_410.0));

    // MetricReading::parse_str on utilization_memory field.
    let gpu_row = GpuDeviceSampleRow::from_json_line(
        r#"{"sampled_at":"2026-12-01T10:00:00Z","utilization_memory":"64%"}"#,
    )
    .expect("parse gpu row");
    assert_eq!(
        MetricReading::parse_str(gpu_row.utilization_memory.as_deref()).value(),
        Some(64.0)
    );
}

#[test]
fn requested_cpus_from_snapshot_covers_all_top_level_and_service_fallbacks() {
    assert_eq!(
        requested_cpus_from_snapshot(
            "version: \"2\"\nslurm:\n  nodes: 2\n  ntasks_per_node: 4\n  cpus_per_task: 3\nservices: {}\n"
        ),
        Some(24)
    );
    assert_eq!(
        requested_cpus_from_snapshot(
            "version: \"2\"\nslurm:\n  nodes: 2\n  cpus_per_task: 8\nservices: {}\n"
        ),
        Some(16)
    );
    assert_eq!(
        requested_cpus_from_snapshot(
            "version: \"2\"\nslurm:\n  nodes: 2\n  gpus_per_node: 4\n  cpus_per_gpu: 6\nservices: {}\n"
        ),
        Some(48)
    );
    assert_eq!(
        requested_cpus_from_snapshot(
            "version: \"2\"\nslurm:\n  gpus: 2\n  cpus_per_gpu: 4\nservices: {}\n"
        ),
        Some(8)
    );
    // Service-level fallbacks: skips service without slurm, sums ntasks, ntasks_per_node, cpus_per_task, and 0.
    let svc_yaml = r#"version: "2"
slurm:
  partition: gpu
services:
  plain:
    image: alpine
  a:
    slurm:
      ntasks: 2
      cpus_per_task: 3
  b:
    slurm:
      nodes: 2
      ntasks_per_node: 2
      cpus_per_task: 2
  c:
    slurm:
      nodes: 2
      cpus_per_task: 5
  d:
    slurm:
      partition: gpu
"#;
    assert_eq!(requested_cpus_from_snapshot(svc_yaml), Some(6 + 8 + 10));
}

#[test]
fn slurm_cpu_series_and_windowed_totals_skip_invalid_rows_and_handle_window_bounds() {
    let mk_row = |ts: &str, step: Option<&str>, cpu: Option<&str>| SlurmSampleRow {
        sampled_at: ts.into(),
        step_id: step.map(str::to_string),
        ntasks: Some("1".into()),
        ave_cpu: cpu.map(str::to_string),
        ave_rss: None,
        max_rss: None,
        alloc_tres: None,
        tres_usage_in_ave: None,
    };
    // Empty / zero requested_cpus returns empty series.
    assert!(slurm_job_cpu_utilization_series(&[], 4).is_empty());
    let rows = vec![
        mk_row("2026-12-01T10:00:00Z", None, Some("00:00:10")),
        mk_row("not-a-timestamp", Some("1.0"), Some("00:00:10")),
        mk_row("2026-12-01T10:00:00Z", Some("1.0"), Some("bad")),
        mk_row("2026-12-01T10:00:10Z", Some("1.0"), Some("00:00:20")),
        mk_row("2026-12-01T10:00:20Z", Some("1.0"), Some("00:00:35")),
        mk_row("2026-12-01T10:01:00Z", Some("1.0"), Some("00:01:00")),
        mk_row("2026-12-01T10:00:15Z", Some("1.1"), Some("00:00:08")),
    ];
    assert!(slurm_job_cpu_utilization_series(&rows, 0).is_empty());
    let series = slurm_job_cpu_utilization_series(&rows, 4);
    assert!(!series.is_empty());

    let t10 = crate::time_util::parse_rfc3339_utc_unix("2026-12-01T10:00:10Z").unwrap();
    let t20 = crate::time_util::parse_rfc3339_utc_unix("2026-12-01T10:00:20Z").unwrap();
    // Window [t10, t20]: step 1.0 has no pre-window baseline and 2 samples (35 - 20 = 15),
    // step 1.1 has 1 sample (8), and t=10:01:00 (> w_end) is skipped -> total 23.0.
    assert_eq!(
        total_slurm_step_cpu_seconds(&rows, Some((t10, t20))),
        Some(23.0)
    );
}

#[test]
fn custom_serde_visitors_accept_null_numbers_strings_and_report_expecting_on_wrong_types() {
    // StringOrNumberVisitor: null, negative i64, u64, f64, owned String via Value, and bool error.
    let from_null: GpuDeviceSampleRow =
        serde_json::from_str(r#"{"sampled_at":"2026-12-01T10:00:00Z","utilization_gpu":null,"temperature_c":-5,"power_draw_w":120.5,"memory_used_mib":1024}"#)
            .expect("null and numeric fields");
    assert_eq!(from_null.utilization_gpu, None);
    assert_eq!(from_null.temperature_c.as_deref(), Some("-5"));
    assert_eq!(from_null.power_draw_w.as_deref(), Some("120.5"));
    assert_eq!(from_null.memory_used_mib.as_deref(), Some("1024"));

    let from_value: GpuDeviceSampleRow = serde_json::from_value(serde_json::json!({
        "sampled_at": "2026-12-01T10:00:00Z",
        "utilization_gpu": "88%"
    }))
    .expect("owned string visit_string");
    assert_eq!(from_value.utilization_gpu.as_deref(), Some("88%"));

    let err_str_or_num = serde_json::from_str::<GpuDeviceSampleRow>(
        r#"{"sampled_at":"2026-12-01T10:00:00Z","utilization_gpu":true}"#,
    )
    .unwrap_err()
    .to_string();
    assert!(err_str_or_num.contains("a string, number, or null"));

    // MetricF64Visitor: null, negative i64, u64, f64, string, and bool error.
    let cpu_null: CpuSampleRow =
        serde_json::from_str(r#"{"cpu_util_pct":null}"#).expect("null metric");
    assert_eq!(cpu_null.cpu_util_pct, None);
    let cpu_neg: CpuSampleRow = serde_json::from_str(r#"{"cpu_util_pct":-3}"#).expect("i64 metric");
    assert_eq!(cpu_neg.cpu_util_pct, Some(-3.0));
    let cpu_u64: CpuSampleRow = serde_json::from_str(r#"{"cpu_util_pct":42}"#).expect("u64 metric");
    assert_eq!(cpu_u64.cpu_util_pct, Some(42.0));
    let cpu_f64: CpuSampleRow =
        serde_json::from_str(r#"{"cpu_util_pct":42.5}"#).expect("f64 metric");
    assert_eq!(cpu_f64.cpu_util_pct, Some(42.5));
    let cpu_str: CpuSampleRow =
        serde_json::from_str(r#"{"cpu_util_pct":"77.5%"}"#).expect("str metric");
    assert_eq!(cpu_str.cpu_util_pct, Some(77.5));
    let err_metric = serde_json::from_str::<CpuSampleRow>(r#"{"cpu_util_pct":true}"#)
        .unwrap_err()
        .to_string();
    assert!(err_metric.contains("a number, metric string, or null"));
}

#[test]
fn coverage_summary_is_current_and_load_collector_coverage_summaries_cover_branches() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let meta_path = tmp.path().join("meta.json");
    let cov_path = tmp.path().join("coverage.jsonl");

    let mut meta = SamplerMetaFile {
        sampler_protocol: Some(CURRENT_SAMPLER_PROTOCOL),
        interval_seconds: 5,
        coverage_summary_complete: false,
        coverage_bytes: Some(0),
        collectors: vec![],
    };
    // Incomplete summary -> false.
    assert!(!super::coverage_summary_is_current(
        &meta, &meta_path, &cov_path
    ));

    // Missing coverage.jsonl with coverage_bytes Some(0) -> true; Some(10) -> false.
    meta.coverage_summary_complete = true;
    assert!(super::coverage_summary_is_current(
        &meta, &meta_path, &cov_path
    ));
    meta.coverage_bytes = Some(10);
    assert!(!super::coverage_summary_is_current(
        &meta, &meta_path, &cov_path
    ));

    // Directory at coverage_path -> !is_file() -> true.
    let dir_cov = tmp.path().join("cov_dir");
    std::fs::create_dir(&dir_cov).unwrap();
    assert!(super::coverage_summary_is_current(
        &meta, &meta_path, &dir_cov
    ));

    // Byte mismatch -> false; empty file with coverage_bytes None -> true.
    std::fs::write(&cov_path, b"").unwrap();
    assert!(!super::coverage_summary_is_current(
        &meta, &meta_path, &cov_path
    ));
    meta.coverage_bytes = None;
    assert!(super::coverage_summary_is_current(
        &meta, &meta_path, &cov_path
    ));

    // Non-empty coverage.jsonl with missing meta.json -> false.
    std::fs::write(&cov_path, b"{\"ts\":1}\n").unwrap();
    assert!(!super::coverage_summary_is_current(
        &meta, &meta_path, &cov_path
    ));

    // Public load_collector_coverage_summaries: missing meta, corrupt meta, and reconciled meta.
    let compose = tmp.path().join("compose.yaml");
    std::fs::write(&compose, "").unwrap();
    let record = super::super::record::tracked_record(&compose, "555", 1_700_000_000, "main");
    let metrics_dir = crate::job::telemetry::metrics_dir_for_record_bounded(&record, None);
    std::fs::create_dir_all(&metrics_dir).unwrap();
    assert!(super::load_collector_coverage_summaries(&record, 2).is_empty());

    std::fs::write(metrics_dir.join("meta.json"), "{invalid json").unwrap();
    assert!(super::load_collector_coverage_summaries(&record, 2).is_empty());

    std::fs::write(
        metrics_dir.join("meta.json"),
        r#"{"interval_seconds":5,"coverage_summary_complete":false,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
    )
    .unwrap();
    std::fs::write(
        metrics_dir.join("coverage.jsonl"),
        "{\"ts\":100,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true,\"reason\":\"node02 down\"}\n",
    )
    .unwrap();
    let summaries = super::load_collector_coverage_summaries(&record, 2);
    assert_eq!(summaries.len(), 1);
    assert!(summaries[0].coverage.degraded);
}

#[test]
fn recorded_telemetry_incremental_meta_errors_pruning_and_evicted_fallback_reason() {
    let mut t = RecordedTelemetry::default();
    assert!(!t.has_meta());
    assert_eq!(t.interval_seconds_or_default(), 5);

    // Invalid meta JSON sets meta_error and clears meta.
    t.update_meta_json(Path::new("meta.json"), "{bad");
    assert!(!t.has_meta());
    assert!(
        t.meta_error
            .as_deref()
            .is_some_and(|e| e.contains("failed to parse"))
    );
    t.clear_meta();
    assert!(t.meta_error.is_none());

    // Append GPU, CPU, Slurm, and coverage lines with a degraded event lacking a reason,
    // then prune older ticks and apply sticky coverage onto a meta whose collector lacks `coverage`.
    let t1 = "2026-12-01T10:00:00Z";
    let t2 = "2026-12-01T11:00:00Z";
    let cutoff = crate::time_util::parse_rfc3339_utc_unix("2026-12-01T10:30:00Z").unwrap();
    t.append_incremental_lines(
        &[
            format!(r#"{{"sampled_at":"{t1}","utilization_gpu":"10"}}"#),
            format!(r#"{{"sampled_at":"{t2}","utilization_gpu":"90"}}"#),
        ],
        &[
            format!(r#"{{"sampled_at":"{t1}","cpu_util_pct":20}}"#),
            format!(r#"{{"sampled_at":"{t2}","cpu_util_pct":80}}"#),
        ],
        &[
            r#"{"ts":100,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":1,"degraded":true,"reason":"  "}"#.to_string(),
            r#"{"ts":4000,"collector":"gpu","scope":"allocation","expected_nodes":2,"observed_nodes":1,"degraded":true,"reason":"still degraded"}"#.to_string(),
        ],
        &[
            format!(r#"{{"sampled_at":"{t1}","step_id":"1.0","ave_cpu":"00:00:10"}}"#),
            format!(r#"{{"sampled_at":"{t2}","step_id":"1.0","ave_cpu":"00:00:30"}}"#),
        ],
        Some(cutoff),
    );
    assert_eq!(t.gpu_rows.len(), 1);
    assert_eq!(t.cpu_rows.len(), 1);
    assert_eq!(t.slurm.as_ref().unwrap().rows.len(), 1);

    // Update meta with a collector having no prior coverage AND another collector not in evicted_sticky.
    t.update_meta_json(
        Path::new("meta.json"),
        r#"{"interval_seconds":10,"collectors":[{"name":"gpu","enabled":true,"available":true},{"name":"cpu","enabled":true,"available":true}]}"#,
    );
    assert!(t.has_meta());
    assert_eq!(t.interval_seconds_or_default(), 10);
    let collectors = t.reconciled_collectors();
    let gpu_cov = collectors[0].coverage.as_ref().unwrap();
    assert!(gpu_cov.degraded);
    assert!(gpu_cov.degraded_ticks.unwrap_or(0) >= 2);
}

#[test]
fn mig_deduplication_coalesces_fractional_timestamps_empty_uuids_and_partial_slices() {
    use super::{
        MigCoveredParents, aggregate_gpu_nodes, count_observed_compute_gpus, fleet_gpu_util_mean,
    };

    // Parent row uses `:00Z` while MIG slices use `:00.000Z`.
    // Slice A supplies utilization only (no memory); Slice B supplies memory
    // used only (no utilization, no memory_total); an empty-UUID physical
    // GPU on the same node must never falsely match MIG parent sets.
    let parent = GpuDeviceSampleRow::from_json_line(
        r#"{"sampled_at":"2026-12-01T10:00:00Z","node":"n0","device_kind":"physical","index":"0","uuid":"GPU-P","utilization_gpu":"99","memory_used_mib":"80000","memory_total_mib":"81920","power_draw_w":"250.0","power_limit_w":"400.0"}"#,
    )
    .unwrap();
    let slice_util_only = GpuDeviceSampleRow::from_json_line(
        r#"{"sampled_at":"2026-12-01T10:00:00.000Z","node":"n0","device_kind":"mig","parent_uuid":"GPU-P","index":"0:0","uuid":"MIG-0","utilization_gpu":"30 %","power_draw_w":"250.0","power_limit_w":"400.0"}"#,
    )
    .unwrap();
    let slice_mem_only = GpuDeviceSampleRow::from_json_line(
        r#"{"sampled_at":"2026-12-01T10:00:00.000Z","node":"n0","device_kind":"mig","parent_uuid":"GPU-P","index":"0:1","uuid":"MIG-1","memory_used_mib":"12000 MiB","power_draw_w":"250.0","power_limit_w":"400.0"}"#,
    )
    .unwrap();
    let empty_uuid_plain = GpuDeviceSampleRow::from_json_line(
        r#"{"sampled_at":"2026-12-01T10:00:00Z","node":"n0","device_kind":"physical","index":"1","uuid":"   ","utilization_gpu":"70","memory_used_mib":"4000","memory_total_mib":"40960","power_draw_w":"150.0","power_limit_w":"300.0"}"#,
    )
    .unwrap();
    let rows_mixed = vec![
        parent.clone(),
        slice_util_only.clone(),
        slice_mem_only.clone(),
        empty_uuid_plain.clone(),
    ];

    // Multi-tick index coalesces `:00Z` and `:00.000Z` by Unix second.
    let covered = MigCoveredParents::from_rows(&rows_mixed);
    assert!(covered.covers_utilization(&parent));
    assert!(covered.covers_memory_used(&parent));
    assert!(
        !covered.covers_memory_total(&parent),
        "neither MIG slice reported memory_total_mib, so parent total must be kept"
    );
    assert!(
        !covered.covers_utilization(&empty_uuid_plain),
        "empty/whitespace UUID must never match a MIG parent key"
    );

    // Compare against uniform `:00Z` timestamps: every canonical aggregator must match identically.
    let mut slice_u_z = slice_util_only;
    slice_u_z.sampled_at = "2026-12-01T10:00:00Z".to_string();
    let mut slice_m_z = slice_mem_only;
    slice_m_z.sampled_at = "2026-12-01T10:00:00Z".to_string();
    let rows_uniform = vec![parent, slice_u_z, slice_m_z, empty_uuid_plain];

    let tick_mixed = FleetTick::from_gpu_rows(&rows_mixed);
    let tick_uniform = FleetTick::from_gpu_rows(&rows_uniform);
    assert_eq!(tick_mixed, tick_uniform);
    // Utilization: slice_util_only (30) + empty_uuid_plain (70) -> mean 50.0.
    assert_eq!(tick_mixed.gpu_util_mean_pct(), Some(50.0));
    // Memory used: slice_mem_only (12000) + empty_uuid_plain (4000) -> 16000.
    assert_eq!(tick_mixed.vram_used_mib, Some(16_000.0));
    // Memory total: parent (81920, not covered) + empty_uuid_plain (40960) -> 122880.
    assert_eq!(tick_mixed.vram_total_mib, Some(122_880.0));
    // Board power: physical parent (250) + empty_uuid_plain (150) -> 400 (MIG rows excluded).
    assert_eq!(tick_mixed.power_draw_w, Some(400.0));
    assert_eq!(tick_mixed.power_limit_w, Some(700.0));
    // Compute devices: 2 MIG slices + 1 plain physical GPU = 3.
    assert_eq!(tick_mixed.compute_device_count, 3);

    // Per-node and fleet mean helpers match FleetTick identically.
    let nodes_mixed =
        aggregate_gpu_nodes(rows_mixed.iter().map(GpuDeviceSampleRow::as_metric_view));
    let nodes_uniform =
        aggregate_gpu_nodes(rows_uniform.iter().map(GpuDeviceSampleRow::as_metric_view));
    assert_eq!(nodes_mixed, nodes_uniform);
    assert_eq!(nodes_mixed.len(), 1);
    assert_eq!(nodes_mixed[0].gpu_count, 3);
    assert_eq!(nodes_mixed[0].avg_utilization_gpu, Some(50.0));
    assert_eq!(nodes_mixed[0].memory_used_mib, Some(16_000));
    assert_eq!(nodes_mixed[0].memory_total_mib, Some(122_880));
    assert_eq!(nodes_mixed[0].power_draw_w, Some(400.0));
    assert_eq!(nodes_mixed[0].power_limit_w, Some(700.0));
    assert_eq!(
        fleet_gpu_util_mean(rows_mixed.iter().map(GpuDeviceSampleRow::as_metric_view)),
        Some(50.0)
    );
    assert_eq!(
        count_observed_compute_gpus(&rows_mixed),
        count_observed_compute_gpus(&rows_uniform)
    );
}

#[test]
fn scan_slurm_jsonl_peak_rss_bounded_sums_concurrent_steps_coalesces_timestamps_and_enforces_safety()
 {
    use super::{SlurmPeakRss, estimated_step_rss_bytes, scan_slurm_jsonl_peak_rss_bounded};

    assert_eq!(
        estimated_step_rss_bytes(Some("512M"), Some("400M"), Some("2")),
        Some(800 * 1024 * 1024)
    );
    assert_eq!(estimated_step_rss_bytes(None, None, None), None);

    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().join("archive");
    let outside = tmp.path().join("outside");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::create_dir_all(&outside).unwrap();

    let slurm_path = root.join("slurm.jsonl");
    // Tick 10:00:00 has two concurrent steps written with `:00Z` and `:00.000Z`
    // (1 GiB + 512 MiB = 1.5 GiB across 2 steps).
    // Tick 10:00:10 has one sequential step (1.25 GiB) -> must NOT be summed with tick 1.
    let lines = concat!(
        "{\"sampled_at\":\"2026-12-01T10:00:00Z\",\"step_id\":\"42.0\",\"ntasks\":\"2\",\"ave_rss\":\"512M\",\"max_rss\":\"800M\"}\n",
        "{\"sampled_at\":\"2026-12-01T10:00:00.000Z\",\"step_id\":\"42.1\",\"ntasks\":\"1\",\"ave_rss\":\"256M\",\"max_rss\":\"512M\"}\n",
        "{\"sampled_at\":\"2026-12-01T10:00:10Z\",\"step_id\":\"42.2\",\"ntasks\":\"1\",\"ave_rss\":\"1G\",\"max_rss\":\"1280M\"}\n",
    );
    std::fs::write(&slurm_path, lines).unwrap();

    let t0 = crate::time_util::parse_rfc3339_utc_unix("2026-12-01T10:00:00Z").unwrap();
    let expected_full = SlurmPeakRss {
        bytes: (1024 + 512) * 1024 * 1024,
        step_count: 2,
        truncated: false,
    };
    assert_eq!(
        scan_slurm_jsonl_peak_rss_bounded(&slurm_path, Some(&root), None),
        Some(expected_full)
    );
    // Window restricted to tick 2 sees only the 1280 MiB step.
    assert_eq!(
        scan_slurm_jsonl_peak_rss_bounded(&slurm_path, Some(&root), Some((t0 + 5, t0 + 15))),
        Some(SlurmPeakRss {
            bytes: 1280 * 1024 * 1024,
            step_count: 1,
            truncated: false,
        })
    );
    // In-memory `peak_rss_from_slurm_rows` agrees identically.
    let parsed: Vec<SlurmSampleRow> = lines
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(peak_rss_from_slurm_rows(&parsed, None), Some(expected_full));

    // Line cap truncates cleanly.
    let capped =
        scan_slurm_jsonl_peak_rss_with_limits(&slurm_path, Some(&root), None, 4096, 1).unwrap();
    assert!(capped.truncated);
    assert_eq!(capped.bytes, 1024 * 1024 * 1024);
    assert_eq!(capped.step_count, 1);

    // Rejects directories and outside-boundary paths.
    assert_eq!(scan_slurm_jsonl_peak_rss_bounded(&root, None, None), None);
    let ext = outside.join("slurm.jsonl");
    std::fs::write(&ext, lines).unwrap();
    assert_eq!(
        scan_slurm_jsonl_peak_rss_bounded(&ext, Some(&root), None),
        None
    );

    // Rejects symlinks in both live and archive modes.
    #[cfg(unix)]
    {
        let link = root.join("slurm-link.jsonl");
        std::os::unix::fs::symlink(&slurm_path, &link).unwrap();
        assert_eq!(scan_slurm_jsonl_peak_rss_bounded(&link, None, None), None);
        assert_eq!(
            scan_slurm_jsonl_peak_rss_bounded(&link, Some(&root), None),
            None
        );
    }
}

#[test]
fn recorded_telemetry_from_in_memory_bytes_decodes_and_reconciles_coverage() {
    let meta =
        br#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#;
    let gpu = concat!(
        "{\"sampled_at\":\"2026-08-12T12:00:00Z\",\"node\":\"n0\",\"index\":\"0\",\"utilization_gpu\":\"45\",\"memory_used_mib\":\"1000\",\"memory_total_mib\":\"40000\"}\n",
        "corrupt-row\n"
    )
    .as_bytes();
    let cpu = b"{\"sampled_at\":\"2026-08-12T12:00:00Z\",\"node\":\"n0\",\"cpu_util_pct\":50.0}\n";
    let coverage = b"{\"ts\":1700000000,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true,\"reason\":\"timeout\"}\n";
    let slurm =
        b"{\"sampled_at\":\"2026-08-12T12:00:00Z\",\"step_id\":\"101.0\",\"max_rss\":\"1024K\"}\n";

    let loaded = RecordedTelemetry::from_in_memory_bytes(meta, gpu, cpu, coverage, slurm);
    assert!(loaded.meta_error.is_none());
    assert_eq!(loaded.gpu_rows.len(), 1);
    assert_eq!(loaded.skipped_gpu, 1);
    assert_eq!(loaded.cpu_rows.len(), 1);
    assert_eq!(loaded.coverage_events.len(), 1);
    let cov = loaded
        .meta
        .as_ref()
        .and_then(|m| m.collectors.first())
        .and_then(|c| c.coverage.as_ref())
        .expect("reconciled coverage");
    assert!(cov.degraded);

    let bad_meta = RecordedTelemetry::from_in_memory_bytes(b"{bad", b"", b"", b"", b"");
    assert!(bad_meta.meta.is_none());
    assert!(bad_meta.meta_error.is_some());
}
