use super::config_delta::{
    MAX_CONFIG_DELTAS_PER_RUN, flatten_yaml_value, format_changed_pair, summarize_config_deltas,
    truncate_inline,
};
use super::sparkline::render_sparkline_glyphs;
use super::totals::{
    RunTotalsInput, TRENDS_TOTALS_SCOPE_NOTE, compute_job_trends_totals, count_observed_gpus,
    derive_run_gpu_count, parse_gres_gpu_count, requested_gpus_from_snapshot,
};
use super::*;
use crate::job::config_snapshot::TypedConfigSnapshot;
use crate::job::model::SubmissionBackend;
use crate::job::provenance::{GitProvenance, JobProvenance};
use crate::job::sampler_protocol::GpuDeviceSampleRow;
use std::fs;
use std::path::Path;

fn write_trend_run(
    root: &Path,
    job_id: &str,
    submitted_at: u64,
    gpu_util: f64,
    tp_size: u32,
    tok_s: f64,
    git_sha: &str,
) -> SubmissionRecord {
    let meta = root.join(".hpc-compose");
    let job_dir = meta.join(job_id);
    let metrics_dir = job_dir.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics");
    fs::write(
        job_dir.join("state.json"),
        serde_json::json!({
            "job_status": "completed",
            "lifecycle": "terminal",
            "job_started_at": submitted_at + 5,
            "job_finished_at": submitted_at + 65,
            "job_exit_code": 0,
            "services": []
        })
        .to_string(),
    )
    .expect("state");
    fs::write(
        metrics_dir.join("meta.json"),
        serde_json::json!({
            "interval_seconds": 5,
            "collectors": [{
                "name": "gpu",
                "enabled": true,
                "available": true,
                "last_sampled_at": crate::time_util::format_unix_rfc3339_utc(submitted_at + 65),
                "coverage": {
                    "scope": "allocation",
                    "expected_nodes": 1,
                    "observed_nodes": 1,
                    "degraded": false,
                    "degraded_ticks": 0
                }
            }]
        })
        .to_string(),
    )
    .expect("meta");
    let mut gpu = String::new();
    let mut cov = String::new();
    for step in 0..=12 {
        let ts = submitted_at + 5 + step * 5;
        let iso = crate::time_util::format_unix_rfc3339_utc(ts);
        gpu.push_str(&format!(
            "{{\"sampled_at\":\"{iso}\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"gpu-0\",\"utilization_gpu\":\"{gpu_util}\",\"memory_used_mib\":\"10240\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"250.0\"}}\n"
        ));
        cov.push_str(&format!(
            "{{\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n"
        ));
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu).expect("gpu");
    fs::write(metrics_dir.join("coverage.jsonl"), cov).expect("cov");
    fs::write(
        job_dir.join("app_metrics.jsonl"),
        format!(
            "{{\"ts\":{},\"metric\":\"tokens_per_sec\",\"value\":{tok_s},\"unit\":\"tok/s\",\"direction\":\"higher_is_better\"}}\n",
            submitted_at + 30
        ),
    )
    .expect("app metrics");

    SubmissionRecord {
        schema_version: 3,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: job_id.to_string(),
        compose_file: root.join("compose.yaml"),
        overlay_files: Vec::new(),
        submit_dir: root.to_path_buf(),
        script_path: root.join("hpc-compose.sbatch"),
        archived_script_path: None,
        script_sha256: None,
        cache_dir: root.join("cache"),
        runtime_root: Some(meta),
        batch_log: job_dir.join("logs/batch.log"),
        batch_log_managed: true,
        submitted_at,
        service_name: None,
        command_override: None,
        service_logs: BTreeMap::new(),
        artifact_export_dir: None,
        resume_dir: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: Some(format!(
            "services:\n  vllm:\n    environment:\n      TP_SIZE: \"{tp_size}\"\n"
        )),
        cached_artifacts: Vec::new(),
        cluster_profile: None,
        provenance: Some(JobProvenance {
            tool_version: "0.4.1".to_string(),
            git: Some(GitProvenance {
                sha: git_sha.to_string(),
                dirty: false,
                branch: Some("main".to_string()),
            }),
            image_refs: BTreeMap::new(),
            image_digests: BTreeMap::new(),
            staged_inputs: BTreeMap::new(),
            source_content_hash: None,
            service_wraps: std::collections::BTreeMap::new(),
        }),
        lineage: None,
    }
}

#[test]
fn trends_orders_runs_computes_sparklines_config_deltas_and_app_metrics() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let r2 = write_trend_run(tmp.path(), "102", 1_700_002_000, 92.0, 2, 1240.0, "beef222");
    let r1 = write_trend_run(tmp.path(), "101", 1_700_001_000, 64.0, 1, 820.0, "cafe111");
    let report = build_job_trends_report(&[r2, r1], &JobTrendsOptions::default());

    assert_eq!(report.total_runs_found, 2);
    assert_eq!(report.runs[0].job_id, "101");
    assert_eq!(report.runs[1].job_id, "102");
    assert_eq!(report.runs[0].config_change_count, 0);
    assert_eq!(report.runs[1].config_changes_vs_prev, vec!["TP_SIZE=1→2"]);
    assert_eq!(report.selected_app_metrics, vec!["tokens_per_sec"]);
    assert_eq!(report.runs[1].app_metrics["tokens_per_sec"].last, 1240.0);

    let tok_spark = report
        .sparklines
        .iter()
        .find(|s| s.name == "tokens_per_sec")
        .expect("tokens_per_sec sparkline");
    assert!(tok_spark.app_reported);
    assert_eq!(tok_spark.sparkline_unicode, "▁█");
    assert!(
        tok_spark.delta_vs_prev_pct.expect("delta") > 50.0,
        "{tok_spark:?}"
    );
}

#[test]
fn sparkline_renders_explicit_gap_marker_instead_of_zero() {
    let (uni, asc) =
        render_sparkline_glyphs(&[Some(10.0), None, Some(20.0)], Some(10.0), Some(20.0));
    assert_eq!(uni, "▁·█");
    assert_eq!(asc, ".?%");
}

#[test]
fn changed_pair_elides_shared_long_prefix_instead_of_hiding_diff() {
    assert_eq!(
        format_changed_pair("Qwen/Qwen2.5-3B-Instruct", "Qwen/Qwen2.5-0.5B-Instruct", 14),
        "…3B-Instruct→…0.5B-Instruct"
    );
}

#[test]
fn trends_redacts_secrets_and_private_fields_and_does_not_skip_missing_snapshot() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut r1 = write_trend_run(tmp.path(), "201", 1_700_001_000, 65.0, 1, 500.0, "aaa1111");
    let mut r2 = write_trend_run(tmp.path(), "202", 1_700_002_000, 75.0, 2, 600.0, "bbb2222");
    let mut r3 = write_trend_run(tmp.path(), "203", 1_700_003_000, 85.0, 2, 700.0, "ccc3333");

    r1.config_snapshot_yaml = Some(
        concat!(
            "x-slurm:\n",
            "  cache_dir: /home/alice/private-cache\n",
            "  job_name: sweep-a\n",
            "services:\n",
            "  vllm:\n",
            "    command: [\"python\", \"train.py\", \"--api-key=secret-a\"]\n",
            "    environment:\n",
            "      TP_SIZE: \"1\"\n",
            "      HF_TOKEN: \"ghp_secret_one_123456\"\n",
            "      DATABASE_URL: \"postgres://user:pass1@db.internal/prod\"\n",
            "      FREEFORM_NOTE: \"alice-private-note\"\n",
        )
        .to_string(),
    );
    r2.config_snapshot_yaml = None;
    r3.config_snapshot_yaml = Some(
        concat!(
            "x-slurm:\n",
            "  cache_dir: /home/bob/private-cache\n",
            "  job_name: sweep-b\n",
            "services:\n",
            "  vllm:\n",
            "    command: [\"python\", \"train.py\", \"--api-key=secret-b\"]\n",
            "    environment:\n",
            "      TP_SIZE: \"2\"\n",
            "      HF_TOKEN: \"ghp_secret_two_789012\"\n",
            "      DATABASE_URL: \"postgres://user:pass2@db.internal/prod\"\n",
            "      FREEFORM_NOTE: \"bob-private-note\"\n",
        )
        .to_string(),
    );

    // Missing snapshot on run 202 must reset comparison baseline so run 203
    // does not silently diff against run 201.
    let with_gap =
        build_job_trends_report(&[r1.clone(), r2, r3.clone()], &JobTrendsOptions::default());
    assert!(
        with_gap.runs[2].config_changes_vs_prev.is_empty(),
        "run after missing snapshot must not diff against older ancestor: {:?}",
        with_gap.runs[2].config_changes_vs_prev
    );

    // Direct diff r1 -> r3 must expose safe numeric/resource fields only and
    // never leak secrets, DSNs, commands, cache paths, or arbitrary env text.
    let direct = build_job_trends_report(&[r1, r3], &JobTrendsOptions::default());
    let joined = direct.runs[1].config_changes_vs_prev.join(" ");
    assert!(joined.contains("TP_SIZE=1→2"), "{joined}");
    assert!(joined.contains("job_name=sweep-a→sweep-b"), "{joined}");
    for forbidden in [
        "ghp_secret",
        "pass1",
        "pass2",
        "alice",
        "bob",
        "api-key",
        "HF_TOKEN",
        "DATABASE_URL",
        "FREEFORM_NOTE",
        "cache_dir",
        "command",
    ] {
        assert!(
            !joined.contains(forbidden),
            "private/secret token '{forbidden}' leaked into trends diff: {joined}"
        );
    }
}

#[test]
fn trends_marks_lower_bound_energy_and_normalizes_negative_zero_delta() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let r1 = write_trend_run(tmp.path(), "301", 1_700_001_000, 80.0, 1, 1000.0, "aaa1111");
    let r2 = write_trend_run(tmp.path(), "302", 1_700_002_000, 79.99, 1, 999.7, "bbb2222");
    // Drop middle GPU samples in r2 to create an uncovered 35s telemetry gap
    // inside the 60s window so gpu_energy is reported as a lower bound.
    let gpu_path = tmp.path().join(".hpc-compose/302/metrics/gpu.jsonl");
    let gpu_lines: Vec<String> = fs::read_to_string(&gpu_path)
        .expect("read gpu")
        .lines()
        .enumerate()
        .filter(|(idx, _)| *idx <= 2 || *idx >= 10)
        .map(|(_, line)| line.to_string())
        .collect();
    fs::write(&gpu_path, format!("{}\n", gpu_lines.join("\n"))).expect("rewrite gpu");

    let report = build_job_trends_report(&[r1, r2], &JobTrendsOptions::default());
    let energy = report
        .sparklines
        .iter()
        .find(|s| s.name == "gpu_energy_wh")
        .expect("gpu_energy_wh sparkline");
    assert!(
        energy.latest_lower_bound,
        "gapped latest run must mark gpu_energy_wh sparkline as lower-bound"
    );
    let tok = report
        .sparklines
        .iter()
        .find(|s| s.name == "tokens_per_sec")
        .expect("tokens_per_sec sparkline");
    let delta = tok.delta_vs_prev_pct.expect("delta");
    assert!(
        delta < 0.0 && delta.abs() < 0.05,
        "expected tiny negative delta: {delta}"
    );
    assert_eq!(report.gpu_energy_lower_bounds, vec![false, true]);
    assert_eq!(report.groups.len(), 1);
    assert_eq!(report.groups[0].gpu_energy_lower_bounds, vec![false, true]);
}

#[test]
fn trends_groups_by_spec_name_compares_within_group_and_omits_empty_columns() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut b1 = write_trend_run(tmp.path(), "401", 1_700_001_000, 30.0, 1, 100.0, "");
    let mut v1 = write_trend_run(tmp.path(), "402", 1_700_002_000, 80.0, 1, 500.0, "");
    let mut b2 = write_trend_run(tmp.path(), "403", 1_700_003_000, 35.0, 2, 110.0, "");
    let mut v2 = write_trend_run(tmp.path(), "404", 1_700_004_000, 85.0, 2, 620.0, "");
    // Clear git provenance on all runs so GIT column is all-empty.
    for rec in [&mut b1, &mut v1, &mut b2, &mut v2] {
        rec.provenance = None;
    }
    b1.config_snapshot_yaml = Some(
        "name: bench-blackout\nservices:\n  driver:\n    environment:\n      TP_SIZE: \"1\"\n"
            .to_string(),
    );
    b2.config_snapshot_yaml = Some(
        "name: bench-blackout\nservices:\n  driver:\n    environment:\n      TP_SIZE: \"2\"\n"
            .to_string(),
    );
    v1.config_snapshot_yaml = Some(
        "name: bench-vllm-eval\nservices:\n  vllm:\n    environment:\n      TP_SIZE: \"1\"\n"
            .to_string(),
    );
    v2.config_snapshot_yaml = Some(
        "name: bench-vllm-eval\nservices:\n  vllm:\n    environment:\n      TP_SIZE: \"2\"\n"
            .to_string(),
    );

    let report = build_job_trends_report(&[b1, v1, b2, v2], &JobTrendsOptions::default());

    // Dissimilar experiments are separated into two groups and never mixed
    // into one top-level sparkline.
    assert_eq!(report.groups.len(), 2);
    assert_eq!(report.groups[0].name, "bench-blackout");
    assert_eq!(report.groups[0].job_ids, vec!["401", "403"]);
    assert_eq!(report.groups[1].name, "bench-vllm-eval");
    assert_eq!(report.groups[1].job_ids, vec!["402", "404"]);
    assert!(
        report.sparklines.is_empty(),
        "mixed-group top-level sparklines must be empty; each group carries its own"
    );
    assert!(!report.groups[0].sparklines.is_empty());
    assert!(!report.groups[1].sparklines.is_empty());

    // Each run compares against the previous run in the SAME group.
    assert_eq!(report.runs[0].compared_against_job_id, None);
    assert_eq!(report.runs[1].compared_against_job_id, None);
    assert_eq!(
        report.runs[2].compared_against_job_id.as_deref(),
        Some("401")
    );
    assert_eq!(report.runs[2].config_changes_vs_prev, vec!["TP_SIZE=1→2"]);
    assert_eq!(
        report.runs[3].compared_against_job_id.as_deref(),
        Some("402")
    );
    assert_eq!(report.runs[3].config_changes_vs_prev, vec!["TP_SIZE=1→2"]);

    // All-empty GIT column is omitted from non_empty_columns metadata.
    assert!(
        !report.non_empty_columns.contains(&"git".to_string()),
        "empty git column must be omitted: {:?}",
        report.non_empty_columns
    );
    assert!(report.non_empty_columns.contains(&"wall".to_string()));
    assert!(report.non_empty_columns.contains(&"energy".to_string()));
}

#[test]
fn parse_since_cutoff_handles_durations_iso_dates_rfc3339_and_rejects_invalid() {
    let now = 1_765_000_000_u64;
    assert_eq!(parse_since_cutoff("30s", now).expect("30s"), now - 30);
    assert_eq!(parse_since_cutoff("15m", now).expect("15m"), now - 15 * 60);
    assert_eq!(
        parse_since_cutoff("24H", now).expect("24H"),
        now - 24 * 3600
    );
    assert_eq!(
        parse_since_cutoff("30d", now).expect("30d"),
        now - 30 * 86_400
    );
    assert_eq!(
        parse_since_cutoff("2W", now).expect("2W"),
        now - 14 * 86_400
    );
    assert_eq!(
        parse_since_cutoff("2026-12-01", now).expect("iso date"),
        parse_rfc3339_utc_unix("2026-12-01T00:00:00Z").expect("utc midnight")
    );
    assert_eq!(
        parse_since_cutoff("2026-12-01T06:30:00Z", now).expect("rfc3339"),
        parse_rfc3339_utc_unix("2026-12-01T06:30:00Z").expect("utc ts")
    );
    assert_eq!(
        parse_since_cutoff("2026-12-01t06:30:00z", now).expect("lowercase rfc3339"),
        parse_rfc3339_utc_unix("2026-12-01T06:30:00Z").expect("utc ts")
    );

    for invalid in [
        "",
        "   ",
        "0d",
        "0s",
        "-5d",
        "30",
        "1.5d",
        "2y",
        "d",
        "999999999999999999999999d",
        "18446744073709551615d",
        "2026-02-30",
        "2026-13-01",
        "1969-12-31",
        "2026-12-01T10:00:00+02:00",
    ] {
        assert!(
            parse_since_cutoff(invalid, now).is_err(),
            "expected invalid --since '{invalid}' to error"
        );
    }
}

#[test]
fn since_filter_excludes_older_runs_before_limit() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let r1 = write_trend_run(tmp.path(), "501", 1_700_000_000, 60.0, 1, 500.0, "aaa1111");
    let r2 = write_trend_run(tmp.path(), "502", 1_700_100_000, 70.0, 1, 600.0, "bbb2222");
    let r3 = write_trend_run(tmp.path(), "503", 1_700_200_000, 80.0, 1, 700.0, "ccc3333");

    let report = build_job_trends_report_with_period(
        &[r1, r2, r3],
        &JobTrendsOptions {
            limit: 1,
            ..JobTrendsOptions::default()
        },
        &JobTrendsPeriodOptions {
            since_unix: Some(1_700_100_000),
            since_label: Some("2d".to_string()),
            include_totals: true,
        },
    );
    // Two runs match `--since`, and `--limit 1` keeps only the newest one.
    assert_eq!(report.total_runs_found, 2);
    assert_eq!(report.runs.len(), 1);
    assert_eq!(report.runs[0].job_id, "503");
    let totals = report.totals.expect("totals enabled");
    assert_eq!(totals.since.as_deref(), Some("2d"));
    assert_eq!(totals.runs, 1);
    assert_eq!(totals.completed_runs, 1);
    assert_eq!(totals.failed_runs, 0);
    assert_eq!(totals.scope_note, TRENDS_TOTALS_SCOPE_NOTE);
}

#[test]
fn totals_aggregates_gpu_hours_energy_coverage_failures_and_zero_gpu_runs() {
    let tmp = tempfile::tempdir().expect("tempdir");
    // Run 1: completed GPU run (1 GPU, 60s wall, 80% util, complete energy).
    let r1 = write_trend_run(tmp.path(), "601", 1_700_001_000, 80.0, 1, 500.0, "aaa1111");

    // Run 2: failed GPU run (1 GPU, 60s wall, 0% util -> fully idle, gapped -> lower bound).
    let r2 = write_trend_run(tmp.path(), "602", 1_700_002_000, 0.0, 1, 100.0, "bbb2222");
    fs::write(
        tmp.path().join(".hpc-compose/602/state.json"),
        serde_json::json!({
            "job_status": "failed",
            "lifecycle": "terminal",
            "job_started_at": 1_700_002_005_u64,
            "job_finished_at": 1_700_002_065_u64,
            "job_exit_code": 1,
            "services": []
        })
        .to_string(),
    )
    .expect("rewrite failed state");
    let gpu2_path = tmp.path().join(".hpc-compose/602/metrics/gpu.jsonl");
    let gpu2_lines: Vec<String> = fs::read_to_string(&gpu2_path)
        .expect("read gpu2")
        .lines()
        .enumerate()
        .filter(|(idx, _)| *idx <= 2 || *idx >= 10)
        .map(|(_, line)| line.to_string())
        .collect();
    fs::write(&gpu2_path, format!("{}\n", gpu2_lines.join("\n"))).expect("rewrite gpu2");

    // Run 3: CPU-only (zero-GPU) completed run with 120s wall time and no GPU metrics.
    let r3_dir = tmp.path().join(".hpc-compose/603");
    fs::create_dir_all(&r3_dir).expect("r3 dir");
    fs::write(
        r3_dir.join("state.json"),
        serde_json::json!({
            "job_status": "completed",
            "lifecycle": "terminal",
            "job_started_at": 1_700_003_000_u64,
            "job_finished_at": 1_700_003_120_u64,
            "job_exit_code": 0,
            "services": []
        })
        .to_string(),
    )
    .expect("r3 state");
    let mut r3 = r1.clone();
    r3.job_id = "603".to_string();
    r3.submitted_at = 1_700_003_000;
    r3.config_snapshot_yaml = Some("services:\n  cpu_prep:\n    image: alpine\n".to_string());

    let report = build_job_trends_report_with_period(
        &[r1, r2, r3.clone()],
        &JobTrendsOptions::default(),
        &JobTrendsPeriodOptions {
            since_unix: None,
            since_label: Some("30d".to_string()),
            include_totals: true,
        },
    );
    let totals = report.totals.expect("totals");
    assert_eq!(totals.runs, 3);
    assert_eq!(totals.completed_runs, 2);
    assert_eq!(totals.failed_runs, 1);
    assert_eq!(totals.wall_seconds_total, 240);
    // 2 GPU runs * 1 GPU * 60s = 120 GPU-s = 0.0333 GPU-h.
    let alloc = totals.allocated_gpu_hours.expect("allocated_gpu_hours");
    assert!((alloc - (120.0 / 3600.0)).abs() < 1e-3, "alloc={alloc}");
    // Run 1 is active (60s -> 0.0167 GPU-h); Run 2 is idle during sampled intervals.
    let used = totals.used_gpu_hours.expect("used_gpu_hours");
    assert!(used > 0.0 && used <= alloc, "used={used} alloc={alloc}");
    assert_eq!(totals.gpu_usage_measured_runs, 2);
    // Energy measured for 2 of 3 runs (and run 2 is a lower bound).
    assert_eq!(totals.energy_measured_runs, 2);
    assert!(totals.gpu_energy_wh.is_some_and(|wh| wh > 0.0));
    assert!(totals.gpu_energy_is_lower_bound);
    assert_eq!(totals.scope_note, TRENDS_TOTALS_SCOPE_NOTE);

    // Zero-GPU-only period leaves GPU hours & energy as None.
    let cpu_only = build_job_trends_report_with_period(
        &[r3.clone()],
        &JobTrendsOptions::default(),
        &JobTrendsPeriodOptions {
            since_unix: None,
            since_label: None,
            include_totals: true,
        },
    );
    let cpu_totals = cpu_only.totals.expect("cpu totals");
    assert_eq!(cpu_totals.runs, 1);
    assert_eq!(cpu_totals.completed_runs, 1);
    assert_eq!(cpu_totals.allocated_gpu_hours, None);
    assert_eq!(cpu_totals.used_gpu_hours, None);
    assert_eq!(cpu_totals.gpu_usage_measured_runs, 0);
    assert_eq!(cpu_totals.gpu_energy_wh, None);
    assert!(!cpu_totals.gpu_energy_is_lower_bound);
    assert_eq!(cpu_totals.energy_measured_runs, 0);
    assert_eq!(cpu_totals.wall_seconds_total, 120);

    // Default report omits `totals` completely from JSON for schema backward compatibility.
    let default_report = build_job_trends_report(&[r3], &JobTrendsOptions::default());
    assert!(default_report.totals.is_none());
    let json = serde_json::to_string(&default_report).expect("serialize default report");
    assert!(!json.contains("\"totals\""), "{json}");
}

#[test]
fn totals_uses_snapshot_gpu_count_without_telemetry_and_excludes_partial_node_scope_energy() {
    let tmp = tempfile::tempdir().expect("tempdir");
    // Run 1: complete GPU telemetry (1 GPU, 60s).
    let r1 = write_trend_run(tmp.path(), "701", 1_700_001_000, 75.0, 1, 400.0, "aaa1111");

    // Run 2: no telemetry files, but config snapshot declares 2 nodes x gpu:a100:2 = 4 GPUs and 180s wall.
    let r2_dir = tmp.path().join(".hpc-compose/702");
    fs::create_dir_all(&r2_dir).expect("r2 dir");
    fs::write(
        r2_dir.join("state.json"),
        serde_json::json!({
            "job_status": "completed",
            "lifecycle": "terminal",
            "job_started_at": 1_700_002_000_u64,
            "job_finished_at": 1_700_002_180_u64,
            "job_exit_code": 0,
            "services": []
        })
        .to_string(),
    )
    .expect("r2 state");
    let mut r2 = r1.clone();
    r2.job_id = "702".to_string();
    r2.submitted_at = 1_700_002_000;
    r2.config_snapshot_yaml = Some(
        "slurm:\n  nodes: 2\n  gres: gpu:a100:2\nservices:\n  train:\n    image: pytorch\n"
            .to_string(),
    );

    // Run 3: partial_node_scope GPU telemetry (batch_node on 2 expected nodes) must NOT count in energy sum.
    let r3 = write_trend_run(tmp.path(), "703", 1_700_003_000, 90.0, 1, 500.0, "ccc3333");
    let r3_metrics = tmp.path().join(".hpc-compose/703/metrics");
    fs::write(
        r3_metrics.join("meta.json"),
        serde_json::json!({
            "interval_seconds": 5,
            "collectors": [{
                "name": "gpu",
                "enabled": true,
                "available": true,
                "coverage": {
                    "scope": "batch_node",
                    "expected_nodes": 2,
                    "observed_nodes": 1,
                    "degraded": true,
                    "degraded_ticks": 12
                }
            }]
        })
        .to_string(),
    )
    .expect("r3 meta");
    fs::write(
        r3_metrics.join("coverage.jsonl"),
        "{\"ts\":1700003005,\"collector\":\"gpu\",\"scope\":\"batch_node\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true}\n",
    )
    .expect("r3 cov");

    let report = build_job_trends_report_with_period(
        &[r1, r2, r3],
        &JobTrendsOptions::default(),
        &JobTrendsPeriodOptions {
            since_unix: None,
            since_label: None,
            include_totals: true,
        },
    );
    let totals = report.totals.expect("totals");
    assert_eq!(totals.runs, 3);
    // Only run 1 contributes allocation-wide measured energy; run 2 has no telemetry and run 3 is partial_node_scope.
    assert_eq!(totals.energy_measured_runs, 1);
    assert!(totals.gpu_energy_is_lower_bound);
    assert_eq!(totals.gpu_usage_measured_runs, 1);
    // Allocated GPU-hours includes run 1 (1 GPU * 60s) + run 2 (4 GPUs * 180s = 720 GPU-s) = 780 GPU-s = 0.2167 GPU-h.
    let alloc = totals.allocated_gpu_hours.expect("alloc");
    assert!((alloc - (780.0 / 3600.0)).abs() < 1e-3, "alloc={alloc}");
    assert_eq!(parse_gres_gpu_count("gpu:h100:4(S:0-3),tmp:50G"), Some(4));
    assert_eq!(parse_gres_gpu_count("gpu"), Some(1));
    assert_eq!(parse_gres_gpu_count("shard:2"), None);
}

#[test]
fn totals_lower_bound_run_does_not_credit_outage_hours_as_active_gpu_hours() {
    let tmp = tempfile::tempdir().expect("tempdir");
    // Single 1-GPU run, 60s wall, 0% util everywhere observed, with a big interior outage gap
    // (only ~20s observed, all 20s idle -> LowerBound). Active used_gpu_hours MUST be 0.0,
    // NOT (60 - 20) / 3600!
    let r = write_trend_run(tmp.path(), "751", 1_700_005_000, 0.0, 1, 100.0, "ddd4444");
    let gpu_path = tmp.path().join(".hpc-compose/751/metrics/gpu.jsonl");
    let lines: Vec<String> = fs::read_to_string(&gpu_path)
        .expect("read gpu")
        .lines()
        .enumerate()
        .filter(|(idx, _)| *idx <= 2 || *idx >= 10)
        .map(|(_, line)| line.to_string())
        .collect();
    fs::write(&gpu_path, format!("{}\n", lines.join("\n"))).expect("rewrite gpu");

    let report = build_job_trends_report_with_period(
        &[r],
        &JobTrendsOptions::default(),
        &JobTrendsPeriodOptions {
            since_unix: None,
            since_label: None,
            include_totals: true,
        },
    );
    let totals = report.totals.expect("totals");
    assert_eq!(totals.gpu_usage_measured_runs, 1);
    assert!(totals.used_gpu_hours_is_lower_bound);
    assert_eq!(
        totals.used_gpu_hours,
        Some(0.0),
        "unobserved outage time in a LowerBound idle run must not count as active used_gpu_hours"
    );
}

#[test]
fn count_observed_gpus_keeps_physical_count_for_non_numeric_mig_slices_and_local_state_ignores_recovered_failure()
 {
    let rows: Vec<GpuDeviceSampleRow> = vec![
        serde_json::from_str(
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","uuid":"GPU-parent","device_kind":"physical","utilization_gpu":"80"}"#,
        )
        .unwrap(),
        serde_json::from_str(
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","uuid":"MIG-0","parent_uuid":"GPU-parent","device_kind":"mig","utilization_gpu":"[N/A]"}"#,
        )
        .unwrap(),
        serde_json::from_str(
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","uuid":"MIG-1","parent_uuid":"GPU-parent","device_kind":"mig","utilization_gpu":"[N/A]"}"#,
        )
        .unwrap(),
    ];
    assert_eq!(
        count_observed_gpus(&rows),
        Some(1),
        "non-numeric MIG slices must not multiply physical GPU count"
    );

    let recovered: super::super::runtime_state::ServiceRuntimeStateFile =
        serde_json::from_value(serde_json::json!({
            "job_status": "COMPLETED",
            "lifecycle": "terminal",
            "job_exit_code": 0,
            "services": [{
                "service_name": "worker",
                "last_exit_code": 0,
                "first_failure_at": 100
            }]
        }))
        .expect("state");
    assert_eq!(
        derive_local_run_state(Some(&recovered)),
        ("COMPLETED".to_string(), false)
    );
}

#[test]
fn requested_gpus_from_snapshot_and_parse_gres_gpu_count_cover_all_spec_forms() {
    // parse_gres_gpu_count: bare gpu, model only, count, model+count, socket suffix, multi-entry, non-gpu, invalid
    assert_eq!(parse_gres_gpu_count("gpu"), Some(1));
    assert_eq!(parse_gres_gpu_count("gpu:a100"), Some(1));
    assert_eq!(parse_gres_gpu_count("gpu:4"), Some(4));
    assert_eq!(
        parse_gres_gpu_count("gpu:h100:2(S:0-1),gpu:a100:3"),
        Some(5)
    );
    assert_eq!(parse_gres_gpu_count("cpu:8,tmp:100G"), None);
    assert_eq!(parse_gres_gpu_count("gpu:a100:notanumber"), None);
    assert_eq!(parse_gres_gpu_count("GPU:2"), Some(2));

    // 1. slurm.gpus takes precedence directly
    let snap_gpus = TypedConfigSnapshot::from_yaml_str(
        "slurm:\n  nodes: 2\n  gpus: 6\nservices:\n  app:\n    image: alpine:3.21\n",
    )
    .unwrap();
    assert_eq!(requested_gpus_from_snapshot(&snap_gpus, 1), Some(6));

    // 2. slurm.gpus_per_node * nodes
    let snap_per_node = TypedConfigSnapshot::from_yaml_str(
        "slurm:\n  nodes: 3\n  gpus_per_node: 4\nservices:\n  app:\n    image: alpine:3.21\n",
    )
    .unwrap();
    assert_eq!(requested_gpus_from_snapshot(&snap_per_node, 1), Some(12));

    // 3. slurm.gres * expected_nodes when slurm.nodes omitted
    let snap_gres = TypedConfigSnapshot::from_yaml_str(
        "slurm:\n  gres: gpu:a100:2\nservices:\n  app:\n    image: alpine:3.21\n",
    )
    .unwrap();
    assert_eq!(requested_gpus_from_snapshot(&snap_gres, 2), Some(4));

    // 4. slurm.gpus_per_task with ntasks vs ntasks_per_node * nodes vs default 1
    let snap_per_task_ntasks = TypedConfigSnapshot::from_yaml_str(
        "slurm:\n  ntasks: 4\n  gpus_per_task: 2\nservices:\n  app:\n    image: alpine:3.21\n",
    )
    .unwrap();
    assert_eq!(
        requested_gpus_from_snapshot(&snap_per_task_ntasks, 1),
        Some(8)
    );

    let snap_per_task_per_node = TypedConfigSnapshot::from_yaml_str(
        "slurm:\n  nodes: 2\n  ntasks_per_node: 3\n  gpus_per_task: 1\nservices:\n  app:\n    image: alpine:3.21\n",
    )
    .unwrap();
    assert_eq!(
        requested_gpus_from_snapshot(&snap_per_task_per_node, 1),
        Some(6)
    );

    let snap_per_task_default = TypedConfigSnapshot::from_yaml_str(
        "slurm:\n  gpus_per_task: 2\nservices:\n  app:\n    image: alpine:3.21\n",
    )
    .unwrap();
    assert_eq!(
        requested_gpus_from_snapshot(&snap_per_task_default, 1),
        Some(2)
    );

    // 5. Service-level gpus, gpus_per_node, and gres summed across services
    let snap_services = TypedConfigSnapshot::from_yaml_str(
        "services:\n  a:\n    image: alpine:3.21\n    slurm:\n      gpus: 1\n  b:\n    image: alpine:3.21\n    slurm:\n      nodes: 2\n      gpus_per_node: 2\n  c:\n    image: alpine:3.21\n    slurm:\n      nodes: 2\n      gres: gpu:h100:1\n  d:\n    image: alpine:3.21\n",
    )
    .unwrap();
    assert_eq!(requested_gpus_from_snapshot(&snap_services, 1), Some(7));

    // 6. No GPUs anywhere -> None
    let snap_none =
        TypedConfigSnapshot::from_yaml_str("services:\n  app:\n    image: alpine:3.21\n").unwrap();
    assert_eq!(requested_gpus_from_snapshot(&snap_none, 1), None);
}

#[test]
fn derive_local_run_state_covers_missing_explicit_terminal_running_and_service_failures() {
    assert_eq!(derive_local_run_state(None), ("UNKNOWN".to_string(), false));

    // Explicit terminal failure status
    let timeout: super::super::runtime_state::ServiceRuntimeStateFile =
        serde_json::from_value(serde_json::json!({
            "job_status": "timeout",
            "services": []
        }))
        .unwrap();
    assert_eq!(
        derive_local_run_state(Some(&timeout)),
        ("TIMEOUT".to_string(), true)
    );

    // No job_status, job_finished_at + non-zero job_exit_code -> FAILED
    let failed_exit: super::super::runtime_state::ServiceRuntimeStateFile =
        serde_json::from_value(serde_json::json!({
            "job_finished_at": 200,
            "job_exit_code": 137,
            "services": []
        }))
        .unwrap();
    assert_eq!(
        derive_local_run_state(Some(&failed_exit)),
        ("FAILED".to_string(), true)
    );

    // No job_status, job_finished_at + exit 0 -> COMPLETED
    let completed_exit: super::super::runtime_state::ServiceRuntimeStateFile =
        serde_json::from_value(serde_json::json!({
            "job_finished_at": 200,
            "job_exit_code": 0,
            "services": []
        }))
        .unwrap();
    assert_eq!(
        derive_local_run_state(Some(&completed_exit)),
        ("COMPLETED".to_string(), false)
    );

    // Non-terminal with backoff service -> RUNNING, not failed
    let running_backoff: super::super::runtime_state::ServiceRuntimeStateFile =
        serde_json::from_value(serde_json::json!({
            "services": [{
                "service_name": "worker",
                "last_exit_code": 1,
                "backoff_until_unix": 999
            }]
        }))
        .unwrap();
    assert_eq!(
        derive_local_run_state(Some(&running_backoff)),
        ("RUNNING".to_string(), false)
    );

    // Failed assertion forces failed = true even when job_exit_code is 0
    let failed_assertion: super::super::runtime_state::ServiceRuntimeStateFile =
        serde_json::from_value(serde_json::json!({
            "job_finished_at": 200,
            "job_exit_code": 0,
            "services": [{
                "service_name": "worker",
                "assertions": { "status": "failed" }
            }]
        }))
        .unwrap();
    assert_eq!(
        derive_local_run_state(Some(&failed_assertion)),
        ("FAILED".to_string(), true)
    );

    // Service with first_failure_at and no exit code 0 -> failed
    let first_fail: super::super::runtime_state::ServiceRuntimeStateFile =
        serde_json::from_value(serde_json::json!({
            "job_finished_at": 200,
            "services": [{
                "service_name": "worker",
                "first_failure_at": 150
            }]
        }))
        .unwrap();
    assert_eq!(
        derive_local_run_state(Some(&first_fail)),
        ("FAILED".to_string(), true)
    );

    // Service stopped intentionally (stop_reason) is not a failure
    let stopped: super::super::runtime_state::ServiceRuntimeStateFile =
        serde_json::from_value(serde_json::json!({
            "job_finished_at": 200,
            "services": [{
                "service_name": "sidecar",
                "stop_reason": "completed_trigger",
                "last_exit_code": 143
            }]
        }))
        .unwrap();
    assert_eq!(
        derive_local_run_state(Some(&stopped)),
        ("COMPLETED".to_string(), false)
    );
}

#[test]
fn count_observed_gpus_index_fallback_and_derive_run_gpu_count_host_facts_fallback() {
    assert_eq!(count_observed_gpus(&[]), None);

    // Rows without UUID fall back to device index; MIG with utilization replaces physical parent
    let rows: Vec<GpuDeviceSampleRow> = vec![
        serde_json::from_str(
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","utilization_gpu":"20"}"#,
        )
        .unwrap(),
        serde_json::from_str(
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","uuid":"  ","index":"1","utilization_gpu":"30"}"#,
        )
        .unwrap(),
        serde_json::from_str(
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n1","uuid":"GPU-P","device_kind":"physical","utilization_gpu":"50"}"#,
        )
        .unwrap(),
        serde_json::from_str(
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n1","uuid":"MIG-A","parent_uuid":"GPU-P","device_kind":"mig","utilization_gpu":"40"}"#,
        )
        .unwrap(),
        serde_json::from_str(
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n1","uuid":"MIG-B","parent_uuid":"GPU-P","device_kind":"mig","utilization_gpu":"60"}"#,
        )
        .unwrap(),
    ];
    // n0: index 0 + index 1 (2), n1: MIG-A + MIG-B replacing GPU-P (2) => 4
    assert_eq!(count_observed_gpus(&rows), Some(4));

    // derive_run_gpu_count falls back to host_facts when no observed GPUs and no snapshot GPUs
    let tmp = tempfile::tempdir().expect("tmpdir");
    let job_id = "6101";
    let job_dir = tmp.path().join(".hpc-compose").join(job_id);
    fs::create_dir_all(&job_dir).expect("job dir");
    fs::write(
        job_dir.join(crate::tracked_paths::HOST_FACTS_FILE_NAME),
        serde_json::json!({
            "node_count": 2,
            "gpus": [
                {"name": "NVIDIA A100"},
                {"name": "NVIDIA A100"}
            ]
        })
        .to_string(),
    )
    .expect("write host_facts");
    let record = SubmissionRecord {
        schema_version: super::super::model::SUBMISSION_SCHEMA_VERSION,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: job_id.to_string(),
        submitted_at: 1_700_000_000,
        compose_file: tmp.path().join("compose.yaml"),
        overlay_files: Vec::new(),
        submit_dir: tmp.path().to_path_buf(),
        script_path: tmp.path().join("job.sbatch"),
        cache_dir: tmp.path().join("cache"),
        runtime_root: None,
        batch_log: tmp.path().join("batch.out"),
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
    let measured = MeasuredRun::load(&record, false, None, false, None);
    assert_eq!(derive_run_gpu_count(&record, &measured, true), Some(4));
}

#[test]
fn config_deltas_truncate_format_pair_flatten_yaml_sparkline_and_app_metric_columns() {
    // truncate_inline
    assert_eq!(truncate_inline("short", 10), "short");
    assert_eq!(truncate_inline("abcdefghij", 5), "abcd…");

    // format_changed_pair: short, long with >=6 common prefix, long without common prefix
    assert_eq!(format_changed_pair("2", "4", 10), "2→4");
    assert_eq!(
        format_changed_pair("ghcr.io/org/image:v1.0.0", "ghcr.io/org/image:v2.0.0", 14),
        "…1.0.0→…2.0.0"
    );
    assert_eq!(
        format_changed_pair("aaaaaaaaaaaaaaaaaa", "bbbbbbbbbbbbbbbbbb", 6),
        "aaaaa…→bbbbb…"
    );

    // summarize_config_deltas: redacted fingerprints (+, -, changed) and non-redacted (+, -, changed, truncation)
    let prev = BTreeMap::from([
        ("slurm.nodes".to_string(), "1".to_string()),
        ("slurm.time".to_string(), "01:00:00".to_string()),
        ("slurm.same".to_string(), "keep".to_string()),
        (
            "redacted_fingerprints.services.app.command".to_string(),
            "<redacted:11111111>".to_string(),
        ),
        (
            "redacted_fingerprints.services.app.volumes".to_string(),
            "<redacted:22222222>".to_string(),
        ),
        ("a.k1".to_string(), "1".to_string()),
        ("a.k2".to_string(), "1".to_string()),
        ("a.k3".to_string(), "1".to_string()),
        ("a.k4".to_string(), "1".to_string()),
    ]);
    let curr = BTreeMap::from([
        ("slurm.nodes".to_string(), "2".to_string()),
        ("slurm.same".to_string(), "keep".to_string()),
        ("slurm.qos".to_string(), "high".to_string()),
        (
            "redacted_fingerprints.services.app.command".to_string(),
            "<redacted:33333333>".to_string(),
        ),
        (
            "redacted_fingerprints.custom_key".to_string(),
            "<redacted:44444444>".to_string(),
        ),
        ("a.k1".to_string(), "2".to_string()),
        ("a.k2".to_string(), "2".to_string()),
        ("a.k3".to_string(), "2".to_string()),
        ("a.k4".to_string(), "2".to_string()),
    ]);
    let (diffs, total) = summarize_config_deltas(&prev, &curr);
    assert_eq!(total, 10);
    assert_eq!(diffs.len(), MAX_CONFIG_DELTAS_PER_RUN);

    // Check individual redacted delta formats without truncation
    let (redacted_diffs, r_total) = summarize_config_deltas(
        &BTreeMap::from([
            (
                "redacted_fingerprints.services.app.command".to_string(),
                "<redacted:11111111>".to_string(),
            ),
            (
                "redacted_fingerprints.services.app.volumes".to_string(),
                "<redacted:22222222>".to_string(),
            ),
        ]),
        &BTreeMap::from([
            (
                "redacted_fingerprints.services.app.command".to_string(),
                "<redacted:33333333>".to_string(),
            ),
            (
                "redacted_fingerprints.top".to_string(),
                "<redacted:44444444>".to_string(),
            ),
        ]),
    );
    assert_eq!(r_total, 3);
    assert!(redacted_diffs.contains(&"app.command (redacted changed)".to_string()));
    assert!(redacted_diffs.contains(&"-app.volumes (redacted)".to_string()));
    assert!(redacted_diffs.contains(&"+top (redacted)".to_string()));

    // select_app_metric_columns: explicit (trim/dedup/skip empty) and auto-ranked
    let counts = BTreeMap::from([
        ("z_metric".to_string(), 5),
        ("a_metric".to_string(), 5),
        ("b_metric".to_string(), 3),
        ("c_metric".to_string(), 2),
        ("d_metric".to_string(), 1),
    ]);
    assert_eq!(
        select_app_metric_columns(
            &["  loss ".into(), "".into(), "loss".into(), "acc".into()],
            &counts
        ),
        vec!["loss".to_string(), "acc".to_string()]
    );
    assert_eq!(
        select_app_metric_columns(&[], &counts),
        vec![
            "a_metric".to_string(),
            "z_metric".to_string(),
            "b_metric".to_string(),
            "c_metric".to_string(),
        ]
    );

    // render_sparkline_glyphs: all-None, constant span, mixed None/NaN
    assert_eq!(
        render_sparkline_glyphs(&[None, None, None], None, None),
        ("···".to_string(), "???".to_string())
    );
    let (const_u, const_a) = render_sparkline_glyphs(
        &[Some(5.0), None, Some(f64::NAN), Some(5.0)],
        Some(5.0),
        Some(5.0),
    );
    assert_eq!(const_u, "▄··▄");
    assert_eq!(const_a, "=??=");

    // flatten_yaml_value: top-level sequence/scalar ignored, sequence joined, redacted_fingerprints token kept, invalid token skipped
    let mut out = BTreeMap::new();
    let mut path = Vec::new();
    let top_seq: serde_norway::Value = serde_norway::from_str("- a\n- b\n").unwrap();
    flatten_yaml_value(&top_seq, &mut path, &mut out);
    assert!(out.is_empty());

    let top_scalar = serde_norway::Value::String("hello".into());
    flatten_yaml_value(&top_scalar, &mut path, &mut out);
    assert!(out.is_empty());

    let doc: serde_norway::Value = serde_norway::from_str(
        "slurm:\n  nodes: 2\n  requeue: true\n  note: null\n  metrics:\n    collectors: [gpu, cpu]\nredacted_fingerprints:\n  services:\n    app:\n      command: '<redacted:deadbeef>'\n      bad: '<redacted:ZZZZ>'\n",
    )
    .unwrap();
    flatten_yaml_value(&doc, &mut path, &mut out);
    assert_eq!(out.get("slurm.nodes").map(String::as_str), Some("2"));
    assert_eq!(out.get("slurm.requeue").map(String::as_str), Some("true"));
    assert_eq!(
        out.get("slurm.metrics.collectors").map(String::as_str),
        Some("[gpu, cpu]")
    );
    assert_eq!(
        out.get("redacted_fingerprints.services.app.command")
            .map(String::as_str),
        Some("<redacted:deadbeef>")
    );
    assert!(!out.contains_key("redacted_fingerprints.services.app.bad"));
}

#[test]
fn compute_job_trends_totals_and_report_publish_redacted_and_explicit_metrics() {
    // Direct unit coverage of compute_job_trends_totals across Complete, LowerBound, PartialNodeScope
    let make_entry = |id: &str,
                      state: &str,
                      failed: bool,
                      wall: Option<u64>,
                      idle: Option<f64>,
                      wh: Option<f64>,
                      e_ev: Option<AllocationEvidence>| {
        JobTrendEntry {
            job_id: id.to_string(),
            submitted_at: 100,
            kind: SubmissionKind::Main,
            spec_group: Some("g".into()),
            compared_against_job_id: None,
            state: state.to_string(),
            failed,
            git_sha: None,
            git_dirty: None,
            wall_seconds: wall,
            gpu_util_mean_pct: None,
            peak_gpu_memory_mib: None,
            cpu_util_mean_pct: None,
            idle_gpu_seconds: idle,
            gpu_energy_wh: wh,
            gpu_energy_evidence: e_ev,
            telemetry_uptime_pct: None,
            gpu_util_p95_pct: None,
            config_changes_vs_prev: Vec::new(),
            config_change_count: 0,
            script_changed_vs_prev: false,
            app_metrics: BTreeMap::new(),
        }
    };
    let entries = vec![
        make_entry(
            "1",
            "COMPLETED",
            false,
            Some(3600),
            Some(600.0),
            Some(100.0),
            Some(AllocationEvidence::Complete),
        ),
        make_entry(
            "2",
            "FAILED",
            true,
            Some(3600),
            Some(100.0),
            Some(50.0),
            Some(AllocationEvidence::LowerBound),
        ),
        make_entry(
            "3",
            "RUNNING",
            false,
            Some(1800),
            Some(50.0),
            Some(999.0),
            Some(AllocationEvidence::PartialNodeScope),
        ),
    ];
    let inputs = vec![
        RunTotalsInput {
            gpu_count: Some(2),
            idle_gpu_evidence: AllocationEvidence::Complete,
            observed_gpu_device_seconds: None,
        },
        RunTotalsInput {
            gpu_count: Some(1),
            idle_gpu_evidence: AllocationEvidence::LowerBound,
            observed_gpu_device_seconds: Some(1800.0),
        },
        RunTotalsInput {
            gpu_count: Some(2),
            idle_gpu_evidence: AllocationEvidence::PartialNodeScope,
            observed_gpu_device_seconds: None,
        },
    ];
    let totals = compute_job_trends_totals(&entries, &inputs, Some("7d".into()));
    assert_eq!(totals.runs, 3);
    assert_eq!(totals.completed_runs, 1);
    assert_eq!(totals.failed_runs, 1);
    assert_eq!(totals.wall_seconds_total, 9000);
    assert_eq!(totals.allocated_gpu_hours, Some(4.0));
    assert_eq!(totals.gpu_usage_measured_runs, 2);
    assert!(totals.used_gpu_hours_is_lower_bound);
    assert_eq!(totals.energy_measured_runs, 2);
    assert_eq!(totals.gpu_energy_wh, Some(150.0));
    assert!(totals.gpu_energy_is_lower_bound);

    // build_job_trends_report_with_period with publish_redacted script change & explicit app_metrics
    let tmp = tempfile::tempdir().expect("tmpdir");
    let mut r1 = write_trend_run(tmp.path(), "701", 1_700_000_000, 80.0, 2, 100.0, "aaaa111");
    let mut r2 = write_trend_run(tmp.path(), "702", 1_700_000_100, 82.0, 2, 120.0, "aaaa111");
    let redacted_yaml = "name: red-exp\nslurm:\n  cache_dir: <redacted-cache-dir>\nservices:\n  app:\n    image: pytorch:2.5\n";
    r1.config_snapshot_yaml = Some(redacted_yaml.to_string());
    r2.config_snapshot_yaml = Some(redacted_yaml.to_string());
    r1.script_sha256 = Some("1111".into());
    r2.script_sha256 = Some("2222".into());

    // Write a second app metric so explicit `metrics` selection is exercised
    let app_metrics_path = tmp
        .path()
        .join(".hpc-compose/702")
        .join(crate::tracked_paths::APP_METRICS_FILE_NAME);
    fs::write(
        &app_metrics_path,
        "{\"ts\":1700000130,\"metric\":\"tok_s\",\"value\":120.0,\"unit\":\"tok/s\",\"direction\":\"higher_is_better\"}\n{\"ts\":1700000130,\"metric\":\"loss\",\"value\":0.42,\"direction\":\"lower_is_better\"}\n",
    )
    .expect("app_metrics");

    let report = build_job_trends_report_with_period(
        &[r1, r2],
        &JobTrendsOptions {
            limit: 10,
            metrics: vec!["loss".into()],
            include_all_kinds: false,
            archive_boundary: None,
        },
        &JobTrendsPeriodOptions {
            since_unix: Some(1_699_999_000),
            since_label: Some("1d".into()),
            include_totals: true,
        },
    );
    assert_eq!(report.runs.len(), 2);
    assert_eq!(report.selected_app_metrics, vec!["loss".to_string()]);
    assert_eq!(
        report.runs[1].config_changes_vs_prev,
        vec!["script changed (redacted inputs)".to_string()]
    );
    assert!(report.runs[1].app_metrics.contains_key("loss"));
    assert!(!report.runs[1].app_metrics.contains_key("tok_s"));
}

#[test]
fn parse_since_cutoff_covers_extra_edge_cases() {
    let now = 1_700_000_000;
    assert!(parse_since_cutoff("   ", now).is_err());
    assert!(parse_since_cutoff("2026-99-99", now).is_err());
    assert!(parse_since_cutoff("2026-04-10T10:00:00", now).is_err());
    assert!(parse_since_cutoff("2026-99-99T00:00:00Z", now).is_err());
    assert_eq!(
        parse_since_cutoff("2026-04-10t10:00:00z", now).unwrap(),
        parse_since_cutoff("2026-04-10T10:00:00Z", now).unwrap()
    );
    assert_eq!(parse_since_cutoff("10s", now).unwrap(), now - 10);
    assert_eq!(parse_since_cutoff("2m", now).unwrap(), now - 120);
    assert_eq!(parse_since_cutoff("3h", now).unwrap(), now - 10_800);
    assert_eq!(parse_since_cutoff("1w", now).unwrap(), now - 604_800);
    assert!(parse_since_cutoff("0d", now).is_err());
    assert!(parse_since_cutoff("5x", now).is_err());
    assert!(parse_since_cutoff("abch", now).is_err());
    assert!(parse_since_cutoff("99999999999999999999w", now).is_err());
}
