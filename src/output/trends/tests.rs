use super::text::write_sparkline_rows;
use super::*;
use std::collections::BTreeMap;

#[test]
fn sparkline_formatting_respects_lower_bound_and_normalizes_negative_zero_delta() {
    let style_uni = StyleContext::for_virtual_terminal(false, true, 120);
    let style_asc = StyleContext::for_virtual_terminal(false, false, 120);
    let spark = JobTrendSparkline {
        name: "gpu_energy_wh".to_string(),
        label: "GPU Energy\x1b[31m".to_string(),
        app_reported: false,
        unit: Some("Wh".to_string()),
        direction: Some("lower_is_better".to_string()),
        values: vec![Some(100.0), Some(99.97)],
        min: Some(99.97),
        max: Some(100.0),
        latest: Some(99.97),
        latest_lower_bound: true,
        delta_vs_prev_pct: Some(-0.03),
        sparkline_unicode: "█▁".to_string(),
        sparkline_ascii: "%.".to_string(),
    };

    assert_eq!(format_sparkline_value(&spark, &style_uni), "≥ 100.0 Wh");
    assert_eq!(format_sparkline_value(&spark, &style_asc), ">= 100.0 Wh");
    assert_eq!(format_sparkline_delta(&spark, &style_uni), "(0.0% vs prev)");
    assert!(!sanitize_inline(&spark.label).contains('\x1b'));
}

/// A sparkline of `values` whose stored glyphs span the full height, as
/// `job::trends` scales them.
fn spark(name: &str, unit: Option<&str>, values: &[Option<f64>]) -> JobTrendSparkline {
    let observed = || values.iter().copied().flatten();
    let max = observed().reduce(f64::max);
    let pick = |high: char, low: char, missing: char| {
        values
            .iter()
            .map(|value| match value {
                None => missing,
                value if *value == max => high,
                Some(_) => low,
            })
            .collect::<String>()
    };
    JobTrendSparkline {
        name: name.to_string(),
        label: name.to_string(),
        app_reported: false,
        unit: unit.map(str::to_string),
        direction: None,
        values: values.to_vec(),
        min: observed().reduce(f64::min),
        max,
        latest: observed().last(),
        latest_lower_bound: false,
        delta_vs_prev_pct: None,
        sparkline_unicode: pick('█', '▁', '·'),
        sparkline_ascii: pick('%', '.', '?'),
    }
}

#[test]
fn sparklines_state_the_range_their_height_stands_for() {
    let unicode = StyleContext::for_virtual_terminal(false, true, 120);
    let ascii = StyleContext::for_virtual_terminal(false, false, 120);
    let range = |spark: &JobTrendSparkline| {
        (
            format_sparkline_range(spark, &unicode),
            format_sparkline_range(spark, &ascii),
        )
    };
    let vram = spark("peak_gpu_memory_gib", None, &[Some(20.0), Some(20.5)]);
    assert_eq!(
        range(&vram),
        ("[20.0–20.5 GiB]".into(), "[20.0-20.5 GiB]".into())
    );
    let accuracy = spark("lm_eval_acc", Some("ratio"), &[Some(0.56), Some(0.688)]);
    assert_eq!(range(&accuracy).0, "[0.560–0.688]");
    let wall = spark("wall_seconds", None, &[Some(125.0), Some(45.0)]);
    assert_eq!(range(&wall).0, "[45s–2m 05s]");
    // Units that differ are both stated; negative ends never join a dash.
    let energy = spark("gpu_energy_wh", None, &[Some(900.0), Some(1200.0)]);
    assert_eq!(range(&energy).0, "[900.0 Wh–1.20 kWh]");
    let loss = spark("loss", None, &[Some(-2.0), Some(-1.0)]);
    assert_eq!(range(&loss).0, "[-2.000 to -1.000]");
    // One value has no range.
    assert_eq!(range(&spark("loss", None, &[Some(1.0), None])).0, "");

    let mut out = Vec::new();
    write_sparkline_rows(&mut out, &unicode, &[accuracy], &[]).expect("rows");
    let row = String::from_utf8(out).expect("utf8");
    assert!(row.contains("▁█ [0.560–0.688]"), "{row}");
}

#[test]
fn changes_below_five_percent_draw_a_flat_dimmed_line() {
    let unicode = StyleContext::for_test(false, true);
    let ascii = StyleContext::for_test(false, false);
    let colored = StyleContext::for_test(true, true);
    let jitter = spark(
        "peak_gpu_memory_gib",
        None,
        &[Some(20.5), Some(20.0), None, Some(20.5)],
    );
    assert_eq!(render_sparkline_bar(&jitter, &[], &unicode), "▄▄·▄");
    assert_eq!(render_sparkline_bar(&jitter, &[], &ascii), "--?-");
    assert_eq!(
        render_sparkline_bar(&jitter, &[], &colored),
        colored.muted("▄▄·▄")
    );
    // Lower-bound runs stay marked on a flat line.
    assert!(
        render_sparkline_bar(&jitter, &[true, false, false, false], &colored)
            .starts_with(&colored.warning("▄"))
    );
    // Exactly 5% is a change; a single value is not a flat series.
    let edge = spark("loss", None, &[Some(95.0), Some(100.0)]);
    assert_eq!(render_sparkline_bar(&edge, &[], &unicode), "▁█");
    assert!(!sparkline_is_flat(&spark("loss", None, &[Some(1.0)])));
    assert!(sparkline_is_flat(&spark(
        "loss",
        None,
        &[Some(0.0), Some(0.0)]
    )));
}

#[test]
fn grouped_trends_hides_empty_columns_marks_lower_bounds_and_avoids_vram_double_rounding() {
    use crate::job::{JobTrendAppMetric, JobTrendGroup, SubmissionKind};

    let make_run = |id: &str, group: &str, mib: u64, wh: f64, lb: bool, acc: Option<f64>| {
        let mut app_metrics = BTreeMap::new();
        if let Some(v) = acc {
            app_metrics.insert(
                "lm_eval_acc".to_string(),
                JobTrendAppMetric {
                    last: v,
                    min: v,
                    max: v,
                    count: 1,
                    unit: Some("ratio".to_string()),
                    direction: Some("higher_is_better".to_string()),
                },
            );
        }
        JobTrendEntry {
            job_id: id.to_string(),
            submitted_at: 100,
            kind: SubmissionKind::Main,
            spec_group: Some(group.to_string()),
            compared_against_job_id: None,
            script_changed_vs_prev: false,
            state: "COMPLETED".to_string(),
            failed: false,
            git_sha: None,
            git_dirty: None,
            config_changes_vs_prev: Vec::new(),
            config_change_count: 0,
            wall_seconds: Some(127),
            telemetry_uptime_pct: Some(if lb { 71.2 } else { 97.0 }),
            gpu_util_mean_pct: Some(53.2),
            gpu_util_p95_pct: Some(99.0),
            peak_gpu_memory_mib: Some(mib),
            gpu_energy_wh: Some(wh),
            gpu_energy_evidence: Some(if lb {
                AllocationEvidence::LowerBound
            } else {
                AllocationEvidence::Complete
            }),
            idle_gpu_seconds: Some(45.0),
            cpu_util_mean_pct: Some(2.1),
            app_metrics,
        }
    };

    let report = JobTrendsReport {
        total_runs_found: 2,
        selected_app_metrics: vec!["lm_eval_acc".to_string()],
        runs: vec![
            make_run("194", "bench-blackout", 600, 3.0, true, None),
            make_run("205", "bench-phase-eval", 21_042, 6.14, false, Some(0.56)),
        ],
        sparklines: Vec::new(),
        groups: vec![
            JobTrendGroup {
                name: "bench-blackout".to_string(),
                job_ids: vec!["194".to_string()],
                selected_app_metrics: Vec::new(),
                sparklines: vec![JobTrendSparkline {
                    name: "gpu_energy_wh".to_string(),
                    label: "gpu_energy".to_string(),
                    app_reported: false,
                    unit: Some("Wh".to_string()),
                    direction: Some("lower_is_better".to_string()),
                    values: vec![Some(3.0)],
                    min: Some(3.0),
                    max: Some(3.0),
                    latest: Some(3.0),
                    latest_lower_bound: true,
                    delta_vs_prev_pct: None,
                    sparkline_unicode: "▄".to_string(),
                    sparkline_ascii: "=".to_string(),
                }],
                gpu_energy_lower_bounds: vec![true],
            },
            JobTrendGroup {
                name: "bench-phase-eval".to_string(),
                job_ids: vec!["205".to_string()],
                selected_app_metrics: vec!["lm_eval_acc".to_string()],
                sparklines: vec![JobTrendSparkline {
                    name: "peak_gpu_memory_gib".to_string(),
                    label: "peak_vram".to_string(),
                    app_reported: false,
                    unit: Some("GiB".to_string()),
                    direction: None,
                    values: vec![Some(21_042.0 / 1024.0)],
                    min: Some(21_042.0 / 1024.0),
                    max: Some(21_042.0 / 1024.0),
                    latest: Some(21_042.0 / 1024.0),
                    latest_lower_bound: false,
                    delta_vs_prev_pct: None,
                    sparkline_unicode: "▄".to_string(),
                    sparkline_ascii: "=".to_string(),
                }],
                gpu_energy_lower_bounds: vec![false],
            },
        ],
        non_empty_columns: vec![
            "job".to_string(),
            "state".to_string(),
            "wall".to_string(),
            "gpu_util".to_string(),
            "vram".to_string(),
            "energy".to_string(),
        ],
        gpu_energy_lower_bounds: vec![true, false],
        totals: None,
    };

    let mut out = Vec::new();
    let style = StyleContext::for_virtual_terminal(false, true, 120);
    write_job_trends_report(&mut out, &report, &style).expect("render grouped trends");
    let text = String::from_utf8(out).expect("utf8");
    assert!(text.contains("bench-blackout (1 run):"), "{text}");
    assert!(text.contains("bench-phase-eval (1 run):"), "{text}");
    assert!(text.contains("[1/1 ≥ lower bound]"), "{text}");
    assert!(
        !text.contains("GIT"),
        "empty GIT column must be hidden:\n{text}"
    );
    // 21042 MiB = 20.5488 GiB -> single-step 20.5 GiB in both sparkline header and table row.
    assert_eq!(text.matches("20.5 GiB").count(), 2, "{text}");
    assert!(!text.contains("20.55"), "{text}");
    assert!(
        text.contains("0.560") && !text.contains("0.560 ratio"),
        "{text}"
    );
}

#[test]
fn totals_text_and_markdown_render_coverage_lower_bound_and_escape_pipes() {
    let report: JobTrendsReport = serde_json::from_value(serde_json::json!({
        "total_runs_found": 77,
        "selected_app_metrics": ["tok|s"],
        "runs": [
            {
                "job_id": "101",
                "submitted_at": 1700001000,
                "kind": "main",
                "spec_group": "train-llm",
                "state": "COMPLETED",
                "failed": false,
                "git_sha": "abcdef123456",
                "git_dirty": true,
                "config_changes_vs_prev": [],
                "config_change_count": 0,
                "wall_seconds": 3600,
                "gpu_util_mean_pct": 85.0,
                "peak_gpu_memory_mib": 20480,
                "gpu_energy_wh": 450.0,
                "gpu_energy_evidence": "complete",
                "app_metrics": {
                    "tok|s": {
                        "last": 1200.0,
                        "min": 1200.0,
                        "max": 1200.0,
                        "count": 1,
                        "unit": "tok/s"
                    }
                }
            },
            {
                "job_id": "102",
                "submitted_at": 1700002000,
                "kind": "main",
                "spec_group": "train-llm",
                "state": "FAILED",
                "failed": true,
                "git_sha": "fedcba987654",
                "git_dirty": false,
                "config_changes_vs_prev": ["CMD=a|b\\<x>\nline2"],
                "config_change_count": 1,
                "wall_seconds": 1800,
                "gpu_util_mean_pct": 40.0,
                "peak_gpu_memory_mib": 10240,
                "gpu_energy_wh": 200.0,
                "gpu_energy_evidence": "lower_bound",
                "app_metrics": {}
            }
        ],
        "sparklines": [],
        "groups": [
            {
                "name": "train-llm",
                "job_ids": ["101", "102"],
                "selected_app_metrics": ["tok|s"],
                "sparklines": [],
                "gpu_energy_lower_bounds": [false, true]
            }
        ],
        "non_empty_columns": ["job", "state", "git", "wall", "gpu_util", "vram", "energy", "changes_vs_prev"],
        "gpu_energy_lower_bounds": [false, true],
        "totals": {
            "since": "30d",
            "runs": 77,
            "completed_runs": 70,
            "failed_runs": 5,
            "allocated_gpu_hours": 120.5,
            "used_gpu_hours": 92.25,
            "gpu_usage_measured_runs": 71,
            "gpu_energy_wh": 14250.0,
            "gpu_energy_is_lower_bound": true,
            "energy_measured_runs": 71,
            "wall_seconds_total": 45000,
            "scope_note": "Includes hpc-compose tracked runs only."
        }
    }))
    .expect("deserialize trends report with totals");

    // Text output with Unicode.
    let mut text_buf = Vec::new();
    let style_uni = StyleContext::for_virtual_terminal(false, true, 120);
    write_job_trends_report(&mut text_buf, &report, &style_uni).expect("text totals");
    let text = String::from_utf8(text_buf).expect("utf8");
    assert!(text.contains("Period totals (since 30d):"), "{text}");
    assert!(text.contains("77 runs (70 completed, 5 failed)"), "{text}");
    assert!(
        text.contains("120 GPU-h allocated, 92.2 GPU-h used")
            || text.contains("121 GPU-h allocated, 92.2 GPU-h used"),
        "{text}"
    );
    assert!(
        text.contains("≥ 14.25 kWh (energy measured for 71 of 77 runs)"),
        "{text}"
    );
    assert!(
        text.contains("Scope: Includes hpc-compose tracked runs only."),
        "{text}"
    );

    // Text output with ASCII fallback.
    let mut ascii_buf = Vec::new();
    let style_asc = StyleContext::for_virtual_terminal(false, false, 120);
    write_job_trends_report(&mut ascii_buf, &report, &style_asc).expect("ascii totals");
    let ascii = String::from_utf8(ascii_buf).expect("utf8");
    assert!(
        ascii.contains(">= 14.25 kWh (energy measured for 71 of 77 runs)"),
        "{ascii}"
    );

    // Markdown output.
    let mut md_buf = Vec::new();
    write_job_trends_markdown(&mut md_buf, &report).expect("markdown");
    let md = String::from_utf8(md_buf).expect("utf8");
    assert!(md.contains("# Experiment trends"), "{md}");
    assert!(md.contains("### Period totals (since 30d)"), "{md}");
    assert!(
        md.contains("| Runs | 77 runs (70 completed, 5 failed) |"),
        "{md}"
    );
    assert!(
        md.contains("| GPU energy | ≥ 14.25 kWh (energy measured for 71 of 77 runs) |"),
        "{md}"
    );
    assert!(
        md.contains("_Scope: Includes hpc-compose tracked runs only._"),
        "{md}"
    );
    assert!(md.contains("### train-llm"), "{md}");
    assert!(md.contains("tok\\|s"), "pipe in metric name escaped:\n{md}");
    assert!(
        md.contains("CMD=a\\|b\\\\&lt;x&gt; line2"),
        "special markdown chars and newline in changes escaped:\n{md}"
    );
    assert!(
        md.contains("| ≥ 200.0 Wh |"),
        "lower-bound energy preserved:\n{md}"
    );
}

#[test]
fn trends_markdown_renders_multi_group_headings_and_empty_totals() {
    let multi: JobTrendsReport = serde_json::from_value(serde_json::json!({
        "total_runs_found": 2,
        "selected_app_metrics": [],
        "runs": [
            {
                "job_id": "11",
                "submitted_at": 1700001000,
                "kind": "main",
                "spec_group": "exp-a",
                "state": "COMPLETED",
                "failed": false,
                "wall_seconds": 60
            },
            {
                "job_id": "12",
                "submitted_at": 1700002000,
                "kind": "main",
                "spec_group": "exp-b",
                "state": "COMPLETED",
                "failed": false,
                "wall_seconds": 90
            }
        ],
        "groups": [
            {"name": "exp-a", "job_ids": ["11"]},
            {"name": "exp-b", "job_ids": ["12"]}
        ]
    }))
    .expect("multi group");
    let mut buf = Vec::new();
    write_job_trends_markdown(&mut buf, &multi).expect("multi md");
    let md = String::from_utf8(buf).expect("utf8");
    assert!(md.contains("### exp-a (1 run)"), "{md}");
    assert!(md.contains("### exp-b (1 run)"), "{md}");

    let empty: JobTrendsReport = serde_json::from_value(serde_json::json!({
        "total_runs_found": 0,
        "runs": [],
        "totals": {
            "since": "7d",
            "runs": 0,
            "completed_runs": 0,
            "failed_runs": 0,
            "wall_seconds_total": 0,
            "scope_note": "Includes hpc-compose tracked runs only."
        }
    }))
    .expect("empty with totals");
    let mut empty_buf = Vec::new();
    write_job_trends_markdown(&mut empty_buf, &empty).expect("empty md");
    let empty_md = String::from_utf8(empty_buf).expect("utf8");
    assert!(
        empty_md.contains("_No tracked runs found for trend analysis._"),
        "{empty_md}"
    );
    assert!(
        empty_md.contains("### Period totals (since 7d)"),
        "{empty_md}"
    );
    assert!(
        empty_md.contains("| Runs | 0 runs (0 completed, 0 failed) |"),
        "{empty_md}"
    );
}
