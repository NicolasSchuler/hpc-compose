use std::path::PathBuf;

use crate::job::{
    AllocationEvidence, JobDiffChange, JobDiffMetricChange, JobDiffReport, JobDiffSide,
    JobMatrixReport, JobMatrixRow, JobMatrixRun, JobMatrixRunEvidence, SpecDiffReport,
    SubmissionBackend, SubmissionKind,
};
use crate::term::StyleContext;

use super::super::layout::format_compact_number;
use super::diff::{write_job_diff_markdown, write_spec_diff_markdown};
use super::inventory::{inventory_wall_display, submission_kind_label};
use super::matrix::write_job_matrix_markdown;
use super::{job_matrix_csv, write_job_matrix_report};

fn sample_side(job_id: &str) -> JobDiffSide {
    JobDiffSide {
        job_id: job_id.to_string(),
        submitted_at: 1_700_000_000,
        compose_file: PathBuf::from("compose.yaml"),
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        scheduler_state: Some("COMPLETED".to_string()),
        scheduler_failed: Some(false),
        first_failure: None,
        services: Vec::new(),
        provenance: None,
    }
}

#[test]
fn job_diff_markdown_renders_gfm_tables_escapes_pipes_and_preserves_lower_bounds() {
    let report = JobDiffReport {
        left: sample_side("101"),
        right: sample_side("102"),
        outcome_changes: vec![JobDiffChange {
            path: "scheduler.state".to_string(),
            left: Some("COMPLETED".to_string()),
            right: Some("FAILED".to_string()),
        }],
        provenance_changes: Vec::new(),
        host_changes: Vec::new(),
        resource_changes: vec![JobDiffChange {
            path: "slurm.gpus".to_string(),
            left: Some("1".to_string()),
            right: Some("2".to_string()),
        }],
        config_changes: vec![JobDiffChange {
            path: "services.app.environment.FILTER".to_string(),
            left: Some("foo|bar\\<tag>\nnext".to_string()),
            right: None,
        }],
        metric_changes: vec![
            JobDiffMetricChange {
                metric: "gpu_energy_wh".to_string(),
                label: "GPU energy".to_string(),
                unit: Some("Wh".to_string()),
                app_reported: false,
                left: Some(120.0),
                right: Some(150.0),
                left_lower_bound: true,
                right_lower_bound: false,
                delta: None,
                delta_pct: None,
                not_comparable_reason: Some("telemetry uptime spread > 5 pp".to_string()),
            },
            JobDiffMetricChange {
                metric: "wall_seconds".to_string(),
                label: "wall time".to_string(),
                unit: Some("s".to_string()),
                app_reported: false,
                left: Some(100.0),
                right: Some(120.0),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(20.0),
                delta_pct: Some(20.0),
                not_comparable_reason: None,
            },
            JobDiffMetricChange {
                metric: "app:step_latency".to_string(),
                label: "step latency".to_string(),
                unit: Some("s".to_string()),
                app_reported: true,
                left: Some(0.42),
                right: Some(1.25),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(0.83),
                delta_pct: Some(197.6),
                not_comparable_reason: None,
            },
        ],
        notes: vec!["redacted secrets were omitted from diff".to_string()],
    };

    let mut buf = Vec::new();
    write_job_diff_markdown(&mut buf, &report).expect("job diff markdown");
    let md = String::from_utf8(buf).expect("utf8");
    assert!(md.contains("# Comparing jobs 101 -> 102"), "{md}");
    assert!(md.contains("| Metric | 101 | 102 | Delta |"), "{md}");
    assert!(
        md.contains(
            "| GPU energy | ≥ 120.0 Wh | 150.0 Wh | (not comparable: telemetry uptime spread &gt; 5 pp) |"
        ),
        "{md}"
    );
    assert!(md.contains("| wall time | 1m 40s | 2m | (+20%) |"), "{md}");
    assert!(
        md.contains("| step latency | 0.420s | 1.250s | (+198%) |"),
        "{md}"
    );
    assert!(
        md.contains(
            "| services.app.environment.FILTER | foo\\|bar\\\\&lt;tag&gt; next | `<missing>` |"
        ),
        "{md}"
    );
    assert!(md.contains("_No provenance changes._"), "{md}");
    assert!(
        md.contains("- redacted secrets were omitted from diff"),
        "{md}"
    );
}

#[test]
fn spec_diff_markdown_renders_changes_and_redaction_disclosure() {
    let report = SpecDiffReport {
        job_id: "404".to_string(),
        submitted_at: 1_700_000_000,
        compose_file: PathBuf::from("compose.yaml"),
        config_changes: vec![JobDiffChange {
            path: "services.train.environment.LR".to_string(),
            left: Some("1e-4".to_string()),
            right: Some("3e-4".to_string()),
        }],
        resource_changes: Vec::new(),
        redacted_uncomparable_count: 1,
        redacted_uncomparable_paths: vec!["slurm.cache_dir".to_string()],
        notes: vec!["normalized host-default cache_dir".to_string()],
    };

    let mut buf = Vec::new();
    write_spec_diff_markdown(&mut buf, &report).expect("spec diff markdown");
    let md = String::from_utf8(buf).expect("utf8");
    assert!(md.contains("# Spec diff against job 404"), "{md}");
    assert!(md.contains("| Field | Job 404 | Current spec |"), "{md}");
    assert!(
        md.contains("| services.train.environment.LR | 1e-4 | 3e-4 |"),
        "{md}"
    );
    assert!(
        md.contains("Redacted fields omitted from comparison: 1 (`slurm.cache_dir`)."),
        "{md}"
    );
    assert!(md.contains("- normalized host-default cache_dir"), "{md}");

    let unchanged = SpecDiffReport {
        job_id: "405".to_string(),
        submitted_at: 1_700_000_000,
        compose_file: PathBuf::from("compose.yaml"),
        config_changes: Vec::new(),
        resource_changes: Vec::new(),
        redacted_uncomparable_count: 0,
        redacted_uncomparable_paths: Vec::new(),
        notes: Vec::new(),
    };
    let mut clean_buf = Vec::new();
    write_spec_diff_markdown(&mut clean_buf, &unchanged).expect("clean spec diff md");
    let clean_md = String::from_utf8(clean_buf).expect("utf8");
    assert!(
        clean_md.contains("No changes since job `405`."),
        "{clean_md}"
    );
}

#[test]
fn job_matrix_markdown_renders_n_way_tables_with_lower_bounds_and_escaping() {
    let make_run = |id: &str| JobMatrixRun {
        job_id: id.to_string(),
        submitted_at: 1_700_000_000,
        compose_file: PathBuf::from("compose.yaml"),
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        scheduler_state: Some("COMPLETED".to_string()),
        scheduler_failed: Some(false),
    };
    let report = JobMatrixReport {
        runs: vec![make_run("101"), make_run("102"), make_run("103")],
        rows: vec![
            JobMatrixRow {
                section: "config".to_string(),
                path: "services.vllm.command".to_string(),
                values: vec![Some("a|b".to_string()), Some("c".to_string()), None],
            },
            JobMatrixRow {
                section: "evidence".to_string(),
                path: "coverage_ratio".to_string(),
                values: vec![
                    Some("0.985".to_string()),
                    Some("0.712".to_string()),
                    Some("1.00".to_string()),
                ],
            },
            JobMatrixRow {
                section: "metrics".to_string(),
                path: "gpu_energy_wh".to_string(),
                values: vec![
                    Some("120 Wh".to_string()),
                    Some("≥ 95.0 Wh".to_string()),
                    Some("110 Wh".to_string()),
                ],
            },
        ],
        phase_summaries: Vec::new(),
        notes: vec!["3-way comparison note".to_string()],
        evidence: Vec::new(),
    };

    let mut buf = Vec::new();
    write_job_matrix_markdown(&mut buf, &report).expect("matrix markdown");
    let md = String::from_utf8(buf).expect("utf8");
    assert!(md.contains("# Comparing 3 jobs: 101, 102, 103"), "{md}");
    assert!(md.contains("| Field | 101 | 102 | 103 |"), "{md}");
    assert!(
        md.contains("| services.vllm.command | a\\|b | c | `<missing>` |"),
        "{md}"
    );
    assert!(
        md.contains("| telemetry coverage | 98.5% | 71.2% | 100.0% |"),
        "{md}"
    );
    assert!(
        md.contains("| gpu_energy_wh | 120 Wh | ≥ 95.0 Wh | 110 Wh |"),
        "{md}"
    );
    assert!(md.contains("- 3-way comparison note"), "{md}");
}

#[test]
fn matrix_text_and_markdown_qualify_allocation_evidence_while_csv_stays_numeric() {
    let make_run = |id: &str| JobMatrixRun {
        job_id: id.to_string(),
        submitted_at: 1_700_000_000,
        compose_file: PathBuf::from("compose.yaml"),
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        scheduler_state: Some("COMPLETED".to_string()),
        scheduler_failed: Some(false),
    };
    let make_ev = |ev: AllocationEvidence| JobMatrixRunEvidence {
        gpu_energy_evidence: Some(ev),
        idle_gpu_evidence: Some(ev),
        ..Default::default()
    };
    let report = JobMatrixReport {
        runs: vec![make_run("201"), make_run("202"), make_run("203")],
        rows: vec![
            JobMatrixRow {
                section: "metrics".to_string(),
                path: "gpu_energy_wh".to_string(),
                values: vec![
                    Some("10.0000".to_string()),
                    Some("8.0000".to_string()),
                    Some("6.0000".to_string()),
                ],
            },
            JobMatrixRow {
                section: "metrics".to_string(),
                path: "idle_gpu_s".to_string(),
                values: vec![
                    Some("5.00".to_string()),
                    Some("4.00".to_string()),
                    Some("3.00".to_string()),
                ],
            },
        ],
        phase_summaries: Vec::new(),
        notes: Vec::new(),
        evidence: vec![
            make_ev(AllocationEvidence::Complete),
            make_ev(AllocationEvidence::LowerBound),
            make_ev(AllocationEvidence::PartialNodeScope),
        ],
    };

    let csv = job_matrix_csv(&report);
    assert!(
        csv.contains("\"metrics\",\"gpu_energy_wh\",\"10.0000\",\"8.0000\",\"6.0000\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"idle_gpu_s\",\"5.00\",\"4.00\",\"3.00\""),
        "{csv}"
    );

    let mut md_buf = Vec::new();
    write_job_matrix_markdown(&mut md_buf, &report).expect("md");
    let md = String::from_utf8(md_buf).expect("utf8");
    assert!(
        md.contains("| gpu_energy_wh | 10.0000 | ≥8.0000 | `<missing>` |"),
        "{md}"
    );
    assert!(
        md.contains("| idle_gpu_s | 5.00 | ≥4.00 | `<missing>` |"),
        "{md}"
    );

    let mut txt_buf = Vec::new();
    let style = StyleContext::plain();
    write_job_matrix_report(&mut txt_buf, &style, &report).expect("txt");
    let txt = String::from_utf8(txt_buf).expect("utf8");
    assert!(txt.contains("≥8.0000") && txt.contains("≥4.00"), "{txt}");
    assert!(
        !txt.contains("6.0000") && !txt.contains("3.00"),
        "partial-node totals must be suppressed in text table:\n{txt}"
    );
}

fn sample_inventory_entry(job_id: &str) -> crate::job::JobInventoryEntry {
    serde_json::from_value(serde_json::json!({
        "compose_file": "/repo/compose.yaml",
        "compose_metadata_root": "/repo/.hpc-compose",
        "job_id": job_id,
        "kind": "main",
        "is_latest": false,
        "submitted_at": 1_700_000_000,
        "age_seconds": 3600,
        "submit_dir": "/repo",
        "record_path": format!("/repo/.hpc-compose/jobs/{job_id}.json"),
        "runtime_job_root": format!("/repo/.hpc-compose/{job_id}"),
        "runtime_job_root_present": true,
        "legacy_runtime_job_root": format!("/repo/.hpc-compose/legacy-{job_id}"),
        "legacy_runtime_job_root_present": false,
        "wall_limit_seconds": 300
    }))
    .expect("inventory entry")
}

#[test]
fn cleanup_report_writes_empty_selected_and_deep_cleanup_details() {
    use crate::job::{CleanupJobReport, CleanupReport, DeepCleanupDetails, OrphanRuntimeDirReport};

    // Dry-run with no selected jobs, kept jobs, disk usage, and deep cleanup orphan dirs.
    let dry_report = CleanupReport {
        compose_file: PathBuf::from("/repo/compose.yaml"),
        mode: "age>=7d".to_string(),
        dry_run: true,
        removed_job_ids: Vec::new(),
        kept_job_ids: vec!["900".to_string()],
        latest_pointer_job_id_before: Some("900".to_string()),
        latest_job_id_before: Some("900".to_string()),
        latest_job_id_after: Some("900".to_string()),
        total_bytes_reclaimed: Some(2048),
        jobs: Vec::new(),
        deep: Some(DeepCleanupDetails {
            cache_dir: PathBuf::from("/scratch/cache"),
            orphan_runtime_dirs: vec![
                OrphanRuntimeDirReport {
                    job_id: "701".to_string(),
                    path: PathBuf::from("/scratch/cache/runtime/701"),
                    selected: true,
                    reason: "no matching tracked record".to_string(),
                    modified_at: Some(1_700_000_000),
                    bytes_reclaimed: Some(4096),
                },
                OrphanRuntimeDirReport {
                    job_id: "702".to_string(),
                    path: PathBuf::from("/scratch/cache/runtime/702"),
                    selected: false,
                    reason: "active".to_string(),
                    modified_at: None,
                    bytes_reclaimed: None,
                },
            ],
        }),
    };

    let mut dry_buf = Vec::new();
    super::write_cleanup_report(&mut dry_buf, &dry_report, true).expect("dry cleanup");
    let dry_txt = String::from_utf8(dry_buf).expect("utf8");
    assert!(dry_txt.contains("no tracked jobs matched cleanup criteria"));
    assert!(dry_txt.contains("kept ids: 900"));
    assert!(dry_txt.contains("Deep cleanup:"));
    assert!(dry_txt.contains("would remove orphan runtime dirs: 1"));
    assert!(dry_txt.contains("job_id=701"));
    assert!(dry_txt.contains("size="));

    // Real (non-dry-run) cleanup with selected jobs and deep cleanup without disk_usage.
    let real_report = CleanupReport {
        compose_file: PathBuf::from("/repo/compose.yaml"),
        mode: "all-except-latest".to_string(),
        dry_run: false,
        removed_job_ids: vec!["801".to_string()],
        kept_job_ids: vec!["900".to_string()],
        latest_pointer_job_id_before: Some("900".to_string()),
        latest_job_id_before: Some("900".to_string()),
        latest_job_id_after: Some("900".to_string()),
        total_bytes_reclaimed: Some(1024),
        jobs: vec![CleanupJobReport {
            inventory: sample_inventory_entry("801"),
            selected: true,
            bytes_reclaimed: Some(1024),
            removable_paths: vec![],
        }],
        deep: Some(DeepCleanupDetails {
            cache_dir: PathBuf::from("/scratch/cache"),
            orphan_runtime_dirs: vec![OrphanRuntimeDirReport {
                job_id: "703".to_string(),
                path: PathBuf::from("/scratch/cache/runtime/703"),
                selected: true,
                reason: "orphan".to_string(),
                modified_at: None,
                bytes_reclaimed: None,
            }],
        }),
    };

    let mut real_buf = Vec::new();
    super::write_cleanup_report(&mut real_buf, &real_report, true).expect("real cleanup");
    let real_txt = String::from_utf8(real_buf).expect("utf8");
    assert!(real_txt.contains("selected ids: 801"));
    assert!(real_txt.contains("removed 801"));
    assert!(real_txt.contains("removed orphan runtime dirs: 1"));
}

#[test]
fn helper_formatters_and_text_diff_cover_deltas_host_changes_and_truncation() {
    assert_eq!(submission_kind_label(SubmissionKind::Main), "main");
    assert_eq!(crate::domain::format_energy_wh(f64::NAN), "—");
    assert_eq!(crate::domain::format_energy_wh(0.5), "0.50 Wh");
    assert_eq!(format_compact_number(42.0), "42.00");
    assert_eq!(super::sanitize_inline("a\tb\nc\x07d"), "a b cd");

    let entry = sample_inventory_entry("501");
    assert_eq!(inventory_wall_display(&entry), "- / 5m");

    // Build 27 config changes to trigger DIFF_CONFIG_TEXT_CAP truncation note.
    let config_changes: Vec<JobDiffChange> = (0..27)
        .map(|i| JobDiffChange {
            path: format!("services.app.environment.K{i}"),
            left: Some(format!("v{i}")),
            right: Some(format!("w{i}")),
        })
        .collect();

    let report = JobDiffReport {
        left: sample_side("301"),
        right: sample_side("302"),
        outcome_changes: Vec::new(),
        provenance_changes: Vec::new(),
        host_changes: vec![JobDiffChange {
            path: "host.gpu_model".to_string(),
            left: Some("A100".to_string()),
            right: Some("H100".to_string()),
        }],
        resource_changes: Vec::new(),
        config_changes,
        metric_changes: vec![
            JobDiffMetricChange {
                metric: "unitless_score".to_string(),
                label: "score".to_string(),
                unit: None,
                app_reported: true,
                left: Some(42.0),
                right: Some(44.27),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(2.27),
                delta_pct: Some(5.4),
                not_comparable_reason: None,
            },
            JobDiffMetricChange {
                metric: "gpu_util_pct".to_string(),
                label: "GPU util".to_string(),
                unit: Some("%".to_string()),
                app_reported: false,
                left: Some(80.0),
                right: Some(80.01),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(0.01),
                delta_pct: None,
                not_comparable_reason: None,
            },
            JobDiffMetricChange {
                metric: "cpu_util_pct".to_string(),
                label: "CPU util".to_string(),
                unit: Some("%".to_string()),
                app_reported: false,
                left: Some(50.0),
                right: None,
                left_lower_bound: false,
                right_lower_bound: false,
                delta: None,
                delta_pct: None,
                not_comparable_reason: None,
            },
        ],
        notes: vec!["diff note".to_string()],
    };

    let mut txt_buf = Vec::new();
    super::write_job_diff_report(&mut txt_buf, &StyleContext::plain(), &report).expect("text diff");
    let txt = String::from_utf8(txt_buf).expect("utf8");
    assert!(txt.contains("Host"));
    assert!(txt.contains("A100"));
    assert!(txt.contains("(+5.4%)"), "{txt}");
    assert!(txt.contains("(0.0 percentage points)"), "{txt}");
    assert!(txt.contains("... 2 more config changes; use --format json for full detail"));
    assert!(
        !txt.contains('\x1b'),
        "plain diff output must not leak escapes"
    );

    let hostile_diff = JobDiffReport {
        left: sample_side("301"),
        right: sample_side("302"),
        outcome_changes: Vec::new(),
        provenance_changes: Vec::new(),
        host_changes: Vec::new(),
        resource_changes: Vec::new(),
        config_changes: vec![JobDiffChange {
            path: "services.app.env.X\nINJECT".to_string(),
            left: Some("bad\x1b[2J\x07val".to_string()),
            right: Some("good\r\nnext".to_string()),
        }],
        metric_changes: Vec::new(),
        notes: Vec::new(),
    };
    let mut hostile_buf = Vec::new();
    super::write_job_diff_report(&mut hostile_buf, &StyleContext::plain(), &hostile_diff)
        .expect("hostile diff");
    let hostile_txt = String::from_utf8(hostile_buf).expect("utf8");
    assert!(
        !hostile_txt.contains('\x1b') && !hostile_txt.contains('\x07'),
        "headerless diff table must sanitize control chars: {hostile_txt:?}"
    );
    assert!(
        hostile_txt.contains("services.app.env.X\\nINJECT"),
        "{hostile_txt:?}"
    );

    let mut md_buf = Vec::new();
    write_job_diff_markdown(&mut md_buf, &report).expect("md diff");
    let md = String::from_utf8(md_buf).expect("utf8");
    assert!(md.contains("## Host"), "{md}");
}

#[test]
fn matrix_reports_cover_host_phases_and_evidence_label_humanization() {
    let make_run = |id: &str| JobMatrixRun {
        job_id: id.to_string(),
        submitted_at: 1_700_000_000,
        compose_file: PathBuf::from("compose.yaml"),
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        scheduler_state: Some("COMPLETED".to_string()),
        scheduler_failed: Some(false),
    };
    let report = JobMatrixReport {
        runs: vec![make_run("401"), make_run("402")],
        rows: vec![
            JobMatrixRow {
                section: "host".to_string(),
                path: "gpu_model".to_string(),
                values: vec![Some("A100".to_string()), Some("H100".to_string())],
            },
            JobMatrixRow {
                section: "phases".to_string(),
                path: "train".to_string(),
                values: vec![Some("10s".to_string()), Some("12s".to_string())],
            },
            JobMatrixRow {
                section: "evidence".to_string(),
                path: "slurm.supports_allocation_conclusions".to_string(),
                values: vec![Some("true".to_string()), Some("false".to_string())],
            },
            JobMatrixRow {
                section: "evidence".to_string(),
                path: "slurm.degraded".to_string(),
                values: vec![Some("false".to_string()), Some("true".to_string())],
            },
            JobMatrixRow {
                section: "evidence".to_string(),
                path: "slurm.scope".to_string(),
                values: vec![Some("job".to_string()), Some("step".to_string())],
            },
            JobMatrixRow {
                section: "evidence".to_string(),
                path: "gpu.coverage_ratio".to_string(),
                values: vec![Some("0.95".to_string()), Some("n/a".to_string())],
            },
            JobMatrixRow {
                section: "evidence".to_string(),
                path: "custom.supports_allocation_conclusions".to_string(),
                values: vec![Some("true".to_string()), Some("true".to_string())],
            },
        ],
        phase_summaries: Vec::new(),
        notes: Vec::new(),
        evidence: Vec::new(),
    };

    let mut txt_buf = Vec::new();
    write_job_matrix_report(&mut txt_buf, &StyleContext::plain(), &report).expect("txt");
    let txt = String::from_utf8(txt_buf).expect("utf8");
    assert!(txt.contains("Host"));
    assert!(txt.contains("Phases"));
    assert!(txt.contains("Slurm covers allocation"));
    assert!(txt.contains("Slurm telemetry degraded"));
    assert!(txt.contains("Slurm observation scope"));
    assert!(txt.contains("gpu telemetry coverage"));
    assert!(txt.contains("custom covers allocation"));
    assert!(txt.contains("n/a"));

    let mut md_buf = Vec::new();
    write_job_matrix_markdown(&mut md_buf, &report).expect("md");
    let md = String::from_utf8(md_buf).expect("utf8");
    assert!(md.contains("## Host"));
    assert!(md.contains("## Phases"));
    assert!(md.contains("| gpu telemetry coverage | 95.0% | n/a |"));
}

#[test]
fn diff_metric_formatting_covers_all_units_ascii_lower_bounds_non_finite_and_deltas() {
    let metric = |id: &str,
                  label: &str,
                  unit: Option<&str>,
                  app_reported: bool,
                  left: Option<f64>,
                  right: Option<f64>,
                  left_lb: bool,
                  delta: Option<f64>,
                  delta_pct: Option<f64>,
                  not_comp: Option<&str>| {
        JobDiffMetricChange {
            metric: id.to_string(),
            label: label.to_string(),
            unit: unit.map(str::to_string),
            app_reported,
            left,
            right,
            left_lower_bound: left_lb,
            right_lower_bound: false,
            delta,
            delta_pct,
            not_comparable_reason: not_comp.map(str::to_string),
        }
    };

    let report = JobDiffReport {
        left: sample_side("601"),
        right: sample_side("602"),
        outcome_changes: Vec::new(),
        provenance_changes: Vec::new(),
        host_changes: Vec::new(),
        resource_changes: vec![JobDiffChange {
            path: "slurm.partition".to_string(),
            left: None,
            right: Some("accelerated".to_string()),
        }],
        config_changes: vec![JobDiffChange {
            path: "services.app.environment.OLD".to_string(),
            left: Some("legacy".to_string()),
            right: None,
        }],
        metric_changes: vec![
            metric(
                "gpu_energy_wh",
                "GPU energy",
                Some("Wh"),
                false,
                Some(120.0),
                Some(120.02),
                true,
                Some(0.02),
                Some(0.01),
                None,
            ),
            metric(
                "idle_gpu_s",
                "idle GPU time",
                Some("GPU-s"),
                false,
                Some(90.0),
                Some(45.0),
                false,
                Some(-45.0),
                Some(-50.0),
                None,
            ),
            metric(
                "peak_vram_mib",
                "peak VRAM",
                Some("MiB"),
                false,
                Some(16_384.0),
                Some(15_872.0),
                false,
                Some(-512.0),
                Some(-3.1),
                None,
            ),
            metric(
                "coverage_ratio",
                "coverage ratio",
                Some("RATIO"),
                false,
                Some(0.95),
                Some(0.98),
                false,
                Some(0.03),
                Some(f64::INFINITY),
                None,
            ),
            metric(
                "throughput",
                "throughput",
                Some("tok/s"),
                true,
                Some(400.0),
                Some(500.0),
                false,
                Some(100.0),
                Some(25.0),
                None,
            ),
            metric(
                "app_whole_secs",
                "step secs",
                Some("s"),
                true,
                Some(5.0),
                Some(12.5),
                false,
                Some(7.5),
                Some(150.0),
                None,
            ),
            metric(
                "gpu_util_up",
                "GPU util up",
                Some("%"),
                false,
                Some(60.0),
                Some(72.5),
                false,
                Some(12.5),
                None,
                None,
            ),
            metric(
                "gpu_util_down",
                "GPU util down",
                Some("%"),
                false,
                Some(80.0),
                Some(75.8),
                false,
                Some(-4.2),
                None,
                None,
            ),
            metric(
                "gpu_util_nan",
                "GPU util nan",
                Some("%"),
                false,
                Some(f64::NAN),
                Some(f64::INFINITY),
                false,
                Some(f64::NAN),
                None,
                None,
            ),
            metric(
                "blank_unit",
                "blank unit",
                Some("   "),
                false,
                Some(1.5),
                Some(2.5),
                false,
                None,
                None,
                Some("missing baseline"),
            ),
        ],
        notes: Vec::new(),
    };

    // ASCII text rendering uses `>= ` for lower bounds and formats every unit/delta branch.
    let mut ascii_buf = Vec::new();
    super::diff::write_job_diff_report(
        &mut ascii_buf,
        &StyleContext::for_test(false, false),
        &report,
    )
    .expect("ascii diff");
    let ascii = String::from_utf8(ascii_buf).expect("utf8");
    assert!(ascii.contains(">= 120.0 Wh"), "{ascii}");
    assert!(ascii.contains("(0%)"), "{ascii}");
    assert!(ascii.contains("(-50%)"), "{ascii}");
    assert!(ascii.contains("GiB"), "{ascii}");
    assert!(ascii.contains("(-3.1%)"), "{ascii}");
    assert!(ascii.contains("tok/s"), "{ascii}");
    assert!(ascii.contains("(+12.5 percentage points)"), "{ascii}");
    assert!(ascii.contains("(-4.2 percentage points)"), "{ascii}");
    assert!(
        ascii.contains("(not comparable: missing baseline)"),
        "{ascii}"
    );
    assert!(ascii.contains("<missing>"), "{ascii}");
    assert!(
        ascii.contains("GPU util nan    -           -> -"),
        "non-finite values render as placeholder: {ascii}"
    );

    // Markdown rendering emits placeholder `—` when delta is None (e.g. non-finite delta_pct)
    // and `<missing>` for absent left/right config fields.
    let mut md_buf = Vec::new();
    write_job_diff_markdown(&mut md_buf, &report).expect("md diff");
    let md = String::from_utf8(md_buf).expect("utf8");
    assert!(
        md.contains("| GPU energy | ≥ 120.0 Wh | 120.0 Wh | (0%) |"),
        "{md}"
    );
    assert!(
        md.contains("| coverage ratio | 0.950 | 0.980 | - |"),
        "{md}"
    );
    assert!(
        md.contains("| slurm.partition | `<missing>` | accelerated |"),
        "{md}"
    );
    assert!(
        md.contains("| services.app.environment.OLD | legacy | `<missing>` |"),
        "{md}"
    );
    assert!(md.contains("(+12.5 percentage points)"), "{md}");
    assert!(md.contains("(-4.2 percentage points)"), "{md}");

    // Metrics table with zero deltas omits the third delta column cleanly.
    let no_delta_report = JobDiffReport {
        left: sample_side("603"),
        right: sample_side("604"),
        outcome_changes: Vec::new(),
        provenance_changes: Vec::new(),
        host_changes: Vec::new(),
        resource_changes: Vec::new(),
        config_changes: Vec::new(),
        metric_changes: vec![metric(
            "score",
            "score",
            None,
            true,
            Some(10.0),
            None,
            false,
            None,
            None,
            None,
        )],
        notes: Vec::new(),
    };
    let mut no_delta_buf = Vec::new();
    super::diff::write_job_diff_report(&mut no_delta_buf, &StyleContext::plain(), &no_delta_report)
        .expect("no-delta diff");
    let no_delta_txt = String::from_utf8(no_delta_buf).expect("utf8");
    assert!(no_delta_txt.contains("score"), "{no_delta_txt}");
    assert!(no_delta_txt.contains("10.00 -> -"), "{no_delta_txt}");
}

#[test]
fn spec_diff_text_and_markdown_reports_render_unchanged_changed_truncated_and_redacted_views() {
    let now = crate::time_util::unix_timestamp_now();

    // 1. Unchanged spec diff in text mode reports clean state and notes.
    let unchanged = SpecDiffReport {
        job_id: "701".to_string(),
        submitted_at: now.saturating_sub(120),
        compose_file: PathBuf::from("compose.yaml"),
        config_changes: Vec::new(),
        resource_changes: Vec::new(),
        redacted_uncomparable_count: 0,
        redacted_uncomparable_paths: Vec::new(),
        notes: vec!["normalized host defaults".to_string()],
    };
    let mut unchanged_buf = Vec::new();
    super::diff::write_spec_diff_report(&mut unchanged_buf, &StyleContext::plain(), &unchanged)
        .expect("unchanged spec diff text");
    let unchanged_txt = String::from_utf8(unchanged_buf).expect("utf8");
    assert!(
        unchanged_txt.contains("no changes since job 701"),
        "{unchanged_txt}"
    );
    assert!(
        unchanged_txt.contains("normalized host defaults"),
        "{unchanged_txt}"
    );

    // 2. Changed spec diff in text mode renders Resources, truncated Config (>25 items), and notes.
    let config_changes: Vec<JobDiffChange> = (0..27)
        .map(|i| JobDiffChange {
            path: format!("services.train.environment.VAR_{i}"),
            left: (i != 0).then(|| format!("old_{i}")),
            right: (i != 1).then(|| format!("new_{i}")),
        })
        .collect();
    let changed = SpecDiffReport {
        job_id: "702".to_string(),
        submitted_at: now.saturating_sub(3600),
        compose_file: PathBuf::from("compose.yaml"),
        resource_changes: vec![JobDiffChange {
            path: "slurm.nodes".to_string(),
            left: Some("1".to_string()),
            right: Some("2".to_string()),
        }],
        config_changes,
        redacted_uncomparable_count: 2,
        redacted_uncomparable_paths: vec![
            "services.train.environment.API_KEY".to_string(),
            "services.train.environment.TOKEN".to_string(),
        ],
        notes: vec!["2 redacted paths omitted".to_string()],
    };

    let mut changed_buf = Vec::new();
    super::diff::write_spec_diff_report(
        &mut changed_buf,
        &StyleContext::for_test(true, true),
        &changed,
    )
    .expect("changed spec diff text");
    let changed_txt = String::from_utf8(changed_buf).expect("utf8");
    assert!(changed_txt.contains("changes since job"), "{changed_txt}");
    assert!(changed_txt.contains("Resources"), "{changed_txt}");
    assert!(changed_txt.contains("slurm.nodes"), "{changed_txt}");
    assert!(changed_txt.contains("Config"), "{changed_txt}");
    assert!(changed_txt.contains("<missing>"), "{changed_txt}");
    assert!(
        changed_txt.contains("... 2 more config changes; use --format json for full detail"),
        "{changed_txt}"
    );
    assert!(
        changed_txt.contains("2 redacted paths omitted"),
        "{changed_txt}"
    );

    // 3. Markdown rendering includes both Resources and Config tables and lists all redacted paths.
    let mut md_buf = Vec::new();
    write_spec_diff_markdown(&mut md_buf, &changed).expect("changed spec diff md");
    let md = String::from_utf8(md_buf).expect("utf8");
    assert!(md.contains("| slurm.nodes | 1 | 2 |"), "{md}");
    assert!(
        md.contains(
            "_Redacted fields omitted from comparison: 2 (`services.train.environment.API_KEY`, `services.train.environment.TOKEN`)._"
        ),
        "{md}"
    );
}
