use std::path::PathBuf;

use super::normalized_lines;
use crate::cli::OutputFormat;
use crate::job::{
    JobInventoryEntry, JobInventoryScan, JobMatrixReport, JobMatrixRow, SubmissionBackend,
    SubmissionKind,
};
use crate::output::common::OUTPUT_SCHEMA_VERSION;
use crate::output::contract;
use crate::output::jobs::{
    InventoryView, job_matrix_csv, runtime_presence_label, write_job_diff_report,
    write_job_inventory_scan, write_job_matrix_report,
};
use crate::output::remote::{write_remote_logout_output, write_remote_status_output};
use crate::term::StyleContext;

#[test]
fn runtime_presence_label_covers_all_combinations() {
    assert_eq!(runtime_presence_label(true, true), "runtime+legacy");
    assert_eq!(runtime_presence_label(true, false), "runtime");
    assert_eq!(runtime_presence_label(false, true), "legacy");
    assert_eq!(runtime_presence_label(false, false), "missing");
}

#[test]
fn smoke_test_and_mpi_smoke_output_render_text_and_json_branches() {
    use crate::output::doctor::{MpiSmokeSubmitResult, SmokeCheckRecord, SmokeCheckStatus};
    use crate::output::runtime::{
        PreemptionTestSummary, SmokePhase, SmokeServiceResult, SmokeTestMode, SmokeTestOutput,
        print_smoke_output, render_smoke_text,
    };

    let passing = SmokeTestOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        mode: SmokeTestMode::Smoke,
        ok: true,
        backend: SubmissionBackend::Slurm,
        compose_file: PathBuf::from("compose.yaml"),
        job_id: "12345".into(),
        script_path: PathBuf::from("demo.sbatch"),
        timeout_seconds: 60,
        preemption: None,
        phases: vec![SmokePhase {
            name: "launch",
            status: "ok",
        }],
        services: vec![SmokeServiceResult {
            service_name: "app".into(),
            appeared: true,
            launched: true,
            readiness_configured: false,
            ready: true,
            completed_successfully: true,
            last_exit_code: Some(0),
            status: Some("completed".into()),
            failures: Vec::new(),
        }],
        failure_reason: None,
    };
    let pass_text = render_smoke_text(&passing);
    assert!(pass_text.contains("smoke test passed: 12345"));
    assert!(pass_text.contains("script: demo.sbatch"));
    assert!(pass_text.contains("service app: ok"));
    print_smoke_output(OutputFormat::Text, &passing).expect("text print");
    print_smoke_output(OutputFormat::Json, &passing).expect("json print");

    let failing_preemption = SmokeTestOutput {
        mode: SmokeTestMode::Preemption,
        ok: false,
        preemption: Some(PreemptionTestSummary {
            signal: "USR1".into(),
            signal_target: "batch",
            grace_seconds: 10,
            observed_attempt: Some(2),
            observed_is_resume: Some(true),
        }),
        services: vec![SmokeServiceResult {
            service_name: "trainer".into(),
            appeared: true,
            launched: true,
            readiness_configured: true,
            ready: false,
            completed_successfully: false,
            last_exit_code: Some(1),
            status: Some("failed".into()),
            failures: vec!["assertion failed".into(), "exited 1".into()],
        }],
        failure_reason: Some("trainer failed".into()),
        ..passing
    };
    let fail_text = render_smoke_text(&failing_preemption);
    assert!(fail_text.contains("preemption test failed: 12345"));
    assert!(fail_text.contains("reason: trainer failed"));
    assert!(fail_text.contains(
        "preemption: signal=USR1 target=batch grace=10s observed_attempt=2 is_resume=true"
    ));
    assert!(fail_text.contains("service trainer: assertion failed; exited 1"));

    let mpi_result = MpiSmokeSubmitResult {
        success: false,
        status: Some(2),
        stdout: "hello".into(),
        stderr: "warn".into(),
        service_log: Some("rank 0 failed".into()),
        checks: vec![
            SmokeCheckRecord {
                name: "mpi_ranks".into(),
                status: SmokeCheckStatus::Passed,
                reason: "ok".into(),
                stdout: String::new(),
                stderr: String::new(),
            },
            SmokeCheckRecord {
                name: "fabric".into(),
                status: SmokeCheckStatus::Skipped,
                reason: "not enabled".into(),
                stdout: String::new(),
                stderr: String::new(),
            },
        ],
        timed_out: true,
    };
    let rendered = mpi_result.render_text();
    assert!(rendered.contains("submit: failed"));
    assert!(rendered.contains("timeout: yes"));
    assert!(rendered.contains("exit status: 2"));
    assert!(rendered.contains("stdout:\nhello\n"));
    assert!(rendered.contains("stderr:\nwarn\n"));
    assert!(rendered.contains("service log:\nrank 0 failed\n"));
    assert!(rendered.contains("  mpi_ranks: passed (ok)\n"));
    assert!(rendered.contains("  fabric: skipped (not enabled)\n"));
}

#[test]
fn diff_matrix_text_and_json_carry_the_recorded_notes_which_say_telemetry_uptime() {
    let recorded = [
        "incomplete telemetry on job(s) 11, 12; treat integrated metrics on degraded runs as lower bounds",
        "unequal telemetry uptime across compared runs",
        "jobs were built from different commits",
    ];
    let report = JobMatrixReport {
        runs: Vec::new(),
        rows: Vec::new(),
        phase_summaries: Vec::new(),
        notes: recorded.iter().map(ToString::to_string).collect(),
        evidence: Vec::new(),
    };

    let mut out = Vec::new();
    write_job_matrix_report(&mut out, &StyleContext::plain(), &report).expect("matrix text");
    let text = String::from_utf8(out).expect("utf8");
    let note_lines: Vec<&str> = text
        .lines()
        .filter(|line| line.starts_with("note: "))
        .collect();
    assert_eq!(
        note_lines,
        [
            "note: incomplete telemetry on job(s) 11, 12; treat integrated metrics on degraded runs as lower bounds",
            "note: unequal telemetry uptime across compared runs",
            "note: jobs were built from different commits",
        ],
        "{text}"
    );
    assert!(!text.contains("coverage"), "{text}");

    // The notes are values of `diff --format json` too, word for word; the
    // numbers behind the evidence rows are not part of the serialized report.
    let json = serde_json::to_value(&report).expect("matrix json");
    assert_eq!(json["notes"], serde_json::json!(recorded));
    assert!(json.get("evidence").is_none(), "{json}");
}

#[test]
fn remote_status_and_logout_text_handle_empty_lists_lower_bound_and_details() {
    let status = contract::RemoteStatusOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        sessions: vec![
            contract::RemoteSessionStatusEntry {
                profile: Some("cluster".to_string()),
                login_host: "alice@login".to_string(),
                authenticated: true,
                session_state: "authenticated".to_string(),
                freshness: crate::job::FreshnessLevel::Live,
                reason_kind: None,
                detail: None,
                socket_path: Some("/home/alice/.ssh/cm-test".to_string()),
                socket_present: true,
                control_persist_seconds: Some(600),
                socket_age_seconds: Some(30),
                estimated_expires_in_seconds: Some(570),
                next_command: None,
            },
            contract::RemoteSessionStatusEntry {
                profile: Some("long".to_string()),
                login_host: "alice@very-long-login".to_string(),
                authenticated: false,
                session_state: "controlpath_too_long".to_string(),
                freshness: crate::job::FreshnessLevel::Offline,
                reason_kind: Some("controlpath_too_long".to_string()),
                detail: Some("use ControlPath=~/.ssh/cm-%C".to_string()),
                socket_path: None,
                socket_present: false,
                control_persist_seconds: None,
                socket_age_seconds: None,
                estimated_expires_in_seconds: None,
                next_command: None,
            },
        ],
    };
    let mut status_out = Vec::new();
    write_remote_status_output(&mut status_out, &status).expect("status text");
    let status_text = String::from_utf8(status_out).expect("utf8");
    assert!(
        status_text.contains("(est. idle window >= 570s remaining)"),
        "{status_text}"
    );
    assert!(
        status_text.contains("long (alice@very-long-login): controlpath_too_long\n"),
        "{status_text}"
    );
    assert!(
        status_text.contains("  detail: use ControlPath=~/.ssh/cm-%C\n"),
        "{status_text}"
    );

    let empty_logout = contract::RemoteLogoutOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        sessions: Vec::new(),
    };
    let mut logout_out = Vec::new();
    write_remote_logout_output(&mut logout_out, &empty_logout).expect("logout text");
    assert_eq!(
        String::from_utf8(logout_out).expect("utf8"),
        "No remote profiles configured.\n"
    );
}

#[test]
fn write_job_inventory_scan_with_total_renders_compact_columns_and_truncation_footer() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let submit = tmpdir.path().join("experiments/train");
    let compose = submit.join("compose.yaml");
    let scan = JobInventoryScan {
        scan_root: tmpdir.path().to_path_buf(),
        jobs: vec![JobInventoryEntry {
            compose_file: compose.clone(),
            compose_metadata_root: submit.join(".hpc-compose"),
            job_id: "98765".to_string(),
            kind: SubmissionKind::Main,
            is_latest: true,
            submitted_at: 100,
            age_seconds: 120,
            submit_dir: submit.clone(),
            record_path: submit.join(".hpc-compose/jobs/98765.json"),
            archived_script_path: None,
            runtime_job_root: submit.join(".hpc-compose/98765"),
            runtime_job_root_present: true,
            legacy_runtime_job_root: submit.join(".hpc-compose/legacy/98765"),
            legacy_runtime_job_root_present: false,
            runtime_cache_dir: submit.join("cache/runtime/98765"),
            runtime_cache_dir_present: false,
            batch_log: submit.join(".hpc-compose/logs/hpc-compose-98765.out"),
            batch_log_managed: true,
            disk_usage_bytes: None,
            lineage: None,
            scheduler_state: Some("COMPLETED".to_string()),
            scheduler_terminal: Some(true),
            attention: None,
            freshness: None,
            display_name: Some("resnet-train".to_string()),
            active_phase: None,
            wall_elapsed_seconds: Some(125),
            wall_limit_seconds: Some(3_600),
            services: Vec::new(),
            telemetry: None,
            failure: None,
        }],
    };
    let mut rendered = Vec::new();
    write_job_inventory_scan(
        &mut rendered,
        &StyleContext::plain(),
        &InventoryView {
            report: &scan,
            disk_usage: false,
            lineage: false,
            total_jobs: 25,
        },
    )
    .expect("render inventory");
    let text = String::from_utf8(rendered).expect("utf8");
    let lines = normalized_lines(&text);
    assert!(
        lines
            .iter()
            .any(|line| line == "JOB NAME STATE AGE WALL DIR"),
        "{text}"
    );
    assert!(
        lines.iter().any(|line| {
            line.contains("98765 resnet-train + COMPLETED")
                && line.contains("2m 05s / 1h")
                && line.ends_with(" experiments/train latest")
        }),
        "{text}"
    );
    assert!(
        text.contains(
            "Showing 1 of 25 tracked jobs (newest first). Pass --all or --limit N to view more."
        ),
        "{text}"
    );
}

#[test]
fn pairwise_diff_text_renders_exit_status_and_metrics_with_bounds_and_notes() {
    use crate::job::{JobDiffMetricChange, JobDiffReport, JobDiffSide};

    let side = |job_id: &str| JobDiffSide {
        job_id: job_id.to_string(),
        submitted_at: 100,
        compose_file: PathBuf::from("compose.yaml"),
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        scheduler_state: Some("COMPLETED".to_string()),
        scheduler_failed: Some(false),
        first_failure: None,
        services: Vec::new(),
        provenance: None,
    };
    let report = JobDiffReport {
        left: side("201"),
        right: side("202"),
        outcome_changes: Vec::new(),
        provenance_changes: Vec::new(),
        host_changes: Vec::new(),
        resource_changes: Vec::new(),
        config_changes: Vec::new(),
        metric_changes: vec![
            JobDiffMetricChange {
                metric: "wall_seconds".to_string(),
                label: "wall time".to_string(),
                unit: Some("s".to_string()),
                app_reported: false,
                left: Some(222.0),
                right: Some(127.0),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(-95.0),
                delta_pct: Some(-42.79),
                not_comparable_reason: None,
            },
            JobDiffMetricChange {
                metric: "gpu_energy_wh".to_string(),
                label: "GPU energy".to_string(),
                unit: Some("Wh".to_string()),
                app_reported: false,
                left: Some(14.3),
                right: Some(6.2),
                left_lower_bound: true,
                right_lower_bound: false,
                delta: None,
                delta_pct: None,
                not_comparable_reason: Some("measured with different sampling (5s vs 30s)".into()),
            },
            JobDiffMetricChange {
                metric: "gpu_util_mean_pct".to_string(),
                label: "GPU utilization".to_string(),
                unit: Some("%".to_string()),
                app_reported: false,
                left: Some(60.0),
                right: Some(57.2),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(-2.8),
                delta_pct: None,
                not_comparable_reason: None,
            },
            JobDiffMetricChange {
                metric: "peak_gpu_memory_mib".to_string(),
                label: "peak VRAM".to_string(),
                unit: Some("MiB".to_string()),
                app_reported: false,
                left: Some(21_042.0),
                right: Some(21_042.0),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(0.0),
                delta_pct: Some(0.0),
                not_comparable_reason: None,
            },
            JobDiffMetricChange {
                metric: "app.lm_eval_acc".to_string(),
                label: "lm_eval_acc".to_string(),
                unit: Some("ratio".to_string()),
                app_reported: true,
                left: Some(0.688),
                right: Some(0.56),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(-0.128),
                delta_pct: Some(-18.6),
                not_comparable_reason: None,
            },
        ],
        notes: Vec::new(),
    };
    let mut out = Vec::new();
    write_job_diff_report(&mut out, &StyleContext::for_test(false, true), &report)
        .expect("diff text");
    let text = String::from_utf8(out).expect("utf8");
    assert!(text.contains("\nExit status:\n"), "{text}");
    assert!(!text.contains("\nOutcome:\n"), "{text}");
    assert!(text.contains("\nMetrics:\n"), "{text}");
    assert!(
        text.contains("3m 42s") && text.contains("2m 07s") && text.contains("(-43%)"),
        "{text}"
    );
    assert!(
        text.contains("≥ 14.3 Wh")
            && text.contains("6.20 Wh")
            && text.contains("not comparable: measured with different sampling (5s vs 30s)"),
        "{text}"
    );
    assert!(text.contains("(-2.8 percentage points)"), "{text}");
    assert!(text.contains("20.5 GiB"), "{text}");
    assert!(
        text.contains("0.688") && text.contains("0.560") && !text.contains("ratio"),
        "{text}"
    );
}

#[test]
fn diff_matrix_formats_coverage_ratio_as_percentage_in_text_while_csv_keeps_raw() {
    let report = JobMatrixReport {
        runs: vec![
            crate::job::JobMatrixRun {
                job_id: "205".into(),
                submitted_at: 100,
                compose_file: PathBuf::from("compose.yaml"),
                backend: SubmissionBackend::Slurm,
                kind: SubmissionKind::Main,
                scheduler_state: Some("COMPLETED".into()),
                scheduler_failed: Some(false),
            },
            crate::job::JobMatrixRun {
                job_id: "206".into(),
                submitted_at: 200,
                compose_file: PathBuf::from("compose.yaml"),
                backend: SubmissionBackend::Slurm,
                kind: SubmissionKind::Main,
                scheduler_state: Some("COMPLETED".into()),
                scheduler_failed: Some(false),
            },
        ],
        rows: vec![JobMatrixRow {
            section: "evidence".into(),
            path: "coverage_ratio".into(),
            values: vec![Some("0.9763779527559056".into()), Some("1.00".into())],
        }],
        phase_summaries: Vec::new(),
        notes: Vec::new(),
        evidence: Vec::new(),
    };
    let mut out = Vec::new();
    write_job_matrix_report(&mut out, &StyleContext::plain(), &report).expect("matrix text");
    let text = String::from_utf8(out).expect("utf8");
    assert!(text.contains("97.6%"), "{text}");
    assert!(text.contains("100.0%"), "{text}");
    assert!(!text.contains("0.9763779527559056"), "{text}");

    let csv = job_matrix_csv(&report);
    assert!(csv.contains("\"0.9763779527559056\""), "{csv}");
}

#[test]
fn remote_status_login_and_logout_cover_all_rendering_branches() {
    // Empty remote status
    let mut out = Vec::new();
    write_remote_status_output(
        &mut out,
        &contract::RemoteStatusOutput {
            schema_version: OUTPUT_SCHEMA_VERSION,
            sessions: Vec::new(),
        },
    )
    .expect("empty status");
    assert_eq!(
        String::from_utf8(out).expect("utf8"),
        "No remote profiles configured.\n"
    );

    // Populated status covering bare host, reason != state, auth_required detail suppression,
    // absent socket, and next command.
    let status = contract::RemoteStatusOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        sessions: vec![
            contract::RemoteSessionStatusEntry {
                profile: None,
                login_host: "bare.hpc.example".to_string(),
                authenticated: false,
                session_state: "stale".to_string(),
                freshness: crate::job::FreshnessLevel::Offline,
                reason_kind: Some("socket_dead".to_string()),
                detail: Some("master exited".to_string()),
                socket_path: Some("/tmp/cm-absent".to_string()),
                socket_present: false,
                control_persist_seconds: None,
                socket_age_seconds: None,
                estimated_expires_in_seconds: None,
                next_command: Some("hpc-compose remote login".to_string()),
            },
            contract::RemoteSessionStatusEntry {
                profile: Some("prod".to_string()),
                login_host: "alice@prod".to_string(),
                authenticated: false,
                session_state: "auth_required".to_string(),
                freshness: crate::job::FreshnessLevel::Offline,
                reason_kind: Some("auth_required".to_string()),
                detail: Some("suppressed for auth_required".to_string()),
                socket_path: Some("/tmp/cm-present".to_string()),
                socket_present: true,
                control_persist_seconds: None,
                socket_age_seconds: None,
                estimated_expires_in_seconds: None,
                next_command: None,
            },
        ],
    };
    let mut out = Vec::new();
    write_remote_status_output(&mut out, &status).expect("status");
    let text = String::from_utf8(out).expect("utf8");
    assert!(
        text.contains("bare.hpc.example: stale (socket_dead)\n"),
        "{text}"
    );
    assert!(text.contains("  detail: master exited\n"), "{text}");
    assert!(
        text.contains("  socket: /tmp/cm-absent (absent)\n"),
        "{text}"
    );
    assert!(
        text.contains("  next: hpc-compose remote login\n"),
        "{text}"
    );
    assert!(
        text.contains("prod (alice@prod): auth_required\n"),
        "{text}"
    );
    assert!(!text.contains("suppressed for auth_required"), "{text}");
    assert!(
        text.contains("  socket: /tmp/cm-present (present)\n"),
        "{text}"
    );

    // Remote login: reused + socket + persist, and freshly opened without optional fields
    let mut login_reused = Vec::new();
    crate::output::remote::write_remote_login_output(
        &mut login_reused,
        &contract::RemoteLoginOutput {
            schema_version: OUTPUT_SCHEMA_VERSION,
            profile: Some("prod".to_string()),
            login_host: "alice@prod".to_string(),
            authenticated: true,
            reused_existing: true,
            stale_socket_removed: false,
            socket_path: Some("/tmp/cm-prod".to_string()),
            control_persist_seconds: Some(900),
        },
    )
    .expect("reused login");
    assert_eq!(
        String::from_utf8(login_reused).expect("utf8"),
        "Reused active ControlMaster session for alice@prod\n  socket: /tmp/cm-prod\n  control_persist: 900s\n"
    );

    let mut login_new = Vec::new();
    crate::output::remote::write_remote_login_output(
        &mut login_new,
        &contract::RemoteLoginOutput {
            schema_version: OUTPUT_SCHEMA_VERSION,
            profile: None,
            login_host: "alice@dev".to_string(),
            authenticated: true,
            reused_existing: false,
            stale_socket_removed: true,
            socket_path: None,
            control_persist_seconds: None,
        },
    )
    .expect("new login");
    assert_eq!(
        String::from_utf8(login_new).expect("utf8"),
        "Opened ControlMaster session for alice@dev\n"
    );

    // Remote logout: already_closed, closed, failed with detail, failed without detail
    let mut logout_out = Vec::new();
    write_remote_logout_output(
        &mut logout_out,
        &contract::RemoteLogoutOutput {
            schema_version: OUTPUT_SCHEMA_VERSION,
            sessions: vec![
                contract::RemoteLogoutEntry {
                    profile: Some("a".to_string()),
                    login_host: "host-a".to_string(),
                    closed: false,
                    already_closed: true,
                    socket_path: None,
                    detail: None,
                },
                contract::RemoteLogoutEntry {
                    profile: None,
                    login_host: "host-b".to_string(),
                    closed: true,
                    already_closed: false,
                    socket_path: Some("/tmp/b".to_string()),
                    detail: None,
                },
                contract::RemoteLogoutEntry {
                    profile: Some("c".to_string()),
                    login_host: "host-c".to_string(),
                    closed: false,
                    already_closed: false,
                    socket_path: None,
                    detail: Some("permission denied".to_string()),
                },
                contract::RemoteLogoutEntry {
                    profile: None,
                    login_host: "host-d".to_string(),
                    closed: false,
                    already_closed: false,
                    socket_path: None,
                    detail: None,
                },
            ],
        },
    )
    .expect("logout");
    let logout_text = String::from_utf8(logout_out).expect("utf8");
    assert_eq!(
        logout_text,
        "a (host-a): already closed\nhost-b: closed ControlMaster session\nc (host-c): failed to close (permission denied)\nhost-d: failed to close (unknown error)\n"
    );
}
