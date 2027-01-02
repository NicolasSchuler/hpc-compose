use std::collections::BTreeMap;
use std::path::PathBuf;

use super::{normalized_lines, runtime_service, sample_service_status, submission_record};
use crate::job::{
    ArtifactExportReport, ArtifactManifest, BatchLogStatus, CollectorCoverage,
    CollectorCoverageScope, CollectorCoverageSummary, PsSnapshot, QueueDiagnostics,
    SchedulerSource, SchedulerStatus, ServiceAssertionStatus, ServiceLogStatus, StatusSnapshot,
    StatusVerificationCheck, StatusVerificationReport, WatchdogSnapshot, WatchdogStatus,
};
use crate::output::hints::DiagnosisContext;
use crate::output::status::{
    StatusView, exit_code_cell_for_service, readiness_cell, write_array_status,
    write_artifact_export_report, write_events_report, write_no_logs, write_ps_snapshot,
    write_status_snapshot, write_watchdog_snapshot,
};
use crate::output::table::Cell;
use crate::planner::ImageSource;
use crate::runtime_plan::RuntimePlan;
use crate::spec::SlurmConfig;
use crate::term::StyleContext;

#[test]
fn readiness_cell_reports_failed_only_for_a_failed_probe() {
    let row = |configured: Option<bool>, healthy: Option<bool>| ServiceLogStatus {
        readiness_configured: configured,
        healthy,
        ..sample_service_status(PathBuf::from("/tmp/svc.log"))
    };
    let cases = [
        // (configured, healthy, terminal) -> expected cell
        ((Some(true), Some(true), true), Cell::success("passed")),
        ((Some(true), Some(false), true), Cell::danger("failed")),
        // While the job runs, "not healthy yet" is still probing.
        ((Some(true), Some(false), false), Cell::warning("waiting")),
        // A finished job whose probe never reported has no evidence of failure.
        ((Some(true), None, true), Cell::muted("unchecked")),
        ((Some(true), None, false), Cell::warning("waiting")),
        ((Some(false), Some(false), true), Cell::placeholder()),
        ((None, None, true), Cell::placeholder()),
    ];
    for ((configured, healthy, terminal), expected) in cases {
        assert_eq!(
            readiness_cell(&row(configured, healthy), terminal),
            expected,
            "configured={configured:?} healthy={healthy:?} terminal={terminal}"
        );
    }
}

#[test]
fn write_status_snapshot_omits_window_for_non_restart_or_legacy_state() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(
            ImageSource::Remote("docker://redis:7".into()),
            tmpdir.path().join("prepared.sqsh"),
            None,
        )],
    };
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let status = StatusSnapshot {
        record,
        scheduler: SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        },
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        batch_log: BatchLogStatus {
            path: tmpdir.path().join("slurm-12345.out"),
            present: true,
            updated_at: Some(1),
            updated_age_seconds: Some(1),
        },
        services: vec![
            ServiceLogStatus {
                service_name: "ignore".into(),
                failure_policy_mode: Some("ignore".into()),
                restart_count: Some(0),
                max_restarts: Some(0),
                window_seconds: Some(0),
                max_restarts_in_window: Some(0),
                restart_failures_in_window: Some(0),
                last_exit_code: Some(42),
                placement_mode: None,
                nodes: None,
                ntasks: None,
                ntasks_per_node: None,
                nodelist: None,
                status: Some("failed".into()),
                present: true,
                updated_at: Some(1),
                updated_age_seconds: Some(1),
                ..sample_service_status(tmpdir.path().join(".hpc-compose/12345/logs/ignore.log"))
            },
            ServiceLogStatus {
                service_name: "legacy".into(),
                failure_policy_mode: Some("restart_on_failure".into()),
                restart_count: Some(1),
                max_restarts: Some(3),
                window_seconds: None,
                max_restarts_in_window: None,
                restart_failures_in_window: None,
                last_exit_code: Some(17),
                started_at: None,
                ready_at: None,
                finished_at: None,
                stop_reason: None,
                duration_seconds: None,
                assertions: None,
                placement_mode: None,
                nodes: None,
                ntasks: None,
                ntasks_per_node: None,
                nodelist: None,
                status: Some("failed".into()),
                present: true,
                updated_at: Some(1),
                updated_age_seconds: Some(1),
                path: tmpdir.path().join(".hpc-compose/12345/logs/legacy.log"),
                log_path: None,
                step_name: None,
                launch_index: None,
                launcher_pid: None,
                healthy: None,
                completed_successfully: None,
                readiness_configured: None,
            },
        ],
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut status_out = Vec::new();
    write_status_snapshot(&mut status_out, &StyleContext::plain(), &status, None).expect("status");
    let status_text = String::from_utf8(status_out).expect("utf8");
    let policies: Vec<String> = status_text
        .lines()
        .filter_map(|line| line.trim_start().strip_prefix("failure policy:"))
        .map(|value| value.trim().to_string())
        .collect();
    // Neither a non-restart policy nor legacy state without window fields
    // renders a restart window.
    assert_eq!(policies, ["ignore", "restart_on_failure"], "{status_text}");
    assert!(!status_text.contains("window"), "{status_text}");
    let lines = normalized_lines(&status_text);
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("ignore failed ") && line.contains(" 42 0 ")),
        "{status_text}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("legacy failed ") && line.contains(" 17 1/3 ")),
        "{status_text}"
    );
}

#[test]
fn ps_and_array_tables_end_with_a_newline() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(
            ImageSource::Remote("docker://redis:7".into()),
            tmpdir.path().join("prepared.sqsh"),
            None,
        )],
    };
    let scheduler = SchedulerStatus {
        state: "RUNNING".into(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let ps = crate::job::PsSnapshot {
        record: submission_record(tmpdir.path(), &plan, "12345"),
        scheduler,
        queue_diagnostics: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        services: Vec::new(),
        attempt: None,
        is_resume: None,
        resume_dir: None,
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut out = Vec::new();
    write_ps_snapshot(&mut out, &StyleContext::plain(), &ps, false, None).expect("ps");
    let rendered = String::from_utf8(out).expect("utf8");
    assert!(rendered.ends_with('\n'), "ps table must end with a newline");

    let array = crate::job::ArrayStatusSnapshot {
        available: true,
        reason: None,
        parent_job_id: "12345".into(),
        filtered_task_id: None,
        tasks: vec![crate::job::ArrayTaskStatus {
            task_id: Some(0),
            job_id_raw: "12345_0".into(),
            state: "COMPLETED".into(),
            exit_code: Some("0:0".into()),
            elapsed_seconds: None,
            elapsed: None,
            reason: None,
            source: SchedulerSource::Sacct,
        }],
        state_counts: BTreeMap::from([("COMPLETED".to_string(), 1)]),
        rerun_array: None,
    };
    let mut out = Vec::new();
    write_array_status(&mut out, &StyleContext::plain(), &array).expect("array");
    let rendered = String::from_utf8(out).expect("utf8");
    assert!(
        rendered.ends_with('\n'),
        "array table must end with a newline"
    );
}

#[test]
fn events_text_renders_human_clock_relative_elapsed_delta_and_gates_offsets_on_verbose() {
    let report = crate::job::JobEventsReport {
        job_id: "205".into(),
        events_path: PathBuf::from(".hpc-compose/205/events.jsonl"),
        present: true,
        attempt: Some(0),
        latest_seq: 3,
        parsed_jsonl_lines: 3,
        truncated: false,
        skipped_jsonl_lines: 0,
        events: vec![
            crate::job::JobEvent {
                seq: 1,
                ts_unix: 1_797_521_168, // 2026-12-17T15:26:08Z
                attempt: 0,
                kind: "job.started".into(),
                service: None,
                log_offset: None,
                exit_code: None,
                signal: None,
                stop_reason: None,
                job_status: None,
                node: None,
                phase: None,
                track: None,
                phase_iteration: None,
                not_before_unix: None,
                trigger_type: None,
                elapsed_seconds: None,
                warn_after_seconds: None,
                min_seconds: None,
                request_id: None,
                restart_count: None,
                failure_restart_count: None,
                backoff_seconds: None,
                backoff_until_unix: None,
                is_resume: Some(false),
            },
            crate::job::JobEvent {
                seq: 2,
                ts_unix: 1_797_521_169,
                attempt: 0,
                kind: "service.started".into(),
                service: Some("vllm".into()),
                log_offset: Some(0),
                exit_code: None,
                signal: None,
                stop_reason: None,
                job_status: None,
                node: None,
                phase: None,
                track: None,
                phase_iteration: None,
                not_before_unix: None,
                trigger_type: None,
                elapsed_seconds: None,
                warn_after_seconds: None,
                min_seconds: None,
                request_id: None,
                restart_count: None,
                failure_restart_count: None,
                backoff_seconds: None,
                backoff_until_unix: None,
                is_resume: None,
            },
            crate::job::JobEvent {
                seq: 3,
                ts_unix: 1_797_521_226, // +0:58, 15:27:06Z, (+57s)
                attempt: 0,
                kind: "service.ready".into(),
                service: Some("vllm".into()),
                log_offset: Some(10_757),
                exit_code: None,
                signal: None,
                stop_reason: None,
                job_status: None,
                node: None,
                phase: None,
                track: None,
                phase_iteration: None,
                not_before_unix: None,
                trigger_type: None,
                elapsed_seconds: None,
                warn_after_seconds: None,
                min_seconds: None,
                request_id: None,
                restart_count: None,
                failure_restart_count: None,
                backoff_seconds: None,
                backoff_until_unix: None,
                is_resume: None,
            },
        ],
    };

    let mut plain_out = Vec::new();
    write_events_report(&mut plain_out, &StyleContext::plain(), &report, false)
        .expect("events plain");
    let plain = String::from_utf8(plain_out).expect("utf8");
    assert!(plain.contains("+0:58"), "{plain}");
    assert!(plain.contains("15:27:06Z"), "{plain}");
    assert!(plain.contains("(+57s)"), "{plain}");
    assert!(plain.contains("vllm ready"), "{plain}");
    assert!(!plain.contains("log_offset="), "{plain}");
    assert!(!plain.contains("ts=1797521226"), "{plain}");

    let mut verbose_out = Vec::new();
    write_events_report(&mut verbose_out, &StyleContext::plain(), &report, true)
        .expect("events verbose");
    let verbose = String::from_utf8(verbose_out).expect("utf8");
    assert!(verbose.contains("log_offset=10757"), "{verbose}");
    assert!(verbose.contains("ts=1797521226"), "{verbose}");
}

#[test]
fn watchdog_omits_disabled_and_renders_retrospective_terminal_cleanly() {
    let disabled = WatchdogSnapshot {
        enabled: false,
        action: crate::spec::WatchdogAction::Warn,
        status: WatchdogStatus::Ok,
        message: "disabled".into(),
        grace_period_seconds: 600,
        observations: Vec::new(),
        telemetry_coverage: Vec::new(),
        confidence_notes: Vec::new(),
    };
    let mut out = Vec::new();
    write_watchdog_snapshot(&mut out, &StyleContext::plain(), &disabled).expect("disabled");
    assert!(out.is_empty(), "disabled watchdog must emit nothing");

    let retrospective = WatchdogSnapshot {
        enabled: true,
        action: crate::spec::WatchdogAction::Warn,
        status: WatchdogStatus::Ok,
        message: "did not run: job ended before the 10m grace period".into(),
        grace_period_seconds: 600,
        observations: Vec::new(),
        telemetry_coverage: Vec::new(),
        confidence_notes: Vec::new(),
    };
    let mut retro_out = Vec::new();
    write_watchdog_snapshot(&mut retro_out, &StyleContext::plain(), &retrospective).expect("retro");
    let text = String::from_utf8(retro_out).expect("utf8");
    assert!(
        text.contains("did not run: job ended before the 10m grace period"),
        "{text}"
    );
    assert!(!text.contains("pending"), "{text}");
}

#[test]
fn exit_code_cell_only_marks_zero_and_sigterm_as_expected_during_teardown() {
    let make_row = |code: i32, stop_reason: Option<&str>| ServiceLogStatus {
        service_name: "server".into(),
        status: Some("stopped".into()),
        last_exit_code: Some(code),
        stop_reason: stop_reason.map(str::to_string),
        ..sample_service_status(PathBuf::from("server.log"))
    };

    assert_eq!(
        exit_code_cell_for_service(&make_row(0, Some("completed_trigger"))),
        Cell::plain("0")
    );
    assert_eq!(
        exit_code_cell_for_service(&make_row(143, Some("completed_trigger"))),
        Cell::muted("SIGTERM (expected)")
    );
    for crash_code in [1, 137, 139] {
        assert_eq!(
            exit_code_cell_for_service(&make_row(crash_code, Some("completed_trigger"))),
            Cell::danger(crash_code.to_string()),
            "crash/SIGKILL exit code {crash_code} must stay highlighted as danger, not expected"
        );
    }
}

#[test]
fn write_events_report_keeps_delta_columns_aligned_when_ansi_color_is_enabled() {
    let make_event = |seq: u64, ts_unix: u64, kind: &str| crate::job::JobEvent {
        seq,
        ts_unix,
        attempt: 0,
        kind: kind.into(),
        service: None,
        log_offset: None,
        exit_code: None,
        signal: None,
        stop_reason: None,
        job_status: None,
        node: None,
        phase: None,
        track: None,
        phase_iteration: None,
        not_before_unix: None,
        trigger_type: None,
        elapsed_seconds: None,
        warn_after_seconds: None,
        min_seconds: None,
        request_id: None,
        restart_count: None,
        failure_restart_count: None,
        backoff_seconds: None,
        backoff_until_unix: None,
        is_resume: None,
    };
    let report = crate::job::JobEventsReport {
        job_id: "701".into(),
        events_path: PathBuf::from(".hpc-compose/701/events.jsonl"),
        present: true,
        attempt: Some(0),
        latest_seq: 3,
        truncated: false,
        parsed_jsonl_lines: 3,
        skipped_jsonl_lines: 0,
        events: vec![
            make_event(1, 1_797_521_168, "job.started"),
            make_event(2, 1_797_521_173, "job.complete_on_triggered"),
            make_event(3, 1_797_521_295, "job.finished"),
        ],
    };
    let mut plain_buf = Vec::new();
    write_events_report(&mut plain_buf, &StyleContext::plain(), &report, false).expect("plain");
    let plain = String::from_utf8(plain_buf).expect("utf8");

    let mut color_buf = Vec::new();
    write_events_report(
        &mut color_buf,
        &StyleContext::for_test(true, true),
        &report,
        false,
    )
    .expect("color");
    let colored = String::from_utf8(color_buf).expect("utf8");
    let stripped = crate::insight::files::strip_ansi_sequences(&colored);
    assert_eq!(
        stripped, plain,
        "ANSI-styled event rows must align identically to plain rows:\n{stripped}"
    );
}

#[test]
fn status_verbose_shows_missing_log_paths_and_ended_jobs_say_none_found() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(
            ImageSource::Remote("docker://redis:7".into()),
            tmpdir.path().join("prepared.sqsh"),
            None,
        )],
    };
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let make_snapshot = |state: &str, terminal: bool| StatusSnapshot {
        record: record.clone(),
        scheduler: SchedulerStatus {
            state: state.into(),
            source: SchedulerSource::Squeue,
            terminal,
            failed: false,
            detail: None,
        },
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        batch_log: BatchLogStatus {
            path: tmpdir.path().join("slurm-12345.out"),
            present: false,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: vec![ServiceLogStatus {
            service_name: "app".into(),
            present: false,
            updated_at: None,
            updated_age_seconds: None,
            ..sample_service_status(tmpdir.path().join(".hpc-compose/12345/logs/app.log"))
        }],
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };

    let render = |snapshot: &StatusSnapshot, details: bool| {
        let mut buf = Vec::new();
        crate::output::status::write_status_view(
            &mut buf,
            &StyleContext::plain(),
            snapshot,
            None,
            StatusView {
                archive: false,
                details,
                logs: true,
                cwd: Some(tmpdir.path()),
            },
        )
        .expect("write status");
        String::from_utf8(buf).expect("utf8")
    };

    let pending_default = render(&make_snapshot("PENDING", false), false);
    assert!(
        pending_default.contains("Logs:  none yet"),
        "{pending_default}"
    );

    let pending_verbose = render(&make_snapshot("PENDING", false), true);
    assert!(
        pending_verbose.contains("slurm-12345.out"),
        "{pending_verbose}"
    );
    assert!(pending_verbose.contains("app.log"), "{pending_verbose}");
    assert!(
        pending_verbose.contains("not created yet"),
        "{pending_verbose}"
    );

    let ended_default = render(&make_snapshot("COMPLETED", true), false);
    assert!(
        ended_default.contains("Logs:  none found"),
        "{ended_default}"
    );

    let ended_verbose = render(&make_snapshot("COMPLETED", true), true);
    assert!(ended_verbose.contains("slurm-12345.out"), "{ended_verbose}");
    assert!(ended_verbose.contains("not found"), "{ended_verbose}");
}

#[test]
fn status_events_report_covers_every_event_kind_and_flag() {
    use crate::job::{JobEvent, JobEventsReport};

    let base_event = |seq: u64, ts_unix: u64, kind: &str| JobEvent {
        seq,
        ts_unix,
        attempt: 1,
        kind: kind.to_string(),
        service: None,
        log_offset: None,
        exit_code: None,
        signal: None,
        stop_reason: None,
        job_status: None,
        node: None,
        phase: None,
        track: None,
        phase_iteration: None,
        not_before_unix: None,
        trigger_type: None,
        elapsed_seconds: None,
        warn_after_seconds: None,
        min_seconds: None,
        request_id: None,
        restart_count: None,
        failure_restart_count: None,
        backoff_seconds: None,
        backoff_until_unix: None,
        is_resume: None,
    };

    // Not present branch
    let mut out = Vec::new();
    write_events_report(
        &mut out,
        &StyleContext::plain(),
        &JobEventsReport {
            job_id: "900".into(),
            events_path: PathBuf::from("/tmp/events.jsonl"),
            present: false,
            attempt: None,
            latest_seq: 0,
            parsed_jsonl_lines: 0,
            skipped_jsonl_lines: 0,
            truncated: false,
            events: Vec::new(),
        },
        false,
    )
    .expect("absent");
    assert!(
        String::from_utf8(out)
            .expect("utf8")
            .contains("events.jsonl not present")
    );

    // Empty events branch
    let mut out = Vec::new();
    write_events_report(
        &mut out,
        &StyleContext::plain(),
        &JobEventsReport {
            job_id: "900".into(),
            events_path: PathBuf::from("/tmp/events.jsonl"),
            present: true,
            attempt: None,
            latest_seq: 5,
            parsed_jsonl_lines: 5,
            skipped_jsonl_lines: 0,
            truncated: false,
            events: Vec::new(),
        },
        false,
    )
    .expect("empty");
    assert!(
        String::from_utf8(out)
            .expect("utf8")
            .contains("no matching events; latest_seq=5")
    );

    // Single event exercises delta_w == 0 path
    let mut single_out = Vec::new();
    write_events_report(
        &mut single_out,
        &StyleContext::plain(),
        &JobEventsReport {
            job_id: "900".into(),
            events_path: PathBuf::from("/tmp/events.jsonl"),
            present: true,
            attempt: Some(0),
            latest_seq: 1,
            parsed_jsonl_lines: 1,
            skipped_jsonl_lines: 0,
            truncated: false,
            events: vec![base_event(1, 1_700_000_000, "job.started")],
        },
        false,
    )
    .expect("single");
    assert!(
        String::from_utf8(single_out)
            .expect("utf8")
            .contains("job started")
    );

    // Table covering every single event kind with & without optional fields + node + >=1h elapsed
    let t0 = 1_700_000_000u64;
    let cases: Vec<(JobEvent, &str)> = vec![
        (base_event(1, t0, "job.started"), "job started"),
        (base_event(2, t0 + 1, "job.requeued"), "job requeued"),
        (
            base_event(3, t0 + 2, "job.graceful_stop_requested"),
            "graceful stop requested",
        ),
        (
            JobEvent {
                service: Some("client".into()),
                ..base_event(4, t0 + 3, "job.complete_on_triggered")
            },
            "complete_on triggered by client",
        ),
        (
            base_event(5, t0 + 4, "job.complete_on_triggered"),
            "complete_on triggered",
        ),
        (
            JobEvent {
                signal: Some("SIGTERM".into()),
                ..base_event(6, t0 + 5, "job.signal_received")
            },
            "signal SIGTERM received",
        ),
        (
            base_event(7, t0 + 6, "job.signal_received"),
            "signal received",
        ),
        (
            JobEvent {
                signal: Some("SIGINT".into()),
                ..base_event(8, t0 + 7, "job.signal_forwarded")
            },
            "signal SIGINT forwarded",
        ),
        (
            base_event(9, t0 + 8, "job.signal_forwarded"),
            "signal forwarded",
        ),
        (
            base_event(10, t0 + 9, "job.stage_out_failed"),
            "stage-out failed",
        ),
        (
            JobEvent {
                job_status: Some("FAILED".into()),
                exit_code: Some(1),
                ..base_event(11, t0 + 10, "job.finished")
            },
            "job finished FAILED (exit 1)",
        ),
        (base_event(12, t0 + 11, "job.finished"), "job finished"),
        (
            JobEvent {
                service: Some("api".into()),
                ..base_event(13, t0 + 12, "service.started")
            },
            "api started",
        ),
        (
            base_event(14, t0 + 13, "service.started"),
            "service started",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                ..base_event(15, t0 + 14, "service.ready")
            },
            "api ready",
        ),
        (base_event(16, t0 + 15, "service.ready"), "service ready"),
        (
            JobEvent {
                service: Some("api".into()),
                ..base_event(17, t0 + 16, "service.readiness_failed")
            },
            "api readiness failed",
        ),
        (
            base_event(18, t0 + 17, "service.readiness_failed"),
            "service readiness failed",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                ..base_event(19, t0 + 18, "service.restart_requested")
            },
            "api restart requested",
        ),
        (
            base_event(20, t0 + 19, "service.restart_requested"),
            "service restart requested",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                backoff_seconds: Some(15),
                ..base_event(21, t0 + 20, "service.backoff")
            },
            "api backoff (15s)",
        ),
        (
            base_event(22, t0 + 21, "service.backoff"),
            "service backoff",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                ..base_event(23, t0 + 22, "service.restarted")
            },
            "api restarted",
        ),
        (
            base_event(24, t0 + 23, "service.restarted"),
            "service restarted",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                exit_code: Some(143),
                stop_reason: Some("graceful_stop".into()),
                ..base_event(25, t0 + 24, "service.exited")
            },
            "api exited (exit 143, graceful_stop)",
        ),
        (base_event(26, t0 + 25, "service.exited"), "service exited"),
        (
            JobEvent {
                phase: Some("train".into()),
                track: Some("aux".into()),
                ..base_event(27, t0 + 26, "phase.entered")
            },
            "phase train started [aux]",
        ),
        (
            JobEvent {
                track: Some("main".into()),
                ..base_event(28, t0 + 27, "phase.entered")
            },
            "phase started",
        ),
        (
            JobEvent {
                phase: Some("train".into()),
                elapsed_seconds: Some(42),
                ..base_event(29, t0 + 28, "phase.exited")
            },
            "phase train ended (42s)",
        ),
        (base_event(30, t0 + 29, "phase.exited"), "phase ended"),
        (
            JobEvent {
                phase: Some("train".into()),
                elapsed_seconds: Some(120),
                ..base_event(31, t0 + 30, "phase.overrun")
            },
            "phase train overrun (2m)",
        ),
        (base_event(32, t0 + 31, "phase.overrun"), "phase overrun"),
        (
            JobEvent {
                phase: Some("warmup".into()),
                elapsed_seconds: Some(3),
                ..base_event(33, t0 + 32, "phase.too_short")
            },
            "phase warmup too short (3s)",
        ),
        (
            base_event(34, t0 + 33, "phase.too_short"),
            "phase too short",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                phase: Some("eval".into()),
                node: Some("gpu-01".into()),
                log_offset: Some(1024),
                ..base_event(35, t0 + 3_723, "custom.event")
            },
            "custom.event api eval on gpu-01",
        ),
    ];

    let report = JobEventsReport {
        job_id: "900".into(),
        events_path: PathBuf::from("/tmp/events.jsonl"),
        present: true,
        attempt: Some(1),
        latest_seq: 99,
        parsed_jsonl_lines: cases.len(),
        skipped_jsonl_lines: 2,
        truncated: true,
        events: cases.iter().map(|(ev, _)| ev.clone()).collect(),
    };
    let mut full_out = Vec::new();
    write_events_report(&mut full_out, &StyleContext::plain(), &report, true).expect("events");
    let full_text = String::from_utf8(full_out).expect("utf8");
    for (_, expected) in &cases {
        assert!(
            full_text.contains(expected),
            "missing {expected:?} in:\n{full_text}"
        );
    }
    assert!(
        full_text.contains("+1:02:03"),
        "expected >=1h elapsed:\n{full_text}"
    );
    assert!(full_text.contains("log_offset=1024"), "{full_text}");
    assert!(
        full_text.contains("(output truncated; latest_seq=99)"),
        "{full_text}"
    );
    assert!(
        full_text.contains("skipped 2 malformed line(s)"),
        "{full_text}"
    );
}

#[test]
fn status_reports_array_artifacts_watchdog_ps_verification_coverage_and_cells() {
    use crate::job::{
        ArrayStatusSnapshot, ArrayTaskStatus, BundleExportReport, WatchdogClassification,
        WatchdogObservation, WatchdogResource,
    };

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "status-all".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(ImageSource::Host, PathBuf::new(), None)],
    };
    let record = submission_record(tmpdir.path(), &plan, "4242");

    // write_artifact_export_report with all optional fields & bundles
    let export_report = ArtifactExportReport {
        record: record.clone(),
        manifest_path: tmpdir.path().join("manifest.json"),
        payload_dir: tmpdir.path().join("payload"),
        export_dir: tmpdir.path().join("export"),
        manifest: ArtifactManifest {
            schema_version: 1,
            job_id: "4242".into(),
            collect_policy: "on_success".into(),
            collected_at: "2026-01-01T00:00:00Z".into(),
            job_outcome: "completed".into(),
            attempt: Some(2),
            is_resume: Some(true),
            resume_dir: Some(tmpdir.path().join("prev")),
            declared_source_patterns: vec!["out/**".into()],
            matched_source_paths: vec!["out/a.txt".into()],
            copied_relative_paths: vec!["out/a.txt".into()],
            bundles: BTreeMap::new(),
            file_digests: BTreeMap::new(),
            warnings: Vec::new(),
        },
        selected_bundles: vec!["model".into(), "logs".into()],
        bundles: vec![
            BundleExportReport {
                name: "model".into(),
                export_dir: tmpdir.path().join("export/model"),
                provenance_path: tmpdir.path().join("export/model/prov.json"),
                checksum_path: tmpdir.path().join("export/model/SHA256SUMS"),
                tarball_path: Some(tmpdir.path().join("export/model.tar.gz")),
                tarball_sha256: Some("abc".into()),
                exported_paths: vec![tmpdir.path().join("export/model/w.bin")],
                files: Vec::new(),
                warnings: vec!["large file".into()],
                signature_path: None,
                signer_fingerprint: None,
            },
            BundleExportReport {
                name: "logs".into(),
                export_dir: tmpdir.path().join("export/logs"),
                provenance_path: tmpdir.path().join("export/logs/prov.json"),
                checksum_path: tmpdir.path().join("export/logs/SHA256SUMS"),
                tarball_path: None,
                tarball_sha256: None,
                exported_paths: Vec::new(),
                files: Vec::new(),
                warnings: Vec::new(),
                signature_path: None,
                signer_fingerprint: None,
            },
        ],
        exported_paths: vec![tmpdir.path().join("export/model/w.bin")],
        tarball_paths: vec![tmpdir.path().join("export/model.tar.gz")],
        warnings: vec!["top-level note".into()],
    };
    let mut art_out = Vec::new();
    write_artifact_export_report(&mut art_out, &export_report).expect("artifact report");
    let art_text = String::from_utf8(art_out).expect("utf8");
    for needle in [
        "attempt: 2",
        "is resume: yes",
        "resume dir:",
        "selected bundles: model,logs",
        "warning: top-level note",
        "tarball=",
        "bundle warning 'model': large file",
        "exported:",
    ] {
        assert!(
            art_text.contains(needle),
            "missing {needle:?} in:\n{art_text}"
        );
    }

    // write_array_status: empty tasks & populated tasks with filtered_task_id, reason, rerun_array
    let empty_array = ArrayStatusSnapshot {
        available: true,
        reason: Some("partial query".into()),
        parent_job_id: "4242".into(),
        filtered_task_id: Some(3),
        tasks: Vec::new(),
        state_counts: BTreeMap::new(),
        rerun_array: Some("1,3".into()),
    };
    let mut arr_empty_out = Vec::new();
    write_array_status(&mut arr_empty_out, &StyleContext::plain(), &empty_array)
        .expect("empty array");
    let arr_empty_text = String::from_utf8(arr_empty_out).expect("utf8");
    assert!(arr_empty_text.contains("4242 (task 3)"), "{arr_empty_text}");
    assert!(arr_empty_text.contains("partial query"), "{arr_empty_text}");
    assert!(
        arr_empty_text.contains("slurm.array: \"1,3\""),
        "{arr_empty_text}"
    );
    assert!(
        arr_empty_text.contains("no array tasks reported"),
        "{arr_empty_text}"
    );

    let populated_array = ArrayStatusSnapshot {
        available: true,
        reason: None,
        parent_job_id: "4242".into(),
        filtered_task_id: None,
        tasks: vec![
            ArrayTaskStatus {
                task_id: Some(0),
                job_id_raw: "4242_0".into(),
                state: "COMPLETED".into(),
                exit_code: Some("0:0".into()),
                elapsed_seconds: Some(12),
                elapsed: Some("00:00:12".into()),
                reason: None,
                source: SchedulerSource::Sacct,
            },
            ArrayTaskStatus {
                task_id: None,
                job_id_raw: "4242_[1-2]".into(),
                state: "PENDING".into(),
                exit_code: None,
                elapsed_seconds: None,
                elapsed: None,
                reason: Some("Resources".into()),
                source: SchedulerSource::Squeue,
            },
        ],
        state_counts: BTreeMap::from([("COMPLETED".into(), 1), ("PENDING".into(), 1)]),
        rerun_array: None,
    };
    let mut arr_out = Vec::new();
    write_array_status(&mut arr_out, &StyleContext::plain(), &populated_array).expect("array");
    let arr_text = String::from_utf8(arr_out).expect("utf8");
    assert!(arr_text.contains("4242_[1-2]"), "{arr_text}");
    assert!(arr_text.contains("Resources"), "{arr_text}");

    // write_watchdog_snapshot: empty-warning, empty-ok, populated warning/ok/pending + Cancel
    let mut wd_warn_empty = Vec::new();
    write_watchdog_snapshot(
        &mut wd_warn_empty,
        &StyleContext::plain(),
        &WatchdogSnapshot {
            enabled: true,
            action: crate::spec::WatchdogAction::Warn,
            status: WatchdogStatus::Warning,
            message: "GPU idle for 10m".into(),
            grace_period_seconds: 120,
            observations: Vec::new(),
            telemetry_coverage: Vec::new(),
            confidence_notes: Vec::new(),
        },
    )
    .expect("wd warn empty");
    assert!(
        String::from_utf8(wd_warn_empty)
            .expect("utf8")
            .contains("GPU idle for 10m")
    );

    for (status, action, expected_status, expected_action) in [
        (
            WatchdogStatus::Warning,
            crate::spec::WatchdogAction::Cancel,
            "warning",
            "action=cancel",
        ),
        (
            WatchdogStatus::Ok,
            crate::spec::WatchdogAction::Warn,
            "ok",
            "action=warn",
        ),
        (
            WatchdogStatus::Pending,
            crate::spec::WatchdogAction::Warn,
            "pending",
            "action=warn",
        ),
    ] {
        let mut wd_out = Vec::new();
        write_watchdog_snapshot(
            &mut wd_out,
            &StyleContext::plain(),
            &WatchdogSnapshot {
                enabled: true,
                action,
                status,
                message: "obs msg".into(),
                grace_period_seconds: 60,
                observations: vec![WatchdogObservation {
                    resource: WatchdogResource::Gpu,
                    status,
                    classification: WatchdogClassification::Idle,
                    window_seconds: 300,
                    observed_seconds: 180,
                    sample_count: 6,
                    mean_compute_pct: Some(1.5),
                    max_compute_pct: None,
                    memory_resident_pct: Some(80.0),
                    memory_signal: None,
                    message: "gpu stayed idle".into(),
                }],
                telemetry_coverage: Vec::new(),
                confidence_notes: Vec::new(),
            },
        )
        .expect("wd obs");
        let wd_text = String::from_utf8(wd_out).expect("utf8");
        assert!(wd_text.contains(expected_status), "{wd_text}");
        assert!(wd_text.contains(expected_action), "{wd_text}");
        assert!(wd_text.contains("mean_compute=1.5%"), "{wd_text}");
        assert!(wd_text.contains("gpu stayed idle"), "{wd_text}");
    }

    // write_telemetry_coverage_warnings deduplicates across groups
    let degraded = CollectorCoverageSummary {
        collector: "gpu".into(),
        coverage: CollectorCoverage {
            scope: CollectorCoverageScope::BatchNode,
            observed_nodes: 1,
            expected_nodes: 2,
            degraded: true,
            currently_degraded: Some(true),
            degraded_ticks: Some(1),
            reason: Some("second node missing".into()),
        },
    };
    let mut cov_out = Vec::new();
    crate::output::status::write_telemetry_coverage_warnings(
        &mut cov_out,
        &StyleContext::plain(),
        &[
            std::slice::from_ref(&degraded),
            std::slice::from_ref(&degraded),
        ],
    )
    .expect("coverage");
    let cov_text = String::from_utf8(cov_out).expect("utf8");
    assert_eq!(
        cov_text.matches("TELEMETRY DEGRADED").count(),
        1,
        "{cov_text}"
    );

    // write_ps_snapshot: empty services with pending_reason & diagnosis_context, plus verbose populated
    let mut ps_empty = Vec::new();
    write_ps_snapshot(
        &mut ps_empty,
        &StyleContext::plain(),
        &PsSnapshot {
            record: record.clone(),
            scheduler: SchedulerStatus {
                state: "PENDING".into(),
                source: SchedulerSource::Squeue,
                terminal: false,
                failed: false,
                detail: None,
            },
            queue_diagnostics: Some(QueueDiagnostics {
                pending_reason: Some("Resources".into()),
                eligible_time: None,
                start_time: None,
            }),
            log_dir: tmpdir.path().join("logs"),
            services: Vec::new(),
            attempt: Some(1),
            is_resume: None,
            resume_dir: None,
            phase_strip: None,
            job_started_at_unix: None,
        },
        false,
        Some(DiagnosisContext::Live("")),
    )
    .expect("ps empty");
    let ps_empty_text = String::from_utf8(ps_empty).expect("utf8");
    assert!(ps_empty_text.contains("attempt 1"), "{ps_empty_text}");
    assert!(ps_empty_text.contains("pending reason"), "{ps_empty_text}");
    assert!(
        ps_empty_text.contains("no service state recorded yet"),
        "{ps_empty_text}"
    );

    let mut svc_row = sample_service_status(tmpdir.path().join("logs/app.log"));
    svc_row.service_name = "app".into();
    svc_row.stop_reason = Some("completed_trigger".into());
    svc_row.restart_count = Some(4);
    svc_row.max_restarts = Some(3);
    svc_row.last_exit_code = Some(137);
    svc_row.readiness_configured = Some(true);
    svc_row.healthy = None;

    let mut svc_graceful = sample_service_status(tmpdir.path().join("logs/b.log"));
    svc_graceful.service_name = "helper".into();
    svc_graceful.stop_reason = Some("graceful_stop".into());
    svc_graceful.restart_count = Some(1);
    svc_graceful.max_restarts = Some(3);
    svc_graceful.last_exit_code = None;
    svc_graceful.readiness_configured = Some(false);

    let mut svc_cleanup = sample_service_status(tmpdir.path().join("logs/c.log"));
    svc_cleanup.service_name = "sidecar".into();
    svc_cleanup.stop_reason = Some("cleanup".into());
    svc_cleanup.restart_count = Some(2);
    svc_cleanup.max_restarts = None;
    svc_cleanup.last_exit_code = Some(0);
    svc_cleanup.readiness_configured = None;
    svc_cleanup.healthy = None;
    svc_cleanup.assertions = Some(ServiceAssertionStatus {
        configured: true,
        status: Some("failed".into()),
        expected_exit_code: Some(0),
        artifacts_contain: Some("out.txt".into()),
        duration_seconds: Some(12),
        max_duration_seconds: Some(10),
        failures: vec!["duration exceeded".into()],
    });
    svc_cleanup.placement_mode = Some("distributed".into());
    svc_cleanup.nodes = Some(2);

    let mut ps_verbose = Vec::new();
    write_ps_snapshot(
        &mut ps_verbose,
        &StyleContext::plain(),
        &PsSnapshot {
            record: record.clone(),
            scheduler: SchedulerStatus {
                state: "COMPLETED".into(),
                source: SchedulerSource::Sacct,
                terminal: true,
                failed: false,
                detail: None,
            },
            queue_diagnostics: None,
            log_dir: tmpdir.path().join("logs"),
            services: vec![svc_row.clone(), svc_graceful.clone(), svc_cleanup.clone()],
            attempt: None,
            is_resume: None,
            resume_dir: None,
            phase_strip: None,
            job_started_at_unix: None,
        },
        true,
        None,
    )
    .expect("ps verbose");
    let ps_v_text = String::from_utf8(ps_verbose).expect("utf8");
    assert!(ps_v_text.contains("stopped by complete_on"), "{ps_v_text}");
    assert!(ps_v_text.contains("stopped (graceful)"), "{ps_v_text}");
    assert!(ps_v_text.contains("stopped (cleanup)"), "{ps_v_text}");
    assert!(ps_v_text.contains("4 (max auto 3)"), "{ps_v_text}");
    assert!(ps_v_text.contains("1/3"), "{ps_v_text}");
    assert!(ps_v_text.contains("unchecked"), "{ps_v_text}");
    assert!(ps_v_text.contains("app.log"), "{ps_v_text}");

    // write_status_view covering verification (errors, warnings, ok, empty checks),
    // archive logs, present log with no age, assertions, placement, LocalOnly terminal text
    assert_eq!(
        crate::output::status::scheduler_source_text(SchedulerSource::LocalOnly, true),
        "from saved files; Slurm not asked"
    );
    assert_eq!(
        crate::output::status::scheduler_source_text(SchedulerSource::LocalOnly, false),
        "local-only"
    );

    for (verification, expected) in [
        (
            StatusVerificationReport {
                schema_version: 1,
                ok: false,
                errors: 1,
                warnings: 0,
                checks: vec![
                    StatusVerificationCheck {
                        id: "E1".into(),
                        severity: "error".into(),
                        status: "failed".into(),
                        summary: "script drifted".into(),
                        detail: Some("sha mismatch".into()),
                        suggestion: Some("re-render".into()),
                    },
                    StatusVerificationCheck {
                        id: "W1".into(),
                        severity: "warning".into(),
                        status: "warn".into(),
                        summary: "stale cache".into(),
                        detail: None,
                        suggestion: None,
                    },
                    StatusVerificationCheck {
                        id: "I1".into(),
                        severity: "info".into(),
                        status: "ok".into(),
                        summary: "meta ok".into(),
                        detail: None,
                        suggestion: None,
                    },
                ],
            },
            "drift detected (errors: 1, warnings: 0)",
        ),
        (
            StatusVerificationReport {
                schema_version: 1,
                ok: true,
                errors: 0,
                warnings: 1,
                checks: Vec::new(),
            },
            "warnings (errors: 0, warnings: 1)",
        ),
        (
            StatusVerificationReport {
                schema_version: 1,
                ok: true,
                errors: 0,
                warnings: 0,
                checks: Vec::new(),
            },
            "ok (errors: 0, warnings: 0)",
        ),
    ] {
        let mut present_no_age = svc_cleanup.clone();
        present_no_age.present = true;
        present_no_age.updated_age_seconds = None;
        let status_snap = StatusSnapshot {
            record: record.clone(),
            scheduler: SchedulerStatus {
                state: "COMPLETED".into(),
                source: SchedulerSource::LocalOnly,
                terminal: true,
                failed: false,
                detail: Some("local note".into()),
            },
            queue_diagnostics: Some(QueueDiagnostics {
                pending_reason: None,
                eligible_time: Some("2026-01-01T00:00:00Z".into()),
                start_time: Some("2026-01-01T00:01:00Z".into()),
            }),
            array: None,
            verification: Some(verification),
            log_dir: tmpdir.path().join("logs"),
            batch_log: BatchLogStatus {
                path: tmpdir.path().join("slurm-4242.out"),
                present: false,
                updated_at: None,
                updated_age_seconds: None,
            },
            services: vec![present_no_age],
            telemetry_coverage: Vec::new(),
            watchdog: None,
            attempt: None,
            is_resume: Some(false),
            resume_dir: Some(tmpdir.path().join("prev")),
            attention: Default::default(),
            freshness: Default::default(),
            phase_strip: None,
            job_started_at_unix: None,
        };
        let mut buf = Vec::new();
        crate::output::status::write_status_view(
            &mut buf,
            &StyleContext::plain(),
            &status_snap,
            None,
            StatusView {
                archive: true,
                details: true,
                logs: true,
                cwd: None,
            },
        )
        .expect("status view");
        let text = String::from_utf8(buf).expect("utf8");
        assert!(text.contains(expected), "missing {expected:?} in:\n{text}");
        assert!(text.contains("not exported"), "{text}");
        assert!(text.contains("present"), "{text}");
        assert!(text.contains("duration exceeded"), "{text}");
        assert!(text.contains("distributed nodes=2"), "{text}");
    }

    // write_no_logs archive branch
    let mut no_logs = Vec::new();
    write_no_logs(&mut no_logs, &StyleContext::plain(), true, true).expect("no logs archive");
    assert!(
        String::from_utf8(no_logs)
            .expect("utf8")
            .contains("not part of this export")
    );
}
