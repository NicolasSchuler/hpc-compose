
use super::*;
use crate::insight::files::line_looks_like_failure_cause;

#[test]
fn debug_report_preserves_exact_pretty_json_bytes() {
    let report = DebugReport {
        schema_version: 1,
        tracked: false,
        compose_file: PathBuf::from("compose.yaml"),
        job_id: None,
        summary: DebugSummary {
            scheduler_state: None,
            failed_service: None,
            exit_code: None,
            log_path: None,
            likely_cause: None,
            fix: None,
            next_command: "hpc-compose up -f compose.yaml".to_string(),
        },
        status: None,
        ps: None,
        batch_log: Some(DebugLogTail {
            service_name: None,
            path: PathBuf::from("logs/batch.log"),
            present: false,
            lines: Vec::new(),
            note: Some("batch log missing".to_string()),
        }),
        service_logs: Vec::new(),
        notes: Vec::new(),
        recommendation: "run plan first".to_string(),
        preflight: None,
    };

    let actual = crate::output::to_pretty_json(&report).expect("serialize debug fixture");
    let expected = r#"{
  "schema_version": 1,
  "tracked": false,
  "compose_file": "compose.yaml",
  "job_id": null,
  "summary": {
    "scheduler_state": null,
    "failed_service": null,
    "exit_code": null,
    "log_path": null,
    "next_command": "hpc-compose up -f compose.yaml"
  },
  "status": null,
  "ps": null,
  "batch_log": {
    "service_name": null,
    "path": "logs/batch.log",
    "present": false,
    "lines": [],
    "note": "batch log missing"
  },
  "service_logs": [],
  "notes": [],
  "recommendation": "run plan first",
  "preflight": null
}"#;
    assert_eq!(actual, expected);
    assert!(!actual.ends_with('\n'));
}

#[test]
fn failure_cause_matcher_requires_word_boundaries_and_ignores_zero_error_summaries() {
    for benign in [
        "loading bloom weights from checkpoint",
        "room temperature calibrated",
        "completed build with 0 errors and 2 warnings",
        "validation summary: errors: 0, skipped: 1",
        "linter finished: errors=0",
        "error: 0",
        "no errors detected",
        "zero errors found",
        "skilledup worker ready",
        "fatalistic heuristic disabled",
    ] {
        assert!(
            !line_looks_like_failure_cause(benign),
            "benign line must not match failure cause: {benign:?}"
        );
    }

    for real_failure in [
        "ERROR: connection refused on port 8000",
        "slurmstepd: error: Detected 1 oom-kill event",
        "OOM killer terminated rank 0",
        "Traceback (most recent call last):",
        "FATAL: checkpoint directory missing",
        "Process killed by signal 9",
        "finished with 3 errors",
        "errors: 2 failed checks",
        "ERROR: aborting (0 errors allowed)",
        "torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 2.00 GiB",
        "KeyError: 'lr'",
    ] {
        assert!(
            line_looks_like_failure_cause(real_failure),
            "failure line must match: {real_failure:?}"
        );
    }
}

fn log(service: Option<&str>, lines: &[&str]) -> DebugLogTail {
    DebugLogTail {
        service_name: service.map(str::to_string),
        path: PathBuf::from("unused.log"),
        present: true,
        lines: lines.iter().map(|line| line.to_string()).collect(),
        note: None,
    }
}

#[test]
fn a_traceback_is_summed_up_by_the_error_it_ends_with() {
    let traceback = "Traceback (most recent call last):";
    let named = [log(
        Some("trainer"),
        &["step 12", traceback, "  File \"t.py\"", "KeyError: 'lr'"],
    )];
    assert_eq!(failure_line(&named, "trainer"), Some("KeyError: 'lr'"));
    assert_eq!(failure_line(&named, "other"), None);
    // Cut off before the error: the traceback itself is still a lead.
    let cut = [log(Some("trainer"), &[traceback, "  File \"t.py\""])];
    assert_eq!(failure_line(&cut, "trainer"), Some(traceback));
}

#[test]
fn a_failed_service_shows_its_own_log_and_names_the_others() {
    let logs = [
        log(None, &[]),
        log(Some("tensorboard"), &["ready"]),
        log(Some("trainer"), &["boom"]),
    ];
    let names = |logs: &[&DebugLogTail]| -> Vec<Option<String>> {
        logs.iter().map(|log| log.service_name.clone()).collect()
    };
    let (shown, others) = logs_to_show(logs.iter().collect(), Some("trainer"));
    assert_eq!(names(&shown), [Some("trainer".to_string())]);
    assert_eq!(others, ["tensorboard"]);
    let (shown, others) = logs_to_show(logs.iter().collect(), None);
    assert_eq!((shown.len(), others.len()), (3, 0));
}

fn sample_status_snapshot(
    state: &str,
    terminal: bool,
    failed: bool,
    failed_service: Option<&str>,
) -> hpc_compose::job::observations::StatusSnapshot {
    use crate::job::observations::{BatchLogStatus, PsServiceRow, SchedulerStatus};
    use crate::job::repository::{
        SchedulerSource, SubmissionBackend, SubmissionKind, SubmissionRecord,
    };
    let services = if let Some(name) = failed_service {
        vec![PsServiceRow {
            service_name: name.to_string(),
            path: PathBuf::from(format!("{name}.log")),
            present: true,
            updated_at: None,
            updated_age_seconds: None,
            log_path: None,
            step_name: None,
            launch_index: Some(0),
            launcher_pid: None,
            healthy: Some(false),
            completed_successfully: Some(false),
            readiness_configured: None,
            status: Some("failed".to_string()),
            failure_policy_mode: None,
            restart_count: None,
            max_restarts: None,
            window_seconds: None,
            max_restarts_in_window: None,
            restart_failures_in_window: None,
            last_exit_code: Some(137),
            started_at: Some(10),
            ready_at: None,
            finished_at: Some(85),
            stop_reason: None,
            duration_seconds: Some(75),
            assertions: None,
            placement_mode: None,
            nodes: None,
            ntasks: None,
            ntasks_per_node: None,
            nodelist: None,
        }]
    } else {
        Vec::new()
    };
    hpc_compose::job::observations::StatusSnapshot {
        record: SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "9001".to_string(),
            submitted_at: 1,
            compose_file: PathBuf::from("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: PathBuf::from("/work"),
            script_path: PathBuf::from("job.sbatch"),
            cache_dir: PathBuf::from("/work/cache"),
            runtime_root: None,
            batch_log: PathBuf::from("slurm-9001.out"),
            batch_log_managed: false,
            service_logs: std::collections::BTreeMap::new(),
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
        },
        scheduler: SchedulerStatus {
            state: state.to_string(),
            source: SchedulerSource::Squeue,
            terminal,
            failed,
            detail: None,
        },
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: PathBuf::from("/work/logs"),
        batch_log: BatchLogStatus {
            path: PathBuf::from("slurm-9001.out"),
            present: true,
            updated_at: None,
            updated_age_seconds: None,
        },
        services,
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    }
}

fn report_from_status(
    status: Option<hpc_compose::job::observations::StatusSnapshot>,
    ps: Option<hpc_compose::job::observations::PsSnapshot>,
    tracked: bool,
) -> DebugReport {
    let summary = status
        .as_ref()
        .map(|s| build_debug_summary(s, "hpc-compose logs --job-id 9001".to_string(), None))
        .unwrap_or(DebugSummary {
            scheduler_state: None,
            failed_service: None,
            exit_code: None,
            log_path: None,
            likely_cause: None,
            fix: None,
            next_command: "hpc-compose plan".to_string(),
        });
    DebugReport {
        schema_version: 1,
        tracked,
        compose_file: PathBuf::from("compose.yaml"),
        job_id: tracked.then(|| "9001".to_string()),
        summary,
        status,
        ps,
        batch_log: None,
        service_logs: Vec::new(),
        notes: Vec::new(),
        recommendation: "check logs".to_string(),
        preflight: None,
    }
}

#[test]
fn build_debug_verdict_covers_failed_service_scheduler_failure_and_active_states() {
    // Failed service with duration + error line
    let failed_svc_status = sample_status_snapshot("FAILED", true, true, Some("trainer"));
    let mut report = report_from_status(Some(failed_svc_status), None, true);
    report.service_logs = vec![log(Some("trainer"), &["OOM killer terminated rank 0"])];
    let verdict = build_debug_verdict(&report).expect("failed service verdict");
    assert!(verdict.contains("trainer"));
    assert!(verdict.contains("exit 137"));
    assert!(verdict.contains("after 1m 15s"));
    assert!(verdict.contains("OOM killer"));

    // Scheduler failed without a failed service, with likely_cause
    let sched_failed = sample_status_snapshot("OUT_OF_MEMORY", true, true, None);
    let mut sched_report = report_from_status(Some(sched_failed), None, true);
    assert_eq!(
        sched_report.summary.log_path,
        Some(PathBuf::from("slurm-9001.out"))
    );
    sched_report.summary.likely_cause = Some("exceeded memory limit".to_string());
    let sched_verdict = build_debug_verdict(&sched_report).expect("scheduler failed verdict");
    assert!(sched_verdict.contains("ended in OUT_OF_MEMORY"));
    assert!(sched_verdict.contains("exceeded memory limit"));

    // Running / active job
    let running = sample_status_snapshot("RUNNING", false, false, None);
    let running_report = report_from_status(Some(running), None, true);
    let active_verdict = build_debug_verdict(&running_report).expect("active verdict");
    assert!(active_verdict.contains("is currently RUNNING"));
}

#[test]
fn emit_debug_report_covers_untracked_succeeded_ps_fallback_and_log_tails() {
    // Untracked archive report with notes
    let mut untracked = report_from_status(None, None, false);
    untracked.notes = vec!["archive note".to_string()];
    emit_debug_report(&untracked, OutputFormat::Text, true, false, false).expect("emit untracked");

    // Tracked succeeded report with notes (short path)
    let ok_status = sample_status_snapshot("COMPLETED", true, false, None);
    let mut ok_report = report_from_status(Some(ok_status), None, true);
    ok_report.notes = vec!["completed note".to_string()];
    emit_debug_report(&ok_report, OutputFormat::Text, false, false, false).expect("emit succeeded");

    // Tracked report with status=None and ps=Some, diagnosed summary, other logs, empty & noted logs
    let failed_status = sample_status_snapshot("FAILED", true, true, Some("trainer"));
    let ps = ps_snapshot_from_status(&failed_status);
    let mut ps_report = report_from_status(None, Some(ps), true);
    ps_report.summary.failed_service = Some("trainer".to_string());
    ps_report.summary.likely_cause = Some("OOM".to_string());
    ps_report.summary.fix = Some("increase mem".to_string());
    ps_report.batch_log = Some(DebugLogTail {
        service_name: None,
        path: PathBuf::from("slurm-9001.out"),
        present: true,
        lines: Vec::new(),
        note: None,
    });
    ps_report.service_logs = vec![
        DebugLogTail {
            service_name: Some("trainer".to_string()),
            path: PathBuf::from("trainer.log"),
            present: true,
            lines: Vec::new(),
            note: Some("log truncated".to_string()),
        },
        log(Some("helper"), &["still alive"]),
    ];
    ps_report.notes = vec!["extra note".to_string()];
    emit_debug_report(&ps_report, OutputFormat::Text, false, false, false)
        .expect("emit ps fallback");

    // Empty present log tail (no note) hits "(empty)" branch
    print_debug_log_tail("batch", ps_report.batch_log.as_ref().unwrap());
}

#[test]
fn debug_guidance_covers_archive_diagnosed_failed_terminal_and_active_branches() {
    use crate::terminal_state::{NextStep, RunDiagnosis};

    // Archive mode without logs or failed service falls back to `events --archive-root`.
    let mut archive_snap = sample_status_snapshot("FAILED", true, true, None);
    archive_snap.batch_log.present = false;
    let (next, rec) = debug_guidance(
        output::DiagnosisContext::Archive(Path::new("/tmp/archive")),
        &archive_snap,
        None,
        false,
        None,
    );
    assert!(next.contains("hpc-compose events --archive-root"), "{next}");
    assert!(rec.contains("archived evidence"));

    // Live mode with diagnosis NextStep::Preflight when preflight already ran switches to Logs.
    let diag = RunDiagnosis {
        likely_cause: "bad env".to_string(),
        fix: "fix env".to_string(),
        next_step: NextStep::Preflight,
    };
    let (next, _) = debug_guidance(
        output::DiagnosisContext::Live(""),
        &archive_snap,
        Some("trainer"),
        true,
        Some(&diag),
    );
    assert!(next.contains("hpc-compose logs"), "{next}");

    // Live mode failed service without diagnosis points directly to service logs.
    let failed_svc = sample_status_snapshot("FAILED", true, true, Some("trainer"));
    let (next, rec) = debug_guidance(
        output::DiagnosisContext::Live(""),
        &failed_svc,
        None,
        false,
        None,
    );
    assert!(next.contains("--service trainer"), "{next}");
    assert!(rec.contains("prints the whole file"));

    // Live mode scheduler failure without failed service: preflight not run vs already run.
    let sched_fail = sample_status_snapshot("FAILED", true, true, None);
    let (next_no_pf, rec_no_pf) = debug_guidance(
        output::DiagnosisContext::Live(""),
        &sched_fail,
        None,
        false,
        None,
    );
    assert!(next_no_pf.contains("--preflight"), "{next_no_pf}");
    assert!(rec_no_pf.contains("check prerequisites"));
    let (next_pf, rec_pf) = debug_guidance(
        output::DiagnosisContext::Live(""),
        &sched_fail,
        None,
        true,
        None,
    );
    assert!(next_pf.contains("hpc-compose logs"), "{next_pf}");
    assert!(rec_pf.contains("service logs"));

    // Live mode terminal job with artifact_export_dir configured suggests `artifacts`.
    let mut terminal_export = sample_status_snapshot("COMPLETED", true, false, None);
    terminal_export.record.artifact_export_dir = Some("/exports".to_string());
    let (next_art, rec_art) = debug_guidance(
        output::DiagnosisContext::Live(""),
        &terminal_export,
        None,
        false,
        None,
    );
    assert!(next_art.contains("hpc-compose artifacts"), "{next_art}");
    assert!(rec_art.contains("export its configured artifacts"));

    // Live mode active job suggests `watch`.
    let active = sample_status_snapshot("RUNNING", false, false, None);
    let (next_watch, rec_watch) = debug_guidance(
        output::DiagnosisContext::Live(""),
        &active,
        Some("trainer"),
        false,
        None,
    );
    assert!(next_watch.contains("hpc-compose watch"), "{next_watch}");
    assert!(rec_watch.contains("still active"));
}

#[test]
fn debug_command_rejects_unknown_service_and_propagates_preflight_failure() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let cache_dir = root.join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();
    let compose = root.join("compose.yaml");
    std::fs::write(
            &compose,
            format!(
                "name: dbg-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
                cache_dir.display()
            ),
        )
        .unwrap();

    let squeue = root.join("fake-squeue");
    let sacct = root.join("fake-sacct");
    crate::platform::write_test_script(&squeue, "#!/bin/sh\necho COMPLETED\n");
    crate::platform::write_test_script(&sacct, "#!/bin/sh\necho COMPLETED\n");

    let context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
        cwd: root.to_path_buf(),
        compose_file_override: Some(compose.clone()),
        binary_overrides: hpc_compose::context::BinaryOverrides {
            sbatch: Some("/definitely/missing-sbatch".to_string()),
            srun: Some("/definitely/missing-srun".to_string()),
            enroot: Some("/definitely/missing-enroot".to_string()),
            squeue: Some(squeue.display().to_string()),
            sacct: Some(sacct.display().to_string()),
            ..Default::default()
        },
        ..Default::default()
    })
    .unwrap();

    let loaded = load::load_submission_inputs(load::LoadRequest::from_context(&context)).unwrap();
    let record = hpc_compose::job::repository::build_submission_record_with_options(
        &compose,
        root,
        &root.join("job.sbatch"),
        &loaded.runtime_plan,
        "9123",
        &hpc_compose::job::repository::SubmissionRecordBuildOptions::default(),
    )
    .unwrap();
    hpc_compose::job::repository::write_submission_record(&record).unwrap();

    // Unknown service produces suggestion error.
    let unknown_err = debug(
        context.clone(),
        DebugOptions {
            job_id: Some("9123".to_string()),
            service: Some("nonexistent".to_string()),
            lines: 20,
            format: Some(OutputFormat::Json),
            quiet: true,
            ..Default::default()
        },
    )
    .expect_err("unknown service");
    assert!(
        unknown_err.to_string().contains("nonexistent"),
        "{unknown_err:#}"
    );

    // Re-running preflight with explicit missing binaries reports preflight failure (exit 3).
    let pf_err = debug(
        context,
        DebugOptions {
            job_id: Some("9123".to_string()),
            lines: 20,
            run_preflight_again: true,
            format: Some(OutputFormat::Text),
            ..Default::default()
        },
    )
    .expect_err("preflight failure");
    assert_eq!(crate::exit::exit_code_for(&pf_err), 3);
}
