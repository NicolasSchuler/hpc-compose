use std::fs;

use crate::job::model::{
    RequestedWalltime, SchedulerSource, SubmissionBackend, normalize_scheduler_state,
};
use crate::job::runtime_state::ServiceStatus;
use crate::time_util::unix_timestamp_now;

use super::super::array::command_failure_detail;
use super::super::probes::{
    QueueDiagnosticsProbe, build_status_queue_diagnostics, scheduler_status_from_probe,
};
use super::super::state::{build_log_status, derive_service_status, normalize_scheduler_metadata};
use super::super::*;
use super::*;

#[test]
fn walltime_and_log_status_helpers_cover_edge_cases() {
    assert_eq!(format_walltime_duration(3_661), "01:01:01");
    assert_eq!(format_walltime_duration(90_061), "1-01:01:01");
    assert_eq!(parse_scheduler_timestamp("not-a-timestamp"), None);
    assert!(parse_scheduler_timestamp("2026-04-10T12:00:00Z").is_some());
    assert_eq!(
        parse_scheduler_timestamp("2024-02-29T12:00:00.500Z"),
        parse_scheduler_timestamp("2024-02-29T12:00:00")
    );
    for invalid in [
        "2026-02-31T12:00:00Z",
        "2026-02-29T12:00:00Z",
        "2026-13-01T12:00:00Z",
        "2026-04-10T12:00:00.500+02:00",
        "2026-04-10T12:00:00ZZ",
        "2026-04-10 12:00:00Z",
    ] {
        assert_eq!(
            parse_scheduler_timestamp(invalid),
            None,
            "invalid scheduler timestamp {invalid:?} must be rejected"
        );
    }

    let running = build_scheduler_status("RUNNING".into(), SchedulerSource::Squeue);
    let pending = build_scheduler_status("PENDING".into(), SchedulerSource::Squeue);
    let record = walltime_record(Some(RequestedWalltime {
        original: "00:10:00".into(),
        seconds: 600,
    }));

    assert!(walltime_progress(&record, &pending, None, Some(1_200), 1_500).is_none());
    assert!(
        walltime_progress(&walltime_record(None), &running, None, Some(1_200), 1_500).is_none()
    );

    // Queue time never counts: without a scheduler or supervisor start the
    // gauge stays empty instead of counting from `submitted_at`.
    assert!(walltime_progress(&record, &running, None, None, 1_500).is_none());

    let from_runtime_start = walltime_progress(&record, &running, None, Some(1_400), 1_500)
        .expect("progress from the supervisor start");
    assert_eq!(from_runtime_start.elapsed_seconds, 100);
    assert_eq!(from_runtime_start.remaining_seconds, 500);

    let queue = QueueDiagnostics {
        pending_reason: None,
        eligible_time: None,
        start_time: Some("1970-01-01T00:20:00Z".into()),
    };
    let from_queue_start = walltime_progress(&record, &running, Some(&queue), None, 1_500)
        .expect("progress from queue start");
    assert_eq!(from_queue_start.elapsed_seconds, 300);

    let saturated = walltime_progress(&record, &running, Some(&queue), None, 9_999)
        .expect("saturated progress");
    assert_eq!(saturated.elapsed_seconds, 600);
    assert_eq!(saturated.remaining_seconds, 0);
    assert_eq!(walltime_progress_percent(&saturated), 100);

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = build_log_status(&tmpdir.path().join("missing.log"), 10);
    assert!(!missing.present);
    assert!(missing.updated_at.is_none());
    assert!(missing.updated_age_seconds.is_none());

    let log = tmpdir.path().join("app.log");
    fs::write(&log, "ready\n").expect("log");
    let present = build_log_status(&log, unix_timestamp_now());
    assert!(present.present);
    assert!(present.updated_at.is_some());
}

#[test]
fn job_start_prefers_the_scheduler_start_and_falls_back_to_the_supervisor_start() {
    let queue_with_start = |start_time: Option<&str>| QueueDiagnostics {
        pending_reason: None,
        eligible_time: None,
        start_time: start_time.map(str::to_string),
    };
    let scheduler_started = queue_with_start(Some("1970-01-01T00:20:00Z"));

    // The scheduler start wins: the walltime limit counts from it.
    assert_eq!(
        resolve_job_start_unix(Some(&scheduler_started), Some(1_000)),
        Some(1_200)
    );
    assert_eq!(
        resolve_job_start_unix(Some(&scheduler_started), None),
        Some(1_200)
    );

    // A missing or unparsable scheduler start falls back to the supervisor.
    for start_time in [None, Some("N/A"), Some("Unknown")] {
        let queue = queue_with_start(start_time);
        assert_eq!(
            resolve_job_start_unix(Some(&queue), Some(1_000)),
            Some(1_000),
            "{start_time:?}"
        );
        assert_eq!(resolve_job_start_unix(Some(&queue), None), None);
    }
    assert_eq!(resolve_job_start_unix(None, Some(1_000)), Some(1_000));
    assert_eq!(resolve_job_start_unix(None, None), None);

    // The gauge follows the same rule and never covers a queued job.
    let record = walltime_record(Some(RequestedWalltime {
        original: "01:00:00".into(),
        seconds: 3_600,
    }));
    let running = build_scheduler_status("RUNNING".into(), SchedulerSource::Squeue);
    let pending = build_scheduler_status("PENDING".into(), SchedulerSource::Squeue);
    let from_scheduler = walltime_progress(
        &record,
        &running,
        Some(&scheduler_started),
        Some(1_000),
        1_500,
    )
    .expect("progress from the scheduler start");
    assert_eq!(from_scheduler.elapsed_seconds, 300);
    let unparsable = queue_with_start(Some("Unknown"));
    let from_supervisor =
        walltime_progress(&record, &running, Some(&unparsable), Some(1_000), 1_500)
            .expect("progress from the supervisor start");
    assert_eq!(from_supervisor.elapsed_seconds, 500);
    assert!(
        walltime_progress(
            &record,
            &pending,
            Some(&scheduler_started),
            Some(1_000),
            1_500
        )
        .is_none()
    );
}

#[test]
fn job_start_for_state_is_absent_while_queued_and_set_by_the_supervisor_once_finished() {
    let scheduler_started = QueueDiagnostics {
        pending_reason: None,
        eligible_time: None,
        start_time: Some("1970-01-01T00:20:00Z".into()),
    };
    let resolve = |state: &str, supervisor_start: Option<u64>| {
        resolve_job_start_for_state_unix(
            &build_scheduler_status(state.into(), SchedulerSource::Squeue),
            Some(&scheduler_started),
            supervisor_start,
        )
    };

    // Running: the scheduler start, as in `resolve_job_start_unix`.
    assert_eq!(resolve("RUNNING", Some(1_000)), Some(1_200));
    assert_eq!(resolve("RUNNING", None), Some(1_200));
    assert_eq!(
        resolve_job_start_for_state_unix(
            &build_scheduler_status("RUNNING".into(), SchedulerSource::Squeue),
            None,
            Some(1_000)
        ),
        Some(1_000)
    );

    // Queued: squeue's start is an estimate, and a supervisor start can
    // only be left over from an attempt before a requeue.
    for queued in ["PENDING", "CONFIGURING"] {
        assert!(JobState::parse(queued).is_queued());
        assert_eq!(resolve(queued, Some(1_000)), None, "{queued}");
        assert_eq!(resolve(queued, None), None, "{queued}");
    }

    // Any other state: what the supervisor recorded, never squeue's value.
    for state in [
        "COMPLETING",
        "COMPLETED",
        "FAILED",
        "TIMEOUT",
        "CANCELLED",
        "unknown",
    ] {
        assert!(!JobState::parse(state).is_queued());
        assert_eq!(resolve(state, Some(1_000)), Some(1_000), "{state}");
        assert_eq!(resolve(state, None), None, "{state}");
    }
    assert!(!JobState::parse("RUNNING").is_queued());
}

#[test]
fn scheduler_helpers_cover_probe_and_service_status_paths() {
    let pending_scheduler = build_scheduler_status("PENDING".into(), SchedulerSource::Squeue);
    let squeue = QueueDiagnosticsProbe {
        state: Some("PENDING".into()),
        attributed_state: None,
        pending_reason: Some("Resources".into()),
        eligible_time: None,
        start_time: Some("2026-04-10T12:00:00".into()),
    };
    let sacct = QueueDiagnosticsProbe {
        state: Some("PENDING".into()),
        attributed_state: None,
        pending_reason: Some("Priority".into()),
        eligible_time: Some("2026-04-10T11:55:00".into()),
        start_time: None,
    };
    let diagnostics =
        build_status_queue_diagnostics(&pending_scheduler, Some(&squeue), Some(&sacct))
            .expect("pending diagnostics");
    assert_eq!(diagnostics.pending_reason.as_deref(), Some("Resources"));
    assert_eq!(
        diagnostics.eligible_time.as_deref(),
        Some("2026-04-10T11:55:00")
    );
    assert_eq!(
        diagnostics.start_time.as_deref(),
        Some("2026-04-10T12:00:00")
    );

    let running_scheduler = build_scheduler_status("RUNNING".into(), SchedulerSource::Squeue);
    let start_only = build_status_queue_diagnostics(
        &running_scheduler,
        Some(&QueueDiagnosticsProbe {
            state: Some("RUNNING".into()),
            attributed_state: None,
            pending_reason: Some("ignored".into()),
            eligible_time: None,
            start_time: Some("2026-04-10T12:01:00".into()),
        }),
        None,
    )
    .expect("start-only diagnostics");
    assert!(start_only.pending_reason.is_none());
    assert_eq!(
        start_only.start_time.as_deref(),
        Some("2026-04-10T12:01:00")
    );
    assert!(build_status_queue_diagnostics(&running_scheduler, None, None).is_none());

    assert!(scheduler_status_from_probe(None, SchedulerSource::Squeue).is_none());
    let sacct_status = scheduler_status_from_probe(
        Some(&QueueDiagnosticsProbe {
            state: Some("COMPLETED".into()),
            attributed_state: None,
            pending_reason: None,
            eligible_time: None,
            start_time: None,
        }),
        SchedulerSource::Sacct,
    )
    .expect("scheduler status");
    assert_eq!(sacct_status.state, "COMPLETED");
    assert_eq!(scheduler_source_label(sacct_status.source), "sacct");

    let mut ready = runtime_entry();
    ready.healthy = Some(true);
    assert_eq!(
        active_launcher_pid(&ready, SubmissionBackend::Slurm),
        Some(std::process::id())
    );
    assert_eq!(
        derive_service_status(&running_scheduler, Some(&ready), SubmissionBackend::Slurm),
        ServiceStatus::Ready
    );

    let mut starting = runtime_entry();
    starting.readiness_configured = Some(true);
    assert_eq!(
        derive_service_status(
            &running_scheduler,
            Some(&starting),
            SubmissionBackend::Slurm
        ),
        ServiceStatus::Starting
    );

    let running = runtime_entry();
    assert_eq!(
        derive_service_status(&running_scheduler, Some(&running), SubmissionBackend::Slurm),
        ServiceStatus::Running
    );

    let mut exited = runtime_entry();
    exited.launcher_pid = None;
    exited.last_exit_code = Some(0);
    assert_eq!(
        derive_service_status(&running_scheduler, Some(&exited), SubmissionBackend::Local),
        ServiceStatus::Exited
    );

    let mut failed = exited.clone();
    failed.last_exit_code = Some(1);
    assert_eq!(
        derive_service_status(&running_scheduler, Some(&failed), SubmissionBackend::Local),
        ServiceStatus::Failed
    );

    let terminal_failed = build_scheduler_status("FAILED".into(), SchedulerSource::LocalOnly);
    assert_eq!(
        derive_service_status(&terminal_failed, None, SubmissionBackend::Slurm),
        ServiceStatus::Failed
    );
    assert_eq!(
        derive_service_status(&running_scheduler, None, SubmissionBackend::Local),
        ServiceStatus::Starting
    );
    assert_eq!(
        derive_service_status(&running_scheduler, None, SubmissionBackend::Slurm),
        ServiceStatus::Unknown
    );

    // Stale Slurm launcher_pid on a terminal TIMEOUT/OOM allocation must
    // never stay "running"/"ready".
    let terminal_timeout = build_scheduler_status("TIMEOUT".into(), SchedulerSource::Sacct);
    assert_eq!(
        derive_service_status(&terminal_timeout, Some(&ready), SubmissionBackend::Slurm),
        ServiceStatus::Failed
    );
    assert_eq!(
        derive_service_status(&terminal_timeout, Some(&running), SubmissionBackend::Slurm),
        ServiceStatus::Failed
    );

    // Backoff between crash and relaunch reports "restarting".
    let mut restarting = runtime_entry();
    restarting.launcher_pid = None;
    restarting.backoff_until_unix = Some(9_999_999_999);
    assert_eq!(
        derive_service_status(
            &running_scheduler,
            Some(&restarting),
            SubmissionBackend::Slurm
        ),
        ServiceStatus::Restarting
    );
}

#[test]
fn normalize_scheduler_metadata_filters_sentinels() {
    assert_eq!(normalize_scheduler_metadata(""), None);
    assert_eq!(normalize_scheduler_metadata("   "), None);
    for sentinel in [
        "n/a", "N/A", "na", "NA", "none", "None", "NONE", "null", "NULL", "unknown", "Unknown",
        "invalid", "INVALID", "not_set", "NOT_SET", "not set", "Not Set",
    ] {
        assert_eq!(
            normalize_scheduler_metadata(sentinel),
            None,
            "expected sentinel {sentinel:?} to normalize to None",
        );
    }
    assert_eq!(
        normalize_scheduler_metadata("Resources"),
        Some("Resources".to_string())
    );
    assert_eq!(
        normalize_scheduler_metadata("  Priority  "),
        Some("Priority".to_string())
    );
    assert_eq!(
        normalize_scheduler_metadata("none-of-the-above"),
        Some("none-of-the-above".to_string())
    );
}

#[test]
fn derive_service_duration_seconds_covers_all_branches() {
    assert_eq!(
        derive_service_duration_seconds(None, Some(50), 100, true),
        None
    );
    assert_eq!(
        derive_service_duration_seconds(Some(10), Some(50), 999, false),
        Some(40)
    );
    assert_eq!(
        derive_service_duration_seconds(Some(50), Some(10), 999, true),
        Some(0)
    );
    assert_eq!(
        derive_service_duration_seconds(Some(10), None, 100, true),
        Some(90)
    );
    assert_eq!(
        derive_service_duration_seconds(Some(200), None, 100, true),
        Some(0)
    );
    assert_eq!(
        derive_service_duration_seconds(Some(10), None, 100, false),
        None
    );
}

#[test]
fn job_state_round_trips_every_variant() {
    let variants = [
        JobState::BootFail,
        JobState::Cancelled,
        JobState::Completed,
        JobState::Deadline,
        JobState::Failed,
        JobState::LaunchFailed,
        JobState::NodeFail,
        JobState::OutOfMemory,
        JobState::Preempted,
        JobState::ReconfigFail,
        JobState::Revoked,
        JobState::Timeout,
        JobState::Pending,
        JobState::Running,
        JobState::Configuring,
        JobState::Completing,
        JobState::Suspended,
        JobState::Requeued,
        JobState::RequeueHold,
        JobState::RequeueFed,
        JobState::ResvDelHold,
        JobState::Resizing,
        JobState::Signaling,
        JobState::SpecialExit,
        JobState::StageOut,
        JobState::Stopped,
        JobState::WaitingForScheduler,
        JobState::WaitingForAccounting,
        JobState::WaitingForLocalRuntime,
        JobState::Unknown,
        // Other must carry the uppercased form parse would produce.
        JobState::Other("CUSTOM_SITE_STATE".to_string()),
    ];
    for variant in variants {
        assert_eq!(
            JobState::parse(variant.as_str()),
            variant.clone(),
            "round-trip failed for {variant:?} (as_str {:?})",
            variant.as_str()
        );
    }
    // The `unknown` sentinel keeps its historic lowercase wire spelling.
    assert_eq!(JobState::Unknown.as_str(), "unknown");
}

#[test]
fn job_state_parse_absorbs_normalize_and_preserves_unknown_states() {
    // Absorbs normalize_scheduler_state: first token, trailing '+', uppercase.
    assert_eq!(JobState::parse("running"), JobState::Running);
    assert_eq!(JobState::parse("RUNNING+"), JobState::Running);
    assert_eq!(JobState::parse("CANCELLED by 43"), JobState::Cancelled);
    assert_eq!(JobState::parse("suspended"), JobState::Suspended);
    assert_eq!(JobState::parse("OOM"), JobState::OutOfMemory);
    // Unmodeled states round-trip verbatim (uppercased), exactly as the old
    // normalize_scheduler_state produced them.
    assert_eq!(
        JobState::parse("custom_site_state"),
        JobState::Other("CUSTOM_SITE_STATE".to_string())
    );
    assert_eq!(
        JobState::parse("custom_site_state").as_str(),
        normalize_scheduler_state("custom_site_state")
    );
}

#[test]
fn slurm_state_classifiers_agree_on_every_documented_state() {
    use crate::term::{SchedulerTone, classify_scheduler_state};
    use crate::terminal_state::diagnose_run;

    let documented_states = [
        "BOOT_FAIL",
        "CANCELLED",
        "CANCELLED by 1234",
        "CANCELLED+",
        "COMPLETED",
        "COMPLETING",
        "CONFIGURING",
        "DEADLINE",
        "FAILED",
        "LAUNCH_FAILED",
        "NODE_FAIL",
        "OOM",
        "OUT_OF_MEMORY",
        "PENDING",
        "PREEMPTED",
        "RECONFIG_FAIL",
        "REQUEUED",
        "REQUEUE_FED",
        "REQUEUE_HOLD",
        "RESIZING",
        "RESV_DEL_HOLD",
        "REVOKED",
        "RUNNING",
        "SIGNALING",
        "SPECIAL_EXIT",
        "STAGE_OUT",
        "STOPPED",
        "SUSPENDED",
        "TIMEOUT",
        // Internal sentinels and unknown states.
        "WAITING_FOR_SCHEDULER",
        "WAITING_FOR_ACCOUNTING",
        "WAITING_FOR_LOCAL_RUNTIME",
        "unknown",
        "STAGING",
    ];

    for state in documented_states {
        let parsed = JobState::parse(state);
        let tone = classify_scheduler_state(state);
        let expected_tone = match parsed {
            JobState::Running => SchedulerTone::Running,
            JobState::Completed => SchedulerTone::Completed,
            ref s if s.is_waiting() => SchedulerTone::Waiting,
            JobState::Cancelled | JobState::Preempted => SchedulerTone::Interrupted,
            ref s if s.is_terminal() => SchedulerTone::Failed,
            _ => SchedulerTone::Other,
        };
        assert_eq!(
            expected_tone, tone,
            "JobState predicates and term::classify_scheduler_state disagreed for {state:?}"
        );
        assert_eq!(is_terminal_state(state), parsed.is_terminal());

        if tone == SchedulerTone::Failed {
            assert!(
                parsed.is_terminal() && !parsed.is_success(),
                "Failed tone must imply is_terminal() && !is_success() for {state:?}"
            );
        }
        if tone == SchedulerTone::Interrupted {
            assert!(
                parsed.is_terminal() && !parsed.is_success(),
                "Interrupted tone must imply is_terminal() && !is_success() for {state:?}"
            );
        }
        if tone == SchedulerTone::Waiting {
            assert!(
                !parsed.is_terminal() && parsed.is_waiting(),
                "Waiting tone must imply !is_terminal() && is_waiting() for {state:?}"
            );
        }
        if tone == SchedulerTone::Running {
            assert!(
                !parsed.is_terminal() && parsed.is_live(),
                "Running tone must imply !is_terminal() && is_live() for {state:?}"
            );
        }
        if parsed.is_terminal() {
            assert!(
                parsed.is_success() || diagnose_run(state, None, None).is_some(),
                "every terminal state must either be COMPLETED or have a diagnosis: {state:?}"
            );
        }
    }
}

#[test]
fn job_state_terminal_and_live_agree_with_legacy_oracle() {
    // Oracle: the exact literal list of terminal Slurm states (plus OOM alias).
    fn legacy_is_terminal(state: &str) -> bool {
        matches!(
            state,
            "BOOT_FAIL"
                | "CANCELLED"
                | "COMPLETED"
                | "DEADLINE"
                | "FAILED"
                | "LAUNCH_FAILED"
                | "NODE_FAIL"
                | "OOM"
                | "OUT_OF_MEMORY"
                | "PREEMPTED"
                | "RECONFIG_FAIL"
                | "REVOKED"
                | "TIMEOUT"
        )
    }
    let all_states = [
        "BOOT_FAIL",
        "CANCELLED",
        "COMPLETED",
        "DEADLINE",
        "FAILED",
        "LAUNCH_FAILED",
        "NODE_FAIL",
        "OOM",
        "OUT_OF_MEMORY",
        "PREEMPTED",
        "RECONFIG_FAIL",
        "REVOKED",
        "TIMEOUT",
        "PENDING",
        "RUNNING",
        "CONFIGURING",
        "COMPLETING",
        "SUSPENDED",
        "REQUEUED",
        "REQUEUE_HOLD",
        "REQUEUE_FED",
        "RESV_DEL_HOLD",
        "RESIZING",
        "SIGNALING",
        "SPECIAL_EXIT",
        "STAGE_OUT",
        "STOPPED",
        "WAITING_FOR_SCHEDULER",
        "WAITING_FOR_ACCOUNTING",
        "WAITING_FOR_LOCAL_RUNTIME",
        "unknown",
    ];
    for state in all_states {
        let parsed = JobState::parse(state);
        assert_eq!(
            parsed.is_terminal(),
            legacy_is_terminal(state),
            "is_terminal disagreed with legacy oracle for {state}"
        );
        // The is_terminal_state wrapper must agree with the enum too.
        assert_eq!(is_terminal_state(state), parsed.is_terminal());
    }
    for state in [
        "PENDING",
        "RUNNING",
        "CONFIGURING",
        "COMPLETING",
        "SUSPENDED",
        "REQUEUED",
        "REQUEUE_HOLD",
        "REQUEUE_FED",
        "RESV_DEL_HOLD",
        "RESIZING",
        "SIGNALING",
        "SPECIAL_EXIT",
        "STAGE_OUT",
        "STOPPED",
    ] {
        assert!(JobState::parse(state).is_live(), "{state} should be live");
    }
    for state in ["COMPLETED", "FAILED", "WAITING_FOR_SCHEDULER", "unknown"] {
        assert!(
            !JobState::parse(state).is_live(),
            "{state} should not be live"
        );
    }
    assert!(JobState::parse("COMPLETED").is_success());
    assert!(!JobState::parse("FAILED").is_success());
}

#[test]
fn accounting_gap_grace_measured_from_first_miss_survives_long_poll_interval() {
    let unknown = SchedulerStatus {
        state: JobState::Unknown.as_str().to_string(),
        source: SchedulerSource::LocalOnly,
        terminal: false,
        failed: false,
        detail: Some("not found".to_string()),
    };
    let poll_grace = accounting_gap_grace_for_poll_interval(30);
    assert_eq!(poll_grace, 60);

    // First miss at t=1030 after 30s poll interval keeps WaitingForAccounting.
    let on_first_miss = reconcile_scheduler_status_with_accounting_grace(
        unknown.clone(),
        100,
        Some(1030),
        poll_grace,
        1030,
    );
    assert_eq!(on_first_miss.state, JobState::WaitingForAccounting.as_str());

    // Still within 2 * 30s grace at t=1085.
    let within_grace = reconcile_scheduler_status_with_accounting_grace(
        unknown.clone(),
        100,
        Some(1030),
        poll_grace,
        1085,
    );
    assert_eq!(within_grace.state, JobState::WaitingForAccounting.as_str());

    // Past grace at t=1091 -> falls back to unknown.
    let expired = reconcile_scheduler_status_with_accounting_grace(
        unknown,
        100,
        Some(1030),
        poll_grace,
        1091,
    );
    assert_eq!(expired.state, JobState::Unknown.as_str());
}

#[test]
fn ps_service_row_parsers_and_command_failure_detail_cover_all_branches() {
    let row: PsServiceRow = serde_json::from_value(serde_json::json!({
        "service_name": "app",
        "path": "app.log",
        "present": false,
        "updated_at": null,
        "updated_age_seconds": null,
        "status": "failed",
        "last_exit_code": 137,
        "stop_reason": "oom_killed",
        "failure_policy_mode": "restart",
        "finished_at": 1_700_000_050_u64
    }))
    .expect("row");
    assert_eq!(row.parsed_status(), Some(ServiceStatus::Failed));
    assert!(row.parsed_stop_reason().is_some());
    assert!(row.parsed_failure_policy_mode().is_some());

    assert_eq!(command_failure_detail(b"out", b" err \n"), "err");
    assert_eq!(
        command_failure_detail(b" stdout msg \n", b"   "),
        "stdout msg"
    );
    assert_eq!(
        command_failure_detail(b" ", b""),
        "command exited with non-zero status"
    );
    assert!(!pid_is_running(0));
    assert!(!pid_is_running(u32::MAX));
}
