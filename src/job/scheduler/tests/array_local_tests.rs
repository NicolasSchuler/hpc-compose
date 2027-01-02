use std::fs;

use crate::job::model::SchedulerSource;
use crate::job::record::tracked_record;
use crate::job::runtime_state::ServiceRuntimeStateFile;

use super::super::array::{
    failed_array_indices, probe_sacct_array_tasks, probe_squeue_array_tasks,
};
use super::super::probes::{
    QueueDiagnosticsProbe, QueueProbeResult, array_probe_state_rank,
    build_status_queue_diagnostics, merge_array_probes, probe_sacct_batch,
    probe_sacct_queue_diagnostics_result, probe_squeue_batch,
    probe_squeue_queue_diagnostics_result,
};
use super::super::*;
use super::*;

#[test]
fn failed_array_tasks_compress_into_a_rerun_range() {
    // Only the tasks that did not complete need to run again.
    let task = |id: u32, state: &str| ArrayTaskStatus {
        task_id: Some(id),
        job_id_raw: format!("100_{id}"),
        state: state.into(),
        exit_code: None,
        elapsed_seconds: None,
        elapsed: None,
        reason: None,
        source: SchedulerSource::Sacct,
    };
    let tasks = [
        task(0, "COMPLETED"),
        task(1, "FAILED"),
        task(2, "TIMEOUT"),
        task(3, "OUT_OF_MEMORY"),
        task(4, "RUNNING"),
        task(5, "COMPLETED"),
        task(7, "CANCELLED by 42"),
    ];
    assert_eq!(failed_array_indices(&tasks).as_deref(), Some("1-3,7"));
    assert_eq!(failed_array_indices(&tasks[..1]), None);
}

#[test]
fn scancel_failure_classifies_only_absent_jobs_as_gone() {
    for detail in [
        "scancel: error: Kill job error on job id 42: Invalid job id specified",
        "scancel: error: Kill job error on job id 42: Job/step already completing or completed",
        "scancel: error: Job has already finished",
    ] {
        let failure = ScancelFailure {
            job_id: "42".into(),
            detail: detail.into(),
        };
        assert!(failure.job_already_gone(), "{detail}");
    }
    for detail in [
        "scancel: error: Kill job error on job id 42: Access/permission denied",
        "scancel: error: Unable to contact slurm controller (connect failure)",
        "Authentication failure",
        "",
    ] {
        let failure = ScancelFailure {
            job_id: "42".into(),
            detail: detail.into(),
        };
        assert!(!failure.job_already_gone(), "{detail:?}");
    }
    assert_eq!(
        ScancelFailure {
            job_id: "42".into(),
            detail: String::new(),
        }
        .to_string(),
        "scancel failed for job 42"
    );
}

#[test]
fn local_scheduler_status_covers_waiting_running_exit_and_pid_helpers() {
    let current_pid = std::process::id();
    assert!(pid_is_running(current_pid));
    assert!(!pid_is_running(u32::MAX));

    let waiting = build_local_scheduler_status(None);
    assert_eq!(waiting.state, "WAITING_FOR_LOCAL_RUNTIME");
    assert!(!waiting.terminal);

    let running_state = ServiceRuntimeStateFile {
        backend: Some(SubmissionBackend::Local),
        job_status: Some("running".into()),
        supervisor_pid: Some(current_pid),
        ..ServiceRuntimeStateFile::default()
    };
    let running = build_local_scheduler_status(Some(&running_state));
    assert_eq!(running.state, "RUNNING");
    assert!(!running.terminal);

    let cancelled_state = ServiceRuntimeStateFile {
        backend: Some(SubmissionBackend::Local),
        job_status: Some("cancelled".into()),
        ..ServiceRuntimeStateFile::default()
    };
    let cancelled = build_local_scheduler_status(Some(&cancelled_state));
    assert_eq!(cancelled.state, "CANCELLED");
    assert!(cancelled.terminal);

    let terminal_with_live_pid = ServiceRuntimeStateFile {
        backend: Some(SubmissionBackend::Local),
        job_status: Some("completed".into()),
        job_exit_code: Some(0),
        supervisor_pid: Some(current_pid),
        ..ServiceRuntimeStateFile::default()
    };
    let completed = build_local_scheduler_status(Some(&terminal_with_live_pid));
    assert_eq!(completed.state, "COMPLETED");
    assert!(completed.terminal);
    assert!(!completed.failed);

    let failed_by_exit = ServiceRuntimeStateFile {
        backend: Some(SubmissionBackend::Local),
        job_exit_code: Some(7),
        ..ServiceRuntimeStateFile::default()
    };
    let failed = build_local_scheduler_status(Some(&failed_by_exit));
    assert_eq!(failed.state, "FAILED");
    assert!(failed.failed);

    let pending_local = ServiceRuntimeStateFile {
        backend: Some(SubmissionBackend::Local),
        ..ServiceRuntimeStateFile::default()
    };
    let waiting_existing = build_local_scheduler_status(Some(&pending_local));
    assert_eq!(waiting_existing.state, "WAITING_FOR_LOCAL_RUNTIME");
    assert!(
        waiting_existing
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("local runtime state exists")
    );
}

#[cfg(unix)]
#[test]
fn array_sacct_probe_requests_job_id_format_and_populates_rerun_indices() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let sacct_argv = tmpdir.path().join("sacct.argv");
    let sacct = write_fake_script(
        tmpdir.path(),
        "sacct",
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
if [[ "$*" != *"--format=JobID,State,ExitCode,ElapsedRaw"* ]]; then
  echo "expected JobID format, got: $*" >&2
  exit 1
fi
printf '500_0|COMPLETED|0:0|60\n500_1|FAILED|1:0|45\n500_2|TIMEOUT|0:15|120\n'
"#,
            sacct_argv.display()
        ),
    );
    let squeue = write_fake_script(
        tmpdir.path(),
        "squeue",
        "#!/bin/bash\nprintf '500_3|RUNNING|00:00:30|node01\\n'\n",
    );
    let options = SchedulerOptions {
        squeue_bin: squeue.display().to_string(),
        sacct_bin: sacct.display().to_string(),
    };
    let mut record = sample_record_for_scheduler_tests(tmpdir.path(), "500");
    record.slurm_array = Some("0-3".to_string());

    let snapshot = build_array_status_snapshot(&record, None, &options).expect("array snap");
    assert!(snapshot.available);
    assert_eq!(snapshot.tasks.len(), 4);
    assert_eq!(
        snapshot.tasks.iter().map(|t| t.task_id).collect::<Vec<_>>(),
        vec![Some(0), Some(1), Some(2), Some(3)]
    );
    assert_eq!(snapshot.rerun_array.as_deref(), Some("1-2"));

    let filtered = build_array_status_snapshot(&record, Some("500_1"), &options).expect("filtered");
    assert_eq!(filtered.filtered_task_id, Some(1));
    assert_eq!(filtered.tasks.len(), 1);
    assert_eq!(filtered.tasks[0].state, "FAILED");
}

#[cfg(unix)]
#[test]
fn cancel_job_times_out_bounded_on_wedged_scancel() {
    let _guard = crate::test_support::env_lock().lock().expect("env lock");
    let prev = std::env::var_os("HPC_COMPOSE_SCHEDULER_COMMAND_TIMEOUT_MS");
    unsafe {
        std::env::set_var("HPC_COMPOSE_SCHEDULER_COMMAND_TIMEOUT_MS", "150");
    }
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let hung_scancel = write_fake_script(tmpdir.path(), "scancel", "#!/bin/sh\nsleep 10\n");
    let err = cancel_job("42", hung_scancel.to_str().expect("path"))
        .expect_err("hung scancel must time out");
    unsafe {
        match prev {
            Some(v) => std::env::set_var("HPC_COMPOSE_SCHEDULER_COMMAND_TIMEOUT_MS", v),
            None => std::env::remove_var("HPC_COMPOSE_SCHEDULER_COMMAND_TIMEOUT_MS"),
        }
    }
    assert!(
        format!("{err:#}").contains("timed out"),
        "expected timeout detail in error chain: {err:#}"
    );
}

#[cfg(unix)]
#[test]
fn withdraw_queued_job_classifies_outcomes_and_propagates_scancel_errors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let ok_scancel = write_fake_script(tmpdir.path(), "scancel-ok", "#!/bin/sh\nexit 0\n");
    let denied_scancel = write_fake_script(
        tmpdir.path(),
        "scancel-denied",
        "#!/bin/sh\necho 'scancel: error: Access/permission denied' >&2\nexit 1\n",
    );
    let gone_scancel = write_fake_script(
        tmpdir.path(),
        "scancel-gone",
        "#!/bin/sh\necho 'scancel: error: Job/step already completing or completed' >&2\nexit 1\n",
    );
    let probe_opts = |name: &str, squeue_out: &str, sacct_out: &str| {
        let squeue = write_fake_script(
            tmpdir.path(),
            &format!("squeue-{name}"),
            &format!("#!/bin/sh\nprintf '%s\\n' '{squeue_out}'\n"),
        );
        let sacct = write_fake_script(
            tmpdir.path(),
            &format!("sacct-{name}"),
            &format!("#!/bin/sh\nprintf '%s\\n' '{sacct_out}'\n"),
        );
        SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        }
    };

    // Real permission failure must propagate even if the job is already RUNNING or CANCELLED.
    let running = probe_opts("running", "RUNNING|None|N/A", "");
    let err = withdraw_queued_job("42", denied_scancel.to_str().unwrap(), &running)
        .expect_err("permission error must not be swallowed");
    assert!(format!("{err:#}").contains("permission denied"), "{err:#}");

    let cancelled = probe_opts(
        "cancelled",
        "",
        "CANCELLED|2026-01-01T00:00:00|2026-01-01T00:01:00|None",
    );
    let err = withdraw_queued_job("42", denied_scancel.to_str().unwrap(), &cancelled)
        .expect_err("permission error must not be swallowed on CANCELLED");
    assert!(format!("{err:#}").contains("permission denied"), "{err:#}");

    // Slurm's "job already completing or completed" falls through to the probe.
    assert_eq!(
        withdraw_queued_job("42", gone_scancel.to_str().unwrap(), &running)
            .expect("job_already_gone falls through"),
        WithdrawOutcome::AlreadyStarted {
            state: "RUNNING".into()
        }
    );

    // Active non-queued states (`SUSPENDED`, `STAGE_OUT`) report AlreadyStarted, not Unconfirmed.
    for active in ["RUNNING", "SUSPENDED", "STAGE_OUT"] {
        let opts = probe_opts(active, &format!("{active}|None|N/A"), "");
        assert_eq!(
            withdraw_queued_job("42", ok_scancel.to_str().unwrap(), &opts).expect(active),
            WithdrawOutcome::AlreadyStarted {
                state: active.into()
            }
        );
    }

    // Pre-start terminal failures (`DEADLINE`, `BOOT_FAIL`) report AlreadyEnded, not AlreadyStarted.
    let deadline = probe_opts(
        "deadline",
        "",
        "DEADLINE|2026-01-01T00:00:00|2026-01-01T00:01:00|None",
    );
    assert_eq!(
        withdraw_queued_job("42", ok_scancel.to_str().unwrap(), &deadline).expect("deadline"),
        WithdrawOutcome::AlreadyEnded {
            state: "DEADLINE".into()
        }
    );

    // Still PENDING after scancel accepted -> Unconfirmed.
    let pending = probe_opts("pending", "PENDING|Priority|N/A", "");
    assert_eq!(
        withdraw_queued_job("42", ok_scancel.to_str().unwrap(), &pending).expect("pending"),
        WithdrawOutcome::Unconfirmed
    );

    // CANCELLED -> Withdrawn.
    assert_eq!(
        withdraw_queued_job("42", ok_scancel.to_str().unwrap(), &cancelled).expect("cancelled"),
        WithdrawOutcome::Withdrawn
    );
}

#[test]
fn build_array_status_snapshot_and_array_probes_cover_reasons_filters_and_errors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "").expect("compose");
    let mut record = tracked_record(&compose, "500", 1_700_000_000, "main");
    record.slurm_array = None;

    // 1. Both binaries missing -> available=false with unavailable reason.
    let missing_opts = SchedulerOptions {
        squeue_bin: tmpdir.path().join("no-squeue").display().to_string(),
        sacct_bin: tmpdir.path().join("no-sacct").display().to_string(),
    };
    let unavail = build_array_status_snapshot(&record, None, &missing_opts).expect("unavail");
    assert!(!unavail.available);
    assert!(
        unavail
            .reason
            .as_deref()
            .is_some_and(|r| r.contains("array task status is not available"))
    );

    // 2. Empty stdout from both -> reason reflects missing slurm.array vs present slurm.array.
    let empty_bin = write_fake_script(tmpdir.path(), "empty-bin", "#!/bin/sh\nexit 0\n");
    let empty_opts = SchedulerOptions {
        squeue_bin: empty_bin.display().to_string(),
        sacct_bin: empty_bin.display().to_string(),
    };
    let empty_no_meta = build_array_status_snapshot(&record, None, &empty_opts).expect("empty");
    assert!(!empty_no_meta.available);
    assert!(
        empty_no_meta
            .reason
            .as_deref()
            .is_some_and(|r| r.contains("does not include original slurm.array"))
    );
    record.slurm_array = Some("0-3".into());
    let empty_with_meta =
        build_array_status_snapshot(&record, None, &empty_opts).expect("empty meta");
    assert!(
        empty_with_meta
            .reason
            .as_deref()
            .is_some_and(|r| r.contains("slurm.array=0-3"))
    );

    // 3. Rows observed when slurm_array is None + raw non-numeric task key + filtered_task_id.
    record.slurm_array = None;
    let sq_rows = write_fake_script(
        tmpdir.path(),
        "sq-rows",
        "#!/bin/sh\nprintf '500_0|RUNNING|00:10|None\\n500_1|PENDING|00:00|Priority\\n500_[2-3]|PENDING|00:00|Priority\\n'\n",
    );
    let sa_rows = write_fake_script(
        tmpdir.path(),
        "sa-rows",
        "#!/bin/sh\nprintf '500_0|FAILED|1:0|12\\n500_1|COMPLETED|0:0|8\\n'\n",
    );
    let rows_opts = SchedulerOptions {
        squeue_bin: sq_rows.display().to_string(),
        sacct_bin: sa_rows.display().to_string(),
    };
    let snap_all = build_array_status_snapshot(&record, None, &rows_opts).expect("snap all");
    assert!(snap_all.available);
    assert!(
        snap_all
            .reason
            .as_deref()
            .is_some_and(|r| r.contains("rows are scheduler-observed"))
    );
    let snap_filtered =
        build_array_status_snapshot(&record, Some("500_1"), &rows_opts).expect("filtered");
    assert_eq!(snap_filtered.tasks.len(), 1);
    assert_eq!(snap_filtered.tasks[0].task_id, Some(1));

    // 4. Non-zero exit and malformed row errors for both squeue and sacct array probes.
    let fail_bin = write_fake_script(
        tmpdir.path(),
        "fail-bin",
        "#!/bin/sh\necho boom >&2\nexit 1\n",
    );
    let bad_row_bin = write_fake_script(
        tmpdir.path(),
        "bad-row",
        "#!/bin/sh\nprintf 'only|two\\n'\n",
    );
    assert!(
        probe_squeue_array_tasks("500", None, fail_bin.to_str().unwrap())
            .err()
            .expect("squeue fail")
            .to_string()
            .contains("squeue --array failed")
    );
    assert!(
        probe_squeue_array_tasks("500", None, bad_row_bin.to_str().unwrap())
            .err()
            .expect("squeue bad row")
            .to_string()
            .contains("failed to parse squeue --array row")
    );
    assert!(
        probe_sacct_array_tasks("500", None, fail_bin.to_str().unwrap(), None)
            .err()
            .expect("sacct fail")
            .to_string()
            .contains("sacct --array failed")
    );
    assert!(
        probe_sacct_array_tasks("500", None, bad_row_bin.to_str().unwrap(), None)
            .err()
            .expect("sacct bad row")
            .to_string()
            .contains("failed to parse sacct --array row")
    );
}

#[test]
fn array_probe_merging_batch_errors_and_local_archive_scheduler_status_cover_edge_cases() {
    // array_probe_state_rank & merge_array_probes across all ranks and fallback directions.
    let mk_probe = |state: Option<&str>,
                    elig: Option<&str>,
                    start: Option<&str>,
                    reason: Option<&str>,
                    attr: Option<&str>| {
        QueueDiagnosticsProbe {
            state: state.map(str::to_string),
            attributed_state: attr.map(str::to_string),
            pending_reason: reason.map(str::to_string),
            eligible_time: elig.map(str::to_string),
            start_time: start.map(str::to_string),
        }
    };
    assert_eq!(
        array_probe_state_rank(&mk_probe(None, None, None, None, None)),
        0
    );
    assert_eq!(
        array_probe_state_rank(&mk_probe(Some("UNKNOWN"), None, None, None, None)),
        0
    );
    assert_eq!(
        array_probe_state_rank(&mk_probe(Some("COMPLETED"), None, None, None, None)),
        1
    );
    assert_eq!(
        array_probe_state_rank(&mk_probe(Some("FAILED"), None, None, None, None)),
        2
    );
    assert_eq!(
        array_probe_state_rank(&mk_probe(Some("PENDING"), None, None, None, None)),
        3
    );
    assert_eq!(
        array_probe_state_rank(&mk_probe(Some("COMPLETING"), None, None, None, None)),
        4
    );
    assert_eq!(
        array_probe_state_rank(&mk_probe(Some("RUNNING"), None, None, None, None)),
        5
    );

    // Higher-rank candidate inherits fallback eligible/start/reason from lower-rank current.
    let upgraded = merge_array_probes(
        mk_probe(
            Some("PENDING"),
            Some("E1"),
            Some("S1"),
            Some("Priority"),
            None,
        ),
        &mk_probe(Some("RUNNING"), None, None, None, None),
    );
    assert_eq!(upgraded.state.as_deref(), Some("RUNNING"));
    assert_eq!(upgraded.eligible_time.as_deref(), Some("E1"));
    assert_eq!(upgraded.start_time.as_deref(), Some("S1"));
    assert_eq!(upgraded.pending_reason.as_deref(), Some("Priority"));

    // Equal/lower-rank candidate fills missing fields + attributed_state when state matches.
    let filled = merge_array_probes(
        mk_probe(Some("CANCELLED"), None, None, None, None),
        &mk_probe(
            Some("CANCELLED"),
            Some("E2"),
            Some("S2"),
            Some("Admin"),
            Some("CANCELLED by 0"),
        ),
    );
    assert_eq!(filled.eligible_time.as_deref(), Some("E2"));
    assert_eq!(filled.start_time.as_deref(), Some("S2"));
    assert_eq!(filled.pending_reason.as_deref(), Some("Admin"));
    assert_eq!(filled.attributed_state.as_deref(), Some("CANCELLED by 0"));

    // build_status_queue_diagnostics falls back to sacct pending_reason only when sacct state is Pending.
    let pending_status = build_scheduler_status("PENDING".into(), SchedulerSource::Sacct);
    let sacct_pending = mk_probe(Some("PENDING"), None, None, Some("Resources"), None);
    let diag_p = build_status_queue_diagnostics(&pending_status, None, Some(&sacct_pending))
        .expect("pending diag");
    assert_eq!(diag_p.pending_reason.as_deref(), Some("Resources"));
    let sacct_running = mk_probe(Some("RUNNING"), None, None, Some("Ignored"), None);
    assert!(build_status_queue_diagnostics(&pending_status, None, Some(&sacct_running)).is_none());

    // Batch probes: failing exit codes and blank job_id lines.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fail_bin = write_fake_script(tmpdir.path(), "batch-fail", "#!/bin/sh\nexit 1\n");
    let blank_id_bin = write_fake_script(
        tmpdir.path(),
        "batch-blank-id",
        "#!/bin/sh\nprintf '|RUNNING|None|N/A\\n'\n",
    );
    let (m1, u1) = probe_squeue_batch(&["1"], fail_bin.to_str().unwrap());
    assert!(m1.is_empty() && u1.is_none());
    let (m2, u2) = probe_squeue_batch(&["1"], blank_id_bin.to_str().unwrap());
    assert!(m2.is_empty() && u2.is_none());
    let (m3, u3) = probe_sacct_batch(&["1"], fail_bin.to_str().unwrap());
    assert!(m3.is_empty() && u3.is_none());
    let (m4, u4) = probe_sacct_batch(&["1"], blank_id_bin.to_str().unwrap());
    assert!(m4.is_empty() && u4.is_none());

    // Non-zero exit for single-job queue diagnostic probes.
    assert!(matches!(
        probe_squeue_queue_diagnostics_result("1", fail_bin.to_str().unwrap()),
        QueueProbeResult::Probe(None)
    ));
    assert!(matches!(
        probe_sacct_queue_diagnostics_result("1", fail_bin.to_str().unwrap()),
        QueueProbeResult::Probe(None)
    ));

    // build_local_scheduler_status & build_archive_scheduler_status exit_code & waiting branches.
    let mut rt = ServiceRuntimeStateFile {
        job_exit_code: Some(0),
        ..Default::default()
    };
    assert_eq!(build_local_scheduler_status(Some(&rt)).state, "COMPLETED");
    assert_eq!(build_archive_scheduler_status(Some(&rt)).state, "COMPLETED");
    rt.job_exit_code = Some(2);
    assert_eq!(build_local_scheduler_status(Some(&rt)).state, "FAILED");
    assert_eq!(build_archive_scheduler_status(Some(&rt)).state, "FAILED");
    rt.job_exit_code = None;
    rt.job_status = Some("running".into());
    let local_wait = build_local_scheduler_status(Some(&rt));
    assert_eq!(local_wait.state, JobState::WaitingForLocalRuntime.as_str());
    let arch_non_term = build_archive_scheduler_status(Some(&rt));
    assert_eq!(arch_non_term.state, "RUNNING");
    assert!(!arch_non_term.terminal);
    let arch_none = build_archive_scheduler_status(None);
    assert_eq!(arch_none.state, "unknown");
}
