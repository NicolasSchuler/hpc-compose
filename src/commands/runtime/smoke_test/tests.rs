use super::*;
use std::fs;
use std::path::Path;

use super::dev_cluster::{
    canonical_or_parent_joined, dev_cluster_child_status_result, dev_cluster_container_path,
    dev_cluster_project_relative_path, find_dev_cluster_checkout, find_dev_cluster_checkout_from,
};
use super::preemption::preemption_ready_failures;
use super::wait::{command_failure_detail, ensure_smoke_not_interrupted};
use crate::spec::SignalShellTarget;

fn sample_record(job_id: &str) -> (tempfile::TempDir, SubmissionRecord) {
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmpdir = tempfile::Builder::new()
        .prefix("smoke-tracked-")
        .tempdir_in(&test_root)
        .expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        format!(
            concat!(
                "name: smoke-tracked\n",
                "slurm:\n",
                "  cache_dir: {}\n",
                "services:\n",
                "  app:\n",
                "    image: alpine:3.20\n",
                "    command: [echo, ok]\n",
            ),
            tmpdir.path().join("cache").display()
        ),
    )
    .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let record = crate::job::repository::build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("hpc-compose.sbatch"),
        &plan,
        job_id,
    )
    .expect("record");
    (tmpdir, record)
}

#[test]
fn require_tracked_smoke_submission_distinguishes_missing_id_from_unpersisted_job() {
    let missing_err = require_tracked_smoke_submission(None)
        .expect_err("missing job id must error")
        .to_string();
    assert_eq!(
        missing_err,
        "smoke test submission was not trackable; sbatch output did not include a job id. Check `squeue --me` before resubmitting"
    );

    let (_tmpdir, record) = sample_record("424242");
    let unpersisted = super::super::submission::AcceptedJob {
        record: record.clone(),
        persisted: false,
    };
    let unpersisted_err = require_tracked_smoke_submission(Some(&unpersisted))
        .expect_err("unpersisted accepted job must error")
        .to_string();
    assert!(unpersisted_err.contains("424242"), "{unpersisted_err}");
    assert!(
        unpersisted_err.contains("squeue -j 424242"),
        "{unpersisted_err}"
    );
    assert!(
        unpersisted_err.contains("scancel 424242"),
        "{unpersisted_err}"
    );

    let persisted = super::super::submission::AcceptedJob {
        record,
        persisted: true,
    };
    let ok = require_tracked_smoke_submission(Some(&persisted))
        .expect("persisted accepted job must succeed");
    assert_eq!(ok.job_id, "424242");
}

#[test]
fn dev_cluster_path_and_checkout_helpers_cover_in_tree_out_of_tree_and_symlinks() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let checkout = tmpdir.path().join("repo");
    let nested = checkout.join("examples/demo");
    fs::create_dir_all(&nested).expect("nested");
    fs::create_dir_all(checkout.join("scripts")).expect("scripts");
    fs::create_dir_all(checkout.join("dev-cluster")).expect("dev-cluster");

    // Missing files -> None.
    assert_eq!(find_dev_cluster_checkout_from(&nested), None);
    fs::write(checkout.join("scripts/devcluster.sh"), "#!/bin/sh\n").expect("script");
    assert_eq!(find_dev_cluster_checkout_from(&nested), None);
    fs::write(checkout.join("dev-cluster/compose.yaml"), "services: {}\n").expect("compose");
    assert_eq!(
        find_dev_cluster_checkout_from(&nested),
        Some(checkout.clone())
    );

    // Existing and not-yet-created in-tree paths map under /workspace.
    let compose = nested.join("compose.yaml");
    fs::write(&compose, "name: demo\n").expect("write compose");
    assert_eq!(
        dev_cluster_container_path(&checkout, &compose, "compose file").expect("in-tree"),
        "/workspace/examples/demo/compose.yaml"
    );
    let future_script = nested.join("out.sbatch");
    assert_eq!(
        dev_cluster_container_path(&checkout, &future_script, "--script-out")
            .expect("future in-tree"),
        "/workspace/examples/demo/out.sbatch"
    );

    // canonical_or_parent_joined resolves existing files, non-existent files in existing parent,
    // and errors when parent does not exist.
    assert!(canonical_or_parent_joined(&compose).is_ok());
    let joined = canonical_or_parent_joined(&future_script).expect("parent joined");
    assert!(joined.ends_with("examples/demo/out.sbatch"));
    assert!(canonical_or_parent_joined(&nested.join("no-such-dir/file.sbatch")).is_err());

    // Out-of-tree path errors with label and directory context.
    let outside = tmpdir.path().join("outside.yaml");
    fs::write(&outside, "name: outside\n").expect("write outside");
    assert!(dev_cluster_project_relative_path(&checkout, &outside).is_err());
    let err = dev_cluster_container_path(&checkout, &outside, "compose file")
        .expect_err("out-of-tree must fail");
    assert!(err.to_string().contains("compose file"), "{err:#}");
    assert!(
        err.to_string().contains("mounted project directory"),
        "{err:#}"
    );
}

#[cfg(unix)]
#[test]
fn dev_cluster_child_status_result_and_signal_target_and_command_detail() {
    use std::os::unix::process::ExitStatusExt;
    use std::process::{ExitStatus, Output};

    // Exit 0 -> Ok(())
    dev_cluster_child_status_result(ExitStatus::from_raw(0), "killed").expect("exit 0");

    // Non-zero exit code -> ExitCodeError(code)
    let err = dev_cluster_child_status_result(ExitStatus::from_raw(7 << 8), "killed")
        .expect_err("non-zero");
    assert_eq!(
        err.downcast_ref::<crate::exit::ExitCodeError>()
            .map(|e| e.0),
        Some(7)
    );

    // Signal termination -> error with signal_message
    let sig_err = dev_cluster_child_status_result(ExitStatus::from_raw(9), "terminated by SIGKILL")
        .expect_err("signal");
    assert!(sig_err.to_string().contains("terminated by SIGKILL"));

    // preemption_signal_target
    assert_eq!(preemption_signal_target(SignalShellTarget::Step), "step");
    assert_eq!(preemption_signal_target(SignalShellTarget::Batch), "batch");

    // command_failure_detail prefers trimmed stderr, then trimmed stdout, else empty.
    let with_stderr = Output {
        status: ExitStatus::from_raw(1 << 8),
        stdout: b"stdout fallback\n".to_vec(),
        stderr: b"  stderr error  \n".to_vec(),
    };
    assert_eq!(command_failure_detail(&with_stderr), "stderr error");

    let with_stdout = Output {
        status: ExitStatus::from_raw(1 << 8),
        stdout: b"  stdout detail \n".to_vec(),
        stderr: b"   \n".to_vec(),
    };
    assert_eq!(command_failure_detail(&with_stdout), "stdout detail");

    let empty = Output {
        status: ExitStatus::from_raw(1 << 8),
        stdout: Vec::new(),
        stderr: Vec::new(),
    };
    assert_eq!(command_failure_detail(&empty), "");
}

#[test]
fn smoke_and_preemption_evaluation_contract_and_fake_control_commands() {
    let (tmpdir, record) = sample_record("99100");
    let base_plan = crate::commands::load::load_runtime_plan_from_path(&record.compose_file)
        .expect("base plan");

    // validate_preemption_contract reports all four missing requirements.
    let contract_err = validate_preemption_contract(&base_plan)
        .expect_err("missing preemption contract")
        .to_string();
    for needle in [
        "slurm.resume",
        "slurm.requeue: true",
        "slurm.signal",
        "at least one services.<name>.assert",
    ] {
        assert!(
            contract_err.contains(needle),
            "missing '{needle}' in {contract_err}"
        );
    }

    // Valid preemption contract passes.
    let valid_compose = tmpdir.path().join("preempt.yaml");
    fs::write(
        &valid_compose,
        format!(
            concat!(
                "name: preempt-valid\n",
                "runtime:\n  backend: host\n",
                "slurm:\n",
                "  cache_dir: {}\n",
                "  requeue: true\n",
                "  signal: B:USR1@30\n",
                "  resume:\n    path: {}\n",
                "services:\n",
                "  app:\n",
                "    command: [echo, ok]\n",
                "    assert:\n",
                "      exit_code: 0\n",
            ),
            tmpdir.path().join("cache").display(),
            tmpdir.path().join("resume").display(),
        ),
    )
    .expect("write preempt yaml");
    let valid_plan =
        crate::commands::load::load_runtime_plan_from_path(&valid_compose).expect("valid plan");
    validate_preemption_contract(&valid_plan).expect("valid preemption contract");

    // Evaluate smoke + preemption snapshots across failure & success combinations.
    let make_row =
        |launched: bool, ready_cfg: bool, healthy: bool, done: bool, fail_assert: bool| {
            crate::job::PsServiceRow {
                service_name: "app".to_string(),
                path: tmpdir.path().join("app.log"),
                present: true,
                updated_at: None,
                updated_age_seconds: None,
                log_path: None,
                step_name: None,
                launch_index: Some(0),
                launcher_pid: launched.then_some(1234),
                healthy: Some(healthy),
                completed_successfully: Some(done),
                readiness_configured: Some(ready_cfg),
                status: Some("exited".to_string()),
                failure_policy_mode: None,
                restart_count: None,
                max_restarts: None,
                window_seconds: None,
                max_restarts_in_window: None,
                restart_failures_in_window: None,
                last_exit_code: launched.then_some(if done { 0 } else { 1 }),
                started_at: launched.then_some(1_700_000_000),
                ready_at: None,
                finished_at: None,
                stop_reason: None,
                duration_seconds: None,
                assertions: fail_assert.then(|| crate::job::ServiceAssertionStatus {
                    configured: true,
                    status: Some("failed".to_string()),
                    expected_exit_code: None,
                    artifacts_contain: None,
                    max_duration_seconds: None,
                    duration_seconds: None,
                    failures: vec!["missing ok".to_string()],
                }),
                placement_mode: None,
                nodes: None,
                ntasks: None,
                ntasks_per_node: None,
                nodelist: None,
            }
        };

    let mut snapshot = crate::job::observations::StatusSnapshot {
        record: record.clone(),
        scheduler: crate::job::SchedulerStatus {
            state: "FAILED".to_string(),
            source: crate::job::SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: None,
        },
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: tmpdir.path().to_path_buf(),
        batch_log: crate::job::BatchLogStatus {
            path: record.batch_log.clone(),
            present: false,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: Vec::new(),
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: Some(0),
        is_resume: Some(false),
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };

    let empty_eval = evaluate_smoke_snapshot(&snapshot);
    assert!(!empty_eval.ok);
    let empty_reason = empty_eval.failure_reason.unwrap();
    assert!(empty_reason.contains("did not include any services"));
    assert!(empty_reason.contains("scheduler state is FAILED"));

    let ready_fails = preemption_ready_failures(&snapshot);
    assert!(
        ready_fails
            .iter()
            .any(|f| f.contains("scheduler state is FAILED"))
    );
    assert!(
        ready_fails
            .iter()
            .any(|f| f.contains("did not include any services"))
    );

    snapshot.services = vec![make_row(false, true, false, false, true)];
    let bad_preempt = evaluate_preemption_snapshot(&snapshot);
    assert!(!bad_preempt.ok);
    let reason = bad_preempt.failure_reason.unwrap();
    assert!(reason.contains("attempt counter did not advance"));
    assert!(reason.contains("is_resume=true"));
    assert!(reason.contains("resume directory"));
    assert!(reason.contains("assertion failed: missing ok"));

    snapshot.scheduler.state = "RUNNING".to_string();
    snapshot.scheduler.failed = false;
    let ready_row_fails = preemption_ready_failures(&snapshot);
    assert!(ready_row_fails.iter().any(|f| f.contains("did not launch")));
    assert!(
        ready_row_fails
            .iter()
            .any(|f| f.contains("readiness did not pass"))
    );

    // Healthy completed resumed snapshot passes.
    snapshot.scheduler.state = "COMPLETED".to_string();
    snapshot.services = vec![make_row(true, true, true, true, false)];
    snapshot.attempt = Some(1);
    snapshot.is_resume = Some(true);
    snapshot.resume_dir = Some(tmpdir.path().join("resume"));
    assert!(evaluate_preemption_snapshot(&snapshot).ok);

    // send_preemption_signal, requeue_preemption_job, cancel_smoke_job via fake scripts.
    let scancel_log = tmpdir.path().join("scancel.log");
    let fake_scancel = tmpdir.path().join("fake-scancel");
    crate::platform::write_test_script(
        &fake_scancel,
        &format!(
            "#!/bin/sh\necho \"$*\" >> '{}'\nexit 0\n",
            scancel_log.display()
        ),
    );
    let scontrol_log = tmpdir.path().join("scontrol.log");
    let fake_scontrol = tmpdir.path().join("fake-scontrol");
    crate::platform::write_test_script(
        &fake_scontrol,
        &format!(
            "#!/bin/sh\necho \"$*\" >> '{}'\nexit 0\n",
            scontrol_log.display()
        ),
    );

    let mut context = crate::context::resolve(&crate::context::ResolveRequest {
        cwd: tmpdir.path().to_path_buf(),
        compose_file_override: Some(valid_compose),
        ..Default::default()
    })
    .expect("context");
    context.binaries.scancel.value = fake_scancel.display().to_string();
    context.binaries.scontrol.value = fake_scontrol.display().to_string();

    let signal = valid_plan.slurm.signal.as_ref().expect("signal");
    send_preemption_signal(&context, &record, signal).expect("send signal");
    assert!(
        fs::read_to_string(&scancel_log)
            .expect("scancel log")
            .contains("--signal=USR1 --batch 99100")
    );
    requeue_preemption_job(&context, &record).expect("requeue");
    assert!(
        fs::read_to_string(&scontrol_log)
            .expect("scontrol log")
            .contains("requeue 99100")
    );
    assert!(cancel_smoke_job(&context, &record, "timed out"));
    assert_eq!(
        manual_smoke_cancel_command(&context, &record),
        "`scancel 99100`"
    );

    // Failing scancel / scontrol propagate error details and cancel_smoke_job returns false.
    let fail_bin = tmpdir.path().join("fail-bin");
    crate::platform::write_test_script(&fail_bin, "#!/bin/sh\necho 'denied' >&2\nexit 1\n");
    context.binaries.scancel.value = fail_bin.display().to_string();
    context.binaries.scontrol.value = fail_bin.display().to_string();
    assert!(
        send_preemption_signal(&context, &record, signal)
            .expect_err("scancel fail")
            .to_string()
            .contains("denied")
    );
    assert!(
        requeue_preemption_job(&context, &record)
            .expect_err("scontrol fail")
            .to_string()
            .contains("denied")
    );
    assert!(!cancel_smoke_job(&context, &record, "timed out"));

    // Local cancel_smoke_job with no running state returns false and formats local manual command.
    let mut local_record = record;
    local_record.backend = SubmissionBackend::Local;
    assert!(!cancel_smoke_job(&context, &local_record, "timed out"));
    assert!(manual_smoke_cancel_command(&context, &local_record).contains("hpc-compose cancel"));
}

#[test]
fn smoke_test_direct_usage_guards_cover_invalid_flag_combinations() {
    let cases = [
        (
            false,
            false,
            true,
            false,
            None,
            "test --dev-cluster requires --submit",
        ),
        (
            false,
            false,
            false,
            false,
            None,
            "test requires exactly one execution mode",
        ),
        (
            true,
            true,
            false,
            false,
            None,
            "test requires exactly one execution mode",
        ),
        (
            false,
            true,
            false,
            false,
            Some("5s".to_string()),
            "--preemption-grace is only valid with test --preemption",
        ),
    ];
    for (local, submit, dev_cluster, preemption, grace, needle) in cases {
        let err = SmokeMode::from_cli_flags(
            local,
            submit,
            dev_cluster,
            preemption,
            "00:05:00".to_string(),
            grace,
        )
        .expect_err("invalid combination must error");
        assert!(err.to_string().contains(needle), "{err:#}");
    }
}

#[cfg(unix)]
#[test]
fn smoke_test_wait_loops_phases_interrupts_and_dev_cluster_paths() {
    let (tmpdir, record) = sample_record("99200");
    hpc_compose::job::repository::write_submission_record(&record).expect("write record");

    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    let fake_squeue = tmpdir.path().join("fake-squeue");
    let fake_sacct = tmpdir.path().join("fake-sacct");
    let fake_scancel = tmpdir.path().join("fake-scancel");
    let fake_scontrol = tmpdir.path().join("fake-scontrol");
    crate::platform::write_test_script(
        &fake_squeue,
        &format!(
            "#!/bin/sh\ncat '{}' 2>/dev/null || true\n",
            squeue_state.display()
        ),
    );
    crate::platform::write_test_script(
        &fake_sacct,
        &format!(
            "#!/bin/sh\ncat '{}' 2>/dev/null || true\n",
            sacct_state.display()
        ),
    );
    crate::platform::write_test_script(&fake_scancel, "#!/bin/sh\nexit 0\n");
    crate::platform::write_test_script(&fake_scontrol, "#!/bin/sh\nexit 0\n");

    let mut context = crate::context::resolve(&crate::context::ResolveRequest {
        cwd: tmpdir.path().to_path_buf(),
        compose_file_override: Some(record.compose_file.clone()),
        ..Default::default()
    })
    .expect("context");
    context.binaries.squeue.value = fake_squeue.display().to_string();
    context.binaries.sacct.value = fake_sacct.display().to_string();
    context.binaries.scancel.value = fake_scancel.display().to_string();
    context.binaries.scontrol.value = fake_scontrol.display().to_string();

    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    let progress = WaitProgress::new(false, "unit test".to_string(), None);

    // 1. ensure_smoke_not_interrupted + sleep_with_progress.
    sleep_with_progress(Duration::from_millis(5), &progress).expect("sleep completes");
    {
        let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();
        let err = ensure_smoke_not_interrupted().expect_err("interrupted must error");
        assert!(err.downcast_ref::<InterruptedError>().is_some());
    }

    // 2. Missing binaries and silent-failure exits for scancel / scontrol.
    let signal = crate::spec::SignalConfig {
        name: crate::spec::SignalName::Usr1,
        at: crate::spec::SpecDuration(30),
        shell: SignalShellTarget::Batch,
    };
    let missing_bin = tmpdir.path().join("no-such-bin").display().to_string();
    let quiet_fail = tmpdir.path().join("quiet-fail");
    crate::platform::write_test_script(&quiet_fail, "#!/bin/sh\nexit 1\n");

    let mut bad_ctx = context.clone();
    bad_ctx.binaries.scancel.value = missing_bin.clone();
    bad_ctx.binaries.scontrol.value = missing_bin;
    assert!(
        send_preemption_signal(&bad_ctx, &record, &signal)
            .expect_err("missing scancel")
            .to_string()
            .contains("failed to execute")
    );
    assert!(
        requeue_preemption_job(&bad_ctx, &record)
            .expect_err("missing scontrol")
            .to_string()
            .contains("failed to execute")
    );
    assert!(!cancel_smoke_job(&bad_ctx, &record, "timed out"));

    bad_ctx.binaries.scancel.value = quiet_fail.display().to_string();
    bad_ctx.binaries.scontrol.value = quiet_fail.display().to_string();
    assert!(
        send_preemption_signal(&bad_ctx, &record, &signal)
            .expect_err("silent scancel fail")
            .to_string()
            .contains("failed to send synthetic preemption signal")
    );
    assert!(
        requeue_preemption_job(&bad_ctx, &record)
            .expect_err("silent scontrol fail")
            .to_string()
            .contains("failed to requeue job")
    );

    // 3. wait_for_smoke_terminal_until: timeout vs terminal.
    fs::write(&squeue_state, "RUNNING\n").expect("running");
    fs::write(&sacct_state, "").expect("empty sacct");
    let (_, outcome) =
        wait_for_smoke_terminal_until(&record, &scheduler_options, Instant::now(), &progress)
            .expect("wait timeout");
    assert_eq!(outcome, SmokeWaitOutcome::TimedOut);

    fs::write(&squeue_state, "").expect("empty squeue");
    fs::write(
        &sacct_state,
        "COMPLETED|2026-01-01T00:00:00|2026-01-01T00:01:00|None\n",
    )
    .expect("completed sacct");
    let (snap, outcome) = wait_for_smoke_terminal_until(
        &record,
        &scheduler_options,
        Instant::now() + Duration::from_secs(5),
        &progress,
    )
    .expect("wait terminal");
    assert_eq!(outcome, SmokeWaitOutcome::Terminal);
    assert!(snap.scheduler.terminal);

    // 4. wait_for_preemption_ready_until & wait_for_preemption_attempt_until across ready/terminal/timeout.
    let job_root = crate::job::repository::runtime_job_root_for_record(&record);
    fs::create_dir_all(&job_root).expect("mkdir job_root");
    let state_file = job_root.join("state.json");

    // Terminal before ready -> Terminal.
    let (_, ready_outcome) = wait_for_preemption_ready_until(
        &record,
        &scheduler_options,
        Instant::now() + Duration::from_secs(5),
        &progress,
    )
    .expect("terminal before ready");
    assert_eq!(ready_outcome, SmokeWaitOutcome::Terminal);

    // Terminal before attempt 2 -> Terminal.
    let (_, attempt_outcome) = wait_for_preemption_attempt_until(
        &record,
        &scheduler_options,
        Instant::now() + Duration::from_secs(5),
        &progress,
    )
    .expect("terminal before attempt 2");
    assert_eq!(attempt_outcome, SmokeWaitOutcome::Terminal);

    // Running, unlaunched, expired deadline -> TimedOut.
    fs::write(&squeue_state, "RUNNING\n").expect("running");
    fs::write(&sacct_state, "").expect("empty sacct");
    let (_, ready_outcome) =
        wait_for_preemption_ready_until(&record, &scheduler_options, Instant::now(), &progress)
            .expect("ready timeout");
    assert_eq!(ready_outcome, SmokeWaitOutcome::TimedOut);

    let (_, attempt_outcome) =
        wait_for_preemption_attempt_until(&record, &scheduler_options, Instant::now(), &progress)
            .expect("attempt timeout");
    assert_eq!(attempt_outcome, SmokeWaitOutcome::TimedOut);

    // Running + launched service + attempt 1 resume -> both ConditionMet immediately.
    fs::write(
        &state_file,
        r#"{"schema_version":1,"job_id":"99200","job_status":"RUNNING","attempt":1,"is_resume":true,"services":[{"service_name":"app","started_at":1700000000,"healthy":true}]}"#,
    )
    .expect("write ready+resume state");
    let (_, ready_outcome) = wait_for_preemption_ready_until(
        &record,
        &scheduler_options,
        Instant::now() + Duration::from_secs(5),
        &progress,
    )
    .expect("ready ok");
    assert_eq!(ready_outcome, SmokeWaitOutcome::ConditionMet);
    let (_, attempt_outcome) = wait_for_preemption_attempt_until(
        &record,
        &scheduler_options,
        Instant::now() + Duration::from_secs(5),
        &progress,
    )
    .expect("attempt ok");
    assert_eq!(attempt_outcome, SmokeWaitOutcome::ConditionMet);

    // 5. run_smoke_phases: smoke terminal, preemption grace timeout, preemption not-ready, and full requeue->attempt2->terminal.
    let smoke_res = run_smoke_phases(SmokePhaseInputs {
        context: &context,
        record: &record,
        scheduler_options: &scheduler_options,
        preemption: false,
        preemption_signal: None,
        preemption_grace_seconds: None,
        deadline: Instant::now(),
        progress: &progress,
    })
    .expect("smoke phases timeout");
    assert!(smoke_res.timed_out);

    // Preemption where grace period exceeds remaining deadline -> grace timeout branch.
    let grace_to = run_smoke_phases(SmokePhaseInputs {
        context: &context,
        record: &record,
        scheduler_options: &scheduler_options,
        preemption: true,
        preemption_signal: Some(&signal),
        preemption_grace_seconds: Some(60),
        deadline: Instant::now() + Duration::from_millis(20),
        progress: &progress,
    })
    .expect("preemption grace timeout");
    assert!(grace_to.timed_out);
    assert!(grace_to.preemption_summary.is_some());

    // Preemption where grace=0s, requeue runs, attempt_2 already present, then deadline expires on terminal wait.
    let requeue_res = run_smoke_phases(SmokePhaseInputs {
        context: &context,
        record: &record,
        scheduler_options: &scheduler_options,
        preemption: true,
        preemption_signal: Some(&signal),
        preemption_grace_seconds: Some(0),
        deadline: Instant::now() + Duration::from_millis(5),
        progress: &progress,
    })
    .expect("preemption requeue -> attempt_2 -> terminal");
    assert!(requeue_res.phases.iter().any(|p| p.name == "requeue"));
    assert!(requeue_res.phases.iter().any(|p| p.name == "attempt_2"));

    // Preemption where job is already terminal before ready -> running phase "failed".
    fs::write(&squeue_state, "").expect("empty squeue");
    fs::write(
        &sacct_state,
        "FAILED|2026-01-01T00:00:00|2026-01-01T00:01:00|None\n",
    )
    .expect("failed sacct");
    let early_fail = run_smoke_phases(SmokePhaseInputs {
        context: &context,
        record: &record,
        scheduler_options: &scheduler_options,
        preemption: true,
        preemption_signal: Some(&signal),
        preemption_grace_seconds: Some(0),
        deadline: Instant::now() + Duration::from_secs(5),
        progress: &progress,
    })
    .expect("preemption early terminal");
    assert!(!early_fail.timed_out);
    assert!(
        early_fail
            .phases
            .iter()
            .any(|p| p.name == "running" && p.status == "failed")
    );

    // Preemption where ready succeeds, requeue runs, but attempt_2 times out -> `!attempt_seen` path.
    fs::write(&squeue_state, "RUNNING\n").expect("running");
    fs::write(&sacct_state, "").expect("empty sacct");
    fs::write(
        &state_file,
        r#"{"schema_version":1,"job_id":"99200","job_status":"RUNNING","attempt":0,"is_resume":false,"services":[{"service_name":"app","started_at":1700000000,"healthy":true}]}"#,
    )
    .expect("write ready non-resumed state");
    let attempt_to = run_smoke_phases(SmokePhaseInputs {
        context: &context,
        record: &record,
        scheduler_options: &scheduler_options,
        preemption: true,
        preemption_signal: Some(&signal),
        preemption_grace_seconds: Some(0),
        deadline: Instant::now() + Duration::from_millis(5),
        progress: &progress,
    })
    .expect("preemption attempt_2 timeout");
    assert!(attempt_to.timed_out);
    assert!(
        attempt_to
            .phases
            .iter()
            .any(|p| p.name == "attempt_2" && p.status == "timeout")
    );

    // Preemption ready without slurm.signal -> explicit error.
    assert!(
        run_smoke_phases(SmokePhaseInputs {
            context: &context,
            record: &record,
            scheduler_options: &scheduler_options,
            preemption: true,
            preemption_signal: None,
            preemption_grace_seconds: Some(0),
            deadline: Instant::now() + Duration::from_secs(5),
            progress: &progress,
        })
        .err()
        .expect("missing slurm.signal must fail")
        .to_string()
        .contains("test --preemption requires slurm.signal")
    );

    // 6. canonical_or_parent_joined & dev_cluster_project_relative_path error branches.
    assert!(canonical_or_parent_joined(Path::new("/")).is_ok());
    assert!(canonical_or_parent_joined(Path::new("nonexistent-root/..")).is_err());
    assert!(
        dev_cluster_project_relative_path(
            &tmpdir.path().join("no-such-project"),
            &tmpdir.path().join("outside/compose.yaml")
        )
        .is_err()
    );

    // 7. smoke_test_via_dev_cluster with a fake checkout script verifies all forwarded flags.
    let fake_repo = tmpdir.path().join("fake-repo");
    fs::create_dir_all(fake_repo.join("scripts")).expect("scripts");
    fs::create_dir_all(fake_repo.join("dev-cluster")).expect("dev-cluster");
    fs::create_dir_all(fake_repo.join(".git")).expect(".git");
    fs::write(fake_repo.join("dev-cluster/compose.yaml"), "services: {}\n").expect("dev compose");
    let dev_log = tmpdir.path().join("devcluster.log");
    crate::platform::write_test_script(
        &fake_repo.join("scripts/devcluster.sh"),
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nexit 0\n",
            dev_log.display()
        ),
    );
    let repo_compose = fake_repo.join("compose.yaml");
    fs::write(
        &repo_compose,
        "name: demo\nservices:\n  app:\n    image: alpine:3.20\n",
    )
    .expect("repo compose");
    let repo_settings = fake_repo.join("settings.toml");
    fs::write(&repo_settings, "").expect("repo settings");

    assert_eq!(
        find_dev_cluster_checkout(&fake_repo).expect("checkout"),
        fake_repo
    );
    let mut dev_ctx = context.clone();
    dev_ctx.cwd = fake_repo.clone();
    dev_ctx.compose_file.value = repo_compose;
    dev_ctx.compose_files.value.clear();
    dev_ctx.settings_path = Some(repo_settings);
    dev_ctx.selected_profile = Some("gpu".to_string());
    smoke_test_via_dev_cluster(
        &dev_ctx,
        DevClusterSmokeOptions {
            time: "00:05:00",
            timeout: "30s",
            script_out: Some(PathBuf::from("out.sbatch")),
            wrap: &["app=echo hi".to_string()],
            flags: PrepareFlags {
                keep_failed_prep: true,
                skip_prepare: true,
                force_rebuild: true,
                no_preflight: true,
                verbose: false,
            },
            output_format: OutputFormat::Json,
            quiet: true,
        },
    )
    .expect("dev cluster invocation");
    let logged = fs::read_to_string(&dev_log).expect("read dev log");
    assert!(logged.contains("up --project "), "{logged}");
    assert!(logged.contains("--quiet"), "{logged}");
    assert!(
        logged.contains("--settings-file /workspace/settings.toml"),
        "{logged}"
    );
    assert!(logged.contains("--profile gpu"), "{logged}");
    assert!(
        logged.contains("--script-out /workspace/out.sbatch"),
        "{logged}"
    );
    assert!(logged.contains("--keep-failed-prep"), "{logged}");
    assert!(logged.contains("--skip-prepare"), "{logged}");
    assert!(logged.contains("--force-rebuild"), "{logged}");
    assert!(logged.contains("--no-preflight"), "{logged}");
    assert!(logged.contains("--format json"), "{logged}");

    // 8. smoke_test invalid duration/time guards.
    let invalid_flags = PrepareFlags {
        keep_failed_prep: false,
        skip_prepare: true,
        force_rebuild: false,
        no_preflight: true,
        verbose: false,
    };
    assert!(
        SmokeMode::from_cli_flags(false, true, false, false, "not-a-time".to_string(), None)
            .expect_err("invalid --time")
            .to_string()
            .contains("test --time is invalid")
    );
    assert!(
        smoke_test(
            context.clone(),
            SmokeTestOptions {
                mode: SmokeMode::Local,
                timeout: "not-a-duration".to_string(),
                script_out: None,
                wrap: Vec::new(),
                flags: invalid_flags,
                format: None,
                quiet: true,
            },
        )
        .expect_err("invalid --timeout")
        .to_string()
        .contains("test --timeout is invalid")
    );
    assert!(
        SmokeMode::from_cli_flags(
            false,
            false,
            false,
            true,
            "00:05:00".to_string(),
            Some("bad-grace".to_string()),
        )
        .expect_err("invalid --preemption-grace")
        .to_string()
        .contains("test --preemption-grace is invalid")
    );
}
