use std::path::PathBuf;

use super::*;
use crate::job::record::{
    build_submission_record_with_backend, write_submission_record_with_script_bytes,
};

fn local_record_with_archived_script(
    script_body: &str,
) -> (tempfile::TempDir, SubmissionRecord, RuntimePlan, PathBuf) {
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmpdir = tempfile::Builder::new()
        .prefix("local-sup-")
        .tempdir_in(&test_root)
        .expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    let yaml = format!(
        "name: local-sup\nruntime:\n  backend: host\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    command: [\"sleep\", \"30\"]\n",
        tmpdir.path().join("cache").display()
    );
    fs::write(&compose, &yaml).expect("compose");
    let spec = crate::spec::ComposeSpec::load_with_interpolation_vars_from_str(
        &compose,
        &yaml,
        &std::collections::BTreeMap::new(),
    )
    .expect("spec");
    let plan = crate::planner::build_plan(&compose, spec).expect("plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
    let mut record = build_submission_record_with_backend(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("hpc-compose.local.sh"),
        &runtime_plan,
        "local-1",
        SubmissionBackend::Local,
    )
    .expect("record");

    let archived = tmpdir.path().join(".hpc-compose/jobs/local-1.sbatch");
    fs::create_dir_all(archived.parent().expect("archive dir")).expect("archive dir");
    fs::write(&archived, script_body).expect("script");
    record.archived_script_path = Some(archived.clone());
    (tmpdir, record, runtime_plan, archived)
}

fn write_running_state(record: &SubmissionRecord, supervisor_pid: u32) {
    let state_path = state_path_for_record(record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("state dir");
    fs::write(
        &state_path,
        format!(r#"{{"job_status":"RUNNING","supervisor_pid":{supervisor_pid}}}"#),
    )
    .expect("state");
}

#[test]
fn local_supervisor_stub_rollback_and_classification_branches_work() {
    let (tmpdir, record, plan, archived) = local_record_with_archived_script("exit 0\n");

    let id = generate_local_job_id();
    assert!(id.starts_with("local-"));

    // Before state exists, active_local_supervisor and terminal check return None/false.
    assert_eq!(active_local_supervisor(&record).expect("no state"), None);
    assert!(!local_runtime_state_is_terminal(&record).expect("no state terminal"));
    assert!(!stop_local_supervisor(&record, true).expect("stop missing state"));

    write_local_runtime_state_stub(&record, &plan, 4242).expect("write stub");
    // Second write_local_runtime_state_stub must not clobber existing state.json.
    write_local_runtime_state_stub(&record, &plan, 9999).expect("idempotent stub");
    let loaded = try_load_runtime_state(&record)
        .expect("load")
        .expect("present");
    assert_eq!(loaded.supervisor_pid, Some(4242));
    assert_eq!(
        active_local_supervisor(&record).expect("active"),
        Some((4242, loaded.job_started_at))
    );

    // Terminal state returns None from active_local_supervisor and false from stop_local_supervisor.
    let state_path = state_path_for_record(&record);
    fs::write(
        &state_path,
        r#"{"job_status":"COMPLETED","job_exit_code":0,"supervisor_pid":4242}"#,
    )
    .expect("terminal state");
    assert_eq!(active_local_supervisor(&record).expect("terminal"), None);
    assert!(local_runtime_state_is_terminal(&record).expect("is terminal"));
    assert!(!stop_local_supervisor(&record, false).expect("skip terminal"));

    // Non-terminal state without supervisor_pid returns None.
    fs::write(&state_path, r#"{"job_status":"RUNNING"}"#).expect("no pid state");
    assert_eq!(active_local_supervisor(&record).expect("no pid"), None);

    // Opening a directory as batch_log fails cleanly in spawn_local_supervisor.
    let dir_log = tmpdir.path().join("dir-as-log");
    fs::create_dir_all(&dir_log).expect("mkdir");
    assert!(
        spawn_local_supervisor(tmpdir.path(), &archived, &dir_log)
            .expect_err("directory batch_log must fail")
            .to_string()
            .contains("failed to open")
    );

    assert!(
        !stop_inspected_supervisor(&record, 12345, LocalSupervisorProcess::NotRunning, false)
            .expect("not running")
    );
    assert!(
        !stop_inspected_supervisor(&record, 12345, LocalSupervisorProcess::Unrelated, false)
            .expect("unrelated text")
    );
    assert!(
        !stop_inspected_supervisor(&record, 12345, LocalSupervisorProcess::Unrelated, true)
            .expect("unrelated json")
    );
    assert!(
        stop_inspected_supervisor(&record, u32::MAX, LocalSupervisorProcess::Unknown, true)
            .expect_err("unknown refused")
            .to_string()
            .contains("cannot verify supervisor")
    );

    assert!(kill_pid(0).is_err());
    assert!(kill_pid_if_running(0).is_err());

    // Self PID is running an unrelated binary (test harness), so stop_local_supervisor leaves it alone.
    write_running_state(&record, std::process::id());
    assert_eq!(
        inspect_local_supervisor(std::process::id(), &record, None),
        LocalSupervisorProcess::Unrelated
    );
    assert!(!stop_local_supervisor(&record, false).expect("must not signal unrelated pid"));

    write_submission_record_with_script_bytes(&record, Some(b"#!/bin/bash\n")).expect("persist");
    rollback_local_tracking(&record, None);
    rollback_local_tracking(&record, Some(0));
    // Rolling back when metadata was already removed warns cleanly without panicking.
    rollback_local_tracking(&record, None);
}

#[cfg(unix)]
#[test]
fn local_supervisor_spawns_signals_and_records_silent_exit_cancellation() {
    use std::os::unix::process::ExitStatusExt;

    let (tmpdir, record, _plan, archived) =
        local_record_with_archived_script("#!/bin/bash\nwhile :; do sleep 0.2; done\n");
    let pid = spawn_local_supervisor(tmpdir.path(), &archived, &record.batch_log)
        .expect("spawn supervisor");
    write_running_state(&record, pid);
    let signalled = stop_local_supervisor(&record, true);
    if !matches!(signalled, Ok(true)) {
        let _ = kill_pid_if_running(pid);
    }
    assert!(signalled.expect("stop local supervisor"));
    assert!(local_runtime_state_is_terminal(&record).expect("terminal after silent exit"));
    let state = try_load_runtime_state(&record)
        .expect("load cancelled state")
        .expect("present");
    assert_eq!(state.job_status.as_deref(), Some("CANCELLED"));
    assert_eq!(state.job_exit_code, Some(143));
    let mut status: libc::c_int = 0;
    // SAFETY: `pid` is our direct child spawned above.
    unsafe {
        libc::waitpid(pid as libc::pid_t, &mut status, 0);
    }

    // Reaped PID is classified as NotRunning and kill_pid reports No such process.
    assert_eq!(
        inspect_local_supervisor(pid, &record, None),
        LocalSupervisorProcess::NotRunning
    );
    assert!(
        kill_pid(pid)
            .expect_err("reaped pid must fail kill_pid")
            .to_string()
            .contains("No such process")
    );

    // Direct child held via Command::spawn: check Ours vs timestamp-skewed Unrelated,
    // and verify SIGTERM delivery via kill_pid.
    let (_tmpdir2, mut record2, _plan2, archived2) =
        local_record_with_archived_script("#!/bin/bash\nwhile :; do sleep 0.2; done\n");
    let mut supervisor = Command::new("bash")
        .arg(&archived2)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn stand-in");
    let child_pid = supervisor.id();
    assert_eq!(
        inspect_local_supervisor(child_pid, &record2, None),
        LocalSupervisorProcess::Ours
    );
    // Start-time mismatch checks when the platform exposes process start epochs.
    if crate::process_probe::process_start_epoch(child_pid).is_some() {
        let orig_submitted = record2.submitted_at;
        record2.submitted_at = orig_submitted.saturating_add(3600);
        assert_eq!(
            inspect_local_supervisor(child_pid, &record2, None),
            LocalSupervisorProcess::Unrelated
        );
        record2.submitted_at = orig_submitted;
        assert_eq!(
            inspect_local_supervisor(child_pid, &record2, Some(1)),
            LocalSupervisorProcess::Unrelated
        );
    }

    write_running_state(&record2, child_pid);
    let signalled2 = stop_local_supervisor(&record2, true);
    if !matches!(signalled2, Ok(true)) {
        let _ = supervisor.kill();
    }
    let exit = supervisor.wait().expect("reap stand-in");
    assert!(signalled2.expect("signalled"));
    assert_eq!(exit.signal(), Some(libc::SIGTERM));
}

#[cfg(unix)]
#[test]
fn local_supervisor_preserves_self_recorded_terminal_state_and_handles_slow_exit() {
    struct ChildGuard(Option<std::process::Child>);
    impl ChildGuard {
        fn id(&self) -> u32 {
            self.0.as_ref().expect("child active").id()
        }
        fn wait(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.wait();
            }
        }
    }
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    let wait_for_ready = |sentinel: &Path| {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !sentinel.exists() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for supervisor trap sentinel {}",
                sentinel.display()
            );
            thread::sleep(Duration::from_millis(10));
        }
    };

    // 1. Supervisor traps SIGTERM, writes its own COMPLETED state.json, and exits:
    //    `record_cancellation_if_supervisor_exited_silently` must NOT overwrite COMPLETED.
    let (tmpdir, record, _plan, archived) = local_record_with_archived_script("exit 0\n");
    let state_path = state_path_for_record(&record);
    let tmp_state = state_path.with_extension("json.tmp");
    let ready_trap = tmpdir.path().join("trap.ready");
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir");
    let trap_script = format!(
        "#!/bin/bash\non_term() {{\n  printf '%s\\n' '{{\"job_status\":\"COMPLETED\",\"job_exit_code\":0}}' > \"{}\"\n  mv \"{}\" \"{}\"\n  exit 0\n}}\ntrap on_term TERM\nprintf ready > \"{}\"\nwhile :; do sleep 0.5 & wait $!; done\n",
        tmp_state.display(),
        tmp_state.display(),
        state_path.display(),
        ready_trap.display()
    );
    fs::write(&archived, trap_script).expect("write trap script");
    let mut trapping = ChildGuard(Some(
        Command::new("bash")
            .arg(&archived)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn trapping"),
    ));
    wait_for_ready(&ready_trap);
    write_running_state(&record, trapping.id());
    let signalled = stop_local_supervisor(&record, true);
    assert!(signalled.expect("signalled trapping"));
    trapping.wait();
    let loaded = try_load_runtime_state(&record)
        .expect("load state")
        .expect("present");
    assert_eq!(loaded.job_status.as_deref(), Some("COMPLETED"));

    // 2. Supervisor ignores SIGTERM beyond the settle window -> returns Ok(true) without
    //    forging CANCELLED while process is still alive; kill_pid succeeds directly.
    let (tmpdir2, record2, _plan2, archived2) = local_record_with_archived_script("exit 0\n");
    let ready_stubborn = tmpdir2.path().join("stubborn.ready");
    let stubborn_script = format!(
        "#!/bin/bash\ntrap '' TERM\nprintf ready > \"{}\"\nwhile :; do sleep 0.5 & wait $!; done\n",
        ready_stubborn.display()
    );
    fs::write(&archived2, stubborn_script).expect("write stubborn script");
    let stubborn = ChildGuard(Some(
        Command::new("bash")
            .arg(&archived2)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn stubborn"),
    ));
    wait_for_ready(&ready_stubborn);
    write_running_state(&record2, stubborn.id());
    let signalled2 = stop_local_supervisor(&record2, true).expect("stop stubborn");
    assert!(signalled2);
    assert!(!local_runtime_state_is_terminal(&record2).expect("still non-terminal while alive"));
    kill_pid(stubborn.id()).expect("kill_pid delivers signal to live pid");
}

#[test]
fn write_local_runtime_state_stub_populates_service_metadata_and_fallback_log_paths() {
    let (_tmpdir, mut record, plan, _archived) = local_record_with_archived_script("exit 0\n");
    // Clear service_logs so the stub exercises its fallback log path construction.
    record.service_logs.clear();
    write_local_runtime_state_stub(&record, &plan, 7777).expect("write stub");
    let state = try_load_runtime_state(&record)
        .expect("load state")
        .expect("state present");
    assert_eq!(state.state_schema_version, Some(1));
    assert_eq!(state.revision, Some(0));
    assert_eq!(state.backend, Some(SubmissionBackend::Local));
    assert_eq!(state.lifecycle, Some(LifecycleStage::Bootstrapping));
    assert_eq!(state.supervisor_pid, Some(7777));
    assert_eq!(state.services.len(), 1);
    let svc = &state.services[0];
    assert_eq!(svc.service_name, "app");
    assert_eq!(svc.launch_index, Some(0));
    assert_eq!(svc.nodelist.as_deref(), Some("127.0.0.1"));
    assert_eq!(svc.healthy, Some(false));
    assert_eq!(svc.completed_successfully, Some(false));
    assert_eq!(svc.restart_count, Some(0));
    assert!(
        svc.log_path
            .as_ref()
            .is_some_and(|p| p.ends_with("app.log"))
    );

    // Check terminal state classification across FAILED, CANCELLED, and RUNNING states.
    let state_path = state_path_for_record(&record);
    for (status, expected) in [("RUNNING", false), ("FAILED", true), ("CANCELLED", true)] {
        fs::write(&state_path, format!(r#"{{"job_status":"{status}"}}"#)).expect("write");
        assert_eq!(
            local_runtime_state_is_terminal(&record).expect("check terminal"),
            expected,
            "status {status}"
        );
    }
}
