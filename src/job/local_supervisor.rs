//! Local-mode supervisor lifecycle, runtime-state stub initialization, and
//! PID-reuse-safe cancellation (`--local` backend).

use std::fs::{self, OpenOptions};
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::domain::service_step_name;
use crate::process_probe::{
    ProcessCommandLine, process_is_alive_non_zombie, process_start_epoch,
    read_process_command_line, send_sigterm_if_running,
};
use crate::runtime_plan::RuntimePlan;
use crate::tracked_paths::log_file_name_for_service;

use super::model::{SubmissionBackend, SubmissionRecord};
use super::record::{remove_submission_record, runtime_job_root_for_record, state_path_for_record};
use super::runtime_state::{
    FailurePolicyMode, LifecycleStage, ServiceRuntimeStateEntry, ServiceRuntimeStateFile,
    try_load_runtime_state,
};
use super::scheduler::runtime_state_is_terminal;

/// How long a signalled supervisor is watched for an immediate exit.
const SUPERVISOR_SETTLE_WINDOW: Duration = Duration::from_millis(500);

/// Generates a synthetic job identifier for a `--local` run.
#[must_use]
pub(crate) fn generate_local_job_id() -> String {
    let timestamp = crate::time_util::unix_timestamp_now();
    format!("local-{timestamp}-{}", std::process::id())
}

/// Writes the initial `state.json` stub for a newly spawned local supervisor
/// when no state file exists yet.
pub(crate) fn write_local_runtime_state_stub(
    record: &SubmissionRecord,
    plan: &RuntimePlan,
    supervisor_pid: u32,
) -> Result<()> {
    let job_root = runtime_job_root_for_record(record);
    let log_dir = crate::tracked_paths::latest_logs_dir(&job_root);
    fs::create_dir_all(&log_dir)
        .with_context(|| format!("failed to create {}", log_dir.display()))?;
    let state_path = state_path_for_record(record);
    if let Some(parent) = state_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    if state_path.exists() {
        return Ok(());
    }

    let now = crate::time_util::unix_timestamp_now();
    let services = plan
        .ordered_services
        .iter()
        .enumerate()
        .map(|(index, service)| ServiceRuntimeStateEntry {
            service_name: service.name.clone(),
            step_name: Some(service_step_name(&service.name)),
            log_path: Some(
                record
                    .service_logs
                    .get(&service.name)
                    .cloned()
                    .unwrap_or_else(|| log_dir.join(log_file_name_for_service(&service.name))),
            ),
            launch_index: Some(index as u32),
            launcher_pid: None,
            healthy: Some(false),
            completed_successfully: Some(false),
            readiness_configured: Some(service.readiness.is_some()),
            failure_policy_mode: Some(FailurePolicyMode::parse(
                service.failure_policy.mode.label(),
            )),
            restart_count: Some(0),
            failure_restart_count: Some(0),
            max_restarts: Some(service.failure_policy.max_restarts),
            window_seconds: Some(service.failure_policy.window_seconds),
            max_restarts_in_window: Some(service.failure_policy.max_restarts_in_window),
            last_exit_code: None,
            placement_mode: Some(service.placement.mode.label().to_string()),
            nodes: Some(service.placement.nodes),
            ntasks: service.placement.ntasks,
            ntasks_per_node: service.placement.ntasks_per_node,
            nodelist: Some("127.0.0.1".to_string()),
            ..ServiceRuntimeStateEntry::default()
        })
        .collect::<Vec<_>>();

    let state = ServiceRuntimeStateFile {
        state_schema_version: Some(1),
        revision: Some(0),
        updated_at_unix: Some(now),
        backend: Some(SubmissionBackend::Local),
        job_status: Some("RUNNING".to_string()),
        lifecycle: Some(LifecycleStage::Bootstrapping),
        job_exit_code: None,
        supervisor_pid: Some(supervisor_pid),
        job_started_at: Some(now),
        job_finished_at: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        services,
    };
    let serialized =
        serde_json::to_vec_pretty(&state).context("failed to serialize local runtime state")?;
    crate::secure_io::write_atomic(&state_path, &serialized, true)
        .with_context(|| format!("failed to write {}", state_path.display()))
}

/// Sends `SIGTERM` to `pid`, returning an error when no matching process exists.
pub(crate) fn kill_pid(pid: u32) -> Result<()> {
    if kill_pid_if_running(pid)? {
        Ok(())
    } else {
        bail!("failed to signal pid {pid}: No such process")
    }
}

/// Sends `SIGTERM` to `pid`, returning `Ok(false)` when it is already gone.
pub(crate) fn kill_pid_if_running(pid: u32) -> Result<bool> {
    send_sigterm_if_running(pid).map_err(anyhow::Error::msg)
}

/// Classification of a recorded local supervisor PID against the tracked job.
///
/// A stale supervisor PID can name an unrelated process; never include another
/// process's argv in diagnostics, since it may contain credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LocalSupervisorProcess {
    /// Process is no longer alive (or is an unreaped zombie).
    NotRunning,
    /// Process argv and start time match the tracked supervisor script.
    Ours,
    /// PID now belongs to a different process.
    Unrelated,
    /// Process inspection failed; refusing to signal blindly.
    Unknown,
}

/// Verifies whether `pid` still refers to `record`'s local supervisor process.
#[must_use]
pub(crate) fn inspect_local_supervisor(
    pid: u32,
    record: &SubmissionRecord,
    job_started_at: Option<u64>,
) -> LocalSupervisorProcess {
    if !process_is_alive_non_zombie(pid) {
        return LocalSupervisorProcess::NotRunning;
    }
    let command_line = match read_process_command_line(pid) {
        ProcessCommandLine::Unavailable if !process_is_alive_non_zombie(pid) => {
            return LocalSupervisorProcess::NotRunning;
        }
        ProcessCommandLine::Unavailable => return LocalSupervisorProcess::Unknown,
        #[cfg(unix)]
        ProcessCommandLine::Bytes(bytes) => bytes,
        #[cfg(not(unix))]
        ProcessCommandLine::Line(line) => line,
    };
    let script = record
        .archived_script_path
        .as_deref()
        .unwrap_or(&record.script_path);
    #[cfg(unix)]
    let runs_script = crate::process_probe::command_line_bytes_runs_script(&command_line, script);
    #[cfg(not(unix))]
    let runs_script = crate::process_probe::command_line_runs_script(&command_line, script);
    // The launcher is spawned between submission and the first state write.
    // Allow one second for rounding in the kernel boot-time clock.
    if !runs_script
        || process_start_epoch(pid).is_some_and(|start| {
            start.saturating_add(1) < record.submitted_at
                || job_started_at.is_some_and(|end| start > end.saturating_add(1))
        })
    {
        LocalSupervisorProcess::Unrelated
    } else {
        LocalSupervisorProcess::Ours
    }
}

/// Best-effort rollback when spawning or initializing a local supervisor fails.
pub(crate) fn rollback_local_tracking(record: &SubmissionRecord, supervisor_pid: Option<u32>) {
    if let Some(pid) = supervisor_pid
        && let Err(err) = kill_pid(pid)
    {
        crate::diagnostics::warn(format!(
            "failed to stop local supervisor {pid} during rollback: {err}"
        ));
    }
    if let Err(err) = remove_submission_record(record) {
        crate::diagnostics::warn(format!(
            "failed to roll back tracked metadata for local job {}: {err}",
            record.job_id
        ));
    }
}

/// Spawns `bash <script_path>` detached from stdin with stdout/stderr appended
/// to `batch_log`, returning the supervisor PID.
pub(crate) fn spawn_local_supervisor(
    submit_dir: &Path,
    script_path: &Path,
    batch_log: &Path,
) -> Result<u32> {
    if let Some(parent) = batch_log.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    let batch_log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(batch_log)
        .with_context(|| format!("failed to open {}", batch_log.display()))?;
    let stderr_file = batch_log_file
        .try_clone()
        .with_context(|| format!("failed to clone {}", batch_log.display()))?;
    let child = Command::new("bash")
        .arg(script_path)
        .current_dir(submit_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::from(batch_log_file))
        .stderr(Stdio::from(stderr_file))
        .spawn()
        .with_context(|| {
            format!(
                "failed to launch local supervisor '{}'",
                script_path.display()
            )
        })?;
    Ok(child.id())
}

/// Returns `(supervisor_pid, job_started_at)` when `record` has a non-terminal
/// runtime state carrying a supervisor PID.
pub(crate) fn active_local_supervisor(
    record: &SubmissionRecord,
) -> Result<Option<(u32, Option<u64>)>> {
    Ok(try_load_runtime_state(record)?
        .filter(|state| !runtime_state_is_terminal(state))
        .and_then(|state| Some((state.supervisor_pid?, state.job_started_at))))
}

/// Stops a recorded local supervisor, returning whether a signal was sent.
/// A job whose runtime state is already terminal is never signaled, and a
/// recorded PID that now runs a different program (PID reuse) is left alone.
/// `json` suppresses the PID-reuse warning so JSON stdout stays clean.
pub(crate) fn stop_local_supervisor(record: &SubmissionRecord, json: bool) -> Result<bool> {
    let Some((pid, started_at)) = active_local_supervisor(record)? else {
        return Ok(false);
    };
    let identity = inspect_local_supervisor(pid, record, started_at);
    stop_inspected_supervisor(record, pid, identity, json)
}

/// Executes the stop action for an already-classified supervisor PID.
pub(crate) fn stop_inspected_supervisor(
    record: &SubmissionRecord,
    pid: u32,
    identity: LocalSupervisorProcess,
    json: bool,
) -> Result<bool> {
    match identity {
        LocalSupervisorProcess::NotRunning => Ok(false),
        LocalSupervisorProcess::Unrelated => {
            if !json {
                crate::diagnostics::warn(format!(
                    "recorded supervisor pid {pid} for local job {} now runs an unrelated process, leaving it untouched",
                    record.job_id
                ));
            }
            Ok(false)
        }
        LocalSupervisorProcess::Unknown => bail!(
            "cannot verify supervisor pid {pid} for local job {}, refusing to signal it or remove tracking. Check process inspection permissions and retry",
            record.job_id
        ),
        LocalSupervisorProcess::Ours => {
            let signalled = kill_pid_if_running(pid)
                .with_context(|| format!("failed to cancel local job {}", record.job_id))?;
            if signalled {
                record_cancellation_if_supervisor_exited_silently(record, pid)?;
            }
            Ok(signalled)
        }
    }
}

/// Records the cancellation when the signalled supervisor exits without
/// recording an outcome of its own.
fn record_cancellation_if_supervisor_exited_silently(
    record: &SubmissionRecord,
    pid: u32,
) -> Result<()> {
    let deadline = Instant::now() + SUPERVISOR_SETTLE_WINDOW;
    while process_is_alive_non_zombie(pid) {
        if local_runtime_state_is_terminal(record)? || Instant::now() >= deadline {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(10));
    }
    if local_runtime_state_is_terminal(record)? {
        return Ok(());
    }

    let state_path = state_path_for_record(record);
    let mut state = try_load_runtime_state(record)?
        .with_context(|| format!("failed to read {}", state_path.display()))?;
    let now = crate::time_util::unix_timestamp_now();
    state.job_status = Some("CANCELLED".to_string());
    state.lifecycle = Some(LifecycleStage::Terminal);
    // 128 + SIGTERM, the exit code the supervisor's own TERM trap records.
    state.job_exit_code = Some(143);
    state.job_finished_at = Some(now);
    state.updated_at_unix = Some(now);
    state.revision = Some(state.revision.unwrap_or(0) + 1);
    let serialized =
        serde_json::to_vec_pretty(&state).context("failed to serialize local runtime state")?;
    crate::secure_io::write_atomic(&state_path, &serialized, true)
        .with_context(|| format!("failed to write {}", state_path.display()))
}

/// Whether the local runtime state already records a terminal outcome.
pub(crate) fn local_runtime_state_is_terminal(record: &SubmissionRecord) -> Result<bool> {
    Ok(try_load_runtime_state(record)?
        .as_ref()
        .is_some_and(runtime_state_is_terminal))
}

#[cfg(test)]
mod tests {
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
        let (_tmpdir, record, plan, _archived) = local_record_with_archived_script("exit 0\n");

        let id = generate_local_job_id();
        assert!(id.starts_with("local-"));

        write_local_runtime_state_stub(&record, &plan, 4242).expect("write stub");
        let loaded = try_load_runtime_state(&record)
            .expect("load")
            .expect("present");
        assert_eq!(loaded.supervisor_pid, Some(4242));
        assert_eq!(
            active_local_supervisor(&record).expect("active"),
            Some((4242, loaded.job_started_at))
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

        write_submission_record_with_script_bytes(&record, Some(b"#!/bin/bash\n"))
            .expect("persist");
        rollback_local_tracking(&record, None);
        rollback_local_tracking(&record, Some(0));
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
        let mut status: libc::c_int = 0;
        // SAFETY: `pid` is our direct child spawned above.
        unsafe {
            libc::waitpid(pid as libc::pid_t, &mut status, 0);
        }

        // Also test direct child held via Command::spawn to verify SIGTERM delivery.
        let (_tmpdir2, record2, _plan2, archived2) =
            local_record_with_archived_script("#!/bin/bash\nwhile :; do sleep 0.2; done\n");
        let mut supervisor = Command::new("bash")
            .arg(&archived2)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn stand-in");
        write_running_state(&record2, supervisor.id());
        let signalled2 = stop_local_supervisor(&record2, true);
        if !matches!(signalled2, Ok(true)) {
            let _ = supervisor.kill();
        }
        let exit = supervisor.wait().expect("reap stand-in");
        assert!(signalled2.expect("signalled"));
        assert_eq!(exit.signal(), Some(libc::SIGTERM));
    }
}
