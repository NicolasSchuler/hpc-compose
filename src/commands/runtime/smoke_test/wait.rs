//! Snapshot evaluation, terminal polling, cancellation, and progress-aware
//! sleep helpers shared across smoke and preemption test modes.

use std::thread;
use std::time::{Duration, Instant};

use anyhow::Result;

use crate::context::ResolvedContext;
use crate::interrupt::InterruptedError;
use crate::job::observations::{
    SchedulerOptions, StatusSnapshot, build_status_snapshot, logs_poll_interval,
};
use crate::job::repository::{SubmissionBackend, SubmissionRecord};
use crate::output;
use crate::output::runtime::SmokeServiceResult;
use crate::progress::WaitProgress;

use super::super::local::stop_local_supervisor;

#[derive(Debug)]
pub(in crate::commands::runtime) struct SmokeEvaluation {
    pub(in crate::commands::runtime) ok: bool,
    pub(super) services: Vec<SmokeServiceResult>,
    pub(in crate::commands::runtime) failure_reason: Option<String>,
}

pub(in crate::commands::runtime) fn evaluate_smoke_snapshot(
    snapshot: &StatusSnapshot,
) -> SmokeEvaluation {
    let mut services = Vec::new();
    let mut failures = Vec::new();
    for service in &snapshot.services {
        let appeared = true;
        let launched = service.started_at.is_some()
            || service.launcher_pid.is_some()
            || service.last_exit_code.is_some();
        let readiness_configured = service.readiness_configured.unwrap_or(false);
        let ready = !readiness_configured || service.healthy.unwrap_or(false);
        let completed_successfully = service.completed_successfully.unwrap_or(false);
        let mut service_failures = Vec::new();
        if !launched {
            service_failures.push("service did not launch".to_string());
        }
        if !ready {
            service_failures.push("configured readiness did not pass".to_string());
        }
        if !completed_successfully {
            service_failures.push("service did not complete successfully".to_string());
        }
        if let Some(assertions) = &service.assertions
            && assertions.configured
            && !assertions.failures.is_empty()
        {
            service_failures.extend(
                assertions
                    .failures
                    .iter()
                    .map(|failure| format!("assertion failed: {failure}")),
            );
        }
        if !service_failures.is_empty() {
            failures.push(format!(
                "{}: {}",
                service.service_name,
                service_failures.join("; ")
            ));
        }
        services.push(SmokeServiceResult {
            service_name: service.service_name.clone(),
            appeared,
            launched,
            readiness_configured,
            ready,
            completed_successfully,
            last_exit_code: service.last_exit_code,
            status: service.status.clone(),
            failures: service_failures,
        });
    }
    if snapshot.services.is_empty() {
        failures.push("runtime state did not include any services".to_string());
    }
    if snapshot.scheduler.failed {
        failures.push(format!("scheduler state is {}", snapshot.scheduler.state));
    }
    let ok = failures.is_empty();
    SmokeEvaluation {
        ok,
        services,
        failure_reason: (!ok).then(|| failures.join("; ")),
    }
}

pub(super) fn command_failure_detail(output: &std::process::Output) -> String {
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if !stderr.is_empty() {
        return stderr;
    }
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

/// Polls the job's status snapshot once, showing `phase` and the scheduler
/// state on the countdown. Stops with an interrupted error after Ctrl-C.
pub(super) fn poll_smoke_status(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    progress: &WaitProgress,
    phase: &str,
) -> Result<StatusSnapshot> {
    ensure_smoke_not_interrupted()?;
    let snapshot = build_status_snapshot(&record.compose_file, Some(&record.job_id), options)?;
    progress.set_phase(format!("{phase} ({})", snapshot.scheduler.state));
    Ok(snapshot)
}

pub(super) fn ensure_smoke_not_interrupted() -> Result<()> {
    if crate::interrupt::is_interrupted() {
        return Err(InterruptedError::new("test", "").into());
    }
    Ok(())
}

/// Sleeps `duration` in short slices so the countdown stays live and Ctrl-C
/// is noticed promptly.
pub(super) fn sleep_with_progress(duration: Duration, progress: &WaitProgress) -> Result<()> {
    let until = Instant::now() + duration;
    loop {
        ensure_smoke_not_interrupted()?;
        let now = Instant::now();
        if now >= until {
            return Ok(());
        }
        progress.tick();
        thread::sleep((until - now).min(Duration::from_millis(200)));
    }
}

/// Outcome of polling a smoke or preemption phase until a condition, terminal
/// scheduler state, or deadline is reached.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) enum SmokeWaitOutcome {
    ConditionMet,
    Terminal,
    TimedOut,
}

pub(super) fn wait_for_smoke_terminal_until(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    deadline: Instant,
    progress: &WaitProgress,
) -> Result<(StatusSnapshot, SmokeWaitOutcome)> {
    loop {
        let snapshot =
            poll_smoke_status(record, options, progress, "waiting for the job to finish")?;
        if snapshot.scheduler.terminal {
            return Ok((snapshot, SmokeWaitOutcome::Terminal));
        }
        if Instant::now() >= deadline {
            return Ok((snapshot, SmokeWaitOutcome::TimedOut));
        }
        sleep_with_progress(logs_poll_interval(), progress)?;
    }
}

/// Stops a smoke-test job that must not outlive the test (`reason` is "timed
/// out" or "was interrupted"). Returns `true` only when the stop was
/// confirmed: `scancel` succeeded, or the recorded local supervisor was ours
/// and was signaled. Every other outcome is warned about together with the
/// command that cancels the job manually.
pub(in crate::commands::runtime) fn cancel_smoke_job(
    context: &ResolvedContext,
    record: &SubmissionRecord,
    reason: &str,
) -> bool {
    let manual = manual_smoke_cancel_command(context, record);
    let job_id = &record.job_id;
    if record.backend == SubmissionBackend::Local {
        return match stop_local_supervisor(record, false) {
            Ok(true) => true,
            Ok(false) => {
                crate::diagnostics::warn(format!(
                    "smoke test {reason}, but no running supervisor was found for local job {job_id}, so nothing was stopped; check it with {manual}"
                ));
                false
            }
            Err(err) => {
                crate::diagnostics::warn(format!(
                    "smoke test {reason} but failed to stop local job {job_id}: {err:#}; stop it with {manual}"
                ));
                false
            }
        };
    }
    match crate::job::lifecycle::cancel_job(job_id, &context.binaries.scancel.value) {
        Ok(_) => true,
        Err(err) => {
            crate::diagnostics::warn(format!(
                "smoke test {reason} but failed to cancel job {job_id}: {err}; cancel it manually with {manual}"
            ));
            false
        }
    }
}

/// The command a user runs to stop a smoke-test job that hpc-compose could not
/// confirm stopping: plain `scancel <id>` for Slurm, `hpc-compose cancel` (with
/// the caller's spec context) for a local run.
pub(super) fn manual_smoke_cancel_command(
    context: &ResolvedContext,
    record: &SubmissionRecord,
) -> String {
    match record.backend {
        SubmissionBackend::Local => format!(
            "`hpc-compose cancel{} --job-id {}`",
            output::command_context_args(context, &record.compose_file),
            record.job_id
        ),
        _ => format!("`scancel {}`", record.job_id),
    }
}
