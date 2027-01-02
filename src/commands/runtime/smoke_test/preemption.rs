//! Synthetic preemption-test contract validation, signaling, requeueing,
//! readiness polling, and resumed-attempt evaluation (`test --preemption`).

use std::process::Command;
use std::time::Instant;

use anyhow::{Context, Result, bail};

use crate::context::ResolvedContext;
use crate::job::observations::{SchedulerOptions, StatusSnapshot, logs_poll_interval};
use crate::job::repository::SubmissionRecord;
use crate::progress::WaitProgress;
use crate::runtime_plan::RuntimePlan;
use crate::spec::{SignalConfig, SignalShellTarget};

use super::wait::{
    SmokeEvaluation, SmokeWaitOutcome, command_failure_detail, evaluate_smoke_snapshot,
    poll_smoke_status, sleep_with_progress,
};

pub(in crate::commands::runtime) fn validate_preemption_contract(plan: &RuntimePlan) -> Result<()> {
    let mut missing = Vec::new();
    if plan.slurm.resume_dir().is_none() {
        missing.push("slurm.resume");
    }
    if plan.slurm.requeue != Some(true) {
        missing.push("slurm.requeue: true");
    }
    if plan.slurm.signal.is_none() {
        missing.push("slurm.signal");
    }
    if !plan.ordered_services.iter().any(|service| {
        service
            .assertions
            .as_ref()
            .is_some_and(|assertions| !assertions.is_empty())
    }) {
        missing.push("at least one services.<name>.assert");
    }
    if missing.is_empty() {
        Ok(())
    } else {
        bail!(
            "test --preemption requires a verifiable preemption contract: {}",
            missing.join(", ")
        )
    }
}

pub(super) fn preemption_signal_target(shell: SignalShellTarget) -> &'static str {
    match shell {
        SignalShellTarget::Step => "step",
        SignalShellTarget::Batch => "batch",
    }
}

pub(super) fn preemption_ready_failures(snapshot: &StatusSnapshot) -> Vec<String> {
    let mut failures = Vec::new();
    if !snapshot.scheduler.state.eq_ignore_ascii_case("RUNNING") {
        failures.push(format!("scheduler state is {}", snapshot.scheduler.state));
    }
    if snapshot.services.is_empty() {
        failures.push("runtime state did not include any services".to_string());
    }
    for service in &snapshot.services {
        let launched = service.started_at.is_some()
            || service.launcher_pid.is_some()
            || service.last_exit_code.is_some();
        if !launched {
            failures.push(format!("{}: service did not launch", service.service_name));
        }
        let readiness_configured = service.readiness_configured.unwrap_or(false);
        if readiness_configured && !service.healthy.unwrap_or(false) {
            failures.push(format!(
                "{}: configured readiness did not pass",
                service.service_name
            ));
        }
    }
    failures
}

pub(in crate::commands::runtime) fn evaluate_preemption_snapshot(
    snapshot: &StatusSnapshot,
) -> SmokeEvaluation {
    let base = evaluate_smoke_snapshot(snapshot);
    let mut failures = Vec::new();
    if snapshot.attempt.unwrap_or(0) < 1 {
        failures.push("attempt counter did not advance to a resumed attempt".to_string());
    }
    if snapshot.is_resume != Some(true) {
        failures.push("latest runtime state did not report is_resume=true".to_string());
    }
    if snapshot.resume_dir.is_none() {
        failures.push("latest runtime state did not report a resume directory".to_string());
    }
    if let Some(reason) = base.failure_reason.clone() {
        failures.push(reason);
    }
    let ok = failures.is_empty();
    SmokeEvaluation {
        ok,
        services: base.services,
        failure_reason: (!ok).then(|| failures.join("; ")),
    }
}

pub(super) fn send_preemption_signal(
    context: &ResolvedContext,
    record: &SubmissionRecord,
    signal: &SignalConfig,
) -> Result<()> {
    let mut command = Command::new(&context.binaries.scancel.value);
    command.arg(format!("--signal={}", signal.name.as_str()));
    if signal.shell == SignalShellTarget::Batch {
        command.arg("--batch");
    }
    command.arg(&record.job_id);
    let probe = crate::process_probe::run(
        &mut command,
        "scancel",
        crate::process_probe::ProbeOptions::default(),
    )
    .with_context(|| {
        format!(
            "failed to execute '{}' for synthetic preemption signal",
            context.binaries.scancel.value
        )
    })?;
    let output = std::process::Output {
        status: probe.status,
        stdout: probe.stdout,
        stderr: probe.stderr,
    };
    if output.status.success() {
        return Ok(());
    }
    let detail = command_failure_detail(&output);
    if detail.is_empty() {
        bail!(
            "failed to send synthetic preemption signal to job {}",
            record.job_id
        );
    }
    bail!(
        "failed to send synthetic preemption signal to job {}: {detail}",
        record.job_id
    )
}

pub(super) fn requeue_preemption_job(
    context: &ResolvedContext,
    record: &SubmissionRecord,
) -> Result<()> {
    let mut command = Command::new(&context.binaries.scontrol.value);
    command.arg("requeue").arg(&record.job_id);
    let probe = crate::process_probe::run(
        &mut command,
        "scontrol",
        crate::process_probe::ProbeOptions::default(),
    )
    .with_context(|| {
        format!(
            "failed to execute '{}' for synthetic preemption requeue",
            context.binaries.scontrol.value
        )
    })?;
    let output = std::process::Output {
        status: probe.status,
        stdout: probe.stdout,
        stderr: probe.stderr,
    };
    if output.status.success() {
        return Ok(());
    }
    let detail = command_failure_detail(&output);
    if detail.is_empty() {
        bail!(
            "failed to requeue job {} for preemption test",
            record.job_id
        );
    }
    bail!(
        "failed to requeue job {} for preemption test: {detail}",
        record.job_id
    )
}

pub(super) fn wait_for_preemption_ready_until(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    deadline: Instant,
    progress: &WaitProgress,
) -> Result<(StatusSnapshot, SmokeWaitOutcome)> {
    loop {
        let snapshot = poll_smoke_status(
            record,
            options,
            progress,
            "waiting for services to be ready",
        )?;
        if preemption_ready_failures(&snapshot).is_empty() {
            return Ok((snapshot, SmokeWaitOutcome::ConditionMet));
        }
        if snapshot.scheduler.terminal {
            return Ok((snapshot, SmokeWaitOutcome::Terminal));
        }
        if Instant::now() >= deadline {
            return Ok((snapshot, SmokeWaitOutcome::TimedOut));
        }
        sleep_with_progress(logs_poll_interval(), progress)?;
    }
}

pub(super) fn wait_for_preemption_attempt_until(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    deadline: Instant,
    progress: &WaitProgress,
) -> Result<(StatusSnapshot, SmokeWaitOutcome)> {
    loop {
        let snapshot = poll_smoke_status(
            record,
            options,
            progress,
            "waiting for the requeued attempt",
        )?;
        if snapshot.attempt.unwrap_or(0) >= 1 && snapshot.is_resume == Some(true) {
            return Ok((snapshot, SmokeWaitOutcome::ConditionMet));
        }
        if snapshot.scheduler.terminal {
            return Ok((snapshot, SmokeWaitOutcome::Terminal));
        }
        if Instant::now() >= deadline {
            return Ok((snapshot, SmokeWaitOutcome::TimedOut));
        }
        sleep_with_progress(logs_poll_interval(), progress)?;
    }
}
