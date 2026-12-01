use std::env;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    SchedulerOptions, SubmissionBackend, SubmissionRecord, build_status_snapshot,
    parse_compact_duration_for_flag,
};
use hpc_compose::runtime_plan::RuntimePlan;
use hpc_compose::spec::{SignalShellTarget, parse_slurm_time_limit};

use super::local::{
    kill_pid, prepare_local_launch, read_local_supervisor_pid, start_prepared_local_launch,
};
use super::lock::acquire_up_invocation_lock;
use super::{PrepareFlags, prepare_slurm_submission, submit_prepared_slurm_submission};
use crate::output;
use crate::output::runtime::{
    PreemptionTestSummary, SmokePhase, SmokeServiceResult, SmokeTestMode, SmokeTestOutput,
    print_smoke_output,
};
use crate::progress::ProgressReporter;

#[derive(Debug)]
pub(super) struct SmokeEvaluation {
    pub(super) ok: bool,
    pub(super) services: Vec<SmokeServiceResult>,
    pub(super) failure_reason: Option<String>,
}

pub(super) fn evaluate_smoke_snapshot(
    snapshot: &hpc_compose::job::StatusSnapshot,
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

pub(super) fn validate_preemption_contract(plan: &RuntimePlan) -> Result<()> {
    let mut missing = Vec::new();
    if plan.slurm.resume_dir().is_none() {
        missing.push("x-slurm.resume");
    }
    if plan.slurm.requeue != Some(true) {
        missing.push("x-slurm.requeue: true");
    }
    if plan.slurm.signal.is_none() {
        missing.push("x-slurm.signal");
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

pub(super) fn preemption_ready_failures(
    snapshot: &hpc_compose::job::StatusSnapshot,
) -> Vec<String> {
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

pub(super) fn evaluate_preemption_snapshot(
    snapshot: &hpc_compose::job::StatusSnapshot,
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

pub(super) fn command_failure_detail(output: &std::process::Output) -> String {
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if !stderr.is_empty() {
        return stderr;
    }
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

pub(super) fn send_preemption_signal(
    context: &ResolvedContext,
    record: &SubmissionRecord,
    signal: &hpc_compose::spec::SignalConfig,
) -> Result<()> {
    let mut command = Command::new(&context.binaries.scancel.value);
    command.arg(format!("--signal={}", signal.name.as_str()));
    if signal.shell == SignalShellTarget::Batch {
        command.arg("--batch");
    }
    let output = command.arg(&record.job_id).output().with_context(|| {
        format!(
            "failed to execute '{}' for synthetic preemption signal",
            context.binaries.scancel.value
        )
    })?;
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
    let output = Command::new(&context.binaries.scontrol.value)
        .arg("requeue")
        .arg(&record.job_id)
        .output()
        .with_context(|| {
            format!(
                "failed to execute '{}' for synthetic preemption requeue",
                context.binaries.scontrol.value
            )
        })?;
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

pub(super) fn wait_for_smoke_terminal(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    timeout_seconds: u64,
) -> Result<(hpc_compose::job::StatusSnapshot, bool)> {
    wait_for_smoke_terminal_until(
        record,
        options,
        Instant::now() + Duration::from_secs(timeout_seconds),
    )
}

pub(super) fn wait_for_smoke_terminal_until(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    deadline: Instant,
) -> Result<(hpc_compose::job::StatusSnapshot, bool)> {
    loop {
        let snapshot = build_status_snapshot(&record.compose_file, Some(&record.job_id), options)?;
        if snapshot.scheduler.terminal {
            return Ok((snapshot, false));
        }
        if Instant::now() >= deadline {
            return Ok((snapshot, true));
        }
        thread::sleep(hpc_compose::job::logs_poll_interval());
    }
}

pub(super) fn wait_for_preemption_ready_until(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    deadline: Instant,
) -> Result<(hpc_compose::job::StatusSnapshot, bool, bool)> {
    loop {
        let snapshot = build_status_snapshot(&record.compose_file, Some(&record.job_id), options)?;
        if preemption_ready_failures(&snapshot).is_empty() {
            return Ok((snapshot, true, false));
        }
        if snapshot.scheduler.terminal {
            return Ok((snapshot, false, false));
        }
        if Instant::now() >= deadline {
            return Ok((snapshot, false, true));
        }
        thread::sleep(hpc_compose::job::logs_poll_interval());
    }
}

pub(super) fn wait_for_preemption_attempt_until(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    deadline: Instant,
) -> Result<(hpc_compose::job::StatusSnapshot, bool, bool)> {
    loop {
        let snapshot = build_status_snapshot(&record.compose_file, Some(&record.job_id), options)?;
        if snapshot.attempt.unwrap_or(0) >= 1 && snapshot.is_resume == Some(true) {
            return Ok((snapshot, true, false));
        }
        if snapshot.scheduler.terminal {
            return Ok((snapshot, false, false));
        }
        if Instant::now() >= deadline {
            return Ok((snapshot, false, true));
        }
        thread::sleep(hpc_compose::job::logs_poll_interval());
    }
}

pub(super) fn cancel_smoke_timeout(context: &ResolvedContext, record: &SubmissionRecord) {
    if record.backend == SubmissionBackend::Local {
        if let Ok(Some(pid)) = read_local_supervisor_pid(record)
            && let Err(err) = kill_pid(pid)
        {
            hpc_compose::diagnostics::warn(format!(
                "smoke test timed out but failed to stop local supervisor pid {pid}: {err}"
            ));
        }
        return;
    }
    match Command::new(&context.binaries.scancel.value)
        .arg(&record.job_id)
        .status()
    {
        Ok(status) if status.success() => {}
        Ok(status) => hpc_compose::diagnostics::warn(format!(
            "smoke test timed out but scancel exited with {status} for job {}",
            record.job_id
        )),
        Err(err) => hpc_compose::diagnostics::warn(format!(
            "smoke test timed out but failed to run scancel for job {}: {err}",
            record.job_id
        )),
    }
}

pub(super) fn smoke_test_via_dev_cluster(
    context: &ResolvedContext,
    time: &str,
    timeout: &str,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    output_format: OutputFormat,
    quiet: bool,
) -> Result<()> {
    let checkout_root = find_dev_cluster_checkout(&context.cwd)?;
    let project_dir = crate::path_util::repo_root_or_cwd(&context.cwd);
    let compose_file =
        dev_cluster_container_path(&project_dir, &context.compose_file.value, "compose file")?;
    let script_out = script_out
        .map(|path| {
            let absolute = crate::path_util::absolute_path(&path, &context.cwd);
            dev_cluster_container_path(&project_dir, &absolute, "--script-out")
        })
        .transpose()?;
    let devcluster_script = checkout_root.join("scripts/devcluster.sh");

    let up_status = Command::new(&devcluster_script)
        .arg("up")
        .arg("--project")
        .arg(&project_dir)
        .status()
        .with_context(|| {
            format!(
                "failed to start local Slurm dev cluster via {}",
                devcluster_script.display()
            )
        })?;
    dev_cluster_child_status_result(
        up_status,
        "local Slurm dev-cluster startup terminated by signal",
    )?;

    let mut args = vec![OsString::from("exec"), OsString::from("hpc-compose")];
    if quiet {
        args.push(OsString::from("--quiet"));
    }
    if let Some(settings_path) = &context.settings_path {
        let settings_path =
            dev_cluster_container_path(&project_dir, settings_path, "--settings-file")?;
        args.extend([
            OsString::from("--settings-file"),
            OsString::from(settings_path),
        ]);
    }
    if let Some(profile) = &context.selected_profile {
        args.extend([OsString::from("--profile"), OsString::from(profile)]);
    }
    args.extend([
        OsString::from("test"),
        OsString::from("--submit"),
        OsString::from("--time"),
        OsString::from(time),
        OsString::from("--timeout"),
        OsString::from(timeout),
        OsString::from("-f"),
        OsString::from(compose_file),
    ]);
    if let Some(path) = script_out {
        args.extend([OsString::from("--script-out"), OsString::from(path)]);
    }
    if flags.keep_failed_prep {
        args.push(OsString::from("--keep-failed-prep"));
    }
    if flags.skip_prepare {
        args.push(OsString::from("--skip-prepare"));
    }
    if flags.force_rebuild {
        args.push(OsString::from("--force-rebuild"));
    }
    if flags.no_preflight {
        args.push(OsString::from("--no-preflight"));
    }
    if output_format == OutputFormat::Json {
        args.extend([OsString::from("--format"), OsString::from("json")]);
    }

    let exec_status = Command::new(&devcluster_script)
        .args(args)
        .status()
        .with_context(|| {
            format!(
                "failed to run test --submit inside local Slurm dev cluster via {}",
                devcluster_script.display()
            )
        })?;
    dev_cluster_child_status_result(
        exec_status,
        "local Slurm dev-cluster smoke test terminated by signal",
    )
}

pub(super) fn find_dev_cluster_checkout(start: &Path) -> Result<PathBuf> {
    if let Some(root) = find_dev_cluster_checkout_from(start) {
        return Ok(root);
    }
    if let Ok(exe) = env::current_exe()
        && let Some(root) = find_dev_cluster_checkout_from(&exe)
    {
        return Ok(root);
    }
    bail!(
        "test --submit --dev-cluster requires an hpc-compose source checkout containing scripts/devcluster.sh and dev-cluster/compose.yaml"
    );
}

pub(super) fn find_dev_cluster_checkout_from(start: &Path) -> Option<PathBuf> {
    for dir in start.ancestors() {
        if dir.join("scripts/devcluster.sh").is_file()
            && dir.join("dev-cluster/compose.yaml").is_file()
        {
            return Some(dir.to_path_buf());
        }
    }
    None
}

pub(super) fn dev_cluster_container_path(
    project_dir: &Path,
    host_path: &Path,
    label: &str,
) -> Result<String> {
    let relative = dev_cluster_project_relative_path(project_dir, host_path).with_context(|| {
        format!(
            "test --submit --dev-cluster requires {label} '{}' to live under the mounted project directory '{}'",
            host_path.display(),
            project_dir.display()
        )
    })?;
    Ok(Path::new("/workspace").join(relative).display().to_string())
}

pub(super) fn dev_cluster_project_relative_path(
    project_dir: &Path,
    host_path: &Path,
) -> Result<PathBuf> {
    if let Ok(relative) = host_path.strip_prefix(project_dir) {
        return Ok(relative.to_path_buf());
    }

    let canonical_project = fs::canonicalize(project_dir)
        .with_context(|| format!("failed to resolve {}", project_dir.display()))?;
    let canonical_host = canonical_or_parent_joined(host_path)
        .with_context(|| format!("failed to resolve {}", host_path.display()))?;
    canonical_host
        .strip_prefix(&canonical_project)
        .map(Path::to_path_buf)
        .with_context(|| "prefix not found")
}

pub(super) fn canonical_or_parent_joined(path: &Path) -> Result<PathBuf> {
    if path.exists() {
        return fs::canonicalize(path)
            .with_context(|| format!("failed to resolve {}", path.display()));
    }
    let parent = path
        .parent()
        .with_context(|| format!("path '{}' has no parent", path.display()))?;
    let file_name = path
        .file_name()
        .with_context(|| format!("path '{}' has no file name", path.display()))?;
    Ok(fs::canonicalize(parent)
        .with_context(|| format!("failed to resolve {}", parent.display()))?
        .join(file_name))
}

pub(super) fn dev_cluster_child_status_result(
    status: std::process::ExitStatus,
    signal_message: &str,
) -> Result<()> {
    match status.code() {
        Some(0) => Ok(()),
        Some(code) => Err(crate::exit::ExitCodeError(code).into()),
        None => bail!("{signal_message}"),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn smoke_test(
    context: ResolvedContext,
    local: bool,
    submit: bool,
    dev_cluster: bool,
    preemption: bool,
    time: String,
    timeout: String,
    preemption_grace: Option<String>,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    format: Option<OutputFormat>,
    quiet: bool,
) -> Result<()> {
    if dev_cluster && !submit {
        bail!("test --dev-cluster requires --submit");
    }
    let mode_count = [local, submit, preemption]
        .into_iter()
        .filter(|enabled| *enabled)
        .count();
    if mode_count != 1 {
        bail!(
            "test requires exactly one execution mode; choose --local, --submit, or --preemption"
        );
    }
    if preemption_grace.is_some() && !preemption {
        bail!("--preemption-grace is only valid with test --preemption");
    }
    if dev_cluster && preemption {
        bail!("test --dev-cluster is only valid with test --submit smoke tests");
    }
    if submit || preemption {
        parse_slurm_time_limit(&time).context("test --time is invalid")?;
    }
    let timeout_seconds = parse_compact_duration_for_flag(&timeout, "--timeout")
        .context("test --timeout is invalid")?;
    let preemption_grace_seconds = match preemption_grace {
        Some(value) => Some(
            parse_compact_duration_for_flag(&value, "--preemption-grace")
                .context("test --preemption-grace is invalid")?,
        ),
        None if preemption => Some(10),
        None => None,
    };
    let output_format = output::resolve_output_format(format);
    if dev_cluster {
        return smoke_test_via_dev_cluster(
            &context,
            &time,
            &timeout,
            script_out,
            flags,
            output_format,
            quiet,
        );
    }
    let _up_lock = acquire_up_invocation_lock(&context.compose_file.value)?;
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };

    let (backend, record, script_path, preemption_signal) = if local {
        let prepared = prepare_local_launch(
            &context,
            script_out,
            flags,
            output_format,
            quiet,
            false,
            |_| Ok(()),
        )?;
        let outcome = start_prepared_local_launch(&prepared)?;
        (
            SubmissionBackend::Local,
            outcome.record,
            prepared.script_path.clone(),
            None,
        )
    } else {
        let preemption_enabled = preemption;
        let prepared = prepare_slurm_submission(
            &context,
            script_out,
            Some(time),
            flags,
            false,
            false,
            output_format,
            quiet,
            |plan| {
                if preemption_enabled {
                    validate_preemption_contract(plan)?;
                }
                Ok(())
            },
        )?;
        let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
        let outcome = submit_prepared_slurm_submission(&context, &prepared, &progress)?;
        let record = outcome
            .tracked_submission
            .as_ref()
            .map(|(record, _)| record.clone())
            .context(
                "smoke test submission was not trackable; sbatch output did not include a job id",
            )?;
        (
            SubmissionBackend::Slurm,
            record,
            prepared.script_path.clone(),
            prepared.runtime_plan.slurm.signal.clone(),
        )
    };

    let mode = if preemption {
        SmokeTestMode::Preemption
    } else {
        SmokeTestMode::Smoke
    };
    let deadline = Instant::now() + Duration::from_secs(timeout_seconds);
    let mut phases = vec![SmokePhase {
        name: "launch",
        status: "ok",
    }];
    let mut preemption_summary = None;
    let (snapshot, timed_out) = if preemption {
        let (ready_snapshot, ready, ready_timed_out) =
            wait_for_preemption_ready_until(&record, &scheduler_options, deadline)?;
        phases.push(SmokePhase {
            name: "running",
            status: if ready_timed_out {
                "timeout"
            } else if ready {
                "ok"
            } else {
                "failed"
            },
        });
        if !ready {
            (ready_snapshot, ready_timed_out)
        } else {
            let signal = preemption_signal
                .as_ref()
                .context("test --preemption requires x-slurm.signal")?;
            send_preemption_signal(&context, &record, signal)?;
            phases.push(SmokePhase {
                name: "signal",
                status: "ok",
            });
            let grace_seconds = preemption_grace_seconds.unwrap_or(10);
            let remaining_before_grace = deadline.saturating_duration_since(Instant::now());
            preemption_summary = Some(PreemptionTestSummary {
                signal: signal.name.as_str().to_string(),
                signal_target: preemption_signal_target(signal.shell),
                grace_seconds,
                observed_attempt: None,
                observed_is_resume: None,
            });
            if remaining_before_grace < Duration::from_secs(grace_seconds) {
                thread::sleep(remaining_before_grace);
                (
                    build_status_snapshot(
                        &record.compose_file,
                        Some(&record.job_id),
                        &scheduler_options,
                    )?,
                    true,
                )
            } else {
                thread::sleep(Duration::from_secs(grace_seconds));
                requeue_preemption_job(&context, &record)?;
                phases.push(SmokePhase {
                    name: "requeue",
                    status: "ok",
                });
                let (attempt_snapshot, attempt_seen, attempt_timed_out) =
                    wait_for_preemption_attempt_until(&record, &scheduler_options, deadline)?;
                phases.push(SmokePhase {
                    name: "attempt_2",
                    status: if attempt_timed_out {
                        "timeout"
                    } else if attempt_seen {
                        "ok"
                    } else {
                        "failed"
                    },
                });
                if let Some(summary) = &mut preemption_summary {
                    summary.observed_attempt = attempt_snapshot.attempt;
                    summary.observed_is_resume = attempt_snapshot.is_resume;
                }
                if !attempt_seen {
                    (attempt_snapshot, attempt_timed_out)
                } else {
                    wait_for_smoke_terminal_until(&record, &scheduler_options, deadline)?
                }
            }
        }
    } else {
        wait_for_smoke_terminal(&record, &scheduler_options, timeout_seconds)?
    };
    if timed_out {
        cancel_smoke_timeout(&context, &record);
    }
    let mut evaluation = if preemption {
        evaluate_preemption_snapshot(&snapshot)
    } else {
        evaluate_smoke_snapshot(&snapshot)
    };
    if timed_out {
        let label = match mode {
            SmokeTestMode::Smoke => "smoke test",
            SmokeTestMode::Preemption => "preemption test",
        };
        let timeout_reason = format!("{label} timed out after {timeout_seconds}s");
        evaluation.ok = false;
        evaluation.failure_reason = Some(match evaluation.failure_reason {
            Some(reason) => format!("{timeout_reason}; {reason}"),
            None => timeout_reason,
        });
    }
    phases.push(SmokePhase {
        name: "terminal",
        status: if timed_out { "timeout" } else { "ok" },
    });
    phases.push(SmokePhase {
        name: "evaluate",
        status: if evaluation.ok { "ok" } else { "failed" },
    });
    let evaluation_ok = evaluation.ok;
    let evaluation_failure_reason = evaluation.failure_reason.clone();
    let report = SmokeTestOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        mode,
        ok: evaluation_ok,
        backend,
        compose_file: record.compose_file.clone(),
        job_id: record.job_id.clone(),
        script_path,
        timeout_seconds,
        preemption: preemption_summary,
        phases,
        services: evaluation.services,
        failure_reason: evaluation.failure_reason,
    };
    print_smoke_output(output_format, &report)?;
    if !evaluation_ok {
        bail!(
            "{}",
            evaluation_failure_reason.unwrap_or_else(|| "smoke test failed".to_string())
        );
    }
    Ok(())
}
