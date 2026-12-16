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
    observations::{SchedulerOptions, build_status_snapshot, parse_compact_duration_for_flag},
    repository::{SubmissionBackend, SubmissionRecord},
};
use hpc_compose::runtime_plan::RuntimePlan;
use hpc_compose::spec::{SignalShellTarget, parse_slurm_time_limit};

use super::local::{prepare_local_launch, start_prepared_local_launch, stop_local_supervisor};
use super::lock::acquire_up_invocation_lock;
use super::{PrepareFlags, prepare_slurm_submission, submit_prepared_slurm_submission};
use crate::interrupt::{InterruptGuard, InterruptedError};
use crate::output;
use crate::output::runtime::{
    PreemptionTestSummary, SmokePhase, SmokeServiceResult, SmokeTestMode, SmokeTestOutput,
    print_smoke_output,
};
use crate::progress::{ProgressReporter, WaitProgress};

#[derive(Debug)]
pub(super) struct SmokeEvaluation {
    pub(super) ok: bool,
    pub(super) services: Vec<SmokeServiceResult>,
    pub(super) failure_reason: Option<String>,
}

pub(super) fn evaluate_smoke_snapshot(
    snapshot: &hpc_compose::job::observations::StatusSnapshot,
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

pub(super) fn preemption_ready_failures(
    snapshot: &hpc_compose::job::observations::StatusSnapshot,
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
    snapshot: &hpc_compose::job::observations::StatusSnapshot,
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

/// Polls the job's status snapshot once, showing `phase` and the scheduler
/// state on the countdown. Stops with an interrupted error after Ctrl-C.
fn poll_smoke_status(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    progress: &WaitProgress,
    phase: &str,
) -> Result<hpc_compose::job::observations::StatusSnapshot> {
    ensure_smoke_not_interrupted()?;
    let snapshot = build_status_snapshot(&record.compose_file, Some(&record.job_id), options)?;
    progress.set_phase(format!("{phase} ({})", snapshot.scheduler.state));
    Ok(snapshot)
}

fn ensure_smoke_not_interrupted() -> Result<()> {
    if crate::interrupt::is_interrupted() {
        return Err(InterruptedError::new("test", "").into());
    }
    Ok(())
}

/// Sleeps `duration` in short slices so the countdown stays live and Ctrl-C
/// is noticed promptly.
fn sleep_with_progress(duration: Duration, progress: &WaitProgress) -> Result<()> {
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

pub(super) fn wait_for_smoke_terminal_until(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    deadline: Instant,
    progress: &WaitProgress,
) -> Result<(hpc_compose::job::observations::StatusSnapshot, bool)> {
    loop {
        let snapshot =
            poll_smoke_status(record, options, progress, "waiting for the job to finish")?;
        if snapshot.scheduler.terminal {
            return Ok((snapshot, false));
        }
        if Instant::now() >= deadline {
            return Ok((snapshot, true));
        }
        sleep_with_progress(
            hpc_compose::job::observations::logs_poll_interval(),
            progress,
        )?;
    }
}

pub(super) fn wait_for_preemption_ready_until(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    deadline: Instant,
    progress: &WaitProgress,
) -> Result<(hpc_compose::job::observations::StatusSnapshot, bool, bool)> {
    loop {
        let snapshot = poll_smoke_status(
            record,
            options,
            progress,
            "waiting for services to be ready",
        )?;
        if preemption_ready_failures(&snapshot).is_empty() {
            return Ok((snapshot, true, false));
        }
        if snapshot.scheduler.terminal {
            return Ok((snapshot, false, false));
        }
        if Instant::now() >= deadline {
            return Ok((snapshot, false, true));
        }
        sleep_with_progress(
            hpc_compose::job::observations::logs_poll_interval(),
            progress,
        )?;
    }
}

pub(super) fn wait_for_preemption_attempt_until(
    record: &SubmissionRecord,
    options: &SchedulerOptions,
    deadline: Instant,
    progress: &WaitProgress,
) -> Result<(hpc_compose::job::observations::StatusSnapshot, bool, bool)> {
    loop {
        let snapshot = poll_smoke_status(
            record,
            options,
            progress,
            "waiting for the requeued attempt",
        )?;
        if snapshot.attempt.unwrap_or(0) >= 1 && snapshot.is_resume == Some(true) {
            return Ok((snapshot, true, false));
        }
        if snapshot.scheduler.terminal {
            return Ok((snapshot, false, false));
        }
        if Instant::now() >= deadline {
            return Ok((snapshot, false, true));
        }
        sleep_with_progress(
            hpc_compose::job::observations::logs_poll_interval(),
            progress,
        )?;
    }
}

/// Stops a smoke-test job that must not outlive the test (`reason` is "timed
/// out" or "was interrupted"). Returns `true` only when the stop was
/// confirmed: `scancel` succeeded, or the recorded local supervisor was ours
/// and was signaled. Every other outcome is warned about together with the
/// command that cancels the job manually.
pub(super) fn cancel_smoke_job(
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
                hpc_compose::diagnostics::warn(format!(
                    "smoke test {reason}, but no running supervisor was found for local job {job_id}, so nothing was stopped; check it with {manual}"
                ));
                false
            }
            Err(err) => {
                hpc_compose::diagnostics::warn(format!(
                    "smoke test {reason} but failed to stop local job {job_id}: {err:#}; stop it with {manual}"
                ));
                false
            }
        };
    }
    match Command::new(&context.binaries.scancel.value)
        .arg(job_id)
        .stdout(std::process::Stdio::null())
        .status()
    {
        Ok(status) if status.success() => true,
        Ok(status) => {
            hpc_compose::diagnostics::warn(format!(
                "smoke test {reason} but scancel exited with {status} for job {job_id}; cancel it manually with {manual}"
            ));
            false
        }
        Err(err) => {
            hpc_compose::diagnostics::warn(format!(
                "smoke test {reason} but failed to run scancel for job {job_id}: {err}; cancel it manually with {manual}"
            ));
            false
        }
    }
}

/// The command a user runs to stop a smoke-test job that hpc-compose could not
/// confirm stopping: plain `scancel <id>` for Slurm, `hpc-compose cancel` (with
/// the caller's spec context) for a local run.
fn manual_smoke_cancel_command(context: &ResolvedContext, record: &SubmissionRecord) -> String {
    match record.backend {
        SubmissionBackend::Local => format!(
            "`hpc-compose cancel{} --job-id {}`",
            output::command_context_args(context, &record.compose_file),
            record.job_id
        ),
        _ => format!("`scancel {}`", record.job_id),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn smoke_test_via_dev_cluster(
    context: &ResolvedContext,
    time: &str,
    timeout: &str,
    script_out: Option<PathBuf>,
    wrap: &[String],
    flags: PrepareFlags,
    output_format: OutputFormat,
    quiet: bool,
) -> Result<()> {
    let checkout_root = find_dev_cluster_checkout(&context.cwd)?;
    let project_dir = crate::path_util::repo_root_or_cwd(&context.cwd);
    let compose_files = context
        .effective_compose_files()
        .iter()
        .map(|path| dev_cluster_container_path(&project_dir, path, "compose file"))
        .collect::<Result<Vec<_>>>()?;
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
    ]);
    for compose_file in &compose_files {
        args.extend([OsString::from("-f"), OsString::from(compose_file)]);
    }
    if let Some(path) = script_out {
        args.extend([OsString::from("--script-out"), OsString::from(path)]);
    }
    for entry in wrap {
        args.extend([OsString::from("--wrap"), OsString::from(entry)]);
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
    wrap: Vec<String>,
    flags: PrepareFlags,
    format: Option<OutputFormat>,
    quiet: bool,
) -> Result<()> {
    let usage = |message: &str| -> Result<()> { Err(crate::exit::UsageError::new(message).into()) };
    if dev_cluster && !submit {
        return usage("test --dev-cluster requires --submit");
    }
    let mode_count = [local, submit, preemption]
        .into_iter()
        .filter(|enabled| *enabled)
        .count();
    if mode_count != 1 {
        return usage(
            "test requires exactly one execution mode; choose --local, --submit, or --preemption",
        );
    }
    if preemption_grace.is_some() && !preemption {
        return usage("--preemption-grace is only valid with test --preemption");
    }
    if dev_cluster && preemption {
        return usage("test --dev-cluster is only valid with test --submit smoke tests");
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
            &wrap,
            flags,
            output_format,
            quiet,
        );
    }
    let _up_lock = acquire_up_invocation_lock(&context.compose_file.value)?;
    // Ctrl-C unwinds cleanly; once a job exists it is cancelled (below) so a
    // smoke test never leaves work behind on the cluster.
    let _interrupt_guard = InterruptGuard::install();
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };

    let (backend, record, script_path, preemption_signal) = if local {
        let prepared = prepare_local_launch(
            &context,
            script_out,
            &wrap,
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
            &wrap,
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
        let record = require_tracked_smoke_submission(outcome.tracked_submission.as_ref())?;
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
    let show_progress = !quiet && output_format == OutputFormat::Text;
    let label = match mode {
        SmokeTestMode::Smoke => "smoke test",
        SmokeTestMode::Preemption => "preemption test",
    };
    let deadline = Instant::now() + Duration::from_secs(timeout_seconds);
    let wait = WaitProgress::new(
        show_progress,
        format!("{label} job {}", record.job_id),
        Some(Duration::from_secs(timeout_seconds)),
    );
    let waited = run_smoke_phases(SmokePhaseInputs {
        context: &context,
        record: &record,
        scheduler_options: &scheduler_options,
        preemption,
        preemption_signal: preemption_signal.as_ref(),
        preemption_grace_seconds,
        deadline,
        progress: &wait,
    });
    let SmokePhaseResult {
        snapshot,
        timed_out,
        mut phases,
        preemption_summary,
    } = match waited {
        Ok(result) => result,
        Err(err) => {
            wait.finish(false);
            if err.downcast_ref::<InterruptedError>().is_some() {
                let cancelled = cancel_smoke_job(&context, &record, "was interrupted");
                let detail = if cancelled {
                    format!("cancelled {label} job {}", record.job_id)
                } else {
                    format!(
                        "could not confirm that {label} job {} was cancelled; cancel it with {}",
                        record.job_id,
                        manual_smoke_cancel_command(&context, &record)
                    )
                };
                return Err(InterruptedError::new("test", detail).into());
            }
            return Err(err);
        }
    };
    wait.finish(!timed_out);
    drop(wait);
    if timed_out {
        cancel_smoke_job(&context, &record, "timed out");
    }
    let mut evaluation = if preemption {
        evaluate_preemption_snapshot(&snapshot)
    } else {
        evaluate_smoke_snapshot(&snapshot)
    };
    if timed_out {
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

struct SmokePhaseInputs<'a> {
    context: &'a ResolvedContext,
    record: &'a SubmissionRecord,
    scheduler_options: &'a SchedulerOptions,
    preemption: bool,
    preemption_signal: Option<&'a hpc_compose::spec::SignalConfig>,
    preemption_grace_seconds: Option<u64>,
    deadline: Instant,
    progress: &'a WaitProgress,
}

struct SmokePhaseResult {
    snapshot: hpc_compose::job::observations::StatusSnapshot,
    timed_out: bool,
    phases: Vec<SmokePhase>,
    preemption_summary: Option<PreemptionTestSummary>,
}

/// Drives a submitted smoke or preemption test until the job ends, the
/// deadline passes, or Ctrl-C (an interrupted error the caller turns into a
/// cancellation).
fn run_smoke_phases(inputs: SmokePhaseInputs<'_>) -> Result<SmokePhaseResult> {
    let SmokePhaseInputs {
        context,
        record,
        scheduler_options,
        preemption,
        preemption_signal,
        preemption_grace_seconds,
        deadline,
        progress,
    } = inputs;
    let mut phases = vec![SmokePhase {
        name: "launch",
        status: "ok",
    }];
    let mut preemption_summary = None;
    let (snapshot, timed_out) = if preemption {
        let (ready_snapshot, ready, ready_timed_out) =
            wait_for_preemption_ready_until(record, scheduler_options, deadline, progress)?;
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
            let signal = preemption_signal.context("test --preemption requires slurm.signal")?;
            progress.set_phase(format!("sending {}", signal.name.as_str()));
            send_preemption_signal(context, record, signal)?;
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
            progress.set_phase(format!("grace period ({grace_seconds}s)"));
            if remaining_before_grace < Duration::from_secs(grace_seconds) {
                sleep_with_progress(remaining_before_grace, progress)?;
                (
                    build_status_snapshot(
                        &record.compose_file,
                        Some(&record.job_id),
                        scheduler_options,
                    )?,
                    true,
                )
            } else {
                sleep_with_progress(Duration::from_secs(grace_seconds), progress)?;
                progress.set_phase("requeueing");
                requeue_preemption_job(context, record)?;
                phases.push(SmokePhase {
                    name: "requeue",
                    status: "ok",
                });
                let (attempt_snapshot, attempt_seen, attempt_timed_out) =
                    wait_for_preemption_attempt_until(
                        record,
                        scheduler_options,
                        deadline,
                        progress,
                    )?;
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
                    wait_for_smoke_terminal_until(record, scheduler_options, deadline, progress)?
                }
            }
        }
    } else {
        wait_for_smoke_terminal_until(record, scheduler_options, deadline, progress)?
    };
    Ok(SmokePhaseResult {
        snapshot,
        timed_out,
        phases,
        preemption_summary,
    })
}

fn require_tracked_smoke_submission(
    tracked_submission: Option<&super::submission::AcceptedJob>,
) -> Result<SubmissionRecord> {
    match tracked_submission {
        Some(job) if job.persisted => Ok(job.record.clone()),
        Some(job) => bail!(
            "smoke test submission accepted job {}, but tracking metadata could not be written. Check `squeue -j {}` or cancel with `scancel {}` before resubmitting",
            job.record.job_id,
            job.record.job_id,
            job.record.job_id
        ),
        None => bail!(
            "smoke test submission was not trackable; sbatch output did not include a job id. Check `squeue --me` before resubmitting"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let plan =
            crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
        let record = hpc_compose::job::repository::build_submission_record(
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
}
