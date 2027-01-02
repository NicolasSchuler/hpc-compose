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

use super::common::PrepareFlags;
use super::local::{
    LocalPrepareOptions, prepare_local_launch, start_prepared_local_launch, stop_local_supervisor,
};
use super::submission::{
    SlurmPrepareOptions, prepare_slurm_submission, submit_prepared_slurm_submission,
};
use crate::interrupt::{InterruptGuard, InterruptedError};
use crate::job::lifecycle::acquire_up_invocation_lock;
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
) -> Result<(
    hpc_compose::job::observations::StatusSnapshot,
    SmokeWaitOutcome,
)> {
    loop {
        let snapshot =
            poll_smoke_status(record, options, progress, "waiting for the job to finish")?;
        if snapshot.scheduler.terminal {
            return Ok((snapshot, SmokeWaitOutcome::Terminal));
        }
        if Instant::now() >= deadline {
            return Ok((snapshot, SmokeWaitOutcome::TimedOut));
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
) -> Result<(
    hpc_compose::job::observations::StatusSnapshot,
    SmokeWaitOutcome,
)> {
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
) -> Result<(
    hpc_compose::job::observations::StatusSnapshot,
    SmokeWaitOutcome,
)> {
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
    match crate::job::lifecycle::cancel_job(job_id, &context.binaries.scancel.value) {
        Ok(_) => true,
        Err(err) => {
            hpc_compose::diagnostics::warn(format!(
                "smoke test {reason} but failed to cancel job {job_id}: {err}; cancel it manually with {manual}"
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

pub(super) struct DevClusterSmokeOptions<'a> {
    pub(super) time: &'a str,
    pub(super) timeout: &'a str,
    pub(super) script_out: Option<PathBuf>,
    pub(super) wrap: &'a [String],
    pub(super) flags: PrepareFlags,
    pub(super) output_format: OutputFormat,
    pub(super) quiet: bool,
}

pub(super) fn smoke_test_via_dev_cluster(
    context: &ResolvedContext,
    options: DevClusterSmokeOptions<'_>,
) -> Result<()> {
    let DevClusterSmokeOptions {
        time,
        timeout,
        script_out,
        wrap,
        flags,
        output_format,
        quiet,
    } = options;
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

/// Validated execution mode for `hpc-compose test`.
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum SmokeMode {
    Local,
    Submit { time: String, dev_cluster: bool },
    Preemption { time: String, grace_seconds: u64 },
}

impl SmokeMode {
    /// Validates mutually exclusive execution mode flags and associated durations.
    pub(crate) fn from_cli_flags(
        local: bool,
        submit: bool,
        dev_cluster: bool,
        preemption: bool,
        time: String,
        preemption_grace: Option<String>,
    ) -> Result<Self> {
        let usage =
            |message: &str| -> Result<Self> { Err(crate::exit::UsageError::new(message).into()) };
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
        if local {
            return Ok(Self::Local);
        }
        if submit {
            return Ok(Self::Submit { time, dev_cluster });
        }
        let grace_seconds = match preemption_grace {
            Some(value) => parse_compact_duration_for_flag(&value, "--preemption-grace")
                .context("test --preemption-grace is invalid")?,
            None => 10,
        };
        Ok(Self::Preemption {
            time,
            grace_seconds,
        })
    }
}

/// Options for `hpc-compose test`.
#[derive(Debug, Clone)]
pub(crate) struct SmokeTestOptions {
    pub(crate) mode: SmokeMode,
    pub(crate) timeout: String,
    pub(crate) script_out: Option<PathBuf>,
    pub(crate) wrap: Vec<String>,
    pub(crate) flags: PrepareFlags,
    pub(crate) format: Option<OutputFormat>,
    pub(crate) quiet: bool,
}

pub(crate) fn smoke_test(context: ResolvedContext, options: SmokeTestOptions) -> Result<()> {
    let SmokeTestOptions {
        mode: smoke_mode,
        timeout,
        script_out,
        wrap,
        flags,
        format,
        quiet,
    } = options;
    let timeout_seconds = parse_compact_duration_for_flag(&timeout, "--timeout")
        .context("test --timeout is invalid")?;
    let output_format = output::resolve_output_format(format);
    if let SmokeMode::Submit {
        ref time,
        dev_cluster: true,
    } = smoke_mode
    {
        return smoke_test_via_dev_cluster(
            &context,
            DevClusterSmokeOptions {
                time,
                timeout: &timeout,
                script_out,
                wrap: &wrap,
                flags,
                output_format,
                quiet,
            },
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

    let (preemption, preemption_grace_seconds) = match &smoke_mode {
        SmokeMode::Preemption { grace_seconds, .. } => (true, Some(*grace_seconds)),
        SmokeMode::Local | SmokeMode::Submit { .. } => (false, None),
    };

    let (backend, record, script_path, preemption_signal) = match smoke_mode {
        SmokeMode::Local => {
            let prepared = prepare_local_launch(
                &context,
                LocalPrepareOptions {
                    script_out,
                    wrap: &wrap,
                    flags,
                    output_format,
                    quiet,
                    dev_reload: false,
                },
                |_| Ok(()),
            )?;
            let outcome = start_prepared_local_launch(&prepared)?;
            (
                SubmissionBackend::Local,
                outcome.record,
                prepared.script_path.clone(),
                None,
            )
        }
        SmokeMode::Submit { time, .. } | SmokeMode::Preemption { time, .. } => {
            let prepared = prepare_slurm_submission(
                &context,
                SlurmPrepareOptions {
                    script_out,
                    time_override: Some(time),
                    wrap: &wrap,
                    flags,
                    watch: false,
                    allow_resume_changes: false,
                    output_format,
                    quiet,
                },
                |plan| {
                    if preemption {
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
        }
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
        let (ready_snapshot, ready_outcome) =
            wait_for_preemption_ready_until(record, scheduler_options, deadline, progress)?;
        phases.push(SmokePhase {
            name: "running",
            status: match ready_outcome {
                SmokeWaitOutcome::TimedOut => "timeout",
                SmokeWaitOutcome::ConditionMet => "ok",
                SmokeWaitOutcome::Terminal => "failed",
            },
        });
        if ready_outcome != SmokeWaitOutcome::ConditionMet {
            (ready_snapshot, ready_outcome == SmokeWaitOutcome::TimedOut)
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
                let (attempt_snapshot, attempt_outcome) = wait_for_preemption_attempt_until(
                    record,
                    scheduler_options,
                    deadline,
                    progress,
                )?;
                phases.push(SmokePhase {
                    name: "attempt_2",
                    status: match attempt_outcome {
                        SmokeWaitOutcome::TimedOut => "timeout",
                        SmokeWaitOutcome::ConditionMet => "ok",
                        SmokeWaitOutcome::Terminal => "failed",
                    },
                });
                if let Some(summary) = &mut preemption_summary {
                    summary.observed_attempt = attempt_snapshot.attempt;
                    summary.observed_is_resume = attempt_snapshot.is_resume;
                }
                if attempt_outcome != SmokeWaitOutcome::ConditionMet {
                    (
                        attempt_snapshot,
                        attempt_outcome == SmokeWaitOutcome::TimedOut,
                    )
                } else {
                    let (terminal_snapshot, terminal_outcome) = wait_for_smoke_terminal_until(
                        record,
                        scheduler_options,
                        deadline,
                        progress,
                    )?;
                    (
                        terminal_snapshot,
                        terminal_outcome == SmokeWaitOutcome::TimedOut,
                    )
                }
            }
        }
    } else {
        let (terminal_snapshot, terminal_outcome) =
            wait_for_smoke_terminal_until(record, scheduler_options, deadline, progress)?;
        (
            terminal_snapshot,
            terminal_outcome == SmokeWaitOutcome::TimedOut,
        )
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
        let sig_err =
            dev_cluster_child_status_result(ExitStatus::from_raw(9), "terminated by SIGKILL")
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
                hpc_compose::job::PsServiceRow {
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
                    assertions: fail_assert.then(|| hpc_compose::job::ServiceAssertionStatus {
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

        let mut snapshot = hpc_compose::job::observations::StatusSnapshot {
            record: record.clone(),
            scheduler: hpc_compose::job::SchedulerStatus {
                state: "FAILED".to_string(),
                source: hpc_compose::job::SchedulerSource::Sacct,
                terminal: true,
                failed: true,
                detail: None,
            },
            queue_diagnostics: None,
            array: None,
            verification: None,
            log_dir: tmpdir.path().to_path_buf(),
            batch_log: hpc_compose::job::BatchLogStatus {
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

        let mut context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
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
        assert!(
            manual_smoke_cancel_command(&context, &local_record).contains("hpc-compose cancel")
        );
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

        let mut context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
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
        let signal = hpc_compose::spec::SignalConfig {
            name: hpc_compose::spec::SignalName::Usr1,
            at: hpc_compose::spec::SpecDuration(30),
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
        let job_root = hpc_compose::job::repository::runtime_job_root_for_record(&record);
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

        let (_, attempt_outcome) = wait_for_preemption_attempt_until(
            &record,
            &scheduler_options,
            Instant::now(),
            &progress,
        )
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
        fs::write(fake_repo.join("dev-cluster/compose.yaml"), "services: {}\n")
            .expect("dev compose");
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
}
