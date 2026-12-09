use std::env;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    SubmissionBackend, SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
    build_submission_record_with_backend_and_options, remove_submission_record,
    runtime_job_root_for_record, sha256_bytes, state_path_for_record,
    write_submission_record_with_script_bytes,
};
use hpc_compose::planner::ServicePlacementMode;
use hpc_compose::preflight::Options as PreflightOptions;
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;
use hpc_compose::render::{LocalRenderOptions, render_local_script_with_options};
use hpc_compose::runtime_plan::RuntimePlan;

use super::{
    PrepareFlags, collect_submit_provenance, ensure_batch_submission_supported, latest_record_path,
    requested_walltime, tracked_cached_artifacts,
};
use crate::commands::load;
use crate::domain::service_step_name;
use crate::output;
use crate::progress::{PrepareProgress, ProgressReporter};
use crate::tracked_paths::log_file_name_for_service;

pub(super) fn generate_local_job_id() -> String {
    let timestamp = crate::time_util::unix_timestamp_now();
    format!("local-{timestamp}-{}", std::process::id())
}

pub(super) fn ensure_local_submit_supported(plan: &RuntimePlan) -> Result<()> {
    ensure_batch_submission_supported(plan, false, true)?;
    ensure_local_host_supported()?;
    ensure_local_plan_supported(plan)
}

pub(super) fn ensure_local_host_supported() -> Result<()> {
    if env::consts::OS == "linux" {
        Ok(())
    } else {
        bail!("--local is only supported on Linux hosts");
    }
}

pub(super) fn ensure_local_plan_supported(plan: &RuntimePlan) -> Result<()> {
    if !matches!(
        plan.runtime.backend,
        hpc_compose::spec::RuntimeBackend::Pyxis | hpc_compose::spec::RuntimeBackend::Apptainer
    ) {
        bail!(
            "--local currently supports only runtime.backend=pyxis or runtime.backend=apptainer; got runtime.backend={}",
            plan.runtime.backend.as_str()
        );
    }
    for service in &plan.ordered_services {
        if service.placement.mode != ServicePlacementMode::PrimaryNode {
            bail!(
                "--local does not support distributed or partitioned placement; service '{}' uses {} placement",
                service.name,
                service.placement.mode.label()
            );
        }
        if !service.slurm.extra_srun_args.is_empty() {
            bail!(
                "--local does not support services.<name>.x-slurm.extra_srun_args; service '{}' sets: {}",
                service.name,
                service.slurm.extra_srun_args.join(" ")
            );
        }
        if service.slurm.mpi.is_some() {
            bail!(
                "--local does not support x-slurm.mpi; service '{}' requests MPI launch integration",
                service.name
            );
        }
    }
    if plan.slurm.allocation_nodes() > 1 {
        bail!(
            "--local currently supports only single-host specs; x-slurm.nodes resolved to {}",
            plan.slurm.allocation_nodes()
        );
    }
    Ok(())
}

pub(super) fn warn_local_ignored_scheduler_settings(plan: &RuntimePlan) {
    if plan
        .slurm
        .submit_args
        .iter()
        .any(|arg| arg.contains("reservation"))
    {
        hpc_compose::diagnostics::warn("--local ignores reservation-related x-slurm.submit_args");
    }
    if plan.slurm.reservation.is_some() {
        hpc_compose::diagnostics::warn("--local ignores x-slurm.reservation");
    }
    if plan.slurm.licenses.is_some() {
        hpc_compose::diagnostics::warn("--local ignores x-slurm.licenses");
    }
    if plan.slurm.error.is_some() {
        hpc_compose::diagnostics::warn(
            "--local ignores x-slurm.error and writes batch stderr into the local batch log",
        );
    }
}

pub(super) fn local_render_options(
    context: &ResolvedContext,
    runtime_plan: &RuntimePlan,
    dev_reload: bool,
) -> LocalRenderOptions {
    LocalRenderOptions {
        dev_reload,
        apptainer_bin: context.binaries.apptainer.value.clone(),
        singularity_bin: context.binaries.singularity.value.clone(),
        huggingface_cli_bin: context.huggingface_cli_bin.clone(),
        runtime_root: Some(crate::tracked_paths::resolve_runtime_root(
            &context.cwd,
            runtime_plan.slurm.runtime_root.as_deref(),
        )),
    }
}

pub(super) fn write_local_runtime_state_stub(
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

    let services = plan
        .ordered_services
        .iter()
        .enumerate()
        .map(|(index, service)| {
            serde_json::json!({
                "service_name": service.name,
                "step_name": service_step_name(&service.name),
                "log_path": record
                    .service_logs
                    .get(&service.name)
                    .cloned()
                    .unwrap_or_else(|| log_dir.join(log_file_name_for_service(&service.name))),
                "launch_index": index,
                "launcher_pid": serde_json::Value::Null,
                "healthy": false,
                "completed_successfully": false,
                "readiness_configured": service.readiness.is_some(),
                "failure_policy_mode": service.failure_policy.mode.label(),
                "restart_count": 0,
                "max_restarts": service.failure_policy.max_restarts,
                "window_seconds": service.failure_policy.window_seconds,
                "max_restarts_in_window": service.failure_policy.max_restarts_in_window,
                "last_exit_code": serde_json::Value::Null,
                "placement_mode": service.placement.mode.label(),
                "nodes": service.placement.nodes,
                "ntasks": service.placement.ntasks,
                "ntasks_per_node": service.placement.ntasks_per_node,
                "nodelist": "127.0.0.1",
            })
        })
        .collect::<Vec<_>>();

    let state = serde_json::json!({
        "backend": SubmissionBackend::Local,
        "job_status": "RUNNING",
        "job_exit_code": serde_json::Value::Null,
        "supervisor_pid": supervisor_pid,
        "attempt": serde_json::Value::Null,
        "is_resume": serde_json::Value::Null,
        "resume_dir": serde_json::Value::Null,
        "services": services,
    });
    let serialized =
        serde_json::to_vec_pretty(&state).context("failed to serialize local runtime state")?;
    crate::secure_io::write_atomic(&state_path, &serialized, true)
        .with_context(|| format!("failed to write {}", state_path.display()))
}

pub(super) fn kill_pid(pid: u32) -> Result<()> {
    if kill_pid_if_running(pid)? {
        Ok(())
    } else {
        bail!("failed to signal pid {pid}: No such process")
    }
}

pub(super) fn kill_pid_if_running(pid: u32) -> Result<bool> {
    #[cfg(unix)]
    {
        if pid == 0 || pid > i32::MAX as u32 {
            bail!("failed to signal pid {pid}");
        }

        // Use libc directly so invalid test PIDs cannot be reinterpreted by `/bin/kill`.
        let status = unsafe { libc::kill(pid as i32, libc::SIGTERM) };
        if status == 0 {
            return Ok(true);
        }
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            return Ok(false);
        }

        let detail = err.to_string();
        if detail.is_empty() {
            bail!("failed to signal pid {pid}");
        }
        bail!("failed to signal pid {pid}: {detail}");
    }

    #[cfg(not(unix))]
    {
        let output = Command::new("kill")
            .arg("-TERM")
            .arg(pid.to_string())
            .output()
            .context("failed to execute 'kill'")?;
        if output.status.success() {
            return Ok(true);
        }
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        if detail.contains("No such process") {
            return Ok(false);
        }
        if detail.is_empty() {
            bail!("failed to signal pid {pid}");
        }
        bail!("failed to signal pid {pid}: {detail}");
    }
}

/// What a recorded local supervisor PID refers to right now. PIDs are recycled,
/// so a stale state file can name an unrelated process; `cancel`/`down` must
/// only signal a process that is still running the recorded launcher script.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum LocalSupervisorProcess {
    /// No process with this PID exists.
    NotRunning,
    /// The PID is running the recorded launcher script.
    Ours,
    /// The PID belongs to a different program; carries its command line.
    Unrelated(String),
    /// The command line could not be inspected (no `/proc`, no `ps`); the
    /// caller keeps the previous behavior and signals the PID.
    Unknown,
}

/// Classifies `pid` against the launcher scripts recorded for a local job by
/// reading `/proc/<pid>/cmdline` (Linux) or `ps -p <pid> -o command=`.
pub(super) fn inspect_local_supervisor(pid: u32, script_paths: &[&Path]) -> LocalSupervisorProcess {
    if !crate::job::pid_is_running(pid) {
        return LocalSupervisorProcess::NotRunning;
    }
    let command_line = match read_process_command_line(pid) {
        ProcessCommandLine::Gone => return LocalSupervisorProcess::NotRunning,
        ProcessCommandLine::Unavailable => return LocalSupervisorProcess::Unknown,
        ProcessCommandLine::Line(line) => line,
    };
    if script_paths
        .iter()
        .any(|script_path| command_line_runs_script(&command_line, script_path))
    {
        LocalSupervisorProcess::Ours
    } else {
        LocalSupervisorProcess::Unrelated(command_line)
    }
}

/// The scripts a local supervisor may have been launched from: the sealed
/// archive copy when the record has one (what launches run today), and the
/// rendered script that records without an archive copy were launched from.
fn local_launch_scripts(record: &SubmissionRecord) -> Vec<&Path> {
    record
        .archived_script_path
        .as_deref()
        .into_iter()
        .chain(std::iter::once(record.script_path.as_path()))
        .collect()
}

enum ProcessCommandLine {
    Gone,
    Unavailable,
    Line(String),
}

fn read_process_command_line(pid: u32) -> ProcessCommandLine {
    match fs::read(format!("/proc/{pid}/cmdline")) {
        Ok(raw) if !raw.is_empty() => {
            let line = raw
                .split(|byte| *byte == 0)
                .filter(|part| !part.is_empty())
                .map(|part| String::from_utf8_lossy(part).into_owned())
                .collect::<Vec<_>>()
                .join(" ");
            return ProcessCommandLine::Line(line);
        }
        // An empty cmdline is a zombie or kernel thread; fall through to ps.
        Ok(_) => {}
        Err(err)
            if err.kind() == std::io::ErrorKind::NotFound && Path::new("/proc/self").exists() =>
        {
            return ProcessCommandLine::Gone;
        }
        Err(_) => {}
    }
    match Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "command="])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
    {
        Ok(output) if output.status.success() => {
            let line = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if line.is_empty() {
                ProcessCommandLine::Unavailable
            } else {
                ProcessCommandLine::Line(line)
            }
        }
        // `ps -p` exits non-zero when the PID does not exist.
        Ok(_) => ProcessCommandLine::Gone,
        Err(_) => ProcessCommandLine::Unavailable,
    }
}

/// The supervisor is spawned as `bash <script>`, so its command line starts
/// with a shell interpreter and passes the launcher script as an argument.
/// Matching the interpreter prevents mistaking an unrelated process such as
/// `tail -f <script>` or an editor for the supervisor after PID reuse.
fn command_line_runs_script(command_line: &str, script_path: &Path) -> bool {
    let mut parts = command_line.split_whitespace();
    let Some(argv0) = parts.next() else {
        return false;
    };
    let interpreter = Path::new(argv0)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(argv0)
        .trim_start_matches('-');
    if !matches!(interpreter, "bash" | "sh" | "dash" | "zsh") {
        return false;
    }
    let full = script_path.to_string_lossy();
    let basename = script_path.file_name().map(|name| name.to_string_lossy());
    if !full.is_empty() && command_line[argv0.len()..].contains(full.as_ref()) {
        return true;
    }
    parts.any(|arg| {
        if !full.is_empty() && arg == full.as_ref() {
            return true;
        }
        basename.as_deref().is_some_and(|name| {
            !name.is_empty()
                && (arg == name
                    || Path::new(arg).file_name().and_then(|file| file.to_str()) == Some(name))
        })
    })
}

pub(super) fn rollback_local_tracking(record: &SubmissionRecord, supervisor_pid: Option<u32>) {
    if let Some(pid) = supervisor_pid
        && let Err(err) = kill_pid(pid)
    {
        hpc_compose::diagnostics::warn(format!(
            "failed to stop local supervisor {pid} during rollback: {err}"
        ));
    }
    if let Err(err) = remove_submission_record(record) {
        hpc_compose::diagnostics::warn(format!(
            "failed to roll back tracked metadata for local job {}: {err}",
            record.job_id
        ));
    }
}

pub(super) fn spawn_local_supervisor(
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

/// Prints the result block for a tracked submission (Slurm or local): one
/// verdict line, aligned paths, and suggested next commands. Under `--quiet`
/// only the job id is printed.
pub(super) fn print_tracked_submission(
    context: &ResolvedContext,
    plan: &RuntimePlan,
    script_path: &Path,
    record: &SubmissionRecord,
    verb: &'static str,
    quiet: bool,
) -> Result<()> {
    let tracked_metadata_path = latest_record_path(record);
    let command_context = output::command_context_args(context, &record.compose_file);
    output::print_submit_result(
        &output::SubmitResult {
            plan,
            script_path,
            record: Some(record),
            tracked_metadata_path: Some(&tracked_metadata_path),
            verb,
            command_context: &command_context,
        },
        quiet,
    )
    .context("failed to write submission output")
}

pub(super) fn read_local_supervisor_pid(record: &SubmissionRecord) -> Result<Option<u32>> {
    let state_path = state_path_for_record(record);
    let Ok(raw) = fs::read_to_string(&state_path) else {
        return Ok(None);
    };
    let value: serde_json::Value = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse {}", state_path.display()))?;
    Ok(value
        .get("supervisor_pid")
        .and_then(|value| value.as_u64())
        .and_then(|value| u32::try_from(value).ok()))
}

/// Stops a recorded local supervisor, returning whether a signal was sent.
/// A job whose runtime state is already terminal is never signaled, and a
/// recorded PID that now runs a different program (PID reuse) is left alone.
/// `json` suppresses the PID-reuse warning so JSON stdout stays clean.
pub(super) fn stop_local_supervisor(record: &SubmissionRecord, json: bool) -> Result<bool> {
    if local_runtime_state_is_terminal(record)? {
        return Ok(false);
    }
    let Some(pid) = read_local_supervisor_pid(record)? else {
        return Ok(false);
    };
    match inspect_local_supervisor(pid, &local_launch_scripts(record)) {
        LocalSupervisorProcess::NotRunning => Ok(false),
        LocalSupervisorProcess::Unrelated(command_line) => {
            if !json {
                hpc_compose::diagnostics::warn(format!(
                    "recorded supervisor pid {pid} for local job {} now runs an unrelated process ({command_line}); not signaling it",
                    record.job_id
                ));
            }
            Ok(false)
        }
        LocalSupervisorProcess::Ours | LocalSupervisorProcess::Unknown => {
            let signalled = kill_pid_if_running(pid)
                .with_context(|| format!("failed to cancel local job {}", record.job_id))?;
            if signalled {
                record_cancellation_if_supervisor_exited_silently(record, pid)?;
            }
            Ok(signalled)
        }
    }
}

/// How long a signalled supervisor is watched for an immediate exit.
const SUPERVISOR_SETTLE_WINDOW: Duration = Duration::from_millis(500);

/// Returns whether `pid` is still a live (non-zombie) process. Checks zombie
/// state without calling `waitpid`, so callers holding a `Child` handle to
/// `pid` never have its exit status stolen out from under them while exited
/// direct children (zombies that `kill(pid, 0)` would still report as running)
/// are still treated as exited.
fn local_supervisor_still_alive(pid: u32) -> bool {
    #[cfg(unix)]
    if pid > 0 && pid <= i32::MAX as u32 && process_is_zombie(pid) {
        return false;
    }
    crate::job::pid_is_running(pid)
}

#[cfg(unix)]
fn process_is_zombie(pid: u32) -> bool {
    if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat"))
        && let Some((_, rest)) = stat.rsplit_once(')')
    {
        return rest.trim_start().starts_with('Z');
    }
    if let Ok(output) = Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "stat="])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        && output.status.success()
    {
        return String::from_utf8_lossy(&output.stdout)
            .trim()
            .starts_with('Z');
    }
    false
}

/// Records the cancellation when the signalled supervisor exits without
/// recording an outcome of its own.
///
/// The supervisor script installs its signal traps only after it has loaded
/// its helpers, while its PID is published as soon as it is spawned. SIGTERM
/// in between ends it at once with the runtime state still `RUNNING`, which
/// `status` would then report as a failed job. A supervisor that outlives the
/// window is running its own teardown and records the outcome itself.
fn record_cancellation_if_supervisor_exited_silently(
    record: &SubmissionRecord,
    pid: u32,
) -> Result<()> {
    let deadline = Instant::now() + SUPERVISOR_SETTLE_WINDOW;
    while local_supervisor_still_alive(pid) {
        if local_runtime_state_is_terminal(record)? || Instant::now() >= deadline {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(10));
    }
    // Checked after the exit: the supervisor may have recorded its outcome as
    // its last action.
    if local_runtime_state_is_terminal(record)? {
        return Ok(());
    }

    let state_path = state_path_for_record(record);
    let raw = fs::read_to_string(&state_path)
        .with_context(|| format!("failed to read {}", state_path.display()))?;
    let mut state: serde_json::Value = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse {}", state_path.display()))?;
    let Some(fields) = state.as_object_mut() else {
        bail!("{} does not hold a JSON object", state_path.display());
    };
    fields.insert("job_status".into(), "CANCELLED".into());
    // 128 + SIGTERM, the exit code the supervisor's own TERM trap records.
    fields.insert("job_exit_code".into(), 143.into());
    let serialized =
        serde_json::to_vec_pretty(&state).context("failed to serialize local runtime state")?;
    crate::secure_io::write_atomic(&state_path, &serialized, true)
        .with_context(|| format!("failed to write {}", state_path.display()))
}

/// Whether the local runtime state already records a terminal outcome (a
/// terminal `job_status` or a `job_exit_code`), in which case the supervisor
/// has finished and its recorded PID must not be signaled.
pub(super) fn local_runtime_state_is_terminal(record: &SubmissionRecord) -> Result<bool> {
    let state_path = state_path_for_record(record);
    let Ok(raw) = fs::read_to_string(&state_path) else {
        return Ok(false);
    };
    let value: serde_json::Value = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse {}", state_path.display()))?;
    let terminal_status = value
        .get("job_status")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|status| hpc_compose::job::JobState::parse(status).is_terminal());
    let exit_recorded = value
        .get("job_exit_code")
        .is_some_and(|code| !code.is_null());
    Ok(terminal_status || exit_recorded)
}

pub(super) struct PreparedLocalLaunch {
    pub(super) file: PathBuf,
    pub(super) submit_dir: PathBuf,
    pub(super) script_path: PathBuf,
    pub(super) script_bytes: Vec<u8>,
    pub(super) runtime_plan: RuntimePlan,
    pub(super) record_options: SubmissionRecordBuildOptions,
    pub(super) output_format: OutputFormat,
    pub(super) local_job_id: String,
}

pub(super) struct LocalLaunchOutcome {
    pub(super) record: SubmissionRecord,
    pub(super) submit_output: output::SubmitOutput,
}

pub(super) fn prepare_local_launch<F>(
    context: &ResolvedContext,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    output_format: OutputFormat,
    quiet: bool,
    dev_reload: bool,
    precheck: F,
) -> Result<PreparedLocalLaunch>
where
    F: FnOnce(&RuntimePlan) -> Result<()>,
{
    let PrepareFlags {
        keep_failed_prep,
        skip_prepare,
        force_rebuild,
        no_preflight,
    } = flags;
    let file = context.compose_file.value.clone();
    let overlay_files = context.effective_compose_files()[1..].to_vec();
    let load::LoadedSubmission {
        effective_config,
        runtime_plan,
    } = load::load_submission_inputs(load::LoadRequest::from_context(context))?;
    let effective_config_yaml =
        crate::job::effective_config_snapshot_yaml(&effective_config, &context.secret_values())?;
    precheck(&runtime_plan)?;
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
    ensure_local_submit_supported(&runtime_plan)?;
    warn_local_ignored_scheduler_settings(&runtime_plan);
    let mut record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Main,
        service_name: None,
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: Some(effective_config_yaml),
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_submit_provenance(&context.cwd, &runtime_plan),
        script_sha256: None,
        lineage: super::resolve_submission_lineage(
            &context.cwd,
            &file,
            runtime_plan.slurm.resume_dir().map(Path::new),
            None,
        )?,
        cluster_profile: context.selected_profile.clone(),
        overlay_files,
    };

    if !no_preflight {
        let report = progress.run_checked_result(
            "Running preflight checks",
            || {
                Ok::<_, anyhow::Error>(load::run_preflight_checks(
                    &runtime_plan,
                    &PreflightOptions {
                        enroot_bin: context.binaries.enroot.value.clone(),
                        apptainer_bin: context.binaries.apptainer.value.clone(),
                        singularity_bin: context.binaries.singularity.value.clone(),
                        sbatch_bin: context.binaries.sbatch.value.clone(),
                        scancel_bin: context.binaries.scancel.value.clone(),
                        srun_bin: context.binaries.srun.value.clone(),
                        scontrol_bin: context.binaries.scontrol.value.clone(),
                        require_submit_tools: false,
                        skip_prepare,
                        fs_probes: false,
                        fs_probe_timeout: PreflightOptions::default().fs_probe_timeout,
                        cluster_profile: None,
                    },
                ))
            },
            |report| report.has_errors(),
        )?;
        if output_format == OutputFormat::Text && (!quiet || report.has_errors()) {
            output::print_report("Preflight", &report, false);
        } else {
            crate::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new(
                    "preflight failed; fix the reported errors before local launch",
                ),
            ));
        }
    } else {
        crate::diagnostics::emit_report_notices(
            &load::run_static_preflight(&runtime_plan, None, false),
            !quiet,
        );
    }

    let mut prepare_summary = None;
    if !skip_prepare {
        let prepare_progress =
            PrepareProgress::new(&runtime_plan, !quiet && output_format == OutputFormat::Text);
        let summary = prepare_progress.run("Preparing runtime artifacts", || {
            prepare_runtime_plan_with_reporter(
                &runtime_plan,
                &load::prepare_options(context, keep_failed_prep, force_rebuild),
                &prepare_progress,
            )
        })?;
        if !quiet && output_format == OutputFormat::Text {
            output::print_prepare_summary(&summary);
        }
        prepare_summary = Some(summary);
    }
    if let Some(provenance) = record_options.provenance.as_mut() {
        super::attach_resolved_artifact_provenance(
            provenance,
            &runtime_plan,
            prepare_summary.as_ref(),
        );
    }

    let local_job_id = generate_local_job_id();
    let script = progress.run_result("Rendering local launcher script", || {
        render_local_script_with_options(
            &runtime_plan,
            &local_job_id,
            &context.binaries.enroot.value,
            &local_render_options(context, &runtime_plan, dev_reload),
        )
    })?;
    let script_path =
        script_out.unwrap_or_else(|| crate::path_util::default_local_script_path(&file));
    let script_bytes = script.into_bytes();
    record_options.script_sha256 = Some(sha256_bytes(&script_bytes));
    crate::secure_io::write_atomic(&script_path, &script_bytes, true).with_context(|| {
        format!(
            "failed to write rendered script to {}",
            script_path.display()
        )
    })?;

    Ok(PreparedLocalLaunch {
        file,
        submit_dir,
        script_path,
        script_bytes,
        runtime_plan,
        record_options,
        output_format,
        local_job_id,
    })
}

pub(super) fn start_prepared_local_launch(
    prepared: &PreparedLocalLaunch,
) -> Result<LocalLaunchOutcome> {
    let record = build_submission_record_with_backend_and_options(
        &prepared.file,
        &prepared.submit_dir,
        &prepared.script_path,
        &prepared.runtime_plan,
        &prepared.local_job_id,
        SubmissionBackend::Local,
        &prepared.record_options,
    )?;
    write_submission_record_with_script_bytes(&record, Some(&prepared.script_bytes))
        .context("failed to persist tracking metadata for local launch")?;
    let launch_script = record
        .archived_script_path
        .as_deref()
        .unwrap_or(&prepared.script_path);
    let supervisor_pid =
        match spawn_local_supervisor(&prepared.submit_dir, launch_script, &record.batch_log) {
            Ok(pid) => pid,
            Err(err) => {
                rollback_local_tracking(&record, None);
                return Err(err);
            }
        };
    if let Err(err) =
        write_local_runtime_state_stub(&record, &prepared.runtime_plan, supervisor_pid)
    {
        rollback_local_tracking(&record, Some(supervisor_pid));
        return Err(err);
    }

    let submit_output = output::SubmitOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        backend: SubmissionBackend::Local,
        compose_file: prepared.file.clone(),
        script_path: prepared.script_path.clone(),
        cache_dir: prepared.runtime_plan.cache_dir.clone(),
        dry_run: false,
        launched: true,
        submitted: false,
        sbatch_stdout: None,
        job_id: Some(record.job_id.clone()),
        tracking_persisted: true,
        tracked_metadata_path: Some(latest_record_path(&record)),
        endpoints: Vec::new(),
        next_commands: Vec::new(),
    };
    Ok(LocalLaunchOutcome {
        record,
        submit_output,
    })
}

pub(super) fn print_local_launch_outcome(
    context: &ResolvedContext,
    prepared: &PreparedLocalLaunch,
    outcome: &LocalLaunchOutcome,
) -> Result<()> {
    match prepared.output_format {
        OutputFormat::Text => {
            print_tracked_submission(
                context,
                &prepared.runtime_plan,
                &prepared.script_path,
                &outcome.record,
                "launched locally",
                false,
            )?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&outcome.submit_output)
                    .context("failed to serialize local launch output")?
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_line_match_accepts_full_path_or_file_name_of_the_script() {
        let script = Path::new("/work/.hpc-compose/jobs/local-1.sbatch");
        assert!(command_line_runs_script(
            "bash /work/.hpc-compose/jobs/local-1.sbatch",
            script
        ));
        assert!(command_line_runs_script(
            "bash .hpc-compose/jobs/local-1.sbatch",
            script
        ));
        assert!(!command_line_runs_script(
            "bash /work/hpc-compose.local.sh",
            script
        ));
        assert!(!command_line_runs_script("sleep 30", script));
    }

    /// A tracked local job whose launch script is the sealed archive copy,
    /// with `script_body` as its supervisor stand-in.
    #[cfg(unix)]
    fn local_record_with_archived_script(
        script_body: &str,
    ) -> (tempfile::TempDir, SubmissionRecord, PathBuf) {
        // Not under /tmp: the planner rejects node-local cache directories.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmpdir = tempfile::Builder::new()
            .prefix("local-stop-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: local-stop\nruntime:\n  backend: host\nx-slurm:\n  cache_dir: {}\nservices:\n  app:\n    command: [\"sleep\", \"30\"]\n",
                tmpdir.path().join("cache").display()
            ),
        )
        .expect("compose");
        let plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
        let mut record = hpc_compose::job::build_submission_record(
            &compose,
            tmpdir.path(),
            &tmpdir.path().join("hpc-compose.local.sh"),
            &plan,
            "local-1",
        )
        .expect("record");

        let archived = tmpdir.path().join(".hpc-compose/jobs/local-1.sbatch");
        fs::create_dir_all(archived.parent().expect("archive dir")).expect("archive dir");
        fs::write(&archived, script_body).expect("script");
        record.archived_script_path = Some(archived.clone());
        (tmpdir, record, archived)
    }

    #[cfg(unix)]
    fn write_running_state(record: &SubmissionRecord, supervisor_pid: u32) {
        let state_path = state_path_for_record(record);
        fs::create_dir_all(state_path.parent().expect("state dir")).expect("state dir");
        fs::write(
            &state_path,
            format!(r#"{{"job_status":"RUNNING","supervisor_pid":{supervisor_pid}}}"#),
        )
        .expect("state");
    }

    /// `cancel` and `down` must recognize a supervisor that was launched from
    /// the sealed archive copy of the script, not only from the rendered one.
    #[cfg(unix)]
    #[test]
    fn stop_local_supervisor_signals_a_supervisor_launched_from_the_archived_script() {
        use std::os::unix::process::ExitStatusExt;

        let (_tmpdir, record, archived) =
            local_record_with_archived_script("#!/bin/bash\nwhile :; do sleep 0.2; done\n");
        let mut supervisor = Command::new("bash")
            .arg(&archived)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn supervisor stand-in");
        write_running_state(&record, supervisor.id());

        let signalled = stop_local_supervisor(&record, true);
        // Reap the stand-in whatever happened, so a failure leaves no process.
        if !matches!(signalled, Ok(true)) {
            let _ = supervisor.kill();
        }
        let status = supervisor.wait().expect("wait for supervisor stand-in");
        assert!(
            signalled.expect("stop local supervisor"),
            "a supervisor launched from the archived script was not signalled"
        );
        assert_eq!(status.signal(), Some(libc::SIGTERM));
    }

    /// SIGTERM can reach the supervisor before it has installed its traps. It
    /// then exits without recording an outcome, and `cancel` records one.
    #[cfg(unix)]
    #[test]
    fn stop_local_supervisor_records_cancellation_when_the_supervisor_exits_silently() {
        // No trap: SIGTERM ends this stand-in the way it ends a supervisor
        // that is still starting up.
        let (_tmpdir, record, archived) =
            local_record_with_archived_script("#!/bin/bash\nwhile :; do sleep 0.2; done\n");
        // Started through a shell that exits at once, as a detached launch
        // does: the stand-in is then reaped by init instead of lingering as a
        // zombie child of this test.
        let launcher = Command::new("bash")
            .arg("-c")
            .arg(r#"bash "$1" </dev/null >/dev/null 2>&1 & echo $!"#)
            .arg("launcher")
            .arg(&archived)
            .output()
            .expect("launch supervisor stand-in");
        let pid: u32 = String::from_utf8_lossy(&launcher.stdout)
            .trim()
            .parse()
            .expect("stand-in pid");
        write_running_state(&record, pid);

        let signalled = stop_local_supervisor(&record, true);
        if !matches!(signalled, Ok(true)) {
            let _ = kill_pid_if_running(pid);
        }
        assert!(signalled.expect("stop local supervisor"));

        let state: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(state_path_for_record(&record)).expect("read state"),
        )
        .expect("parse state");
        assert_eq!(state["job_status"], "CANCELLED");
        assert_eq!(state["job_exit_code"], 143);
        assert_eq!(state["supervisor_pid"], pid);
        assert!(local_runtime_state_is_terminal(&record).expect("terminal check"));
    }

    #[test]
    fn command_line_runs_script_rejects_non_shell_processes_referencing_script() {
        let script = Path::new("/tmp/project/.hpc-compose/jobs/local-1.sbatch");
        assert!(command_line_runs_script(
            "/bin/bash /tmp/project/.hpc-compose/jobs/local-1.sbatch",
            script
        ));
        assert!(command_line_runs_script("bash local-1.sbatch", script));
        assert!(!command_line_runs_script(
            "tail -f /tmp/project/.hpc-compose/jobs/local-1.sbatch",
            script
        ));
        assert!(!command_line_runs_script(
            "vim /tmp/project/.hpc-compose/jobs/local-1.sbatch",
            script
        ));
    }

    #[cfg(unix)]
    #[test]
    fn stop_local_supervisor_reaps_direct_child_and_records_cancellation() {
        let (_tmpdir, record, archived) =
            local_record_with_archived_script("#!/bin/bash\nwhile :; do sleep 0.2; done\n");
        let child = Command::new("bash")
            .arg(&archived)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn direct supervisor stand-in");
        let pid = child.id();
        drop(child);
        write_running_state(&record, pid);

        let signalled = stop_local_supervisor(&record, true);
        if !matches!(signalled, Ok(true)) {
            let _ = kill_pid_if_running(pid);
        }
        assert!(signalled.expect("stop direct local supervisor"));

        let state: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(state_path_for_record(&record)).expect("read state"),
        )
        .expect("parse state");
        assert_eq!(state["job_status"], "CANCELLED");
        assert_eq!(state["job_exit_code"], 143);
        assert!(local_runtime_state_is_terminal(&record).expect("terminal check"));
        // Clean up the exited direct child zombie we spawned in this test.
        let mut status: libc::c_int = 0;
        unsafe {
            libc::waitpid(pid as libc::pid_t, &mut status, 0);
        }
    }
}
