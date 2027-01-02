use std::env;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::repository::{
    SubmissionBackend, SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
    build_submission_record_with_backend_and_options, sha256_bytes,
    write_submission_record_with_script_bytes,
};
use hpc_compose::planner::ServicePlacementMode;
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;
use hpc_compose::render::{LocalRenderOptions, render_local_script_with_options};
use hpc_compose::runtime_plan::RuntimePlan;

use super::common::{
    PrepareFlags, attach_resolved_artifact_provenance, collect_submit_provenance,
    ensure_batch_submission_supported, latest_record_path, requested_walltime,
    resolve_submission_lineage, tracked_cached_artifacts,
};
use crate::commands::load;
use crate::output;
use crate::progress::{PrepareProgress, ProgressReporter};

#[cfg(test)]
pub(super) use crate::job::lifecycle::{
    LocalSupervisorProcess, active_local_supervisor, inspect_local_supervisor, kill_pid,
    kill_pid_if_running, local_runtime_state_is_terminal, stop_inspected_supervisor,
};
pub(super) use crate::job::lifecycle::{
    generate_local_job_id, rollback_local_tracking, spawn_local_supervisor, stop_local_supervisor,
    write_local_runtime_state_stub,
};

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
                "--local does not support services.<name>.slurm.extra_srun_args; service '{}' sets: {}",
                service.name,
                service.slurm.extra_srun_args.join(" ")
            );
        }
        if service.slurm.mpi.is_some() {
            bail!(
                "--local does not support slurm.mpi; service '{}' requests MPI launch integration",
                service.name
            );
        }
    }
    if plan.slurm.allocation_nodes() > 1 {
        bail!(
            "--local currently supports only single-host specs; slurm.nodes resolved to {}",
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
        hpc_compose::diagnostics::warn("--local ignores reservation-related slurm.submit_args");
    }
    if plan.slurm.reservation.is_some() {
        hpc_compose::diagnostics::warn("--local ignores slurm.reservation");
    }
    if plan.slurm.licenses.is_some() {
        hpc_compose::diagnostics::warn("--local ignores slurm.licenses");
    }
    if plan.slurm.error.is_some() {
        hpc_compose::diagnostics::warn(
            "--local ignores slurm.error and writes batch stderr into the local batch log",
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

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_local_launch<F>(
    context: &ResolvedContext,
    script_out: Option<PathBuf>,
    wrap: &[String],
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
        verbose,
    } = flags;
    let file = context.compose_file.value.clone();
    let overlay_files = context.effective_compose_files()[1..].to_vec();
    let load::LoadedSubmission {
        effective_config,
        runtime_plan,
    } = load::load_submission_inputs(
        load::LoadRequest::from_context(context).with_wrap_overrides(wrap)?,
    )?;
    let effective_config_yaml = crate::job::repository::effective_config_snapshot_yaml(
        &effective_config,
        &context.diagnostic_secret_values(),
    )?;
    precheck(&runtime_plan)?;
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
    ensure_local_submit_supported(&runtime_plan)?;
    warn_local_ignored_scheduler_settings(&runtime_plan);
    let script_path =
        script_out.unwrap_or_else(|| crate::path_util::default_local_script_path(&file));
    let mut record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Main,
        service_name: None,
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: Some(effective_config_yaml),
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_submit_provenance(&context.cwd, &runtime_plan, &script_path),
        script_sha256: None,
        lineage: resolve_submission_lineage(
            &context.cwd,
            &file,
            runtime_plan.slurm.resume_dir().map(Path::new),
            None,
        )?,
        cluster_profile: context.selected_profile.clone(),
        overlay_files,
    };

    if !no_preflight {
        let preflight_opts = load::preflight_options(context, false, skip_prepare, false, None);
        let report = progress.run_checked_result(
            "Running preflight checks",
            || Ok::<_, anyhow::Error>(load::run_preflight_checks(&runtime_plan, &preflight_opts)),
            |report| report.has_errors(),
        )?;
        if output_format == OutputFormat::Text && (!quiet || report.has_errors()) {
            output::print_report("Preflight", &report, false);
        } else {
            crate::output::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new(
                    "preflight failed; fix the reported errors before local launch",
                ),
            ));
        }
    } else {
        crate::output::diagnostics::emit_report_notices(
            &load::run_static_preflight(&runtime_plan, None, false),
            !quiet,
        );
    }

    let mut prepare_summary = None;
    if !skip_prepare {
        let prepare_opts = load::prepare_options(context, keep_failed_prep, force_rebuild, verbose);
        let prepare_progress = PrepareProgress::new(
            &runtime_plan,
            !quiet && output_format == OutputFormat::Text,
            prepare_opts.effective_verbose(),
        );
        let summary = prepare_progress.run("Preparing runtime artifacts", || {
            prepare_runtime_plan_with_reporter(&runtime_plan, &prepare_opts, &prepare_progress)
        })?;
        if !quiet && output_format == OutputFormat::Text {
            output::print_prepare_summary(&summary);
        }
        prepare_summary = Some(summary);
    }
    if let Some(provenance) = record_options.provenance.as_mut() {
        attach_resolved_artifact_provenance(provenance, &runtime_plan, prepare_summary.as_ref());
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
    use std::fs;
    #[cfg(unix)]
    use std::process::{Command, Stdio};
    #[cfg(unix)]
    use std::thread;
    #[cfg(unix)]
    use std::time::{Duration, Instant};

    use super::*;
    use crate::job::observations::try_load_runtime_state;
    use crate::job::repository::state_path_for_record;
    use crate::process_probe::command_line_runs_script;
    #[cfg(unix)]
    use crate::process_probe::{command_line_bytes_runs_script, process_is_zombie};

    #[test]
    fn supervisor_matches_only_the_exact_recorded_launcher() {
        let script = Path::new("/work/.hpc-compose/jobs/local-1.sbatch");
        assert!(command_line_runs_script(
            "bash /work/.hpc-compose/jobs/local-1.sbatch",
            script
        ));
        for other in [
            "bash .hpc-compose/jobs/local-1.sbatch",
            "bash /other/local-1.sbatch",
            "bash -c /work/.hpc-compose/jobs/local-1.sbatch",
            "bash /work/.hpc-compose/jobs/local-1.sbatch.bak",
            "bash /other/script /work/.hpc-compose/jobs/local-1.sbatch",
        ] {
            assert!(!command_line_runs_script(other, script), "{other}");
        }
        let spaced = Path::new("/work/with spaces/script.sh");
        assert!(command_line_runs_script(
            "bash\0/work/with spaces/script.sh\0",
            spaced
        ));
        assert!(command_line_runs_script(
            "bash /work/with spaces/script.sh",
            spaced
        ));
        assert!(!command_line_runs_script(
            "bash\0/work/with\0spaces/script.sh\0",
            spaced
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
                "name: local-stop\nruntime:\n  backend: host\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    command: [\"sleep\", \"30\"]\n",
                tmpdir.path().join("cache").display()
            ),
        )
        .expect("compose");
        let plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
        let mut record = hpc_compose::job::repository::build_submission_record(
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

    #[cfg(unix)]
    #[test]
    fn unavailable_inspection_refuses_cancellation_and_retains_tracking() {
        let (_temp, record, archived) = local_record_with_archived_script("exit 0");
        write_running_state(&record, u32::MAX);
        let err =
            stop_inspected_supervisor(&record, u32::MAX, LocalSupervisorProcess::Unknown, true)
                .unwrap_err();
        assert!(err.to_string().contains("cannot verify supervisor"));
        assert!(archived.is_file());
        assert!(!local_runtime_state_is_terminal(&record).unwrap());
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
        // The launcher's $! can appear before exec has installed the archived
        // script's command line. Have the script report its own PID and close
        // stdout so output() returns only once the stand-in is identifiable.
        // It installs no trap, so SIGTERM still ends it without an outcome.
        let (_tmpdir, record, archived) = local_record_with_archived_script(
            "#!/bin/bash\necho \"$$\"\nexec >/dev/null\nwhile :; do sleep 0.2; done\n",
        );
        // Detach so init reaps the stand-in when the signal arrives.
        let launcher = Command::new("bash")
            .arg("-c")
            .arg(r#"bash "$1" </dev/null 2>/dev/null &"#)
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
        assert!(!command_line_runs_script("bash local-1.sbatch", script));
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

    #[cfg(unix)]
    #[test]
    fn command_line_bytes_runs_script_handles_non_utf8_paths_and_unrelated_argv() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let non_utf8_script = Path::new(OsStr::from_bytes(b"/work/dir-\xff/local-1.sbatch"));
        assert!(command_line_bytes_runs_script(
            b"/bin/bash\0/work/dir-\xff/local-1.sbatch\0",
            non_utf8_script,
        ));
        assert!(command_line_bytes_runs_script(
            b"bash /work/dir-\xff/local-1.sbatch",
            non_utf8_script,
        ));
        assert!(!command_line_bytes_runs_script(
            b"/bin/bash\0/work/dir-\xfe/local-1.sbatch\0",
            non_utf8_script,
        ));
        assert!(!command_line_bytes_runs_script(
            b"/bin/bash\0/work/dir-\xff/local-1.sbatch\0extra\0",
            non_utf8_script,
        ));
        assert!(!command_line_bytes_runs_script(
            b"/usr/bin/python3\0/data/\xff\xfe/train.py\0",
            Path::new("/work/.hpc-compose/jobs/local-1.sbatch"),
        ));
    }

    #[cfg(unix)]
    #[test]
    fn inspect_local_supervisor_treats_unreaped_zombie_child_as_not_running() {
        let (_tmpdir, record, _archived) = local_record_with_archived_script("exit 0\n");
        let mut child = Command::new("sh")
            .args(["-c", "exit 0"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn short-lived child");
        let pid = child.id();

        let deadline = Instant::now() + Duration::from_secs(2);
        while !process_is_zombie(pid) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(
            process_is_zombie(pid),
            "exited unreaped child should be a zombie"
        );
        assert_eq!(
            inspect_local_supervisor(pid, &record, None),
            LocalSupervisorProcess::NotRunning
        );
        let _ = child.wait();
    }

    fn plan_from_yaml(yaml: &str) -> RuntimePlan {
        let tmpdir = tempfile::tempdir().expect("tempdir");
        let path = tmpdir.path().join("compose.yaml");
        fs::write(&path, yaml).expect("write compose yaml");
        let spec = hpc_compose::spec::ComposeSpec::load_with_interpolation_vars_from_str(
            &path,
            yaml,
            &std::collections::BTreeMap::new(),
        )
        .expect("parse compose yaml");
        let plan = hpc_compose::planner::build_plan(&path, spec).expect("build plan");
        hpc_compose::runtime_plan::build_runtime_plan(&plan)
    }

    #[test]
    fn ensure_local_plan_supported_accepts_pyxis_and_apptainer_and_rejects_all_five_cases() {
        let pyxis = plan_from_yaml(
            "name: ok\nruntime:\n  backend: pyxis\nslurm:\n  cache_dir: /shared/cache\nservices:\n  app:\n    image: alpine:3.20\n    command: /bin/true\n",
        );
        ensure_local_plan_supported(&pyxis).expect("pyxis single-node supported");

        let apptainer = plan_from_yaml(
            "name: ok-sif\nruntime:\n  backend: apptainer\nslurm:\n  cache_dir: /shared/cache\nservices:\n  app:\n    image: alpine:3.20\n    command: /bin/true\n",
        );
        ensure_local_plan_supported(&apptainer).expect("apptainer single-node supported");

        // 1. Unsupported backend (host and singularity).
        let host = plan_from_yaml(
            "name: host\nruntime:\n  backend: host\nslurm:\n  cache_dir: /shared/cache\nservices:\n  app:\n    command: /bin/true\n",
        );
        let err = ensure_local_plan_supported(&host).expect_err("host backend rejected");
        assert!(
            err.to_string()
                .contains("runtime.backend=pyxis or runtime.backend=apptainer")
        );

        let singularity = plan_from_yaml(
            "name: sing\nruntime:\n  backend: singularity\nslurm:\n  cache_dir: /shared/cache\nservices:\n  app:\n    image: alpine:3.20\n    command: /bin/true\n",
        );
        assert!(ensure_local_plan_supported(&singularity).is_err());

        // 2. Non-PrimaryNode placement (distributed).
        let mut distributed = pyxis.clone();
        distributed.ordered_services[0].placement.mode = ServicePlacementMode::Distributed;
        let err = ensure_local_plan_supported(&distributed).expect_err("distributed rejected");
        assert!(
            err.to_string()
                .contains("distributed or partitioned placement")
        );

        // 3. extra_srun_args configured on a service.
        let mut extra_srun = pyxis.clone();
        extra_srun.ordered_services[0].slurm.extra_srun_args = vec!["--exclusive".to_string()];
        let err = ensure_local_plan_supported(&extra_srun).expect_err("extra_srun_args rejected");
        assert!(err.to_string().contains("extra_srun_args"));

        // 4. slurm.mpi configured on a service.
        let mpi_plan = plan_from_yaml(
            "name: mpi\nruntime:\n  backend: pyxis\nslurm:\n  cache_dir: /shared/cache\nservices:\n  app:\n    image: alpine:3.20\n    command: /bin/true\n    slurm:\n      mpi:\n        type: pmix\n",
        );
        let err = ensure_local_plan_supported(&mpi_plan).expect_err("mpi rejected");
        assert!(err.to_string().contains("slurm.mpi"));

        // 5. Multi-node allocation (slurm.nodes > 1).
        let mut multi_node = pyxis;
        multi_node.slurm.nodes = Some(2);
        let err = ensure_local_plan_supported(&multi_node).expect_err("multi-node rejected");
        assert!(err.to_string().contains("single-host specs"));
    }

    #[test]
    fn warn_local_ignored_scheduler_settings_and_render_options_cover_all_fields() {
        let mut plan = plan_from_yaml(
            "name: sched\nruntime:\n  backend: pyxis\nslurm:\n  cache_dir: /shared/cache\n  reservation: gpu-res\n  licenses: matlab:1\n  error: err.log\nservices:\n  app:\n    image: alpine:3.20\n    command: /bin/true\n",
        );
        plan.slurm.submit_args = vec!["--reservation=gpu-res".to_string()];
        warn_local_ignored_scheduler_settings(&plan);
        plan.slurm.submit_args.clear();
        plan.slurm.reservation = None;
        plan.slurm.licenses = None;
        plan.slurm.error = None;
        warn_local_ignored_scheduler_settings(&plan);

        let id = generate_local_job_id();
        assert!(id.starts_with("local-"), "{id}");
        assert!(id.ends_with(&std::process::id().to_string()), "{id}");
    }

    #[test]
    fn stop_inspected_supervisor_and_kill_pid_handle_non_running_unrelated_and_invalid_pids() {
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmpdir = tempfile::Builder::new()
            .prefix("local-unit-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: local-unit\nruntime:\n  backend: pyxis\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"sleep\", \"30\"]\n",
                tmpdir.path().join("cache").display()
            ),
        )
        .expect("compose");
        let plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
        let record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            tmpdir.path(),
            &tmpdir.path().join("hpc-compose.local.sh"),
            &plan,
            "local-unit-1",
            SubmissionBackend::Local,
        )
        .expect("record");

        // NotRunning and Unrelated (both text and json) never touch `/bin/ps` or signal a process.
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

        // Invalid PIDs (0 and > i32::MAX) are rejected before issuing kill(2).
        let err_zero = kill_pid_if_running(0).expect_err("pid 0 rejected");
        assert!(err_zero.to_string().contains("failed to signal pid 0"));
        let err_max = kill_pid_if_running(u32::MAX).expect_err("u32::MAX rejected");
        assert!(err_max.to_string().contains("failed to signal pid"));
    }

    #[test]
    fn write_local_runtime_state_stub_rollback_and_print_outcome_work_cross_platform() {
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmpdir = tempfile::Builder::new()
            .prefix("local-stub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: local-stub\nruntime:\n  backend: pyxis\nslurm:\n  cache_dir: {}\nservices:\n  api:\n    image: alpine:3.20\n    command: [\"echo\", \"hi\"]\n",
                tmpdir.path().join("cache").display()
            ),
        )
        .expect("compose");
        let plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
        let script_path = tmpdir.path().join("hpc-compose.local.sh");
        let record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            tmpdir.path(),
            &script_path,
            &plan,
            "local-stub-1",
            SubmissionBackend::Local,
        )
        .expect("record");

        // Fresh write creates state.json and logs dir.
        write_local_runtime_state_stub(&record, &plan, 4242).expect("write stub");
        let loaded = try_load_runtime_state(&record)
            .expect("load state")
            .expect("state present");
        assert_eq!(loaded.backend, Some(SubmissionBackend::Local));
        assert_eq!(loaded.job_status.as_deref(), Some("RUNNING"));
        assert_eq!(loaded.supervisor_pid, Some(4242));
        assert_eq!(loaded.services.len(), 1);
        assert_eq!(loaded.services[0].service_name, "api");
        assert_eq!(loaded.services[0].nodelist.as_deref(), Some("127.0.0.1"));
        assert_eq!(
            active_local_supervisor(&record).expect("active supervisor"),
            Some((4242, loaded.job_started_at))
        );

        // Idempotent second call leaves an existing state file untouched.
        let state_path = state_path_for_record(&record);
        fs::write(
            &state_path,
            r#"{"job_status":"COMPLETED","job_exit_code":0}"#,
        )
        .expect("overwrite sentinel state");
        write_local_runtime_state_stub(&record, &plan, 9999).expect("idempotent stub");
        assert!(local_runtime_state_is_terminal(&record).expect("terminal state preserved"));
        assert_eq!(
            active_local_supervisor(&record).expect("terminal not active"),
            None
        );

        // print_local_launch_outcome covers both Text and Json formats.
        let context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
            cwd: tmpdir.path().to_path_buf(),
            compose_file_override: Some(compose.clone()),
            ..Default::default()
        })
        .expect("resolve context");
        let render_opts = local_render_options(&context, &plan, true);
        assert!(render_opts.dev_reload);

        let submit_output = output::SubmitOutput {
            schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
            backend: SubmissionBackend::Local,
            compose_file: compose.clone(),
            script_path: script_path.clone(),
            cache_dir: plan.cache_dir.clone(),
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
        let outcome = LocalLaunchOutcome {
            record: record.clone(),
            submit_output,
        };
        let mut prepared = PreparedLocalLaunch {
            file: compose,
            submit_dir: tmpdir.path().to_path_buf(),
            script_path,
            script_bytes: b"#!/bin/bash\n".to_vec(),
            runtime_plan: plan,
            record_options: SubmissionRecordBuildOptions::default(),
            output_format: OutputFormat::Text,
            local_job_id: record.job_id.clone(),
        };
        print_local_launch_outcome(&context, &prepared, &outcome).expect("print text outcome");
        prepared.output_format = OutputFormat::Json;
        print_local_launch_outcome(&context, &prepared, &outcome).expect("print json outcome");

        // rollback_local_tracking removes persisted tracking metadata and handles warning paths.
        write_submission_record_with_script_bytes(&record, Some(b"#!/bin/bash\n"))
            .expect("persist tracking");
        assert!(latest_record_path(&record).exists());
        rollback_local_tracking(&record, None);
        assert!(!latest_record_path(&record).exists());
        // Second rollback with invalid pid exercises both warning paths without panicking.
        rollback_local_tracking(&record, Some(0));
    }
}
