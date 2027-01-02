use super::notebook::{
    NotebookArgs, NotebookConnection, NotebookManageCommands, build_connection,
    build_connection_output, build_notebook_service_spec_with_token, build_server_command,
    connection_lines, generate_token, notebook_followup_commands, preset_for,
    readiness_spec_for_args, resolve_image_for_backend, strip_terminal_controls,
};
use super::resources::{
    build_ephemeral_runtime_plan, build_synthetic_service_plan_with_runtime, parse_env_entries,
    push_slurm_salloc_options, push_slurm_srun_options, slurm_from_resource_options,
};
use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{HoldOnExit, WatchMode};
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    lifecycle::pid_is_running,
    observations::{
        JobState, SchedulerOptions, SchedulerStatus, ServiceRuntimeStateFile,
        build_status_snapshot, load_runtime_state, probe_scheduler_status,
        runtime_state_is_terminal, wait_for_job_start,
    },
    repository::{
        SubmissionBackend, SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
        build_submission_record_with_backend_and_options, build_submission_record_with_options,
        sha256_bytes, write_submission_record_with_script_bytes,
    },
};
use hpc_compose::planner::{ExecutionSpec, apply_resource_profile_defaults};
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;
use hpc_compose::render::{
    RenderOptions, RenderTarget, SiblingShellRequest, build_sibling_shell_step_args,
    render_local_script_with_options, render_script_for_target, render_script_with_options,
};
use hpc_compose::runtime_plan::RuntimePlan;
use hpc_compose::spec::{ReadinessSpec, RuntimeBackend, RuntimeConfig};

use super::common::{
    PrepareFlags, active_allocation_job_id, allocation_bootstrap_script, collect_submit_provenance,
    default_ephemeral_run_script_path, default_run_script_path, ensure_batch_submission_supported,
    requested_walltime, resolve_tracked_record, tracked_cached_artifacts, tracked_job_hint,
    watch_with_fallback,
};
use super::local::{
    ensure_local_submit_supported, generate_local_job_id, local_render_options,
    print_tracked_submission, rollback_local_tracking, spawn_local_supervisor,
    warn_local_ignored_scheduler_settings, write_local_runtime_state_stub,
};
use super::resources::ResourceCliOptions;
use super::submission;
use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::output;
use crate::output::runtime::NotebookDryRunOutput;
use crate::progress::{PrepareProgress, ProgressReporter, QueueWaitProgress};
use crate::{term, watch_ui};
use hpc_compose::cli::OutputFormat;

pub(crate) fn alloc(
    context: ResolvedContext,
    command: Vec<String>,
    flags: PrepareFlags,
    quiet: bool,
) -> Result<()> {
    let PrepareFlags {
        keep_failed_prep,
        skip_prepare,
        force_rebuild,
        no_preflight,
        verbose,
    } = flags;
    let runtime_plan = load::load_runtime_plan(load::LoadRequest::from_context(&context))?;
    if runtime_plan.slurm.array.is_some() {
        bail!(
            "alloc does not support slurm.array; interactive allocations run one compose allocation"
        );
    }
    if runtime_plan.slurm.has_scheduler_dependency() {
        bail!("alloc does not support Slurm job dependencies");
    }
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let progress = ProgressReporter::new(!quiet);
    let cluster_profile = load_discovered_cluster_profile(&context)?;

    if !no_preflight {
        let mut preflight_opts =
            load::preflight_options(&context, true, skip_prepare, false, cluster_profile.clone());
        preflight_opts.sbatch_bin = context.binaries.salloc.value.clone();
        let report = progress.run_checked_result(
            "Running preflight checks",
            || {
                Ok::<_, anyhow::Error>(load::run_preflight_with_static(
                    &runtime_plan,
                    &preflight_opts,
                    false,
                ))
            },
            |report| report.has_errors(),
        )?;
        if !quiet || report.has_errors() {
            output::print_report("Preflight", &report, false);
        } else {
            crate::output::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new(
                    "preflight failed; fix the reported errors before opening an allocation",
                ),
            ));
        }
    } else {
        crate::output::diagnostics::emit_report_notices(
            &load::run_static_preflight(&runtime_plan, cluster_profile.as_ref(), false),
            !quiet,
        );
    }

    if !skip_prepare {
        let prepare_opts =
            load::prepare_options(&context, keep_failed_prep, force_rebuild, verbose);
        let prepare_progress =
            PrepareProgress::new(&runtime_plan, !quiet, prepare_opts.effective_verbose());
        let summary = prepare_progress.run("Preparing runtime artifacts", || {
            prepare_runtime_plan_with_reporter(&runtime_plan, &prepare_opts, &prepare_progress)
        })?;
        if !quiet {
            output::print_prepare_summary(&summary);
        }
    }

    let bootstrap = allocation_bootstrap_script(&context, &runtime_plan, &submit_dir);
    let mut args = Vec::new();
    push_slurm_salloc_options(&mut args, &runtime_plan.slurm);
    args.push("bash".to_string());
    args.push("-lc".to_string());
    args.push(bootstrap);
    args.push("hpc-compose-alloc".to_string());
    args.extend(command);

    if !quiet {
        println!(
            "opening Slurm allocation with {}",
            context.binaries.salloc.value
        );
    }
    let status = Command::new(&context.binaries.salloc.value)
        .args(&args)
        .current_dir(&submit_dir)
        .status()
        .with_context(|| format!("failed to execute '{}'", context.binaries.salloc.value))?;
    if !status.success() {
        if let Some(code) = status.code() {
            return Err(crate::exit::ExitCodeError(code).into());
        }
        bail!("salloc failed with status {status}");
    }
    Ok(())
}

/// Watch-view options for `run`, matching `up --watch-mode/--hold-on-exit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunWatchOptions {
    pub(crate) watch_mode: WatchMode,
    pub(crate) hold_on_exit: HoldOnExit,
}

impl RunWatchOptions {
    /// Resolves `run`'s watch flags. Unlike `up`, `run` defaults to line mode
    /// so a short command's output lands in the terminal scrollback. An
    /// explicit `--watch-mode` always wins; `--hold-on-exit` alone selects
    /// `auto`, since holding the final view only applies to the TUI.
    #[must_use]
    pub(crate) fn resolve(watch_mode: Option<WatchMode>, hold_on_exit: Option<HoldOnExit>) -> Self {
        let watch_mode = match (watch_mode, hold_on_exit) {
            (Some(mode), _) => mode,
            (None, Some(_)) => WatchMode::Auto,
            (None, None) => WatchMode::Line,
        };
        Self {
            watch_mode,
            hold_on_exit: hold_on_exit.unwrap_or(HoldOnExit::Failure),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_service(
    context: ResolvedContext,
    service_name: String,
    command: Vec<String>,
    wrap: Vec<String>,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    watch: RunWatchOptions,
    quiet: bool,
) -> Result<()> {
    let PrepareFlags {
        keep_failed_prep,
        skip_prepare,
        force_rebuild,
        no_preflight,
        verbose,
    } = flags;
    let file = context.compose_file.value.clone();
    let progress = ProgressReporter::new(!quiet);
    let active_allocation_job_id = active_allocation_job_id();
    let mut runtime_plan = load::load_runtime_plan(
        load::LoadRequest::from_context(&context).with_wrap_overrides(&wrap)?,
    )?;
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let Some(mut service) = runtime_plan
        .ordered_services
        .iter()
        .find(|candidate| candidate.name == service_name)
        .cloned()
    else {
        let candidates = runtime_plan
            .ordered_services
            .iter()
            .map(|candidate| candidate.name.as_str())
            .collect::<Vec<_>>();
        bail!(
            "{}",
            crate::suggest::unknown_name_in(
                "service",
                &service_name,
                &file.display().to_string(),
                &candidates
            )
        );
    };
    service.depends_on.clear();
    service.execution = if let Some(wrap_argv) = &service.wrap {
        let mut wrapped = wrap_argv.clone();
        wrapped.extend(command);
        ExecutionSpec::Exec(wrapped)
    } else {
        ExecutionSpec::Exec(command)
    };
    runtime_plan.name = format!("{}-{}-run", runtime_plan.name, service_name);
    runtime_plan.slurm.resume = None;
    runtime_plan.ordered_services = vec![service];

    ensure_batch_submission_supported(&runtime_plan, true, false)?;

    let cluster_profile = load_discovered_cluster_profile(&context)?;

    if !no_preflight {
        let mut preflight_opts =
            load::preflight_options(&context, true, skip_prepare, false, cluster_profile.clone());
        if active_allocation_job_id.is_some() {
            preflight_opts.sbatch_bin = context.binaries.srun.value.clone();
        }
        let report = progress.run_checked_result(
            "Running preflight checks",
            || {
                Ok::<_, anyhow::Error>(load::run_preflight_with_static(
                    &runtime_plan,
                    &preflight_opts,
                    active_allocation_job_id.is_none(),
                ))
            },
            |report| report.has_errors(),
        )?;
        if !quiet || report.has_errors() {
            output::print_report("Preflight", &report, false);
        } else {
            crate::output::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new(
                    "preflight failed; fix the reported errors before running",
                ),
            ));
        }
    } else {
        crate::output::diagnostics::emit_report_notices(
            &load::run_static_preflight(
                &runtime_plan,
                cluster_profile.as_ref(),
                active_allocation_job_id.is_none(),
            ),
            !quiet,
        );
    }

    if !skip_prepare {
        let prepare_opts =
            load::prepare_options(&context, keep_failed_prep, force_rebuild, verbose);
        let prepare_progress =
            PrepareProgress::new(&runtime_plan, !quiet, prepare_opts.effective_verbose());
        let summary = prepare_progress.run("Preparing runtime artifacts", || {
            prepare_runtime_plan_with_reporter(&runtime_plan, &prepare_opts, &prepare_progress)
        })?;
        if !quiet {
            output::print_prepare_summary(&summary);
        }
    }

    let script = progress.run_result("Rendering run script", || {
        let target = if active_allocation_job_id.is_some() {
            RenderTarget::ActiveAllocation
        } else {
            RenderTarget::Sbatch
        };
        render_script_for_target(
            &runtime_plan,
            &RenderOptions {
                apptainer_bin: context.binaries.apptainer.value.clone(),
                singularity_bin: context.binaries.singularity.value.clone(),
                huggingface_cli_bin: context.huggingface_cli_bin.clone(),
                cluster_profile,
                runtime_root: Some(crate::tracked_paths::resolve_runtime_root(
                    &context.cwd,
                    runtime_plan.slurm.runtime_root.as_deref(),
                )),
                annotate: false,
            },
            target,
        )
    })?;
    let script_path = script_out.unwrap_or_else(|| default_run_script_path(&file, &service_name));
    let script_bytes = script.into_bytes();
    let script_sha256 = sha256_bytes(&script_bytes);
    crate::secure_io::write_atomic(&script_path, &script_bytes, true).with_context(|| {
        format!(
            "failed to write rendered script to {}",
            script_path.display()
        )
    })?;

    let record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Run,
        service_name: Some(service_name.clone()),
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: None,
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_submit_provenance(&context.cwd, &runtime_plan, &script_path),
        script_sha256: Some(script_sha256),
        cluster_profile: context.selected_profile.clone(),
        overlay_files: context.effective_compose_files()[1..].to_vec(),
        ..SubmissionRecordBuildOptions::default()
    };
    if let Some(job_id) = active_allocation_job_id.as_deref() {
        let record = build_submission_record_with_options(
            &file,
            &submit_dir,
            &script_path,
            &runtime_plan,
            job_id,
            &record_options,
        )?;
        write_submission_record_with_script_bytes(&record, Some(&script_bytes))
            .context("failed to persist tracking metadata for in-allocation run")?;
        print_tracked_submission(
            &context,
            &runtime_plan,
            &script_path,
            &record,
            "started in the active allocation",
            quiet,
        )?;
        let exec_script = record
            .archived_script_path
            .as_deref()
            .unwrap_or(&script_path);
        let status = Command::new("bash")
            .arg(exec_script)
            .current_dir(&submit_dir)
            .status()
            .with_context(|| format!("failed to execute '{}'", exec_script.display()))?;
        if !status.success() {
            if let Some(code) = status.code() {
                return Err(crate::exit::ExitCodeError(code).into());
            }
            bail!("in-allocation run failed with status {status}");
        }
        return Ok(());
    }

    let record = submission::submit(
        &context,
        submission::Request {
            file: &file,
            submit_dir: &submit_dir,
            script_path: &script_path,
            script_bytes: &script_bytes,
            runtime_plan: &runtime_plan,
            record_options: &record_options,
        },
        &progress,
    )?
    .into_tracked(quiet)?;
    print_tracked_submission(
        &context,
        &runtime_plan,
        &script_path,
        &record,
        "submitted",
        quiet,
    )?;
    output::finish_watch(
        &record,
        watch_with_fallback(
            &record,
            &SchedulerOptions {
                squeue_bin: context.binaries.squeue.value.clone(),
                sacct_bin: context.binaries.sacct.value.clone(),
            },
            Some(&service_name),
            100,
            watch.watch_mode,
            watch.hold_on_exit,
            watch_ui::WatchPrefs::from_context(&context),
        )?,
        &output::command_context_args(&context, &record.compose_file),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_ephemeral(
    context: ResolvedContext,
    image: String,
    command: Vec<String>,
    wrap: Vec<String>,
    resource_options: ResourceCliOptions,
    dataset: Option<PathBuf>,
    output: Option<PathBuf>,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    local: bool,
    watch: RunWatchOptions,
    quiet: bool,
) -> Result<()> {
    let PrepareFlags {
        keep_failed_prep,
        skip_prepare,
        force_rebuild,
        no_preflight,
        verbose,
    } = flags;
    if image.trim().is_empty() {
        bail!("run --image requires a non-empty image");
    }
    if command.is_empty() {
        bail!("run --image requires a command after --");
    }
    // The planner only normalizes mount/host paths lexically and never checks
    // that they exist, so validate the dataset path here before any rendering
    // or submission. `run` only prepares and submits locally-built scripts; it
    // never opens a connection or copies the dataset itself.
    if let Some(dataset) = dataset.as_deref() {
        let raw = dataset.to_string_lossy();
        if raw.trim().is_empty() {
            bail!("run --dataset requires a non-empty path");
        }
        // Path-based only: reject remote/registry schemes such as `hf://`.
        if let Some((scheme, _)) = raw.split_once("://") {
            bail!(
                "run --dataset must be a filesystem path, not a '{scheme}://' URL; copy the dataset onto the shared filesystem first"
            );
        }
        match dataset.try_exists() {
            Ok(true) => {}
            Ok(false) => bail!("run --dataset path does not exist: {}", dataset.display()),
            Err(err) => bail!(
                "run --dataset path {} could not be accessed: {err}",
                dataset.display()
            ),
        }
    }
    if let Some(output) = output.as_deref()
        && output.as_os_str().is_empty()
    {
        bail!("run --output requires a non-empty directory");
    }
    let file = context.cwd.join("hpc-compose-run.yaml");
    let progress = ProgressReporter::new(!quiet);
    let wrap_overrides = load::parse_wrap_overrides(&wrap)?;
    let mut resolved_wrap: Option<Vec<String>> = None;
    for entry in wrap_overrides {
        if let Some(svc) = entry.service.as_deref()
            && svc != "run"
        {
            bail!(
                "run --image has only one ephemeral service ('run'); unknown --wrap service '{svc}'"
            );
        }
        resolved_wrap = Some(entry.argv);
    }
    let runtime_plan = build_ephemeral_runtime_plan(
        &context,
        image,
        command,
        resolved_wrap,
        &resource_options,
        dataset.as_deref(),
        output.as_deref(),
    )?;
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;

    if local {
        ensure_local_submit_supported(&runtime_plan)?;
        warn_local_ignored_scheduler_settings(&runtime_plan);
    } else {
        ensure_batch_submission_supported(&runtime_plan, true, false)?;
    }

    let cluster_profile = if local {
        None
    } else {
        load_discovered_cluster_profile(&context)?
    };

    if !no_preflight {
        let preflight_opts = load::preflight_options(
            &context,
            !local,
            skip_prepare,
            false,
            cluster_profile.clone(),
        );
        let report = progress.run_checked_result(
            "Running preflight checks",
            || Ok::<_, anyhow::Error>(load::run_preflight_checks(&runtime_plan, &preflight_opts)),
            |report| report.has_errors(),
        )?;
        if !quiet || report.has_errors() {
            output::print_report("Preflight", &report, false);
        } else {
            crate::output::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new(
                    "preflight failed; fix the reported errors before running",
                ),
            ));
        }
    } else {
        crate::output::diagnostics::emit_report_notices(
            &load::run_static_preflight(&runtime_plan, cluster_profile.as_ref(), !local),
            !quiet,
        );
    }

    if !skip_prepare {
        let prepare_opts =
            load::prepare_options(&context, keep_failed_prep, force_rebuild, verbose);
        let prepare_progress =
            PrepareProgress::new(&runtime_plan, !quiet, prepare_opts.effective_verbose());
        let summary = prepare_progress.run("Preparing runtime artifacts", || {
            prepare_runtime_plan_with_reporter(&runtime_plan, &prepare_opts, &prepare_progress)
        })?;
        if !quiet {
            output::print_prepare_summary(&summary);
        }
    }

    let local_job_id = local.then(generate_local_job_id);
    let script = progress.run_result("Rendering run script", || {
        if let Some(job_id) = local_job_id.as_deref() {
            render_local_script_with_options(
                &runtime_plan,
                job_id,
                &context.binaries.enroot.value,
                &local_render_options(&context, &runtime_plan, false),
            )
        } else {
            render_script_with_options(
                &runtime_plan,
                &RenderOptions {
                    apptainer_bin: context.binaries.apptainer.value.clone(),
                    singularity_bin: context.binaries.singularity.value.clone(),
                    huggingface_cli_bin: context.huggingface_cli_bin.clone(),
                    cluster_profile,
                    runtime_root: Some(crate::tracked_paths::resolve_runtime_root(
                        &context.cwd,
                        runtime_plan.slurm.runtime_root.as_deref(),
                    )),
                    annotate: false,
                },
            )
        }
    })?;
    let script_path =
        script_out.unwrap_or_else(|| default_ephemeral_run_script_path(&context.cwd, local));
    let script_bytes = script.into_bytes();
    let script_sha256 = sha256_bytes(&script_bytes);
    crate::secure_io::write_atomic(&script_path, &script_bytes, true).with_context(|| {
        format!(
            "failed to write rendered script to {}",
            script_path.display()
        )
    })?;

    let record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Run,
        service_name: Some("run".to_string()),
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: None,
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_submit_provenance(&context.cwd, &runtime_plan, &script_path),
        script_sha256: Some(script_sha256),
        ..SubmissionRecordBuildOptions::default()
    };

    if local {
        let record = build_submission_record_with_backend_and_options(
            &file,
            &submit_dir,
            &script_path,
            &runtime_plan,
            local_job_id
                .as_deref()
                .context("missing synthetic local job id")?,
            SubmissionBackend::Local,
            &record_options,
        )?;
        write_submission_record_with_script_bytes(&record, Some(&script_bytes))
            .context("failed to persist tracking metadata for local launch")?;
        let launch_script = record
            .archived_script_path
            .as_deref()
            .unwrap_or(&script_path);
        let supervisor_pid =
            match spawn_local_supervisor(&submit_dir, launch_script, &record.batch_log) {
                Ok(pid) => pid,
                Err(err) => {
                    rollback_local_tracking(&record, None);
                    return Err(err);
                }
            };
        if let Err(err) = write_local_runtime_state_stub(&record, &runtime_plan, supervisor_pid) {
            rollback_local_tracking(&record, Some(supervisor_pid));
            return Err(err);
        }
        print_tracked_submission(
            &context,
            &runtime_plan,
            &script_path,
            &record,
            "launched locally",
            quiet,
        )?;
        return output::finish_watch(
            &record,
            watch_with_fallback(
                &record,
                &SchedulerOptions {
                    squeue_bin: context.binaries.squeue.value.clone(),
                    sacct_bin: context.binaries.sacct.value.clone(),
                },
                Some("run"),
                100,
                watch.watch_mode,
                watch.hold_on_exit,
                watch_ui::WatchPrefs::from_context(&context),
            )?,
            &output::command_context_args(&context, &record.compose_file),
        );
    }

    let record = submission::submit(
        &context,
        submission::Request {
            file: &file,
            submit_dir: &submit_dir,
            script_path: &script_path,
            script_bytes: &script_bytes,
            runtime_plan: &runtime_plan,
            record_options: &record_options,
        },
        &progress,
    )?
    .into_tracked(quiet)?;
    print_tracked_submission(
        &context,
        &runtime_plan,
        &script_path,
        &record,
        "submitted",
        quiet,
    )?;
    output::finish_watch(
        &record,
        watch_with_fallback(
            &record,
            &SchedulerOptions {
                squeue_bin: context.binaries.squeue.value.clone(),
                sacct_bin: context.binaries.sacct.value.clone(),
            },
            Some("run"),
            100,
            watch.watch_mode,
            watch.hold_on_exit,
            watch_ui::WatchPrefs::from_context(&context),
        )?,
        &output::command_context_args(&context, &record.compose_file),
    )
}

pub(crate) fn shell(
    context: ResolvedContext,
    image: String,
    command_override: Vec<String>,
    resource_options: ResourceCliOptions,
) -> Result<()> {
    if image.trim().is_empty() {
        bail!("shell --image requires a non-empty image");
    }
    let env_map = parse_env_entries(&resource_options.env)?;
    let mut slurm = slurm_from_resource_options("hpc-compose-shell", &resource_options)?;
    apply_resource_profile_defaults(&mut slurm, &context.resource_profiles)?;
    slurm.validate()?;
    ensure_batch_submission_supported(
        &RuntimePlan {
            name: "hpc-compose-shell".to_string(),
            cache_dir: context.cache_dir.value.clone(),
            runtime: RuntimeConfig::default(),
            slurm: slurm.clone(),
            ordered_services: Vec::new(),
        },
        false,
        false,
    )?;

    let mut base_srun_args = Vec::new();
    push_slurm_srun_options(&mut base_srun_args, &slurm);
    let env_keys = env_map.keys().map(String::as_str).collect::<Vec<_>>();
    let args = crate::render::build_interactive_image_shell_args(
        base_srun_args,
        &image,
        &env_keys,
        &command_override,
    );

    let mut command = Command::new(&context.binaries.srun.value);
    command.args(&args);
    for (key, value) in env_map {
        command.env(key, value);
    }
    let status = command
        .status()
        .with_context(|| format!("failed to execute '{}'", context.binaries.srun.value))?;
    if !status.success() {
        if let Some(code) = status.code() {
            return Err(crate::exit::ExitCodeError(code).into());
        }
        bail!("srun failed with status {status}");
    }
    Ok(())
}

/// Launches an interactive sibling `srun --jobid=<id> --overlap --pty` step
/// alongside a tracked running service using its exact runtime image, mounts,
/// environment, working directory, and compute node.
pub(crate) fn shell_service(
    context: ResolvedContext,
    service_name: String,
    job_id: Option<String>,
    allow_drift: bool,
    command_override: Vec<String>,
    extra_env: Vec<String>,
) -> Result<()> {
    let record = resolve_tracked_record(&context, job_id.as_deref())?
        .with_context(|| tracked_job_hint(job_id.as_deref()))?;
    if record.backend == SubmissionBackend::Local {
        bail!(
            "shell --service requires a Slurm job allocation; job '{}' was launched with --local",
            record.job_id
        );
    }

    let tracked_context =
        super::debug::resolve_context_for_tracked_compose(&context, record.compose_files())?;
    let loaded = load::load_submission_inputs(load::LoadRequest::from_context(&tracked_context))?;
    let plan = loaded.runtime_plan;
    let Some(service) = plan
        .ordered_services
        .iter()
        .find(|candidate| candidate.name == service_name)
    else {
        let candidates = plan
            .ordered_services
            .iter()
            .map(|candidate| candidate.name.as_str())
            .collect::<Vec<_>>();
        bail!(
            "{}",
            crate::suggest::unknown_name_in(
                "service",
                &service_name,
                &record.compose_file.display().to_string(),
                &candidates
            )
        );
    };

    check_shell_service_config_drift(
        &record,
        &service_name,
        &loaded.effective_config,
        &tracked_context.diagnostic_secret_values(),
        allow_drift,
    )?;

    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    let snapshot = build_status_snapshot(
        &record.compose_file,
        Some(&record.job_id),
        &scheduler_options,
    )?;
    if snapshot.scheduler.terminal {
        bail!(
            "job {} is no longer running (state: {}); cannot launch a sibling shell step",
            record.job_id,
            snapshot.scheduler.state
        );
    }
    if JobState::parse(&snapshot.scheduler.state).is_queued() {
        bail!(
            "job {id} is still queued ({state}); a shell step needs a running allocation — try again once it is RUNNING (`hpc-compose status --job-id {id}`)",
            id = record.job_id,
            state = snapshot.scheduler.state
        );
    }

    let compute_node = snapshot
        .services
        .iter()
        .find(|row| row.service_name == service_name)
        .and_then(|row| row.nodelist.as_deref())
        .and_then(|nodes| {
            nodes
                .split([',', ' '])
                .find(|token| !token.trim().is_empty())
        })
        .map(str::to_string);

    let extra_env_map = parse_env_entries(&extra_env)?;
    let compose_dir = record
        .compose_file
        .parent()
        .unwrap_or_else(|| Path::new("."));
    let job_runtime_host_dir =
        hpc_compose::job::repository::active_job_runtime_dir_for_record(&record);
    let scratch_host_dir = plan
        .slurm
        .scratch
        .as_ref()
        .filter(|_| crate::runtime_plan::service_allows_configured_scratch(service))
        .map(|scratch| resolve_shell_scratch_mount(scratch, &record));
    let cluster_profile = load::load_discovered_cluster_profile(&context)?;
    let render_options = RenderOptions {
        apptainer_bin: context.binaries.apptainer.value.clone(),
        singularity_bin: context.binaries.singularity.value.clone(),
        huggingface_cli_bin: context.huggingface_cli_bin.clone(),
        cluster_profile,
        runtime_root: record.runtime_root.clone(),
        annotate: false,
    };
    let invocation = build_sibling_shell_step_args(&SiblingShellRequest {
        job_id: &record.job_id,
        compute_node: compute_node.as_deref(),
        service,
        runtime: &plan.runtime,
        compose_dir,
        job_runtime_host_dir: &job_runtime_host_dir,
        resume_host_dir: record.resume_dir.as_deref(),
        scratch_mount: scratch_host_dir
            .as_ref()
            .map(|(host, mount)| (host.as_path(), *mount)),
        attempt: snapshot.attempt,
        is_resume: snapshot.is_resume.unwrap_or_else(|| {
            record.resume_dir.as_deref().is_some_and(|dir| {
                dir.join(crate::tracked_paths::RESUME_METADATA_DIR_NAME)
                    .join(crate::tracked_paths::LATEST_RECORD_FILE_NAME)
                    .is_file()
            })
        }),
        options: &render_options,
        allocation_gpu_requested: plan.slurm.requests_gpu(),
        command: &command_override,
        extra_env: &extra_env_map,
    })?;

    let node_label = compute_node.as_deref().unwrap_or("allocation node");
    eprintln!(
        "launching interactive sibling srun step alongside service '{service_name}' on {node_label} (job {}; does not attach to the live process namespace)",
        record.job_id
    );

    let mut command = Command::new(&context.binaries.srun.value);
    command.args(&invocation.args);
    for (key, value) in &invocation.env {
        command.env(key, value);
    }
    let status = command
        .status()
        .with_context(|| format!("failed to execute '{}'", context.binaries.srun.value))?;
    if !status.success() {
        if let Some(code) = status.code() {
            return Err(crate::exit::ExitCodeError(code).into());
        }
        bail!("srun failed with status {status}");
    }
    Ok(())
}

fn is_structural_shell_drift_path(path: &str, service_name: &str) -> bool {
    if matches!(
        path,
        "runtime"
            | "x-runtime"
            | "x-runtime.backend"
            | "slurm.cache_dir"
            | "slurm.scratch"
            | "x-slurm.cache_dir"
            | "x-slurm.scratch"
    ) || path.starts_with("runtime.")
        || path.starts_with("x-runtime.")
        || path.starts_with("slurm.scratch.")
        || path.starts_with("x-slurm.scratch.")
    {
        return true;
    }
    let service_prefix = format!("services.{service_name}");
    if path == service_prefix {
        return true;
    }
    let Some(rest) = path.strip_prefix(&format!("{service_prefix}.")) else {
        return false;
    };
    matches!(
        rest,
        "image" | "volumes" | "working_dir" | "prepare" | "x-runtime" | "x-enroot"
    ) || rest.starts_with("volumes[")
        || rest.starts_with("volumes.")
        || rest.starts_with("prepare.")
        || rest.starts_with("x-runtime.")
        || rest.starts_with("x-enroot.")
}

fn check_shell_service_config_drift(
    record: &hpc_compose::job::repository::SubmissionRecord,
    service_name: &str,
    effective_config: &hpc_compose::spec::EffectiveComposeConfig,
    secret_values: &std::collections::BTreeSet<String>,
    allow_drift: bool,
) -> Result<()> {
    let Some(snapshot_yaml) = record.config_snapshot_yaml.as_deref() else {
        eprintln!(
            "note: job {} predates config snapshots; cannot verify local spec drift before launching sibling shell",
            record.job_id
        );
        return Ok(());
    };
    let current_yaml =
        crate::job::repository::effective_config_snapshot_yaml(effective_config, secret_values)?;
    let report = hpc_compose::job::diagnosis::build_spec_diff_report(
        &record.job_id,
        record.submitted_at,
        &record.compose_file,
        snapshot_yaml,
        &current_yaml,
    )?;
    if !report.has_changes() {
        return Ok(());
    }
    let structural_paths: Vec<&str> = report
        .config_changes
        .iter()
        .map(|change| change.path.as_str())
        .filter(|path| is_structural_shell_drift_path(path, service_name))
        .collect();
    if !structural_paths.is_empty() {
        let joined = structural_paths.join(", ");
        if !allow_drift {
            return Err(crate::exit::UsageError::new(format!(
                "local spec drifted from submitted job {} on structural field(s) for service '{service_name}': {joined}; inspect with `hpc-compose diff --against-spec --job-id {}` or pass `--allow-drift` to launch the sibling shell anyway",
                record.job_id, record.job_id
            ))
            .into());
        }
        eprintln!(
            "warning: launching sibling shell with --allow-drift despite structural spec drift from job {} ({joined})",
            record.job_id
        );
        return Ok(());
    }
    let other_paths: Vec<&str> = report
        .config_changes
        .iter()
        .map(|change| change.path.as_str())
        .filter(|path| path.starts_with(&format!("services.{service_name}.")))
        .collect();
    if !other_paths.is_empty() {
        eprintln!(
            "warning: local spec for service '{service_name}' changed since job {} ({}); sibling shell uses current spec values",
            record.job_id,
            other_paths.join(", ")
        );
    }
    Ok(())
}

fn default_notebook_script_path(cwd: &Path, local: bool) -> PathBuf {
    if local {
        cwd.join("hpc-compose-notebook.local.sh")
    } else {
        cwd.join("hpc-compose-notebook.sbatch")
    }
}

/// Best-effort fully-qualified hostname of the current host, used as the SSH
/// jump host in the Jupyter tunnel hint and `reach`. Returns `None` when it
/// cannot be determined so the hint degrades to a placeholder.
pub(crate) fn current_hostname() -> Option<String> {
    if let Some(name) = env::var_os("HOSTNAME")
        && !name.is_empty()
        && name.to_string_lossy() != "127.0.0.1"
    {
        return Some(name.to_string_lossy().into_owned());
    }
    Command::new("hostname")
        .arg("-f")
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
}

/// Polls the notebook service log until *pattern* matches or *timeout* elapses.
///
/// Returns the full log text at match time so the caller can scrape the
/// connection URL. Reuses the same regex-on-log approach as
/// `readiness_util::wait_for_log`.
/// How often the readiness wait re-checks scheduler state, so a notebook job
/// that crashes before printing its URL fails fast instead of waiting for the
/// full readiness timeout.
const NOTEBOOK_SCHEDULER_CHECK_INTERVAL: Duration = Duration::from_secs(2);

/// Number of trailing log lines included when a notebook job ends early.
const NOTEBOOK_FAILURE_LOG_TAIL_LINES: usize = 20;

/// Most bytes read from the end of each log for a notebook failure report,
/// which also bounds how much of that log the error message can carry.
const NOTEBOOK_FAILURE_LOG_TAIL_BYTES: u64 = 8 * 1024;

/// Scheduler handle for the notebook readiness wait; `None` for `--local`,
/// whose supervisor is not visible to squeue/sacct.
struct NotebookSchedulerWatch<'a> {
    record: &'a SubmissionRecord,
    options: &'a SchedulerOptions,
    /// Quoted ` -f FILE [--settings-file ..] [--profile ..]` for follow-up hints.
    context_args: &'a str,
    /// Values redacted from log excerpts in a failure report.
    redacted_values: &'a BTreeSet<String>,
}

fn wait_for_notebook_log(
    log_path: &Path,
    pattern: &str,
    timeout: Duration,
    scheduler: Option<NotebookSchedulerWatch<'_>>,
) -> Result<String> {
    let regex = regex::Regex::new(pattern)
        .with_context(|| format!("notebook readiness pattern '{pattern}' is not a valid regex"))?;
    let started = Instant::now();
    let mut last_scheduler_check = Instant::now();
    loop {
        match fs::read_to_string(log_path) {
            Ok(content) if regex.is_match(&content) => return Ok(content),
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => bail!("failed to read notebook log {}: {err}", log_path.display()),
        }
        if let Some(watch) = scheduler.as_ref()
            && last_scheduler_check.elapsed() >= NOTEBOOK_SCHEDULER_CHECK_INTERVAL
        {
            last_scheduler_check = Instant::now();
            let status = probe_scheduler_status(&watch.record.job_id, watch.options);
            if status.terminal {
                return Err(notebook_job_ended_error(
                    watch.record,
                    &status,
                    log_path,
                    watch.redacted_values,
                ));
            }
        }
        if started.elapsed() >= timeout {
            let job_hint = scheduler
                .as_ref()
                .map(|watch| {
                    format!(
                        "; job {id} may still be running — stop it with `hpc-compose cancel{args} --job-id {id}`",
                        id = watch.record.job_id,
                        args = watch.context_args,
                    )
                })
                .unwrap_or_default();
            bail!(
                "notebook did not become ready within {}s; inspect the log at {} and the tracked job with `hpc-compose status`{job_hint}",
                timeout.as_secs(),
                log_path.display()
            );
        }
        thread::sleep(Duration::from_millis(500));
    }
}

/// The last [`NOTEBOOK_FAILURE_LOG_TAIL_LINES`] lines within the final
/// [`NOTEBOOK_FAILURE_LOG_TAIL_BYTES`] of a log, made safe to print: terminal
/// control sequences are stripped and `redacted_values` (the notebook token
/// and resolved secrets) are replaced. A line cut by the byte window is
/// dropped rather than shown partially, so a cut secret cannot leak a
/// fragment that no longer matches its redaction. Best effort: a missing or
/// unreadable log yields nothing.
fn notebook_failure_log_tail(path: &Path, redacted_values: &BTreeSet<String>) -> Vec<String> {
    let Ok(mut file) = fs::File::open(path) else {
        return Vec::new();
    };
    let Ok(len) = file.metadata().map(|metadata| metadata.len()) else {
        return Vec::new();
    };
    let start = len.saturating_sub(NOTEBOOK_FAILURE_LOG_TAIL_BYTES);
    let mut bytes = Vec::new();
    if file.seek(SeekFrom::Start(start)).is_err()
        || file
            .take(NOTEBOOK_FAILURE_LOG_TAIL_BYTES)
            .read_to_end(&mut bytes)
            .is_err()
    {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&bytes);
    let text = if start > 0 {
        text.split_once('\n').map_or("", |(_, rest)| rest)
    } else {
        &text
    };
    let lines = text.lines().collect::<Vec<_>>();
    lines[lines.len().saturating_sub(NOTEBOOK_FAILURE_LOG_TAIL_LINES)..]
        .iter()
        .map(|line| {
            crate::redaction::redact_freeform_string(
                &strip_terminal_controls(line),
                redacted_values,
                false,
            )
        })
        .collect()
}

/// Values a notebook failure report must never print: every resolved secret
/// plus the notebook's own access token.
fn notebook_redacted_values(context: &ResolvedContext, token: &str) -> BTreeSet<String> {
    let mut values = context.diagnostic_secret_values();
    if !token.is_empty() {
        values.insert(token.to_string());
    }
    values
}

/// Builds the error for a notebook job that reached a terminal scheduler state
/// (FAILED, CANCELLED, TIMEOUT, OUT_OF_MEMORY, or even COMPLETED) before its
/// server became ready, including the (bounded, sanitized, and redacted) tail
/// of the service and batch logs.
fn notebook_job_ended_error(
    record: &SubmissionRecord,
    status: &SchedulerStatus,
    log_path: &Path,
    redacted_values: &BTreeSet<String>,
) -> anyhow::Error {
    let mut message = format!(
        "notebook job {} ended with scheduler state {} before the server became ready",
        record.job_id, status.state
    );
    if let Some(detail) = status.detail.as_deref() {
        message.push_str(&format!(" ({detail})"));
    }
    for (label, path) in [
        ("notebook log", log_path),
        ("batch log", record.batch_log.as_path()),
    ] {
        // Best effort: an unreadable log must not mask the job failure itself.
        let tail = notebook_failure_log_tail(path, redacted_values);
        if !tail.is_empty() {
            message.push_str(&format!("\n{label} ({}):\n", path.display()));
            for line in tail {
                message.push_str(&format!("  {line}\n"));
            }
        }
    }
    message.push_str(&format!(
        "\ninspect with `hpc-compose logs -f {file} --job-id {id}` or `hpc-compose debug -f {file} --job-id {id}`",
        file = record.compose_file.display(),
        id = record.job_id,
    ));
    anyhow::anyhow!(message)
}

/// The `--format json` error for Ctrl-C during the notebook queue wait. It
/// replaces the human detach summary on stderr, so it names the job that
/// keeps its place in the queue and the exact reattach and cancel commands.
fn notebook_queue_wait_interrupted(
    job_id: &str,
    command_context: &str,
) -> crate::interrupt::InterruptedError {
    let target = format!(
        "{command_context} --job-id {}",
        crate::shell_quote::quote_if_needed_for_display(job_id)
    );
    crate::interrupt::InterruptedError::new(
        "queue wait",
        format!(
            "notebook job {job_id} keeps its place in the queue; reattach with `hpc-compose watch{target}` or stop it with `hpc-compose cancel{target}`"
        ),
    )
}

fn print_notebook_connection(connection: &NotebookConnection, context_args: &str, job_id: &str) {
    let [status, stop] = notebook_followup_commands(context_args, job_id);
    println!();
    for line in connection_lines(
        connection,
        &NotebookManageCommands {
            status: &status,
            stop: &stop,
        },
        &term::StyleContext::stdout(),
    ) {
        println!("{line}");
    }
}

fn first_nodelist_host(nodelist: &str) -> Option<String> {
    nodelist
        .split(|ch: char| ch == ',' || ch.is_ascii_whitespace())
        .find(|token| !token.is_empty())
        .map(str::to_string)
}

fn local_notebook_is_alive(state: Option<&ServiceRuntimeStateFile>) -> bool {
    let Some(state) = state else {
        return false;
    };
    if runtime_state_is_terminal(state) {
        return false;
    }
    let supervisor_alive = state
        .supervisor_pid
        .filter(|pid| *pid > 0)
        .is_some_and(pid_is_running);
    let service_alive = state.services.iter().any(|svc| {
        svc.service_name == "notebook"
            && svc
                .launcher_pid
                .filter(|pid| *pid > 0)
                .is_some_and(pid_is_running)
    });
    supervisor_alive || service_alive
}

fn local_notebook_has_ended(state: Option<&ServiceRuntimeStateFile>) -> bool {
    let Some(state) = state else {
        return false;
    };
    if runtime_state_is_terminal(state) {
        return true;
    }
    if let Some(pid) = state.supervisor_pid.filter(|pid| *pid > 0)
        && !pid_is_running(pid)
    {
        return true;
    }
    state.services.iter().any(|svc| {
        svc.service_name == "notebook"
            && svc.last_exit_code.is_some()
            && !svc
                .launcher_pid
                .filter(|pid| *pid > 0)
                .is_some_and(pid_is_running)
    })
}

fn notebook_runtime_ended_error(
    record: &SubmissionRecord,
    state: Option<&ServiceRuntimeStateFile>,
    log_path: &Path,
    redacted_values: &BTreeSet<String>,
) -> anyhow::Error {
    let detail = state
        .and_then(|s| s.job_status.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("EXITED");
    let mut message = format!(
        "notebook job {} ended ({detail}) before the server became ready",
        record.job_id
    );
    for (label, path) in [
        ("notebook log", log_path),
        ("batch log", record.batch_log.as_path()),
    ] {
        let tail = notebook_failure_log_tail(path, redacted_values);
        if !tail.is_empty() {
            message.push_str(&format!("\n{label} ({}):\n", path.display()));
            for line in tail {
                message.push_str(&format!("  {line}\n"));
            }
        }
    }
    message.push_str(&format!(
        "\ninspect with `hpc-compose logs -f {file} --job-id {id}` or `hpc-compose debug -f {file} --job-id {id}`",
        file = record.compose_file.display(),
        id = record.job_id,
    ));
    anyhow::anyhow!(message)
}

/// Waits for a TCP-probed notebook service (such as RStudio Server) to become
/// ready. Checks scheduler/process liveness before state or TCP probes, never
/// falls back to log-pattern matching (so errors like `rserver: command not
/// found` cannot spoof readiness), and requires a live tracked supervisor or
/// service before accepting a local `127.0.0.1:<port>` TCP connect.
fn wait_for_notebook_tcp_ready(
    record: &SubmissionRecord,
    log_path: &Path,
    port: u16,
    timeout: Duration,
    local: bool,
    redacted_values: &BTreeSet<String>,
    scheduler: Option<NotebookSchedulerWatch<'_>>,
) -> Result<String> {
    let started = Instant::now();
    let mut last_scheduler_check: Option<Instant> = None;
    loop {
        if let Some(watch) = scheduler.as_ref()
            && last_scheduler_check
                .is_none_or(|checked| checked.elapsed() >= NOTEBOOK_SCHEDULER_CHECK_INTERVAL)
        {
            last_scheduler_check = Some(Instant::now());
            let status = probe_scheduler_status(&watch.record.job_id, watch.options);
            if status.terminal {
                return Err(notebook_job_ended_error(
                    watch.record,
                    &status,
                    log_path,
                    watch.redacted_values,
                ));
            }
        }

        let state = load_runtime_state(record);
        if local {
            if local_notebook_has_ended(state.as_ref()) {
                return Err(notebook_runtime_ended_error(
                    record,
                    state.as_ref(),
                    log_path,
                    redacted_values,
                ));
            }
            if local_notebook_is_alive(state.as_ref()) {
                if state.as_ref().is_some_and(|s| {
                    s.services.iter().any(|svc| {
                        svc.service_name == "notebook"
                            && (svc.healthy == Some(true) || svc.ready_at.is_some())
                    })
                }) {
                    return Ok(fs::read_to_string(log_path).unwrap_or_default());
                }
                if port > 0 {
                    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
                    if TcpStream::connect_timeout(&addr, Duration::from_millis(250)).is_ok() {
                        let latest_state = load_runtime_state(record);
                        if local_notebook_is_alive(latest_state.as_ref()) {
                            return Ok(fs::read_to_string(log_path).unwrap_or_default());
                        }
                    }
                }
            }
        } else if let Some(state) = state.as_ref() {
            if runtime_state_is_terminal(state) {
                return Err(notebook_runtime_ended_error(
                    record,
                    Some(state),
                    log_path,
                    redacted_values,
                ));
            }
            if state.services.iter().any(|svc| {
                svc.service_name == "notebook"
                    && (svc.healthy == Some(true) || svc.ready_at.is_some())
            }) {
                return Ok(fs::read_to_string(log_path).unwrap_or_default());
            }
        }

        if started.elapsed() >= timeout {
            let job_hint = scheduler
                .as_ref()
                .map(|watch| {
                    format!(
                        "; job {id} may still be running — stop it with `hpc-compose cancel{args} --job-id {id}`",
                        id = watch.record.job_id,
                        args = watch.context_args,
                    )
                })
                .unwrap_or_default();
            bail!(
                "notebook did not become ready within {}s; inspect the log at {} and the tracked job with `hpc-compose status`{job_hint}",
                timeout.as_secs(),
                log_path.display()
            );
        }
        thread::sleep(Duration::from_millis(500));
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn notebook(
    context: ResolvedContext,
    nb_args: NotebookArgs,
    backend: RuntimeBackend,
    resource_options: ResourceCliOptions,
    script_out: Option<PathBuf>,
    ready_timeout: Duration,
    follow: bool,
    dry_run: bool,
    flags: PrepareFlags,
    local: bool,
    quiet: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let PrepareFlags {
        keep_failed_prep,
        skip_prepare,
        force_rebuild,
        no_preflight,
        verbose,
    } = flags;
    // JSON output emits a single document on stdout, so every human-readable
    // print on the submit path is gated on `!json_mode`. `--follow` streams a
    // live log view that cannot coexist with a single JSON document.
    let json_mode = matches!(output::resolve_output_format(format), OutputFormat::Json);
    if json_mode && follow {
        return Err(crate::exit::UsageError::new(
            "--format json is incompatible with --follow (which streams a live log view)",
        )
        .into());
    }
    let preset = preset_for(nb_args.kind);
    let image = resolve_image_for_backend(&nb_args, &preset, backend)?;
    let token = nb_args.token.clone().unwrap_or_else(generate_token);
    let redacted_values = notebook_redacted_values(&context, &token);
    let command = build_server_command(&nb_args, &token);
    let readiness = readiness_spec_for_args(&nb_args, &preset);
    let service = build_notebook_service_spec_with_token(
        &nb_args,
        image.as_deref(),
        command,
        readiness.clone(),
        Some(&token),
    );
    let job_name = format!("hpc-compose-notebook-{}", preset.kind.as_str());
    let runtime_plan = build_synthetic_service_plan_with_runtime(
        &context,
        &job_name,
        "notebook",
        service,
        &resource_options,
        None,
        RuntimeConfig {
            backend,
            ..RuntimeConfig::default()
        },
    )?;
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let file = context.cwd.join(format!("{job_name}.yaml"));

    if local {
        ensure_local_submit_supported(&runtime_plan)?;
        warn_local_ignored_scheduler_settings(&runtime_plan);
    } else {
        ensure_batch_submission_supported(&runtime_plan, false, local)?;
    }
    let cluster_profile = if local {
        None
    } else {
        load_discovered_cluster_profile(&context)?
    };

    let progress = ProgressReporter::new(!quiet && !json_mode);
    // --dry-run is a static preview: skip host probes and image preparation so
    // it works without a runtime backend or network access.
    if !dry_run && !no_preflight {
        let preflight_opts = load::preflight_options(
            &context,
            !local,
            skip_prepare,
            false,
            cluster_profile.clone(),
        );
        let report = progress.run_checked_result(
            "Running preflight checks",
            || Ok::<_, anyhow::Error>(load::run_preflight_checks(&runtime_plan, &preflight_opts)),
            |report| report.has_errors(),
        )?;
        if !json_mode && (!quiet || report.has_errors()) {
            output::print_report("Preflight", &report, false);
        } else {
            crate::output::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new(
                    "preflight failed; fix the reported errors before launching the notebook",
                ),
            ));
        }
    } else {
        crate::output::diagnostics::emit_report_notices(
            &load::run_static_preflight(&runtime_plan, cluster_profile.as_ref(), !local),
            !quiet,
        );
    }

    if !dry_run && !skip_prepare {
        let prepare_opts =
            load::prepare_options(&context, keep_failed_prep, force_rebuild, verbose);
        let prepare_progress = PrepareProgress::new(
            &runtime_plan,
            !quiet && !json_mode,
            prepare_opts.effective_verbose(),
        );
        let summary = prepare_progress.run("Preparing runtime artifacts", || {
            prepare_runtime_plan_with_reporter(&runtime_plan, &prepare_opts, &prepare_progress)
        })?;
        if !quiet && !json_mode {
            output::print_prepare_summary(&summary);
        }
    }

    let local_job_id = local.then(generate_local_job_id);
    let script = progress.run_result("Rendering notebook script", || {
        if let Some(job_id) = local_job_id.as_deref() {
            render_local_script_with_options(
                &runtime_plan,
                job_id,
                &context.binaries.enroot.value,
                &local_render_options(&context, &runtime_plan, false),
            )
        } else {
            render_script_with_options(
                &runtime_plan,
                &RenderOptions {
                    apptainer_bin: context.binaries.apptainer.value.clone(),
                    singularity_bin: context.binaries.singularity.value.clone(),
                    huggingface_cli_bin: context.huggingface_cli_bin.clone(),
                    cluster_profile,
                    runtime_root: Some(crate::tracked_paths::resolve_runtime_root(
                        &context.cwd,
                        runtime_plan.slurm.runtime_root.as_deref(),
                    )),
                    annotate: false,
                },
            )
        }
    })?;
    let script_path =
        script_out.unwrap_or_else(|| default_notebook_script_path(&context.cwd, local));
    let script_bytes = script.into_bytes();
    let script_sha256 = sha256_bytes(&script_bytes);
    crate::secure_io::write_atomic(&script_path, &script_bytes, true).with_context(|| {
        format!(
            "failed to write rendered script to {}",
            script_path.display()
        )
    })?;

    if dry_run {
        if json_mode {
            println!(
                "{}",
                crate::output::to_pretty_json(&NotebookDryRunOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    dry_run: true,
                    submitted: false,
                    kind: nb_args.kind.as_str().to_string(),
                    script_path,
                    cache_dir: runtime_plan.cache_dir,
                })
                .context("failed to serialize notebook dry-run output")?
            );
        } else {
            println!(
                "{}",
                term::styled_success(&format!(
                    "rendered notebook launcher: {}",
                    script_path.display()
                ))
            );
        }
        return Ok(());
    }

    let record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Notebook,
        service_name: Some("notebook".to_string()),
        // The notebook launcher contains the access token. Keep it confined
        // to the private script and the explicit connection handoff.
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: None,
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_submit_provenance(&context.cwd, &runtime_plan, &script_path),
        script_sha256: Some(script_sha256),
        ..SubmissionRecordBuildOptions::default()
    };

    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };

    // Submit -----------------------------------------------------------------
    let record = if local {
        let record = build_submission_record_with_backend_and_options(
            &file,
            &submit_dir,
            &script_path,
            &runtime_plan,
            local_job_id
                .as_deref()
                .context("missing synthetic local job id")?,
            SubmissionBackend::Local,
            &record_options,
        )?;
        write_submission_record_with_script_bytes(&record, Some(&script_bytes))
            .context("failed to persist tracking metadata for local notebook")?;
        let launch_script = record
            .archived_script_path
            .as_deref()
            .unwrap_or(&script_path);
        let supervisor_pid =
            match spawn_local_supervisor(&submit_dir, launch_script, &record.batch_log) {
                Ok(pid) => pid,
                Err(err) => {
                    rollback_local_tracking(&record, None);
                    return Err(err);
                }
            };
        if let Err(err) = write_local_runtime_state_stub(&record, &runtime_plan, supervisor_pid) {
            rollback_local_tracking(&record, Some(supervisor_pid));
            return Err(err);
        }
        record
    } else {
        let record = submission::submit(
            &context,
            submission::Request {
                file: &file,
                submit_dir: &submit_dir,
                script_path: &script_path,
                script_bytes: &script_bytes,
                runtime_plan: &runtime_plan,
                record_options: &record_options,
            },
            &progress,
        )?
        .into_tracked(quiet || json_mode)?;
        // Wait until the allocation is RUNNING before polling the log. Queue
        // progress goes to stderr and is silenced for --quiet/--format json so
        // stdout carries only the final JSON document.
        let start_status = {
            let _interrupt_guard = crate::interrupt::InterruptGuard::install();
            let queue_progress = QueueWaitProgress::new(!json_mode && !quiet, None);
            wait_for_job_start(&record, &scheduler_options, None, &queue_progress).map_err(
                |err| {
                    if err
                        .downcast_ref::<crate::interrupt::InterruptedError>()
                        .is_none()
                    {
                        return err;
                    }
                    let command_context =
                        output::command_context_args(&context, &record.compose_file);
                    if json_mode {
                        // stderr carries only NDJSON under --format json, so the
                        // reattach/cancel guidance rides in the final error
                        // object instead of a human detach summary.
                        notebook_queue_wait_interrupted(&record.job_id, &command_context).into()
                    } else {
                        output::print_detach_summary(
                            &record,
                            &queue_progress.last_state(),
                            &command_context,
                        );
                        crate::interrupt::InterruptedError::new("queue wait", "").into()
                    }
                },
            )?
        };
        if start_status.terminal {
            let log_path = record
                .service_logs
                .get("notebook")
                .cloned()
                .unwrap_or_else(|| record.batch_log.clone());
            return Err(notebook_job_ended_error(
                &record,
                &start_status,
                &log_path,
                &redacted_values,
            ));
        }
        record
    };

    if !json_mode {
        // The connection details printed below are the notebook's real result,
        // so the submission block stays visible even under --quiet.
        print_tracked_submission(
            &context,
            &runtime_plan,
            &script_path,
            &record,
            if local {
                "launched locally"
            } else {
                "submitted"
            },
            false,
        )?;
    }

    // Readiness gate --------------------------------------------------------
    let log_path = record
        .service_logs
        .get("notebook")
        .with_context(|| "tracked notebook service log path was not recorded")?;
    if !json_mode {
        println!(
            "{}",
            term::styled_dim(&format!(
                "waiting for notebook to become ready (timeout {}s)...",
                ready_timeout.as_secs()
            ))
        );
    }
    let context_args = output::command_context_args(&context, &file);
    let scheduler_watch = (!local).then_some(NotebookSchedulerWatch {
        record: &record,
        options: &scheduler_options,
        context_args: &context_args,
        redacted_values: &redacted_values,
    });
    let log_text = match &readiness {
        ReadinessSpec::Tcp { port, .. } => wait_for_notebook_tcp_ready(
            &record,
            log_path,
            *port,
            ready_timeout,
            local,
            &redacted_values,
            scheduler_watch,
        )?,
        _ => wait_for_notebook_log(
            log_path,
            preset.readiness_log_pattern,
            ready_timeout,
            scheduler_watch,
        )?,
    };

    let (compute_node, login_node) = if local {
        (None, None)
    } else {
        let snapshot = build_status_snapshot(&file, Some(&record.job_id), &scheduler_options)?;
        let compute = snapshot
            .services
            .iter()
            .find(|row| row.service_name == "notebook")
            .and_then(|row| row.nodelist.as_deref())
            .and_then(first_nodelist_host);
        // Configured login_host wins over the hostname guess; both may be None,
        // in which case the hint degrades to a <login-node> placeholder.
        (
            compute,
            context.login_host.clone().or_else(current_hostname),
        )
    };
    let connection = build_connection(
        &nb_args,
        &preset,
        &token,
        &log_text,
        compute_node.as_deref(),
        login_node.as_deref(),
        local,
    )?;
    if json_mode {
        let out = build_connection_output(
            &connection,
            compute_node.as_deref(),
            login_node.as_deref(),
            &record.job_id,
            &file,
        );
        println!("{}", crate::output::to_pretty_json(&out)?);
    } else {
        print_notebook_connection(&connection, &context_args, &record.job_id);
    }

    if follow {
        // Line mode keeps the connection steps above in the scrollback; the
        // alternate-screen TUI would hide them while the notebook runs.
        println!(
            "{} {}",
            term::StyleContext::stdout().muted("notebook:"),
            connection.url
        );
        return output::finish_watch(
            &record,
            watch_with_fallback(
                &record,
                &scheduler_options,
                Some("notebook"),
                100,
                WatchMode::Line,
                HoldOnExit::Failure,
                watch_ui::WatchPrefs::from_context(&context),
            )?,
            &output::command_context_args(&context, &record.compose_file),
        );
    }
    Ok(())
}

fn resolve_shell_scratch_mount<'a>(
    scratch: &'a hpc_compose::spec::ScratchConfig,
    record: &SubmissionRecord,
) -> (PathBuf, &'a str) {
    let expanded = scratch.base.replace("${SLURM_JOB_ID}", &record.job_id);
    let base = crate::path_util::absolute_path(Path::new(&expanded), &record.submit_dir);
    (base.join(&record.job_id), scratch.mount.as_str())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::net::Ipv4Addr;
    use std::path::PathBuf;
    use std::time::Duration;

    use hpc_compose::cli::{HoldOnExit, WatchMode};
    use hpc_compose::job::{
        observations::{SchedulerOptions, SchedulerStatus},
        repository::{SchedulerSource, SubmissionBackend},
    };

    use super::{
        NOTEBOOK_FAILURE_LOG_TAIL_BYTES, NOTEBOOK_FAILURE_LOG_TAIL_LINES, NotebookDryRunOutput,
        NotebookSchedulerWatch, PrepareFlags, ResourceCliOptions, RunWatchOptions,
        ServiceRuntimeStateFile, SubmissionRecord, SubmissionRecordBuildOptions,
        build_submission_record_with_backend_and_options, build_submission_record_with_options,
        check_shell_service_config_drift, default_notebook_script_path, first_nodelist_host,
        is_structural_shell_drift_path, load, local_notebook_has_ended, local_notebook_is_alive,
        notebook_failure_log_tail, notebook_job_ended_error, notebook_queue_wait_interrupted,
        resolve_shell_scratch_mount, run_ephemeral, shell, shell_service, wait_for_notebook_log,
        wait_for_notebook_tcp_ready,
    };

    #[test]
    fn notebook_job_ended_error_redacts_sanitizes_and_bounds_log_tails() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path();
        let image = root.join("local.sqsh");
        fs::write(&image, "sqsh").expect("image");
        let compose = root.join("nb.yaml");
        fs::write(
            &compose,
            format!(
                "name: nb\nservices:\n  notebook:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
                image.display(),
                root.join("cache").display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("nb.sbatch"),
            &plan,
            "4242",
            SubmissionBackend::Slurm,
        )
        .expect("record");

        let token = "0123456789abcdef0123456789abcdef";
        let secret = "hf-secret-value-123";
        let notebook_log = root.join("notebook.log");
        let mut log = (0..2_000)
            .map(|index| format!("filler line {index}\n"))
            .collect::<String>();
        log.push_str(&format!(
            "[I] Jupyter Server is running at http://node07:8888/lab?token={token}\n"
        ));
        log.push_str("\x1b]0;retitled\x07\x1b[2J\x1b[31mcleared screen\x1b[0m\n");
        log.push_str(&format!("HF_TOKEN={secret}\n"));
        log.push_str("Traceback: boom\n");
        fs::write(&notebook_log, log).expect("notebook log");
        // A huge line right before the last one: the byte window cuts it, so
        // it is dropped instead of shown partially.
        fs::create_dir_all(record.batch_log.parent().expect("batch dir")).expect("batch dir");
        fs::write(
            &record.batch_log,
            format!("{}\nlast batch line {token}\n", "z".repeat(100 * 1024)),
        )
        .expect("batch log");

        let status = SchedulerStatus {
            state: "FAILED".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: None,
        };
        let redacted = BTreeSet::from([token.to_string(), secret.to_string()]);
        let message =
            notebook_job_ended_error(&record, &status, &notebook_log, &redacted).to_string();

        assert!(
            message.starts_with(
                "notebook job 4242 ended with scheduler state FAILED before the server became ready"
            ),
            "{message}"
        );
        assert!(!message.contains(token), "{message}");
        assert!(!message.contains(secret), "{message}");
        assert!(message.contains("lab?token=<redacted>"), "{message}");
        assert!(message.contains("HF_TOKEN=<redacted>"), "{message}");
        assert!(message.contains("last batch line <redacted>"), "{message}");
        assert!(
            !message.chars().any(|ch| ch.is_control() && ch != '\n'),
            "terminal controls must be stripped: {message:?}"
        );
        assert!(message.contains("  cleared screen\n"), "{message}");
        assert!(message.contains("  Traceback: boom\n"), "{message}");
        assert!(!message.contains("zzzz"), "a cut line is never shown");
        let notebook_section = message.split("batch log").next().expect("notebook section");
        assert_eq!(
            notebook_section.matches("\n  ").count(),
            NOTEBOOK_FAILURE_LOG_TAIL_LINES
        );
        assert!(
            message.len() < 2 * NOTEBOOK_FAILURE_LOG_TAIL_BYTES as usize,
            "log excerpts are bounded: {} bytes",
            message.len()
        );
        assert!(message.contains("hpc-compose logs -f "), "{message}");
        assert!(message.contains("--job-id 4242"), "{message}");
    }

    #[test]
    fn notebook_queue_wait_interrupt_names_the_job_and_follow_ups() {
        let err = notebook_queue_wait_interrupted("4242", " -f 'nb.yaml'");
        assert_eq!(err.phase, "queue wait");
        assert_eq!(
            err.to_string(),
            "interrupted during queue wait; notebook job 4242 keeps its place in the queue; reattach with `hpc-compose watch -f 'nb.yaml' --job-id 4242` or stop it with `hpc-compose cancel -f 'nb.yaml' --job-id 4242`"
        );
    }

    #[test]
    fn run_watch_defaults_to_line_mode_unless_flags_ask_for_the_tui() {
        let resolve = RunWatchOptions::resolve;
        let options = |watch_mode, hold_on_exit| RunWatchOptions {
            watch_mode,
            hold_on_exit,
        };
        assert_eq!(
            resolve(None, None),
            options(WatchMode::Line, HoldOnExit::Failure)
        );
        // Holding the final view only exists in the TUI, so it implies auto.
        assert_eq!(
            resolve(None, Some(HoldOnExit::Always)),
            options(WatchMode::Auto, HoldOnExit::Always)
        );
        // An explicit mode always wins.
        for mode in [WatchMode::Auto, WatchMode::Tui, WatchMode::Line] {
            assert_eq!(
                resolve(Some(mode), None),
                options(mode, HoldOnExit::Failure)
            );
            assert_eq!(
                resolve(Some(mode), Some(HoldOnExit::Never)),
                options(mode, HoldOnExit::Never)
            );
        }
    }

    #[test]
    fn notebook_dry_run_output_preserves_exact_pretty_json_bytes() {
        let output = NotebookDryRunOutput {
            schema_version: 1,
            dry_run: true,
            submitted: false,
            kind: "jupyter".to_string(),
            script_path: PathBuf::from("scripts/notebook.sbatch"),
            cache_dir: PathBuf::from("cache"),
        };

        let actual =
            crate::output::to_pretty_json(&output).expect("serialize notebook dry-run fixture");
        let expected = r#"{
  "schema_version": 1,
  "dry_run": true,
  "submitted": false,
  "kind": "jupyter",
  "script_path": "scripts/notebook.sbatch",
  "cache_dir": "cache"
}"#;
        assert_eq!(actual, expected);
        assert!(!actual.ends_with('\n'));
    }

    #[test]
    fn resolve_shell_scratch_mount_anchors_relative_base_to_submit_dir() {
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmpdir = tempfile::Builder::new()
            .prefix("shell-scratch-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmpdir.path();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                concat!(
                    "name: shell-scratch\n",
                    "slurm:\n",
                    "  cache_dir: {}\n",
                    "services:\n",
                    "  app:\n",
                    "    image: alpine:3.20\n",
                    "    command: [echo, ok]\n",
                ),
                root.join("cache").display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let submit_dir = root.join("submitted-from");
        let record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            &submit_dir,
            &root.join("job.sbatch"),
            &plan,
            "7788",
            SubmissionBackend::Slurm,
        )
        .expect("record");

        let relative = hpc_compose::spec::ScratchConfig {
            scope: hpc_compose::spec::ScratchScope::default(),
            base: "./scratch/${SLURM_JOB_ID}".to_string(),
            mount: "/scratch".to_string(),
            cleanup: hpc_compose::spec::ScratchCleanupPolicy::default(),
        };
        let (rel_host, rel_mount) = resolve_shell_scratch_mount(&relative, &record);
        assert_eq!(rel_host, submit_dir.join("scratch/7788/7788"));
        assert_eq!(rel_mount, "/scratch");

        let absolute = hpc_compose::spec::ScratchConfig {
            scope: hpc_compose::spec::ScratchScope::default(),
            base: "/nvme/scratch".to_string(),
            mount: "/work".to_string(),
            cleanup: hpc_compose::spec::ScratchCleanupPolicy::default(),
        };
        let (abs_host, abs_mount) = resolve_shell_scratch_mount(&absolute, &record);
        assert_eq!(abs_host, PathBuf::from("/nvme/scratch/7788"));
        assert_eq!(abs_mount, "/work");
    }

    #[test]
    fn first_nodelist_host_splits_commas_and_whitespace() {
        assert_eq!(first_nodelist_host("n1 n2"), Some("n1".to_string()));
        assert_eq!(first_nodelist_host("n1,n2"), Some("n1".to_string()));
        assert_eq!(
            first_nodelist_host("  gpu01\tgpu02 "),
            Some("gpu01".to_string())
        );
        assert_eq!(first_nodelist_host("   "), None);
    }

    #[cfg(unix)]
    #[test]
    fn wait_for_notebook_tcp_ready_rejects_log_errors_and_dead_local_supervisors() {
        use std::net::TcpListener;
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: nb-tcp\nslurm:\n  cache_dir: {}\nservices:\n  notebook:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                root.join("cache").display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        // Case 1 (Slurm): log says `rserver: command not found` and Slurm reports FAILED.
        // Readiness must fail immediately instead of matching the log text.
        let slurm_record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("nb.sbatch"),
            &plan,
            "91001",
            SubmissionBackend::Slurm,
        )
        .expect("slurm record");
        let slurm_log = root.join("notebook-slurm.log");
        fs::write(&slurm_log, "sh: 1: rserver: command not found\n").expect("write log");
        let squeue_bin = root.join("fake-squeue");
        let sacct_bin = root.join("fake-sacct");
        fs::write(&squeue_bin, "#!/bin/sh\nexit 0\n").expect("squeue");
        fs::write(&sacct_bin, "#!/bin/sh\necho 'FAILED|0|0|None'\n").expect("sacct");
        for bin in [&squeue_bin, &sacct_bin] {
            fs::set_permissions(bin, PermissionsExt::from_mode(0o755)).expect("chmod");
        }
        let sched_opts = SchedulerOptions {
            squeue_bin: squeue_bin.display().to_string(),
            sacct_bin: sacct_bin.display().to_string(),
        };
        let redacted = BTreeSet::new();
        let err = wait_for_notebook_tcp_ready(
            &slurm_record,
            &slurm_log,
            8787,
            Duration::from_secs(5),
            false,
            &redacted,
            Some(NotebookSchedulerWatch {
                record: &slurm_record,
                options: &sched_opts,
                context_args: "",
                redacted_values: &redacted,
            }),
        )
        .expect_err("failed job with rserver error must not report ready");
        assert!(
            err.to_string()
                .contains("ended with scheduler state FAILED"),
            "{err:#}"
        );

        // Case 2 (--local): an unrelated listener occupies 127.0.0.1:<port>,
        // while the tracked local supervisor PID is already dead.
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind loopback");
        let port = listener.local_addr().expect("local addr").port();
        let local_record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("nb-local.sh"),
            &plan,
            "local-91002",
            SubmissionBackend::Local,
        )
        .expect("local record");
        let state_path = hpc_compose::job::repository::state_path_for_record(&local_record);
        fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir");
        fs::write(
            &state_path,
            serde_json::json!({
                "job_status": "RUNNING",
                "supervisor_pid": u32::MAX,
                "services": []
            })
            .to_string(),
        )
        .expect("write local state");
        let local_log = root.join("notebook-local.log");
        fs::write(&local_log, "rserver: command not found\n").expect("write local log");

        let local_err = wait_for_notebook_tcp_ready(
            &local_record,
            &local_log,
            port,
            Duration::from_secs(5),
            true,
            &redacted,
            None,
        )
        .expect_err("dead local supervisor must not accept an unrelated TCP listener");
        assert!(local_err.to_string().contains("ended"), "{local_err:#}");
        drop(listener);
    }

    #[test]
    fn is_structural_shell_drift_path_classifies_runtime_scratch_and_service_fields() {
        for path in [
            "runtime",
            "x-runtime",
            "x-runtime.backend",
            "runtime.apptainer.bin",
            "x-runtime.flags",
            "slurm.cache_dir",
            "slurm.scratch",
            "slurm.scratch.base",
            "x-slurm.cache_dir",
            "x-slurm.scratch",
            "x-slurm.scratch.mount",
            "services.trainer",
            "services.trainer.image",
            "services.trainer.volumes",
            "services.trainer.volumes[0]",
            "services.trainer.volumes.data",
            "services.trainer.working_dir",
            "services.trainer.prepare",
            "services.trainer.prepare.pip",
            "services.trainer.x-runtime",
            "services.trainer.x-runtime.backend",
            "services.trainer.x-enroot",
            "services.trainer.x-enroot.writable",
        ] {
            assert!(
                is_structural_shell_drift_path(path, "trainer"),
                "expected structural drift for {path}"
            );
        }

        for path in [
            "slurm.time",
            "slurm.partition",
            "services.other",
            "services.other.image",
            "services.trainer.command",
            "services.trainer.environment.FOO",
            "services.trainer.ports[0]",
        ] {
            assert!(
                !is_structural_shell_drift_path(path, "trainer"),
                "did not expect structural drift for {path}"
            );
        }
    }

    #[test]
    fn check_shell_service_config_drift_handles_missing_snapshot_nonstructural_and_structural_drift()
     {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path();
        let img1 = root.join("v1.sqsh");
        let img2 = root.join("v2.sqsh");
        fs::write(&img1, b"v1").expect("img1");
        fs::write(&img2, b"v2").expect("img2");
        let compose = root.join("compose.yaml");
        let write_spec = |image: &PathBuf, env_val: &str| {
            fs::write(
                &compose,
                format!(
                    "name: drift\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [sleep, '10']\n    environment:\n      MODE: {}\n",
                    root.join("cache").display(),
                    image.display(),
                    env_val
                ),
            )
            .expect("write compose");
        };

        write_spec(&img1, "a");
        let load_from_compose = || {
            let ctx = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
                cwd: root.to_path_buf(),
                profile: None,
                settings_file: None,
                compose_file_override: Some(compose.clone()),
                binary_overrides: Default::default(),
                huggingface_cli_bin: None,
            })
            .expect("resolve context");
            crate::commands::load::load_submission_inputs(
                crate::commands::load::LoadRequest::from_context(&ctx),
            )
            .expect("load submission inputs")
        };
        let loaded_v1 = load_from_compose();
        let mut record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("drift.sbatch"),
            &loaded_v1.runtime_plan,
            "8801",
            SubmissionBackend::Slurm,
        )
        .expect("record");
        let secrets = BTreeSet::new();

        // Missing snapshot gracefully warns and returns Ok.
        record.config_snapshot_yaml = None;
        check_shell_service_config_drift(
            &record,
            "app",
            &loaded_v1.effective_config,
            &secrets,
            false,
        )
        .expect("missing snapshot should succeed");

        // Matching snapshot returns Ok.
        record.config_snapshot_yaml = Some(
            crate::job::repository::effective_config_snapshot_yaml(
                &loaded_v1.effective_config,
                &secrets,
            )
            .expect("snapshot yaml"),
        );
        check_shell_service_config_drift(
            &record,
            "app",
            &loaded_v1.effective_config,
            &secrets,
            false,
        )
        .expect("unchanged spec should succeed");

        // Non-structural drift (env change) warns and still succeeds without --allow-drift.
        write_spec(&img1, "b");
        let loaded_env = load_from_compose();
        check_shell_service_config_drift(
            &record,
            "app",
            &loaded_env.effective_config,
            &secrets,
            false,
        )
        .expect("non-structural drift should succeed");

        // Structural drift (image change) fails with UsageError unless allow_drift is true.
        write_spec(&img2, "b");
        let loaded_img = load_from_compose();
        let err = check_shell_service_config_drift(
            &record,
            "app",
            &loaded_img.effective_config,
            &secrets,
            false,
        )
        .expect_err("structural drift should be refused");
        assert!(
            err.downcast_ref::<crate::exit::UsageError>().is_some(),
            "expected UsageError, got: {err:#}"
        );
        assert!(err.to_string().contains("services.app.image"), "{err:#}");
        assert!(err.to_string().contains("--allow-drift"), "{err:#}");

        check_shell_service_config_drift(
            &record,
            "app",
            &loaded_img.effective_config,
            &secrets,
            true,
        )
        .expect("structural drift should proceed with allow_drift=true");
    }

    #[test]
    fn notebook_failure_log_tail_handles_missing_redaction_and_truncation() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let missing = tmp.path().join("does-not-exist.log");
        assert!(notebook_failure_log_tail(&missing, &BTreeSet::new()).is_empty());

        let log_path = tmp.path().join("nb.log");
        let secret = "tok-super-secret-999";
        let mut content = String::new();
        // Exceed the 8 KiB tail window so the first cut line is dropped.
        content.push_str(&"X".repeat(NOTEBOOK_FAILURE_LOG_TAIL_BYTES as usize + 128));
        content.push('\n');
        content.push_str(&format!(
            "\x1b[31murl=http://node:8888/?token={secret}\x1b[0m\n"
        ));
        content.push_str("plain trailing line\n");
        fs::write(&log_path, content).expect("write log");

        let redacted = BTreeSet::from([secret.to_string()]);
        let tail = notebook_failure_log_tail(&log_path, &redacted);
        assert_eq!(
            tail,
            vec![
                "url=http://node:8888/?token=<redacted>".to_string(),
                "plain trailing line".to_string(),
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn wait_for_notebook_tcp_ready_succeeds_on_loopback_listener_and_times_out_immediately() {
        use std::net::TcpListener;

        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: nb-tcp-ok\nslurm:\n  cache_dir: {}\nservices:\n  notebook:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                root.join("cache").display()
            ),
        )
        .expect("compose");
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        // Local success via ephemeral loopback TcpListener while current PID is live supervisor.
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind loopback");
        let port = listener.local_addr().expect("local addr").port();
        let local_record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("nb-local.sh"),
            &plan,
            "local-91100",
            SubmissionBackend::Local,
        )
        .expect("local record");
        let state_path = hpc_compose::job::repository::state_path_for_record(&local_record);
        fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir");
        fs::write(
            &state_path,
            serde_json::json!({
                "job_status": "RUNNING",
                "supervisor_pid": std::process::id(),
                "services": []
            })
            .to_string(),
        )
        .expect("write local state");
        let local_log = root.join("local-nb.log");
        fs::write(&local_log, "rstudio listening\n").expect("write log");
        let redacted = BTreeSet::new();

        let body = wait_for_notebook_tcp_ready(
            &local_record,
            &local_log,
            port,
            Duration::from_secs(2),
            true,
            &redacted,
            None,
        )
        .expect("live supervisor + loopback listener should report ready");
        assert!(body.contains("rstudio listening"), "{body}");
        drop(listener);

        // Local immediate timeout when port is not listening (port = 0 skips TCP connect).
        let timeout_err = wait_for_notebook_tcp_ready(
            &local_record,
            &local_log,
            0,
            Duration::ZERO,
            true,
            &redacted,
            None,
        )
        .expect_err("zero timeout should fail immediately");
        assert!(
            timeout_err
                .to_string()
                .contains("notebook did not become ready within 0s"),
            "{timeout_err:#}"
        );

        // Slurm mode: healthy service in runtime state returns Ok; terminal state fails; zero timeout includes cancel hint.
        let slurm_record = hpc_compose::job::repository::build_submission_record_with_backend(
            &compose,
            root,
            &root.join("nb-slurm.sbatch"),
            &plan,
            "91101",
            SubmissionBackend::Slurm,
        )
        .expect("slurm record");
        let squeue_bin = root.join("fake-squeue");
        let sacct_bin = root.join("fake-sacct");
        crate::platform::write_test_script(&squeue_bin, "#!/bin/sh\necho '91101|RUNNING|None'\n");
        crate::platform::write_test_script(&sacct_bin, "#!/bin/sh\nexit 0\n");
        let sched_opts = SchedulerOptions {
            squeue_bin: squeue_bin.display().to_string(),
            sacct_bin: sacct_bin.display().to_string(),
        };
        let slurm_state_path = hpc_compose::job::repository::state_path_for_record(&slurm_record);
        fs::create_dir_all(slurm_state_path.parent().expect("state dir")).expect("mkdir");
        fs::write(
            &slurm_state_path,
            serde_json::json!({
                "job_status": "RUNNING",
                "services": [{ "service_name": "notebook", "healthy": true }]
            })
            .to_string(),
        )
        .expect("write slurm state");
        let slurm_ready = wait_for_notebook_tcp_ready(
            &slurm_record,
            &local_log,
            8787,
            Duration::from_secs(2),
            false,
            &redacted,
            Some(NotebookSchedulerWatch {
                record: &slurm_record,
                options: &sched_opts,
                context_args: " -f nb.yaml",
                redacted_values: &redacted,
            }),
        )
        .expect("healthy runtime state should report ready");
        assert!(slurm_ready.contains("rstudio listening"), "{slurm_ready}");

        // Slurm terminal runtime state fails cleanly even if squeue hasn't caught up.
        fs::write(
            &slurm_state_path,
            serde_json::json!({
                "job_status": "FAILED",
                "services": []
            })
            .to_string(),
        )
        .expect("write terminal slurm state");
        let slurm_term_err = wait_for_notebook_tcp_ready(
            &slurm_record,
            &local_log,
            8787,
            Duration::from_secs(2),
            false,
            &redacted,
            Some(NotebookSchedulerWatch {
                record: &slurm_record,
                options: &sched_opts,
                context_args: " -f nb.yaml",
                redacted_values: &redacted,
            }),
        )
        .expect_err("terminal runtime state must fail");
        assert!(
            slurm_term_err.to_string().contains("ended (FAILED)"),
            "{slurm_term_err:#}"
        );

        // Slurm zero timeout includes cancel hint.
        let _ = fs::remove_file(&slurm_state_path);
        let slurm_timeout_err = wait_for_notebook_tcp_ready(
            &slurm_record,
            &local_log,
            8787,
            Duration::ZERO,
            false,
            &redacted,
            Some(NotebookSchedulerWatch {
                record: &slurm_record,
                options: &sched_opts,
                context_args: " -f nb.yaml",
                redacted_values: &redacted,
            }),
        )
        .expect_err("zero timeout in slurm mode should fail");
        assert!(
            slurm_timeout_err
                .to_string()
                .contains("hpc-compose cancel -f nb.yaml --job-id 91101"),
            "{slurm_timeout_err:#}"
        );
    }

    #[test]
    fn wait_for_notebook_log_and_local_state_helpers_cover_match_timeout_and_liveness() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let log_path = tmp.path().join("jupyter.log");

        // Invalid regex returns context error.
        let bad_re = wait_for_notebook_log(&log_path, "[unclosed", Duration::ZERO, None)
            .expect_err("invalid regex");
        assert!(
            bad_re.to_string().contains("not a valid regex"),
            "{bad_re:#}"
        );

        // Immediate timeout on missing log.
        let timeout_err = wait_for_notebook_log(&log_path, "http://", Duration::ZERO, None)
            .expect_err("missing log zero timeout");
        assert!(
            timeout_err
                .to_string()
                .contains("notebook did not become ready within 0s"),
            "{timeout_err:#}"
        );

        // Immediate match returns full log content.
        fs::write(
            &log_path,
            "Jupyter Server is running at http://node01:8888/lab\n",
        )
        .expect("write log");
        let matched = wait_for_notebook_log(&log_path, "http://", Duration::from_secs(1), None)
            .expect("pattern match");
        assert!(matched.contains("http://node01:8888/lab"), "{matched}");

        // Default script paths and local liveness helpers.
        assert_eq!(
            default_notebook_script_path(tmp.path(), true),
            tmp.path().join("hpc-compose-notebook.local.sh")
        );
        assert_eq!(
            default_notebook_script_path(tmp.path(), false),
            tmp.path().join("hpc-compose-notebook.sbatch")
        );
        assert!(!local_notebook_is_alive(None));
        assert!(!local_notebook_has_ended(None));

        let exited_service_state: hpc_compose::job::observations::ServiceRuntimeStateFile =
            serde_json::from_value(serde_json::json!({
                "job_status": "RUNNING",
                "services": [{
                    "service_name": "notebook",
                    "launcher_pid": u32::MAX,
                    "last_exit_code": 1
                }]
            }))
            .expect("state json");
        assert!(!local_notebook_is_alive(Some(&exited_service_state)));
        assert!(local_notebook_has_ended(Some(&exited_service_state)));
    }

    #[test]
    fn notebook_wait_and_failure_helpers_cover_error_detail_and_healthy_branches() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();

        // Directory path fails read_to_string (non-NotFound error).
        let dir_as_log = root.join("log-dir");
        fs::create_dir_all(&dir_as_log).unwrap();
        assert!(
            wait_for_notebook_log(&dir_as_log, "ready", Duration::ZERO, None)
                .expect_err("dir log error")
                .to_string()
                .contains("failed to read notebook log")
        );

        // notebook_failure_log_tail: missing file and directory (unreadable bytes) both return empty.
        let redacted = BTreeSet::new();
        assert!(notebook_failure_log_tail(&root.join("missing.log"), &redacted).is_empty());
        assert!(notebook_failure_log_tail(&dir_as_log, &redacted).is_empty());

        // Existing non-matching log + scheduler watch zero timeout includes cancel hint.
        let non_matching_log = root.join("notebook.log");
        fs::write(&non_matching_log, "starting server...\n").unwrap();
        let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "notebook",
            "job_id": "92001",
            "submitted_at": 1,
            "compose_file": root.join("nb.yaml").display().to_string(),
            "submit_dir": root.display().to_string(),
            "script_path": root.join("nb.sbatch").display().to_string(),
            "cache_dir": root.join("cache").display().to_string(),
            "batch_log": root.join("slurm-92001.out").display().to_string(),
            "batch_log_managed": false,
            "service_logs": {
                "notebook": non_matching_log.display().to_string()
            }
        }))
        .unwrap();
        let sched_opts = SchedulerOptions {
            squeue_bin: "/definitely/missing-squeue".to_string(),
            sacct_bin: "/definitely/missing-sacct".to_string(),
        };
        let timeout_err = wait_for_notebook_log(
            &non_matching_log,
            "READY_TOKEN",
            Duration::ZERO,
            Some(NotebookSchedulerWatch {
                record: &record,
                options: &sched_opts,
                context_args: " -f nb.yaml",
                redacted_values: &redacted,
            }),
        )
        .expect_err("non-matching zero timeout");
        assert!(
            timeout_err
                .to_string()
                .contains("hpc-compose cancel -f nb.yaml --job-id 92001"),
            "{timeout_err:#}"
        );

        // notebook_job_ended_error includes optional scheduler detail.
        let status = SchedulerStatus {
            state: "OUT_OF_MEMORY".to_string(),
            source: hpc_compose::job::repository::SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: Some("oom-kill event".to_string()),
        };
        let ended_err = notebook_job_ended_error(&record, &status, &non_matching_log, &redacted);
        assert!(ended_err.to_string().contains("(oom-kill event)"));

        // Terminal runtime state marks local notebook not alive and ended.
        let terminal_state: ServiceRuntimeStateFile = serde_json::from_value(serde_json::json!({
            "job_status": "FAILED",
            "services": []
        }))
        .unwrap();
        assert!(!local_notebook_is_alive(Some(&terminal_state)));
        assert!(local_notebook_has_ended(Some(&terminal_state)));

        // Local TCP wait succeeds immediately when live supervisor + healthy service in state.json.
        let state_dir = root.join(".hpc-compose/92001");
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(
            state_dir.join("state.json"),
            serde_json::json!({
                "job_status": "RUNNING",
                "supervisor_pid": std::process::id(),
                "services": [{
                    "service_name": "notebook",
                    "healthy": true
                }]
            })
            .to_string(),
        )
        .unwrap();
        let local_ready = wait_for_notebook_tcp_ready(
            &record,
            &non_matching_log,
            8787,
            Duration::from_secs(1),
            true,
            &redacted,
            None,
        )
        .expect("local healthy state");
        assert!(local_ready.contains("starting server"));

        // Slurm TCP wait succeeds when healthy service in state.json.
        let slurm_ready = wait_for_notebook_tcp_ready(
            &record,
            &non_matching_log,
            8787,
            Duration::from_secs(1),
            false,
            &redacted,
            None,
        )
        .expect("slurm healthy state");
        assert!(slurm_ready.contains("starting server"));
    }

    #[test]
    fn run_ephemeral_and_shell_validation_cover_input_and_state_error_paths() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();
        let cache_dir = root.join("cache");
        fs::create_dir_all(&cache_dir).unwrap();
        let local_img = root.join("img.sqsh");
        fs::write(&local_img, "sqsh").unwrap();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: exec-unit\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [sleep, '60']\n",
                cache_dir.display(),
                local_img.display()
            ),
        )
        .unwrap();

        let make_ctx = |srun: String, squeue: String, sacct: String| {
            hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
                cwd: root.to_path_buf(),
                compose_file_override: Some(compose.clone()),
                binary_overrides: hpc_compose::context::BinaryOverrides {
                    srun: Some(srun),
                    squeue: Some(squeue),
                    sacct: Some(sacct),
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap()
        };

        let ctx = make_ctx(
            "/definitely/missing-srun".to_string(),
            "/definitely/missing-squeue".to_string(),
            "/definitely/missing-sacct".to_string(),
        );
        let default_watch = RunWatchOptions::resolve(None, None);
        let flags = PrepareFlags {
            keep_failed_prep: false,
            skip_prepare: true,
            force_rebuild: false,
            no_preflight: true,
            verbose: false,
        };

        // run_ephemeral input validation errors
        assert!(
            run_ephemeral(
                ctx.clone(),
                "alpine:3.20".into(),
                Vec::new(),
                Vec::new(),
                ResourceCliOptions::default(),
                None,
                None,
                None,
                flags,
                false,
                default_watch,
                true,
            )
            .expect_err("empty command")
            .to_string()
            .contains("requires a command after --")
        );
        assert!(
            run_ephemeral(
                ctx.clone(),
                "alpine:3.20".into(),
                vec!["echo".into()],
                Vec::new(),
                ResourceCliOptions::default(),
                Some(PathBuf::from("   ")),
                None,
                None,
                flags,
                false,
                default_watch,
                true,
            )
            .expect_err("blank dataset")
            .to_string()
            .contains("non-empty path")
        );
        assert!(
            run_ephemeral(
                ctx.clone(),
                "alpine:3.20".into(),
                vec!["echo".into()],
                Vec::new(),
                ResourceCliOptions::default(),
                Some(PathBuf::from("hf://org/ds")),
                None,
                None,
                flags,
                false,
                default_watch,
                true,
            )
            .expect_err("url dataset")
            .to_string()
            .contains("not a 'hf://' URL")
        );
        assert!(
            run_ephemeral(
                ctx.clone(),
                "alpine:3.20".into(),
                vec!["echo".into()],
                Vec::new(),
                ResourceCliOptions::default(),
                None,
                Some(PathBuf::new()),
                None,
                flags,
                false,
                default_watch,
                true,
            )
            .expect_err("empty output")
            .to_string()
            .contains("non-empty directory")
        );
        assert!(
            run_ephemeral(
                ctx.clone(),
                "alpine:3.20".into(),
                vec!["echo".into()],
                vec!["other=env".into()],
                ResourceCliOptions::default(),
                None,
                None,
                None,
                flags,
                false,
                default_watch,
                true,
            )
            .expect_err("unknown wrap service")
            .to_string()
            .contains("unknown --wrap service 'other'")
        );
        if cfg!(not(target_os = "linux")) {
            assert!(
                run_ephemeral(
                    ctx.clone(),
                    local_img.display().to_string(),
                    vec!["echo".into()],
                    vec!["run=env".into()],
                    ResourceCliOptions::default(),
                    None,
                    None,
                    None,
                    flags,
                    true,
                    default_watch,
                    true,
                )
                .expect_err("local on macOS")
                .to_string()
                .contains("only supported on Linux")
            );
        }

        // shell: command_override + missing srun_bin + failing srun_bin
        assert!(
            shell(
                ctx.clone(),
                "alpine:3.20".into(),
                vec!["echo".into(), "hi".into()],
                ResourceCliOptions::default(),
            )
            .expect_err("missing srun")
            .to_string()
            .contains("failed to execute")
        );

        let fail_srun = root.join("fail-srun");
        crate::platform::write_test_script(&fail_srun, "#!/bin/sh\nexit 7\n");
        let squeue_done = root.join("squeue-done");
        crate::platform::write_test_script(&squeue_done, "#!/bin/sh\nexit 0\n");
        let sacct_done = root.join("sacct-done");
        crate::platform::write_test_script(&sacct_done, "#!/bin/sh\necho COMPLETED\n");
        let ctx_fail = make_ctx(
            fail_srun.display().to_string(),
            squeue_done.display().to_string(),
            sacct_done.display().to_string(),
        );
        let shell_code_err = shell(
            ctx_fail.clone(),
            "alpine:3.20".into(),
            vec!["echo".into(), "hi".into()],
            ResourceCliOptions::default(),
        )
        .expect_err("srun exit 7");
        assert_eq!(crate::exit::exit_code_for(&shell_code_err), 7);

        // shell_service: missing tracked job
        assert!(
            shell_service(
                ctx_fail.clone(),
                "app".into(),
                Some("99999".into()),
                false,
                Vec::new(),
                Vec::new(),
            )
            .expect_err("missing job")
            .to_string()
            .contains("no tracked job '99999'")
        );

        // Seed a local-backend record -> shell_service rejects local backend
        let loaded =
            load::load_submission_inputs(load::LoadRequest::from_context(&ctx_fail)).unwrap();
        let local_rec = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("local.sh"),
            &loaded.runtime_plan,
            "local-1",
            SubmissionBackend::Local,
            &SubmissionRecordBuildOptions::default(),
        )
        .unwrap();
        hpc_compose::job::repository::write_submission_record(&local_rec).unwrap();
        assert!(
            shell_service(
                ctx_fail.clone(),
                "app".into(),
                Some("local-1".into()),
                false,
                Vec::new(),
                Vec::new(),
            )
            .expect_err("local backend rejected")
            .to_string()
            .contains("Slurm")
        );

        // Seed a Slurm record -> unknown service, terminal job, missing srun, failing srun
        let slurm_rec = build_submission_record_with_options(
            &compose,
            root,
            &root.join("job.sbatch"),
            &loaded.runtime_plan,
            "55600",
            &SubmissionRecordBuildOptions::default(),
        )
        .unwrap();
        hpc_compose::job::repository::write_submission_record(&slurm_rec).unwrap();

        assert!(
            shell_service(
                ctx_fail.clone(),
                "missing-svc".into(),
                Some("55600".into()),
                false,
                Vec::new(),
                Vec::new(),
            )
            .expect_err("unknown service")
            .to_string()
            .contains("missing-svc")
        );
        assert!(
            shell_service(
                ctx_fail.clone(),
                "app".into(),
                Some("55600".into()),
                false,
                Vec::new(),
                Vec::new(),
            )
            .expect_err("terminal job")
            .to_string()
            .contains("COMPLETED")
        );

        // Now mark squeue as RUNNING so shell_service proceeds to spawn srun -> test missing & failing srun
        let squeue_run = root.join("squeue-run");
        crate::platform::write_test_script(&squeue_run, "#!/bin/sh\necho RUNNING\n");
        let ctx_missing_srun = make_ctx(
            "/definitely/missing-srun".to_string(),
            squeue_run.display().to_string(),
            sacct_done.display().to_string(),
        );
        assert!(
            shell_service(
                ctx_missing_srun,
                "app".into(),
                Some("55600".into()),
                false,
                vec!["id".into()],
                Vec::new(),
            )
            .expect_err("missing srun in shell_service")
            .to_string()
            .contains("failed to execute")
        );

        let ctx_fail_srun = make_ctx(
            fail_srun.display().to_string(),
            squeue_run.display().to_string(),
            sacct_done.display().to_string(),
        );
        let svc_code_err = shell_service(
            ctx_fail_srun,
            "app".into(),
            Some("55600".into()),
            false,
            vec!["id".into()],
            Vec::new(),
        )
        .expect_err("failing srun in shell_service");
        assert_eq!(crate::exit::exit_code_for(&svc_code_err), 7);
    }
}
