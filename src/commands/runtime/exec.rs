use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{HoldOnExit, OutputFormat, WatchMode};
use hpc_compose::context::ResolvedContext;
#[cfg(test)]
use hpc_compose::job::repository::build_submission_record_with_backend_and_options;
use hpc_compose::job::{
    observations::{JobState, SchedulerOptions, build_status_snapshot},
    repository::{
        SubmissionBackend, SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
        build_submission_record_with_options, write_submission_record_with_script_bytes,
    },
};
use hpc_compose::planner::{ExecutionSpec, apply_resource_profile_defaults};
use hpc_compose::render::{
    RenderOptions, RenderTarget, SiblingShellRequest, build_sibling_shell_step_args,
};
use hpc_compose::runtime_plan::RuntimePlan;
use hpc_compose::spec::RuntimeConfig;

use super::common::{
    PrepareFlags, active_allocation_job_id, allocation_bootstrap_script,
    default_ephemeral_run_script_path, default_run_script_path, ensure_batch_submission_supported,
    ensure_not_interrupted, requested_walltime, resolve_tracked_record, tracked_cached_artifacts,
    tracked_job_hint, watch_with_fallback,
};
use super::local::{
    PreparedLocalLaunch, ensure_local_submit_supported, generate_local_job_id,
    print_tracked_submission, start_prepared_local_launch, warn_local_ignored_scheduler_settings,
};
use super::pipeline::{
    PreflightStageOptions, PrepareStageOptions, RenderScriptStageOptions, ScriptRenderMode,
    collect_and_attach_submit_provenance, render_submission_script, run_preflight_stage,
    run_prepare_stage,
};
use super::resources::{
    ResourceCliOptions, build_ephemeral_runtime_plan, parse_env_entries, push_slurm_salloc_options,
    push_slurm_srun_options, slurm_from_resource_options,
};
use super::submission;
use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::interrupt::InterruptGuard;
use crate::output;
use crate::progress::ProgressReporter;
use crate::watch_ui;

pub(crate) fn alloc(
    context: ResolvedContext,
    command: Vec<String>,
    flags: PrepareFlags,
    quiet: bool,
) -> Result<()> {
    let _interrupt_guard = InterruptGuard::install();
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

    run_preflight_stage(
        &context,
        &runtime_plan,
        PreflightStageOptions {
            require_slurm: true,
            skip_prepare: flags.skip_prepare,
            run_host_checks: !flags.no_preflight,
            check_sbatch: false,
            sbatch_bin_override: Some(&context.binaries.salloc.value),
            cluster_profile: cluster_profile.as_ref(),
            text_output: true,
            quiet,
            progress,
            failure_action: "before opening an allocation",
            check_interrupt: true,
        },
    )?;
    run_prepare_stage(
        &context,
        &runtime_plan,
        PrepareStageOptions {
            flags,
            enabled: true,
            text_output: true,
            quiet,
            step: None,
            check_interrupt: true,
        },
    )?;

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

/// Options for `hpc-compose run <SERVICE> -- <CMD>`.
#[derive(Debug, Clone)]
pub(crate) struct RunServiceOptions {
    pub(crate) service_name: String,
    pub(crate) command: Vec<String>,
    pub(crate) wrap: Vec<String>,
    pub(crate) script_out: Option<PathBuf>,
    pub(crate) flags: PrepareFlags,
    pub(crate) watch: RunWatchOptions,
    pub(crate) quiet: bool,
}

pub(crate) fn run_service(context: ResolvedContext, options: RunServiceOptions) -> Result<()> {
    let RunServiceOptions {
        service_name,
        command,
        wrap,
        script_out,
        flags,
        watch,
        quiet,
    } = options;
    let _interrupt_guard = InterruptGuard::install();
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

    run_preflight_stage(
        &context,
        &runtime_plan,
        PreflightStageOptions {
            require_slurm: true,
            skip_prepare: flags.skip_prepare,
            run_host_checks: !flags.no_preflight,
            check_sbatch: active_allocation_job_id.is_none(),
            sbatch_bin_override: active_allocation_job_id
                .is_some()
                .then_some(context.binaries.srun.value.as_str()),
            cluster_profile: cluster_profile.as_ref(),
            text_output: true,
            quiet,
            progress,
            failure_action: "before running",
            check_interrupt: true,
        },
    )?;

    let prepare_summary = run_prepare_stage(
        &context,
        &runtime_plan,
        PrepareStageOptions {
            flags,
            enabled: true,
            text_output: true,
            quiet,
            step: None,
            check_interrupt: true,
        },
    )?;

    let script_path = script_out.unwrap_or_else(|| default_run_script_path(&file, &service_name));
    let rendered = render_submission_script(
        &context,
        &runtime_plan,
        RenderScriptStageOptions {
            mode: ScriptRenderMode::Slurm {
                target: if active_allocation_job_id.is_some() {
                    RenderTarget::ActiveAllocation
                } else {
                    RenderTarget::Sbatch
                },
                cluster_profile: cluster_profile.as_ref(),
            },
            script_path,
            step_label: "Rendering run script",
            progress,
        },
    )?;
    let script_path = rendered.script_path;
    let script_bytes = rendered.script_bytes;

    let record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Run,
        service_name: Some(service_name.clone()),
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: None,
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_and_attach_submit_provenance(
            None,
            &context.cwd,
            &runtime_plan,
            &script_path,
            prepare_summary.as_ref(),
        ),
        script_sha256: Some(rendered.script_sha256),
        cluster_profile: context.selected_profile.clone(),
        overlay_files: context.effective_compose_files()[1..].to_vec(),
        ..SubmissionRecordBuildOptions::default()
    };
    ensure_not_interrupted("render")?;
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

/// Options for `hpc-compose run --image <IMG> -- <CMD>`.
#[derive(Debug, Clone)]
pub(crate) struct RunEphemeralOptions {
    pub(crate) image: String,
    pub(crate) command: Vec<String>,
    pub(crate) wrap: Vec<String>,
    pub(crate) resource_options: ResourceCliOptions,
    pub(crate) dataset: Option<PathBuf>,
    pub(crate) output: Option<PathBuf>,
    pub(crate) script_out: Option<PathBuf>,
    pub(crate) flags: PrepareFlags,
    pub(crate) local: bool,
    pub(crate) watch: RunWatchOptions,
    pub(crate) quiet: bool,
}

pub(crate) fn run_ephemeral(context: ResolvedContext, options: RunEphemeralOptions) -> Result<()> {
    let RunEphemeralOptions {
        image,
        command,
        wrap,
        resource_options,
        dataset,
        output,
        script_out,
        flags,
        local,
        watch,
        quiet,
    } = options;
    let _interrupt_guard = InterruptGuard::install();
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

    run_preflight_stage(
        &context,
        &runtime_plan,
        PreflightStageOptions {
            require_slurm: !local,
            skip_prepare: flags.skip_prepare,
            run_host_checks: !flags.no_preflight,
            check_sbatch: !local,
            sbatch_bin_override: None,
            cluster_profile: cluster_profile.as_ref(),
            text_output: true,
            quiet,
            progress,
            failure_action: "before running",
            check_interrupt: true,
        },
    )?;

    let prepare_summary = run_prepare_stage(
        &context,
        &runtime_plan,
        PrepareStageOptions {
            flags,
            enabled: true,
            text_output: true,
            quiet,
            step: None,
            check_interrupt: true,
        },
    )?;

    let local_job_id = local.then(generate_local_job_id);
    let script_path =
        script_out.unwrap_or_else(|| default_ephemeral_run_script_path(&context.cwd, local));
    let rendered = render_submission_script(
        &context,
        &runtime_plan,
        RenderScriptStageOptions {
            mode: match local_job_id.as_deref() {
                Some(job_id) => ScriptRenderMode::Local {
                    job_id,
                    dev_reload: false,
                },
                None => ScriptRenderMode::Slurm {
                    target: RenderTarget::Sbatch,
                    cluster_profile: cluster_profile.as_ref(),
                },
            },
            script_path,
            step_label: "Rendering run script",
            progress,
        },
    )?;
    let script_path = rendered.script_path;
    let script_bytes = rendered.script_bytes;

    let record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Run,
        service_name: Some("run".to_string()),
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: None,
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_and_attach_submit_provenance(
            None,
            &context.cwd,
            &runtime_plan,
            &script_path,
            prepare_summary.as_ref(),
        ),
        script_sha256: Some(rendered.script_sha256),
        ..SubmissionRecordBuildOptions::default()
    };
    ensure_not_interrupted("render")?;

    if local {
        let prepared = PreparedLocalLaunch {
            file,
            submit_dir,
            script_path,
            script_bytes,
            runtime_plan,
            record_options,
            output_format: OutputFormat::Text,
            local_job_id: local_job_id.context("missing synthetic local job id")?,
        };
        let outcome = start_prepared_local_launch(&prepared)?;
        print_tracked_submission(
            &context,
            &prepared.runtime_plan,
            &prepared.script_path,
            &outcome.record,
            "launched locally",
            quiet,
        )?;
        return output::finish_watch(
            &outcome.record,
            watch_with_fallback(
                &outcome.record,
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
            &output::command_context_args(&context, &outcome.record.compose_file),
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
        .filter(|path| {
            hpc_compose::job::diagnosis::is_structural_shell_drift_path(path, service_name)
        })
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
    use std::path::PathBuf;

    use hpc_compose::cli::{HoldOnExit, WatchMode};
    use hpc_compose::job::repository::SubmissionBackend;

    use super::{
        PrepareFlags, ResourceCliOptions, RunEphemeralOptions, RunWatchOptions,
        SubmissionRecordBuildOptions, build_submission_record_with_backend_and_options,
        build_submission_record_with_options, check_shell_service_config_drift, load,
        resolve_shell_scratch_mount, run_ephemeral, shell, shell_service,
    };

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
                hpc_compose::job::diagnosis::is_structural_shell_drift_path(path, "trainer"),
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
                !hpc_compose::job::diagnosis::is_structural_shell_drift_path(path, "trainer"),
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
        let ephemeral_opts = |command: Vec<String>| RunEphemeralOptions {
            image: "alpine:3.20".into(),
            command,
            wrap: Vec::new(),
            resource_options: ResourceCliOptions::default(),
            dataset: None,
            output: None,
            script_out: None,
            flags,
            local: false,
            watch: default_watch,
            quiet: true,
        };
        assert!(
            run_ephemeral(ctx.clone(), ephemeral_opts(Vec::new()))
                .expect_err("empty command")
                .to_string()
                .contains("requires a command after --")
        );
        assert!(
            run_ephemeral(
                ctx.clone(),
                RunEphemeralOptions {
                    dataset: Some(PathBuf::from("   ")),
                    ..ephemeral_opts(vec!["echo".into()])
                },
            )
            .expect_err("blank dataset")
            .to_string()
            .contains("non-empty path")
        );
        assert!(
            run_ephemeral(
                ctx.clone(),
                RunEphemeralOptions {
                    dataset: Some(PathBuf::from("hf://org/ds")),
                    ..ephemeral_opts(vec!["echo".into()])
                },
            )
            .expect_err("url dataset")
            .to_string()
            .contains("not a 'hf://' URL")
        );
        assert!(
            run_ephemeral(
                ctx.clone(),
                RunEphemeralOptions {
                    output: Some(PathBuf::new()),
                    ..ephemeral_opts(vec!["echo".into()])
                },
            )
            .expect_err("empty output")
            .to_string()
            .contains("non-empty directory")
        );
        assert!(
            run_ephemeral(
                ctx.clone(),
                RunEphemeralOptions {
                    wrap: vec!["other=env".into()],
                    ..ephemeral_opts(vec!["echo".into()])
                },
            )
            .expect_err("unknown wrap service")
            .to_string()
            .contains("unknown --wrap service 'other'")
        );
        if cfg!(not(target_os = "linux")) {
            assert!(
                run_ephemeral(
                    ctx.clone(),
                    RunEphemeralOptions {
                        image: local_img.display().to_string(),
                        wrap: vec!["run=env".into()],
                        local: true,
                        ..ephemeral_opts(vec!["echo".into()])
                    },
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
