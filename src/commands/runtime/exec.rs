//! Interactive allocation, ephemeral run, service execution, and shell entry
//! handlers (`alloc`, `run`, `exec`, `shell`).

use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::cli::{HoldOnExit, OutputFormat, WatchMode};
use crate::context::ResolvedContext;
#[cfg(test)]
use crate::job::repository::build_submission_record_with_backend_and_options;
use crate::job::{
    observations::{JobState, SchedulerOptions, build_status_snapshot},
    repository::{
        SubmissionBackend, SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
        build_submission_record_with_options, write_submission_record_with_script_bytes,
    },
};
use crate::planner::{ExecutionSpec, apply_resource_profile_defaults};
use crate::render::{
    RenderOptions, RenderTarget, SiblingShellRequest, build_sibling_shell_step_args,
};
use crate::runtime_plan::RuntimePlan;
use crate::spec::RuntimeConfig;
use anyhow::{Context, Result, bail};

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
    let job_runtime_host_dir = crate::job::repository::active_job_runtime_dir_for_record(&record);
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
    record: &crate::job::repository::SubmissionRecord,
    service_name: &str,
    effective_config: &crate::spec::EffectiveComposeConfig,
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
    let report = crate::job::diagnosis::build_spec_diff_report(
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
        .filter(|path| crate::job::diagnosis::is_structural_shell_drift_path(path, service_name))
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
    scratch: &'a crate::spec::ScratchConfig,
    record: &SubmissionRecord,
) -> (PathBuf, &'a str) {
    let expanded = scratch.base.replace("${SLURM_JOB_ID}", &record.job_id);
    let base = crate::path_util::absolute_path(Path::new(&expanded), &record.submit_dir);
    (base.join(&record.job_id), scratch.mount.as_str())
}

#[cfg(test)]
#[path = "exec_tests.rs"]
mod tests;
