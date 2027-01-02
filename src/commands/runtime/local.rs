//! Local container-engine execution helpers for `--local` runs.

use std::env;
use std::path::{Path, PathBuf};

use crate::cli::OutputFormat;
use crate::context::ResolvedContext;
use crate::job::repository::{
    SubmissionBackend, SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
    build_submission_record_with_backend_and_options, write_submission_record_with_script_bytes,
};
use crate::planner::ServicePlacementMode;
use crate::runtime_plan::RuntimePlan;
use anyhow::{Context, Result, bail};

use super::common::{
    PrepareFlags, ensure_batch_submission_supported, latest_record_path, requested_walltime,
    resolve_submission_lineage, tracked_cached_artifacts,
};
use super::pipeline::{
    PreflightStageOptions, PrepareStageOptions, RenderScriptStageOptions, ScriptRenderMode,
    collect_and_attach_submit_provenance, render_submission_script, run_preflight_stage,
    run_prepare_stage,
};
use crate::commands::load;
use crate::interrupt::InterruptGuard;
use crate::output;
use crate::progress::ProgressReporter;

#[cfg(test)]
pub(super) use super::pipeline::local_render_options;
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
        crate::spec::RuntimeBackend::Pyxis | crate::spec::RuntimeBackend::Apptainer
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
        crate::diagnostics::warn("--local ignores reservation-related slurm.submit_args");
    }
    if plan.slurm.reservation.is_some() {
        crate::diagnostics::warn("--local ignores slurm.reservation");
    }
    if plan.slurm.licenses.is_some() {
        crate::diagnostics::warn("--local ignores slurm.licenses");
    }
    if plan.slurm.error.is_some() {
        crate::diagnostics::warn(
            "--local ignores slurm.error and writes batch stderr into the local batch log",
        );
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

pub(super) struct LocalPrepareOptions<'a> {
    pub(super) script_out: Option<PathBuf>,
    pub(super) wrap: &'a [String],
    pub(super) flags: PrepareFlags,
    pub(super) output_format: OutputFormat,
    pub(super) quiet: bool,
    pub(super) dev_reload: bool,
}

pub(super) fn prepare_local_launch<F>(
    context: &ResolvedContext,
    options: LocalPrepareOptions<'_>,
    precheck: F,
) -> Result<PreparedLocalLaunch>
where
    F: FnOnce(&RuntimePlan) -> Result<()>,
{
    let LocalPrepareOptions {
        script_out,
        wrap,
        flags,
        output_format,
        quiet,
        dev_reload,
    } = options;
    let _interrupt_guard = InterruptGuard::install();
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

    run_preflight_stage(
        context,
        &runtime_plan,
        PreflightStageOptions {
            require_slurm: false,
            skip_prepare: flags.skip_prepare,
            run_host_checks: !flags.no_preflight,
            check_sbatch: false,
            sbatch_bin_override: None,
            cluster_profile: None,
            text_output: output_format == OutputFormat::Text,
            quiet,
            progress,
            failure_action: "before local launch",
            check_interrupt: true,
        },
    )?;
    let prepare_summary = run_prepare_stage(
        context,
        &runtime_plan,
        PrepareStageOptions {
            flags,
            enabled: true,
            text_output: output_format == OutputFormat::Text,
            quiet,
            step: None,
            check_interrupt: true,
        },
    )?;
    let local_job_id = generate_local_job_id();
    let rendered = render_submission_script(
        context,
        &runtime_plan,
        RenderScriptStageOptions {
            mode: ScriptRenderMode::Local {
                job_id: &local_job_id,
                dev_reload,
            },
            script_path,
            step_label: "Rendering local launcher script",
            progress,
        },
    )?;
    let record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Main,
        service_name: None,
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: Some(effective_config_yaml),
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance: collect_and_attach_submit_provenance(
            None,
            &context.cwd,
            &runtime_plan,
            &rendered.script_path,
            prepare_summary.as_ref(),
        ),
        script_sha256: Some(rendered.script_sha256),
        lineage: resolve_submission_lineage(
            &context.cwd,
            &file,
            runtime_plan.slurm.resume_dir().map(Path::new),
            None,
        )?,
        cluster_profile: context.selected_profile.clone(),
        overlay_files,
    };

    Ok(PreparedLocalLaunch {
        file,
        submit_dir,
        script_path: rendered.script_path,
        script_bytes: rendered.script_bytes,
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
#[path = "local_tests.rs"]
mod tests;
