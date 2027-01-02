use std::env;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use hpc_compose::cli::{HoldOnExit, OutputFormat, WatchMode};
use hpc_compose::context::ResolvedContext;

#[cfg(test)]
use hpc_compose::job::repository::{
    build_submission_record_with_backend, state_path_for_record, write_submission_record,
};
use hpc_compose::job::{
    observations::{SchedulerOptions, wait_for_job_start},
    repository::{
        SubmissionBackend, SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
        build_submission_record_with_backend_and_options, sha256_bytes,
        write_submission_record_with_script_bytes,
    },
};
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;
use hpc_compose::render::{
    RenderOptions, render_local_script_with_options, render_script_with_options,
};
use hpc_compose::runtime_plan::RuntimePlan;

use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::interrupt::{InterruptGuard, InterruptedError};
use crate::job::lifecycle::{UpInvocationLock, acquire_up_invocation_lock};
use crate::output;
use crate::progress::{
    PipelineStepper, PrepareProgress, ProgressReporter, QueueWaitProgress, StepIndex,
};
use crate::watch_ui;
use common::{
    attach_resolved_artifact_provenance, collect_submit_provenance_with_progress,
    ensure_batch_submission_supported, ensure_not_interrupted, latest_record_path,
    maybe_check_resume_diff, requested_walltime, resolve_submission_lineage,
    tracked_cached_artifacts, watch_with_fallback,
};
use local::{
    ensure_local_submit_supported, generate_local_job_id, local_render_options,
    print_tracked_submission, rollback_local_tracking, spawn_local_supervisor,
    warn_local_ignored_scheduler_settings, write_local_runtime_state_stub,
};
use submission::{PreparedSlurmSubmission, SlurmSubmitOutcome, submit_prepared_slurm_submission};

mod common;
pub(crate) mod notebook;
pub(crate) mod notebook_promote;
mod resources;
mod submission;

// Command-family submodules. Cross-cutting helpers live in `common` (leaf) and
// `submission` so children import sibling-directly with no facade back-edges.
pub(crate) mod debug;
mod dev;
pub(crate) mod exec;
mod inspect;
mod lifecycle;
mod local;
pub(crate) mod prompt;
pub(crate) mod pull;
pub(crate) mod reach;
mod remote;
#[cfg(test)]
mod remote_tests;
mod run_receipt;
mod secrets;
mod smoke_test;
mod tmux;

pub(crate) use crate::remote::{
    RemoteFollowupTarget, RemoteHostCaptureOutcome, apply_login_user,
    effective_remote_ssh_opts_for_context, resolve_remote_host, run_remote_host_command_capture,
    ssh_opts_string_with_extra,
};
pub(crate) use common::{DiffOutputFormat, JobsExportCliOptions, MetricsOverrides, PrepareFlags};
pub(crate) use debug::debug;
pub(crate) use dev::dev;
pub(crate) use exec::{
    RunWatchOptions, alloc, notebook, run_ephemeral, run_service, shell, shell_service,
};
pub(crate) use inspect::{
    LogsTmuxOptions, StatsRenderOptions, WatchCommandOptions, artifacts, artifacts_verify, diff,
    diff_against_spec, diff_matrix, events, logs, metrics_probe, ps, stats, status_with_offline,
    watch,
};
pub(crate) use lifecycle::{
    CancelMode, CancelTarget, JobsListOptions, JobsTrendsCliOptions, RestartCliOptions,
    TeardownOptions, build_clean_report, cancel, cancel_confirmation_action,
    cancel_confirmation_details, clean_confirmation_details, finish_clean, jobs_export,
    jobs_list_all_profiles, jobs_list_with_options, jobs_trends, restart,
};
pub(crate) use notebook::NotebookKind;
pub(crate) use pull::pull;
pub(crate) use reach::{ReachPorts, reach_with_options, remote_reach_with_options};
pub(crate) use remote::{
    FollowupAdjustments, RemoteUpOptions, WatchRemoteForwarding, maybe_remote_followup,
    print_comparison_input, remote_diff_against_spec, remote_followup, remote_followup_to,
    remote_jobs_export, remote_login, remote_logout, remote_status, remote_up,
};
pub(crate) use resources::ResourceCliOptions;
pub(crate) use run_receipt::EndOfRunReceipt;
pub(crate) use smoke_test::smoke_test;

#[cfg(test)]
use common::{
    active_allocation_job_id, attach_submit_source_snapshot, compare_submission_recency,
    default_ephemeral_run_script_path, diff_lines, legacy_snapshot_has_resume,
    previous_resume_main_submission,
};
#[cfg(test)]
use submission::prepare_slurm_submission;

/// Watch and end-of-run receipt preferences that travel together through
/// `up -> launch -> maybe_watch_slurm_submission`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WatchOptions {
    pub mode: WatchMode,
    pub hold_on_exit: HoldOnExit,
    pub queue_warn_after_seconds: Option<u64>,
    pub notify: hpc_compose::cli::TerminalNotificationMode,
    /// Do not print the run receipt after a watched run (`--no-receipt`).
    pub no_receipt: bool,
}

impl Default for WatchOptions {
    fn default() -> Self {
        Self {
            mode: WatchMode::Auto,
            hold_on_exit: HoldOnExit::Failure,
            queue_warn_after_seconds: None,
            notify: hpc_compose::cli::TerminalNotificationMode::Auto,
            no_receipt: false,
        }
    }
}

/// The toggles that drive the internal `launch` core. Bundling them into a
/// named struct keeps the constructor sites self-documenting instead of an
/// unlabeled positional-bool run.
#[derive(Debug, Clone, Default)]
pub(crate) struct LaunchOptions {
    pub watch: bool,
    pub watch_queue: bool,
    pub local: bool,
    pub allow_resume_changes: bool,
    pub resume_diff_only: bool,
    pub dry_run: bool,
    pub print_endpoints: bool,
    pub quiet: bool,
    pub yes: bool,
    /// Watch, queue-warning, notification, and end-of-run receipt preferences.
    pub watch_options: WatchOptions,
    pub parent_job: Option<String>,
    pub relation: hpc_compose::job::repository::LineageRelation,
    pub wrap: Vec<String>,
}

/// The options of the public `up` command. `up` forwards to
/// `launch` and inverts `detach` into `launch`'s `watch`; naming the fields
/// makes that inversion explicit at the constructor site.
#[derive(Debug, Clone, Default)]
pub(crate) struct UpOptions {
    pub local: bool,
    pub allow_resume_changes: bool,
    pub resume_diff_only: bool,
    pub dry_run: bool,
    pub detach: bool,
    pub watch_queue: bool,
    pub print_endpoints: bool,
    pub quiet: bool,
    pub yes: bool,
    /// Watch, queue-warning, notification, and end-of-run receipt preferences.
    pub watch: WatchOptions,
    pub parent_job: Option<String>,
    pub relation: hpc_compose::job::repository::LineageRelation,
    pub wrap: Vec<String>,
}

/// The numbered `up` pipeline, listing only the phases this invocation runs.
fn submission_stepper(
    enabled: bool,
    plan: &RuntimePlan,
    preflight: bool,
    prepare: bool,
    local: bool,
    watch: bool,
) -> PipelineStepper {
    let mut steps = Vec::new();
    if preflight {
        steps.push(("preflight", "preflight".to_string()));
    }
    if prepare {
        let label = match crate::progress::image_work_count(plan) {
            0 => "prepare".to_string(),
            1 => "prepare (1 image)".to_string(),
            images => format!("prepare ({images} images)"),
        };
        steps.push(("prepare", label));
    }
    steps.push(("render", "render".to_string()));
    steps.push((
        "submit",
        if local { "launch" } else { "submit" }.to_string(),
    ));
    if watch {
        steps.push(("watch", "watch".to_string()));
    }
    PipelineStepper::new(enabled, steps)
}

fn print_slurm_submit_outcome(
    context: &ResolvedContext,
    prepared: &PreparedSlurmSubmission,
    outcome: &SlurmSubmitOutcome,
    quiet: bool,
) -> Result<()> {
    match prepared.output_format {
        OutputFormat::Text => {
            // The parsed job id is the stdout result; raw sbatch chatter goes
            // to stderr so `job=$(hpc-compose up --detach --quiet)` works.
            output::echo_sbatch_stdout(&outcome.stdout, quiet);
            let record = outcome.tracked_submission.as_ref().map(|job| &job.record);
            let tracked_metadata_path = outcome
                .tracked_submission
                .as_ref()
                .and_then(|job| job.persisted.then(|| latest_record_path(&job.record)));
            match outcome.tracked_submission.as_ref() {
                Some(job) if job.persisted => {}
                Some(_) => hpc_compose::diagnostics::notice(
                    "tracking metadata could not be written, so later status/logs commands will not auto-discover this submission",
                ),
                None => hpc_compose::diagnostics::warn(
                    "sbatch output did not include a numeric Slurm job id, so status/logs/watch are not trackable for this submission",
                ),
            }
            let command_context = record
                .map(|record| output::command_context_args(context, &record.compose_file))
                .unwrap_or_default();
            output::print_submit_result(
                &output::SubmitResult {
                    plan: &prepared.runtime_plan,
                    script_path: &prepared.script_path,
                    record,
                    tracked_metadata_path: tracked_metadata_path.as_deref(),
                    verb: "submitted",
                    command_context: &command_context,
                },
                quiet,
            )
            .context("failed to write up output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&outcome.submit_output)
                    .context("failed to serialize up output")?
            );
        }
    }
    Ok(())
}

fn watch_slurm_submission(
    context: &ResolvedContext,
    outcome: &SlurmSubmitOutcome,
    watch_queue: bool,
    watch_options: &WatchOptions,
    emit_progress: bool,
    receipt: &run_receipt::EndOfRunReceiptOptions,
    watch_step: Option<StepIndex>,
) -> Result<()> {
    let Some(record) = outcome
        .tracked_submission
        .as_ref()
        .filter(|job| job.persisted)
        .map(|job| &job.record)
    else {
        hpc_compose::diagnostics::notice("skipping watch because the submission is not trackable");
        return Ok(());
    };
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    if watch_queue {
        let _interrupt_guard = InterruptGuard::install();
        let queue_progress = QueueWaitProgress::new(emit_progress, watch_step);
        let waited = wait_for_job_start(
            record,
            &scheduler_options,
            watch_options.queue_warn_after_seconds,
            &queue_progress,
        );
        if let Err(err) = waited {
            let state = queue_progress.last_state();
            drop(queue_progress);
            return Err(detach_after_interrupted_queue_wait(
                record,
                &state,
                &output::command_context_args(context, &record.compose_file),
                err,
            ));
        }
    }
    let mut watch_prefs = watch_ui::WatchPrefs::from_context(context);
    watch_prefs.notify = watch_options.notify;
    watch_prefs.assume_new_submission = true;
    run_receipt::finish_watch_with_receipt(
        context,
        record,
        watch_with_fallback(
            record,
            &scheduler_options,
            None,
            100,
            watch_options.mode,
            watch_options.hold_on_exit,
            watch_prefs,
        )?,
        receipt,
    )
}

/// After Ctrl-C during the queue wait, prints how to reattach to or cancel the
/// still-queued job (keeping the caller's `command_context` arguments) and
/// returns a concise interrupted error (exit 130). Any other queue-wait error
/// passes through unchanged.
fn detach_after_interrupted_queue_wait(
    record: &SubmissionRecord,
    state: &str,
    command_context: &str,
    err: anyhow::Error,
) -> anyhow::Error {
    if err.downcast_ref::<InterruptedError>().is_none() {
        return err;
    }
    output::print_detach_summary(record, state, command_context);
    InterruptedError::new("queue wait", "").into()
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn launch(
    context: ResolvedContext,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    mut options: LaunchOptions,
    queue_warn_after_seconds: Option<u64>,
    format: Option<OutputFormat>,
    watch_mode: WatchMode,
    hold_on_exit: HoldOnExit,
    metrics_overrides: MetricsOverrides,
) -> Result<()> {
    options.watch_options.queue_warn_after_seconds = queue_warn_after_seconds;
    options.watch_options.mode = watch_mode;
    options.watch_options.hold_on_exit = hold_on_exit;
    launch_with_options(
        context,
        script_out,
        flags,
        options,
        format,
        metrics_overrides,
    )
}

#[cfg(test)]
pub(crate) fn launch_with_options(
    context: ResolvedContext,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    options: LaunchOptions,
    format: Option<OutputFormat>,
    metrics_overrides: MetricsOverrides,
) -> Result<()> {
    launch_with_options_and_lock(
        context,
        script_out,
        flags,
        options,
        format,
        metrics_overrides,
        None,
    )
}

fn launch_with_options_and_lock(
    context: ResolvedContext,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    options: LaunchOptions,
    format: Option<OutputFormat>,
    metrics_overrides: MetricsOverrides,
    up_lock: Option<UpInvocationLock>,
) -> Result<()> {
    let PrepareFlags {
        keep_failed_prep,
        skip_prepare,
        force_rebuild,
        no_preflight,
        verbose,
    } = flags;
    let LaunchOptions {
        watch,
        watch_queue,
        local,
        allow_resume_changes,
        resume_diff_only,
        dry_run,
        print_endpoints,
        quiet,
        yes,
        watch_options,
        parent_job,
        relation,
        wrap,
    } = options;
    let file = context.compose_file.value.clone();
    let overlay_files = context.effective_compose_files()[1..].to_vec();
    let load::LoadedSubmission {
        effective_config,
        runtime_plan,
    } = load::load_submission_with_overrides(
        load::LoadRequest::from_context(&context).with_wrap_overrides(&wrap)?,
        |slurm| {
            metrics_overrides.apply(slurm);
        },
    )?;
    let effective_config_yaml = crate::job::repository::effective_config_snapshot_yaml(
        &effective_config,
        &context.diagnostic_secret_values(),
    )?;
    let submit_dir = env::current_dir().context("failed to determine submit working directory")?;
    let output_format = output::resolve_output_format(format);
    let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
    // Ctrl-C during a real submission unwinds cleanly (locks, staging files)
    // and exits 130 with guidance; a dry run has nothing to protect.
    let _interrupt_guard = (!dry_run).then(InterruptGuard::install);
    let backend = if local {
        SubmissionBackend::Local
    } else {
        SubmissionBackend::Slurm
    };
    let local_job_id = local.then(generate_local_job_id);

    if maybe_check_resume_diff(
        &file,
        runtime_plan.slurm.resume_dir().map(Path::new),
        &effective_config_yaml,
        allow_resume_changes,
        resume_diff_only,
        output_format,
    )? {
        return Ok(());
    }

    if !dry_run {
        ensure_batch_submission_supported(&runtime_plan, watch, local)?;
    } else if local {
        ensure_batch_submission_supported(&runtime_plan, false, true)?;
    }

    if local {
        ensure_local_submit_supported(&runtime_plan)?;
        warn_local_ignored_scheduler_settings(&runtime_plan);
    }
    if !local && !quiet {
        for advice in crate::job::diagnosis::submission_history_advice(
            &file,
            &runtime_plan,
            &effective_config_yaml,
        ) {
            hpc_compose::diagnostics::warn(&advice);
        }
    }

    // Warn (or confirm on an interactive TTY unless `--yes`) before running
    // preflight/prepare, writing the rendered script, or staging provenance so
    // declining leaves disk and cache untouched.
    if !dry_run && !local && !resume_diff_only {
        guard_against_active_duplicate_submission(&context, &file, output_format, quiet, yes)?;
    }

    let cluster_profile = if local {
        None
    } else {
        load_discovered_cluster_profile(&context)?
    };

    let stepper = submission_stepper(
        progress.enabled() && !dry_run,
        &runtime_plan,
        !dry_run && !no_preflight,
        !dry_run && !skip_prepare,
        local,
        watch,
    );
    stepper.print_overview();

    if !dry_run && !no_preflight {
        let preflight_opts = load::preflight_options(
            &context,
            !local,
            skip_prepare,
            false,
            cluster_profile.clone(),
        );
        let report = progress
            .with_step(stepper.step("preflight"))
            .run_checked_result(
                "Running preflight checks",
                || {
                    Ok::<_, anyhow::Error>(load::run_preflight_checks(
                        &runtime_plan,
                        &preflight_opts,
                    ))
                },
                |report| report.has_errors(),
            )?;
        if output_format == OutputFormat::Text && (!quiet || report.has_errors()) {
            output::print_report("Preflight", &report, false);
        } else {
            output::diagnostics::emit_report_notices(&report, !quiet);
        }
        if report.has_errors() {
            return Err(crate::exit::already_reported(
                crate::exit::EnvironmentError::new(
                    "preflight failed; fix the reported errors before submitting",
                ),
            ));
        }
        ensure_not_interrupted("preflight")?;
    } else {
        output::diagnostics::emit_report_notices(
            &load::run_static_preflight(&runtime_plan, cluster_profile.as_ref(), !local),
            !quiet,
        );
    }

    let mut prepare_summary = None;
    if !dry_run && !skip_prepare {
        let prepare_opts =
            load::prepare_options(&context, keep_failed_prep, force_rebuild, verbose);
        let prepare_progress = PrepareProgress::new_with_step(
            &runtime_plan,
            !quiet && output_format == OutputFormat::Text,
            stepper.step("prepare"),
            prepare_opts.effective_verbose(),
        );
        let summary = prepare_progress.run("Preparing runtime artifacts", || {
            prepare_runtime_plan_with_reporter(&runtime_plan, &prepare_opts, &prepare_progress)
        })?;
        drop(prepare_progress);
        if !quiet && output_format == OutputFormat::Text {
            output::print_prepare_summary(&summary);
        }
        prepare_summary = Some(summary);
        ensure_not_interrupted("prepare")?;
    }

    let script = progress.with_step(stepper.step("render")).run_result(
        "Rendering submission script",
        || {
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
        },
    )?;
    let script_path = script_out.unwrap_or_else(|| {
        if local {
            crate::path_util::default_local_script_path(&file)
        } else {
            crate::path_util::default_script_path(&file)
        }
    });
    let script_line_count = script.lines().count();
    let script_bytes = script.into_bytes();
    let script_sha256 = sha256_bytes(&script_bytes);
    crate::secure_io::write_atomic(&script_path, &script_bytes, true).with_context(|| {
        format!(
            "failed to write rendered script to {}",
            script_path.display()
        )
    })?;

    if dry_run {
        match output_format {
            OutputFormat::Text => {
                output::print_dry_run_result(
                    &runtime_plan,
                    &script_path,
                    Some(script_line_count),
                    local,
                    quiet,
                    output::diagnostics::verbose(),
                )
                .context("failed to write up output")?;
            }
            OutputFormat::Json => {
                let (endpoints, next_commands) = if print_endpoints {
                    (
                        output::build_submit_endpoints(&runtime_plan),
                        output::submit_next_commands(
                            None,
                            output::artifact_export_configured(&runtime_plan),
                            &output::command_context_args(&context, &file),
                        ),
                    )
                } else {
                    (Vec::new(), Vec::new())
                };
                println!(
                    "{}",
                    crate::output::to_pretty_json(&output::SubmitOutput {
                        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                        backend,
                        compose_file: file,
                        script_path,
                        cache_dir: runtime_plan.cache_dir,
                        dry_run: true,
                        launched: false,
                        submitted: false,
                        sbatch_stdout: None,
                        job_id: None,
                        tracking_persisted: false,
                        tracked_metadata_path: None,
                        endpoints,
                        next_commands,
                    })
                    .context("failed to serialize up output")?
                );
            }
        }
        return Ok(());
    }

    // Provenance snapshots stage source into the shared cache. A dry-run is a
    // render-only preview, so defer every tracking-only input until after its
    // early return and keep the preview free of provenance/cache side effects.
    let mut provenance = collect_submit_provenance_with_progress(
        progress.with_step(stepper.step("submit")),
        &context.cwd,
        &runtime_plan,
        &script_path,
    );
    if let Some(prov) = provenance.as_mut() {
        attach_resolved_artifact_provenance(prov, &runtime_plan, prepare_summary.as_ref());
    }
    let lineage = resolve_submission_lineage(
        &context.cwd,
        &file,
        runtime_plan.slurm.resume_dir().map(Path::new),
        parent_job.as_deref().map(|id| (id, relation)),
    )?;
    let record_options = SubmissionRecordBuildOptions {
        kind: SubmissionKind::Main,
        service_name: None,
        command_override: None,
        requested_walltime: requested_walltime(&runtime_plan),
        slurm_array: runtime_plan.slurm.array.clone(),
        config_snapshot_yaml: Some(effective_config_yaml.clone()),
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance,
        script_sha256: Some(script_sha256),
        lineage,
        cluster_profile: context.selected_profile.clone(),
        overlay_files,
    };
    ensure_not_interrupted("render")?;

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
        // Release the invocation lock once the local launch and tracking record
        // are durable so piping stdout or holding `watch` never leaks `.up.lock`.
        drop(up_lock);

        match output_format {
            OutputFormat::Text => {
                print_tracked_submission(
                    &context,
                    &runtime_plan,
                    &script_path,
                    &record,
                    "launched locally",
                    quiet,
                )?;
            }
            OutputFormat::Json => {
                let (endpoints, next_commands) = if print_endpoints {
                    (
                        output::build_submit_endpoints(&runtime_plan),
                        output::submit_next_commands(
                            Some(&record.job_id),
                            output::artifact_export_configured(&runtime_plan),
                            &output::command_context_args(&context, &file),
                        ),
                    )
                } else {
                    (Vec::new(), Vec::new())
                };
                println!(
                    "{}",
                    crate::output::to_pretty_json(&output::SubmitOutput {
                        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                        backend: SubmissionBackend::Local,
                        compose_file: file.clone(),
                        script_path: script_path.clone(),
                        cache_dir: runtime_plan.cache_dir.clone(),
                        dry_run: false,
                        launched: true,
                        submitted: false,
                        sbatch_stdout: None,
                        job_id: Some(record.job_id.clone()),
                        tracking_persisted: true,
                        tracked_metadata_path: Some(latest_record_path(&record)),
                        endpoints,
                        next_commands,
                    })
                    .context("failed to serialize up output")?
                );
            }
        }

        if watch {
            let mut watch_prefs = watch_ui::WatchPrefs::from_context(&context);
            watch_prefs.notify = watch_options.notify;
            watch_prefs.assume_new_submission = true;
            run_receipt::finish_watch_with_receipt(
                &context,
                &record,
                watch_with_fallback(
                    &record,
                    &SchedulerOptions {
                        squeue_bin: context.binaries.squeue.value.clone(),
                        sacct_bin: context.binaries.sacct.value.clone(),
                    },
                    None,
                    100,
                    watch_options.mode,
                    watch_options.hold_on_exit,
                    watch_prefs,
                )?,
                &run_receipt::EndOfRunReceiptOptions::for_up(quiet, watch_options.no_receipt),
            )?;
        }
        return Ok(());
    }

    let prepared = PreparedSlurmSubmission {
        file,
        submit_dir,
        script_path,
        script_bytes,
        runtime_plan,
        record_options,
        output_format,
    };
    let mut outcome = submit_prepared_slurm_submission(
        &context,
        &prepared,
        &progress.with_step(stepper.step("submit")),
    )?;
    // Release the invocation lock immediately after submission persistence so
    // piping stdout or entering `watch` never leaks or holds `.up.lock`.
    drop(up_lock);
    if print_endpoints {
        outcome.submit_output.endpoints = output::build_submit_endpoints(&prepared.runtime_plan);
        outcome.submit_output.next_commands = output::submit_next_commands(
            outcome.submit_output.job_id.as_deref(),
            output::artifact_export_configured(&prepared.runtime_plan),
            &output::command_context_args(&context, &prepared.file),
        );
    }
    print_slurm_submit_outcome(&context, &prepared, &outcome, quiet)?;
    if crate::interrupt::is_interrupted() {
        return Err(submission::interrupted_after_submit(
            &context,
            outcome.tracked_submission.as_ref(),
        )
        .into());
    }
    if !watch {
        return Ok(());
    }
    watch_slurm_submission(
        &context,
        &outcome,
        watch_queue,
        &watch_options,
        !quiet,
        &run_receipt::EndOfRunReceiptOptions::for_up(quiet, watch_options.no_receipt),
        stepper.step("watch"),
    )
}

/// Warns or prompts before submitting another Slurm job when the latest tracked
/// submission for `compose_file` is still active in Slurm.
fn guard_against_active_duplicate_submission(
    context: &ResolvedContext,
    compose_file: &Path,
    output_format: OutputFormat,
    quiet: bool,
    yes: bool,
) -> Result<()> {
    let interactive = io::stdin().is_terminal() && io::stderr().is_terminal();
    guard_against_active_duplicate_submission_with_prompt(
        context,
        compose_file,
        output_format,
        quiet,
        yes,
        interactive,
        |prompt| {
            eprint!("{prompt}");
            let _ = io::stderr().flush();
            let mut answer = String::new();
            io::stdin()
                .read_line(&mut answer)
                .context("failed to read duplicate-submission confirmation")?;
            let trimmed = answer.trim();
            Ok(trimmed.eq_ignore_ascii_case("y") || trimmed.eq_ignore_ascii_case("yes"))
        },
        hpc_compose::diagnostics::warn,
    )
}

#[allow(clippy::too_many_arguments)]
fn guard_against_active_duplicate_submission_with_prompt(
    context: &ResolvedContext,
    compose_file: &Path,
    output_format: OutputFormat,
    quiet: bool,
    yes: bool,
    interactive: bool,
    confirm: impl FnOnce(&str) -> Result<bool>,
    warn: impl FnOnce(String),
) -> Result<()> {
    let Some(latest) =
        hpc_compose::job::repository::load_submission_record_optional(compose_file, None)
    else {
        return Ok(());
    };
    if latest.backend != SubmissionBackend::Slurm {
        return Ok(());
    }
    // Always query Slurm rather than trusting local `state.json`: a requeued
    // job or job array can still be PENDING or RUNNING in Slurm after an
    // earlier attempt wrote a terminal local state file.
    let status = hpc_compose::job::observations::probe_scheduler_status(
        &latest.job_id,
        &SchedulerOptions {
            squeue_bin: context.binaries.squeue.value.clone(),
            sacct_bin: context.binaries.sacct.value.clone(),
        },
    );
    let state = hpc_compose::job::observations::JobState::parse(&status.state);
    if !matches!(
        state,
        hpc_compose::job::observations::JobState::Pending
            | hpc_compose::job::observations::JobState::Running
            | hpc_compose::job::observations::JobState::Configuring
            | hpc_compose::job::observations::JobState::Requeued
            | hpc_compose::job::observations::JobState::RequeueHold
            | hpc_compose::job::observations::JobState::RequeueFed
    ) {
        return Ok(());
    }
    let now = crate::time_util::unix_timestamp_now();
    let age_secs = now.saturating_sub(latest.submitted_at);
    let age = crate::time_util::format_duration_human(age_secs);
    let verb = if matches!(state, hpc_compose::job::observations::JobState::Running) {
        "started"
    } else {
        "queued"
    };
    let watch_hint = format!(
        "hpc-compose watch{}",
        output::command_context_args(context, compose_file)
    );
    let summary = format!(
        "Job {} for this spec is still {} ({verb} {age} ago)",
        latest.job_id, status.state
    );

    if !yes && !quiet && output_format == OutputFormat::Text && interactive {
        let prompt = format!("{summary}. Submit another? [y/N]  (watch it: {watch_hint}) ");
        if !confirm(&prompt)? {
            return Err(crate::exit::already_reported(crate::exit::UsageError::new(
                format!(
                    "aborted duplicate submission while job {} is still {}",
                    latest.job_id, status.state
                ),
            )));
        }
        return Ok(());
    }

    if !quiet {
        warn(format!("{summary} (watch it: {watch_hint})"));
    }
    Ok(())
}

pub(crate) fn up(
    context: ResolvedContext,
    script_out: Option<PathBuf>,
    flags: PrepareFlags,
    options: UpOptions,
    format: Option<OutputFormat>,
    metrics_overrides: MetricsOverrides,
) -> Result<()> {
    let UpOptions {
        local,
        allow_resume_changes,
        resume_diff_only,
        dry_run,
        detach,
        watch_queue,
        print_endpoints,
        quiet,
        yes,
        watch,
        parent_job,
        relation,
        wrap,
    } = options;
    let up_lock = if dry_run || resume_diff_only {
        None
    } else {
        Some(acquire_up_invocation_lock(&context.compose_file.value)?)
    };
    launch_with_options_and_lock(
        context,
        script_out,
        flags,
        LaunchOptions {
            watch: !detach,
            watch_queue,
            local,
            allow_resume_changes,
            resume_diff_only,
            dry_run,
            print_endpoints,
            quiet,
            yes,
            watch_options: watch,
            parent_job,
            relation,
            wrap,
        },
        format.or(Some(OutputFormat::Text)),
        metrics_overrides,
        up_lock,
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod mod_tests {
    use std::cell::RefCell;
    use std::fs;
    use std::path::{Path, PathBuf};

    use hpc_compose::cli::{HoldOnExit, OutputFormat, WatchMode};
    use hpc_compose::context::{ResolveRequest, ResolvedContext, resolve};
    use hpc_compose::job::observations::SchedulerOptions;
    use hpc_compose::job::repository::{
        JobProvenance, LineageRelation, SubmissionBackend, SubmissionKind,
        SubmissionRecordBuildOptions, build_submission_record_with_backend_and_options,
        write_submission_record,
    };
    use hpc_compose::prepare::{
        ArtifactAction, ArtifactStatus, PrepareSummary, ServicePrepareResult,
    };
    use hpc_compose::spec::{HfStageKind, HfStageSource, StageInConfig, StageMode};

    use super::{
        attach_resolved_artifact_provenance, diff_lines,
        guard_against_active_duplicate_submission_with_prompt, maybe_check_resume_diff,
        resolve_submission_lineage, watch_with_fallback,
    };

    fn write_test_compose(root: &Path, name: &str, body: &str) -> PathBuf {
        let path = root.join(name);
        fs::write(&path, body).expect("write compose");
        path
    }

    fn resolve_test_context(
        root: &Path,
        compose: &Path,
        squeue_bin: Option<String>,
        sacct_bin: Option<String>,
    ) -> ResolvedContext {
        let overrides = hpc_compose::context::BinaryOverrides {
            squeue: squeue_bin,
            sacct: sacct_bin,
            ..Default::default()
        };
        resolve(&ResolveRequest {
            cwd: root.to_path_buf(),
            profile: None,
            settings_file: None,
            compose_file_override: Some(compose.to_path_buf()),
            binary_overrides: overrides,
            huggingface_cli_bin: None,
        })
        .expect("resolve context")
    }

    #[test]
    fn guard_against_active_duplicate_submission_covers_decline_confirm_non_interactive_quiet_and_terminal()
     {
        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                "name: dup-guard\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [sleep, '10']\n",
                root.join("cache").display(),
                img.display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        let squeue_state = root.join("squeue.state");
        let squeue_bin = root.join("fake-squeue");
        let sacct_bin = root.join("fake-sacct");
        crate::platform::write_test_script(
            &squeue_bin,
            &format!(
                "#!/bin/sh\ncat '{}' 2>/dev/null || true\n",
                squeue_state.display()
            ),
        );
        crate::platform::write_test_script(&sacct_bin, "#!/bin/sh\necho 'COMPLETED|0:0|0|None'\n");

        let ctx = resolve_test_context(
            root,
            &compose,
            Some(squeue_bin.display().to_string()),
            Some(sacct_bin.display().to_string()),
        );

        // No prior tracked submission -> Ok without prompt or warning.
        let warned = RefCell::new(Vec::new());
        guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            false,
            false,
            true,
            |_| panic!("should not prompt without prior record"),
            |msg| warned.borrow_mut().push(msg),
        )
        .expect("no prior record");
        assert!(warned.borrow().is_empty());

        // Seed a tracked Slurm submission.
        let record = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("job.sbatch"),
            &plan,
            "50101",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions::default(),
        )
        .expect("record");
        write_submission_record(&record).expect("write record");

        // Active RUNNING job + interactive decline -> UsageError.
        fs::write(&squeue_state, "RUNNING|None\n").expect("squeue running");
        let prompt_seen = RefCell::new(String::new());
        let decline_err = guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            false,
            false,
            true,
            |prompt| {
                *prompt_seen.borrow_mut() = prompt.to_string();
                Ok(false)
            },
            |_| panic!("should not warn on interactive prompt"),
        )
        .expect_err("declining must abort");
        assert!(
            decline_err
                .to_string()
                .contains("aborted duplicate submission while job 50101 is still RUNNING"),
            "{decline_err:#}"
        );
        assert!(
            prompt_seen.borrow().contains("started")
                && prompt_seen.borrow().contains("Submit another?"),
            "{}",
            prompt_seen.borrow()
        );

        // Active PENDING job + interactive confirm -> Ok(()).
        fs::write(&squeue_state, "PENDING|Resources\n").expect("squeue pending");
        guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            false,
            false,
            true,
            |prompt| {
                assert!(prompt.contains("queued"), "{prompt}");
                Ok(true)
            },
            |_| panic!("should not warn when confirmed interactively"),
        )
        .expect("confirming must succeed");

        // Non-interactive -> emits warning with watch hint and returns Ok.
        warned.borrow_mut().clear();
        guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            false,
            false,
            false,
            |_| panic!("should not prompt non-interactively"),
            |msg| warned.borrow_mut().push(msg),
        )
        .expect("non-interactive warns and proceeds");
        assert_eq!(warned.borrow().len(), 1);
        assert!(
            warned.borrow()[0].contains("hpc-compose watch"),
            "{}",
            warned.borrow()[0]
        );

        // Quiet -> neither prompts nor warns.
        warned.borrow_mut().clear();
        guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            true,
            false,
            true,
            |_| panic!("quiet must not prompt"),
            |msg| warned.borrow_mut().push(msg),
        )
        .expect("quiet skips prompt and warning");
        assert!(warned.borrow().is_empty());

        // Terminal scheduler state (squeue empty -> sacct COMPLETED) -> Ok without prompt or warn.
        fs::write(&squeue_state, "").expect("squeue empty");
        guard_against_active_duplicate_submission_with_prompt(
            &ctx,
            &compose,
            OutputFormat::Text,
            false,
            false,
            true,
            |_| panic!("terminal job must not prompt"),
            |_| panic!("terminal job must not warn"),
        )
        .expect("terminal job passes cleanly");
    }

    #[test]
    fn diff_lines_and_maybe_check_resume_diff_cover_all_branches() {
        assert_eq!(diff_lines("a\nb\n", "a\nb\n"), None);
        let diff = diff_lines("same\nold\nremoved\n", "same\nnew\n").expect("diff");
        assert!(diff.contains(" same\n"), "{diff}");
        assert!(diff.contains("-old\n+new\n"), "{diff}");
        assert!(diff.contains("-removed\n"), "{diff}");
        let added = diff_lines("a\n", "a\nb\n").expect("added");
        assert!(added.contains("+b\n"), "{added}");

        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let resume_dir = root.join("resume");
        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                "name: resume-diff\nslurm:\n  cache_dir: {}\n  resume:\n    path: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
                root.join("cache").display(),
                resume_dir.display(),
                img.display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        // --resume-diff-only + JSON is rejected.
        let json_err = maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "name: resume-diff\n",
            false,
            true,
            OutputFormat::Json,
        )
        .expect_err("resume-diff-only + json");
        assert!(
            json_err.to_string().contains("--format json"),
            "{json_err:#}"
        );

        // No resume_dir configured.
        assert!(
            maybe_check_resume_diff(&compose, None, "a\n", false, true, OutputFormat::Text)
                .expect("diff-only without resume_dir")
        );
        assert!(
            !maybe_check_resume_diff(&compose, None, "a\n", false, false, OutputFormat::Text)
                .expect("submit without resume_dir")
        );

        // No prior tracked submission for resume_dir.
        assert!(
            maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "a\n",
                false,
                true,
                OutputFormat::Text
            )
            .expect("diff-only without prior submission")
        );
        assert!(
            !maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "a\n",
                false,
                false,
                OutputFormat::Text
            )
            .expect("submit without prior submission")
        );

        // Prior submission without config_snapshot_yaml.
        let rec_no_snap = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("job1.sbatch"),
            &plan,
            "60001",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions {
                kind: SubmissionKind::Main,
                config_snapshot_yaml: None,
                ..SubmissionRecordBuildOptions::default()
            },
        )
        .expect("record 1");
        write_submission_record(&rec_no_snap).expect("write rec 1");
        assert!(
            maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "version: 1\n",
                false,
                true,
                OutputFormat::Text
            )
            .expect("diff-only without snapshot")
        );
        assert!(
            !maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "version: 1\n",
                false,
                false,
                OutputFormat::Text
            )
            .expect("submit without snapshot")
        );

        // Prior submission with config_snapshot_yaml: matching vs drifted.
        let rec_with_snap = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("job2.sbatch"),
            &plan,
            "60002",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions {
                kind: SubmissionKind::Main,
                config_snapshot_yaml: Some("name: resume-diff\nmode: v1\n".to_string()),
                ..SubmissionRecordBuildOptions::default()
            },
        )
        .expect("record 2");
        write_submission_record(&rec_with_snap).expect("write rec 2");

        // No changes.
        assert!(
            maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "name: resume-diff\nmode: v1\n",
                false,
                true,
                OutputFormat::Text
            )
            .expect("diff-only unchanged")
        );
        assert!(
            !maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "name: resume-diff\nmode: v1\n",
                false,
                false,
                OutputFormat::Text
            )
            .expect("submit unchanged")
        );

        // Drifted: --resume-diff-only returns Ok(true).
        assert!(
            maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "name: resume-diff\nmode: v2\n",
                false,
                true,
                OutputFormat::Text
            )
            .expect("diff-only drifted")
        );

        // Drifted without --allow-resume-changes refuses.
        let drift_err = maybe_check_resume_diff(
            &compose,
            Some(&resume_dir),
            "name: resume-diff\nmode: v2\n",
            false,
            false,
            OutputFormat::Text,
        )
        .expect_err("drift must refuse");
        assert!(
            drift_err.to_string().contains("--allow-resume-changes"),
            "{drift_err:#}"
        );

        // Drifted with --allow-resume-changes proceeds (returns Ok(false)).
        assert!(
            !maybe_check_resume_diff(
                &compose,
                Some(&resume_dir),
                "name: resume-diff\nmode: v2\n",
                true,
                false,
                OutputFormat::Text
            )
            .expect("allow-resume-changes proceeds")
        );
    }

    #[test]
    fn attach_resolved_artifact_provenance_populates_prepare_local_and_staged_inputs() {
        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let cache_dir = root.join("cache");
        fs::create_dir_all(&cache_dir).expect("cache");
        let local_img = root.join("local.sqsh");
        fs::write(&local_img, b"local-sqsh-bytes").expect("local img");

        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                r#"
version: "2"
name: prov-demo
slurm:
  cache_dir: {cache}
services:
  prepared:
    image: alpine:3.20
    command: [echo, p]
  local_svc:
    image: {local}
    command: [echo, l]
"#,
                cache = cache_dir.display(),
                local = local_img.display(),
            ),
        );
        let mut plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        // Add a Host service (must be skipped) and duplicate HF stage_in entries.
        let mut host_svc = plan.ordered_services[1].clone();
        host_svc.name = "host_svc".to_string();
        host_svc.source = hpc_compose::planner::ImageSource::Host;
        plan.ordered_services.push(host_svc);

        plan.slurm.stage_in.push(StageInConfig {
            from: None,
            to: "/data/model-a".to_string(),
            mode: StageMode::Copy,
            hf: Some(HfStageSource {
                repo: "org/shared-repo".to_string(),
                revision: "rev1".to_string(),
                kind: HfStageKind::Model,
            }),
        });
        plan.slurm.stage_in.push(StageInConfig {
            from: None,
            to: "/data/model-b".to_string(),
            mode: StageMode::Copy,
            hf: Some(HfStageSource {
                repo: "org/shared-repo".to_string(),
                revision: "rev2".to_string(),
                kind: HfStageKind::Dataset,
            }),
        });
        plan.slurm.stage_in.push(StageInConfig {
            from: None,
            to: "/data/unique".to_string(),
            mode: StageMode::Copy,
            hf: Some(HfStageSource {
                repo: "org/unique-ds".to_string(),
                revision: "main-sha".to_string(),
                kind: HfStageKind::Dataset,
            }),
        });

        let receipt = crate::trust::ContainerVerificationReceipt {
            backend: crate::trust::VerificationBackendKind::SshSig,
            verified_artifact_sha256: "aaaa".to_string(),
            verified_artifact_size_bytes: 12,
            verified_at_unix: 1_700_000_000,
            principal: "ci@example.org".to_string(),
            key_fingerprint: "SHA256:test".to_string(),
            namespace: "hpc-compose:container:v1".to_string(),
            trust_root_sha256: None,
            offline: true,
        };
        let summary = PrepareSummary {
            services: vec![ServicePrepareResult {
                service_name: "prepared".to_string(),
                base_image: Some(ArtifactStatus {
                    path: cache_dir.join("base.sqsh"),
                    action: ArtifactAction::Reused,
                    note: None,
                    artifact_sha256: Some("base-sha".to_string()),
                    registry_digest: None,
                    base_artifact_sha256: None,
                    prepare_recipe_sha256: None,
                    verification: Some(receipt.clone()),
                }),
                runtime_image: ArtifactStatus {
                    path: cache_dir.join("runtime.sqsh"),
                    action: ArtifactAction::Built,
                    note: None,
                    artifact_sha256: Some("rt-sha".to_string()),
                    registry_digest: Some("sha256:reg123".to_string()),
                    base_artifact_sha256: Some("base-sha".to_string()),
                    prepare_recipe_sha256: Some("recipe-sha".to_string()),
                    verification: Some(receipt),
                },
            }],
        };

        let mut prov = JobProvenance {
            tool_version: "0.5.4".to_string(),
            git: None,
            image_refs: Default::default(),
            image_digests: Default::default(),
            staged_inputs: Default::default(),
            source_content_hash: None,
            service_wraps: Default::default(),
        };
        attach_resolved_artifact_provenance(&mut prov, &plan, Some(&summary));

        assert!(!prov.image_digests.contains_key("host_svc"));
        let prep_digest = prov.image_digests.get("prepared").expect("prepared digest");
        assert_eq!(prep_digest.artifact_sha256.as_deref(), Some("rt-sha"));
        assert_eq!(
            prep_digest.registry_digest.as_deref(),
            Some("sha256:reg123")
        );
        assert_eq!(
            prep_digest.base_artifact_sha256.as_deref(),
            Some("base-sha")
        );
        assert_eq!(
            prep_digest.prepare_recipe_sha256.as_deref(),
            Some("recipe-sha")
        );
        assert!(prep_digest.base_verification.is_some());
        assert!(prep_digest.runtime_verification.is_some());

        let local_digest = prov
            .image_digests
            .get("local_svc")
            .expect("local_svc digest");
        assert!(local_digest.artifact_sha256.is_some());

        // Unique repo uses bare hf:// key; duplicate repos disambiguate with @rev#to.
        assert!(prov.staged_inputs.contains_key("hf://org/unique-ds"));
        assert!(
            prov.staged_inputs
                .contains_key("hf://org/shared-repo@rev1#/data/model-a")
        );
        assert!(
            prov.staged_inputs
                .contains_key("hf://org/shared-repo@rev2#/data/model-b")
        );
    }

    #[test]
    fn resolve_submission_lineage_handles_explicit_parent_and_resume_dir_precedence() {
        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let resume_dir = root.join("resume");
        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                "name: lineage-demo\nslurm:\n  cache_dir: {}\n  resume:\n    path: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
                root.join("cache").display(),
                resume_dir.display(),
                img.display()
            ),
        );
        let other_compose = write_test_compose(
            root,
            "other.yaml",
            &format!(
                "name: other-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
                root.join("cache").display(),
                img.display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

        // Empty explicit parent -> UsageError.
        let empty_err =
            resolve_submission_lineage(root, &compose, None, Some(("   ", LineageRelation::Rerun)))
                .expect_err("empty parent job");
        assert!(
            empty_err
                .downcast_ref::<crate::exit::UsageError>()
                .is_some()
        );

        // Missing parent -> best-effort edge with root_job_id == parent_id.
        let missing = resolve_submission_lineage(
            root,
            &compose,
            None,
            Some(("99999", LineageRelation::Derived)),
        )
        .expect("best-effort lineage")
        .expect("Some lineage");
        assert_eq!(missing.parent_job_id, "99999");
        assert_eq!(missing.root_job_id, "99999");
        assert_eq!(missing.relation, LineageRelation::Derived);
        assert!(missing.parent_compose_file.is_none());

        // Neither explicit parent nor resume_dir -> None.
        assert!(
            resolve_submission_lineage(root, &compose, None, None)
                .expect("none lineage")
                .is_none()
        );

        // Seed parent record with existing root_job_id and older timestamp.
        let mut parent_rec = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("p.sbatch"),
            &plan,
            "70001",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions {
                lineage: Some(hpc_compose::job::repository::JobLineage {
                    parent_job_id: "70000".to_string(),
                    root_job_id: "70000".to_string(),
                    relation: LineageRelation::Resume,
                    parent_compose_file: None,
                }),
                ..SubmissionRecordBuildOptions::default()
            },
        )
        .expect("parent rec");
        parent_rec.submitted_at = 1_700_000_100;
        write_submission_record(&parent_rec).expect("write parent");

        // Explicit parent inherits root_job_id and records parent_compose_file when compose differs.
        let cross = resolve_submission_lineage(
            root,
            &other_compose,
            None,
            Some(("70001", LineageRelation::Rerun)),
        )
        .expect("cross compose lineage")
        .expect("Some");
        assert_eq!(cross.parent_job_id, "70001");
        assert_eq!(cross.root_job_id, "70000");
        assert_eq!(
            cross.parent_compose_file.as_deref(),
            Some(compose.as_path())
        );

        // Resume dir with latest.json pointing to 70001 resolves Resume lineage.
        let meta_dir = resume_dir.join(crate::tracked_paths::RESUME_METADATA_DIR_NAME);
        fs::create_dir_all(&meta_dir).expect("meta dir");
        fs::write(
            meta_dir.join(crate::tracked_paths::LATEST_RECORD_FILE_NAME),
            r#"{"job_id":"70001"}"#,
        )
        .expect("write latest meta");
        let resumed = resolve_submission_lineage(root, &compose, Some(&resume_dir), None)
            .expect("resume lineage")
            .expect("Some");
        assert_eq!(resumed.parent_job_id, "70001");
        assert_eq!(resumed.root_job_id, "70000");
        assert_eq!(resumed.relation, LineageRelation::Resume);

        // Newer tracked record for same resume_dir supersedes older meta_parent_id.
        let mut newer_rec = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("p2.sbatch"),
            &plan,
            "70002",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions::default(),
        )
        .expect("newer rec");
        newer_rec.submitted_at = 1_700_000_200;
        write_submission_record(&newer_rec).expect("write newer");
        let resumed_newer = resolve_submission_lineage(root, &compose, Some(&resume_dir), None)
            .expect("newer resume lineage")
            .expect("Some");
        assert_eq!(resumed_newer.parent_job_id, "70002");
    }

    #[test]
    fn watch_with_fallback_errors_on_tui_non_tty_and_falls_back_in_auto_mode() {
        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                "name: watch-fb\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
                root.join("cache").display(),
                img.display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let record = build_submission_record_with_backend_and_options(
            &compose,
            root,
            &root.join("w.sbatch"),
            &plan,
            "80101",
            SubmissionBackend::Slurm,
            &SubmissionRecordBuildOptions::default(),
        )
        .expect("record");
        write_submission_record(&record).expect("write record");

        let squeue_bin = root.join("fake-squeue");
        let sacct_bin = root.join("fake-sacct");
        crate::platform::write_test_script(&squeue_bin, "#!/bin/sh\nexit 0\n");
        crate::platform::write_test_script(&sacct_bin, "#!/bin/sh\necho 'COMPLETED|0:0|0|None'\n");
        let sched = SchedulerOptions {
            squeue_bin: squeue_bin.display().to_string(),
            sacct_bin: sacct_bin.display().to_string(),
        };

        // TUI mode wraps pre-entry startup failures with `--watch-mode tui` guidance.
        let mut failing_prefs = crate::watch_ui::WatchPrefs::default();
        failing_prefs.archive_mode = true;
        failing_prefs.archive_root = None;
        let tui_err = watch_with_fallback(
            &record,
            &sched,
            None,
            20,
            WatchMode::Tui,
            HoldOnExit::Never,
            failing_prefs,
        )
        .expect_err("WatchMode::Tui must fail when watch UI cannot start");
        assert!(
            tui_err
                .to_string()
                .contains("watch UI requested with --watch-mode tui but could not be started"),
            "{tui_err:#}"
        );

        // Line mode runs directly and returns Completed.
        let line_outcome = watch_with_fallback(
            &record,
            &sched,
            None,
            20,
            WatchMode::Line,
            HoldOnExit::Never,
            crate::watch_ui::WatchPrefs::default(),
        )
        .expect("WatchMode::Line completes");
        assert!(matches!(
            line_outcome,
            hpc_compose::job::observations::WatchOutcome::Completed(ref s)
                if s.terminal && s.state == "COMPLETED"
        ));

        // Auto mode falls back to line mode and completes cleanly for a terminal job.
        let outcome = watch_with_fallback(
            &record,
            &sched,
            None,
            20,
            WatchMode::Auto,
            HoldOnExit::Never,
            crate::watch_ui::WatchPrefs::default(),
        )
        .expect("WatchMode::Auto should fall back to line mode");
        assert!(
            matches!(
                outcome,
                hpc_compose::job::observations::WatchOutcome::Completed(ref s)
                    if s.terminal && s.state == "COMPLETED"
            ),
            "unexpected watch outcome: {outcome:?}"
        );
    }

    #[test]
    fn submission_helpers_cover_metrics_provenance_lineage_resume_legacy_and_prepare_submission() {
        use super::{
            MetricsOverrides, PrepareFlags, active_allocation_job_id,
            attach_submit_source_snapshot, collect_submit_provenance_with_progress,
            compare_submission_recency, default_ephemeral_run_script_path,
            detach_after_interrupted_queue_wait, legacy_snapshot_has_resume,
            prepare_slurm_submission, previous_resume_main_submission, tracked_cached_artifacts,
        };
        use crate::progress::ProgressReporter;

        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmp = tempfile::Builder::new()
            .prefix("runtime-sub-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmp.path();
        let cache_dir = root.join("cache");
        let runtime_root = root.join("custom-runtime");
        fs::create_dir_all(&cache_dir).expect("cache");
        fs::create_dir_all(&runtime_root).expect("runtime");

        // 1. MetricsOverrides::apply (disable + interval_seconds default collectors)
        let mut slurm_cfg = hpc_compose::spec::SlurmConfig::default();
        MetricsOverrides {
            disable: false,
            interval_seconds: Some(15),
        }
        .apply(&mut slurm_cfg);
        let metrics = slurm_cfg.metrics.as_ref().expect("metrics enabled");
        assert_eq!(metrics.interval.as_ref().map(|d| d.0), Some(15));
        assert_eq!(metrics.collectors.len(), 3);

        MetricsOverrides {
            disable: true,
            interval_seconds: None,
        }
        .apply(&mut slurm_cfg);
        assert_eq!(
            slurm_cfg.metrics.as_ref().and_then(|m| m.enabled),
            Some(false)
        );

        // 2. default_ephemeral_run_script_path(local = true)
        assert_eq!(
            default_ephemeral_run_script_path(root, true),
            root.join("hpc-compose-run.local.sh")
        );

        // 3. active_allocation_job_id returns None when HPC_COMPOSE_ALLOCATION != "1"
        {
            let _lock = crate::test_support::env_lock().lock().expect("env lock");
            let prev = std::env::var_os("HPC_COMPOSE_ALLOCATION");
            unsafe {
                std::env::set_var("HPC_COMPOSE_ALLOCATION", "0");
            }
            assert_eq!(active_allocation_job_id(), None);
            match prev {
                Some(v) => unsafe { std::env::set_var("HPC_COMPOSE_ALLOCATION", v) },
                None => unsafe { std::env::remove_var("HPC_COMPOSE_ALLOCATION") },
            }
        }

        // 4. Provenance with custom runtime_root, service.wrap, source snapshot failure, and artifact manifest digests
        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let digest = "1".repeat(64);
        let compose = write_test_compose(
            root,
            "compose.yaml",
            &format!(
                "version: \"2\"\nname: prov-unit\nslurm:\n  cache_dir: {}\n  runtime_root: {}\nservices:\n  app:\n    image: docker://ubuntu@sha256:{digest}\n    wrap: [nsys, profile]\n    prepare:\n      commands: [echo hi]\n    command: [echo, hi]\n",
                cache_dir.display(),
                runtime_root.display()
            ),
        );
        let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
        let tracked = tracked_cached_artifacts(&plan);
        assert!(
            !tracked.is_empty(),
            "prepared service should track base + runtime artifacts"
        );

        let progress = ProgressReporter::new(false);
        let mut prov = collect_submit_provenance_with_progress(
            progress,
            root,
            &plan,
            &root.join("job.sbatch"),
        )
        .expect("provenance");
        assert!(prov.service_wraps.contains_key("app"));

        // Seed a committed runtime manifest with registry_digest & verification receipt so attach_resolved_artifact_provenance reads it.
        let svc = &plan.ordered_services[0];
        let runtime_img = &svc.runtime_image;
        fs::create_dir_all(runtime_img.parent().expect("parent")).expect("mkdir");
        fs::write(runtime_img, b"prepared-bytes").expect("runtime img");
        let receipt = crate::trust::ContainerVerificationReceipt {
            backend: crate::trust::VerificationBackendKind::DigestOnly,
            verified_artifact_sha256: "a".repeat(64),
            verified_artifact_size_bytes: 14,
            verified_at_unix: 1,
            principal: "ci@example.org".into(),
            key_fingerprint: "SHA256:abc".into(),
            namespace: "hpc-compose:container:v1".into(),
            trust_root_sha256: None,
            offline: true,
        };
        hpc_compose::cache::upsert_prepared_manifest_with_digest(
            runtime_img,
            &svc.name,
            &svc.source,
            "test-key",
            svc.prepare.as_ref().expect("prepare"),
            Some(&"c".repeat(64)),
            true,
        )
        .expect("manifest");
        hpc_compose::cache::record_manifest_verification(runtime_img, receipt)
            .expect("verification");
        attach_resolved_artifact_provenance(&mut prov, &plan, None);
        let app_art = prov
            .image_digests
            .get("app")
            .expect("app artifact provenance");
        assert_eq!(
            app_art.registry_digest.as_deref(),
            Some(format!("sha256:{digest}").as_str())
        );
        assert!(app_art.runtime_verification.is_some());

        // attach_submit_source_snapshot error path (cache_dir is a regular file)
        let file_cache = root.join("file-cache");
        fs::write(&file_cache, b"not-a-dir").expect("file cache");
        let _ = attach_submit_source_snapshot(prov.clone(), root, &file_cache, &[]);

        // 5. Lineage & resume recency tie-breakers and legacy snapshot matching
        let other_compose = write_test_compose(
            root,
            "other.yaml",
            &format!(
                "version: \"2\"\nname: other-unit\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
                cache_dir.display(),
                img.display()
            ),
        );
        let other_plan =
            crate::commands::load::load_runtime_plan_from_path(&other_compose).expect("other plan");
        let mut rec_a = build_submission_record_with_backend_and_options(
            &other_compose,
            root,
            &root.join("other.sbatch"),
            &other_plan,
            "local-alpha",
            SubmissionBackend::Local,
            &SubmissionRecordBuildOptions {
                kind: SubmissionKind::Main,
                config_snapshot_yaml: Some(
                    "name: other-unit\nslurm:\n  resume:\n    path: /r\n".into(),
                ),
                ..Default::default()
            },
        )
        .expect("rec_a");
        rec_a.submitted_at = 1_700_000_010;
        let mut rec_b = build_submission_record_with_backend_and_options(
            &other_compose,
            root,
            &root.join("other.sbatch"),
            &other_plan,
            "local-beta",
            SubmissionBackend::Local,
            &SubmissionRecordBuildOptions {
                kind: SubmissionKind::Main,
                config_snapshot_yaml: Some(
                    "name: other-unit\nslurm:\n  resume:\n    path: /r\n".into(),
                ),
                ..Default::default()
            },
        )
        .expect("rec_b");
        rec_b.submitted_at = 1_700_000_010;
        assert_eq!(
            compare_submission_recency(&rec_a, &rec_b),
            std::cmp::Ordering::Less
        );
        assert!(legacy_snapshot_has_resume(&rec_a));

        write_submission_record(&rec_a).expect("write rec_a");
        write_submission_record(&rec_b).expect("write rec_b");

        let legacy_found = previous_resume_main_submission(&other_compose, Path::new("/r"))
            .expect("legacy resume record");
        assert_eq!(legacy_found.job_id, "local-beta");

        // Explicit parent from a different compose file populates parent_compose_file
        let lineage = resolve_submission_lineage(
            root,
            &compose,
            None,
            Some(("local-alpha", LineageRelation::Rerun)),
        )
        .expect("lineage")
        .expect("some lineage");
        assert_eq!(lineage.parent_compose_file, Some(other_compose.clone()));

        // Local latest record is skipped by guard_against_active_duplicate_submission_with_prompt
        let ctx_other = resolve_test_context(root, &other_compose, None, None);
        guard_against_active_duplicate_submission_with_prompt(
            &ctx_other,
            &other_compose,
            OutputFormat::Text,
            false,
            false,
            true,
            |_| panic!("local backend must not prompt"),
            |_| panic!("local backend must not warn"),
        )
        .expect("local latest skips duplicate guard");

        // detach_after_interrupted_queue_wait passes through non-interrupt errors unchanged
        let passed = detach_after_interrupted_queue_wait(
            &rec_a,
            "PENDING",
            "",
            anyhow::anyhow!("not an interrupt"),
        );
        assert!(passed.to_string().contains("not an interrupt"));

        // 6. prepare_slurm_submission: preflight failure (Text + Json), full success with prepare + time_override, and script write failure
        let simple_compose = write_test_compose(
            root,
            "simple.yaml",
            &format!(
                "version: \"2\"\nname: prep-sub\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, ok]\n",
                cache_dir.display(),
                img.display()
            ),
        );
        let mut ctx = resolve_test_context(root, &simple_compose, None, None);
        // Missing binaries trigger preflight errors in both Text and JSON modes
        ctx.binaries.sbatch.value = root.join("missing-sbatch").display().to_string();
        ctx.binaries.srun.value = root.join("missing-srun").display().to_string();
        ctx.binaries.enroot.value = root.join("missing-enroot").display().to_string();
        for fmt in [OutputFormat::Text, OutputFormat::Json] {
            let err = prepare_slurm_submission(
                &ctx,
                None,
                Some("00:05:00".into()),
                &[],
                PrepareFlags {
                    keep_failed_prep: false,
                    skip_prepare: true,
                    force_rebuild: false,
                    no_preflight: false,
                    verbose: false,
                },
                false,
                false,
                fmt,
                false,
                |_| Ok(()),
            )
            .err()
            .expect("preflight must fail when binaries missing");
            assert!(
                err.to_string().contains("preflight failed"),
                "fmt={fmt:?}: {err:#}"
            );
        }

        // Now provide passing fake binaries so preflight + prepare + render + script write all succeed
        let fake_sbatch = root.join("fake-sbatch");
        let fake_srun = root.join("fake-srun");
        let fake_enroot = root.join("fake-enroot");
        crate::platform::write_test_script(&fake_sbatch, "#!/bin/sh\necho 'slurm 24.05'\n");
        crate::platform::write_test_script(
            &fake_srun,
            "#!/bin/sh\necho '--container-image --container-mounts --container-workdir'\n",
        );
        crate::platform::write_test_script(&fake_enroot, "#!/bin/sh\necho 'enroot 3.4'\n");
        ctx.binaries.sbatch.value = fake_sbatch.display().to_string();
        ctx.binaries.srun.value = fake_srun.display().to_string();
        ctx.binaries.enroot.value = fake_enroot.display().to_string();

        let prepared = prepare_slurm_submission(
            &ctx,
            Some(root.join("out.sbatch")),
            Some("00:10:00".into()),
            &[],
            PrepareFlags {
                keep_failed_prep: false,
                skip_prepare: false,
                force_rebuild: false,
                no_preflight: false,
                verbose: false,
            },
            false,
            false,
            OutputFormat::Text,
            false,
            |_| Ok(()),
        )
        .expect("prepare_slurm_submission succeeds");
        assert!(prepared.script_path.is_file());
        assert_eq!(
            prepared.runtime_plan.slurm.time.as_deref(),
            Some("00:10:00")
        );

        // Script write error when script_out is an existing directory
        let dir_script = root.join("script-is-dir");
        fs::create_dir_all(&dir_script).expect("dir script");
        let write_err = prepare_slurm_submission(
            &ctx,
            Some(dir_script),
            None,
            &[],
            PrepareFlags {
                keep_failed_prep: false,
                skip_prepare: true,
                force_rebuild: false,
                no_preflight: true,
                verbose: false,
            },
            false,
            false,
            OutputFormat::Text,
            true,
            |_| Ok(()),
        )
        .err()
        .expect("writing script over directory must fail");
        assert!(
            write_err
                .to_string()
                .contains("failed to write rendered script"),
            "{write_err:#}"
        );
    }
}
