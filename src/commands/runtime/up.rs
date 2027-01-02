use std::env;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use hpc_compose::cli::{HoldOnExit, OutputFormat, WatchMode};
use hpc_compose::context::ResolvedContext;

use hpc_compose::job::{
    observations::{SchedulerOptions, wait_for_job_start},
    repository::{
        SubmissionBackend, SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
    },
};
use hpc_compose::render::RenderTarget;
use hpc_compose::runtime_plan::RuntimePlan;

use super::common::{
    MetricsOverrides, PrepareFlags, ensure_batch_submission_supported, ensure_not_interrupted,
    latest_record_path, maybe_check_resume_diff, requested_walltime, resolve_submission_lineage,
    tracked_cached_artifacts, watch_with_fallback,
};
#[cfg(test)]
use super::common::{
    active_allocation_job_id, attach_resolved_artifact_provenance, attach_submit_source_snapshot,
    collect_submit_provenance_with_progress, compare_submission_recency,
    default_ephemeral_run_script_path, diff_lines, legacy_snapshot_has_resume,
    previous_resume_main_submission,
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
use super::run_receipt;
use super::submission::{
    self, PreparedSlurmSubmission, SlurmSubmitOutcome, submit_prepared_slurm_submission,
};
#[cfg(test)]
use super::submission::{SlurmPrepareOptions, prepare_slurm_submission};
use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::interrupt::{InterruptGuard, InterruptedError};
use crate::job::lifecycle::{UpInvocationLock, acquire_up_invocation_lock};
use crate::output;
use crate::progress::{PipelineStepper, ProgressReporter, QueueWaitProgress, StepIndex};
use crate::watch_ui;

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
        !dry_run && !flags.no_preflight,
        !dry_run && !flags.skip_prepare,
        local,
        watch,
    );
    stepper.print_overview();

    run_preflight_stage(
        &context,
        &runtime_plan,
        PreflightStageOptions {
            require_slurm: !local,
            skip_prepare: flags.skip_prepare,
            run_host_checks: !dry_run && !flags.no_preflight,
            check_sbatch: !local,
            sbatch_bin_override: None,
            cluster_profile: cluster_profile.as_ref(),
            text_output: output_format == OutputFormat::Text,
            quiet,
            progress: progress.with_step(stepper.step("preflight")),
            failure_action: "before submitting",
            check_interrupt: true,
        },
    )?;

    let prepare_summary = run_prepare_stage(
        &context,
        &runtime_plan,
        PrepareStageOptions {
            flags,
            enabled: !dry_run,
            text_output: output_format == OutputFormat::Text,
            quiet,
            step: stepper.step("prepare"),
            check_interrupt: true,
        },
    )?;

    let script_path = script_out.unwrap_or_else(|| {
        if local {
            crate::path_util::default_local_script_path(&file)
        } else {
            crate::path_util::default_script_path(&file)
        }
    });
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
            step_label: "Rendering submission script",
            progress: progress.with_step(stepper.step("render")),
        },
    )?;

    if dry_run {
        match output_format {
            OutputFormat::Text => {
                output::print_dry_run_result(
                    &runtime_plan,
                    &rendered.script_path,
                    Some(rendered.line_count),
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
                        script_path: rendered.script_path,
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
    let provenance = collect_and_attach_submit_provenance(
        Some(progress.with_step(stepper.step("submit"))),
        &context.cwd,
        &runtime_plan,
        &rendered.script_path,
        prepare_summary.as_ref(),
    );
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
        config_snapshot_yaml: Some(effective_config_yaml),
        cached_artifacts: tracked_cached_artifacts(&runtime_plan),
        provenance,
        script_sha256: Some(rendered.script_sha256),
        lineage,
        cluster_profile: context.selected_profile.clone(),
        overlay_files,
    };
    ensure_not_interrupted("render")?;

    if local {
        let prepared = PreparedLocalLaunch {
            file,
            submit_dir,
            script_path: rendered.script_path,
            script_bytes: rendered.script_bytes,
            runtime_plan,
            record_options,
            output_format,
            local_job_id: local_job_id.context("missing synthetic local job id")?,
        };
        let mut outcome = start_prepared_local_launch(&prepared)?;
        // Release the invocation lock once the local launch and tracking record
        // are durable so piping stdout or holding `watch` never leaks `.up.lock`.
        drop(up_lock);

        match output_format {
            OutputFormat::Text => {
                print_tracked_submission(
                    &context,
                    &prepared.runtime_plan,
                    &prepared.script_path,
                    &outcome.record,
                    "launched locally",
                    quiet,
                )?;
            }
            OutputFormat::Json => {
                if print_endpoints {
                    outcome.submit_output.endpoints =
                        output::build_submit_endpoints(&prepared.runtime_plan);
                    outcome.submit_output.next_commands = output::submit_next_commands(
                        Some(&outcome.record.job_id),
                        output::artifact_export_configured(&prepared.runtime_plan),
                        &output::command_context_args(&context, &prepared.file),
                    );
                }
                println!(
                    "{}",
                    crate::output::to_pretty_json(&outcome.submit_output)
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
                &outcome.record,
                watch_with_fallback(
                    &outcome.record,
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
        script_path: rendered.script_path,
        script_bytes: rendered.script_bytes,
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

#[derive(Debug, Clone, Copy)]
pub(super) struct DuplicateGuardOptions {
    pub(super) output_format: OutputFormat,
    pub(super) quiet: bool,
    pub(super) yes: bool,
    pub(super) interactive: bool,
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
        DuplicateGuardOptions {
            output_format,
            quiet,
            yes,
            interactive,
        },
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

pub(super) fn guard_against_active_duplicate_submission_with_prompt(
    context: &ResolvedContext,
    compose_file: &Path,
    options: DuplicateGuardOptions,
    confirm: impl FnOnce(&str) -> Result<bool>,
    warn: impl FnOnce(String),
) -> Result<()> {
    let DuplicateGuardOptions {
        output_format,
        quiet,
        yes,
        interactive,
    } = options;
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
#[path = "up_tests.rs"]
mod tests;
