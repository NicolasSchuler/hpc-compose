//! `hpc-compose prepare` and `hpc-compose preflight` command handlers.

use anyhow::{Context, Result};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::{ResolvedContext, ValueSource};
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;

use crate::commands::load::{
    self, PreflightOptionsRequest, PrepareOptionsRequest, load_discovered_cluster_profile,
};
use crate::output::{self, common as output_common};
use crate::progress::{FsProbeProgress, PrepareProgress, ProgressReporter};

/// Options for `hpc-compose prepare`.
pub(crate) struct PrepareCommandOptions {
    pub(crate) keep_failed_prep: bool,
    pub(crate) force_rebuild: bool,
    pub(crate) format: Option<OutputFormat>,
    pub(crate) quiet: bool,
}

/// Options for `hpc-compose preflight`.
pub(crate) struct PreflightCommandOptions {
    pub(crate) strict: bool,
    pub(crate) verbose: bool,
    pub(crate) fs_probes: bool,
    pub(crate) format: Option<OutputFormat>,
    pub(crate) quiet: bool,
}

pub(crate) fn prepare(context: ResolvedContext, options: PrepareCommandOptions) -> Result<()> {
    let PrepareCommandOptions {
        keep_failed_prep,
        force_rebuild,
        format,
        quiet,
    } = options;
    let output_format = output_common::resolve_output_format(format);
    let runtime_plan = load::load_runtime_plan(load::LoadRequest::from_context(&context))?;
    // Ctrl-C stops the running import/build, releases its build lock, and
    // removes staging files before exiting 130.
    let _interrupt_guard = crate::interrupt::InterruptGuard::install();
    let prepare_opts = load::prepare_options_from(
        &context,
        PrepareOptionsRequest {
            keep_failed_prep,
            force_rebuild,
            verbose: false,
        },
    );
    let prepare_progress = PrepareProgress::new(
        &runtime_plan,
        !quiet && output_format == OutputFormat::Text,
        prepare_opts.effective_verbose(),
    );
    let summary = prepare_progress.run("Preparing runtime artifacts", || {
        prepare_runtime_plan_with_reporter(&runtime_plan, &prepare_opts, &prepare_progress)
    })?;
    match output_format {
        OutputFormat::Text if !quiet => {
            if output::print_prepare_summary(&summary) == 0 {
                println!(
                    "{}",
                    hpc_compose::term::StyleContext::stdout()
                        .muted("No container images to prepare for this runtime.")
                );
            }
            output::print_next_steps(&output::ready_to_run_next_commands(
                None,
                &output::command_context_args(&context, &context.compose_file.value),
            ));
        }
        OutputFormat::Text => {}
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::PrepareOutput::new(summary))
                    .context("failed to serialize prepare output")?
            );
        }
    }
    Ok(())
}

pub(crate) fn preflight(context: ResolvedContext, options: PreflightCommandOptions) -> Result<()> {
    let PreflightCommandOptions {
        strict,
        verbose,
        fs_probes,
        format,
        quiet,
    } = options;
    let output_format = output_common::resolve_output_format(format);
    let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
    let runtime_plan = load::load_runtime_plan(load::LoadRequest::from_context(&context))?;
    let cluster_profile = load_discovered_cluster_profile(&context)?;
    let preflight_options = load::preflight_options_from(
        &context,
        PreflightOptionsRequest {
            require_submit_tools: true,
            skip_prepare: false,
            fs_probes,
            cluster_profile,
        },
    );
    // Active probes submit Slurm jobs: Ctrl-C cancels the running probe job
    // instead of leaving it queued.
    let _interrupt_guard = fs_probes.then(crate::interrupt::InterruptGuard::install);
    let step = progress.start("Running preflight checks");
    let fs_probe_progress = FsProbeProgress::new(&step, preflight_options.fs_probe_timeout);
    let report = load::run_preflight_checks_reporting_fs_probes_for_context(
        &runtime_plan,
        &context,
        &preflight_options,
        &fs_probe_progress,
    );
    drop(fs_probe_progress);
    if crate::interrupt::is_interrupted() {
        step.fail();
        return Err(crate::interrupt::InterruptedError::new(
            "preflight --fs-probes",
            fs_probe_interrupt_detail(&report),
        )
        .into());
    }
    if report.has_errors() {
        step.fail();
    } else {
        step.checked();
    }
    match output_format {
        OutputFormat::Text
            if !quiet || report.has_errors() || (strict && report.has_warnings()) =>
        {
            output::print_report_stdout("Preflight", &report, verbose)
        }
        OutputFormat::Text => {}
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::PreflightOutput::new(
                    report.grouped(),
                ))
                .context("failed to serialize preflight report")?
            );
        }
    }
    if report.has_errors() {
        // The environment is not ready for a run: exit 3. The report above
        // (or the JSON on stdout) already names every blocker.
        return Err(crate::exit::already_reported(
            crate::exit::EnvironmentError::new("preflight failed"),
        ));
    }
    if strict && report.has_warnings() {
        return Err(crate::exit::already_reported(
            crate::exit::EnvironmentError::new("preflight reported warnings (--strict)"),
        ));
    }
    // Reached only on a clean pass; point at the run.
    if output_format == OutputFormat::Text && !quiet {
        let command_context = output::command_context_args(&context, &context.compose_file.value);
        if crate::platform::is_macos() && context.binaries.sbatch.source == ValueSource::Builtin {
            let login = context
                .login_host
                .as_deref()
                .filter(|host| !host.trim().is_empty())
                .unwrap_or("<login-host>");
            output::print_next_steps(&[
                format!("hpc-compose up --remote={login}{command_context}"),
                format!("hpc-compose plan{command_context}"),
            ]);
        } else {
            output::print_next_steps(&output::ready_to_run_next_commands(None, &command_context));
        }
    }
    Ok(())
}

/// What Ctrl-C during `preflight --fs-probes` did to the probe job, taken
/// from the probe's structured [`hpc_compose::diagnostics::ItemKind::SharedFsProbeJobFailure`]
/// item. When no probe job had been confirmed yet, nothing was cancelled.
pub(super) fn fs_probe_interrupt_detail(report: &hpc_compose::diagnostics::Report) -> String {
    report
        .items
        .iter()
        .rev()
        .find(|item| {
            matches!(
                item.kind,
                Some(hpc_compose::diagnostics::ItemKind::SharedFsProbeJobFailure { .. })
            )
        })
        .map(|item| item.message.clone())
        .unwrap_or_else(|| {
            "no probe job was confirmed when Ctrl-C arrived, so nothing was cancelled; check `squeue --me` for a leftover probe job and cancel it with `scancel <id>`; probe directories may be left in place".to_string()
        })
}
