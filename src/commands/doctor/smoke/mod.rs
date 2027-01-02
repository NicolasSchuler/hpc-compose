//! `hpc-compose doctor mpi-smoke` and `hpc-compose doctor fabric-smoke`
//! orchestration and output rendering.

use std::fmt::Write as _;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use hpc_compose::cli::OutputFormat;
use hpc_compose::cluster::MpiInstallationProfile;
use hpc_compose::context::ResolvedContext;
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;
use hpc_compose::render::{
    RenderOptions, display_srun_command_for_backend, render_script_with_options,
};
use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService, build_runtime_plan};

use super::checks::run_capture;
use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::interrupt::InterruptGuard;
use crate::mpi_util::advertised_mpi_types;
use crate::output;
use crate::output::doctor::{
    FabricSmokeJsonOutput, MpiSmokeJsonOutput, MpiSmokeSubmitResult, SmokeCheckRecord,
    SmokeCheckStatus,
};
use crate::progress::{PrepareProgress, WaitProgress};

mod sbatch_wait;
mod scripts;
#[cfg(test)]
mod tests;

use self::sbatch_wait::{SmokeScriptFile, read_smoke_service_log, run_sbatch_wait, write_script};
use self::scripts::{
    FabricCheckSelection, build_fabric_smoke_plan, build_mpi_smoke_plan, mpi_expected_ranks,
    mpi_profile_warnings, parse_smoke_check_records, redacted_host_mpi_env, select_mpi_service,
};

/// Options for `hpc-compose doctor mpi-smoke`.
pub(crate) struct MpiSmokeOptions {
    pub(crate) format: Option<OutputFormat>,
    pub(crate) service_name: Option<String>,
    pub(crate) submit: bool,
    pub(crate) script_out: Option<PathBuf>,
    pub(crate) timeout_seconds: u64,
    pub(crate) quiet: bool,
}

/// Options for `hpc-compose doctor fabric-smoke`.
pub(crate) struct FabricSmokeOptions {
    pub(crate) format: Option<OutputFormat>,
    pub(crate) service_name: Option<String>,
    pub(crate) checks: Option<String>,
    pub(crate) submit: bool,
    pub(crate) script_out: Option<PathBuf>,
    pub(crate) timeout_seconds: u64,
    pub(crate) quiet: bool,
}

struct SmokeProbeRequest<'a> {
    subcommand_label: &'static str,
    temp_prefix: &'static str,
    progress_label: &'static str,
    service_name: Option<&'a str>,
    submit: bool,
    script_out: Option<&'a PathBuf>,
    timeout_seconds: u64,
    output_format: OutputFormat,
    quiet: bool,
}

struct SmokeProbeOutcome {
    service_name: String,
    requested_mpi_type: String,
    selected_mpi_profile: Option<String>,
    selected_implementation: Option<String>,
    advertised_mpi_types: Vec<String>,
    discovered_mpi_installations: Vec<MpiInstallationProfile>,
    profile_warnings: Vec<String>,
    expected_ranks: u32,
    host_mpi_bind_paths: Vec<String>,
    host_mpi_env: Vec<(String, String)>,
    rendered_srun: String,
    script: String,
    wrote_script: Option<PathBuf>,
    submit_result: Option<MpiSmokeSubmitResult>,
}

/// Shared execution core for `doctor mpi-smoke` and `doctor fabric-smoke`.
fn prepare_and_run_smoke_probe<T>(
    context: &ResolvedContext,
    request: &SmokeProbeRequest<'_>,
    build_plan: impl FnOnce(&RuntimePlan, &RuntimeService, u32) -> Result<(RuntimePlan, T)>,
    post_process_submit: impl FnOnce(&mut MpiSmokeSubmitResult),
) -> Result<(SmokeProbeOutcome, T)> {
    if request.submit && request.timeout_seconds == 0 {
        return Err(crate::exit::UsageError::new(format!(
            "doctor {} --timeout must be at least 1s when --submit is used",
            request.subcommand_label
        ))
        .into());
    }
    let plan = load::load_plan(load::LoadRequest::from_context(context))?;
    let runtime_plan = build_runtime_plan(&plan);
    let service = select_mpi_service(&runtime_plan, request.service_name)?;
    let expected_ranks = mpi_expected_ranks(service);
    let (smoke_plan, extra) = build_plan(&runtime_plan, service, expected_ranks)?;
    let smoke_service = smoke_plan.ordered_services.first().with_context(|| {
        format!(
            "{} plan did not contain a service",
            request.subcommand_label
        )
    })?;
    let mpi = service.slurm.mpi.as_ref().with_context(|| {
        format!(
            "selected {} service does not define slurm.mpi",
            request.subcommand_label
        )
    })?;
    let requested_mpi_type = mpi.mpi_type.as_srun_value().to_string();
    let selected_mpi_profile = mpi.profile.map(|profile| profile.as_str().to_string());
    let selected_implementation = mpi
        .resolved_implementation()
        .map(|implementation| implementation.as_str().to_string());
    let advertised_mpi_types = run_capture(&context.binaries.srun.value, &["--mpi=list"])
        .map(|raw| advertised_mpi_types(&raw))
        .unwrap_or_default();
    let cluster_profile = load_discovered_cluster_profile(context)?;
    let discovered_mpi_installations = cluster_profile
        .as_ref()
        .map(|profile| profile.mpi_installations.clone())
        .unwrap_or_default();
    let profile_warnings = mpi_profile_warnings(
        mpi.profile,
        &requested_mpi_type,
        &advertised_mpi_types,
        &discovered_mpi_installations,
    );
    let host_mpi_bind_paths = mpi
        .host_mpi
        .as_ref()
        .map(|host_mpi| host_mpi.bind_paths.clone())
        .unwrap_or_default();
    let host_mpi_env = redacted_host_mpi_env(
        mpi.host_mpi
            .as_ref()
            .map(|host_mpi| host_mpi.env.to_pairs())
            .transpose()?
            .unwrap_or_default(),
        &context.secret_values(),
    );
    let rendered_srun =
        display_srun_command_for_backend(smoke_service, smoke_plan.runtime.backend).join(" ");
    let script = render_script_with_options(
        &smoke_plan,
        &RenderOptions {
            apptainer_bin: context.binaries.apptainer.value.clone(),
            singularity_bin: context.binaries.singularity.value.clone(),
            huggingface_cli_bin: context.huggingface_cli_bin.clone(),
            cluster_profile,
            runtime_root: None,
            annotate: false,
        },
    )?;

    let mut wrote_script = None;
    if let Some(path) = request.script_out {
        write_script(path, &script)?;
        wrote_script = Some(path.clone());
    }

    let submit_result = if request.submit {
        let show_progress = !request.quiet && request.output_format == OutputFormat::Text;
        let _interrupt_guard = InterruptGuard::install();
        prepare_smoke_images(context, &smoke_plan, show_progress)?;
        let script_file = match wrote_script.clone() {
            Some(path) => SmokeScriptFile::Explicit(path),
            None => SmokeScriptFile::temporary(request.temp_prefix, &script)?,
        };
        let timeout = Duration::from_secs(request.timeout_seconds);
        let wait = WaitProgress::new(show_progress, request.progress_label, Some(timeout));
        let mut result = run_sbatch_wait(
            &context.binaries.sbatch.value,
            &context.binaries.scancel.value,
            script_file.path(),
            timeout,
            &wait,
        )?;
        wait.finish(result.success);
        result.service_log =
            read_smoke_service_log(&context.cwd, &result.stdout, service.name.as_str())?;
        post_process_submit(&mut result);
        Some(result)
    } else {
        None
    };

    Ok((
        SmokeProbeOutcome {
            service_name: service.name.clone(),
            requested_mpi_type,
            selected_mpi_profile,
            selected_implementation,
            advertised_mpi_types,
            discovered_mpi_installations,
            profile_warnings,
            expected_ranks,
            host_mpi_bind_paths,
            host_mpi_env,
            rendered_srun,
            script,
            wrote_script,
            submit_result,
        },
        extra,
    ))
}

/// Formats the shared human-readable text output for both `mpi-smoke` and
/// `fabric-smoke`, keeping every diagnostic section (including discovered MPI
/// installations) aligned across both probes.
fn format_smoke_text(
    outcome: &SmokeProbeOutcome,
    heading: &str,
    checks_label: Option<&str>,
    submit: bool,
) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "{heading}: {}", outcome.service_name);
    if let Some(checks) = checks_label {
        let _ = writeln!(out, "checks: {checks}");
    }
    let _ = writeln!(out, "requested MPI type: {}", outcome.requested_mpi_type);
    let _ = writeln!(
        out,
        "MPI profile: {}",
        outcome.selected_mpi_profile.as_deref().unwrap_or("not set")
    );
    let _ = writeln!(
        out,
        "MPI implementation: {}",
        outcome
            .selected_implementation
            .as_deref()
            .unwrap_or("not set")
    );
    if outcome.advertised_mpi_types.is_empty() {
        let _ = writeln!(out, "advertised MPI types: unavailable");
    } else {
        let _ = writeln!(
            out,
            "advertised MPI types: {}",
            outcome.advertised_mpi_types.join(", ")
        );
    }
    if outcome.discovered_mpi_installations.is_empty() {
        let _ = writeln!(out, "discovered MPI installations: 0");
    } else {
        let _ = writeln!(
            out,
            "discovered MPI installations: {}",
            outcome.discovered_mpi_installations.len()
        );
        for install in &outcome.discovered_mpi_installations {
            let _ = writeln!(
                out,
                "  install: {} implementation={} version={}",
                install.name,
                install.implementation.as_str(),
                install.version.as_deref().unwrap_or("unknown")
            );
        }
    }
    let _ = writeln!(out, "expected ranks: {}", outcome.expected_ranks);
    let _ = writeln!(
        out,
        "host MPI bind paths: {}",
        outcome.host_mpi_bind_paths.len()
    );
    for bind_path in &outcome.host_mpi_bind_paths {
        let _ = writeln!(out, "  bind: {bind_path}");
    }
    let _ = writeln!(out, "host MPI env entries: {}", outcome.host_mpi_env.len());
    for (key, value) in &outcome.host_mpi_env {
        let _ = writeln!(out, "  env: {key}={value}");
    }
    let _ = writeln!(out, "rendered srun: {}", outcome.rendered_srun);
    if let Some(path) = outcome.wrote_script.as_ref() {
        let _ = writeln!(out, "script: {}", path.display());
    }
    if !submit {
        let _ = writeln!(out, "submit: skipped; pass --submit to run this probe");
        if outcome.wrote_script.is_none() {
            out.push_str(&outcome.script);
        }
    }
    if let Some(result) = outcome.submit_result.as_ref() {
        out.push_str(&result.render_text());
    }
    out
}

fn print_smoke_text(
    outcome: &SmokeProbeOutcome,
    heading: &str,
    checks_label: Option<&str>,
    submit: bool,
) {
    for warning in &outcome.profile_warnings {
        hpc_compose::diagnostics::warn(warning);
    }
    print!(
        "{}",
        format_smoke_text(outcome, heading, checks_label, submit)
    );
}

pub(crate) fn doctor_mpi_smoke(context: ResolvedContext, options: MpiSmokeOptions) -> Result<()> {
    let MpiSmokeOptions {
        format,
        service_name,
        submit,
        script_out,
        timeout_seconds,
        quiet,
    } = options;
    let output_format = output::resolve_output_format(format);
    let (outcome, ()) = prepare_and_run_smoke_probe(
        &context,
        &SmokeProbeRequest {
            subcommand_label: "mpi-smoke",
            temp_prefix: "mpi",
            progress_label: "MPI smoke probe",
            service_name: service_name.as_deref(),
            submit,
            script_out: script_out.as_ref(),
            timeout_seconds,
            output_format,
            quiet,
        },
        |runtime_plan, service, expected_ranks| {
            Ok((
                build_mpi_smoke_plan(runtime_plan, service.name.as_str(), expected_ranks)?,
                (),
            ))
        },
        |_| {},
    )?;

    match output_format {
        OutputFormat::Text => {
            if !quiet {
                print_smoke_text(&outcome, "MPI smoke service", None, submit);
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&MpiSmokeJsonOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    service: outcome.service_name,
                    requested_mpi_type: outcome.requested_mpi_type,
                    selected_mpi_profile: outcome.selected_mpi_profile,
                    selected_implementation: outcome.selected_implementation,
                    advertised_mpi_types: outcome.advertised_mpi_types,
                    discovered_mpi_installations: outcome.discovered_mpi_installations,
                    profile_warnings: outcome.profile_warnings,
                    expected_ranks: outcome.expected_ranks,
                    host_mpi_bind_paths: outcome.host_mpi_bind_paths,
                    host_mpi_env: outcome.host_mpi_env,
                    rendered_srun: outcome.rendered_srun,
                    submitted: submit,
                    script_path: outcome.wrote_script,
                    script: (!submit).then_some(outcome.script),
                    result: outcome.submit_result.clone(),
                })?
            );
        }
    }

    if let Some(result) = outcome.submit_result
        && !result.success
    {
        // The environment failed a readiness probe: exit 3.
        return Err(crate::exit::EnvironmentError::new("MPI smoke probe failed").into());
    }
    Ok(())
}

pub(crate) fn doctor_fabric_smoke(
    context: ResolvedContext,
    options: FabricSmokeOptions,
) -> Result<()> {
    let FabricSmokeOptions {
        format,
        service_name,
        checks,
        submit,
        script_out,
        timeout_seconds,
        quiet,
    } = options;
    let selected_checks = FabricCheckSelection::parse(checks.as_deref())?;
    let output_format = output::resolve_output_format(format);
    let (outcome, resolved_checks) = prepare_and_run_smoke_probe(
        &context,
        &SmokeProbeRequest {
            subcommand_label: "fabric-smoke",
            temp_prefix: "fabric",
            progress_label: "fabric smoke probe",
            service_name: service_name.as_deref(),
            submit,
            script_out: script_out.as_ref(),
            timeout_seconds,
            output_format,
            quiet,
        },
        |runtime_plan, service, expected_ranks| {
            let resolved = selected_checks.resolve(service, runtime_plan);
            let plan = build_fabric_smoke_plan(
                runtime_plan,
                service.name.as_str(),
                expected_ranks,
                &resolved,
            )?;
            Ok((plan, resolved))
        },
        |result| {
            result.checks = result
                .service_log
                .as_deref()
                .map(parse_smoke_check_records)
                .unwrap_or_default();
        },
    )?;

    let checks_label = resolved_checks.label();
    let planned_checks = resolved_checks
        .checks
        .iter()
        .map(|check| SmokeCheckRecord {
            name: check.name().to_string(),
            status: SmokeCheckStatus::Skipped,
            reason: "not submitted; render-only".to_string(),
            stdout: String::new(),
            stderr: String::new(),
        })
        .collect::<Vec<_>>();

    match output_format {
        OutputFormat::Text => {
            if !quiet {
                print_smoke_text(
                    &outcome,
                    "Fabric smoke service",
                    Some(&checks_label),
                    submit,
                );
            }
        }
        OutputFormat::Json => {
            let checks = outcome
                .submit_result
                .as_ref()
                .map(|result| result.checks.clone())
                .unwrap_or(planned_checks);
            println!(
                "{}",
                crate::output::to_pretty_json(&FabricSmokeJsonOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    service: outcome.service_name,
                    requested_mpi_type: outcome.requested_mpi_type,
                    selected_mpi_profile: outcome.selected_mpi_profile,
                    selected_implementation: outcome.selected_implementation,
                    advertised_mpi_types: outcome.advertised_mpi_types,
                    discovered_mpi_installations: outcome.discovered_mpi_installations,
                    profile_warnings: outcome.profile_warnings,
                    expected_ranks: outcome.expected_ranks,
                    host_mpi_bind_paths: outcome.host_mpi_bind_paths,
                    host_mpi_env: outcome.host_mpi_env,
                    rendered_srun: outcome.rendered_srun,
                    selected_checks: checks_label,
                    checks,
                    submitted: submit,
                    script_path: outcome.wrote_script,
                    script: (!submit).then_some(outcome.script),
                    result: outcome.submit_result.clone(),
                })?
            );
        }
    }

    if let Some(result) = outcome.submit_result
        && !result.success
    {
        // The environment failed a readiness probe: exit 3.
        return Err(crate::exit::EnvironmentError::new("fabric smoke probe failed").into());
    }
    Ok(())
}

/// Prepares the smoke plan's images under live per-image progress, so a
/// first-time import before `--submit` is visibly working rather than silent.
fn prepare_smoke_images(
    context: &ResolvedContext,
    smoke_plan: &RuntimePlan,
    show_progress: bool,
) -> Result<()> {
    let prepare_opts = load::prepare_options_from(context, load::PrepareOptionsRequest::default());
    let progress =
        PrepareProgress::new(smoke_plan, show_progress, prepare_opts.effective_verbose());
    progress.run("Preparing probe image", || {
        prepare_runtime_plan_with_reporter(smoke_plan, &prepare_opts, &progress)
    })?;
    Ok(())
}
