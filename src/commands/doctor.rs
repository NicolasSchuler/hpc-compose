use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::cluster::{
    ClusterProfile, MpiInstallationProfile, default_cluster_profile_path, generate_cluster_profile,
    mpi_type_compatible_with_profile, write_cluster_profile,
};
use hpc_compose::context::{ResolvedBinaries, ResolvedContext};
use hpc_compose::diagnostics::{Item, Level, Report};
use hpc_compose::planner::ExecutionSpec;
use hpc_compose::prepare::{PrepareOptions, prepare_runtime_plan};
use hpc_compose::process_probe;
use hpc_compose::readiness_util::{
    ReadinessProbeDescription, ReadinessProbeResult, describe_readiness_probe, run_readiness_probe,
};
use hpc_compose::render::{
    RenderOptions, display_srun_command_for_backend, render_script_with_options,
};
use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService, build_runtime_plan};
use hpc_compose::spec::{MpiProfile, ServiceFailurePolicy, SlurmConfig};

use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::mpi_util::{advertised_mpi_types, preferred_mpi_type_description, resolved_rank_count};
use crate::output;
pub(crate) use crate::output::{ClusterReportJsonOutput, ReadinessDoctorOutput};
use crate::tracked_paths::log_file_name_for_service;

static SMOKE_SCRIPT_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(crate) fn doctor(
    format: Option<OutputFormat>,
    binaries: &ResolvedBinaries,
    active_cache_dir: Option<&Path>,
    cluster_report: bool,
    cluster_report_out: Option<PathBuf>,
) -> Result<()> {
    let output_format = output::resolve_output_format(format);
    if cluster_report {
        return doctor_cluster_report(output_format, binaries, cluster_report_out);
    }
    let report = run_doctor(binaries, active_cache_dir);
    match output_format {
        OutputFormat::Text => print_doctor_report(&report),
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&crate::output::contract::DoctorOutput::new(
                    report.grouped(),
                ))
                .map_err(|e| anyhow::anyhow!("failed to serialize doctor report: {e}"))?
            );
        }
    }
    Ok(())
}

pub(crate) fn doctor_mpi_smoke(
    context: ResolvedContext,
    format: Option<OutputFormat>,
    service_name: Option<String>,
    submit: bool,
    script_out: Option<PathBuf>,
    timeout_seconds: u64,
    quiet: bool,
) -> Result<()> {
    if submit && timeout_seconds == 0 {
        bail!("doctor --mpi-smoke --timeout must be at least 1s when --submit is used");
    }
    let output_format = output::resolve_output_format(format);
    let plan = load::load_plan_with_interpolation_vars_cache_default_and_resource_profiles(
        &context.compose_file.value,
        &context.interpolation_vars,
        Some(&context.cache_dir.value),
        &context.resource_profiles,
    )?;
    let runtime_plan = build_runtime_plan(&plan);
    let service = select_mpi_service(&runtime_plan, service_name.as_deref())?;
    let expected_ranks = mpi_expected_ranks(service);
    let smoke_plan = build_mpi_smoke_plan(&runtime_plan, service.name.as_str(), expected_ranks)?;
    let smoke_service = smoke_plan
        .ordered_services
        .first()
        .context("MPI smoke plan did not contain a service")?;
    let mpi = service
        .slurm
        .mpi
        .as_ref()
        .context("selected MPI service does not define x-slurm.mpi")?;
    let requested_mpi_type = mpi.mpi_type.as_srun_value().to_string();
    let selected_mpi_profile = mpi.profile.map(|profile| profile.as_str().to_string());
    let selected_implementation = mpi
        .resolved_implementation()
        .map(|implementation| implementation.as_str().to_string());
    let advertised_mpi_types = run_capture(&context.binaries.srun.value, &["--mpi=list"])
        .map(|raw| advertised_mpi_types(&raw))
        .unwrap_or_default();
    let cluster_profile = load_discovered_cluster_profile(&context)?;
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
    let host_mpi_env = mpi
        .host_mpi
        .as_ref()
        .map(|host_mpi| host_mpi.env.to_pairs())
        .transpose()?
        .unwrap_or_default();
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
    if let Some(path) = script_out.as_ref() {
        write_script(path, &script)?;
        wrote_script = Some(path.clone());
    }

    let submit_result = if submit {
        prepare_runtime_plan(
            &smoke_plan,
            &PrepareOptions {
                enroot_bin: context.binaries.enroot.value.clone(),
                apptainer_bin: context.binaries.apptainer.value.clone(),
                singularity_bin: context.binaries.singularity.value.clone(),
                huggingface_cli_bin: context.huggingface_cli_bin.clone(),
                keep_failed_prep: false,
                force_rebuild: false,
                enroot_temp_dir: context.enroot_temp_dir.clone(),
            },
        )?;
        let script_file = match wrote_script.clone() {
            Some(path) => SmokeScriptFile::Explicit(path),
            None => SmokeScriptFile::temporary("mpi", &script)?,
        };
        let mut result = run_sbatch_wait(
            &context.binaries.sbatch.value,
            script_file.path(),
            Duration::from_secs(timeout_seconds),
        )?;
        result.service_log =
            read_smoke_service_log(&context.cwd, &result.stdout, service.name.as_str())?;
        Some(result)
    } else {
        None
    };

    match output_format {
        OutputFormat::Text => {
            if !quiet {
                println!("MPI smoke service: {}", service.name);
                println!("requested MPI type: {requested_mpi_type}");
                println!(
                    "MPI profile: {}",
                    selected_mpi_profile.as_deref().unwrap_or("not set")
                );
                println!(
                    "MPI implementation: {}",
                    selected_implementation.as_deref().unwrap_or("not set")
                );
                if advertised_mpi_types.is_empty() {
                    println!("advertised MPI types: unavailable");
                } else {
                    println!("advertised MPI types: {}", advertised_mpi_types.join(", "));
                }
                if discovered_mpi_installations.is_empty() {
                    println!("discovered MPI installations: 0");
                } else {
                    println!(
                        "discovered MPI installations: {}",
                        discovered_mpi_installations.len()
                    );
                    for install in &discovered_mpi_installations {
                        println!(
                            "  install: {} implementation={} version={}",
                            install.name,
                            install.implementation.as_str(),
                            install.version.as_deref().unwrap_or("unknown")
                        );
                    }
                }
                for warning in &profile_warnings {
                    hpc_compose::diagnostics::warn(warning);
                }
                println!("expected ranks: {expected_ranks}");
                println!("host MPI bind paths: {}", host_mpi_bind_paths.len());
                for bind_path in &host_mpi_bind_paths {
                    println!("  bind: {bind_path}");
                }
                println!("host MPI env entries: {}", host_mpi_env.len());
                for (key, value) in &host_mpi_env {
                    println!("  env: {key}={value}");
                }
                println!("rendered srun: {rendered_srun}");
                if let Some(path) = wrote_script.as_ref() {
                    println!("script: {}", path.display());
                }
                if !submit {
                    println!("submit: skipped; pass --submit to run this probe");
                    if wrote_script.is_none() {
                        print!("{script}");
                    }
                }
                if let Some(result) = submit_result.as_ref() {
                    print!("{}", result.render_text());
                }
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&MpiSmokeJsonOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    service: service.name.clone(),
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
                    submitted: submit,
                    script_path: wrote_script,
                    script: (!submit).then_some(script),
                    result: submit_result.clone(),
                })?
            );
        }
    }

    if let Some(result) = submit_result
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
    if submit && timeout_seconds == 0 {
        bail!("doctor --fabric-smoke --timeout must be at least 1s when --submit is used");
    }
    let selected_checks = FabricCheckSelection::parse(checks.as_deref())?;
    let output_format = output::resolve_output_format(format);
    let plan = load::load_plan_with_interpolation_vars_cache_default_and_resource_profiles(
        &context.compose_file.value,
        &context.interpolation_vars,
        Some(&context.cache_dir.value),
        &context.resource_profiles,
    )?;
    let runtime_plan = build_runtime_plan(&plan);
    let service = select_mpi_service(&runtime_plan, service_name.as_deref())?;
    let expected_ranks = mpi_expected_ranks(service);
    let resolved_checks = selected_checks.resolve(service, &runtime_plan);
    let smoke_plan = build_fabric_smoke_plan(
        &runtime_plan,
        service.name.as_str(),
        expected_ranks,
        &resolved_checks,
    )?;
    let smoke_service = smoke_plan
        .ordered_services
        .first()
        .context("fabric smoke plan did not contain a service")?;
    let mpi = service
        .slurm
        .mpi
        .as_ref()
        .context("selected fabric smoke service does not define x-slurm.mpi")?;
    let requested_mpi_type = mpi.mpi_type.as_srun_value().to_string();
    let selected_mpi_profile = mpi.profile.map(|profile| profile.as_str().to_string());
    let selected_implementation = mpi
        .resolved_implementation()
        .map(|implementation| implementation.as_str().to_string());
    let advertised_mpi_types = run_capture(&context.binaries.srun.value, &["--mpi=list"])
        .map(|raw| advertised_mpi_types(&raw))
        .unwrap_or_default();
    let cluster_profile = load_discovered_cluster_profile(&context)?;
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
    let host_mpi_env = mpi
        .host_mpi
        .as_ref()
        .map(|host_mpi| host_mpi.env.to_pairs())
        .transpose()?
        .unwrap_or_default();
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
    if let Some(path) = script_out.as_ref() {
        write_script(path, &script)?;
        wrote_script = Some(path.clone());
    }

    let submit_result = if submit {
        prepare_runtime_plan(
            &smoke_plan,
            &PrepareOptions {
                enroot_bin: context.binaries.enroot.value.clone(),
                apptainer_bin: context.binaries.apptainer.value.clone(),
                singularity_bin: context.binaries.singularity.value.clone(),
                huggingface_cli_bin: context.huggingface_cli_bin.clone(),
                keep_failed_prep: false,
                force_rebuild: false,
                enroot_temp_dir: context.enroot_temp_dir.clone(),
            },
        )?;
        let script_file = match wrote_script.clone() {
            Some(path) => SmokeScriptFile::Explicit(path),
            None => SmokeScriptFile::temporary("fabric", &script)?,
        };
        let mut result = run_sbatch_wait(
            &context.binaries.sbatch.value,
            script_file.path(),
            Duration::from_secs(timeout_seconds),
        )?;
        result.service_log =
            read_smoke_service_log(&context.cwd, &result.stdout, service.name.as_str())?;
        result.checks = result
            .service_log
            .as_deref()
            .map(parse_smoke_check_records)
            .unwrap_or_default();
        Some(result)
    } else {
        None
    };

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
                println!("Fabric smoke service: {}", service.name);
                println!("checks: {}", resolved_checks.label());
                println!("requested MPI type: {requested_mpi_type}");
                println!(
                    "MPI profile: {}",
                    selected_mpi_profile.as_deref().unwrap_or("not set")
                );
                println!(
                    "MPI implementation: {}",
                    selected_implementation.as_deref().unwrap_or("not set")
                );
                if advertised_mpi_types.is_empty() {
                    println!("advertised MPI types: unavailable");
                } else {
                    println!("advertised MPI types: {}", advertised_mpi_types.join(", "));
                }
                for warning in &profile_warnings {
                    hpc_compose::diagnostics::warn(warning);
                }
                println!("expected ranks: {expected_ranks}");
                println!("host MPI bind paths: {}", host_mpi_bind_paths.len());
                for bind_path in &host_mpi_bind_paths {
                    println!("  bind: {bind_path}");
                }
                println!("host MPI env entries: {}", host_mpi_env.len());
                for (key, value) in &host_mpi_env {
                    println!("  env: {key}={value}");
                }
                println!("rendered srun: {rendered_srun}");
                if let Some(path) = wrote_script.as_ref() {
                    println!("script: {}", path.display());
                }
                if !submit {
                    println!("submit: skipped; pass --submit to run this probe");
                    if wrote_script.is_none() {
                        print!("{script}");
                    }
                }
                if let Some(result) = submit_result.as_ref() {
                    print!("{}", result.render_text());
                }
            }
        }
        OutputFormat::Json => {
            let checks = submit_result
                .as_ref()
                .map(|result| result.checks.clone())
                .unwrap_or(planned_checks);
            println!(
                "{}",
                crate::output::to_pretty_json(&FabricSmokeJsonOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    service: service.name.clone(),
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
                    selected_checks: resolved_checks.label(),
                    checks,
                    submitted: submit,
                    script_path: wrote_script,
                    script: (!submit).then_some(script),
                    result: submit_result.clone(),
                })?
            );
        }
    }

    if let Some(result) = submit_result
        && !result.success
    {
        // The environment failed a readiness probe: exit 3.
        return Err(crate::exit::EnvironmentError::new("fabric smoke probe failed").into());
    }
    Ok(())
}

pub(crate) fn doctor_readiness(
    context: ResolvedContext,
    format: Option<OutputFormat>,
    service_name: Option<String>,
    run: bool,
    log_file: Option<PathBuf>,
    timeout_seconds: Option<u64>,
    quiet: bool,
) -> Result<()> {
    if matches!(timeout_seconds, Some(0)) {
        bail!("doctor readiness --timeout must be at least 1s");
    }
    let output_format = output::resolve_output_format(format);
    let plan = load::load_plan_with_interpolation_vars_cache_default_and_resource_profiles(
        &context.compose_file.value,
        &context.interpolation_vars,
        Some(&context.cache_dir.value),
        &context.resource_profiles,
    )?;
    let runtime_plan = build_runtime_plan(&plan);
    let service = select_readiness_service(&runtime_plan, service_name.as_deref())?;
    let readiness = service
        .readiness
        .as_ref()
        .context("selected service does not define readiness")?;
    let description = describe_readiness_probe(readiness, timeout_seconds, log_file);
    let result = if run {
        Some(run_readiness_probe(&description)?)
    } else {
        None
    };
    let probe_passed = result.as_ref().is_none_or(|result| result.passed);
    let output = ReadinessDoctorOutput::new(service.name.clone(), run, description, result);

    match output_format {
        OutputFormat::Text => {
            if !quiet {
                print_readiness_doctor_text(&output);
            }
        }
        OutputFormat::Json => {
            println!("{}", crate::output::to_pretty_json(&output)?);
        }
    }

    if run && !probe_passed {
        // The readiness target is not reachable/ready: exit 3.
        return Err(crate::exit::EnvironmentError::new("readiness probe failed").into());
    }
    Ok(())
}

impl ReadinessDoctorOutput {
    fn new(
        service: String,
        ran: bool,
        description: ReadinessProbeDescription,
        result: Option<ReadinessProbeResult>,
    ) -> Self {
        let passed = result.as_ref().is_none_or(|result| result.passed);
        let mut diagnostics = result
            .as_ref()
            .map(|result| result.diagnostics.clone())
            .unwrap_or_default();
        if !ran {
            diagnostics.push(
                "--run was not passed; this command only explained the normalized probe"
                    .to_string(),
            );
        }
        Self {
            schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
            ok: !ran || passed,
            service,
            probe_type: description.probe_type,
            mode: if ran { "run" } else { "explain" },
            target: description.target,
            timeout_seconds: description.timeout_seconds,
            ran,
            passed,
            elapsed_seconds: result.as_ref().map(|result| result.elapsed_seconds),
            diagnostics,
            next_steps: readiness_next_steps(ran, passed),
            required_tool: description.required_tool,
            generated_behavior: description.generated_behavior,
        }
    }
}

fn readiness_next_steps(ran: bool, passed: bool) -> Vec<String> {
    if !ran {
        return vec![
            "Pass --run to evaluate the probe from the current host.".to_string(),
            "Use this only for an already running service, tunnel, tracked log, or login-node-visible endpoint.".to_string(),
        ];
    }
    if passed {
        vec!["The readiness target is reachable from this host.".to_string()]
    } else {
        vec![
            "Check that the service is already running and reachable from this host.".to_string(),
            "For log readiness, pass --log-file with the tracked service log path.".to_string(),
        ]
    }
}

fn print_readiness_doctor_text(output: &ReadinessDoctorOutput) {
    println!("readiness service: {}", output.service);
    println!("type: {}", output.probe_type);
    println!("mode: {}", output.mode);
    println!("target: {}", readiness_target_label(&output.target));
    println!("timeout: {}s", output.timeout_seconds);
    println!(
        "required tool: {}",
        output.required_tool.unwrap_or("none for host-side probe")
    );
    println!("generated behavior: {}", output.generated_behavior);
    println!("run: {}", if output.ran { "yes" } else { "no" });
    if output.ran {
        println!(
            "result: {}",
            if output.passed { "passed" } else { "failed" }
        );
        if let Some(elapsed) = output.elapsed_seconds {
            println!("elapsed: {elapsed:.3}s");
        }
    }
    if !output.diagnostics.is_empty() {
        println!("diagnostics:");
        for diagnostic in &output.diagnostics {
            println!("  - {diagnostic}");
        }
    }
    println!("next steps:");
    for step in &output.next_steps {
        println!("  - {step}");
    }
}

fn readiness_target_label(target: &hpc_compose::readiness_util::ReadinessProbeTarget) -> String {
    match target {
        hpc_compose::readiness_util::ReadinessProbeTarget::Sleep { seconds } => {
            format!("sleep {seconds}s")
        }
        hpc_compose::readiness_util::ReadinessProbeTarget::Tcp { host, port } => {
            format!("{host}:{port}")
        }
        hpc_compose::readiness_util::ReadinessProbeTarget::Log { pattern, log_file } => {
            format!(
                "pattern {:?} in {}",
                pattern,
                log_file
                    .as_ref()
                    .map(|path| path.display().to_string())
                    .unwrap_or_else(|| "<log file required for --run>".to_string())
            )
        }
        hpc_compose::readiness_util::ReadinessProbeTarget::Http {
            url,
            expected_status,
        } => {
            format!("{url} expecting HTTP {expected_status}")
        }
    }
}

pub(crate) struct FabricSmokeOptions {
    pub(crate) format: Option<OutputFormat>,
    pub(crate) service_name: Option<String>,
    pub(crate) checks: Option<String>,
    pub(crate) submit: bool,
    pub(crate) script_out: Option<PathBuf>,
    pub(crate) timeout_seconds: u64,
    pub(crate) quiet: bool,
}

fn doctor_cluster_report(
    output_format: OutputFormat,
    binaries: &ResolvedBinaries,
    cluster_report_out: Option<PathBuf>,
) -> Result<()> {
    let generated = generate_cluster_profile(binaries);
    let cwd = std::env::current_dir()?;
    let out_path = cluster_report_out.unwrap_or_else(|| default_cluster_profile_path(&cwd));
    let print_toml = out_path.as_os_str() == "-";
    if !print_toml {
        write_cluster_profile(&out_path, &generated.profile)?;
    }
    match output_format {
        OutputFormat::Text => {
            if print_toml {
                println!("{}", toml::to_string_pretty(&generated.profile)?);
            } else {
                println!("cluster profile: {}", out_path.display());
                print_cluster_profile_summary(&generated.profile);
                if generated.diagnostics.has_warnings() {
                    output::print_report(&generated.diagnostics, false);
                }
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&ClusterReportJsonOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    path: (!print_toml).then_some(out_path.as_path()),
                    wrote: !print_toml,
                    profile: &generated.profile,
                    diagnostics: generated.diagnostics.grouped(),
                })?
            );
        }
    }
    Ok(())
}

fn mpi_profile_warnings(
    profile: Option<MpiProfile>,
    requested_mpi_type: &str,
    advertised_mpi_types: &[String],
    discovered_mpi_installations: &[MpiInstallationProfile],
) -> Vec<String> {
    let Some(profile) = profile else {
        return Vec::new();
    };
    let mut warnings = Vec::new();
    if !mpi_type_compatible_with_profile(profile, requested_mpi_type) {
        warnings.push(format!(
            "profile '{}' usually expects {}, but x-slurm.mpi.type='{requested_mpi_type}' was requested",
            profile.as_str(),
            preferred_mpi_type_description(profile)
        ));
    }
    if !advertised_mpi_types.is_empty()
        && !advertised_mpi_types
            .iter()
            .any(|value| value == requested_mpi_type)
    {
        warnings.push(format!(
            "requested MPI type '{requested_mpi_type}' was not advertised by srun --mpi=list"
        ));
    }
    if !discovered_mpi_installations.is_empty()
        && discovered_mpi_installations
            .iter()
            .all(|install| install.implementation != profile.implementation())
    {
        warnings.push(format!(
            "no discovered MPI installation matches profile '{}'",
            profile.as_str()
        ));
    }
    warnings
}

#[derive(Debug, Clone, serde::Serialize, schemars::JsonSchema)]
struct MpiSmokeSubmitResult {
    success: bool,
    status: Option<i32>,
    stdout: String,
    stderr: String,
    service_log: Option<String>,
    checks: Vec<SmokeCheckRecord>,
    timed_out: bool,
}

impl MpiSmokeSubmitResult {
    fn render_text(&self) -> String {
        let mut output = String::new();
        output.push_str(&format!(
            "submit: {}\n",
            if self.success { "passed" } else { "failed" }
        ));
        if self.timed_out {
            output.push_str("timeout: yes\n");
        }
        if let Some(status) = self.status {
            output.push_str(&format!("exit status: {status}\n"));
        }
        if !self.stdout.trim().is_empty() {
            output.push_str("stdout:\n");
            output.push_str(&self.stdout);
            if !self.stdout.ends_with('\n') {
                output.push('\n');
            }
        }
        if !self.stderr.trim().is_empty() {
            output.push_str("stderr:\n");
            output.push_str(&self.stderr);
            if !self.stderr.ends_with('\n') {
                output.push('\n');
            }
        }
        if let Some(log) = self.service_log.as_ref()
            && !log.trim().is_empty()
        {
            output.push_str("service log:\n");
            output.push_str(log);
            if !log.ends_with('\n') {
                output.push('\n');
            }
        }
        if !self.checks.is_empty() {
            output.push_str("checks:\n");
            for check in &self.checks {
                output.push_str(&format!(
                    "  {}: {} ({})\n",
                    check.name,
                    check.status.as_str(),
                    check.reason
                ));
            }
        }
        output
    }
}

#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq, schemars::JsonSchema)]
struct SmokeCheckRecord {
    name: String,
    status: SmokeCheckStatus,
    reason: String,
    stdout: String,
    stderr: String,
}

#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
enum SmokeCheckStatus {
    Passed,
    Failed,
    Skipped,
}

impl SmokeCheckStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
        }
    }

    fn from_marker(value: &str) -> Option<Self> {
        match value {
            "passed" => Some(Self::Passed),
            "failed" => Some(Self::Failed),
            "skipped" => Some(Self::Skipped),
            _ => None,
        }
    }
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct MpiSmokeJsonOutput {
    pub(crate) schema_version: u32,
    service: String,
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
    submitted: bool,
    script_path: Option<PathBuf>,
    script: Option<String>,
    result: Option<MpiSmokeSubmitResult>,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct FabricSmokeJsonOutput {
    pub(crate) schema_version: u32,
    service: String,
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
    selected_checks: String,
    checks: Vec<SmokeCheckRecord>,
    submitted: bool,
    script_path: Option<PathBuf>,
    script: Option<String>,
    result: Option<MpiSmokeSubmitResult>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum FabricCheck {
    Mpi,
    Nccl,
    Ucx,
    Ofi,
}

impl FabricCheck {
    fn parse(value: &str) -> Result<Self> {
        match value {
            "mpi" => Ok(Self::Mpi),
            "nccl" => Ok(Self::Nccl),
            "ucx" => Ok(Self::Ucx),
            "ofi" => Ok(Self::Ofi),
            other => bail!(
                "unknown fabric smoke check '{other}'; use auto, mpi, nccl, ucx, ofi, or a comma-separated list"
            ),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Mpi => "mpi",
            Self::Nccl => "nccl",
            Self::Ucx => "ucx",
            Self::Ofi => "ofi",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum FabricCheckSelection {
    Auto,
    Explicit(BTreeSet<FabricCheck>),
}

impl FabricCheckSelection {
    fn parse(raw: Option<&str>) -> Result<Self> {
        let Some(raw) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
            return Ok(Self::Auto);
        };
        if raw == "auto" {
            return Ok(Self::Auto);
        }
        let mut checks = BTreeSet::new();
        for item in raw.split(',') {
            let trimmed = item.trim();
            if trimmed.is_empty() {
                bail!("fabric smoke checks must not contain empty entries");
            }
            if trimmed == "auto" {
                bail!("fabric smoke check 'auto' cannot be combined with explicit checks");
            }
            checks.insert(FabricCheck::parse(trimmed)?);
        }
        Ok(Self::Explicit(checks))
    }

    fn resolve(&self, service: &RuntimeService, plan: &RuntimePlan) -> ResolvedFabricChecks {
        match self {
            Self::Auto => {
                let mut checks = vec![FabricCheck::Mpi, FabricCheck::Ucx, FabricCheck::Ofi];
                let nccl_required = gpu_resources_requested(service, plan);
                if nccl_required {
                    checks.insert(1, FabricCheck::Nccl);
                }
                ResolvedFabricChecks {
                    checks,
                    explicit_nccl: false,
                    explicit_ucx: false,
                    explicit_ofi: false,
                    nccl_enabled_without_gpu: false,
                }
            }
            Self::Explicit(values) => {
                let checks = values.iter().copied().collect::<Vec<_>>();
                ResolvedFabricChecks {
                    checks,
                    explicit_nccl: values.contains(&FabricCheck::Nccl),
                    explicit_ucx: values.contains(&FabricCheck::Ucx),
                    explicit_ofi: values.contains(&FabricCheck::Ofi),
                    nccl_enabled_without_gpu: values.contains(&FabricCheck::Nccl)
                        && !gpu_resources_requested(service, plan),
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
struct ResolvedFabricChecks {
    checks: Vec<FabricCheck>,
    explicit_nccl: bool,
    explicit_ucx: bool,
    explicit_ofi: bool,
    nccl_enabled_without_gpu: bool,
}

impl ResolvedFabricChecks {
    fn label(&self) -> String {
        self.checks
            .iter()
            .map(|check| check.name())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

fn run_doctor(binaries: &ResolvedBinaries, active_cache_dir: Option<&Path>) -> Report {
    let mut items = Vec::new();

    check_slurm(&mut items, binaries);
    check_enroot(&mut items, binaries.enroot.value.as_str());
    check_optional_runtime(&mut items, "apptainer", binaries.apptainer.value.as_str());
    check_optional_runtime(
        &mut items,
        "singularity",
        binaries.singularity.value.as_str(),
    );
    check_pyxis(&mut items, binaries.srun.value.as_str());
    check_gpu(&mut items);
    check_cache_dir(&mut items, active_cache_dir);
    check_completions(&mut items);

    Report {
        items,
        ..Report::default()
    }
}

fn print_cluster_profile_summary(profile: &ClusterProfile) {
    println!("  partitions: {}", profile.partitions.len());
    println!(
        "  runtimes: pyxis={} apptainer={} singularity={} host={}",
        profile.runtimes.pyxis,
        profile.runtimes.apptainer,
        profile.runtimes.singularity,
        profile.runtimes.host
    );
    if !profile.mpi_types.is_empty() {
        println!("  mpi: {}", profile.mpi_types.join(", "));
    }
    if !profile.mpi_installations.is_empty() {
        println!("  mpi installations: {}", profile.mpi_installations.len());
    }
}

/// Builds a "service not found" message that lists the available services and a
/// nearest-match suggestion, reusing [`crate::suggest::nearest_default`].
fn service_not_found_message(plan: &RuntimePlan, name: &str, location: &str) -> String {
    let available: Vec<&str> = plan
        .ordered_services
        .iter()
        .map(|service| service.name.as_str())
        .collect();
    let mut message = format!("service '{name}' was not found in {location}");
    if let Some(suggestion) = crate::suggest::nearest_default(name, &available) {
        message.push_str(&format!("; did you mean '{suggestion}'?"));
    }
    if !available.is_empty() {
        message.push_str(&format!(" (available: {})", available.join(", ")));
    }
    message
}

fn select_mpi_service<'a>(
    plan: &'a RuntimePlan,
    requested: Option<&str>,
) -> Result<&'a RuntimeService> {
    if let Some(name) = requested {
        let service = plan
            .ordered_services
            .iter()
            .find(|service| service.name == name)
            .with_context(|| service_not_found_message(plan, name, "the compose plan"))?;
        if service.slurm.mpi.is_none() {
            bail!("service '{name}' does not define x-slurm.mpi");
        }
        return Ok(service);
    }

    let services = plan
        .ordered_services
        .iter()
        .filter(|service| service.slurm.mpi.is_some())
        .collect::<Vec<_>>();
    match services.as_slice() {
        [service] => Ok(*service),
        [] => bail!("doctor --mpi-smoke requires at least one service with x-slurm.mpi"),
        _ => bail!(
            "doctor --mpi-smoke found multiple MPI services; pass --service with one of: {}",
            services
                .iter()
                .map(|service| service.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn select_readiness_service<'a>(
    plan: &'a RuntimePlan,
    requested: Option<&str>,
) -> Result<&'a RuntimeService> {
    if let Some(name) = requested {
        let service = plan
            .ordered_services
            .iter()
            .find(|service| service.name == name)
            .with_context(|| service_not_found_message(plan, name, "the compose plan"))?;
        if service.readiness.is_none() {
            bail!("service '{name}' does not define readiness");
        }
        return Ok(service);
    }

    let services = plan
        .ordered_services
        .iter()
        .filter(|service| service.readiness.is_some())
        .collect::<Vec<_>>();
    match services.as_slice() {
        [service] => Ok(*service),
        [] => bail!("doctor readiness requires at least one service with readiness"),
        _ => bail!(
            "doctor readiness found multiple readiness services; pass --service with one of: {}",
            services
                .iter()
                .map(|service| service.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn build_mpi_smoke_plan(
    plan: &RuntimePlan,
    service_name: &str,
    expected_ranks: u32,
) -> Result<RuntimePlan> {
    build_smoke_plan(
        plan,
        service_name,
        "mpi-smoke",
        mpi_smoke_shell(expected_ranks),
    )
}

fn build_fabric_smoke_plan(
    plan: &RuntimePlan,
    service_name: &str,
    expected_ranks: u32,
    checks: &ResolvedFabricChecks,
) -> Result<RuntimePlan> {
    build_smoke_plan(
        plan,
        service_name,
        "fabric-smoke",
        fabric_smoke_shell(expected_ranks, checks),
    )
}

fn build_smoke_plan(
    plan: &RuntimePlan,
    service_name: &str,
    suffix: &str,
    shell: String,
) -> Result<RuntimePlan> {
    let service = plan
        .ordered_services
        .iter()
        .find(|service| service.name == service_name)
        .with_context(|| service_not_found_message(plan, service_name, "the runtime plan"))?;
    let mut smoke_service = service.clone();
    smoke_service.execution = ExecutionSpec::Shell(shell);
    smoke_service.working_dir = None;
    smoke_service.depends_on = Vec::new();
    smoke_service.readiness = None;
    smoke_service.failure_policy = ServiceFailurePolicy::default();
    smoke_service.slurm.prologue = None;
    smoke_service.slurm.epilogue = None;
    smoke_service.slurm.scratch = None;

    let smoke_slurm = SlurmConfig {
        job_name: Some(format!("{}-{suffix}", plan.name)),
        partition: plan.slurm.partition.clone(),
        account: plan.slurm.account.clone(),
        qos: plan.slurm.qos.clone(),
        reservation: plan.slurm.reservation.clone(),
        licenses: plan.slurm.licenses.clone(),
        time: plan.slurm.time.clone(),
        nodes: plan.slurm.nodes,
        ntasks: plan.slurm.ntasks,
        ntasks_per_node: plan.slurm.ntasks_per_node,
        cpus_per_task: plan.slurm.cpus_per_task,
        mem: plan.slurm.mem.clone(),
        gres: plan.slurm.gres.clone(),
        gpus: plan.slurm.gpus,
        gpus_per_node: plan.slurm.gpus_per_node,
        gpus_per_task: plan.slurm.gpus_per_task,
        cpus_per_gpu: plan.slurm.cpus_per_gpu,
        mem_per_gpu: plan.slurm.mem_per_gpu.clone(),
        gpu_bind: plan.slurm.gpu_bind.clone(),
        cpu_bind: plan.slurm.cpu_bind.clone(),
        mem_bind: plan.slurm.mem_bind.clone(),
        distribution: plan.slurm.distribution.clone(),
        hint: plan.slurm.hint.clone(),
        constraint: plan.slurm.constraint.clone(),
        ..SlurmConfig::default()
    };
    Ok(RuntimePlan {
        name: format!("{}-{suffix}", plan.name),
        cache_dir: plan.cache_dir.clone(),
        runtime: plan.runtime.clone(),
        slurm: smoke_slurm,
        ordered_services: vec![smoke_service],
    })
}

fn mpi_expected_ranks(service: &RuntimeService) -> u32 {
    service
        .slurm
        .mpi
        .as_ref()
        .and_then(|mpi| mpi.expected_ranks)
        .unwrap_or_else(|| resolved_rank_count(service))
}

fn mpi_smoke_shell(expected_ranks: u32) -> String {
    format!(
        r#"expected_ranks={expected_ranks}
rank="${{SLURM_PROCID:-${{PMI_RANK:-${{PMIX_RANK:-unknown}}}}}}"
size="${{SLURM_NTASKS:-${{PMI_SIZE:-${{PMIX_SIZE:-${{SLURM_STEP_NUM_TASKS:-}}}}}}}}"
echo "hpc-compose MPI smoke rank=$rank size=${{size:-unknown}} expected=$expected_ranks"
echo "observed_rank_count=${{size:-unknown}}"
echo "rank_variables SLURM_PROCID=${{SLURM_PROCID:-}} SLURM_LOCALID=${{SLURM_LOCALID:-}} SLURM_NODEID=${{SLURM_NODEID:-}} PMI_RANK=${{PMI_RANK:-}} PMI_SIZE=${{PMI_SIZE:-}} PMIX_RANK=${{PMIX_RANK:-}} PMIX_NAMESPACE=${{PMIX_NAMESPACE:-}}"
for mpi_version_cmd in ompi_info mpichversion impi_info mpirun mpiexec; do
  if command -v "$mpi_version_cmd" >/dev/null 2>&1; then
    echo "mpi_version_command=$mpi_version_cmd"
    case "$mpi_version_cmd" in
      impi_info) "$mpi_version_cmd" -v || true ;;
      *) "$mpi_version_cmd" --version || "$mpi_version_cmd" -v || true ;;
    esac
    break
  fi
done
if [ -z "$size" ]; then
  echo "MPI smoke could not determine launched rank count from Slurm/PMI environment" >&2
  exit 17
fi
if [ "$size" != "$expected_ranks" ]; then
  echo "MPI smoke expected $expected_ranks ranks but launch reports $size" >&2
  exit 18
fi
if command -v python3 >/dev/null 2>&1; then
  py_status=0
  python3 - "$expected_ranks" <<'PY' || py_status=$?
import sys
expected = int(sys.argv[1])
try:
    from mpi4py import MPI
except ModuleNotFoundError as exc:
    if exc.name == "mpi4py":
        sys.exit(77)
    raise
comm = MPI.COMM_WORLD
size = comm.Get_size()
rank = comm.Get_rank()
print(f"mpi4py MPI_Init smoke rank={{rank}} size={{size}} expected={{expected}}", flush=True)
if size != expected:
    sys.exit(19)
observed = comm.allreduce(rank + 1, op=MPI.SUM)
expected_sum = expected * (expected + 1) // 2
print(f"mpi4py allreduce smoke observed={{observed}} expected={{expected_sum}}", flush=True)
if observed != expected_sum:
    sys.exit(20)
PY
  case "$py_status" in
    0) ;;
    77) echo "WARN: mpi4py not installed; Slurm/PMI rank environment smoke passed but MPI_Init was not tested" >&2 ;;
    *) exit "$py_status" ;;
  esac
else
  echo "WARN: python3 not found; Slurm/PMI rank environment smoke passed but MPI_Init was not tested" >&2
fi
"#
    )
}

fn fabric_smoke_shell(expected_ranks: u32, checks: &ResolvedFabricChecks) -> String {
    let mut body = format!(
        r#"expected_ranks={expected_ranks}
record_smoke_check() {{
  name="$1"
  status="$2"
  shift 2
  reason="$*"
  printf 'HPC_COMPOSE_SMOKE_CHECK\t%s\t%s\t%s\n' "$name" "$status" "$reason"
}}
run_mpi_smoke_check() {{
  echo "hpc-compose MPI/fabric smoke"
  rank="${{SLURM_PROCID:-${{PMI_RANK:-${{PMIX_RANK:-unknown}}}}}}"
  size="${{SLURM_NTASKS:-${{PMI_SIZE:-${{PMIX_SIZE:-${{SLURM_STEP_NUM_TASKS:-}}}}}}}}"
  echo "hpc-compose MPI smoke rank=$rank size=${{size:-unknown}} expected=$expected_ranks"
  echo "observed_rank_count=${{size:-unknown}}"
  echo "rank_variables SLURM_PROCID=${{SLURM_PROCID:-}} SLURM_LOCALID=${{SLURM_LOCALID:-}} SLURM_NODEID=${{SLURM_NODEID:-}} PMI_RANK=${{PMI_RANK:-}} PMI_SIZE=${{PMI_SIZE:-}} PMIX_RANK=${{PMIX_RANK:-}} PMIX_NAMESPACE=${{PMIX_NAMESPACE:-}}"
  for mpi_version_cmd in ompi_info mpichversion impi_info mpirun mpiexec; do
    if command -v "$mpi_version_cmd" >/dev/null 2>&1; then
      echo "mpi_version_command=$mpi_version_cmd"
      case "$mpi_version_cmd" in
        impi_info) "$mpi_version_cmd" -v || true ;;
        *) "$mpi_version_cmd" --version || "$mpi_version_cmd" -v || true ;;
      esac
      break
    fi
  done
  if [ -z "$size" ]; then
    record_smoke_check mpi failed "could not determine launched rank count from Slurm/PMI environment"
    echo "MPI smoke could not determine launched rank count from Slurm/PMI environment" >&2
    exit 17
  fi
  if [ "$size" != "$expected_ranks" ]; then
    record_smoke_check mpi failed "expected $expected_ranks ranks but launch reports $size"
    echo "MPI smoke expected $expected_ranks ranks but launch reports $size" >&2
    exit 18
  fi
  mpi_reason="rank environment matched expected ranks"
  if command -v python3 >/dev/null 2>&1; then
    py_status=0
    python3 - "$expected_ranks" <<'PY' || py_status=$?
import sys
expected = int(sys.argv[1])
try:
    from mpi4py import MPI
except ModuleNotFoundError as exc:
    if exc.name == "mpi4py":
        sys.exit(77)
    raise
comm = MPI.COMM_WORLD
size = comm.Get_size()
rank = comm.Get_rank()
print(f"mpi4py MPI_Init smoke rank={{rank}} size={{size}} expected={{expected}}", flush=True)
if size != expected:
    sys.exit(19)
observed = comm.allreduce(rank + 1, op=MPI.SUM)
expected_sum = expected * (expected + 1) // 2
print(f"mpi4py allreduce smoke observed={{observed}} expected={{expected_sum}}", flush=True)
if observed != expected_sum:
    sys.exit(20)
PY
    case "$py_status" in
      0) mpi_reason="rank environment and mpi4py allreduce passed" ;;
      77) echo "WARN: mpi4py not installed; Slurm/PMI rank environment smoke passed but MPI_Init was not tested" >&2 ;;
      *) record_smoke_check mpi failed "mpi4py MPI_Init/allreduce failed with exit $py_status"; exit "$py_status" ;;
    esac
  else
    echo "WARN: python3 not found; Slurm/PMI rank environment smoke passed but MPI_Init was not tested" >&2
  fi
  record_smoke_check mpi passed "$mpi_reason"
}}
run_nccl_smoke_check() {{
  required="$1"
  echo "hpc-compose NCCL smoke"
  if command -v nvidia-smi >/dev/null 2>&1; then
    nvidia-smi || true
  fi
  if command -v all_reduce_perf >/dev/null 2>&1; then
    all_reduce_perf -b 8 -e 64M -f 2 -g 1
    record_smoke_check nccl passed "all_reduce_perf completed"
  elif [ "$required" = "1" ]; then
    record_smoke_check nccl failed "all_reduce_perf not found"
    echo "NCCL smoke requires all_reduce_perf but it was not found" >&2
    exit 31
  else
    record_smoke_check nccl skipped "all_reduce_perf not found"
  fi
}}
run_ucx_smoke_check() {{
  required="$1"
  echo "hpc-compose UCX/IB smoke"
  found=0
  if command -v ucx_info >/dev/null 2>&1; then
    ucx_info -v || true
    found=1
  fi
  if command -v ibstat >/dev/null 2>&1; then
    ibstat || true
    found=1
  fi
  if command -v ibv_devinfo >/dev/null 2>&1; then
    ibv_devinfo || true
    found=1
  fi
  if [ "$found" = "1" ]; then
    record_smoke_check ucx passed "UCX or InfiniBand diagnostics completed"
  elif [ "$required" = "1" ]; then
    record_smoke_check ucx failed "ucx_info, ibstat, and ibv_devinfo not found"
    echo "UCX smoke requires ucx_info, ibstat, or ibv_devinfo but none were found" >&2
    exit 32
  else
    record_smoke_check ucx skipped "ucx_info, ibstat, and ibv_devinfo not found"
  fi
}}
run_ofi_smoke_check() {{
  required="$1"
  echo "hpc-compose OFI smoke"
  if command -v fi_info >/dev/null 2>&1; then
    fi_info || true
    record_smoke_check ofi passed "fi_info completed"
  elif [ "$required" = "1" ]; then
    record_smoke_check ofi failed "fi_info not found"
    echo "OFI smoke requires fi_info but it was not found" >&2
    exit 33
  else
    record_smoke_check ofi skipped "fi_info not found"
  fi
}}
"#
    );
    for check in &checks.checks {
        match check {
            FabricCheck::Mpi => body.push_str("run_mpi_smoke_check\n"),
            FabricCheck::Nccl => {
                if checks.nccl_enabled_without_gpu {
                    body.push_str(
                        "echo \"WARN: explicit NCCL check requested without declared GPU resources\" >&2\n",
                    );
                }
                body.push_str(&format!(
                    "run_nccl_smoke_check {}\n",
                    if checks.explicit_nccl { "1" } else { "0" }
                ));
            }
            FabricCheck::Ucx => body.push_str(&format!(
                "run_ucx_smoke_check {}\n",
                if checks.explicit_ucx { "1" } else { "0" }
            )),
            FabricCheck::Ofi => body.push_str(&format!(
                "run_ofi_smoke_check {}\n",
                if checks.explicit_ofi { "1" } else { "0" }
            )),
        }
    }
    body
}

fn gpu_resources_requested(service: &RuntimeService, plan: &RuntimePlan) -> bool {
    service.slurm.gpus.is_some()
        || service.slurm.gres.as_deref().is_some_and(|value| {
            value
                .split(',')
                .any(|part| part.trim_start().starts_with("gpu"))
        })
        || service.slurm.gpus_per_node.is_some()
        || service.slurm.gpus_per_task.is_some()
        || service.slurm.cpus_per_gpu.is_some()
        || service.slurm.mem_per_gpu.is_some()
        || plan.slurm.gpus.is_some()
        || plan.slurm.gres.as_deref().is_some_and(|value| {
            value
                .split(',')
                .any(|part| part.trim_start().starts_with("gpu"))
        })
        || plan.slurm.gpus_per_node.is_some()
        || plan.slurm.gpus_per_task.is_some()
        || plan.slurm.cpus_per_gpu.is_some()
        || plan.slurm.mem_per_gpu.is_some()
}

fn parse_smoke_check_records(log: &str) -> Vec<SmokeCheckRecord> {
    log.lines()
        .filter_map(|line| {
            let rest = line.strip_prefix("HPC_COMPOSE_SMOKE_CHECK\t")?;
            let mut parts = rest.splitn(3, '\t');
            let name = parts.next()?.to_string();
            let status = SmokeCheckStatus::from_marker(parts.next()?)?;
            let reason = parts.next().unwrap_or_default().to_string();
            Some(SmokeCheckRecord {
                name,
                status,
                reason,
                stdout: String::new(),
                stderr: String::new(),
            })
        })
        .collect()
}

fn write_script(path: &Path, script: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create {}", parent.display()))?;
    }
    crate::secure_io::write_atomic(path, script, true)
        .with_context(|| format!("failed to write {}", path.display()))
}

enum SmokeScriptFile {
    Explicit(PathBuf),
    Temporary(PathBuf),
}

impl SmokeScriptFile {
    fn temporary(kind: &str, script: &str) -> Result<Self> {
        let temp_dir = env::temp_dir();
        let mut last_collision = None;
        for _ in 0..16 {
            let counter = SMOKE_SCRIPT_COUNTER.fetch_add(1, Ordering::Relaxed);
            let nanos = crate::time_util::unix_timestamp_nanos();
            let path = temp_dir.join(format!(
                "hpc-compose-{kind}-smoke-{}-{nanos}-{counter}.sbatch",
                std::process::id()
            ));
            match crate::secure_io::write_exclusive(&path, script, true) {
                Ok(()) => return Ok(Self::Temporary(path)),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    last_collision = Some(error);
                }
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("failed to write {}", path.display()));
                }
            }
        }
        Err(last_collision.unwrap_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "could not create a unique temporary smoke script",
            )
        }))
        .context("failed to create a temporary smoke script")
    }

    fn path(&self) -> &Path {
        match self {
            Self::Explicit(path) | Self::Temporary(path) => path,
        }
    }
}

impl Drop for SmokeScriptFile {
    fn drop(&mut self) {
        if let Self::Temporary(path) = self {
            let _ = fs::remove_file(path);
        }
    }
}

fn run_sbatch_wait(
    sbatch_bin: &str,
    script_path: &Path,
    timeout: Duration,
) -> Result<MpiSmokeSubmitResult> {
    let mut child = spawn_sbatch_wait(sbatch_bin, script_path)?;
    let start = Instant::now();
    loop {
        if child.try_wait()?.is_some() {
            let output = child.wait_with_output()?;
            return Ok(MpiSmokeSubmitResult {
                success: output.status.success(),
                status: output.status.code(),
                stdout: String::from_utf8_lossy(&output.stdout).to_string(),
                stderr: String::from_utf8_lossy(&output.stderr).to_string(),
                service_log: None,
                checks: Vec::new(),
                timed_out: false,
            });
        }
        if start.elapsed() >= timeout {
            let _ = child.kill();
            let output = child.wait_with_output()?;
            return Ok(MpiSmokeSubmitResult {
                success: false,
                status: output.status.code(),
                stdout: String::from_utf8_lossy(&output.stdout).to_string(),
                stderr: String::from_utf8_lossy(&output.stderr).to_string(),
                service_log: None,
                checks: Vec::new(),
                timed_out: true,
            });
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn spawn_sbatch_wait(sbatch_bin: &str, script_path: &Path) -> Result<Child> {
    for attempt in 0..5 {
        match Command::new(sbatch_bin)
            .arg("--wait")
            .arg(script_path)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
        {
            Ok(child) => return Ok(child),
            Err(err) if err.raw_os_error() == Some(26) && attempt < 4 => {
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to run '{sbatch_bin} --wait {}'",
                        script_path.display()
                    )
                });
            }
        }
    }
    unreachable!("spawn loop returns on success or final error")
}

fn read_smoke_service_log(
    cwd: &Path,
    sbatch_stdout: &str,
    service_name: &str,
) -> Result<Option<String>> {
    let Some(job_id) = parse_submitted_job_id(sbatch_stdout) else {
        return Ok(None);
    };
    let path =
        crate::tracked_paths::latest_logs_dir(&crate::tracked_paths::runtime_job_root(cwd, job_id))
            .join(log_file_name_for_service(service_name));
    match fs::read_to_string(&path) {
        Ok(contents) => Ok(Some(contents)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("failed to read {}", path.display())),
    }
}

fn parse_submitted_job_id(output: &str) -> Option<&str> {
    output
        .split_whitespace()
        .collect::<Vec<_>>()
        .windows(4)
        .find_map(|window| {
            (window[0] == "Submitted" && window[1] == "batch" && window[2] == "job")
                .then(|| window.get(3).copied())
                .flatten()
        })
        .or_else(|| {
            output
                .split_whitespace()
                .find(|token| token.chars().all(|ch| ch.is_ascii_digit()))
        })
}

fn check_slurm(items: &mut Vec<Item>, binaries: &ResolvedBinaries) {
    let sbatch_out = run_capture(binaries.sbatch.value.as_str(), &["--version"]);
    match sbatch_out {
        Some(version) => items.push(Item {
            level: Level::Ok,
            message: format!("sbatch: {version}"),
            remediation: None,
        }),
        None => items.push(Item {
            level: Level::Error,
            message: "sbatch not found".into(),
            remediation: Some("Install Slurm workload manager".into()),
        }),
    }

    let srun_out = run_capture(binaries.srun.value.as_str(), &["--version"]);
    match srun_out {
        Some(version) => items.push(Item {
            level: Level::Ok,
            message: format!("srun: {version}"),
            remediation: None,
        }),
        None => items.push(Item {
            level: Level::Error,
            message: "srun not found".into(),
            remediation: Some("Install Slurm workload manager".into()),
        }),
    }

    let squeue_out = run_capture(binaries.squeue.value.as_str(), &["--version"]);
    match squeue_out {
        Some(version) => items.push(Item {
            level: Level::Ok,
            message: format!("squeue: {version}"),
            remediation: None,
        }),
        None => items.push(Item {
            level: Level::Warn,
            message: "squeue not found".into(),
            remediation: Some("squeue is needed for live status and watch".into()),
        }),
    }

    let sacct_out = run_capture(binaries.sacct.value.as_str(), &["--version"]);
    match sacct_out {
        Some(version) => items.push(Item {
            level: Level::Ok,
            message: format!("sacct: {version}"),
            remediation: None,
        }),
        None => items.push(Item {
            level: Level::Warn,
            message: "sacct not found".into(),
            remediation: Some("sacct is needed for post-job status and stats".into()),
        }),
    }

    let scancel_out = run_capture(binaries.scancel.value.as_str(), &["--version"]);
    match scancel_out {
        Some(version) => items.push(Item {
            level: Level::Ok,
            message: format!("scancel: {version}"),
            remediation: None,
        }),
        None => items.push(Item {
            level: Level::Warn,
            message: "scancel not found".into(),
            remediation: Some("scancel is needed for the cancel/down commands".into()),
        }),
    }
}

fn check_enroot(items: &mut Vec<Item>, enroot_bin: &str) {
    let version = run_capture(enroot_bin, &["version"]);
    match version {
        Some(v) => items.push(Item {
            level: Level::Ok,
            message: format!("enroot: {v}"),
            remediation: None,
        }),
        None => items.push(Item {
            level: Level::Error,
            message: "enroot not found".into(),
            remediation: Some("Install Enroot and ensure 'enroot' is on PATH".into()),
        }),
    }
}

fn check_optional_runtime(items: &mut Vec<Item>, name: &str, runtime_bin: &str) {
    let version =
        run_capture(runtime_bin, &["--version"]).or_else(|| run_capture(runtime_bin, &["version"]));
    match version {
        Some(v) => items.push(Item {
            level: Level::Ok,
            message: format!("{name}: {v}"),
            remediation: None,
        }),
        None => items.push(Item {
            level: Level::Warn,
            message: format!("{name} not found"),
            remediation: Some(format!("Only needed when using runtime.backend={name}")),
        }),
    }
}

fn check_pyxis(items: &mut Vec<Item>, srun_bin: &str) {
    match process_probe::capture(srun_bin, &["--help"], "srun") {
        Ok(output) => {
            let text = String::from_utf8_lossy(&output.stdout).to_string()
                + &String::from_utf8_lossy(&output.stderr);
            if text.contains("--container-image") {
                items.push(Item {
                    level: Level::Ok,
                    message: "Pyxis: available".into(),
                    remediation: None,
                });
            } else {
                items.push(Item {
                    level: Level::Error,
                    message:
                        "Pyxis not available (srun --help does not advertise --container-image)"
                            .into(),
                    remediation: Some("Install or enable the Pyxis Slurm plugin".into()),
                });
            }
        }
        Err(_) => items.push(Item {
            level: Level::Error,
            message: "Pyxis not available (failed to run srun --help)".into(),
            remediation: Some("Install or enable the Pyxis Slurm plugin".into()),
        }),
    }
}

fn check_gpu(items: &mut Vec<Item>) {
    let output = process_probe::capture("nvidia-smi", &["-L"], "nvidia-smi");
    match output {
        Ok(out) if out.status.success() => {
            let count = String::from_utf8_lossy(&out.stdout)
                .lines()
                .filter(|l| l.contains("GPU"))
                .count();
            items.push(Item {
                level: Level::Ok,
                message: format!("GPU: {count} device(s) detected"),
                remediation: None,
            });
        }
        _ => items.push(Item {
            level: Level::Warn,
            message: "nvidia-smi not available".into(),
            remediation: Some("GPU metrics collection requires nvidia-smi".into()),
        }),
    }
}

fn check_cache_dir(items: &mut Vec<Item>, active_cache_dir: Option<&Path>) {
    let cache_dir = active_cache_dir.map(Path::to_path_buf).unwrap_or_else(|| {
        env::var("XDG_CACHE_HOME")
            .map(PathBuf::from)
            .ok()
            .or_else(|| {
                env::var("HOME")
                    .ok()
                    .map(|h| PathBuf::from(h).join(".cache"))
            })
            .unwrap_or_else(|| PathBuf::from("/tmp"))
            .join("hpc-compose")
    });

    if let Err(e) = std::fs::create_dir_all(&cache_dir) {
        items.push(Item {
            level: Level::Error,
            message: format!("cache dir {}: cannot create ({e})", cache_dir.display()),
            remediation: Some("Ensure the cache directory path is writable".into()),
        });
        return;
    }

    let probe = cache_dir.join(".doctor-probe");
    match std::fs::write(&probe, b"test") {
        Ok(()) => {
            let _ = std::fs::remove_file(&probe);
            items.push(Item {
                level: Level::Ok,
                message: format!("cache dir: {} (writable)", cache_dir.display()),
                remediation: None,
            });
        }
        Err(e) => items.push(Item {
            level: Level::Error,
            message: format!("cache dir {}: not writable ({e})", cache_dir.display()),
            remediation: Some("Ensure the cache directory is writable".into()),
        }),
    }
}

fn check_completions(items: &mut Vec<Item>) {
    let home = env::var("HOME").ok().map(PathBuf::from);
    let Some(home) = home else {
        return;
    };

    let shell_rcs = [(home.join(".bashrc"), "bash"), (home.join(".zshrc"), "zsh")];

    let mut found = false;
    for (rc_path, shell) in &shell_rcs {
        if let Ok(contents) = std::fs::read_to_string(rc_path)
            && contents.contains("hpc-compose")
        {
            items.push(Item {
                level: Level::Ok,
                message: format!("shell completions: found in {shell} config"),
                remediation: None,
            });
            found = true;
            break;
        }
    }

    if !found {
        items.push(Item {
            level: Level::Warn,
            message: "shell completions: not found".into(),
            remediation: Some("Run 'hpc-compose completions bash >> ~/.bashrc' or 'hpc-compose completions zsh >> ~/.zshrc'".into()),
        });
    }
}

fn run_capture(bin: &str, args: &[&str]) -> Option<String> {
    let output = process_probe::capture(bin, args, bin).ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if stdout.is_empty() {
        None
    } else {
        Some(stdout)
    }
}

fn print_doctor_report(report: &Report) {
    if crate::platform::is_macos() {
        println!("  macOS detected: this is an authoring-only platform.");
        println!("    Slurm/Enroot runtime tools are expected to be absent here; run runtime");
        println!(
            "    commands (up/doctor/preflight) from a Linux Slurm login node. See the Support Matrix."
        );
    }
    let grouped = report.grouped();
    for item in &grouped.passed_checks {
        println!("  {} {}", crate::term::symbol_ok(), item.message);
    }
    for item in &grouped.actionable_warnings {
        println!("  {} {}", crate::term::styled_warning("WARN"), item.message);
        if let Some(ref remediation) = item.remediation {
            println!("    remediation: {remediation}");
        }
    }
    for item in &grouped.blockers {
        println!("  {} {}", crate::term::styled_error("FAIL"), item.message);
        if let Some(ref remediation) = item.remediation {
            println!("    remediation: {remediation}");
        }
    }
    println!(
        "\nSummary: {} passed, {} warnings, {} errors",
        grouped.summary.passed_checks,
        grouped.summary.actionable_warnings,
        grouped.summary.blockers
    );
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use hpc_compose::context::{ResolvedValue, ValueSource};
    use hpc_compose::planner::{ImageSource, ServicePlacement};
    use hpc_compose::spec::{MpiConfig, MpiLauncher, MpiType, RuntimeConfig, ServiceSlurmConfig};

    fn normalize_pretty_field(
        document: &str,
        field: &str,
        nested_document: &str,
        marker: &str,
    ) -> String {
        let mut lines = nested_document.lines();
        let first = lines.next().expect("nested JSON has a first line");
        let indented = std::iter::once(first.to_string())
            .chain(lines.map(|line| format!("  {line}")))
            .collect::<Vec<_>>()
            .join("\n");
        let needle = format!("  \"{field}\": {indented}");
        assert!(document.contains(&needle), "missing nested field {field}");
        document.replacen(&needle, &format!("  \"{field}\": \"{marker}\""), 1)
    }

    #[test]
    fn doctor_outputs_preserve_exact_pretty_json_bytes() {
        let profile = ClusterProfile::default();
        let diagnostics = Report::default().grouped();
        let profile_json =
            crate::output::to_pretty_json(&profile).expect("serialize cluster profile fixture");
        let diagnostics_json = crate::output::to_pretty_json(&diagnostics)
            .expect("serialize cluster diagnostics fixture");
        let cluster = ClusterReportJsonOutput {
            schema_version: 1,
            path: None,
            wrote: false,
            profile: &profile,
            diagnostics,
        };
        let actual = crate::output::to_pretty_json(&cluster)
            .expect("serialize cluster report output fixture");
        assert!(!actual.ends_with('\n'));
        let actual = normalize_pretty_field(&actual, "profile", &profile_json, "<profile>");
        let actual =
            normalize_pretty_field(&actual, "diagnostics", &diagnostics_json, "<diagnostics>");
        let expected = r#"{
  "schema_version": 1,
  "path": null,
  "wrote": false,
  "profile": "<profile>",
  "diagnostics": "<diagnostics>"
}"#;
        assert_eq!(actual, expected);

        let readiness = ReadinessDoctorOutput::new(
            "app".to_string(),
            false,
            ReadinessProbeDescription {
                probe_type: "log",
                target: hpc_compose::readiness_util::ReadinessProbeTarget::Log {
                    pattern: "READY".to_string(),
                    log_file: None,
                },
                timeout_seconds: 7,
                required_tool: None,
                generated_behavior: "wait_for_log app READY".to_string(),
            },
            None,
        );
        let actual = crate::output::to_pretty_json(&readiness)
            .expect("serialize readiness doctor output fixture");
        let expected = r#"{
  "schema_version": 1,
  "ok": true,
  "service": "app",
  "type": "log",
  "mode": "explain",
  "target": {
    "kind": "log",
    "pattern": "READY",
    "log_file": null
  },
  "timeout_seconds": 7,
  "ran": false,
  "passed": true,
  "elapsed_seconds": null,
  "diagnostics": [
    "--run was not passed; this command only explained the normalized probe"
  ],
  "next_steps": [
    "Pass --run to evaluate the probe from the current host.",
    "Use this only for an already running service, tunnel, tracked log, or login-node-visible endpoint."
  ],
  "required_tool": null,
  "generated_behavior": "wait_for_log app READY"
}"#;
        assert_eq!(actual, expected);
        assert!(!actual.ends_with('\n'));
    }

    fn resolved_string(value: &str) -> ResolvedValue<String> {
        ResolvedValue {
            value: value.to_string(),
            source: ValueSource::Cli,
        }
    }

    fn resolved_path(value: &Path) -> ResolvedValue<PathBuf> {
        ResolvedValue {
            value: value.to_path_buf(),
            source: ValueSource::Cli,
        }
    }

    fn binaries_with_srun(srun: &Path) -> ResolvedBinaries {
        ResolvedBinaries {
            enroot: resolved_string("/definitely/missing-enroot"),
            apptainer: resolved_string("/definitely/missing-apptainer"),
            singularity: resolved_string("/definitely/missing-singularity"),
            salloc: resolved_string("/definitely/missing-salloc"),
            sbatch: resolved_string("/definitely/missing-sbatch"),
            srun: resolved_string(&srun.display().to_string()),
            scontrol: resolved_string("/definitely/missing-scontrol"),
            sinfo: resolved_string("/definitely/missing-sinfo"),
            squeue: resolved_string("/definitely/missing-squeue"),
            sacct: resolved_string("/definitely/missing-sacct"),
            sstat: resolved_string("/definitely/missing-sstat"),
            scancel: resolved_string("/definitely/missing-scancel"),
            sshare: resolved_string("/definitely/missing-sshare"),
            sprio: resolved_string("/definitely/missing-sprio"),
            ssh: resolved_string("/definitely/missing-ssh"),
            rsync: resolved_string("/definitely/missing-rsync"),
        }
    }

    fn write_executable(path: &Path, body: &str) {
        fs::write(path, body).expect("write executable");
        let mut perms = fs::metadata(path).expect("metadata").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(path, perms).expect("chmod");
    }

    fn mpi_config(expected_ranks: Option<u32>) -> MpiConfig {
        MpiConfig {
            mpi_type: MpiType::new("pmix").expect("mpi type"),
            profile: None,
            implementation: None,
            launcher: MpiLauncher::default(),
            expected_ranks,
            host_mpi: None,
        }
    }

    fn runtime_service(name: &str, mpi: Option<MpiConfig>) -> RuntimeService {
        RuntimeService {
            name: name.into(),
            runtime_image: PathBuf::from(format!("/cache/{name}.sqsh")),
            execution: ExecutionSpec::Shell("echo ready".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig {
                mpi,
                ..ServiceSlurmConfig::default()
            },
            prepare: None,
            source: ImageSource::Remote("docker://example.com/app:1".into()),
        }
    }

    fn runtime_plan(services: Vec<RuntimeService>) -> RuntimePlan {
        RuntimePlan {
            name: "demo".into(),
            cache_dir: PathBuf::from("/cache"),
            runtime: RuntimeConfig::default(),
            slurm: SlurmConfig::default(),
            ordered_services: services,
        }
    }

    #[test]
    fn mpi_service_selection_reports_actionable_errors() {
        let no_mpi = runtime_plan(vec![runtime_service("plain", None)]);
        assert!(
            select_mpi_service(&no_mpi, None)
                .expect_err("no mpi")
                .to_string()
                .contains("requires at least one service")
        );
        assert!(
            select_mpi_service(&no_mpi, Some("missing"))
                .expect_err("missing")
                .to_string()
                .contains("was not found")
        );
        assert!(
            select_mpi_service(&no_mpi, Some("plain"))
                .expect_err("non mpi")
                .to_string()
                .contains("does not define x-slurm.mpi")
        );

        let multiple = runtime_plan(vec![
            runtime_service("a", Some(mpi_config(None))),
            runtime_service("b", Some(mpi_config(None))),
        ]);
        let err = select_mpi_service(&multiple, None).expect_err("multiple mpi services");
        assert!(err.to_string().contains("a, b"));
        assert_eq!(
            select_mpi_service(&multiple, Some("b"))
                .expect("requested service")
                .name,
            "b"
        );
    }

    #[test]
    fn mpi_expected_ranks_prefers_explicit_then_placement() {
        let explicit = runtime_service("explicit", Some(mpi_config(Some(8))));
        assert_eq!(mpi_expected_ranks(&explicit), 8);

        let mut service = runtime_service("ntasks", Some(mpi_config(None)));
        service.placement.ntasks = Some(4);
        assert_eq!(mpi_expected_ranks(&service), 4);

        service.placement.ntasks = None;
        service.placement.ntasks_per_node = Some(3);
        service.placement.nodes = 2;
        assert_eq!(mpi_expected_ranks(&service), 6);

        service.placement.ntasks_per_node = None;
        assert_eq!(mpi_expected_ranks(&service), 1);
    }

    #[test]
    fn sbatch_wait_reports_success_failure_and_timeout() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let script = tmpdir.path().join("job.sbatch");
        fs::write(&script, "#!/bin/sh\n").expect("script");

        let success = tmpdir.path().join("sbatch-success");
        write_executable(
            &success,
            "#!/bin/sh\nprintf 'Submitted batch job 12345\\n'\n",
        );
        let result = run_sbatch_wait(
            success.to_str().expect("success path"),
            &script,
            Duration::from_secs(5),
        )
        .expect("success sbatch");
        assert!(result.success);
        assert_eq!(result.status, Some(0));
        assert_eq!(parse_submitted_job_id(&result.stdout), Some("12345"));

        let failure = tmpdir.path().join("sbatch-failure");
        write_executable(&failure, "#!/bin/sh\nprintf 'boom\\n' >&2\nexit 9\n");
        let result = run_sbatch_wait(
            failure.to_str().expect("failure path"),
            &script,
            Duration::from_secs(5),
        )
        .expect("failed sbatch");
        assert!(!result.success);
        assert_eq!(result.status, Some(9));
        assert!(result.stderr.contains("boom"));

        let slow = tmpdir.path().join("sbatch-slow");
        write_executable(&slow, "#!/bin/sh\nsleep 2\n");
        let result = run_sbatch_wait(
            slow.to_str().expect("slow path"),
            &script,
            Duration::from_millis(100),
        )
        .expect("timeout sbatch");
        assert!(!result.success);
        assert!(result.timed_out);
    }

    #[test]
    fn smoke_result_parsing_text_and_logs_cover_edge_cases() {
        assert_eq!(
            parse_submitted_job_id("Submitted batch job 987\n"),
            Some("987")
        );
        assert_eq!(parse_submitted_job_id("queued 654 status ok"), Some("654"));
        assert_eq!(parse_submitted_job_id("no numeric id"), None);
        assert_eq!(
            advertised_mpi_types("MPI plugin types are: none, pmi2, pmix, pmix_v4"),
            vec!["none", "pmi2", "pmix", "pmix_v4"]
        );

        let rendered = MpiSmokeSubmitResult {
            success: false,
            status: Some(18),
            stdout: "out".into(),
            stderr: "err\n".into(),
            service_log: Some("rank log".into()),
            checks: vec![SmokeCheckRecord {
                name: "mpi".into(),
                status: SmokeCheckStatus::Passed,
                reason: "rank ok".into(),
                stdout: String::new(),
                stderr: String::new(),
            }],
            timed_out: true,
        }
        .render_text();
        assert!(rendered.contains("submit: failed"));
        assert!(rendered.contains("timeout: yes"));
        assert!(rendered.contains("stdout:\nout\n"));
        assert!(rendered.contains("service log:\nrank log\n"));
        assert!(rendered.contains("mpi: passed (rank ok)"));

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let log_path = tmpdir
            .path()
            .join(".hpc-compose/222/logs")
            .join(log_file_name_for_service("mpi-app"));
        fs::create_dir_all(log_path.parent().expect("log parent")).expect("log dir");
        fs::write(&log_path, "service output").expect("log");
        assert_eq!(
            read_smoke_service_log(tmpdir.path(), "Submitted batch job 222", "mpi-app")
                .expect("read log")
                .as_deref(),
            Some("service output")
        );
        assert!(
            read_smoke_service_log(tmpdir.path(), "no job id", "mpi-app")
                .expect("no id")
                .is_none()
        );
    }

    #[test]
    fn fabric_check_selection_parses_deduplicates_and_rejects_unknowns() {
        assert_eq!(
            FabricCheckSelection::parse(None).expect("default"),
            FabricCheckSelection::Auto
        );
        assert_eq!(
            FabricCheckSelection::parse(Some("auto")).expect("auto"),
            FabricCheckSelection::Auto
        );
        let explicit = FabricCheckSelection::parse(Some("nccl,mpi,nccl")).expect("explicit");
        assert_eq!(
            explicit,
            FabricCheckSelection::Explicit(
                [FabricCheck::Mpi, FabricCheck::Nccl].into_iter().collect()
            )
        );
        assert!(
            FabricCheckSelection::parse(Some("mpi,auto"))
                .expect_err("mixed auto")
                .to_string()
                .contains("cannot be combined")
        );
        assert!(
            FabricCheckSelection::parse(Some("bogus"))
                .expect_err("unknown")
                .to_string()
                .contains("unknown fabric smoke check")
        );
    }

    #[test]
    fn fabric_smoke_shell_marks_explicit_and_auto_tool_handling() {
        let mut service = runtime_service("gpu", Some(mpi_config(Some(2))));
        service.slurm.gpus_per_node = Some(2);
        let plan = runtime_plan(vec![service.clone()]);
        let auto = FabricCheckSelection::Auto.resolve(&service, &plan);
        assert_eq!(auto.label(), "mpi, nccl, ucx, ofi");
        let shell = fabric_smoke_shell(2, &auto);
        assert!(shell.contains("run_nccl_smoke_check 0"));
        assert!(shell.contains("record_smoke_check nccl skipped"));

        let explicit = FabricCheckSelection::parse(Some("nccl,ucx,ofi")).expect("explicit checks");
        let resolved = explicit.resolve(&service, &plan);
        let shell = fabric_smoke_shell(2, &resolved);
        assert!(shell.contains("run_nccl_smoke_check 1"));
        assert!(shell.contains("run_ucx_smoke_check 1"));
        assert!(shell.contains("run_ofi_smoke_check 1"));
        assert!(shell.contains("record_smoke_check nccl failed"));
    }

    #[test]
    fn smoke_check_records_parse_from_service_log() {
        let records = parse_smoke_check_records(
            "x\nHPC_COMPOSE_SMOKE_CHECK\tmpi\tpassed\trank ok\nHPC_COMPOSE_SMOKE_CHECK\tnccl\tskipped\tall_reduce_perf not found\n",
        );
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].name, "mpi");
        assert_eq!(records[0].status, SmokeCheckStatus::Passed);
        assert_eq!(records[1].status, SmokeCheckStatus::Skipped);
    }

    #[test]
    fn doctor_mpi_smoke_no_submit_renders_script_with_host_mpi_details() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(
            &compose,
            format!(
                r#"name: demo
services:
  mpi-app:
    image: docker://example.com/mpi:1
    command: /bin/true
    x-slurm:
      ntasks: 2
      mpi:
        type: pmix
        profile: openmpi
        implementation: openmpi
        expected_ranks: 2
        host_mpi:
          bind_paths:
            - /opt/mpi:/opt/mpi
          env:
            LD_LIBRARY_PATH: /opt/mpi/lib
x-slurm:
  cache_dir: {}
"#,
                tmpdir.path().join("cache").display()
            ),
        )
        .expect("compose");
        let srun = tmpdir.path().join("srun");
        write_executable(
            &srun,
            "#!/bin/sh\nif [ \"$1\" = \"--mpi=list\" ]; then printf 'MPI types are: pmi2 pmix pmix_v4\\n'; exit 0; fi\nexit 0\n",
        );
        let script_out = tmpdir.path().join("mpi-smoke.sbatch");
        let context = ResolvedContext {
            cwd: tmpdir.path().to_path_buf(),
            settings_path: None,
            settings_base_dir: None,
            selected_profile: None,
            compose_file: resolved_path(&compose),
            cache_dir: ResolvedValue {
                value: tmpdir.path().join(".cache/hpc-compose"),
                source: ValueSource::Builtin,
            },
            login_host: None,
            login_user: None,
            enroot_temp_dir: None,
            workspace: None,
            resource_profiles: BTreeMap::new(),
            binaries: binaries_with_srun(&srun),
            huggingface_cli_bin: "huggingface-cli".to_string(),
            interpolation_vars: BTreeMap::new(),
            interpolation_var_sources: BTreeMap::new(),
            watch: Default::default(),
            lint: Default::default(),
        };

        doctor_mpi_smoke(
            context,
            Some(OutputFormat::Json),
            None,
            false,
            Some(script_out.clone()),
            1,
            false,
        )
        .expect("doctor mpi smoke");
        let mode = fs::metadata(&script_out)
            .expect("script metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "explicit smoke scripts may contain secrets");
        let script = fs::read_to_string(script_out).expect("script");
        assert!(script.contains("expected_ranks=2"));
        assert!(script.contains("--mpi=pmix"));
        assert!(script.contains("HPC_COMPOSE_MPI_PROFILE=openmpi"));
        assert!(script.contains("/opt/mpi:/opt/mpi"));
        assert!(script.contains("LD_LIBRARY_PATH"));
        assert!(script.contains("mpi4py allreduce smoke"));
    }

    #[test]
    fn temporary_smoke_script_is_private_and_cleans_up_on_early_error() {
        fn create_then_fail(created_path: &mut Option<PathBuf>) -> Result<()> {
            let script = SmokeScriptFile::temporary("cleanup-test", "#!/bin/sh\nsecret\n")?;
            *created_path = Some(script.path().to_path_buf());
            let mode = fs::metadata(script.path())
                .expect("temporary script metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "temporary smoke scripts must be owner-only");
            bail!("simulated submission failure")
        }

        let mut created_path = None;
        let error = create_then_fail(&mut created_path).expect_err("failure must propagate");
        assert!(error.to_string().contains("simulated submission failure"));
        let created_path = created_path.expect("temporary path recorded");
        let filename = created_path
            .file_name()
            .and_then(|name| name.to_str())
            .expect("temporary smoke filename");
        let unique = filename
            .strip_prefix(&format!(
                "hpc-compose-cleanup-test-smoke-{}-",
                std::process::id()
            ))
            .and_then(|value| value.strip_suffix(".sbatch"))
            .expect("temporary smoke filename format");
        let (nanos, counter) = unique.rsplit_once('-').expect("nanos and counter");
        nanos.parse::<u128>().expect("nanosecond timestamp");
        counter.parse::<u64>().expect("collision counter");
        assert!(
            !created_path.exists(),
            "temporary script guard must clean up during error unwinding"
        );
    }
}
