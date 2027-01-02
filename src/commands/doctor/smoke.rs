use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::cluster::{MpiInstallationProfile, mpi_type_compatible_with_profile};
use hpc_compose::context::ResolvedContext;
use hpc_compose::planner::ExecutionSpec;
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;
use hpc_compose::process_probe;
use hpc_compose::render::{
    RenderOptions, display_srun_command_for_backend, render_script_with_options,
};
use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService, build_runtime_plan};
use hpc_compose::spec::{MpiProfile, ServiceFailurePolicy, SlurmConfig};

use super::checks::{run_capture, service_not_found_message};
use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::domain::{SbatchAckMode, parse_sbatch_ack};
use crate::interrupt::{InterruptGuard, InterruptedError};
use crate::mpi_util::{advertised_mpi_types, preferred_mpi_type_description, resolved_rank_count};
use crate::output;
use crate::output::doctor::{
    FabricSmokeJsonOutput, MpiSmokeJsonOutput, MpiSmokeSubmitResult, SmokeCheckRecord,
    SmokeCheckStatus,
};
use crate::progress::{PrepareProgress, WaitProgress};
use crate::tracked_paths::log_file_name_for_service;

static SMOKE_SCRIPT_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Maximum bytes retained per stream from `sbatch --wait` smoke probes.
const DOCTOR_PIPE_MAX_BYTES: usize = 1024 * 1024;

/// How long the interrupt and timeout paths wait for the stdout/stderr reader
/// threads after killing sbatch. A grandchild that inherited the pipes can keep
/// them open indefinitely, so the join is bounded; only complete lines read by
/// then are trusted for the job id.
const PIPE_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) struct FabricSmokeOptions {
    pub(crate) format: Option<OutputFormat>,
    pub(crate) service_name: Option<String>,
    pub(crate) checks: Option<String>,
    pub(crate) submit: bool,
    pub(crate) script_out: Option<PathBuf>,
    pub(crate) timeout_seconds: u64,
    pub(crate) quiet: bool,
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
        return Err(crate::exit::UsageError::new(
            "doctor mpi-smoke --timeout must be at least 1s when --submit is used",
        )
        .into());
    }
    let output_format = output::resolve_output_format(format);
    let plan = load::load_plan(load::LoadRequest::from_context(&context))?;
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
        .context("selected MPI service does not define slurm.mpi")?;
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
    if let Some(path) = script_out.as_ref() {
        write_script(path, &script)?;
        wrote_script = Some(path.clone());
    }

    let submit_result = if submit {
        let show_progress = !quiet && output_format == OutputFormat::Text;
        let _interrupt_guard = InterruptGuard::install();
        prepare_smoke_images(&context, &smoke_plan, show_progress)?;
        let script_file = match wrote_script.clone() {
            Some(path) => SmokeScriptFile::Explicit(path),
            None => SmokeScriptFile::temporary("mpi", &script)?,
        };
        let timeout = Duration::from_secs(timeout_seconds);
        let wait = WaitProgress::new(show_progress, "MPI smoke probe", Some(timeout));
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
        return Err(crate::exit::UsageError::new(
            "doctor fabric-smoke --timeout must be at least 1s when --submit is used",
        )
        .into());
    }
    let selected_checks = FabricCheckSelection::parse(checks.as_deref())?;
    let output_format = output::resolve_output_format(format);
    let plan = load::load_plan(load::LoadRequest::from_context(&context))?;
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
        .context("selected fabric smoke service does not define slurm.mpi")?;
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
    if let Some(path) = script_out.as_ref() {
        write_script(path, &script)?;
        wrote_script = Some(path.clone());
    }

    let submit_result = if submit {
        let show_progress = !quiet && output_format == OutputFormat::Text;
        let _interrupt_guard = InterruptGuard::install();
        prepare_smoke_images(&context, &smoke_plan, show_progress)?;
        let script_file = match wrote_script.clone() {
            Some(path) => SmokeScriptFile::Explicit(path),
            None => SmokeScriptFile::temporary("fabric", &script)?,
        };
        let timeout = Duration::from_secs(timeout_seconds);
        let wait = WaitProgress::new(show_progress, "fabric smoke probe", Some(timeout));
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
            "profile '{}' usually expects {}, but slurm.mpi.type='{requested_mpi_type}' was requested",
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

fn parse_smoke_check_status(value: &str) -> Option<SmokeCheckStatus> {
    match value {
        "passed" => Some(SmokeCheckStatus::Passed),
        "failed" => Some(SmokeCheckStatus::Failed),
        "skipped" => Some(SmokeCheckStatus::Skipped),
        _ => None,
    }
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

/// Prepares the smoke plan's images under live per-image progress, so a
/// first-time import before `--submit` is visibly working rather than silent.
fn prepare_smoke_images(
    context: &ResolvedContext,
    smoke_plan: &RuntimePlan,
    show_progress: bool,
) -> Result<()> {
    let prepare_opts = load::prepare_options(context, false, false, false);
    let progress =
        PrepareProgress::new(smoke_plan, show_progress, prepare_opts.effective_verbose());
    progress.run("Preparing probe image", || {
        prepare_runtime_plan_with_reporter(smoke_plan, &prepare_opts, &progress)
    })?;
    Ok(())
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
            bail!("service '{name}' does not define slurm.mpi");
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
        [] => bail!("doctor mpi-smoke requires at least one service with slurm.mpi"),
        _ => bail!(
            "doctor mpi-smoke found multiple MPI services; pass --service with one of: {}",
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
  elif command -v amd-smi >/dev/null 2>&1; then
    amd-smi list || true
  elif command -v rocm-smi >/dev/null 2>&1; then
    rocm-smi --showid || true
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
            let status = parse_smoke_check_status(parts.next()?)?;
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

/// Redacts `services.<svc>.slurm.mpi.host_mpi.env` values before they are printed in text
/// or JSON doctor output: sensitive-looking keys and values matching a resolved
/// secret become `<redacted>`, while the declared order is preserved.
fn redacted_host_mpi_env(
    pairs: Vec<(String, String)>,
    secret_values: &BTreeSet<String>,
) -> Vec<(String, String)> {
    let map = pairs.iter().cloned().collect::<BTreeMap<_, _>>();
    let redacted = crate::redaction::redact_env_map(&map, secret_values, false);
    pairs
        .into_iter()
        .map(|(key, value)| {
            let value = redacted.get(&key).cloned().unwrap_or(value);
            (key, value)
        })
        .collect()
}

/// How an `sbatch --wait` probe stopped.
enum SbatchWaitEnd {
    Exited(std::process::ExitStatus),
    TimedOut(std::process::ExitStatus),
    Interrupted,
}

/// `Read` wrapper feeding [`process_probe::PipeReader`] so `run_sbatch_wait`
/// can peek at acknowledged job IDs while `sbatch --wait` runs and know whether
/// the stream reached EOF, while delegating thread management, byte limits, and
/// EINTR-safe reads to [`process_probe::PipeReader`].
struct ObservingRead<R> {
    inner: R,
    peek: Arc<Mutex<Vec<u8>>>,
    eof: Arc<AtomicBool>,
    limit: usize,
}

impl<R: Read> Read for ObservingRead<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n == 0 {
            self.eof.store(true, Ordering::Release);
            return Ok(0);
        }
        let mut peek = self
            .peek
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let retained = n.min(self.limit.saturating_sub(peek.len()));
        if retained > 0 {
            peek.extend_from_slice(&buf[..retained]);
        }
        Ok(n)
    }
}

struct LiveStdoutCapture {
    reader: process_probe::PipeReader,
    peek: Arc<Mutex<Vec<u8>>>,
    eof: Arc<AtomicBool>,
}

impl LiveStdoutCapture {
    fn start(pipe: Option<impl Read + Send + 'static>) -> Self {
        let peek = Arc::new(Mutex::new(Vec::new()));
        let eof = Arc::new(AtomicBool::new(pipe.is_none()));
        let observed = pipe.map(|inner| ObservingRead {
            inner,
            peek: Arc::clone(&peek),
            eof: Arc::clone(&eof),
            limit: DOCTOR_PIPE_MAX_BYTES,
        });
        let reader = process_probe::PipeReader::start(observed, DOCTOR_PIPE_MAX_BYTES);
        Self { reader, peek, eof }
    }

    fn snapshot(&self) -> String {
        let buffer = self
            .peek
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        String::from_utf8_lossy(&buffer).into_owned()
    }

    fn finish_by(self, deadline: Instant) -> (String, bool) {
        let bytes = self.reader.bytes_by(deadline);
        let complete = self.eof.load(Ordering::Acquire);
        (String::from_utf8_lossy(&bytes).into_owned(), complete)
    }
}

/// Runs `sbatch --wait` for a probe job, reporting the job id as soon as
/// sbatch prints it and a countdown to `timeout`. stdout/stderr are drained on
/// bounded [`process_probe::PipeReader`] threads. On timeout or Ctrl-C the
/// waiting sbatch is killed and reaped, the readers are drained (bounded by
/// [`PIPE_DRAIN_TIMEOUT`]), and only then is the probe job cancelled, so the id
/// is read from the most complete output available. Ctrl-C returns an
/// interrupted error naming what was cleaned up, including when sbatch itself
/// already exited from the same Ctrl-C.
fn run_sbatch_wait(
    sbatch_bin: &str,
    scancel_bin: &str,
    script_path: &Path,
    timeout: Duration,
    progress: &WaitProgress,
) -> Result<MpiSmokeSubmitResult> {
    run_sbatch_wait_until(
        sbatch_bin,
        scancel_bin,
        script_path,
        timeout,
        progress,
        crate::interrupt::is_interrupted,
    )
}

/// [`run_sbatch_wait`] with the Ctrl-C check injected, so tests can fire the
/// interrupt at a precise point of the fake sbatch's output.
fn run_sbatch_wait_until(
    sbatch_bin: &str,
    scancel_bin: &str,
    script_path: &Path,
    timeout: Duration,
    progress: &WaitProgress,
    interrupted: impl Fn() -> bool,
) -> Result<MpiSmokeSubmitResult> {
    run_sbatch_wait_until_with_drain(
        sbatch_bin,
        scancel_bin,
        script_path,
        timeout,
        PIPE_DRAIN_TIMEOUT,
        progress,
        interrupted,
    )
}

/// [`run_sbatch_wait_until`] with a configurable post-exit pipe-drain bound so
/// tests can verify bounded draining quickly without sleeping for seconds.
fn run_sbatch_wait_until_with_drain(
    sbatch_bin: &str,
    scancel_bin: &str,
    script_path: &Path,
    timeout: Duration,
    pipe_drain_timeout: Duration,
    progress: &WaitProgress,
    interrupted: impl Fn() -> bool,
) -> Result<MpiSmokeSubmitResult> {
    let mut child = spawn_sbatch_wait(sbatch_bin, script_path)?;
    let stdout = LiveStdoutCapture::start(child.stdout.take());
    let stderr = process_probe::PipeReader::start(child.stderr.take(), DOCTOR_PIPE_MAX_BYTES);
    let start = Instant::now();
    let mut reported_job = false;
    progress.set_phase("submitting");
    let mut poll_sleep = Duration::from_millis(2);
    const MAX_POLL_SLEEP: Duration = Duration::from_millis(100);
    let end = loop {
        if let Some(status) = child.try_wait()? {
            // sbatch shares the terminal's process group, so the same Ctrl-C
            // that set the flag usually kills it first.
            if interrupted() {
                break SbatchWaitEnd::Interrupted;
            }
            break SbatchWaitEnd::Exited(status);
        }
        if !reported_job && let Some(job_id) = parse_submitted_job_id(&stdout.snapshot(), false) {
            progress.println(&format!("    submitted probe job {job_id}"));
            progress.set_phase(format!("job {job_id} running"));
            reported_job = true;
        }
        if interrupted() {
            let _ = child.kill();
            let _ = child.wait();
            break SbatchWaitEnd::Interrupted;
        }
        if start.elapsed() >= timeout {
            let _ = child.kill();
            break SbatchWaitEnd::TimedOut(child.wait()?);
        }
        progress.tick();
        std::thread::sleep(poll_sleep);
        poll_sleep = (poll_sleep * 2).min(MAX_POLL_SLEEP);
    };
    let (status, timed_out) = match end {
        SbatchWaitEnd::Exited(status) => (status, false),
        SbatchWaitEnd::Interrupted => {
            let deadline = Instant::now() + pipe_drain_timeout;
            let (stdout, stdout_complete) = stdout.finish_by(deadline);
            let _ = stderr.bytes_by(deadline);
            let note = cancel_timed_out_probe(scancel_bin, &stdout, stdout_complete, "interrupted");
            progress.finish(false);
            return Err(InterruptedError::new("doctor probe", note).into());
        }
        SbatchWaitEnd::TimedOut(status) => (status, true),
    };
    let (stdout, stderr) = if timed_out {
        let deadline = Instant::now() + pipe_drain_timeout;
        let (stdout, stdout_complete) = stdout.finish_by(deadline);
        let mut stderr = String::from_utf8_lossy(&stderr.bytes_by(deadline)).into_owned();
        let note = cancel_timed_out_probe(scancel_bin, &stdout, stdout_complete, "timed out");
        if !stderr.is_empty() && !stderr.ends_with('\n') {
            stderr.push('\n');
        }
        stderr.push_str(&note);
        stderr.push('\n');
        (stdout, stderr)
    } else {
        // Bound pipe draining on normal completion too so an inherited
        // grandchild holding stdout/stderr open cannot hang `doctor`.
        let deadline = Instant::now() + pipe_drain_timeout;
        let (stdout, _) = stdout.finish_by(deadline);
        let stderr = String::from_utf8_lossy(&stderr.bytes_by(deadline)).into_owned();
        (stdout, stderr)
    };
    Ok(MpiSmokeSubmitResult {
        success: !timed_out && status.success(),
        status: status.code(),
        stdout,
        stderr,
        service_log: None,
        checks: Vec::new(),
        timed_out,
    })
}

/// Cancels the probe job of an `sbatch --wait` that `reason` ("timed out",
/// "interrupted") stopped, returning a note for the result's stderr. Best
/// effort: a missing job id or a failed `scancel` is reported, never raised, so
/// the timeout or interruption itself stays the error. Without a confirmed job
/// id nothing is cancelled: guessing could hit an unrelated job.
fn cancel_timed_out_probe(
    scancel_bin: &str,
    sbatch_stdout: &str,
    stdout_complete: bool,
    reason: &str,
) -> String {
    let Some(job_id) = parse_submitted_job_id(sbatch_stdout, stdout_complete) else {
        return format!(
            "{reason} before sbatch reported a job id; nothing was cancelled. Check `squeue --me` for a leftover probe job and cancel it with `scancel <id>`"
        );
    };
    match Command::new(scancel_bin)
        .arg(job_id)
        .stdin(Stdio::null())
        .output()
    {
        Ok(output) if output.status.success() => {
            format!("{reason}; cancelled probe job {job_id} with {scancel_bin}")
        }
        Ok(output) => format!(
            "{reason}; failed to cancel probe job {job_id} with {scancel_bin}: {}; cancel it manually with `scancel {job_id}`",
            String::from_utf8_lossy(&output.stderr).trim()
        ),
        Err(err) => format!(
            "{reason}; failed to run {scancel_bin} for probe job {job_id}: {err}; cancel it manually with `scancel {job_id}`"
        ),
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
    let Some(job_id) = parse_submitted_job_id(sbatch_stdout, true) else {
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

fn parse_submitted_job_id(output: &str, complete_stream: bool) -> Option<&str> {
    parse_sbatch_ack(output, SbatchAckMode::AnyCompleteLine { complete_stream })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use hpc_compose::context::{ResolvedBinaries, ResolvedValue, ValueSource};
    use hpc_compose::planner::{ImageSource, ServicePlacement};
    use hpc_compose::spec::{MpiConfig, MpiType, RuntimeConfig, ServiceSlurmConfig};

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
            ssh: resolved_string("/definitely/missing-ssh"),
            rsync: resolved_string("/definitely/missing-rsync"),
            ssh_keygen: resolved_string("/definitely/missing-ssh-keygen"),
            cosign: resolved_string("/definitely/missing-cosign"),
        }
    }

    fn write_executable(path: &Path, body: &str) {
        crate::platform::write_test_script(path, body);
    }

    fn mpi_config(expected_ranks: Option<u32>) -> MpiConfig {
        MpiConfig {
            mpi_type: MpiType::new("pmix").expect("mpi type"),
            profile: None,
            implementation: None,
            expected_ranks,
            host_mpi: None,
        }
    }

    fn runtime_service(name: &str, mpi: Option<MpiConfig>) -> RuntimeService {
        RuntimeService {
            name: name.into(),
            wrap: None,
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
            read_only: false,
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
                .contains("service 'missing' not found in the compose plan (available: plain)")
        );
        assert!(
            select_mpi_service(&no_mpi, Some("plain"))
                .expect_err("non mpi")
                .to_string()
                .contains("does not define slurm.mpi")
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
            "/definitely/missing-scancel",
            &script,
            Duration::from_secs(5),
            &WaitProgress::new(false, "probe", None),
        )
        .expect("success sbatch");
        assert!(result.success);
        assert_eq!(result.status, Some(0));
        assert_eq!(parse_submitted_job_id(&result.stdout, true), Some("12345"));

        let failure = tmpdir.path().join("sbatch-failure");
        write_executable(&failure, "#!/bin/sh\nprintf 'boom\\n' >&2\nexit 9\n");
        let result = run_sbatch_wait(
            failure.to_str().expect("failure path"),
            "/definitely/missing-scancel",
            &script,
            Duration::from_secs(5),
            &WaitProgress::new(false, "probe", None),
        )
        .expect("failed sbatch");
        assert!(!result.success);
        assert_eq!(result.status, Some(9));
        assert!(result.stderr.contains("boom"));

        let slow = tmpdir.path().join("sbatch-slow");
        write_executable(&slow, "#!/bin/sh\nexec sleep 2\n");
        let result = run_sbatch_wait(
            slow.to_str().expect("slow path"),
            "/definitely/missing-scancel",
            &script,
            Duration::from_millis(100),
            &WaitProgress::new(false, "probe", None),
        )
        .expect("timeout sbatch");
        assert!(!result.success);
        assert!(result.timed_out);
    }

    #[test]
    fn submitted_job_id_parsing_accepts_only_complete_acknowledgement_lines() {
        // Legacy sbatch acknowledgement, with or without a cluster suffix.
        assert_eq!(
            parse_submitted_job_id("Submitted batch job 987\n", false),
            Some("987")
        );
        assert_eq!(
            parse_submitted_job_id("Submitted batch job 55 on cluster alpha\n", false),
            Some("55")
        );
        // `--parsable` output: the id, optionally with `;cluster`.
        assert_eq!(parse_submitted_job_id("4711\n", false), Some("4711"));
        assert_eq!(parse_submitted_job_id("4711;alpha\n", false), Some("4711"));
        // A partial line may still grow (`12` -> `12345`): only trusted at EOF.
        assert_eq!(
            parse_submitted_job_id("Submitted batch job 12", false),
            None
        );
        assert_eq!(
            parse_submitted_job_id("Submitted batch job 12", true),
            Some("12")
        );
        // Numbers in unrelated output are never job ids.
        assert_eq!(parse_submitted_job_id("queued 654 status ok\n", true), None);
        assert_eq!(
            parse_submitted_job_id("sbatch: error: QOSMaxSubmitJobPerUserLimit 64\n", true),
            None
        );
        assert_eq!(
            parse_submitted_job_id("Submitted batch job abc\n", true),
            None
        );
        assert_eq!(
            parse_submitted_job_id("warning: partition busy\nSubmitted batch job 31\n", false),
            Some("31")
        );
    }

    #[test]
    fn sbatch_wait_interrupt_drains_output_then_cancels_the_acknowledged_job() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let script = tmpdir.path().join("job.sbatch");
        fs::write(&script, "#!/bin/sh\n").expect("script");
        let marker = tmpdir.path().join("acknowledged");
        let scancel_log = tmpdir.path().join("scancel.log");
        let scancel = tmpdir.path().join("scancel");
        write_executable(
            &scancel,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\n",
                scancel_log.display()
            ),
        );
        // One sbatch keeps waiting; the other already exited from the same
        // Ctrl-C (the shared process group) before the loop saw the flag.
        for (name, tail) in [("waiting", "exec sleep 30"), ("exited", "exit 130")] {
            let _ = fs::remove_file(&marker);
            let _ = fs::remove_file(&scancel_log);
            let sbatch = tmpdir.path().join(format!("sbatch-{name}"));
            write_executable(
                &sbatch,
                &format!(
                    "#!/bin/sh\nprintf 'Submitted batch job 4343\\n'\n: > '{}'\n{tail}\n",
                    marker.display()
                ),
            );
            let started = Instant::now();
            let err = run_sbatch_wait_until_with_drain(
                sbatch.to_str().expect("sbatch path"),
                scancel.to_str().expect("scancel path"),
                &script,
                Duration::from_secs(20),
                Duration::from_millis(150),
                &WaitProgress::new(false, "probe", None),
                || marker.exists(),
            )
            .expect_err("Ctrl-C must surface as an interrupted error");
            assert!(started.elapsed() < Duration::from_secs(10), "{name}");
            let interrupted = err
                .downcast_ref::<InterruptedError>()
                .unwrap_or_else(|| panic!("{name}: expected InterruptedError, got {err:#}"));
            assert!(
                interrupted.detail.contains("cancelled probe job 4343"),
                "{name}: {}",
                interrupted.detail
            );
            assert_eq!(
                fs::read_to_string(&scancel_log)
                    .expect("scancel log")
                    .trim(),
                "4343",
                "{name}"
            );
        }
    }

    #[test]
    fn sbatch_wait_interrupt_without_job_id_skips_scancel_and_points_at_squeue() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let script = tmpdir.path().join("job.sbatch");
        fs::write(&script, "#!/bin/sh\n").expect("script");
        let sbatch = tmpdir.path().join("sbatch-silent");
        // The id line is still partial (no newline) when Ctrl-C arrives.
        write_executable(
            &sbatch,
            "#!/bin/sh\nprintf 'Submitted batch job 9'\nexec sleep 30\n",
        );
        let scancel_log = tmpdir.path().join("scancel.log");
        let scancel = tmpdir.path().join("scancel");
        write_executable(
            &scancel,
            &format!("#!/bin/sh\n: > '{}'\n", scancel_log.display()),
        );
        let err = run_sbatch_wait_until_with_drain(
            sbatch.to_str().expect("sbatch path"),
            scancel.to_str().expect("scancel path"),
            &script,
            Duration::from_secs(20),
            Duration::from_millis(150),
            &WaitProgress::new(false, "probe", None),
            || true,
        )
        .expect_err("interrupted");
        let interrupted = err.downcast_ref::<InterruptedError>().expect("interrupted");
        assert!(
            interrupted.detail.contains("squeue --me"),
            "{}",
            interrupted.detail
        );
        assert!(!scancel_log.exists(), "no job id means no scancel guess");
    }

    struct KillPidFileGuard(PathBuf);

    impl Drop for KillPidFileGuard {
        fn drop(&mut self) {
            #[cfg(unix)]
            if let Ok(raw) = fs::read_to_string(&self.0)
                && let Ok(pid) = raw.trim().parse::<libc::pid_t>()
                && pid > 0
            {
                // SAFETY: sending SIGKILL to a test-owned grandchild PID.
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                }
            }
        }
    }

    #[test]
    fn sbatch_wait_timeout_bounds_the_pipe_drain_when_a_grandchild_holds_stdout() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let script = tmpdir.path().join("job.sbatch");
        fs::write(&script, "#!/bin/sh\n").expect("script");
        let pid_file = tmpdir.path().join("grandchild.pid");
        let ready_file = tmpdir.path().join("ready");
        let _kill_guard = KillPidFileGuard(pid_file.clone());
        let sbatch = tmpdir.path().join("sbatch-grandchild");
        // The background sleep inherits stdout and keeps the pipe open after
        // sbatch itself is killed; the PID is recorded and killed on Drop.
        write_executable(
            &sbatch,
            &format!(
                "#!/bin/sh\nprintf 'Submitted batch job 77\\n'\nsleep 30 &\nprintf '%s\\n' \"$!\" > '{}'\n: > '{}'\nexec sleep 30\n",
                pid_file.display(),
                ready_file.display(),
            ),
        );
        let scancel_log = tmpdir.path().join("scancel.log");
        let scancel = tmpdir.path().join("scancel");
        write_executable(
            &scancel,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\n",
                scancel_log.display()
            ),
        );
        let started = Instant::now();
        let ready_waited = std::cell::Cell::new(false);
        let result = run_sbatch_wait_until_with_drain(
            sbatch.to_str().expect("sbatch path"),
            scancel.to_str().expect("scancel path"),
            &script,
            Duration::from_millis(100),
            Duration::from_millis(100),
            &WaitProgress::new(false, "probe", None),
            || {
                // Wait for the child to publish its job id and spawn the grandchild
                // before allowing the timeout check to fire so heavy load cannot race startup.
                if !ready_waited.get() {
                    let deadline = Instant::now() + Duration::from_secs(10);
                    while !ready_file.exists() && Instant::now() < deadline {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    ready_waited.set(true);
                }
                false
            },
        )
        .expect("timed out sbatch");
        assert!(
            ready_file.exists(),
            "fake sbatch should have printed job id and spawned grandchild before timeout"
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the drain must not wait for the 30s grandchild: {:?}",
            started.elapsed()
        );
        assert!(result.timed_out);
        assert_eq!(
            fs::read_to_string(&scancel_log)
                .expect("scancel log")
                .trim(),
            "77"
        );
    }

    #[test]
    fn sbatch_wait_normal_exit_bounds_the_pipe_drain_when_a_grandchild_holds_stdout() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let script = tmpdir.path().join("job.sbatch");
        fs::write(&script, "#!/bin/sh\n").expect("script");
        let pid_file = tmpdir.path().join("grandchild.pid");
        let _kill_guard = KillPidFileGuard(pid_file.clone());
        let sbatch = tmpdir.path().join("sbatch-normal-grandchild");
        write_executable(
            &sbatch,
            &format!(
                "#!/bin/sh\nprintf 'Submitted batch job 88\\n'\nsleep 30 &\nprintf '%s\\n' \"$!\" > '{}'\nexit 0\n",
                pid_file.display(),
            ),
        );
        let scancel = tmpdir.path().join("scancel");
        write_executable(&scancel, "#!/bin/sh\nexit 0\n");
        let started = Instant::now();
        let result = run_sbatch_wait_until_with_drain(
            sbatch.to_str().expect("sbatch path"),
            scancel.to_str().expect("scancel path"),
            &script,
            Duration::from_secs(10),
            Duration::from_millis(200),
            &WaitProgress::new(false, "probe", None),
            || false,
        )
        .expect("normal exit sbatch");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "normal exit pipe drain must not hang on 30s grandchild: {:?}",
            started.elapsed()
        );
        assert!(result.success);
        assert!(!result.timed_out);
        assert!(result.stdout.contains("Submitted batch job 88"));
    }

    #[test]
    fn sbatch_wait_timeout_cancels_the_submitted_probe_job() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let script = tmpdir.path().join("job.sbatch");
        fs::write(&script, "#!/bin/sh\n").expect("script");
        let ready_file = tmpdir.path().join("ready");
        // `sbatch --wait` prints the job id at submission, publishes readiness,
        // then blocks until killed on timeout.
        let sbatch = tmpdir.path().join("sbatch-wait");
        write_executable(
            &sbatch,
            &format!(
                "#!/bin/sh\nprintf 'Submitted batch job 4242\\n'\n: > {}\nexec sleep 30\n",
                crate::shell_quote::quote(&ready_file.display().to_string()),
            ),
        );
        let scancel_log = tmpdir.path().join("scancel.log");
        let scancel = tmpdir.path().join("scancel");
        write_executable(
            &scancel,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> {}\n",
                crate::shell_quote::quote(&scancel_log.display().to_string()),
            ),
        );

        let started = Instant::now();
        let ready_waited = std::cell::Cell::new(false);
        let result = run_sbatch_wait_until(
            sbatch.to_str().expect("sbatch path"),
            scancel.to_str().expect("scancel path"),
            &script,
            Duration::from_millis(200),
            &WaitProgress::new(false, "probe", None),
            || {
                // Wait for the child to publish its job id before allowing the
                // timeout check to fire so heavy load cannot race `/bin/sh` startup.
                if !ready_waited.get() {
                    let deadline = Instant::now() + Duration::from_secs(10);
                    while !ready_file.exists() && Instant::now() < deadline {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    ready_waited.set(true);
                }
                false
            },
        )
        .expect("timed out sbatch");
        assert!(
            ready_file.exists(),
            "fake sbatch must publish readiness before timeout fires"
        );
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "timeout must kill the waiting sbatch"
        );
        assert!(result.timed_out);
        assert!(!result.success);
        assert_eq!(parse_submitted_job_id(&result.stdout, true), Some("4242"));
        assert_eq!(
            fs::read_to_string(&scancel_log)
                .expect("scancel log")
                .trim(),
            "4242",
            "the submitted probe job must be cancelled on timeout"
        );
        assert!(
            result.stderr.contains("cancelled probe job 4242"),
            "stderr: {}",
            result.stderr
        );
    }

    #[test]
    fn host_mpi_env_values_are_redacted_for_display() {
        let mut secrets = BTreeSet::new();
        secrets.insert("value-from-secret".to_string());
        let redacted = redacted_host_mpi_env(
            vec![
                ("TOKEN".to_string(), "supersecret".to_string()),
                ("MPI_HOME".to_string(), "/opt/mpi".to_string()),
                ("BENIGN".to_string(), "value-from-secret".to_string()),
            ],
            &secrets,
        );
        assert_eq!(
            redacted,
            vec![
                ("TOKEN".to_string(), "<redacted>".to_string()),
                ("MPI_HOME".to_string(), "/opt/mpi".to_string()),
                ("BENIGN".to_string(), "<redacted>".to_string()),
            ]
        );
    }

    #[test]
    fn smoke_result_parsing_text_and_logs_cover_edge_cases() {
        assert_eq!(
            parse_submitted_job_id("Submitted batch job 987\n", false),
            Some("987")
        );
        assert_eq!(parse_submitted_job_id("no numeric id", true), None);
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
    slurm:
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
slurm:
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
            compose_input: None,
            compose_files: ResolvedValue {
                value: vec![compose.clone()],
                source: ValueSource::Cli,
            },
            cache_dir: ResolvedValue {
                value: tmpdir.path().join(".cache/hpc-compose"),
                source: ValueSource::Builtin,
            },
            login_host: None,
            login_user: None,
            remote_dir: None,
            ssh_opts: Vec::new(),
            cluster_profile: None,
            enroot_temp_dir: None,
            workspace: None,
            resource_profiles: BTreeMap::new(),
            binaries: binaries_with_srun(&srun),
            huggingface_cli_bin: "huggingface-cli".to_string(),
            interpolation_vars: BTreeMap::new(),
            interpolation_var_sources: BTreeMap::new(),
            watch: Default::default(),
            trust: Default::default(),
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

    #[test]
    fn mpi_profile_warnings_reports_incompatible_type_unadvertised_and_missing_install() {
        let installs = vec![MpiInstallationProfile {
            name: "mpich-4".to_string(),
            implementation: hpc_compose::spec::MpiImplementation::Mpich,
            version: Some("4.1".to_string()),
            ..Default::default()
        }];
        let warnings = mpi_profile_warnings(
            Some(MpiProfile::IntelMpi),
            "pmix",
            &["pmi2".to_string()],
            &installs,
        );
        assert_eq!(warnings.len(), 3, "{warnings:?}");
        assert!(warnings[0].contains("usually expects"));
        assert!(warnings[1].contains("not advertised by srun --mpi=list"));
        assert!(warnings[2].contains("no discovered MPI installation matches profile"));
    }

    #[test]
    fn smoke_helpers_cover_status_parsing_gres_gpu_detection_and_error_paths() {
        assert_eq!(parse_smoke_check_status("unknown"), None);
        assert!(
            FabricCheckSelection::parse(Some("mpi, ,ucx"))
                .expect_err("empty entry")
                .to_string()
                .contains("empty entries")
        );

        let mut service = runtime_service("mpi-app", Some(mpi_config(Some(2))));
        let mut plan = RuntimePlan {
            name: "demo".into(),
            cache_dir: PathBuf::from("/cache"),
            runtime: RuntimeConfig::default(),
            slurm: SlurmConfig::default(),
            ordered_services: vec![service.clone()],
        };
        assert!(!gpu_resources_requested(&service, &plan));
        service.slurm.gres = Some("tmp:10G, gpu:2".to_string());
        assert!(gpu_resources_requested(&service, &plan));
        service.slurm.gres = None;
        plan.slurm.gres = Some("gpu:a100:1".to_string());
        assert!(gpu_resources_requested(&service, &plan));

        let err = build_mpi_smoke_plan(&plan, "missing-svc", 2)
            .expect_err("missing service")
            .to_string();
        assert!(err.contains("missing-svc"), "{err}");

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let missing_sbatch = tmpdir.path().join("no-such-sbatch");
        assert!(
            spawn_sbatch_wait(
                missing_sbatch.to_str().unwrap(),
                &tmpdir.path().join("probe.sbatch")
            )
            .expect_err("missing sbatch")
            .to_string()
            .contains("failed to run")
        );

        let fail_scancel = tmpdir.path().join("fail-scancel");
        write_executable(
            &fail_scancel,
            "#!/bin/sh\necho 'permission denied' >&2\nexit 1\n",
        );
        let note = cancel_timed_out_probe(
            fail_scancel.to_str().unwrap(),
            "Submitted batch job 555\n",
            true,
            "timed out",
        );
        assert!(note.contains("failed to cancel probe job 555"), "{note}");
        assert!(note.contains("permission denied"), "{note}");

        let missing_scancel = tmpdir.path().join("missing-scancel");
        let err_note = cancel_timed_out_probe(
            missing_scancel.to_str().unwrap(),
            "Submitted batch job 556\n",
            true,
            "timed out",
        );
        assert!(err_note.contains("failed to run"), "{err_note}");

        // read_smoke_service_log: missing file -> Ok(None), directory -> Err
        assert_eq!(
            read_smoke_service_log(tmpdir.path(), "Submitted batch job 777\n", "app").unwrap(),
            None
        );
        let log_path = crate::tracked_paths::latest_logs_dir(
            &crate::tracked_paths::runtime_job_root(tmpdir.path(), "777"),
        )
        .join(log_file_name_for_service("app"));
        fs::create_dir_all(&log_path).unwrap();
        assert!(read_smoke_service_log(tmpdir.path(), "Submitted batch job 777\n", "app").is_err());

        // Timeout with stderr lacking trailing newline inserts newline before cancel note.
        let slow_sbatch = tmpdir.path().join("slow-sbatch");
        write_executable(
            &slow_sbatch,
            "#!/bin/sh\nprintf 'Submitted batch job 888\\n'\nprintf 'partial stderr' >&2\nsleep 10\n",
        );
        let ok_scancel = tmpdir.path().join("ok-scancel");
        write_executable(&ok_scancel, "#!/bin/sh\nexit 0\n");
        let wait = WaitProgress::new(false, "timeout", Some(Duration::from_millis(50)));
        let res = run_sbatch_wait_until_with_drain(
            slow_sbatch.to_str().unwrap(),
            ok_scancel.to_str().unwrap(),
            &tmpdir.path().join("probe.sbatch"),
            Duration::from_millis(80),
            Duration::from_millis(200),
            &wait,
            || false,
        )
        .expect("timed out run");
        assert!(res.timed_out);
        assert!(
            res.stderr.contains("partial stderr\ntimed out"),
            "{}",
            res.stderr
        );
    }

    #[test]
    fn doctor_mpi_and_fabric_smoke_text_and_submit_paths_render_all_sections() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path();
        let cache_dir = root.join("cache");
        fs::create_dir_all(&cache_dir).unwrap();
        let local_img = root.join("mpi.sqsh");
        fs::write(&local_img, "sqsh").unwrap();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                r#"name: demo-smoke
slurm:
  cache_dir: {cache}
services:
  mpi-app:
    image: {img}
    command: /bin/true
    slurm:
      ntasks: 2
      mpi:
        type: pmi2
        profile: openmpi
        expected_ranks: 2
        host_mpi:
          bind_paths:
            - /opt/mpi:/opt/mpi
          env:
            LD_LIBRARY_PATH: /opt/mpi/lib
"#,
                cache = cache_dir.display(),
                img = local_img.display(),
            ),
        )
        .unwrap();

        let cluster_profile_path = root.join("cluster.toml");
        fs::write(
            &cluster_profile_path,
            r#"schema_version = 1

[[mpi_installations]]
name = "mpich-4"
implementation = "mpich"
version = "4.1"
"#,
        )
        .unwrap();

        let srun_ok = root.join("srun-ok");
        write_executable(
            &srun_ok,
            "#!/bin/sh\nif [ \"$1\" = \"--mpi=list\" ]; then printf 'MPI types are: pmix\\n'; exit 0; fi\nexit 0\n",
        );
        let srun_fail = root.join("srun-fail");
        write_executable(&srun_fail, "#!/bin/sh\nexit 1\n");
        let sbatch_ok = root.join("sbatch-ok");
        write_executable(
            &sbatch_ok,
            "#!/bin/sh\nprintf 'Submitted batch job 4242\\n'\nexit 0\n",
        );
        let sbatch_fail = root.join("sbatch-fail");
        write_executable(
            &sbatch_fail,
            "#!/bin/sh\nprintf 'Submitted batch job 4243\\n'\nexit 1\n",
        );
        let scancel = root.join("scancel");
        write_executable(&scancel, "#!/bin/sh\nexit 0\n");
        let enroot = root.join("enroot");
        write_executable(&enroot, "#!/bin/sh\nexit 0\n");

        let make_ctx = |srun: &Path, sbatch: &Path| {
            let mut binaries = binaries_with_srun(srun);
            binaries.enroot = resolved_string(&enroot.display().to_string());
            binaries.sbatch = resolved_string(&sbatch.display().to_string());
            binaries.scancel = resolved_string(&scancel.display().to_string());
            ResolvedContext {
                cwd: root.to_path_buf(),
                settings_path: None,
                settings_base_dir: None,
                selected_profile: None,
                compose_file: resolved_path(&compose),
                compose_input: None,
                compose_files: ResolvedValue {
                    value: vec![compose.clone()],
                    source: ValueSource::Cli,
                },
                cache_dir: ResolvedValue {
                    value: cache_dir.clone(),
                    source: ValueSource::Cli,
                },
                login_host: None,
                login_user: None,
                remote_dir: None,
                ssh_opts: Vec::new(),
                cluster_profile: Some(cluster_profile_path.clone()),
                enroot_temp_dir: None,
                workspace: None,
                resource_profiles: BTreeMap::new(),
                binaries,
                huggingface_cli_bin: "huggingface-cli".to_string(),
                interpolation_vars: BTreeMap::new(),
                interpolation_var_sources: BTreeMap::new(),
                watch: Default::default(),
                trust: Default::default(),
            }
        };

        // Text render-only MPI smoke without script_out and failing srun (advertised unavailable, discovered installs, warnings)
        doctor_mpi_smoke(
            make_ctx(&srun_fail, &sbatch_ok),
            Some(OutputFormat::Text),
            None,
            false,
            None,
            5,
            false,
        )
        .expect("mpi smoke text render-only");

        // Text render-only Fabric smoke without script_out and failing srun
        doctor_fabric_smoke(
            make_ctx(&srun_fail, &sbatch_ok),
            FabricSmokeOptions {
                format: Some(OutputFormat::Text),
                service_name: None,
                checks: None,
                submit: false,
                script_out: None,
                timeout_seconds: 5,
                quiet: false,
            },
        )
        .expect("fabric smoke text render-only");

        // Submitted Fabric smoke with explicit script_out and working srun/sbatch
        let fabric_script = root.join("fabric.sbatch");
        doctor_fabric_smoke(
            make_ctx(&srun_ok, &sbatch_ok),
            FabricSmokeOptions {
                format: Some(OutputFormat::Text),
                service_name: None,
                checks: Some("mpi,ucx".to_string()),
                submit: true,
                script_out: Some(fabric_script),
                timeout_seconds: 5,
                quiet: false,
            },
        )
        .expect("fabric smoke submit success");

        // Submitted MPI smoke with explicit script_out and failing sbatch returns EnvironmentError (exit 3)
        let mpi_script = root.join("mpi.sbatch");
        let err = doctor_mpi_smoke(
            make_ctx(&srun_ok, &sbatch_fail),
            Some(OutputFormat::Text),
            None,
            true,
            Some(mpi_script),
            5,
            false,
        )
        .expect_err("mpi smoke submit failure");
        assert_eq!(crate::exit::exit_code_for(&err), 3);
    }
}
