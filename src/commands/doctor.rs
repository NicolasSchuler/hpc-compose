use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::cluster::{
    ClusterProfile, ClusterProfileDrift, MpiInstallationProfile, default_cluster_profile_path,
    diff_cluster_profiles, discover_cluster_profile_path, generate_cluster_profile,
    load_cluster_profile, merge_probed_preserving_policy, mpi_type_compatible_with_profile,
    write_cluster_profile,
};
use hpc_compose::context::{ResolvedBinaries, ResolvedContext};
use hpc_compose::diagnostics::{Item, Level, Report};
use hpc_compose::planner::ExecutionSpec;
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;
use hpc_compose::process_probe;
use hpc_compose::readiness_util::{
    ReadinessProbeDescription, ReadinessProbeResult, describe_readiness_probe, run_readiness_probe,
};
use hpc_compose::render::{
    RenderOptions, display_srun_command_for_backend, render_script_with_options,
};
use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService, build_runtime_plan};
use hpc_compose::spec::{
    MpiProfile, PhaseTriggerSpec, RuntimeBackend, ServiceFailurePolicy, SlurmConfig,
};

use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::interrupt::{InterruptGuard, InterruptedError};
use crate::mpi_util::{advertised_mpi_types, preferred_mpi_type_description, resolved_rank_count};
use crate::output;
use crate::output::doctor::{
    ClusterReportJsonOutput, FabricSmokeJsonOutput, MpiSmokeJsonOutput, MpiSmokeSubmitResult,
    PhaseDoctorTransition, PhasesDoctorOutput, ReadinessDoctorOutput, SmokeCheckRecord,
    SmokeCheckStatus,
};
use crate::progress::{CountedProgress, PrepareProgress, WaitProgress};
use crate::tracked_paths::log_file_name_for_service;

static SMOKE_SCRIPT_COUNTER: AtomicU64 = AtomicU64::new(0);

/// What `doctor` checks against: the binaries to probe and, when a compose
/// file was given, the cache directory and container backend it requires.
pub(crate) struct DoctorTarget<'a> {
    pub binaries: &'a ResolvedBinaries,
    /// The spec's `x-slurm.cache_dir`; `None` checks the default cache path.
    pub cache_dir: Option<&'a Path>,
    /// The spec's container backend; `None` accepts any usable backend.
    pub backend: Option<RuntimeBackend>,
    /// `-f`/`--profile` arguments to repeat in the `Next:` hint.
    pub command_context: Option<String>,
}

impl<'a> DoctorTarget<'a> {
    /// A spec-free check of the environment `binaries` describe.
    pub(crate) fn binaries_only(binaries: &'a ResolvedBinaries) -> Self {
        Self {
            binaries,
            cache_dir: None,
            backend: None,
            command_context: None,
        }
    }
}

/// Options for `doctor cluster-report`.
#[derive(Debug, Clone, Default)]
pub(crate) struct ClusterReportOptions {
    pub out: Option<PathBuf>,
    pub diff: bool,
    pub check: bool,
    pub against: Option<PathBuf>,
    pub include_volatile: bool,
    pub replace_policy: bool,
    pub remote: Option<String>,
    pub configured_cluster_profile: Option<PathBuf>,
    pub login_host: Option<String>,
    pub login_user: Option<String>,
    pub ssh_opts: Vec<String>,
}

/// How `doctor` runs and reports.
pub(crate) struct DoctorOptions {
    pub quiet: bool,
    /// List passed checks (`-v`) instead of only counting them.
    pub verbose: bool,
}

#[derive(serde::Deserialize, Default)]
struct RemoteDiagnosticItem {
    #[serde(default)]
    message: String,
    #[serde(default)]
    remediation: Option<String>,
}

#[derive(serde::Deserialize, Default)]
struct RemoteGroupedReport {
    #[serde(default)]
    blockers: Vec<RemoteDiagnosticItem>,
    #[serde(default)]
    actionable_warnings: Vec<RemoteDiagnosticItem>,
    #[serde(default)]
    contextual_warnings: Vec<RemoteDiagnosticItem>,
    #[serde(default)]
    passed_checks: Vec<RemoteDiagnosticItem>,
}

impl RemoteGroupedReport {
    fn into_report(self) -> Report {
        let mut items = Vec::new();
        for item in self.blockers {
            items.push(Item {
                level: Level::Error,
                contextual: false,
                message: item.message,
                remediation: item.remediation,
            });
        }
        for item in self.actionable_warnings {
            items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: item.message,
                remediation: item.remediation,
            });
        }
        for item in self.contextual_warnings {
            items.push(Item {
                level: Level::Warn,
                contextual: true,
                message: item.message,
                remediation: item.remediation,
            });
        }
        for item in self.passed_checks {
            items.push(Item {
                level: Level::Ok,
                contextual: false,
                message: item.message,
                remediation: item.remediation,
            });
        }
        Report {
            items,
            ..Report::default()
        }
    }
}

#[derive(serde::Deserialize)]
struct RemoteClusterReportEnvelope {
    profile: ClusterProfile,
    #[serde(default)]
    diagnostics: RemoteGroupedReport,
}

fn probe_failed_for_command(diagnostics: &Report, cmd_hint: &str) -> bool {
    diagnostics.items.iter().any(|item| {
        matches!(item.level, Level::Warn | Level::Error)
            && !item.contextual
            && item.message.contains(cmd_hint)
            && (item.message.contains("exited with status")
                || item.message.contains("failed to run")
                || item.message.contains("not found")
                || item.message.contains("timed out"))
    })
}

pub(crate) fn doctor_cluster_report_with_options(
    format: Option<OutputFormat>,
    binaries: &ResolvedBinaries,
    opts: ClusterReportOptions,
) -> Result<()> {
    let output_format = output::resolve_output_format(format);
    let cwd = std::env::current_dir()?;

    let (probed_profile, diagnostics) = if let Some(remote_flag) = opts.remote.as_deref() {
        let bare_host =
            crate::commands::runtime::resolve_remote_host(remote_flag, opts.login_host.as_deref())?;
        let env_user = env::var("HPC_COMPOSE_REMOTE_USER").ok();
        let host = crate::commands::runtime::apply_login_user(
            &bare_host,
            opts.login_user.as_deref(),
            env_user.as_deref(),
        );
        let remote_args = vec![
            "doctor".to_string(),
            "cluster-report".to_string(),
            "--out".to_string(),
            "-".to_string(),
            "--format".to_string(),
            "json".to_string(),
        ];
        let stdout = match crate::commands::runtime::run_remote_host_command_capture(
            &binaries.ssh.value,
            &host,
            None,
            &opts.ssh_opts,
            &remote_args,
        ) {
            crate::commands::runtime::RemoteHostCaptureOutcome::Ok(out) => out,
            crate::commands::runtime::RemoteHostCaptureOutcome::VersionSkew(msg)
            | crate::commands::runtime::RemoteHostCaptureOutcome::Unreachable {
                detail: msg, ..
            } => {
                bail!("remote cluster-report probe on {host} failed: {msg}");
            }
        };
        let parsed: RemoteClusterReportEnvelope =
            serde_json::from_str(&stdout).with_context(|| {
                format!(
                    "failed to parse remote `doctor cluster-report --format json` output from {host}"
                )
            })?;
        (parsed.profile, parsed.diagnostics.into_report())
    } else {
        let generated = generate_cluster_profile(binaries);
        (generated.profile, generated.diagnostics)
    };

    if opts.diff || opts.check {
        let baseline_path = opts
            .against
            .or(opts.configured_cluster_profile)
            .or_else(|| discover_cluster_profile_path(&cwd))
            .unwrap_or_else(|| default_cluster_profile_path(&cwd));
        if !baseline_path.is_file() {
            bail!(
                "cluster profile baseline {} does not exist; generate one first with `hpc-compose doctor cluster-report` or pass --against <PATH>",
                baseline_path.display()
            );
        }
        let baseline = load_cluster_profile(&baseline_path)?;
        let mut effective_probed = probed_profile.clone();
        let mut incomplete_probe_reasons: Vec<&'static str> = Vec::new();
        if effective_probed.partitions.is_empty()
            && !baseline.partitions.is_empty()
            && (probe_failed_for_command(&diagnostics, "sinfo")
                || probe_failed_for_command(&diagnostics, "scontrol"))
        {
            effective_probed.partitions = baseline.partitions.clone();
            effective_probed.qos = baseline.qos.clone();
            effective_probed.gpu_models = baseline.gpu_models.clone();
            incomplete_probe_reasons.push("partition/qos/gpu_models probe failed");
        }
        if effective_probed.slurm_version.is_none()
            && baseline.slurm_version.is_some()
            && probe_failed_for_command(&diagnostics, "--version")
        {
            effective_probed.slurm_version = baseline.slurm_version.clone();
            incomplete_probe_reasons.push("slurm_version probe failed");
        }
        if effective_probed.mpi_types.is_empty()
            && !baseline.mpi_types.is_empty()
            && probe_failed_for_command(&diagnostics, "--mpi=list")
        {
            effective_probed.mpi_types = baseline.mpi_types.clone();
            incomplete_probe_reasons.push("mpi_types probe failed");
        }
        let mut drift = diff_cluster_profiles(&baseline, &effective_probed, opts.include_volatile);
        drift.baseline_path = Some(baseline_path.clone());
        let has_drift = drift.has_drift;
        let change_count = drift.changes.len();
        match output_format {
            OutputFormat::Text => {
                print_cluster_profile_drift(&baseline_path, &drift);
                if diagnostics.has_warnings() || diagnostics.has_errors() {
                    output::print_report("Cluster report", &diagnostics, false);
                }
            }
            OutputFormat::Json => {
                println!(
                    "{}",
                    crate::output::to_pretty_json(&ClusterReportJsonOutput {
                        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                        path: Some(baseline_path.as_path()),
                        wrote: false,
                        profile: &probed_profile,
                        diagnostics: diagnostics.grouped(),
                        drift: Some(drift),
                    })?
                );
            }
        }
        if !incomplete_probe_reasons.is_empty() {
            bail!(
                "cluster capability probe was incomplete ({}); refusing to report reliable drift against {}",
                incomplete_probe_reasons.join("; "),
                baseline_path.display()
            );
        }
        if opts.check && has_drift {
            bail!(
                "cluster profile drift detected against {} ({change_count} change(s))",
                baseline_path.display()
            );
        }
        return Ok(());
    }

    let out_path = opts
        .out
        .or(opts.configured_cluster_profile)
        .unwrap_or_else(|| default_cluster_profile_path(&cwd));
    let print_toml = out_path.as_os_str() == "-";
    let final_profile = if !print_toml && !opts.replace_policy && out_path.is_file() {
        let existing = load_cluster_profile(&out_path)?;
        merge_probed_preserving_policy(&existing, &probed_profile)
    } else {
        probed_profile
    };
    if !print_toml {
        write_cluster_profile(&out_path, &final_profile)?;
    }
    match output_format {
        OutputFormat::Text => {
            if print_toml {
                println!("{}", toml::to_string_pretty(&final_profile)?);
            } else {
                println!("cluster profile: {}", out_path.display());
                print_cluster_profile_summary(&final_profile);
                if diagnostics.has_warnings() {
                    output::print_report("Cluster report", &diagnostics, false);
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
                    profile: &final_profile,
                    diagnostics: diagnostics.grouped(),
                    drift: None,
                })?
            );
        }
    }
    Ok(())
}

fn print_cluster_profile_drift(baseline_path: &Path, drift: &ClusterProfileDrift) {
    println!("cluster profile baseline: {}", baseline_path.display());
    if !drift.has_drift {
        println!(
            "drift: none ({} volatile difference(s) ignored)",
            drift.volatile_ignored_count
        );
        return;
    }
    println!(
        "drift: {} change(s) detected ({} volatile difference(s) ignored)",
        drift.changes.len(),
        drift.volatile_ignored_count
    );
    for change in &drift.changes {
        let tag = match change.kind {
            hpc_compose::cluster::ClusterDriftKind::Added => "+",
            hpc_compose::cluster::ClusterDriftKind::Removed => "-",
            hpc_compose::cluster::ClusterDriftKind::Changed => "~",
        };
        let before = change.baseline.as_deref().unwrap_or("<none>");
        let after = change.probed.as_deref().unwrap_or("<none>");
        println!("  {tag} {}: {before} -> {after}", change.field);
    }
}

pub(crate) fn doctor(
    format: Option<OutputFormat>,
    target: DoctorTarget<'_>,
    options: DoctorOptions,
) -> Result<()> {
    let output_format = output::resolve_output_format(format);
    let outcome = run_doctor(
        &target,
        !options.quiet && output_format == OutputFormat::Text,
    );
    let report = &outcome.report;
    match output_format {
        OutputFormat::Text => print_doctor_report(&outcome, &target, &options),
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
    let blockers = report.grouped().summary.blockers;
    if blockers > 0 {
        // The report above names every blocker and its fix: exit 3.
        return Err(crate::exit::already_reported(
            crate::exit::EnvironmentError::new(format!(
                "doctor found {}",
                if blockers == 1 {
                    "1 blocker".to_string()
                } else {
                    format!("{blockers} blockers")
                }
            )),
        ));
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

pub(crate) fn doctor_phases(
    context: ResolvedContext,
    format: Option<OutputFormat>,
    service_name: Option<String>,
    log_file: PathBuf,
    quiet: bool,
) -> Result<()> {
    let output_format = output::resolve_output_format(format);
    let plan = load::load_plan(load::LoadRequest::from_context(&context))?;
    let phases = &plan.slurm.phases;
    if phases.is_empty() {
        bail!(
            "no slurm.phases are declared in {}; add slurm.phases entries before running `doctor phases`",
            context.compose_file.value.display()
        );
    }

    let mut log_services = BTreeSet::new();
    for phase in phases {
        if let PhaseTriggerSpec::Log { service, .. } = &phase.enter {
            log_services.insert(service.clone());
        }
        if let Some(PhaseTriggerSpec::Log { service, .. }) = &phase.exit {
            log_services.insert(service.clone());
        }
    }
    if log_services.is_empty() {
        bail!(
            "slurm.phases in {} declares no type: log triggers; `doctor phases --log-file` dry-runs type: log triggers",
            context.compose_file.value.display()
        );
    }

    let target_service = match service_name {
        Some(svc) => {
            if !log_services.contains(&svc) {
                let candidates: Vec<&str> = log_services.iter().map(String::as_str).collect();
                bail!(
                    "service '{svc}' has no type: log phase triggers in {}; available log-triggered service(s): {}",
                    context.compose_file.value.display(),
                    candidates.join(", ")
                );
            }
            svc
        }
        None if log_services.len() == 1 => log_services.into_iter().next().expect("single service"),
        None => {
            let candidates: Vec<String> = log_services.into_iter().collect();
            bail!(
                "multiple services define type: log phase triggers ({}); pass --service <SERVICE> to select which log file to simulate",
                candidates.join(", ")
            );
        }
    };

    let report = simulate_doctor_phases(phases, target_service, log_file)?;

    match output_format {
        OutputFormat::Text => {
            println!(
                "Phase dry-run for service '{}' on {} ({} lines, {} bytes)",
                report.service,
                report.log_file.display(),
                report.lines_scanned,
                report.bytes_scanned
            );
            if report.transitions.is_empty() {
                println!("  (no transitions matched)");
            } else {
                for t in &report.transitions {
                    let track_tag = if t.track == hpc_compose::spec::DEFAULT_PHASE_TRACK {
                        String::new()
                    } else {
                        format!(" [{}]", t.track)
                    };
                    println!(
                        "  line {:>5} (byte {:>7})  {:<7} {}{} #{} ({})",
                        t.line_number,
                        t.byte_offset,
                        t.event,
                        t.phase,
                        track_tag,
                        t.iteration,
                        t.trigger_type
                    );
                }
            }
            if !quiet {
                for note in &report.notes {
                    println!("  note: {note}");
                }
            }
        }
        OutputFormat::Json => {
            println!("{}", crate::output::to_pretty_json(&report)?);
        }
    }
    if !report.ok {
        let summary = if report.transitions.is_empty() {
            format!(
                "no declared type: log phase triggers matched in {}",
                report.log_file.display()
            )
        } else {
            format!(
                "{} declared log-triggered phase(s) did not match: {}",
                report.unmatched_phases.len(),
                report.unmatched_phases.join(", ")
            )
        };
        return Err(crate::exit::already_reported(crate::exit::UsageError::new(
            format!("phase dry-run failed: {summary}"),
        )));
    }
    Ok(())
}

/// Hard per-line memory bound for `doctor phases` streaming scans so a single
/// pathological multi-GB line without `\r`/`\n` cannot OOM the process.
const MAX_PHASE_DOCTOR_LINE_BYTES: usize = 4 * 1024 * 1024;

fn simulate_doctor_phases(
    phases: &[hpc_compose::spec::PhaseSpec],
    target_service: String,
    log_file: PathBuf,
) -> Result<PhasesDoctorOutput> {
    struct CompiledPhase<'a> {
        spec: &'a hpc_compose::spec::PhaseSpec,
        enter_re: Option<regex::bytes::Regex>,
        exit_re: Option<regex::bytes::Regex>,
        active: bool,
        count: u32,
        enter_disarmed: bool,
        exit_disarmed: bool,
    }

    let mut compiled: Vec<CompiledPhase<'_>> = Vec::with_capacity(phases.len());
    let mut declared_log_phases = Vec::new();
    let mut assumed_active_phases = Vec::new();
    for phase in phases {
        let enter_re = match &phase.enter {
            PhaseTriggerSpec::Log { service, pattern } if service == &target_service => Some(
                regex::bytes::RegexBuilder::new(pattern)
                    .unicode(false)
                    .build()
                    .with_context(|| {
                        format!("failed to compile phase '{}' enter pattern", phase.name)
                    })?,
            ),
            _ => None,
        };
        let exit_re = match &phase.exit {
            Some(PhaseTriggerSpec::Log { service, pattern }) if service == &target_service => Some(
                regex::bytes::RegexBuilder::new(pattern)
                    .unicode(false)
                    .build()
                    .with_context(|| {
                        format!("failed to compile phase '{}' exit pattern", phase.name)
                    })?,
            ),
            _ => None,
        };
        let assumed_active = enter_re.is_none() && exit_re.is_some();
        if assumed_active {
            assumed_active_phases.push(phase.name.clone());
        }
        if enter_re.is_some() || exit_re.is_some() {
            declared_log_phases.push(phase.name.clone());
        }
        compiled.push(CompiledPhase {
            spec: phase,
            enter_re,
            exit_re,
            active: assumed_active,
            count: u32::from(assumed_active),
            enter_disarmed: false,
            exit_disarmed: false,
        });
    }

    let file = fs::File::open(&log_file)
        .with_context(|| format!("failed to read log file {}", log_file.display()))?;
    let mut reader = BufReader::new(file);
    let mut buf = [0_u8; 64 * 1024];
    let mut transitions: Vec<PhaseDoctorTransition> = Vec::new();
    let mut lines_scanned = 0usize;
    let mut bytes_scanned = 0u64;
    let mut line_buf: Vec<u8> = Vec::new();
    let mut line_start_offset = 0u64;
    let mut pending_cr = false;

    let evaluate_line = |line: &[u8],
                         offset: u64,
                         line_number: usize,
                         compiled: &mut [CompiledPhase<'_>],
                         transitions: &mut Vec<PhaseDoctorTransition>| {
        if line.is_empty() || line.starts_with(b"[hpc-compose] ") {
            return;
        }
        // Evaluate exit triggers first, then enter triggers (matching runtime).
        for phase_state in compiled.iter_mut() {
            if phase_state.active
                && !phase_state.exit_disarmed
                && let Some(re) = &phase_state.exit_re
                && re.is_match(line)
            {
                phase_state.active = false;
                if !phase_state.spec.repeat {
                    phase_state.exit_disarmed = true;
                }
                transitions.push(PhaseDoctorTransition {
                    phase: phase_state.spec.name.clone(),
                    track: phase_state.spec.effective_track().to_string(),
                    event: "exited".to_string(),
                    trigger_type: "log".to_string(),
                    iteration: phase_state.count.max(1),
                    line_number,
                    byte_offset: offset,
                });
            }
        }
        for idx in 0..compiled.len() {
            if !compiled[idx].enter_disarmed
                && let Some(re) = &compiled[idx].enter_re
                && re.is_match(line)
            {
                let track = compiled[idx].spec.effective_track().to_string();
                if compiled[idx].active {
                    if compiled[idx].spec.repeat {
                        compiled[idx].active = false;
                        transitions.push(PhaseDoctorTransition {
                            phase: compiled[idx].spec.name.clone(),
                            track: track.clone(),
                            event: "exited".to_string(),
                            trigger_type: "implicit".to_string(),
                            iteration: compiled[idx].count,
                            line_number,
                            byte_offset: offset,
                        });
                    } else {
                        compiled[idx].enter_disarmed = true;
                        continue;
                    }
                }
                for (j, other) in compiled.iter_mut().enumerate() {
                    if j != idx && other.active && other.spec.effective_track() == track {
                        other.active = false;
                        if !other.spec.repeat {
                            other.exit_disarmed = true;
                        }
                        transitions.push(PhaseDoctorTransition {
                            phase: other.spec.name.clone(),
                            track: track.clone(),
                            event: "exited".to_string(),
                            trigger_type: "implicit".to_string(),
                            iteration: other.count.max(1),
                            line_number,
                            byte_offset: offset,
                        });
                    }
                }
                compiled[idx].count += 1;
                compiled[idx].active = true;
                if !compiled[idx].spec.repeat {
                    compiled[idx].enter_disarmed = true;
                }
                transitions.push(PhaseDoctorTransition {
                    phase: compiled[idx].spec.name.clone(),
                    track,
                    event: "entered".to_string(),
                    trigger_type: "log".to_string(),
                    iteration: compiled[idx].count,
                    line_number,
                    byte_offset: offset,
                });
            }
        }
    };

    // Stream raw bytes splitting on `\n`, `\r`, or `\r\n` to match the in-job
    // incremental scanner's `\r` -> `\n` normalization, preserving exact raw
    // byte offsets and skipping any unterminated trailing line at EOF.
    loop {
        let n = reader
            .read(&mut buf)
            .with_context(|| format!("failed to read log file {}", log_file.display()))?;
        if n == 0 {
            break;
        }
        for &byte in &buf[..n] {
            let byte_pos = bytes_scanned;
            bytes_scanned += 1;
            if pending_cr {
                pending_cr = false;
                if byte == b'\n' {
                    line_start_offset = bytes_scanned;
                    continue;
                }
            }
            if byte == b'\n' || byte == b'\r' {
                lines_scanned += 1;
                evaluate_line(
                    &line_buf,
                    line_start_offset,
                    lines_scanned,
                    &mut compiled,
                    &mut transitions,
                );
                line_buf.clear();
                line_start_offset = bytes_scanned;
                if byte == b'\r' {
                    pending_cr = true;
                }
            } else {
                if line_buf.is_empty() {
                    line_start_offset = byte_pos;
                }
                if line_buf.len() < MAX_PHASE_DOCTOR_LINE_BYTES {
                    line_buf.push(byte);
                }
            }
        }
    }

    let matched_names: BTreeSet<&str> = transitions
        .iter()
        .filter(|t| t.trigger_type == "log")
        .map(|t| t.phase.as_str())
        .collect();
    let unmatched_phases: Vec<String> = declared_log_phases
        .iter()
        .filter(|name| !matched_names.contains(name.as_str()))
        .cloned()
        .collect();
    let ok = !transitions.is_empty() && unmatched_phases.is_empty();
    let mut notes = Vec::new();
    if !assumed_active_phases.is_empty() {
        notes.push(format!(
            "phase(s) with non-log enter triggers were assumed active prior to scanning so their log exit triggers could be dry-run: {}",
            assumed_active_phases.join(", ")
        ));
    }
    if !line_buf.is_empty() {
        notes.push(format!(
            "skipped unterminated final line ({} bytes) without trailing \\n or \\r (matching runtime scanner deferral)",
            line_buf.len()
        ));
    }
    if transitions.is_empty() {
        notes.push(format!(
            "no declared type: log phase triggers matched in {}",
            log_file.display()
        ));
    } else if !unmatched_phases.is_empty() {
        notes.push(format!(
            "{} declared log-triggered phase(s) did not match: {}",
            unmatched_phases.len(),
            unmatched_phases.join(", ")
        ));
    }

    Ok(PhasesDoctorOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        ok,
        service: target_service,
        log_file,
        lines_scanned,
        bytes_scanned,
        declared_log_phases,
        transitions,
        unmatched_phases,
        notes,
    })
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
    let plan = load::load_plan(load::LoadRequest::from_context(&context))?;
    let runtime_plan = load::analysis_plan(&plan);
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
    let progress = PrepareProgress::new(smoke_plan, show_progress);
    progress.run("Preparing probe image", || {
        prepare_runtime_plan_with_reporter(
            smoke_plan,
            &load::prepare_options(context, false, false),
            &progress,
        )
    })?;
    Ok(())
}

/// The `doctor` report plus a shell-completion tip shown after it (missing
/// completions are a convenience, never a warning).
struct DoctorOutcome {
    report: Report,
    completion_tip: Option<String>,
}

fn run_doctor(target: &DoctorTarget<'_>, show_progress: bool) -> DoctorOutcome {
    let binaries = target.binaries;
    let progress = CountedProgress::new(show_progress, "Checking environment", 5);
    let mut items = Vec::new();

    progress.start_item("Slurm");
    let srun_found = check_slurm(&mut items, binaries);

    progress.start_item("container runtimes");
    let runtimes = ContainerRuntimes {
        enroot: run_capture(binaries.enroot.value.as_str(), &["version"]),
        pyxis: srun_found.then(|| pyxis_available(binaries.srun.value.as_str())),
        apptainer: runtime_version(binaries.apptainer.value.as_str()),
        singularity: runtime_version(binaries.singularity.value.as_str()),
    };
    check_container_runtimes(&mut items, &runtimes, target.backend);

    progress.start_item("GPU");
    check_gpu(&mut items);

    progress.start_item("cache directory");
    check_cache_dir(&mut items, &resolve_doctor_cache_dir(target.cache_dir));

    progress.start_item("shell completions");
    let completion_tip = match installed_completions() {
        Some(location) => {
            items.push(Item::ok(format!(
                "shell completions: installed ({location})"
            )));
            None
        }
        None => Some(completion_tip(env::var("SHELL").ok().as_deref())),
    };
    let has_blockers = items.iter().any(|item| item.level == Level::Error);
    progress.finish(!has_blockers);

    DoctorOutcome {
        report: Report {
            items,
            ..Report::default()
        },
        completion_tip,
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
/// nearest-match suggestion via [`crate::suggest::unknown_name_in`].
fn service_not_found_message(plan: &RuntimePlan, name: &str, location: &str) -> String {
    let available: Vec<&str> = plan
        .ordered_services
        .iter()
        .map(|service| service.name.as_str())
        .collect();
    crate::suggest::unknown_name_in("service", name, location, &available)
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

/// Redacts `x-slurm.mpi.host_mpi.env` values before they are printed in text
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

/// How long the interrupt and timeout paths wait for the stdout/stderr reader
/// threads after killing sbatch. A grandchild that inherited the pipes can keep
/// them open indefinitely, so the join is bounded; only complete lines read by
/// then are trusted for the job id.
const PIPE_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// How an `sbatch --wait` probe stopped.
enum SbatchWaitEnd {
    Exited(std::process::ExitStatus),
    TimedOut(std::process::ExitStatus),
    Interrupted,
}

/// Runs `sbatch --wait` for a probe job, reporting the job id as soon as
/// sbatch prints it and a countdown to `timeout`. stdout/stderr are drained on
/// reader threads. On timeout or Ctrl-C the waiting sbatch is killed and
/// reaped, the readers are drained (bounded by [`PIPE_DRAIN_TIMEOUT`]), and
/// only then is the probe job cancelled, so the id is read from the most
/// complete output available. Ctrl-C returns an interrupted error naming what
/// was cleaned up, including when sbatch itself already exited from the same
/// Ctrl-C.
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
    let stdout = spawn_pipe_reader(child.stdout.take());
    let stderr = spawn_pipe_reader(child.stderr.take());
    let start = Instant::now();
    let mut reported_job = false;
    progress.set_phase("submitting");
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
        std::thread::sleep(Duration::from_millis(100));
    };
    let (status, timed_out) = match end {
        SbatchWaitEnd::Exited(status) => (status, false),
        SbatchWaitEnd::Interrupted => {
            let deadline = Instant::now() + pipe_drain_timeout;
            let (stdout, stdout_complete) = stdout.finish_by(deadline);
            let _ = stderr.finish_by(deadline);
            let note = cancel_timed_out_probe(scancel_bin, &stdout, stdout_complete, "interrupted");
            progress.finish(false);
            return Err(InterruptedError::new("doctor probe", note).into());
        }
        SbatchWaitEnd::TimedOut(status) => (status, true),
    };
    let (stdout, stderr) = if timed_out {
        let deadline = Instant::now() + pipe_drain_timeout;
        let (stdout, stdout_complete) = stdout.finish_by(deadline);
        let (mut stderr, _) = stderr.finish_by(deadline);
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
        let (stderr, _) = stderr.finish_by(deadline);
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

/// Drains a child pipe on a background thread, exposing what has been read so
/// far (to capture the job id before killing sbatch) and the full output once
/// the pipe closes.
struct PipeReader {
    buffer: Arc<Mutex<Vec<u8>>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl PipeReader {
    fn snapshot(&self) -> String {
        let buffer = self
            .buffer
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        String::from_utf8_lossy(&buffer).to_string()
    }

    /// Joins the reader if it reaches EOF before `deadline`; otherwise leaves
    /// it detached. Returns what was read and whether the pipe reached EOF
    /// (only then may an unterminated final line be trusted).
    fn finish_by(mut self, deadline: Instant) -> (String, bool) {
        let Some(handle) = self.handle.take() else {
            return (self.snapshot(), true);
        };
        while !handle.is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let complete = handle.is_finished();
        if complete {
            let _ = handle.join();
        }
        (self.snapshot(), complete)
    }
}

fn spawn_pipe_reader(pipe: Option<impl Read + Send + 'static>) -> PipeReader {
    let buffer = Arc::new(Mutex::new(Vec::new()));
    let handle = pipe.map(|mut pipe| {
        let buffer = Arc::clone(&buffer);
        std::thread::spawn(move || {
            let mut chunk = [0_u8; 4096];
            loop {
                match pipe.read(&mut chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(read) => buffer
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner())
                        .extend_from_slice(&chunk[..read]),
                }
            }
        })
    });
    PipeReader { buffer, handle }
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

/// Extracts the job id sbatch acknowledged: a line that is exactly
/// `Submitted batch job <digits>` (optionally followed by `on cluster <name>`)
/// or the `--parsable` form `<digits>` / `<digits>;<cluster>`. Only complete
/// lines count: every newline-terminated line, plus the final unterminated
/// line when `output_complete` says the stream reached EOF. A partial line
/// such as `Submitted batch job 12` (with `345` still in flight) or a number in
/// unrelated output is never taken for a job id.
fn parse_submitted_job_id(output: &str, output_complete: bool) -> Option<&str> {
    let complete = if output_complete {
        output
    } else {
        &output[..output.rfind('\n')?]
    };
    complete.lines().find_map(submitted_job_id_from_line)
}

fn submitted_job_id_from_line(line: &str) -> Option<&str> {
    let is_job_id = |token: &str| !token.is_empty() && token.bytes().all(|b| b.is_ascii_digit());
    let line = line.trim();
    let tokens = line.split_whitespace().collect::<Vec<_>>();
    match tokens.as_slice() {
        ["Submitted", "batch", "job", id]
        | ["Submitted", "batch", "job", id, "on", "cluster", _]
            if is_job_id(id) =>
        {
            Some(id)
        }
        [parsable] => {
            let id = parsable.split_once(';').map_or(*parsable, |(id, _)| id);
            is_job_id(id).then_some(id)
        }
        _ => None,
    }
}

/// User-level advice for a missing Slurm client command.
const SLURM_MISSING_FIX: &str = "Run hpc-compose on a cluster login node; if Slurm is installed there, load it (for example `module load slurm`) or add it to PATH, or ask your site support.";

/// Records the Slurm client commands. Returns whether `srun` is usable, which
/// the Pyxis probe needs.
fn check_slurm(items: &mut Vec<Item>, binaries: &ResolvedBinaries) -> bool {
    let commands: [(&str, &str, Option<&str>); 5] = [
        ("sbatch", binaries.sbatch.value.as_str(), None),
        ("srun", binaries.srun.value.as_str(), None),
        (
            "squeue",
            binaries.squeue.value.as_str(),
            Some("needed for status and watch"),
        ),
        (
            "sacct",
            binaries.sacct.value.as_str(),
            Some("needed for status and stats after a job ends"),
        ),
        (
            "scancel",
            binaries.scancel.value.as_str(),
            Some("needed for cancel and down"),
        ),
    ];
    let mut srun_found = false;
    for (name, bin, optional_use) in commands {
        match run_capture(bin, &["--version"]) {
            Some(version) => {
                srun_found |= name == "srun";
                items.push(Item::ok(format!("{name}: {version}")));
            }
            None => match optional_use {
                None => items.push(Item::error(format!("{name} not found"), SLURM_MISSING_FIX)),
                Some(use_) => items.push(Item::warn(
                    format!("{name} not found ({use_})"),
                    SLURM_MISSING_FIX,
                )),
            },
        }
    }
    srun_found
}

/// Probe results for the container runtimes `x-runtime.backend` can select.
struct ContainerRuntimes {
    enroot: Option<String>,
    /// `None` when `srun` itself is missing, so Pyxis could not be probed.
    pyxis: Option<bool>,
    apptainer: Option<String>,
    singularity: Option<String>,
}

impl ContainerRuntimes {
    fn usable(&self, backend: RuntimeBackend) -> bool {
        match backend {
            RuntimeBackend::Pyxis => self.enroot.is_some() && self.pyxis == Some(true),
            RuntimeBackend::Apptainer => self.apptainer.is_some(),
            RuntimeBackend::Singularity => self.singularity.is_some(),
            RuntimeBackend::Host => true,
        }
    }

    /// The container backends usable here, in preference order.
    fn usable_backends(&self) -> Vec<RuntimeBackend> {
        [
            RuntimeBackend::Pyxis,
            RuntimeBackend::Apptainer,
            RuntimeBackend::Singularity,
        ]
        .into_iter()
        .filter(|backend| self.usable(*backend))
        .collect()
    }
}

/// Container backends are alternatives: only one has to work. A missing
/// runtime blocks only when no backend is usable, or when the compose file
/// selects that backend; otherwise it is expected on this node.
fn check_container_runtimes(
    items: &mut Vec<Item>,
    runtimes: &ContainerRuntimes,
    requested: Option<RuntimeBackend>,
) {
    let usable = runtimes.usable_backends();
    let usable_names = usable
        .iter()
        .map(|backend| backend.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    // User-level advice for a missing `backend`; `None` asks for any runtime.
    let alternatives_fix = |backend: Option<RuntimeBackend>| {
        match backend {
        Some(backend) if !usable.is_empty() => format!(
            "Load it (for example `module load {}`) or ask your site support, or switch x-runtime.backend to {usable_names}, which is available here.",
            backend_module_hint(backend)
        ),
        Some(backend) => format!(
            "Load it (for example `module load {}`; module names vary by site), check PATH, or ask your site support which container runtime they provide. x-runtime.backend=host runs without containers.",
            backend_module_hint(backend)
        ),
        None => "Load a container runtime (for example `module load apptainer`; module names vary by site), check PATH, or ask your site support which runtime they provide. x-runtime.backend=host runs without containers.".to_string(),
    }
    };
    // Severity for a missing piece of `backend`.
    let missing = |backend: RuntimeBackend, message: String| -> Item {
        if requested == Some(backend) {
            return Item::error(
                format!(
                    "{message}; the compose file selects x-runtime.backend={}",
                    backend.as_str()
                ),
                alternatives_fix(Some(backend)),
            );
        }
        let context = match requested {
            // The fix is given once, on the "no container runtime is usable"
            // blocker below, instead of repeating it for every backend.
            None if usable.is_empty() => {
                return Item {
                    remediation: None,
                    ..Item::contextual(message, String::new())
                };
            }
            None => format!("{usable_names} is available here"),
            Some(RuntimeBackend::Host) => "this compose file runs without containers".to_string(),
            Some(selected) => format!(
                "the compose file selects x-runtime.backend={}",
                selected.as_str()
            ),
        };
        Item::contextual(
            format!(
                "{message} (only needed for x-runtime.backend={}; {context})",
                backend.as_str()
            ),
            format!(
                "Nothing to do unless you switch to x-runtime.backend={}.",
                backend.as_str()
            ),
        )
    };

    match &runtimes.enroot {
        Some(version) => items.push(Item::ok(format!("enroot: {version}"))),
        None => items.push(missing(RuntimeBackend::Pyxis, "enroot not found".into())),
    }
    match runtimes.pyxis {
        Some(true) => items.push(Item::ok("Pyxis: available")),
        Some(false) => items.push(missing(
            RuntimeBackend::Pyxis,
            "Pyxis not available (srun --help does not advertise --container-image)".into(),
        )),
        None => items.push(missing(
            RuntimeBackend::Pyxis,
            "Pyxis not checked (srun not found)".into(),
        )),
    }
    for (backend, version) in [
        (RuntimeBackend::Apptainer, &runtimes.apptainer),
        (RuntimeBackend::Singularity, &runtimes.singularity),
    ] {
        match version {
            Some(version) => items.push(Item::ok(format!("{}: {version}", backend.as_str()))),
            None => items.push(missing(backend, format!("{} not found", backend.as_str()))),
        }
    }
    if requested.is_none() && usable.is_empty() {
        items.push(Item::error(
            "no container runtime is usable: Enroot+Pyxis, Apptainer, and Singularity were all not found",
            alternatives_fix(None),
        ));
    }
}

/// The module name users typically load for a backend.
fn backend_module_hint(backend: RuntimeBackend) -> &'static str {
    match backend {
        RuntimeBackend::Pyxis => "enroot",
        RuntimeBackend::Apptainer => "apptainer",
        RuntimeBackend::Singularity => "singularity",
        RuntimeBackend::Host => "",
    }
}

fn runtime_version(runtime_bin: &str) -> Option<String> {
    run_capture(runtime_bin, &["--version"]).or_else(|| run_capture(runtime_bin, &["version"]))
}

fn pyxis_available(srun_bin: &str) -> bool {
    process_probe::capture(srun_bin, &["--help"], "srun").is_ok_and(|output| {
        String::from_utf8_lossy(&output.stdout).contains("--container-image")
            || String::from_utf8_lossy(&output.stderr).contains("--container-image")
    })
}

/// GPU tools are absent on most login nodes by design; their absence is
/// contextual, never a blocker.
fn check_gpu(items: &mut Vec<Item>) {
    if let Ok(out) = process_probe::capture("nvidia-smi", &["-L"], "nvidia-smi")
        && out.status.success()
    {
        let count = String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter(|l| l.trim_start().starts_with("GPU "))
            .count();
        items.push(Item::ok(format!("GPU: {count} NVIDIA device(s) detected")));
        return;
    }
    if let Ok(out) = process_probe::capture("amd-smi", &["list"], "amd-smi")
        && out.status.success()
    {
        let count = String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter(|l| l.trim_start().starts_with("GPU:"))
            .count();
        items.push(Item::ok(format!(
            "GPU: {count} AMD ROCm device(s) detected via amd-smi"
        )));
        return;
    }
    if let Ok(out) = process_probe::capture("rocm-smi", &["--showid"], "rocm-smi")
        && out.status.success()
    {
        let mut indices = BTreeSet::new();
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            if let Some(after) = line.split("GPU[").nth(1)
                && let Some((idx, _)) = after.split_once(']')
            {
                let idx = idx.trim();
                if !idx.is_empty() {
                    indices.insert(idx.to_string());
                }
            }
        }
        let count = indices.len();
        items.push(Item::ok(format!(
            "GPU: {count} AMD ROCm device(s) detected via rocm-smi"
        )));
        return;
    }
    items.push(Item::contextual(
        "no GPU tool (nvidia-smi, amd-smi, rocm-smi) found on this node (none needed on a login node; GPU metrics run on compute nodes)",
        "To check GPUs, run `nvidia-smi` or `amd-smi`/`rocm-smi` inside a GPU allocation (for example `srun --gres=gpu:1 nvidia-smi`).",
    ));
}

/// The cache directory doctor checks: the spec's `x-slurm.cache_dir`, or the
/// default `$XDG_CACHE_HOME/hpc-compose` (`~/.cache/hpc-compose`).
fn resolve_doctor_cache_dir(active_cache_dir: Option<&Path>) -> PathBuf {
    active_cache_dir.map(Path::to_path_buf).unwrap_or_else(|| {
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
    })
}

/// Checks the cache directory without touching disk: an existing directory
/// must be writable; a missing one must have a writable existing ancestor
/// (`prepare` creates it later). The search for that ancestor only climbs past
/// components that do not exist: an ancestor that exists but is not a
/// directory, or one that cannot be inspected (for example permission
/// denied), is a blocker because `prepare` could not create the cache there.
fn check_cache_dir(items: &mut Vec<Item>, cache_dir: &Path) {
    const FIX: &str = "Set slurm.cache_dir to a writable shared path (visible from login and compute nodes), or fix its permissions.";
    let missing = match fs::metadata(cache_dir) {
        Ok(metadata) if metadata.is_dir() => {
            if dir_is_writable(cache_dir) {
                items.push(Item::ok(format!(
                    "cache dir: {} (writable)",
                    cache_dir.display()
                )));
            } else {
                items.push(Item::error(
                    format!("cache dir {} is not writable", cache_dir.display()),
                    FIX,
                ));
            }
            return;
        }
        Ok(_) => {
            items.push(Item::error(
                format!(
                    "cache dir {} exists but is not a directory",
                    cache_dir.display()
                ),
                FIX,
            ));
            return;
        }
        Err(err) => err,
    };
    if !cache_path_is_absent(&missing) {
        items.push(Item::error(
            format!(
                "cache dir {} cannot be inspected: {missing}",
                cache_dir.display()
            ),
            FIX,
        ));
        return;
    }
    let mut ancestor = cache_dir;
    loop {
        let Some(parent) = ancestor.parent() else {
            items.push(Item::error(
                format!(
                    "cache dir {} has no existing parent directory",
                    cache_dir.display()
                ),
                FIX,
            ));
            return;
        };
        ancestor = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        match fs::metadata(ancestor) {
            Ok(metadata) if metadata.is_dir() => {
                if dir_is_writable(ancestor) {
                    items.push(Item::ok(format!(
                        "cache dir: {} does not exist yet; would create it ({} is writable)",
                        cache_dir.display(),
                        ancestor.display()
                    )));
                } else {
                    items.push(Item::error(
                        format!(
                            "cache dir {} does not exist and {} is not writable",
                            cache_dir.display(),
                            ancestor.display()
                        ),
                        FIX,
                    ));
                }
                return;
            }
            Ok(_) => {
                items.push(Item::error(
                    format!(
                        "cache dir {} cannot be created: {} exists but is not a directory",
                        cache_dir.display(),
                        ancestor.display()
                    ),
                    FIX,
                ));
                return;
            }
            Err(err) if cache_path_is_absent(&err) => {}
            Err(err) => {
                items.push(Item::error(
                    format!(
                        "cache dir {} cannot be created: cannot inspect {}: {err}",
                        cache_dir.display(),
                        ancestor.display()
                    ),
                    FIX,
                ));
                return;
            }
        }
        if ancestor == Path::new(".") {
            items.push(Item::error(
                format!(
                    "cache dir {} has no existing parent directory",
                    cache_dir.display()
                ),
                FIX,
            ));
            return;
        }
    }
}

/// Whether a metadata error only means "this path does not exist", so the
/// ancestor search may keep climbing. `NotADirectory` (a file somewhere above)
/// also climbs, which then reports that file as the blocker by name.
fn cache_path_is_absent(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

/// Whether the current user may create entries in `dir`, checked with
/// `access(2)` so `doctor` never writes to disk.
#[cfg(unix)]
fn dir_is_writable(dir: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = std::ffi::CString::new(dir.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: `path` is a valid NUL-terminated string that outlives the call,
    // and access(2) only reads it.
    unsafe { libc::access(path.as_ptr(), libc::W_OK | libc::X_OK) == 0 }
}

/// Without `access(2)` the check reads the directory's read-only attribute,
/// which also keeps `doctor` from writing to disk.
#[cfg(not(unix))]
fn dir_is_writable(dir: &Path) -> bool {
    fs::metadata(dir).is_ok_and(|metadata| metadata.is_dir() && !metadata.permissions().readonly())
}

/// Where hpc-compose completions are installed, if anywhere: a zsh function
/// file on `~/.zfunc` or `$FPATH`, the fish or bash-completion user
/// directories, or a shell rc file that sources `hpc-compose completions`.
fn installed_completions() -> Option<String> {
    let home = env::var_os("HOME").map(PathBuf::from)?;
    let config_home = env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".config"));
    let data_home = env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".local/share"));
    let mut files = vec![
        home.join(".zfunc/_hpc-compose"),
        config_home.join("fish/completions/hpc-compose.fish"),
        data_home.join("bash-completion/completions/hpc-compose"),
    ];
    if let Some(fpath) = env::var_os("FPATH") {
        files.extend(env::split_paths(&fpath).map(|dir| dir.join("_hpc-compose")));
    }
    if let Some(file) = files.iter().find(|file| file.is_file()) {
        return Some(file.display().to_string());
    }
    [".bashrc", ".zshrc"]
        .into_iter()
        .map(|rc| home.join(rc))
        .find(|rc| {
            fs::read_to_string(rc)
                .is_ok_and(|contents| contents.contains("hpc-compose completions"))
        })
        .map(|rc| rc.display().to_string())
}

/// A one-line tip for enabling completions in the user's shell.
fn completion_tip(shell: Option<&str>) -> String {
    let shell = shell
        .and_then(|shell| Path::new(shell).file_name())
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    let how = match shell {
        "zsh" => {
            "run `hpc-compose completions zsh > ~/.zfunc/_hpc-compose` (with ~/.zfunc on your fpath)"
        }
        "fish" => {
            "run `hpc-compose completions fish > ~/.config/fish/completions/hpc-compose.fish`"
        }
        _ => "add `source <(hpc-compose completions bash)` to ~/.bashrc",
    };
    format!("enable shell completions: {how}")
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

fn print_doctor_report(
    outcome: &DoctorOutcome,
    target: &DoctorTarget<'_>,
    options: &DoctorOptions,
) {
    let report = &outcome.report;
    output::print_report_stdout("Doctor", report, options.verbose);
    if options.quiet {
        return;
    }
    let style = hpc_compose::term::StyleContext::stdout();
    if let Some(tip) = &outcome.completion_tip {
        println!("{} {tip}", style.muted("Tip:"));
    }
    let command_context = target.command_context.as_deref().unwrap_or_default();
    let next = if report.has_errors() {
        format!("hpc-compose doctor{command_context}   # after fixing the blockers above")
    } else {
        format!(
            "hpc-compose preflight{command_context}   # check a compose file against this environment"
        )
    };
    output::print_next_steps(&[next]);
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use hpc_compose::context::{ResolvedValue, ValueSource};
    use hpc_compose::diagnostics::Level;
    use hpc_compose::planner::{ImageSource, ServicePlacement};
    use hpc_compose::spec::{MpiConfig, MpiType, RuntimeConfig, ServiceSlurmConfig};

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
            drift: None,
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
            ssh: resolved_string("/definitely/missing-ssh"),
            rsync: resolved_string("/definitely/missing-rsync"),
            ssh_keygen: resolved_string("/definitely/missing-ssh-keygen"),
            cosign: resolved_string("/definitely/missing-cosign"),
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
        write_executable(&slow, "#!/bin/sh\nsleep 2\n");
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
            let err = run_sbatch_wait_until(
                sbatch.to_str().expect("sbatch path"),
                scancel.to_str().expect("scancel path"),
                &script,
                Duration::from_secs(20),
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
        let err = run_sbatch_wait_until(
            sbatch.to_str().expect("sbatch path"),
            scancel.to_str().expect("scancel path"),
            &script,
            Duration::from_secs(20),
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
        let result = run_sbatch_wait_until_with_drain(
            sbatch.to_str().expect("sbatch path"),
            scancel.to_str().expect("scancel path"),
            &script,
            Duration::from_millis(1200),
            Duration::from_millis(200),
            &WaitProgress::new(false, "probe", None),
            || false,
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
        // `sbatch --wait` prints the job id at submission, then blocks.
        let sbatch = tmpdir.path().join("sbatch-wait");
        write_executable(
            &sbatch,
            "#!/bin/sh\nprintf 'Submitted batch job 4242\\n'\nexec sleep 30\n",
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
        let result = run_sbatch_wait(
            sbatch.to_str().expect("sbatch path"),
            scancel.to_str().expect("scancel path"),
            &script,
            Duration::from_millis(500),
            &WaitProgress::new(false, "probe", None),
        )
        .expect("timed out sbatch");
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

    fn runtimes(apptainer: bool) -> ContainerRuntimes {
        ContainerRuntimes {
            enroot: None,
            pyxis: Some(false),
            apptainer: apptainer.then(|| "apptainer version 1.3.0".to_string()),
            singularity: None,
        }
    }

    fn runtime_items(runtimes: &ContainerRuntimes, requested: Option<RuntimeBackend>) -> Vec<Item> {
        let mut items = Vec::new();
        check_container_runtimes(&mut items, runtimes, requested);
        items
    }

    fn errors(items: &[Item]) -> Vec<&str> {
        items
            .iter()
            .filter(|item| item.level == Level::Error)
            .map(|item| item.message.as_str())
            .collect()
    }

    #[test]
    fn container_backends_are_alternatives_without_a_compose_file() {
        let items = runtime_items(&runtimes(true), None);
        assert!(errors(&items).is_empty(), "{items:?}");
        let enroot = items
            .iter()
            .find(|item| item.message.starts_with("enroot not found"))
            .expect("enroot item");
        assert!(enroot.contextual);
        assert_eq!(
            enroot.message,
            "enroot not found (only needed for x-runtime.backend=pyxis; apptainer is available here)"
        );
        assert!(
            items
                .iter()
                .any(|item| item.level == Level::Ok && item.message.starts_with("apptainer: "))
        );

        let none_usable = runtime_items(&runtimes(false), None);
        assert_eq!(
            errors(&none_usable),
            vec![
                "no container runtime is usable: Enroot+Pyxis, Apptainer, and Singularity were all not found"
            ]
        );
        // The shared fix is printed once, on the blocker, not per backend.
        assert_eq!(
            none_usable
                .iter()
                .filter(|item| item.remediation.is_some())
                .count(),
            1
        );
    }

    #[test]
    fn requested_backend_is_the_only_blocker_and_names_alternatives() {
        let items = runtime_items(&runtimes(true), Some(RuntimeBackend::Pyxis));
        assert_eq!(
            errors(&items),
            vec![
                "enroot not found; the compose file selects x-runtime.backend=pyxis",
                "Pyxis not available (srun --help does not advertise --container-image); the compose file selects x-runtime.backend=pyxis",
            ]
        );
        let enroot = items
            .iter()
            .find(|item| item.message.starts_with("enroot not found"))
            .expect("enroot item");
        assert_eq!(
            enroot.remediation.as_deref(),
            Some(
                "Load it (for example `module load enroot`) or ask your site support, or switch x-runtime.backend to apptainer, which is available here."
            )
        );

        let none_usable = runtime_items(&runtimes(false), Some(RuntimeBackend::Pyxis));
        let singularity = none_usable
            .iter()
            .find(|item| item.message.starts_with("singularity not found"))
            .expect("singularity item");
        assert!(singularity.contextual);
        assert_eq!(
            singularity.message,
            "singularity not found (only needed for x-runtime.backend=singularity; the compose file selects x-runtime.backend=pyxis)"
        );

        let host = runtime_items(&runtimes(false), Some(RuntimeBackend::Host));
        assert!(errors(&host).is_empty(), "{host:?}");
        assert!(host.iter().all(
            |item| item.level == Level::Ok || item.message.contains("runs without containers")
        ));
    }

    #[test]
    fn cache_dir_check_reports_would_create_without_touching_disk() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let missing = tmpdir.path().join("cache/hpc-compose");
        let mut items = Vec::new();
        check_cache_dir(&mut items, &missing);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].level, Level::Ok);
        assert_eq!(
            items[0].message,
            format!(
                "cache dir: {} does not exist yet; would create it ({} is writable)",
                missing.display(),
                tmpdir.path().display()
            )
        );
        assert!(!missing.exists(), "doctor must not create the cache dir");
        assert!(!tmpdir.path().join("cache").exists());

        let mut existing = Vec::new();
        check_cache_dir(&mut existing, tmpdir.path());
        assert_eq!(
            existing[0].message,
            format!("cache dir: {} (writable)", tmpdir.path().display())
        );

        let file = tmpdir.path().join("not-a-dir");
        fs::write(&file, "").expect("file");
        let mut not_dir = Vec::new();
        check_cache_dir(&mut not_dir, &file);
        assert_eq!(not_dir[0].level, Level::Error);
        assert!(
            not_dir[0]
                .message
                .ends_with("exists but is not a directory")
        );

        // Root bypasses permission bits, so only check read-only parents as a user.
        if unsafe { libc::geteuid() } != 0 {
            let locked = tmpdir.path().join("locked");
            fs::create_dir(&locked).expect("locked dir");
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o555)).expect("chmod");
            let mut blocked = Vec::new();
            check_cache_dir(&mut blocked, &locked.join("cache"));
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).expect("chmod back");
            assert_eq!(blocked[0].level, Level::Error);
            assert!(blocked[0].message.ends_with("is not writable"));
        }
    }

    #[test]
    fn cache_dir_check_blocks_on_file_or_unreadable_ancestors_instead_of_climbing() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        // A file in the middle of the path: prepare could never create the
        // cache below it, even though the tmpdir above it is writable.
        let file = tmpdir.path().join("plain-file");
        fs::write(&file, "").expect("file");
        let mut below_file = Vec::new();
        check_cache_dir(&mut below_file, &file.join("sub/cache"));
        assert_eq!(below_file.len(), 1);
        assert_eq!(below_file[0].level, Level::Error, "{:?}", below_file[0]);
        assert_eq!(
            below_file[0].message,
            format!(
                "cache dir {} cannot be created: {} exists but is not a directory",
                file.join("sub/cache").display(),
                file.display()
            )
        );

        // Root bypasses permission bits, so only check unsearchable parents as a user.
        if unsafe { libc::geteuid() } != 0 {
            let sealed = tmpdir.path().join("sealed");
            fs::create_dir(&sealed).expect("sealed dir");
            fs::set_permissions(&sealed, fs::Permissions::from_mode(0o000)).expect("chmod");
            let mut denied = Vec::new();
            check_cache_dir(&mut denied, &sealed.join("sub/cache"));
            fs::set_permissions(&sealed, fs::Permissions::from_mode(0o755)).expect("chmod back");
            assert_eq!(denied[0].level, Level::Error, "{:?}", denied[0]);
            assert!(
                denied[0].message.contains("cannot be inspected"),
                "{}",
                denied[0].message
            );
        }
    }

    #[test]
    fn completion_detection_checks_user_install_paths_and_rc_files() {
        let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
        let saved = ["HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "FPATH"]
            .map(|key| (key, env::var_os(key)));
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let home = tmpdir.path().join("home");
        fs::create_dir_all(&home).expect("home");
        // SAFETY: serialized by the shared env lock and restored below.
        unsafe {
            env::set_var("HOME", &home);
            env::remove_var("XDG_CONFIG_HOME");
            env::remove_var("XDG_DATA_HOME");
            env::set_var("FPATH", tmpdir.path().join("fpath"));
        }

        let none = installed_completions();

        fs::write(
            home.join(".bashrc"),
            "source <(hpc-compose completions bash)\n",
        )
        .expect("rc");
        let from_rc = installed_completions();

        let fpath_dir = tmpdir.path().join("fpath");
        fs::create_dir_all(&fpath_dir).expect("fpath dir");
        fs::write(fpath_dir.join("_hpc-compose"), "#compdef hpc-compose\n").expect("zsh");
        let from_fpath = installed_completions();

        let fish = home.join(".config/fish/completions/hpc-compose.fish");
        fs::create_dir_all(fish.parent().expect("parent")).expect("fish dir");
        fs::write(&fish, "complete -c hpc-compose\n").expect("fish");
        let from_fish = installed_completions();

        for (key, value) in saved {
            // SAFETY: serialized by the shared env lock.
            unsafe {
                match value {
                    Some(value) => env::set_var(key, value),
                    None => env::remove_var(key),
                }
            }
        }

        assert_eq!(none, None);
        assert_eq!(from_rc, Some(home.join(".bashrc").display().to_string()));
        assert_eq!(
            from_fpath,
            Some(fpath_dir.join("_hpc-compose").display().to_string())
        );
        assert_eq!(from_fish, Some(fish.display().to_string()));
    }

    #[test]
    fn completion_tip_names_the_install_command_for_the_login_shell() {
        assert!(
            completion_tip(Some("/bin/zsh")).contains("completions zsh > ~/.zfunc/_hpc-compose")
        );
        assert!(
            completion_tip(Some("/usr/bin/fish"))
                .contains("~/.config/fish/completions/hpc-compose.fish")
        );
        assert_eq!(
            completion_tip(None),
            "enable shell completions: add `source <(hpc-compose completions bash)` to ~/.bashrc"
        );
    }

    #[test]
    fn simulate_doctor_phases_handles_non_log_enter_raw_offsets_byte_regex_and_unterminated_eof() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");

        // 1. Non-log enter (marker) + log exit assumes phase active before scanning.
        let phases_non_log_enter: Vec<hpc_compose::spec::PhaseSpec> =
            serde_json::from_value(serde_json::json!([
                {
                    "name": "warmup",
                    "enter": { "type": "marker" },
                    "exit": { "type": "log", "service": "trainer", "pattern": "^warmup done$" }
                }
            ]))
            .expect("phase spec");
        let log1 = tmpdir.path().join("warmup.log");
        fs::write(&log1, "starting...\nwarmup done\n").expect("write log1");
        let out1 = simulate_doctor_phases(&phases_non_log_enter, "trainer".to_string(), log1)
            .expect("sim");
        assert!(out1.ok, "{out1:?}");
        assert_eq!(out1.transitions.len(), 1);
        assert_eq!(out1.transitions[0].phase, "warmup");
        assert_eq!(out1.transitions[0].event, "exited");
        assert!(
            out1.notes
                .iter()
                .any(|n| n.contains("assumed active prior to scanning")),
            "{:?}",
            out1.notes
        );

        // 2. Non-UTF-8 bytes preserve exact raw file byte offsets, `^.$` uses
        //    C-locale byte semantics (rejecting 2-byte UTF-8 `é`), and an
        //    unterminated final line is deferred/skipped like runtime.
        let phases_byte: Vec<hpc_compose::spec::PhaseSpec> =
            serde_json::from_value(serde_json::json!([
                {
                    "name": "single_byte",
                    "enter": { "type": "log", "service": "trainer", "pattern": "^.$" }
                },
                {
                    "name": "epoch",
                    "enter": { "type": "log", "service": "trainer", "pattern": "^epoch 1$" }
                }
            ]))
            .expect("byte phase spec");
        let log2 = tmpdir.path().join("raw.log");
        // Bytes: 0..2 = \xff\xfe, 2 = \n, 3..5 = "é" (\xc3\xa9), 5 = \n,
        // 6..13 = "epoch 1", 13 = \n, 14..15 = "x" (unterminated!)
        let mut raw = Vec::new();
        raw.extend_from_slice(&[0xff, 0xfe, b'\n']);
        raw.extend_from_slice("é\n".as_bytes());
        raw.extend_from_slice(b"epoch 1\n");
        raw.extend_from_slice(b"x");
        fs::write(&log2, &raw).expect("write raw log");
        let out2 = simulate_doctor_phases(&phases_byte, "trainer".to_string(), log2).expect("sim2");
        assert!(!out2.ok, "single_byte must not match é or unterminated 'x'");
        assert_eq!(out2.unmatched_phases, vec!["single_byte".to_string()]);
        assert_eq!(out2.transitions.len(), 1);
        assert_eq!(out2.transitions[0].phase, "epoch");
        assert_eq!(
            out2.transitions[0].byte_offset, 6,
            "raw byte offset must not shift from lossy UTF-8 replacement"
        );
        assert!(
            out2.notes
                .iter()
                .any(|n| n.contains("skipped unterminated final line")),
            "{:?}",
            out2.notes
        );
    }
}
