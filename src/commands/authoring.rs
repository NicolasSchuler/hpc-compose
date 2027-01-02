//! Dispatch handlers for authoring and diagnostic commands (`init`, `lint`,
//! `validate`, `render`, `inspect`, `explain`, `plan`, `prepare`, `doctor`, and
//! `completions`).

use super::{
    AuthoringCommand, BinaryOverrides, Context, DoctorCommands, GlobalCommandOptions, OutputFormat,
    ResolveRequest, Result, completions, detail_enabled, doctor, env, load, parse_timeout_flag,
    resolve_cluster_report_context, resolve_command_binaries, resolve_command_context, spec,
    usage_error,
};

pub(super) fn run(command: AuthoringCommand, options: &GlobalCommandOptions) -> Result<()> {
    let file = options.files.clone();
    match command {
        AuthoringCommand::Validate { strict_env, format } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::validate(
                context,
                spec::ValidateCommandOptions {
                    strict_env,
                    quiet: options.quiet,
                    format,
                },
            )
        }
        AuthoringCommand::Lint {
            strict_env,
            allow_warnings,
            fix,
            migrate,
            dry_run,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::lint(
                context,
                spec::LintOptions {
                    strict_env,
                    allow_warnings,
                    fix,
                    migrate,
                    dry_run,
                    format,
                    verbose: detail_enabled(options),
                },
            )
        }
        AuthoringCommand::Render {
            output,
            annotate,
            wrap,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::render(
                context,
                spec::RenderCommandOptions {
                    output_path: output,
                    annotate,
                    wrap,
                    format,
                },
            )
        }
        AuthoringCommand::Explain {
            field,
            line,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::explain(context, field, line, format)
        }
        AuthoringCommand::Prepare(args) => {
            let overrides = args.container_bins.into_binary_overrides();
            let context =
                resolve_command_context(options, file, overrides, args.huggingface_cli_bin)?;
            spec::prepare(
                context,
                spec::PrepareCommandOptions {
                    keep_failed_prep: args.keep_failed_prep,
                    force_rebuild: args.force_rebuild,
                    format: args.format,
                    quiet: options.quiet,
                },
            )
        }
        AuthoringCommand::Preflight(args) => {
            let mut overrides = args.container_bins.into_binary_overrides();
            args.submit_bins.apply_overrides(&mut overrides);
            overrides.scancel = args.scancel_bin;
            overrides.scontrol = args.scontrol_bin;
            let context = resolve_command_context(options, file, overrides, None)?;
            spec::preflight(
                context,
                spec::PreflightCommandOptions {
                    strict: args.strict,
                    verbose: detail_enabled(options),
                    fs_probes: args.fs_probes,
                    format: args.format,
                    quiet: options.quiet,
                },
            )
        }
        AuthoringCommand::Inspect(args) => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::inspect(
                context,
                spec::InspectOptions {
                    verbose: detail_enabled(options),
                    tree: args.tree,
                    dependencies: args.dependencies,
                    dependencies_format: args.dependencies_format,
                    wrap: args.wrap,
                    format: args.format,
                },
            )
        }
        AuthoringCommand::Config {
            format,
            variables,
            show_values,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::config(
                context,
                spec::ConfigCommandOptions {
                    format,
                    variables,
                    show_values,
                },
            )
        }
        AuthoringCommand::Schema {
            kind,
            output,
            modeline,
        } => spec::schema(kind, output, modeline),
        AuthoringCommand::Plan(args) => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::plan(
                context,
                spec::PlanCommandOptions {
                    strict_env: args.strict_env,
                    verbose: detail_enabled(options),
                    tree: args.tree,
                    show_script: args.show_script,
                    annotate: args.annotate,
                    explain: args.explain,
                    wrap: args.wrap,
                    format: args.format,
                    quiet: options.quiet,
                },
            )
        }
        AuthoringCommand::Doctor(args) => {
            let binary_overrides = args.bins.into_binary_overrides();
            if let Some(command) = args.command {
                return run_doctor_subcommand(command, options, binary_overrides, args.format);
            }
            let doctor_options = doctor::DoctorOptions {
                quiet: options.quiet,
                verbose: options.verbose > 0,
            };
            if !file.is_empty() {
                let context = resolve_command_context(options, file, binary_overrides, None)?;
                let runtime_plan = load::load_plan(load::LoadRequest::from_context(&context))?;
                let command_context =
                    crate::output::command_context_args(&context, &context.compose_file.value);
                doctor::doctor(
                    args.format,
                    doctor::DoctorTarget {
                        binaries: &context.binaries,
                        cache_dir: Some(&runtime_plan.cache_dir),
                        backend: Some(runtime_plan.runtime.backend),
                        command_context: Some(command_context),
                    },
                    doctor_options,
                )
            } else {
                let binaries = resolve_command_binaries(options, binary_overrides)?;
                doctor::doctor(
                    args.format,
                    doctor::DoctorTarget::binaries_only(&binaries),
                    doctor_options,
                )
            }
        }
        AuthoringCommand::Context {
            format,
            show_values,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::context(context, format, show_values)
        }
        AuthoringCommand::Completions { shell } => completions::completions(shell),
    }
}

fn run_doctor_subcommand(
    command: DoctorCommands,
    options: &GlobalCommandOptions,
    binary_overrides: BinaryOverrides,
    parent_format: Option<OutputFormat>,
) -> Result<()> {
    match command {
        DoctorCommands::ClusterReport(args) => {
            let args = *args;
            if (args.diff || args.check) && args.out.is_some() {
                return usage_error(
                    "doctor cluster-report --diff/--check is read-only and cannot be combined with --out",
                );
            }
            if (args.diff || args.check) && args.replace_policy {
                return usage_error(
                    "doctor cluster-report --replace-policy only applies when writing a profile, not with --diff/--check",
                );
            }
            if !args.diff && !args.check && (args.against.is_some() || args.include_volatile) {
                return usage_error(
                    "doctor cluster-report --against and --include-volatile require --diff or --check",
                );
            }
            let cwd =
                env::current_dir().context("failed to determine current working directory")?;
            let report_ctx = resolve_cluster_report_context(&ResolveRequest {
                cwd,
                profile: options.profile.clone(),
                settings_file: options.settings_file.clone(),
                compose_file_override: None,
                binary_overrides,
                huggingface_cli_bin: None,
            })?;
            doctor::doctor_cluster_report_with_options(
                Some(args.format.or(parent_format).unwrap_or(OutputFormat::Text)),
                &report_ctx.binaries,
                doctor::ClusterReportOptions {
                    out: args.out,
                    diff: args.diff,
                    check: args.check,
                    against: args.against,
                    include_volatile: args.include_volatile,
                    replace_policy: args.replace_policy,
                    remote: args.remote,
                    configured_cluster_profile: report_ctx.cluster_profile,
                    login_host: report_ctx.login_host,
                    login_user: report_ctx.login_user,
                    ssh_opts: report_ctx.ssh_opts,
                },
            )
        }
        DoctorCommands::MpiSmoke(args) => {
            let args = *args;
            let timeout_seconds = parse_doctor_timeout(&args.timeout)?;
            let context =
                resolve_command_context(options, options.files.clone(), binary_overrides, None)?;
            doctor::doctor_mpi_smoke(
                context,
                doctor::MpiSmokeOptions {
                    format: args.format.or(parent_format),
                    service_name: args.service,
                    submit: args.submit,
                    script_out: args.script_out,
                    timeout_seconds,
                    quiet: options.quiet,
                },
            )
        }
        DoctorCommands::FabricSmoke(args) => {
            let args = *args;
            let timeout_seconds = parse_doctor_timeout(&args.timeout)?;
            let context =
                resolve_command_context(options, options.files.clone(), binary_overrides, None)?;
            doctor::doctor_fabric_smoke(
                context,
                doctor::FabricSmokeOptions {
                    format: args.format.or(parent_format),
                    service_name: args.service,
                    checks: args.checks,
                    submit: args.submit,
                    script_out: args.script_out,
                    timeout_seconds,
                    quiet: options.quiet,
                },
            )
        }
        DoctorCommands::Readiness(args) => {
            let args = *args;
            let timeout_seconds = args
                .timeout
                .as_deref()
                .map(parse_doctor_timeout)
                .transpose()?;
            let context =
                resolve_command_context(options, options.files.clone(), binary_overrides, None)?;
            doctor::doctor_readiness(
                context,
                doctor::ReadinessDoctorOptions {
                    format: args.format.or(parent_format),
                    service_name: args.service,
                    run: args.run,
                    log_file: args.log_file,
                    timeout_seconds,
                    quiet: options.quiet,
                },
            )
        }
        DoctorCommands::Phases(args) => {
            let args = *args;
            let context =
                resolve_command_context(options, options.files.clone(), binary_overrides, None)?;
            doctor::doctor_phases(
                context,
                doctor::PhasesDoctorOptions {
                    format: args.format.or(parent_format),
                    service_name: args.service,
                    log_file: args.log_file,
                    quiet: options.quiet,
                },
            )
        }
    }
}

/// Parses a doctor `--timeout` DURATION string (`30s`, `5m`, `1h`, or a bare
/// number of seconds) into whole seconds.
pub(super) fn parse_doctor_timeout(raw: &str) -> Result<u64> {
    parse_timeout_flag(raw, "doctor --timeout", "30s or 5m")
}
