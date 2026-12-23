use super::{
    AuthoringCommand, BinaryOverrides, Context, DoctorCommands, GlobalCommandOptions, OutputFormat,
    ResolveRequest, Result, completions, detail_enabled, doctor, env, load, parse_timeout_flag,
    resolve_binary_overrides, resolve_cluster_report_context, resolve_command_binaries,
    resolve_command_context, resolve_ctx, spec, usage_error,
};

pub(super) fn run(command: AuthoringCommand, options: &GlobalCommandOptions) -> Result<()> {
    let file = options.files.clone();
    match command {
        AuthoringCommand::Validate { strict_env, format } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::validate(context, strict_env, options.quiet, format)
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
                },
                format,
                detail_enabled(options),
            )
        }
        AuthoringCommand::Render {
            output,
            annotate,
            wrap,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::render(context, output, annotate, wrap, format)
        }
        AuthoringCommand::Explain {
            field,
            line,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::explain(context, field, line, format)
        }
        AuthoringCommand::Prepare {
            enroot_bin,
            apptainer_bin,
            singularity_bin,
            huggingface_cli_bin,
            keep_failed_prep,
            force_rebuild,
            format,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--enroot-bin", &enroot_bin),
                    ("--apptainer-bin", &apptainer_bin),
                    ("--singularity-bin", &singularity_bin),
                    ("--huggingface-cli-bin", &huggingface_cli_bin),
                ],
            )?;
            spec::prepare(
                context,
                keep_failed_prep,
                force_rebuild,
                format,
                options.quiet,
            )
        }
        AuthoringCommand::Preflight {
            strict,
            fs_probes,
            format,
            enroot_bin,
            sbatch_bin,
            scancel_bin,
            srun_bin,
            scontrol_bin,
            apptainer_bin,
            singularity_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--enroot-bin", &enroot_bin),
                    ("--sbatch-bin", &sbatch_bin),
                    ("--scancel-bin", &scancel_bin),
                    ("--srun-bin", &srun_bin),
                    ("--scontrol-bin", &scontrol_bin),
                    ("--apptainer-bin", &apptainer_bin),
                    ("--singularity-bin", &singularity_bin),
                ],
            )?;
            spec::preflight(
                context,
                strict,
                detail_enabled(options),
                fs_probes,
                format,
                options.quiet,
            )
        }
        AuthoringCommand::Inspect {
            tree,
            dependencies,
            dependencies_format,
            wrap,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::inspect(
                context,
                detail_enabled(options),
                tree,
                dependencies,
                dependencies_format,
                wrap,
                format,
            )
        }
        AuthoringCommand::Config {
            format,
            variables,
            show_values,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::config(context, format, variables, show_values)
        }
        AuthoringCommand::Schema {
            kind,
            output,
            modeline,
        } => spec::schema(kind, output, modeline),
        AuthoringCommand::Plan {
            strict_env,
            tree,
            show_script,
            annotate,
            explain,
            wrap,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::plan(
                context,
                strict_env,
                detail_enabled(options),
                tree,
                show_script,
                annotate,
                explain,
                wrap,
                format,
                options.quiet,
            )
        }
        AuthoringCommand::Doctor {
            command,
            format,
            sbatch_bin,
            srun_bin,
            scontrol_bin,
            enroot_bin,
            apptainer_bin,
            singularity_bin,
        } => {
            let binary_overrides = resolve_binary_overrides(
                options,
                &[
                    ("--enroot-bin", &enroot_bin),
                    ("--sbatch-bin", &sbatch_bin),
                    ("--srun-bin", &srun_bin),
                    ("--scontrol-bin", &scontrol_bin),
                    ("--apptainer-bin", &apptainer_bin),
                    ("--singularity-bin", &singularity_bin),
                ],
            );
            if let Some(command) = command {
                return run_doctor_subcommand(command, options, binary_overrides, format);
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
                    format,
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
                    format,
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
        DoctorCommands::ClusterReport {
            format,
            out,
            diff,
            check,
            against,
            include_volatile,
            replace_policy,
            remote,
        } => {
            if (diff || check) && out.is_some() {
                return usage_error(
                    "doctor cluster-report --diff/--check is read-only and cannot be combined with --out",
                );
            }
            if (diff || check) && replace_policy {
                return usage_error(
                    "doctor cluster-report --replace-policy only applies when writing a profile, not with --diff/--check",
                );
            }
            if !diff && !check && (against.is_some() || include_volatile) {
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
                Some(format.or(parent_format).unwrap_or(OutputFormat::Text)),
                &report_ctx.binaries,
                doctor::ClusterReportOptions {
                    out,
                    diff,
                    check,
                    against,
                    include_volatile,
                    replace_policy,
                    remote,
                    configured_cluster_profile: report_ctx.cluster_profile,
                    login_host: report_ctx.login_host,
                    login_user: report_ctx.login_user,
                    ssh_opts: report_ctx.ssh_opts,
                },
            )
        }
        DoctorCommands::MpiSmoke {
            format,
            service,
            submit,
            script_out,
            timeout,
        } => {
            let timeout_seconds = parse_doctor_timeout(&timeout)?;
            let context =
                resolve_command_context(options, options.files.clone(), binary_overrides, None)?;
            doctor::doctor_mpi_smoke(
                context,
                format.or(parent_format),
                service,
                submit,
                script_out,
                timeout_seconds,
                options.quiet,
            )
        }
        DoctorCommands::FabricSmoke {
            format,
            service,
            checks,
            submit,
            script_out,
            timeout,
        } => {
            let timeout_seconds = parse_doctor_timeout(&timeout)?;
            let context =
                resolve_command_context(options, options.files.clone(), binary_overrides, None)?;
            doctor::doctor_fabric_smoke(
                context,
                doctor::FabricSmokeOptions {
                    format: format.or(parent_format),
                    service_name: service,
                    checks,
                    submit,
                    script_out,
                    timeout_seconds,
                    quiet: options.quiet,
                },
            )
        }
        DoctorCommands::Readiness {
            format,
            service,
            run,
            log_file,
            timeout,
        } => {
            let timeout_seconds = timeout.as_deref().map(parse_doctor_timeout).transpose()?;
            let context =
                resolve_command_context(options, options.files.clone(), binary_overrides, None)?;
            doctor::doctor_readiness(
                context,
                format.or(parent_format),
                service,
                run,
                log_file,
                timeout_seconds,
                options.quiet,
            )
        }
        DoctorCommands::Phases {
            format,
            service,
            log_file,
        } => {
            let context =
                resolve_command_context(options, options.files.clone(), binary_overrides, None)?;
            doctor::doctor_phases(
                context,
                format.or(parent_format),
                service,
                log_file,
                options.quiet,
            )
        }
    }
}

/// Parses a doctor `--timeout` DURATION string (`30s`, `5m`, `1h`, or a bare
/// number of seconds) into whole seconds.
pub(super) fn parse_doctor_timeout(raw: &str) -> Result<u64> {
    parse_timeout_flag(raw, "doctor --timeout", "30s or 5m")
}
