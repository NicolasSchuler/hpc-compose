use std::env;
use std::ffi::OsString;
use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::ValueEnum;
use hpc_compose::cli::{
    CacheCommands, Cli, Commands, CompletionValueKind, CsvOutputFormat, DoctorCommands,
    JobsCommands, NotebookCommands, OutputFormat, RemoteCommands, WatchMode,
};
use hpc_compose::context::{
    BinaryOverrides, ResolveRequest, ResolvedContext, ValueSource, resolve_binaries_only,
    resolve_cluster_report_context, resolve_with_compose_files,
};
use hpc_compose::diagnostics::{self, NoticeFormat};
use hpc_compose::job::parse_queue_warn_after_duration;
use hpc_compose::term;

mod cache;
mod completion_values;
pub(crate) mod completions;
mod confirm;
pub(crate) mod doctor;
pub(crate) mod load;
pub(crate) mod runtime;
pub(crate) mod spec;
pub(crate) mod workspace;

#[derive(Debug, Clone, Default)]
struct GlobalCommandOptions {
    /// Global `-f/--file` (or `HPC_COMPOSE_FILE`) compose file(s) in overlay order.
    files: Vec<PathBuf>,
    /// True when `files` came from `HPC_COMPOSE_FILE` rather than `-f/--file`.
    file_from_env: bool,
    quiet: bool,
    verbose: u8,
    debug: bool,
    offline: bool,
    profile: Option<String>,
    settings_file: Option<PathBuf>,
    raw_args: Vec<OsString>,
    assume_explicit_values: bool,
}

/// Dispatches a parsed CLI invocation using the provided raw argument vector.
pub fn run_cli(cli: Cli, raw_args: &[OsString]) -> Result<()> {
    term::init_color(cli.color);
    diagnostics::init_logging(cli.verbose, cli.debug);
    diagnostics::set_notice_format(if raw_args_request_json_output(raw_args) {
        NoticeFormat::Json
    } else {
        NoticeFormat::Text
    });
    run_command_with_options(
        cli.command,
        &GlobalCommandOptions {
            files: cli.file,
            file_from_env: cli.file_from_env,
            quiet: cli.quiet,
            verbose: cli.verbose,
            debug: cli.debug,
            offline: cli.offline,
            profile: cli.profile,
            settings_file: cli.settings_file,
            raw_args: raw_args.to_vec(),
            assume_explicit_values: false,
        },
    )
}

/// Whether the invocation selects JSON output. Like Clap, the last
/// `--format`/`--matrix-format` value before a `--` separator wins, so
/// `--format json --format text` is text.
fn raw_args_request_json_output(raw_args: &[OsString]) -> bool {
    let mut json = false;
    let mut expect_format_value = false;
    for arg in raw_args.iter().skip(1).map(|arg| arg.to_string_lossy()) {
        if arg == "--" {
            break;
        }
        if expect_format_value {
            json = arg == "json";
            expect_format_value = false;
            continue;
        }
        match arg.as_ref() {
            "--format" | "--matrix-format" => {
                expect_format_value = true;
            }
            value => {
                if let Some(format) = value
                    .strip_prefix("--format=")
                    .or_else(|| value.strip_prefix("--matrix-format="))
                {
                    json = format == "json";
                }
            }
        }
    }
    json
}

fn usage_error<T>(message: impl Into<String>) -> Result<T> {
    Err(hpc_compose::exit::UsageError::new(message).into())
}

/// Handles the internal live-completion value endpoint before Clap parses the
/// public command tree. Keeping this endpoint out of [`Cli`] prevents generated
/// shell completions from advertising it as a normal subcommand.
pub fn run_completion_values_from_raw_args(raw_args: &[OsString]) -> Result<bool> {
    let Some(command_index) = completion_values_command_index(raw_args) else {
        return Ok(false);
    };
    // Same environment defaults as the parsed CLI; explicit flags below win.
    let env_value = |name: &str| env::var_os(name).filter(|value| !value.is_empty());
    let mut options = GlobalCommandOptions {
        raw_args: raw_args.to_vec(),
        profile: env_value("HPC_COMPOSE_PROFILE").map(|value| value.to_string_lossy().to_string()),
        settings_file: env_value("HPC_COMPOSE_SETTINGS_FILE").map(PathBuf::from),
        ..GlobalCommandOptions::default()
    };
    let mut kind = None;
    let env_files = env_value("HPC_COMPOSE_FILE")
        .map(|value| hpc_compose::cli::split_compose_file_env(&value))
        .unwrap_or_default();
    let mut cli_files = Vec::new();
    let mut job_id = None;
    let mut prefix = String::new();
    let mut index = 1;
    while index < raw_args.len() {
        if index == command_index {
            index += 1;
            continue;
        }
        let arg = raw_args[index].to_string_lossy();
        match arg.as_ref() {
            "--profile" => {
                if let Some(value) = raw_args.get(index + 1) {
                    options.profile = Some(value.to_string_lossy().to_string());
                    index += 2;
                    continue;
                }
            }
            "--settings-file" => {
                if let Some(value) = raw_args.get(index + 1) {
                    options.settings_file = Some(PathBuf::from(value.as_os_str()));
                    index += 2;
                    continue;
                }
            }
            "--kind" => {
                if let Some(value) = raw_args.get(index + 1) {
                    kind = Some(parse_completion_value_kind(&value.to_string_lossy())?);
                    index += 2;
                    continue;
                }
            }
            "--file" | "-f" => {
                if let Some(value) = raw_args.get(index + 1) {
                    cli_files.push(PathBuf::from(value.as_os_str()));
                    index += 2;
                    continue;
                }
            }
            "--job-id" => {
                if let Some(value) = raw_args.get(index + 1) {
                    job_id = Some(value.to_string_lossy().to_string());
                    index += 2;
                    continue;
                }
            }
            "--prefix" => {
                if let Some(value) = raw_args.get(index + 1) {
                    prefix = value.to_string_lossy().to_string();
                    index += 2;
                    continue;
                }
            }
            "--quiet" | "-q" => {
                options.quiet = true;
            }
            "--offline" => {
                options.offline = true;
            }
            _ => {
                if let Some(value) = arg.strip_prefix("--profile=") {
                    options.profile = Some(value.to_string());
                } else if let Some(value) = arg.strip_prefix("--settings-file=") {
                    options.settings_file = Some(PathBuf::from(value));
                } else if let Some(value) = arg.strip_prefix("--kind=") {
                    kind = Some(parse_completion_value_kind(value)?);
                } else if let Some(value) = arg.strip_prefix("--file=") {
                    cli_files.push(PathBuf::from(value));
                } else if let Some(value) = arg.strip_prefix("-f") {
                    if !value.is_empty() {
                        cli_files.push(PathBuf::from(value));
                    }
                } else if let Some(value) = arg.strip_prefix("--job-id=") {
                    job_id = Some(value.to_string());
                } else if let Some(value) = arg.strip_prefix("--prefix=") {
                    prefix = value.to_string();
                }
            }
        }
        index += 1;
    }
    let files = if !cli_files.is_empty() {
        cli_files
    } else {
        options.file_from_env = !env_files.is_empty();
        env_files
    };
    options.files = files.clone();
    let kind = kind.context("__complete-values requires --kind <kind>")?;
    completion_values::complete_values(&options, kind, files, job_id, prefix)?;
    Ok(true)
}

/// Finds the hidden `__complete-values` endpoint when it is the first
/// non-option word, skipping every global option the public CLI accepts before
/// a subcommand (`-f/--file`, `--color`, `-q`, `-v`, `--debug`, `--profile`,
/// `--settings-file`, `--offline`) together with their values.
fn completion_values_command_index(raw_args: &[OsString]) -> Option<usize> {
    let mut index = 1;
    while index < raw_args.len() {
        let arg = raw_args[index].to_string_lossy();
        match arg.as_ref() {
            "__complete-values" => return Some(index),
            "--" => return None,
            "--quiet" | "--verbose" | "--debug" | "--offline" => index += 1,
            "-f" | "--file" | "--color" | "--profile" | "--settings-file" => index += 2,
            value
                if value.starts_with("--file=")
                    || value.starts_with("--color=")
                    || value.starts_with("--profile=")
                    || value.starts_with("--settings-file=")
                    || is_global_short_flag_cluster(value)
                    || (value.starts_with("-f") && value.len() > 2) =>
            {
                index += 1;
            }
            _ => return None,
        }
    }
    None
}

/// `-q`, `-v`, `-vv`, `-qv`, ...: Clap-style clusters of the global boolean
/// short flags.
fn is_global_short_flag_cluster(value: &str) -> bool {
    value.strip_prefix('-').is_some_and(|flags| {
        !flags.is_empty() && flags.chars().all(|flag| matches!(flag, 'q' | 'v'))
    })
}

fn parse_completion_value_kind(raw: &str) -> Result<CompletionValueKind> {
    CompletionValueKind::from_str(raw, true).map_err(|err| anyhow::anyhow!("{err}"))
}

fn ensure_offline_allowed(command: &Commands, options: &GlobalCommandOptions) -> Result<()> {
    if !options.offline {
        return Ok(());
    }
    let Some(reason) = offline_rejection_reason(command) else {
        return Ok(());
    };
    usage_error(format!(
        "--offline forbids {reason}; use static authoring commands such as validate, plan, render, inspect, or an explicit dry-run preview"
    ))
}

fn offline_rejection_reason(command: &Commands) -> Option<&'static str> {
    match command {
        Commands::Prepare { .. } => Some("image preparation and runtime artifact writes"),
        Commands::Preflight { .. } => Some("preflight runtime and scheduler probing"),
        Commands::Doctor {
            command: Some(DoctorCommands::Phases { .. }),
            ..
        } => None,
        Commands::Doctor { .. } => Some("doctor runtime and cluster probes"),
        Commands::Up { dry_run, .. } => (!*dry_run).then_some("real up submission or local launch"),
        Commands::Test { .. } => Some("test launches and submissions"),
        Commands::Dev { .. } => Some("development launches"),
        Commands::Alloc { .. } => Some("Slurm allocation"),
        Commands::Status { archive_root, .. } => archive_root
            .is_none()
            .then_some("Slurm scheduler status queries"),
        Commands::Events { remote, .. } => remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Stats { archive_root, .. } => archive_root
            .is_none()
            .then_some("Slurm scheduler/accounting statistics queries"),
        Commands::Diff {
            against_spec,
            archive_root,
            remote,
            ..
        } => {
            if remote.remote.is_some() {
                Some("remote follow-up over SSH")
            } else if !*against_spec && archive_root.is_none() {
                Some("tracked-job scheduler comparison queries")
            } else {
                None
            }
        }
        Commands::Artifacts { remote, .. } => remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Pull { remote, .. } => remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Logs { remote, .. } => remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Ps { archive_root, .. } => archive_root
            .is_none()
            .then_some("Slurm scheduler process-state queries"),
        Commands::Watch { remote, .. } if remote.remote.is_some() => {
            Some("remote follow-up over SSH")
        }
        Commands::Watch { archive_root, .. } => {
            archive_root.is_none().then_some("live scheduler watching")
        }
        Commands::Debug { remote, .. } if remote.remote.is_some() => {
            Some("remote follow-up over SSH")
        }
        Commands::Debug { archive_root, .. } => archive_root
            .is_none()
            .then_some("debug scheduler/preflight probes"),
        Commands::Remote { command } => match command {
            RemoteCommands::Login { .. } => Some("interactive SSH ControlMaster login"),
            RemoteCommands::Status { .. } | RemoteCommands::Logout { .. } => None,
        },
        Commands::Cancel { remote, .. }
        | Commands::Down { remote, .. }
        | Commands::Restart { remote, .. }
            if remote.remote.is_some() =>
        {
            Some("remote follow-up over SSH")
        }
        Commands::Restart { .. } => Some("live service restart control"),
        Commands::Cancel { .. } | Commands::Down { .. } => Some("Slurm cancellation"),
        Commands::Run { .. } => Some("one-off launches or submissions"),
        Commands::Shell { remote, .. } if remote.remote.is_some() => {
            Some("remote follow-up over SSH")
        }
        Commands::Shell { .. } => Some("interactive Slurm shell allocation"),
        Commands::Workspace { .. } => Some("workspace tool calls"),
        Commands::Notebook {
            command: Some(NotebookCommands::Promote { .. }),
            ..
        } => None,
        Commands::Notebook { dry_run, .. } => (!*dry_run).then_some("notebook submission"),
        Commands::Reach { .. } => Some("scheduler-backed reachability lookup"),
        Commands::Jobs {
            command: Some(JobsCommands::Export { remote, .. }),
        } => remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Jobs {
            command:
                Some(JobsCommands::List {
                    remote,
                    all_profiles,
                    with_status,
                    ..
                }),
        } => {
            if remote.remote.is_some() || *all_profiles {
                Some("remote follow-up over SSH")
            } else if *with_status {
                Some("Slurm scheduler status queries")
            } else {
                None
            }
        }
        Commands::Jobs { .. }
        | Commands::Validate { .. }
        | Commands::Lint { .. }
        | Commands::Inspect { .. }
        | Commands::Render { .. }
        | Commands::Explain { .. }
        | Commands::Config { .. }
        | Commands::Schema { .. }
        | Commands::Plan { .. }
        | Commands::MetricsProbe { .. }
        | Commands::Cache { .. }
        | Commands::Clean { .. }
        | Commands::Context { .. }
        | Commands::Completions { .. } => None,
    }
}

#[cfg(test)]
pub(crate) fn run_command(command: Commands) -> Result<()> {
    run_command_with_file(command, None)
}

/// Test entry point for commands that read the global `-f/--file`.
#[cfg(test)]
pub(crate) fn run_command_with_file(command: Commands, file: Option<PathBuf>) -> Result<()> {
    run_command_with_options(
        command,
        &GlobalCommandOptions {
            files: file.into_iter().collect(),
            assume_explicit_values: true,
            ..GlobalCommandOptions::default()
        },
    )
}

fn run_command_with_options(command: Commands, options: &GlobalCommandOptions) -> Result<()> {
    ensure_offline_allowed(&command, options)?;
    let file = options.files.clone();
    match command {
        Commands::Validate { strict_env, format } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::validate(context, strict_env, options.quiet, format)
        }
        Commands::Lint {
            strict_env,
            allow_warnings,
            fix,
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
                    dry_run,
                },
                format,
                detail_enabled(options),
            )
        }
        Commands::Render {
            output,
            annotate,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::render(context, output, annotate, format)
        }
        Commands::Explain {
            field,
            line,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::explain(context, field, line, format)
        }
        Commands::Prepare {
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
        Commands::Preflight {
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
        Commands::Inspect {
            tree,
            dependencies,
            dependencies_format,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::inspect(
                context,
                detail_enabled(options),
                tree,
                dependencies,
                dependencies_format,
                format,
            )
        }
        Commands::Config {
            format,
            variables,
            show_values,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::config(context, format, variables, show_values)
        }
        Commands::Schema { kind, output } => spec::schema(kind, output),
        Commands::Plan {
            strict_env,
            tree,
            show_script,
            annotate,
            explain,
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
                format,
                options.quiet,
            )
        }
        Commands::Doctor {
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
                let runtime_plan =
                    load::load_runtime_plan(load::LoadRequest::from_context(&context))?;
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
        Commands::Up {
            launch,
            prepare_verbose,
            script_out,
            sbatch_bin,
            srun_bin,
            squeue_bin,
            sacct_bin,
            local,
            allow_resume_changes,
            resume_diff_only,
            dry_run,
            detach,
            watch_queue,
            queue_warn_after,
            watch_mode,
            hold_on_exit,
            format,
            print_endpoints,
            metrics_interval,
            no_metrics,
            parent_job,
            relation,
            yes,
            remote,
            remote_install,
        } => {
            if format.is_some() && !detach && !dry_run {
                return usage_error("up --format requires --detach or --dry-run");
            }
            if watch_queue && detach {
                return usage_error("up --watch-queue cannot be combined with --detach");
            }
            if watch_queue && dry_run {
                return usage_error("up --watch-queue cannot be combined with --dry-run");
            }
            if watch_queue && local {
                return usage_error("up --watch-queue cannot be combined with --local");
            }
            if queue_warn_after.is_some() && !watch_queue {
                return usage_error("up --queue-warn-after requires --watch-queue");
            }
            // `--prepare-verbose` is sugar for HPC_COMPOSE_PREPARE_VERBOSE; honor a
            // locally-set env too so either form works. Enable it for a local
            // prepare here, and forward it over --remote below (the env does not
            // cross SSH).
            let prepare_verbose =
                prepare_verbose || hpc_compose::prepare::prepare_verbose_enabled();
            if prepare_verbose {
                // SAFETY: CLI dispatch is single-threaded and runs before prepare
                // spawns its output-streaming threads, so no concurrent env access.
                unsafe { std::env::set_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV, "1") };
            }
            let metrics_overrides = runtime::MetricsOverrides {
                disable: no_metrics,
                interval_seconds: metrics_interval,
            };
            metrics_overrides.validate()?;
            let queue_warn_after_seconds = if watch_queue {
                parse_queue_warn_after_duration(queue_warn_after.as_deref().unwrap_or("10m"))?
            } else {
                None
            };
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--sbatch-bin", &sbatch_bin),
                    ("--srun-bin", &srun_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                    ("--huggingface-cli-bin", &launch.huggingface_cli_bin),
                ],
            )?;
            // Thin laptop -> login-node delegation: rsync the project to the
            // login node and run `up` there over SSH. Resolved after context so
            // login_host and the compose path are available; bypasses the local
            // Slurm path entirely (so it works from macOS, which is otherwise
            // authoring-only).
            if let Some(remote_target) = remote {
                if local {
                    return usage_error(
                        "up --remote cannot be combined with --local: --local launches on this host, \
                         --remote delegates submission to the login node",
                    );
                }
                if watch_queue {
                    return usage_error("up --remote cannot be combined with --watch-queue");
                }
                if script_out.is_some() && !dry_run {
                    return usage_error(
                        "up --remote cannot be combined with --script-out: the rendered script is produced in the remote staged project",
                    );
                }
                if dry_run {
                    return runtime::up(
                        context,
                        script_out,
                        runtime::PrepareFlags {
                            keep_failed_prep: launch.keep_failed_prep,
                            skip_prepare: launch.skip_prepare,
                            force_rebuild: launch.force_rebuild,
                            no_preflight: launch.no_preflight,
                        },
                        runtime::UpOptions {
                            local: false,
                            allow_resume_changes,
                            resume_diff_only,
                            dry_run,
                            detach,
                            watch_queue,
                            print_endpoints,
                            quiet: options.quiet,
                            parent_job: parent_job.clone(),
                            relation: relation.into_relation(),
                        },
                        queue_warn_after_seconds,
                        watch_mode,
                        hold_on_exit,
                        format,
                        metrics_overrides,
                    );
                }
                return runtime::remote_up(
                    &context,
                    &remote_target,
                    local,
                    runtime::RemoteUpOptions {
                        keep_failed_prep: launch.keep_failed_prep,
                        skip_prepare: launch.skip_prepare,
                        force_rebuild: launch.force_rebuild,
                        no_preflight: launch.no_preflight,
                        allow_resume_changes,
                        resume_diff_only,
                        dry_run,
                        detach,
                        format,
                        print_endpoints,
                        metrics_overrides,
                        watch_mode,
                        hold_on_exit,
                        quiet: options.quiet,
                        install_mode: remote_install,
                        prepare_verbose,
                        yes,
                        parent_job,
                        relation,
                    },
                );
            }
            runtime::up(
                context,
                script_out,
                runtime::PrepareFlags {
                    keep_failed_prep: launch.keep_failed_prep,
                    skip_prepare: launch.skip_prepare,
                    force_rebuild: launch.force_rebuild,
                    no_preflight: launch.no_preflight,
                },
                runtime::UpOptions {
                    local,
                    allow_resume_changes,
                    resume_diff_only,
                    dry_run,
                    detach,
                    watch_queue,
                    print_endpoints,
                    quiet: options.quiet,
                    parent_job,
                    relation: relation.into_relation(),
                },
                queue_warn_after_seconds,
                watch_mode,
                hold_on_exit,
                format,
                metrics_overrides,
            )
        }
        Commands::Test {
            launch,
            local,
            submit,
            dev_cluster,
            preemption,
            time,
            timeout,
            preemption_grace,
            script_out,
            sbatch_bin,
            srun_bin,
            squeue_bin,
            sacct_bin,
            scontrol_bin,
            scancel_bin,
            format,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--sbatch-bin", &sbatch_bin),
                    ("--srun-bin", &srun_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                    ("--scontrol-bin", &scontrol_bin),
                    ("--scancel-bin", &scancel_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                    ("--huggingface-cli-bin", &launch.huggingface_cli_bin),
                ],
            )?;
            runtime::smoke_test(
                context,
                local,
                submit,
                dev_cluster,
                preemption,
                time,
                timeout,
                preemption_grace,
                script_out,
                runtime::PrepareFlags {
                    keep_failed_prep: launch.keep_failed_prep,
                    skip_prepare: launch.skip_prepare,
                    force_rebuild: launch.force_rebuild,
                    no_preflight: launch.no_preflight,
                },
                format,
                options.quiet,
            )
        }
        Commands::Dev {
            launch,
            watch_paths,
            debounce_ms,
            keep_running,
            script_out,
            tui,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                    ("--huggingface-cli-bin", &launch.huggingface_cli_bin),
                ],
            )?;
            runtime::dev(
                context,
                watch_paths,
                debounce_ms,
                keep_running,
                script_out,
                runtime::PrepareFlags {
                    keep_failed_prep: launch.keep_failed_prep,
                    skip_prepare: launch.skip_prepare,
                    force_rebuild: launch.force_rebuild,
                    no_preflight: launch.no_preflight,
                },
                options.quiet,
                tui,
            )
        }
        Commands::Alloc {
            launch,
            mut command,
            salloc_bin,
            srun_bin,
            scontrol_bin,
        } => {
            if command.first().is_some_and(|arg| arg == "--") {
                command.remove(0);
            }
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--salloc-bin", &salloc_bin),
                    ("--srun-bin", &srun_bin),
                    ("--scontrol-bin", &scontrol_bin),
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                    ("--huggingface-cli-bin", &launch.huggingface_cli_bin),
                ],
            )?;
            runtime::alloc(
                context,
                command,
                runtime::PrepareFlags {
                    keep_failed_prep: launch.keep_failed_prep,
                    skip_prepare: launch.skip_prepare,
                    force_rebuild: launch.force_rebuild,
                    no_preflight: launch.no_preflight,
                },
                options.quiet,
            )
        }
        Commands::Status {
            job_id,
            archive_root,
            remote,
            format,
            array,
            verify,
            squeue_bin,
            sacct_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
            )?;
            if let Some(result) = runtime::maybe_remote_followup(
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::status(
                    context,
                    job_id,
                    archive_root,
                    format,
                    array,
                    verify,
                    options.quiet,
                )
            }
        }
        Commands::Events {
            job_id,
            archive_root,
            since,
            service,
            kind,
            attempt,
            limit,
            remote,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            if let Some(result) = runtime::maybe_remote_followup(
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::events(
                    context,
                    job_id,
                    archive_root,
                    since,
                    service,
                    kind,
                    attempt,
                    limit,
                    format,
                )
            }
        }
        Commands::Stats {
            job_id,
            archive_root,
            remote,
            format,
            accounting,
            summary,
            by_phase,
            window,
            html,
            svg,
            include_annotations,
            sstat_bin,
            squeue_bin,
            sacct_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--sstat-bin", &sstat_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                ],
            )?;
            if let Some(result) = runtime::maybe_remote_followup(
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::stats(
                    context,
                    job_id,
                    archive_root,
                    format,
                    accounting,
                    summary,
                    by_phase,
                    window,
                    html,
                    svg,
                    include_annotations,
                )
            }
        }
        Commands::MetricsProbe {
            duration_seconds,
            format,
            compare_nvidia_smi,
        } => runtime::metrics_probe(duration_seconds, format, compare_nvidia_smi),
        Commands::Diff {
            job_id_1,
            job_id_2,
            jobs,
            by_phase,
            factor,
            html,
            svg,
            against_spec,
            job_id,
            archive_root,
            remote,
            fail_on_change,
            format,
            matrix_format,
            squeue_bin,
            sacct_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
            )?;
            let format = format.or(matrix_format);
            if let Some(remote_flag) = remote.remote.as_deref() {
                if against_spec {
                    let format = pairwise_diff_format(format, true)?;
                    return runtime::remote_diff_against_spec(
                        &context,
                        remote_flag,
                        job_id,
                        fail_on_change,
                        format,
                        options.quiet,
                    );
                }
                if jobs.is_empty() {
                    let _ = pairwise_diff_format(format, false)?;
                }
                return runtime::remote_followup(
                    &context,
                    remote_flag,
                    runtime::FollowupAdjustments::default(),
                    options.quiet,
                );
            }
            if !jobs.is_empty() {
                return runtime::diff_matrix(
                    context,
                    jobs,
                    archive_root,
                    by_phase,
                    factor,
                    html,
                    svg,
                    format,
                );
            }
            let format = pairwise_diff_format(format, against_spec)?;
            if against_spec {
                runtime::diff_against_spec(context, job_id, archive_root, fail_on_change, format)
            } else {
                runtime::diff(
                    context,
                    job_id_1,
                    job_id_2,
                    archive_root,
                    factor,
                    html,
                    svg,
                    format,
                )
            }
        }
        Commands::Artifacts {
            job_id,
            remote,
            format,
            bundles,
            tarball,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            if let Some(result) = runtime::maybe_remote_followup(
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::artifacts(context, job_id, format, bundles, tarball, options.quiet)
            }
        }
        Commands::Pull {
            job_id,
            into,
            exported,
            ssh_host_override,
            ssh_opts_override,
            remote,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            if let Some(remote_flag) = remote.remote.as_deref() {
                let target = runtime::RemoteFollowupTarget::resolve(&context, remote_flag)?;
                let ssh_opts = runtime::ssh_opts_string_with_extra(
                    &runtime::effective_remote_ssh_opts_for_context(&context)?,
                );
                runtime::remote_followup_to(
                    &context,
                    &target,
                    runtime::FollowupAdjustments {
                        extra_args: vec![
                            "--ssh-host-override".to_string(),
                            target.host().to_string(),
                            "--ssh-opts-override".to_string(),
                            ssh_opts,
                        ],
                        ..runtime::FollowupAdjustments::default()
                    },
                    options.quiet,
                )
            } else {
                runtime::pull(
                    context,
                    job_id,
                    into,
                    exported,
                    ssh_host_override,
                    ssh_opts_override,
                    format,
                )
            }
        }
        Commands::Logs {
            job_id,
            archive_root,
            service_name,
            service,
            follow,
            grep,
            since,
            lines,
            tmux,
            session,
            no_attach,
            tmux_bin,
            remote,
        } => {
            let service = merge_logs_service(service_name, service)?;
            let context = resolve_logs_context(options, file)?;
            if let Some(result) = runtime::maybe_remote_followup(
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::logs(
                    context,
                    job_id,
                    archive_root,
                    service,
                    follow,
                    lines,
                    grep,
                    since,
                    tmux.then_some(runtime::LogsTmuxOptions {
                        session,
                        no_attach,
                        tmux_bin,
                        quiet: options.quiet,
                    }),
                )
            }
        }
        Commands::Ps {
            job_id,
            archive_root,
            remote,
            format,
            squeue_bin,
            sacct_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
            )?;
            if let Some(result) = runtime::maybe_remote_followup(
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::ps(
                    context,
                    job_id,
                    archive_root,
                    format,
                    detail_enabled(options),
                )
            }
        }
        Commands::Watch {
            job_id,
            archive_root,
            service,
            lines,
            remote,
            squeue_bin,
            sacct_bin,
            watch_mode,
            hold_on_exit,
            readonly,
            glyphs,
            hint_remote,
            hint_file,
            hint_profile,
        } => {
            let remote_tui = remote.remote.is_some() && watch_mode == WatchMode::Tui;
            if remote_tui {
                use std::io::IsTerminal as _;
                let interactive_tty = (std::io::stdin().is_terminal()
                    && std::io::stdout().is_terminal())
                    || std::env::var_os("HPC_COMPOSE_FORCE_WATCH_UI")
                        .is_some_and(|value| value != "0");
                if !interactive_tty {
                    return usage_error(
                        "watch --remote --watch-mode tui requires an interactive terminal (stdin and stdout must be a TTY); drop --watch-mode or pass --watch-mode line",
                    );
                }
            }
            let context = resolve_ctx(
                options,
                file,
                &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
            )?;
            let watch_adjust = if remote_tui {
                let local_files = context
                    .effective_compose_files()
                    .iter()
                    .map(|path| {
                        std::env::current_dir()
                            .ok()
                            .and_then(|cwd| {
                                path.strip_prefix(&cwd)
                                    .ok()
                                    .map(std::path::Path::to_path_buf)
                            })
                            .unwrap_or_else(|| path.clone())
                            .display()
                            .to_string()
                    })
                    .collect::<Vec<_>>();
                let env_args: Vec<String> = std::env::args().skip(1).collect();
                let explicit_glyphs = env_args
                    .iter()
                    .any(|arg| arg == "--glyphs" || arg.starts_with("--glyphs="));
                let explicit_color = env_args
                    .iter()
                    .any(|arg| arg == "--color" || arg.starts_with("--color="));
                runtime::FollowupAdjustments {
                    force_line_watch: false,
                    tty: true,
                    watch_tui: Some(runtime::WatchRemoteForwarding {
                        remote_hint: remote
                            .remote
                            .as_deref()
                            .filter(|v| !v.is_empty())
                            .map(ToOwned::to_owned),
                        local_files,
                        profile: context.selected_profile.clone(),
                        local_unicode: crate::term::StyleContext::stdout().unicode(),
                        explicit_glyphs,
                        forward_no_color: std::env::var_os("NO_COLOR").is_some(),
                        explicit_color,
                    }),
                    ..runtime::FollowupAdjustments::default()
                }
            } else {
                runtime::FollowupAdjustments {
                    force_line_watch: true,
                    ..runtime::FollowupAdjustments::default()
                }
            };
            if let Some(result) = runtime::maybe_remote_followup(
                &context,
                remote.remote.as_deref(),
                watch_adjust,
                options.quiet,
            ) {
                return result;
            }
            runtime::watch(
                context,
                job_id,
                service,
                lines,
                watch_mode,
                hold_on_exit,
                runtime::WatchCommandOptions {
                    archive_root,
                    readonly,
                    glyphs,
                    hint_remote,
                    hint_files: hint_file,
                    hint_profile,
                },
            )
        }
        Commands::Debug {
            job_id,
            archive_root,
            service,
            lines,
            preflight,
            remote,
            format,
            squeue_bin,
            sacct_bin,
            enroot_bin,
            sbatch_bin,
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
                    ("--srun-bin", &srun_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                    ("--scontrol-bin", &scontrol_bin),
                    ("--apptainer-bin", &apptainer_bin),
                    ("--singularity-bin", &singularity_bin),
                ],
            )?;
            if let Some(result) = runtime::maybe_remote_followup(
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                return result;
            }
            runtime::debug(
                context,
                job_id,
                archive_root,
                service,
                lines,
                preflight,
                format,
                options.quiet,
            )
        }
        Commands::Restart {
            services,
            all,
            job_id,
            wait,
            timeout,
            remote,
            format,
            squeue_bin,
            sacct_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
            )?;
            if let Some(result) = runtime::maybe_remote_followup(
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::restart(
                    context,
                    runtime::RestartCliOptions {
                        services,
                        all,
                        job_id,
                        wait,
                        timeout,
                        format,
                    },
                )
            }
        }
        command @ (Commands::Cancel { .. } | Commands::Down { .. }) => {
            let (mode, job_id, scancel_bin, remote, teardown, yes, format) = match command {
                Commands::Cancel {
                    job_id,
                    scancel_bin,
                    remote,
                    graceful,
                    timeout,
                    yes,
                    format,
                } => {
                    let graceful_timeout = timeout
                        .as_deref()
                        .map(|raw| {
                            hpc_compose::job::parse_compact_duration_for_flag(raw, "--timeout")
                                .map(std::time::Duration::from_secs)
                        })
                        .transpose()?;
                    (
                        runtime::CancelMode::StopOnly,
                        job_id,
                        scancel_bin,
                        remote,
                        runtime::TeardownOptions {
                            graceful,
                            graceful_timeout,
                            ..runtime::TeardownOptions::default()
                        },
                        yes,
                        format,
                    )
                }
                Commands::Down {
                    job_id,
                    scancel_bin,
                    remote,
                    purge_cache,
                    no_export,
                    graceful,
                    timeout,
                    yes,
                    format,
                } => {
                    let graceful_timeout = timeout
                        .as_deref()
                        .map(|raw| {
                            hpc_compose::job::parse_compact_duration_for_flag(raw, "--timeout")
                                .map(std::time::Duration::from_secs)
                        })
                        .transpose()?;
                    (
                        runtime::CancelMode::Teardown,
                        job_id,
                        scancel_bin,
                        remote,
                        runtime::TeardownOptions {
                            purge_cache,
                            no_export,
                            graceful,
                            graceful_timeout,
                        },
                        yes,
                        format,
                    )
                }
                _ => unreachable!(),
            };
            let binary_overrides =
                resolve_binary_overrides(options, &[("--scancel-bin", &scancel_bin)]);
            let context = resolve_command_context(options, file, binary_overrides, None)?;
            if let Some(remote_flag) = remote.remote.as_deref() {
                // Tracking lives on the login node, so the laptop cannot tell
                // whether an explicit --job-id is tracked: always confirm here
                // (the SSH session has no terminal to prompt on), then forward
                // --yes so the remote run does not prompt again. The destination
                // is resolved and validated first so the prompt names the exact
                // login node and stage the approval applies to.
                let destination = runtime::RemoteFollowupTarget::resolve(&context, remote_flag)?;
                let target = match job_id.as_deref() {
                    Some(id) => format!("job {id}"),
                    None => "the latest tracked job".to_string(),
                };
                let action = match mode {
                    runtime::CancelMode::StopOnly => format!("cancel {target} on the login node"),
                    runtime::CancelMode::Teardown if teardown.purge_cache => format!(
                        "tear down {target} on the login node and purge tracked cache artifacts"
                    ),
                    runtime::CancelMode::Teardown => {
                        format!("tear down {target} on the login node")
                    }
                };
                confirm::confirm_destructive_action_with_details(
                    &action,
                    &destination.confirmation_details(),
                    yes,
                )?;
                return runtime::remote_followup_to(
                    &context,
                    &destination,
                    runtime::FollowupAdjustments {
                        assume_yes: true,
                        ..runtime::FollowupAdjustments::default()
                    },
                    options.quiet,
                );
            }
            // Resolve the target once and hand that exact record to `cancel`:
            // a submission that becomes the newest tracked job while the prompt
            // is open must never redirect an approved cancel/down.
            let target = runtime::CancelTarget::resolve(&context, job_id.as_deref())?;
            let tracked = target.record.is_some();
            if cancel_requires_confirmation(job_id.as_deref(), tracked, teardown.purge_cache) {
                let details = runtime::cancel_confirmation_details(
                    target.record.as_ref(),
                    Some(target.job_id.as_str()),
                    mode,
                    teardown,
                )?;
                confirm::confirm_destructive_action_with_details(
                    &runtime::cancel_confirmation_action(
                        mode,
                        job_id.as_deref(),
                        tracked,
                        teardown.purge_cache,
                    ),
                    &details,
                    yes,
                )?;
            }
            runtime::cancel(context, target, mode, teardown, format, options.quiet)
        }
        Commands::Remote { command } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            match command {
                RemoteCommands::Status {
                    remote,
                    all_profiles,
                    format,
                } => runtime::remote_status(
                    &context,
                    options.settings_file.clone(),
                    remote.remote.as_deref(),
                    all_profiles,
                    format,
                ),
                RemoteCommands::Login { remote, format } => {
                    runtime::remote_login(&context, remote.remote.as_deref(), format, options.quiet)
                }
                RemoteCommands::Logout {
                    remote,
                    all_profiles,
                    format,
                } => runtime::remote_logout(
                    &context,
                    options.settings_file.clone(),
                    remote.remote.as_deref(),
                    all_profiles,
                    format,
                ),
            }
        }
        Commands::Run {
            launch,
            args,
            image,
            resources,
            time,
            mem,
            cpus_per_task,
            gpus,
            partition,
            env,
            dataset,
            output,
            local,
            script_out,
            watch_mode,
            hold_on_exit,
            sbatch_bin,
            srun_bin,
            squeue_bin,
            sacct_bin,
        } => {
            let watch = runtime::RunWatchOptions::resolve(watch_mode, hold_on_exit);
            let binary_overrides = resolve_binary_overrides(
                options,
                &[
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--sbatch-bin", &sbatch_bin),
                    ("--srun-bin", &srun_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                ],
            );
            let huggingface_cli_bin = explicit_huggingface_cli_bin(
                options,
                &[("--huggingface-cli-bin", &launch.huggingface_cli_bin)],
            );
            if let Some(image) = image {
                if explicit_file_flag(options) {
                    return usage_error(
                        "run --image cannot be combined with -f/--file or service mode",
                    );
                }
                ensure_run_image_mode_uses_separator(options)?;
                let context = resolve_command_context(
                    options,
                    Vec::new(),
                    binary_overrides,
                    huggingface_cli_bin.clone(),
                )?;
                runtime::run_ephemeral(
                    context,
                    image,
                    args,
                    runtime::ResourceCliOptions {
                        resources,
                        time,
                        mem,
                        cpus_per_task,
                        gpus,
                        partition,
                        env,
                    },
                    dataset,
                    output,
                    script_out,
                    runtime::PrepareFlags {
                        keep_failed_prep: launch.keep_failed_prep,
                        skip_prepare: launch.skip_prepare,
                        force_rebuild: launch.force_rebuild,
                        no_preflight: launch.no_preflight,
                    },
                    local,
                    watch,
                    options.quiet,
                )
            } else {
                if resources.is_some()
                    || time.is_some()
                    || mem.is_some()
                    || cpus_per_task.is_some()
                    || gpus.is_some()
                    || partition.is_some()
                    || !env.is_empty()
                    || dataset.is_some()
                    || output.is_some()
                    || local
                {
                    return usage_error(
                        "run resource flags, --env, --dataset, --output, and --local require --image; service mode uses the compose spec",
                    );
                }
                let (service, cmd) = split_run_service_args(args)?;
                let context =
                    resolve_command_context(options, file, binary_overrides, huggingface_cli_bin)?;
                runtime::run_service(
                    context,
                    service,
                    cmd,
                    script_out,
                    runtime::PrepareFlags {
                        keep_failed_prep: launch.keep_failed_prep,
                        skip_prepare: launch.skip_prepare,
                        force_rebuild: launch.force_rebuild,
                        no_preflight: launch.no_preflight,
                    },
                    watch,
                    options.quiet,
                )
            }
        }
        Commands::Shell {
            image,
            service,
            job_id,
            allow_drift,
            remote,
            command,
            resources,
            time,
            mem,
            cpus_per_task,
            gpus,
            partition,
            env,
            srun_bin,
            squeue_bin,
            sacct_bin,
            apptainer_bin,
            singularity_bin,
        } => {
            if let Some(service_name) = service {
                if resources.is_some()
                    || time.is_some()
                    || mem.is_some()
                    || cpus_per_task.is_some()
                    || gpus.is_some()
                    || partition.is_some()
                {
                    return usage_error(
                        "shell --service joins an existing Slurm allocation and cannot be combined with allocation resource flags (--resources, --time, --mem, --cpus-per-task, --gpus, --partition)",
                    );
                }
                let context = resolve_ctx(
                    options,
                    file,
                    &[
                        ("--srun-bin", &srun_bin),
                        ("--squeue-bin", &squeue_bin),
                        ("--sacct-bin", &sacct_bin),
                        ("--apptainer-bin", &apptainer_bin),
                        ("--singularity-bin", &singularity_bin),
                    ],
                )?;
                if let Some(result) = runtime::maybe_remote_followup(
                    &context,
                    remote.remote.as_deref(),
                    runtime::FollowupAdjustments {
                        tty: true,
                        ..runtime::FollowupAdjustments::default()
                    },
                    options.quiet,
                ) {
                    return result;
                }
                return runtime::shell_service(
                    context,
                    service_name,
                    job_id,
                    allow_drift,
                    command,
                    env,
                );
            }
            if remote.remote.is_some() {
                return usage_error(
                    "shell --remote is only supported with --service <SERVICE> (joining a tracked running allocation over ControlMaster SSH), not standalone --image",
                );
            }
            let image = image.ok_or_else(|| {
                hpc_compose::exit::UsageError::new(
                    "shell requires either --image <IMAGE> or --service <SERVICE>",
                )
            })?;
            let context = resolve_ctx(options, Vec::new(), &[("--srun-bin", &srun_bin)])?;
            runtime::shell(
                context,
                image,
                command,
                runtime::ResourceCliOptions {
                    resources,
                    time,
                    mem,
                    cpus_per_task,
                    gpus,
                    partition,
                    env,
                },
            )
        }
        Commands::Cache { command } => match command {
            CacheCommands::List { cache_dir, format } => {
                let cache_dir = match cache_dir {
                    Some(path) => Some(path),
                    None => {
                        let context = resolve_command_context(
                            options,
                            file,
                            BinaryOverrides::default(),
                            None,
                        )?;
                        Some(context.cache_dir.value)
                    }
                };
                cache::list(cache_dir, format)
            }
            CacheCommands::Inspect { service, format } => {
                let context =
                    resolve_command_context(options, file, BinaryOverrides::default(), None)?;
                cache::inspect(context, service, format)
            }
            CacheCommands::Prune {
                cache_dir,
                age,
                all_unused,
                dry_run,
                yes,
                format,
            } => {
                if age.is_none() && !all_unused {
                    return usage_error("cache prune requires either --age DAYS or --all-unused");
                }
                if age.is_some() && all_unused {
                    return usage_error("cache prune accepts only one strategy at a time");
                }
                // Resolve the context and plan the exact artifact set first so
                // both --dry-run and the confirmation prompt show what would be
                // deleted (cache dir, count, size, sample paths).
                // Execution later deletes only this previewed candidate set.
                let preview = if all_unused {
                    if file.is_empty() {
                        return Err(hpc_compose::exit::UsageError::new(
                            "--all-unused requires -f/--file so the current plan can define which artifacts are still referenced",
                        )
                        .into());
                    }
                    let context =
                        resolve_command_context(options, file, BinaryOverrides::default(), None)?;
                    cache::plan_all_unused(&context, cache_dir)?
                } else {
                    let days = age.context("cache prune --age requires a day value")?;
                    let target = match cache_dir {
                        Some(path) => path,
                        None => {
                            let context = resolve_command_context(
                                options,
                                file,
                                BinaryOverrides::default(),
                                None,
                            )?;
                            cache::active_cache_dir(&context)?
                        }
                    };
                    cache::plan_by_age(target, days)?
                };
                if dry_run {
                    return cache::print_prune_preview(&preview.report, format);
                }
                let action = if all_unused {
                    "prune cached artifacts that the current compose plan no longer references"
                } else {
                    "prune cached artifacts by age"
                };
                confirm::confirm_destructive_action_with_details(
                    action,
                    &cache::prune_confirmation_details(&preview.report),
                    yes,
                )?;
                cache::execute_prune(preview, format)
            }
        },
        Commands::Workspace { command } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            workspace::run(context, command)
        }
        Commands::Jobs { command } => match command.unwrap_or(JobsCommands::List {
            disk_usage: false,
            lineage: false,
            all_profiles: false,
            with_status: false,
            mux_only: false,
            remote: hpc_compose::cli::RemoteArgs::default(),
            format: None,
            squeue_bin: "squeue".to_string(),
            sacct_bin: "sacct".to_string(),
        }) {
            JobsCommands::List {
                disk_usage,
                lineage,
                all_profiles,
                with_status,
                mux_only,
                remote,
                format,
                squeue_bin,
                sacct_bin,
            } => {
                if all_profiles && remote.remote.is_some() {
                    return usage_error("jobs list cannot combine --all-profiles with --remote");
                }
                let binary_overrides = resolve_binary_overrides(
                    options,
                    &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
                );
                if remote.remote.is_some() {
                    let context = resolve_command_context(options, file, binary_overrides, None)?;
                    runtime::maybe_remote_followup(
                        &context,
                        remote.remote.as_deref(),
                        runtime::FollowupAdjustments {
                            mux_only,
                            ..runtime::FollowupAdjustments::default()
                        },
                        options.quiet,
                    )
                    .expect("remote is Some")
                } else {
                    let resolved_binaries = resolve_command_binaries(options, binary_overrides)?;
                    let scheduler_options = hpc_compose::job::SchedulerOptions {
                        squeue_bin: resolved_binaries.squeue.value,
                        sacct_bin: resolved_binaries.sacct.value,
                    };
                    if all_profiles {
                        runtime::jobs_list_all_profiles(
                            options.settings_file.clone(),
                            disk_usage,
                            lineage,
                            with_status,
                            mux_only,
                            &scheduler_options,
                            format,
                        )
                    } else {
                        runtime::jobs_list(
                            disk_usage,
                            lineage,
                            with_status,
                            &scheduler_options,
                            format,
                        )
                    }
                }
            }
            JobsCommands::Export {
                job_id,
                jobs,
                out,
                tarball,
                include_logs,
                include_artifacts,
                include_annotations,
                ro_crate,
                report,
                verify,
                archive_root,
                remote,
                format,
            } => {
                if verify.is_some() {
                    if remote.remote.is_some() {
                        return usage_error(
                            "jobs export --verify cannot be combined with --remote",
                        );
                    }
                    return runtime::jobs_export(
                        None,
                        runtime::JobsExportCliOptions {
                            job_id,
                            jobs,
                            out,
                            tarball,
                            include_logs,
                            include_artifacts,
                            include_annotations,
                            ro_crate,
                            report,
                            verify,
                            archive_root,
                            format,
                        },
                    );
                }
                if archive_root.is_some() && remote.remote.is_some() {
                    return usage_error(
                        "jobs export --archive-root cannot be combined with --remote",
                    );
                }
                let context = if archive_root.is_some() {
                    None
                } else {
                    Some(resolve_command_context(
                        options,
                        file,
                        BinaryOverrides::default(),
                        None,
                    )?)
                };
                if let Some(ctx) = context.as_ref()
                    && let Some(remote_flag) = remote.remote.as_deref()
                {
                    runtime::remote_jobs_export(
                        ctx,
                        remote_flag,
                        runtime::JobsExportCliOptions {
                            job_id,
                            jobs,
                            out,
                            tarball,
                            include_logs,
                            include_artifacts,
                            include_annotations,
                            ro_crate,
                            report,
                            verify,
                            archive_root,
                            format,
                        },
                        options.quiet,
                    )
                } else {
                    runtime::jobs_export(
                        context,
                        runtime::JobsExportCliOptions {
                            job_id,
                            jobs,
                            out,
                            tarball,
                            include_logs,
                            include_artifacts,
                            include_annotations,
                            ro_crate,
                            report,
                            verify,
                            archive_root,
                            format,
                        },
                    )
                }
            }
        },
        Commands::Clean {
            age,
            all,
            dry_run,
            deep,
            yes,
            disk_usage,
            format,
        } => {
            if age.is_none() && !all {
                return usage_error("clean requires either --age DAYS or --all");
            }
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            let prompt_disk_usage = disk_usage || !dry_run;
            let report =
                runtime::build_clean_report(&context, age, all, deep, prompt_disk_usage, dry_run)?;
            if !dry_run {
                let action = if deep {
                    if all {
                        "remove tracked job residue except the latest run and orphaned per-job runtime cache dirs"
                    } else {
                        "remove tracked job residue by age and orphaned per-job runtime cache dirs"
                    }
                } else if all {
                    "remove tracked job directories except the latest one"
                } else {
                    "remove tracked job directories by age"
                };
                let details = runtime::clean_confirmation_details(&report, deep, prompt_disk_usage);
                confirm::confirm_destructive_action_with_details(action, &details, yes)?;
            }
            runtime::finish_clean(report, dry_run, deep, disk_usage, format)
        }
        Commands::Context {
            format,
            show_values,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            spec::context(context, format, show_values)
        }
        Commands::Notebook {
            command,
            kind,
            image,
            port,
            token,
            volumes,
            working_dir,
            tunnel_name,
            timeout,
            follow,
            dry_run,
            args,
            launch,
            resources,
            time,
            mem,
            cpus_per_task,
            gpus,
            partition,
            env,
            local,
            script_out,
            sbatch_bin,
            srun_bin,
            squeue_bin,
            sacct_bin,
            format,
        } => {
            if let Some(command) = command {
                return runtime::notebook_promote::run(command, options.quiet);
            }
            use hpc_compose::cli::NotebookKindArg;
            use runtime::NotebookKind;
            if explicit_file_flag(options) {
                return usage_error(
                    "notebook does not accept -f/--file; it synthesizes its own spec",
                );
            }
            let notebook_kind = match kind {
                NotebookKindArg::Jupyter => NotebookKind::Jupyter,
                NotebookKindArg::Vscode => NotebookKind::VsCode,
            };
            let ready_timeout_seconds =
                parse_timeout_flag(&timeout, "--timeout", "30s, 10m, or 1h")?;
            let mut extra_args = args;
            if extra_args.first().is_some_and(|arg| arg == "--") {
                extra_args.remove(0);
            }
            let context = resolve_ctx(
                options,
                Vec::new(),
                &[
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                    ("--huggingface-cli-bin", &launch.huggingface_cli_bin),
                    ("--sbatch-bin", &sbatch_bin),
                    ("--srun-bin", &srun_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                ],
            )?;
            runtime::notebook(
                context,
                runtime::notebook::NotebookArgs {
                    kind: notebook_kind,
                    image,
                    port,
                    token,
                    working_dir,
                    volumes,
                    tunnel_name,
                    extra_args,
                },
                runtime::ResourceCliOptions {
                    resources,
                    time,
                    mem,
                    cpus_per_task,
                    gpus,
                    partition,
                    env,
                },
                script_out,
                std::time::Duration::from_secs(ready_timeout_seconds),
                follow,
                dry_run,
                runtime::PrepareFlags {
                    keep_failed_prep: launch.keep_failed_prep,
                    skip_prepare: launch.skip_prepare,
                    force_rebuild: launch.force_rebuild,
                    no_preflight: launch.no_preflight,
                },
                local,
                options.quiet,
                format,
            )
        }
        Commands::Reach {
            service,
            job_id,
            port,
            local_port,
            open,
            remote,
            format,
            squeue_bin,
            sacct_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
            )?;
            let ports = runtime::ReachPorts {
                remote: port,
                local: local_port,
            };
            if let Some(remote_flag) = remote.remote.as_deref() {
                runtime::remote_reach(
                    &context,
                    remote_flag,
                    service,
                    job_id,
                    ports,
                    open,
                    format,
                    options.quiet,
                )
            } else {
                runtime::reach(context, service, job_id, ports, open, format)
            }
        }
        Commands::Completions { shell } => completions::completions(shell),
    }
}

/// Whether detail-heavy views (plan, inspect, preflight, lint, ps) show their
/// verbose sections: `-v` and `--debug` both opt in.
fn detail_enabled(options: &GlobalCommandOptions) -> bool {
    options.verbose > 0 || options.debug
}

/// True when the compose file came from an explicit `-f/--file` rather than
/// the `HPC_COMPOSE_FILE` default. Commands that synthesize their own spec
/// (`notebook`, `run --image`) reject the flag but ignore the environment
/// default, so exporting `HPC_COMPOSE_FILE` in a shell does not break them.
fn explicit_file_flag(options: &GlobalCommandOptions) -> bool {
    !options.files.is_empty() && !options.file_from_env
}

/// Pairwise and `--against-spec` comparisons render text or JSON only; CSV is
/// specific to the N-way `--jobs` matrix.
fn pairwise_diff_format(
    format: Option<CsvOutputFormat>,
    against_spec: bool,
) -> Result<Option<OutputFormat>> {
    match format {
        None => Ok(None),
        Some(CsvOutputFormat::Text) => Ok(Some(OutputFormat::Text)),
        Some(CsvOutputFormat::Json) => Ok(Some(OutputFormat::Json)),
        Some(CsvOutputFormat::Csv) => {
            let mode = if against_spec {
                "diff --against-spec"
            } else {
                "pairwise diff"
            };
            usage_error(format!(
                "{mode} does not support --format csv; use text or json, or compare runs as a matrix with --jobs A,B[,C...] --format csv"
            ))
        }
    }
}

/// `logs` accepts the service positionally (`logs app`) or as `--service app`.
fn merge_logs_service(positional: Option<String>, flag: Option<String>) -> Result<Option<String>> {
    match (positional, flag) {
        (Some(positional), Some(flag)) if positional != flag => usage_error(format!(
            "logs got two different services: '{positional}' (positional) and '{flag}' (--service); pass only one"
        )),
        (positional, flag) => Ok(positional.or(flag)),
    }
}

/// Resolves the `logs` context. `-f` names the compose file here, unlike
/// `tail -f`, so a `-f <value>` that is not a file (missing, or a directory
/// such as a service's output folder) gets a hint pointing at `--follow`.
fn resolve_logs_context(
    options: &GlobalCommandOptions,
    files: Vec<PathBuf>,
) -> Result<ResolvedContext> {
    let missing_flag_value = if files.len() == 1 && !options.file_from_env && !files[0].is_file() {
        Some(files[0].clone())
    } else {
        None
    };
    let context = resolve_command_context(options, files, BinaryOverrides::default(), None)?;
    if let Some(path) = missing_flag_value
        && !context.compose_file.value.is_file()
    {
        return usage_error(format!(
            "compose file '{}' does not exist or is not a file. In hpc-compose, -f selects the compose file; use --follow to stream logs (for example: hpc-compose logs {} --follow)",
            path.display(),
            path.display()
        ));
    }
    Ok(context)
}

/// Splits `run` service-mode argv into `SERVICE` and the command after `--`.
/// The separator is required so an hpc-compose flag placed after SERVICE is
/// never silently forwarded as part of the container command.
fn split_run_service_args(args: Vec<String>) -> Result<(String, Vec<String>)> {
    let mut args = args.into_iter();
    let Some(service) = args.next() else {
        return usage_error("run service mode requires SERVICE -- CMD");
    };
    let rest = args.collect::<Vec<_>>();
    match rest.split_first() {
        Some((separator, cmd)) if separator == "--" => {
            if cmd.is_empty() {
                return usage_error(format!(
                    "run service mode requires a command after --: hpc-compose run {service} -- CMD"
                ));
            }
            Ok((service, cmd.to_vec()))
        }
        Some((first, _)) if first.starts_with('-') => usage_error(format!(
            "run got '{first}' after the service name; put hpc-compose flags before SERVICE and the command after --: hpc-compose run [OPTIONS] {service} -- CMD"
        )),
        Some(_) => usage_error(format!(
            "run service mode requires -- between the service and its command: hpc-compose run {service} -- {}",
            rest.join(" ")
        )),
        None => usage_error(format!(
            "run service mode requires a command after the service name: hpc-compose run {service} -- CMD"
        )),
    }
}

/// `cancel`/`down` prompt when the target is implicit (the latest tracked job),
/// when an explicit `--job-id` has no tracked metadata (a typo would otherwise
/// silently `scancel` someone else's job), or when `down --purge-cache` deletes
/// shared cache artifacts. An explicit, tracked `--job-id` is clear intent.
fn cancel_requires_confirmation(job_id: Option<&str>, tracked: bool, purge_cache: bool) -> bool {
    job_id.is_none() || !tracked || purge_cache
}

fn ensure_run_image_mode_uses_separator(options: &GlobalCommandOptions) -> Result<()> {
    if options.assume_explicit_values {
        return Ok(());
    }
    let Some(run_index) = options
        .raw_args
        .iter()
        .position(|arg| arg.to_str() == Some("run"))
    else {
        return Ok(());
    };
    let mut skip_next = false;
    let mut saw_separator = false;
    for arg in options.raw_args.iter().skip(run_index + 1) {
        let Some(value) = arg.to_str() else {
            continue;
        };
        if value == "--" {
            saw_separator = true;
            break;
        }
        if skip_next {
            skip_next = false;
            continue;
        }
        if run_flag_takes_value(value) {
            skip_next = !value.contains('=');
            continue;
        }
        if value.starts_with('-') {
            continue;
        }
        return usage_error(
            "run --image mode requires the command after -- and cannot include a service name",
        );
    }
    if !saw_separator {
        return usage_error("run --image mode requires the command after --");
    }
    Ok(())
}

fn run_flag_takes_value(value: &str) -> bool {
    matches!(
        value.split_once('=').map_or(value, |(flag, _)| flag),
        "-f" | "--file"
            | "--color"
            | "--profile"
            | "--settings-file"
            | "--watch-mode"
            | "--hold-on-exit"
            | "--image"
            | "--resources"
            | "--time"
            | "--mem"
            | "--cpus-per-task"
            | "--gpus"
            | "--partition"
            | "--env"
            | "--dataset"
            | "--output"
            | "--script-out"
            | "--sbatch-bin"
            | "--srun-bin"
            | "--enroot-bin"
            | "--apptainer-bin"
            | "--singularity-bin"
            | "--huggingface-cli-bin"
            | "--squeue-bin"
            | "--sacct-bin"
    )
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
fn parse_doctor_timeout(raw: &str) -> Result<u64> {
    parse_timeout_flag(raw, "doctor --timeout", "30s or 5m")
}

/// Parses a `--timeout` DURATION flag value into whole seconds. An unparsable
/// value is a usage error (exit 2) like any other invalid flag value; the
/// parser's own message stays in the chain as the cause.
fn parse_timeout_flag(raw: &str, flag: &str, examples: &str) -> Result<u64> {
    hpc_compose::spec::parse_short_duration(raw).map_err(|err| {
        err.context(hpc_compose::exit::UsageError::new(format!(
            "{flag} '{raw}' must be like {examples}"
        )))
    })
}

fn resolve_command_context(
    options: &GlobalCommandOptions,
    compose_files: Vec<PathBuf>,
    binary_overrides: BinaryOverrides,
    huggingface_cli_bin: Option<String>,
) -> Result<ResolvedContext> {
    let cwd = env::current_dir().context("failed to determine current working directory")?;
    let compose_file_from_env = compose_file_came_from_env(options, &compose_files);
    let mut context = resolve_with_compose_files(
        &ResolveRequest {
            cwd,
            profile: options.profile.clone(),
            settings_file: options.settings_file.clone(),
            compose_file_override: None,
            binary_overrides,
            huggingface_cli_bin,
        },
        &compose_files,
    )?;
    if compose_file_from_env {
        // The override slice carries both `-f/--file` and `HPC_COMPOSE_FILE`,
        // so `resolve` labels it a CLI flag; restore the environment source.
        context.compose_file.source = ValueSource::ProcessEnv;
        context.compose_files.source = ValueSource::ProcessEnv;
    }
    Ok(context)
}

/// True when the compose file(s) handed to context resolution are the global
/// option's value and that value came from `HPC_COMPOSE_FILE`.
fn compose_file_came_from_env(options: &GlobalCommandOptions, compose_files: &[PathBuf]) -> bool {
    options.file_from_env && !compose_files.is_empty() && compose_files == options.files.as_slice()
}

/// Convenience wrapper that resolves per-command binary overrides and then
/// the full command context in one call. Equivalent to calling
/// [`resolve_binary_overrides`] followed by [`resolve_command_context`];
/// exists to keep each command-dispatch arm focused on its own logic instead
/// of repeating the resolve-then-resolve pair.
fn resolve_ctx(
    options: &GlobalCommandOptions,
    compose_files: Vec<PathBuf>,
    explicit_binaries: &[(&str, &str)],
) -> Result<ResolvedContext> {
    let overrides = resolve_binary_overrides(options, explicit_binaries);
    let huggingface_cli_bin = explicit_huggingface_cli_bin(options, explicit_binaries);
    resolve_command_context(options, compose_files, overrides, huggingface_cli_bin)
}

/// Extracts an explicit `--huggingface-cli-bin` value when the flag was set on
/// the command line. Unlike the cluster-binary overrides, this is not a
/// laptop-probed binary, so it is threaded straight into the context rather than
/// through [`BinaryOverrides`].
fn explicit_huggingface_cli_bin(
    options: &GlobalCommandOptions,
    explicit_values: &[(&str, &str)],
) -> Option<String> {
    explicit_values
        .iter()
        .find(|(flag, _)| *flag == "--huggingface-cli-bin")
        .filter(|_| value_is_explicit(options, "--huggingface-cli-bin"))
        .map(|(_, value)| (*value).to_string())
}

fn resolve_command_binaries(
    options: &GlobalCommandOptions,
    binary_overrides: BinaryOverrides,
) -> Result<hpc_compose::context::ResolvedBinaries> {
    let cwd = env::current_dir().context("failed to determine current working directory")?;
    resolve_binaries_only(&ResolveRequest {
        cwd,
        profile: options.profile.clone(),
        settings_file: options.settings_file.clone(),
        compose_file_override: None,
        binary_overrides,
        huggingface_cli_bin: None,
    })
}

fn value_is_explicit(options: &GlobalCommandOptions, long_flag: &str) -> bool {
    if options.assume_explicit_values {
        return true;
    }
    has_long_flag(options, long_flag)
}

fn has_long_flag(options: &GlobalCommandOptions, long_flag: &str) -> bool {
    let prefix = format!("{long_flag}=");
    options
        .raw_args
        .iter()
        .take_while(|arg| *arg != "--")
        .any(|arg| arg == long_flag || arg.to_str().is_some_and(|value| value.starts_with(&prefix)))
}

struct BinaryOverrideEntry {
    flag: &'static str,
    setter: fn(BinaryOverrides, String) -> BinaryOverrides,
}

const BINARY_OVERRIDE_ENTRIES: &[BinaryOverrideEntry] = &[
    BinaryOverrideEntry {
        flag: "--enroot-bin",
        setter: |mut o, v| {
            o.enroot = Some(v);
            o
        },
    },
    BinaryOverrideEntry {
        flag: "--apptainer-bin",
        setter: |mut o, v| {
            o.apptainer = Some(v);
            o
        },
    },
    BinaryOverrideEntry {
        flag: "--singularity-bin",
        setter: |mut o, v| {
            o.singularity = Some(v);
            o
        },
    },
    BinaryOverrideEntry {
        flag: "--salloc-bin",
        setter: |mut o, v| {
            o.salloc = Some(v);
            o
        },
    },
    BinaryOverrideEntry {
        flag: "--sbatch-bin",
        setter: |mut o, v| {
            o.sbatch = Some(v);
            o
        },
    },
    BinaryOverrideEntry {
        flag: "--srun-bin",
        setter: |mut o, v| {
            o.srun = Some(v);
            o
        },
    },
    BinaryOverrideEntry {
        flag: "--scontrol-bin",
        setter: |mut o, v| {
            o.scontrol = Some(v);
            o
        },
    },
    BinaryOverrideEntry {
        flag: "--squeue-bin",
        setter: |mut o, v| {
            o.squeue = Some(v);
            o
        },
    },
    BinaryOverrideEntry {
        flag: "--sacct-bin",
        setter: |mut o, v| {
            o.sacct = Some(v);
            o
        },
    },
    BinaryOverrideEntry {
        flag: "--sstat-bin",
        setter: |mut o, v| {
            o.sstat = Some(v);
            o
        },
    },
    BinaryOverrideEntry {
        flag: "--scancel-bin",
        setter: |mut o, v| {
            o.scancel = Some(v);
            o
        },
    },
];

fn resolve_binary_overrides(
    options: &GlobalCommandOptions,
    explicit_values: &[(&str, &str)],
) -> BinaryOverrides {
    let mut overrides = BinaryOverrides::default();
    for entry in BINARY_OVERRIDE_ENTRIES {
        if let Some((_, value)) = explicit_values.iter().find(|(flag, _)| *flag == entry.flag)
            && value_is_explicit(options, entry.flag)
        {
            overrides = (entry.setter)(overrides, value.to_string());
        }
    }
    overrides
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hidden_completion_endpoint_is_only_top_level_command() {
        let top_level = vec![
            OsString::from("hpc-compose"),
            OsString::from("--profile"),
            OsString::from("dev"),
            OsString::from("__complete-values"),
            OsString::from("--kind"),
            OsString::from("service"),
        ];
        assert_eq!(completion_values_command_index(&top_level), Some(3));

        let user_argument = vec![
            OsString::from("hpc-compose"),
            OsString::from("run"),
            OsString::from("app"),
            OsString::from("--"),
            OsString::from("__complete-values"),
        ];
        assert_eq!(completion_values_command_index(&user_argument), None);
    }

    #[test]
    fn completion_endpoint_is_found_after_every_global_flag_form() {
        let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
        let cases: &[&[&str]] = &[
            &["-f", "compose.yaml"],
            &["--file", "compose.yaml"],
            &["--file=compose.yaml"],
            &["-fcompose.yaml"],
            &["-v"],
            &["-vv"],
            &["-qv"],
            &["--verbose", "--debug"],
            &["-q", "--offline", "--color", "never"],
            &["--profile=dev", "--settings-file", "settings.toml"],
        ];
        for globals in cases {
            let mut raw = args(&["hpc-compose"]);
            raw.extend(args(globals));
            raw.extend(args(&["__complete-values", "--kind", "service"]));
            assert_eq!(
                completion_values_command_index(&raw),
                Some(globals.len() + 1),
                "{globals:?}"
            );
        }
        // An unknown option or a real subcommand first is not the endpoint.
        assert_eq!(
            completion_values_command_index(&args(&["hpc-compose", "-x", "__complete-values"])),
            None
        );
        assert_eq!(
            completion_values_command_index(&args(&["hpc-compose", "logs", "__complete-values"])),
            None
        );
    }

    #[test]
    fn compose_file_source_is_the_environment_only_for_the_inherited_default() {
        let from_env = GlobalCommandOptions {
            files: vec![PathBuf::from("env.yaml")],
            file_from_env: true,
            ..GlobalCommandOptions::default()
        };
        assert!(compose_file_came_from_env(
            &from_env,
            &[PathBuf::from("env.yaml")]
        ));
        // A command that passes no file or a different file is not env-sourced.
        assert!(!compose_file_came_from_env(&from_env, &[]));
        assert!(!compose_file_came_from_env(
            &from_env,
            &[PathBuf::from("other.yaml")]
        ));
        let from_flag = GlobalCommandOptions {
            files: vec![PathBuf::from("flag.yaml")],
            ..GlobalCommandOptions::default()
        };
        assert!(!compose_file_came_from_env(
            &from_flag,
            &[PathBuf::from("flag.yaml")]
        ));
    }

    #[test]
    fn invalid_timeout_flag_values_are_usage_errors() {
        assert_eq!(parse_doctor_timeout("90s").expect("valid"), 90);
        for error in [
            parse_doctor_timeout("soon").expect_err("doctor timeout"),
            parse_timeout_flag("soon", "--timeout", "30s, 10m, or 1h").expect_err("timeout"),
        ] {
            assert_eq!(hpc_compose::exit::exit_code_for(&error), 2, "{error:#}");
            assert!(error.to_string().contains("'soon' must be like"), "{error}");
        }
    }

    #[test]
    fn raw_json_output_detection_ignores_command_payload_after_separator() {
        let json_command = vec![
            OsString::from("hpc-compose"),
            OsString::from("jobs"),
            OsString::from("list"),
            OsString::from("--format"),
            OsString::from("json"),
        ];
        assert!(raw_args_request_json_output(&json_command));

        let payload_args = vec![
            OsString::from("hpc-compose"),
            OsString::from("run"),
            OsString::from("--image"),
            OsString::from("docker://python:3.12"),
            OsString::from("--"),
            OsString::from("python"),
            OsString::from("-c"),
            OsString::from("print('--format json')"),
        ];
        assert!(!raw_args_request_json_output(&payload_args));

        // Like Clap, the last format flag wins in either spelling.
        let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
        assert!(!raw_args_request_json_output(&args(&[
            "hpc-compose",
            "status",
            "--format",
            "json",
            "--format",
            "text",
        ])));
        assert!(!raw_args_request_json_output(&args(&[
            "hpc-compose",
            "status",
            "--format=json",
            "--format=text",
        ])));
        assert!(raw_args_request_json_output(&args(&[
            "hpc-compose",
            "status",
            "--format",
            "text",
            "--format=json",
        ])));
        assert!(raw_args_request_json_output(&args(&[
            "hpc-compose",
            "diff",
            "--jobs",
            "1,2",
            "--matrix-format",
            "json",
            "--",
            "--format",
            "text",
        ])));
    }

    #[test]
    fn flag_helpers_and_strategy_validation_cover_remaining_paths() {
        let options = GlobalCommandOptions {
            raw_args: vec![
                OsString::from("--srun-bin=/opt/slurm/bin/srun"),
                OsString::from("--sbatch-bin"),
                OsString::from("--"),
                OsString::from("--enroot-bin=/ignored/after/separator"),
            ],
            ..GlobalCommandOptions::default()
        };
        assert!(value_is_explicit(&options, "--srun-bin"));
        assert!(has_long_flag(&options, "--srun-bin"));
        assert!(has_long_flag(&options, "--sbatch-bin"));
        assert!(!value_is_explicit(&options, "--enroot-bin"));

        let assume_explicit = GlobalCommandOptions {
            assume_explicit_values: true,
            ..GlobalCommandOptions::default()
        };
        assert!(value_is_explicit(&assume_explicit, "--any-flag"));

        assert!(!cancel_requires_confirmation(Some("42"), true, false));
        assert!(cancel_requires_confirmation(None, true, false));
        assert!(cancel_requires_confirmation(Some("42"), false, false));
        assert!(cancel_requires_confirmation(Some("42"), true, true));
        assert_eq!(
            runtime::cancel_confirmation_action(
                runtime::CancelMode::Teardown,
                Some("42"),
                true,
                true
            ),
            "tear down tracked job 42 and purge tracked cache artifacts"
        );
        assert_eq!(
            runtime::cancel_confirmation_action(
                runtime::CancelMode::StopOnly,
                Some("42"),
                false,
                false
            ),
            "cancel untracked job 42"
        );

        let missing_cache_strategy = run_command(Commands::Cache {
            command: CacheCommands::Prune {
                cache_dir: None,
                age: None,
                all_unused: false,
                dry_run: false,
                yes: false,
                format: None,
            },
        })
        .expect_err("cache prune should require a strategy");
        assert!(
            missing_cache_strategy
                .to_string()
                .contains("either --age DAYS or --all-unused")
        );

        let conflicting_cache_strategy = run_command_with_file(
            Commands::Cache {
                command: CacheCommands::Prune {
                    cache_dir: None,
                    age: Some(1),
                    all_unused: true,
                    dry_run: false,
                    yes: false,
                    format: None,
                },
            },
            Some(PathBuf::from("compose.yaml")),
        )
        .expect_err("cache prune should reject multiple strategies");
        assert!(
            conflicting_cache_strategy
                .to_string()
                .contains("accepts only one strategy")
        );

        let all_unused_without_file = run_command(Commands::Cache {
            command: CacheCommands::Prune {
                cache_dir: None,
                age: None,
                all_unused: true,
                dry_run: false,
                yes: false,
                format: None,
            },
        })
        .expect_err("all-unused requires a file");
        assert!(
            all_unused_without_file
                .to_string()
                .contains("requires -f/--file")
        );

        let missing_clean_strategy = run_command(Commands::Clean {
            age: None,
            all: false,
            dry_run: false,
            deep: false,
            yes: false,
            disk_usage: false,
            format: None,
        })
        .expect_err("clean should require a strategy");
        assert!(
            missing_clean_strategy
                .to_string()
                .contains("clean requires either --age DAYS or --all")
        );
    }

    #[test]
    fn run_cli_dispatches_jobs_list() {
        hpc_compose::term::with_test_color_policy(hpc_compose::cli::ColorPolicy::Auto, || {
            run_cli(
                Cli {
                    file: Vec::new(),
                    file_from_env: false,
                    color: hpc_compose::cli::ColorPolicy::Auto,
                    quiet: false,
                    verbose: 0,
                    debug: false,
                    offline: false,
                    profile: None,
                    settings_file: None,
                    command: Commands::Jobs {
                        command: Some(JobsCommands::List {
                            disk_usage: false,
                            lineage: false,
                            all_profiles: false,
                            with_status: false,
                            mux_only: false,
                            remote: hpc_compose::cli::RemoteArgs::default(),
                            format: Some(hpc_compose::cli::OutputFormat::Json),
                            squeue_bin: "squeue".to_string(),
                            sacct_bin: "sacct".to_string(),
                        }),
                    },
                },
                &[
                    OsString::from("hpc-compose"),
                    OsString::from("jobs"),
                    OsString::from("list"),
                    OsString::from("--format"),
                    OsString::from("json"),
                ],
            )
        })
        .expect("run cli jobs list");
    }

    #[test]
    fn run_service_mode_requires_the_separator_before_the_command() {
        let args = |values: &[&str]| values.iter().map(|v| (*v).to_string()).collect();
        assert_eq!(
            split_run_service_args(args(&["app", "--", "python", "-m", "pytest"]))
                .expect("separator form"),
            (
                "app".to_string(),
                vec!["python".to_string(), "-m".to_string(), "pytest".to_string()]
            )
        );
        // A forwarded `--` inside the command survives.
        assert_eq!(
            split_run_service_args(args(&["app", "--", "env", "--", "x"]))
                .expect("nested separator")
                .1,
            vec!["env".to_string(), "--".to_string(), "x".to_string()]
        );

        let missing = split_run_service_args(args(&["app", "python", "train.py"]))
            .expect_err("missing separator");
        assert!(
            missing
                .to_string()
                .contains("requires -- between the service and its command: hpc-compose run app -- python train.py"),
            "{missing}"
        );
        let misplaced_flag = split_run_service_args(args(&["app", "--watch-mode", "line"]))
            .expect_err("flag after SERVICE");
        assert!(
            misplaced_flag
                .to_string()
                .contains("put hpc-compose flags before SERVICE"),
            "{misplaced_flag}"
        );
        assert!(split_run_service_args(args(&["app", "--"])).is_err());
        assert!(split_run_service_args(args(&["app"])).is_err());
    }

    #[test]
    fn logs_service_positional_and_flag_merge_or_conflict() {
        assert_eq!(
            merge_logs_service(Some("app".into()), None).expect("positional"),
            Some("app".to_string())
        );
        assert_eq!(
            merge_logs_service(None, Some("app".into())).expect("flag"),
            Some("app".to_string())
        );
        assert_eq!(
            merge_logs_service(Some("app".into()), Some("app".into())).expect("same"),
            Some("app".to_string())
        );
        let conflict = merge_logs_service(Some("app".into()), Some("db".into()))
            .expect_err("different services");
        assert!(conflict.to_string().contains("two different services"));
    }

    #[test]
    fn pairwise_diff_rejects_csv_but_keeps_text_and_json() {
        assert_eq!(
            pairwise_diff_format(Some(CsvOutputFormat::Json), false).expect("json"),
            Some(OutputFormat::Json)
        );
        assert_eq!(pairwise_diff_format(None, true).expect("default"), None);
        let pairwise =
            pairwise_diff_format(Some(CsvOutputFormat::Csv), false).expect_err("pairwise csv");
        assert!(
            pairwise
                .to_string()
                .contains("pairwise diff does not support --format csv")
        );
        let against =
            pairwise_diff_format(Some(CsvOutputFormat::Csv), true).expect_err("against-spec csv");
        assert!(
            against
                .to_string()
                .contains("diff --against-spec does not support")
        );
    }

    #[test]
    fn environment_file_default_is_not_an_explicit_file_flag() {
        let from_flag = GlobalCommandOptions {
            files: vec![PathBuf::from("compose.yaml")],
            ..GlobalCommandOptions::default()
        };
        assert!(explicit_file_flag(&from_flag));
        let from_env = GlobalCommandOptions {
            files: vec![PathBuf::from("compose.yaml")],
            file_from_env: true,
            ..GlobalCommandOptions::default()
        };
        assert!(!explicit_file_flag(&from_env));
        assert!(!explicit_file_flag(&GlobalCommandOptions::default()));
    }

    #[test]
    fn detail_views_open_with_verbose_or_debug() {
        assert!(!detail_enabled(&GlobalCommandOptions::default()));
        assert!(detail_enabled(&GlobalCommandOptions {
            verbose: 1,
            ..GlobalCommandOptions::default()
        }));
        assert!(detail_enabled(&GlobalCommandOptions {
            debug: true,
            ..GlobalCommandOptions::default()
        }));
    }

    #[test]
    fn run_image_mode_accepts_huggingface_cli_bin_value_before_separator() {
        assert!(run_flag_takes_value("--huggingface-cli-bin"));
        assert!(!run_flag_takes_value("--salloc-bin"));
        let options = GlobalCommandOptions {
            raw_args: vec![
                OsString::from("hpc-compose"),
                OsString::from("run"),
                OsString::from("--image"),
                OsString::from("ubuntu:24.04"),
                OsString::from("--huggingface-cli-bin"),
                OsString::from("/opt/bin/hf"),
                OsString::from("--"),
                OsString::from("echo"),
                OsString::from("hi"),
            ],
            ..GlobalCommandOptions::default()
        };
        ensure_run_image_mode_uses_separator(&options)
            .expect("--huggingface-cli-bin value should not be mistaken for a service name");
    }

    #[test]
    fn offline_allows_doctor_phases_while_rejecting_other_doctor_probes() {
        let phases_cmd = Commands::Doctor {
            command: Some(DoctorCommands::Phases {
                service: None,
                log_file: PathBuf::from("trainer.log"),
                format: None,
            }),
            format: None,
            enroot_bin: "enroot".to_string(),
            apptainer_bin: "apptainer".to_string(),
            singularity_bin: "singularity".to_string(),
            sbatch_bin: "sbatch".to_string(),
            srun_bin: "srun".to_string(),
            scontrol_bin: "scontrol".to_string(),
        };
        assert_eq!(offline_rejection_reason(&phases_cmd), None);

        let general_doctor = Commands::Doctor {
            command: None,
            format: None,
            enroot_bin: "enroot".to_string(),
            apptainer_bin: "apptainer".to_string(),
            singularity_bin: "singularity".to_string(),
            sbatch_bin: "sbatch".to_string(),
            srun_bin: "srun".to_string(),
            scontrol_bin: "scontrol".to_string(),
        };
        assert!(offline_rejection_reason(&general_doctor).is_some());
    }
}
