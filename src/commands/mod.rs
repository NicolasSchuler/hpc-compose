use std::env;
use std::ffi::OsString;
use std::path::PathBuf;

use crate::cli::{
    AccessCommand, AuthoringCommand, Invocation, LifecycleCommand, ObservationCommand,
    ReportsCommand, SubmissionCommand,
};
use anyhow::{Context, Result};
use clap::ValueEnum;
use hpc_compose::cli::{
    CacheCommands, Cli, Commands, CompletionValueKind, CsvOutputFormat, DoctorCommands,
    JobsCommands, NotebookCommands, OutputFormat, RemoteCommands, StatsOutputFormat, WatchMode,
};
use hpc_compose::context::{
    BinaryOverrides, ResolveRequest, ResolvedContext, ValueSource, resolve_binaries_only,
    resolve_cluster_report_context, resolve_with_compose_files,
};
use hpc_compose::diagnostics::{self, NoticeFormat};
use hpc_compose::job::observations::parse_queue_warn_after_duration;
use hpc_compose::term;

mod access;
mod authoring;
mod cache;
mod completion_values;
pub(crate) mod completions;
mod confirm;
pub(crate) mod doctor;
mod lifecycle;
pub(crate) mod load;
mod observation;
mod reports;
pub(crate) mod runtime;
pub(crate) mod spec;
mod submission;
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
    invocation: Invocation,
    assume_explicit_values: bool,
}

/// Dispatches a parsed CLI invocation with its original argument boundaries.
pub fn run_cli(cli: Cli) -> Result<()> {
    term::init_color(cli.color);
    crate::output::diagnostics::init_logging(cli.verbose, cli.debug);
    diagnostics::set_notice_format(if requests_json_output(cli.invocation.arguments()) {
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
            invocation: cli.invocation,
            assume_explicit_values: false,
        },
    )
}

/// Returns the last `--format` or `--matrix-format` value before `--` (if any),
/// matching Clap's last-flag-wins precedence.
fn effective_format_arg(args: &[OsString]) -> Option<String> {
    let mut format_value: Option<String> = None;
    let mut expect_format_value = false;
    for arg in args.iter().map(|arg| arg.to_string_lossy()) {
        if expect_format_value {
            format_value = Some(arg.into_owned());
            expect_format_value = false;
            continue;
        }
        if arg == "--" {
            break;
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
                    format_value = Some(format.to_string());
                }
            }
        }
    }
    format_value
}

/// Whether the invocation selects JSON output. Like Clap, the last
/// `--format`/`--matrix-format` value before the workload payload wins, so
/// `--format json --format text` is text.
fn requests_json_output(args: &[OsString]) -> bool {
    effective_format_arg(args).is_some_and(|format| format == "json")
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
    crate::cli::init_early_presentation(raw_args);
    // Same environment defaults as the parsed CLI; explicit flags below win.
    let env_value = |name: &str| env::var_os(name).filter(|value| !value.is_empty());
    let mut options = GlobalCommandOptions {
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
        Commands::Authoring(AuthoringCommand::Prepare { .. }) => {
            Some("image preparation and runtime artifact writes")
        }
        Commands::Authoring(AuthoringCommand::Preflight { .. }) => {
            Some("preflight runtime and scheduler probing")
        }
        Commands::Authoring(AuthoringCommand::Doctor {
            command: Some(DoctorCommands::Phases { .. }),
            ..
        }) => None,
        Commands::Authoring(AuthoringCommand::Doctor { .. }) => {
            Some("doctor runtime and cluster probes")
        }
        Commands::Submission(SubmissionCommand::Up { dry_run, .. }) => {
            (!*dry_run).then_some("real up submission or local launch")
        }
        Commands::Submission(SubmissionCommand::Test { .. }) => {
            Some("test launches and submissions")
        }
        Commands::Submission(SubmissionCommand::Dev { .. }) => Some("development launches"),
        Commands::Submission(SubmissionCommand::Alloc { .. }) => Some("Slurm allocation"),
        Commands::Observation(ObservationCommand::Status { remote, .. }) => remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Observation(ObservationCommand::Events { remote, .. }) => remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Reports(ReportsCommand::Stats {
            archive_root,
            remote,
            format,
            html,
            svg,
            open,
            receipt,
            receipt_svg,
            badge,
            ..
        }) => {
            if remote.remote.is_some() {
                Some("remote follow-up over SSH")
            } else if archive_root.is_some()
                || matches!(format, Some(StatsOutputFormat::Markdown))
                || html.is_some()
                || svg.is_some()
                || *open
                || *receipt
                || receipt_svg.is_some()
                || badge.is_some()
            {
                None
            } else {
                Some("Slurm scheduler/accounting statistics queries")
            }
        }
        Commands::Reports(ReportsCommand::Diff {
            against_spec,
            archive_root,
            remote,
            html,
            svg,
            open,
            ..
        }) => {
            if remote.remote.is_some() {
                Some("remote follow-up over SSH")
            } else if *against_spec
                || archive_root.is_some()
                || html.is_some()
                || svg.is_some()
                || *open
            {
                None
            } else {
                Some("tracked-job scheduler comparison queries")
            }
        }
        Commands::Lifecycle(LifecycleCommand::Artifacts { remote, .. }) => remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Access(AccessCommand::Pull { remote, .. }) => remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Observation(ObservationCommand::Logs { remote, .. }) => remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Observation(ObservationCommand::Ps { archive_root, .. }) => archive_root
            .is_none()
            .then_some("Slurm scheduler process-state queries"),
        Commands::Observation(ObservationCommand::Watch { remote, .. })
            if remote.remote.is_some() =>
        {
            Some("remote follow-up over SSH")
        }
        Commands::Observation(ObservationCommand::Watch { archive_root, .. }) => {
            archive_root.is_none().then_some("live scheduler watching")
        }
        Commands::Observation(ObservationCommand::Debug { remote, .. })
            if remote.remote.is_some() =>
        {
            Some("remote follow-up over SSH")
        }
        Commands::Observation(ObservationCommand::Debug { archive_root, .. }) => archive_root
            .is_none()
            .then_some("debug scheduler/preflight probes"),
        Commands::Access(AccessCommand::Remote { command }) => match command {
            RemoteCommands::Login { .. } => Some("interactive SSH ControlMaster login"),
            RemoteCommands::Status { .. } | RemoteCommands::Logout { .. } => None,
        },
        Commands::Lifecycle(LifecycleCommand::Cancel { remote, .. })
        | Commands::Lifecycle(LifecycleCommand::Down { remote, .. })
        | Commands::Lifecycle(LifecycleCommand::Restart { remote, .. })
            if remote.remote.is_some() =>
        {
            Some("remote follow-up over SSH")
        }
        Commands::Lifecycle(LifecycleCommand::Restart { .. }) => {
            Some("live service restart control")
        }
        Commands::Lifecycle(LifecycleCommand::Cancel { .. })
        | Commands::Lifecycle(LifecycleCommand::Down { .. }) => Some("Slurm cancellation"),
        Commands::Submission(SubmissionCommand::Run { .. }) => {
            Some("one-off launches or submissions")
        }
        Commands::Access(AccessCommand::Shell { remote, .. }) if remote.remote.is_some() => {
            Some("remote follow-up over SSH")
        }
        Commands::Access(AccessCommand::Shell { .. }) => Some("interactive Slurm shell allocation"),
        Commands::Lifecycle(LifecycleCommand::Workspace { .. }) => Some("workspace tool calls"),
        Commands::Submission(SubmissionCommand::Notebook {
            command: Some(NotebookCommands::Promote { .. }),
            ..
        }) => None,
        Commands::Submission(SubmissionCommand::Notebook { dry_run, .. }) => {
            (!*dry_run).then_some("notebook submission")
        }
        Commands::Access(AccessCommand::Reach { .. }) => {
            Some("scheduler-backed reachability lookup")
        }
        Commands::Reports(ReportsCommand::Jobs {
            command: Some(JobsCommands::Export { remote, .. }),
        }) => remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Reports(ReportsCommand::Jobs {
            command:
                Some(JobsCommands::List {
                    archive_root,
                    remote,
                    all_profiles,
                    with_status,
                    ..
                }),
        }) => {
            if remote.remote.is_some() || *all_profiles {
                Some("remote follow-up over SSH")
            } else if *with_status && archive_root.is_none() {
                Some("Slurm scheduler status queries")
            } else {
                None
            }
        }
        Commands::Reports(ReportsCommand::Jobs { .. })
        | Commands::Authoring(AuthoringCommand::Validate { .. })
        | Commands::Authoring(AuthoringCommand::Lint { .. })
        | Commands::Authoring(AuthoringCommand::Inspect { .. })
        | Commands::Authoring(AuthoringCommand::Render { .. })
        | Commands::Authoring(AuthoringCommand::Explain { .. })
        | Commands::Authoring(AuthoringCommand::Config { .. })
        | Commands::Authoring(AuthoringCommand::Schema { .. })
        | Commands::Authoring(AuthoringCommand::Plan { .. })
        | Commands::Observation(ObservationCommand::MetricsProbe { .. })
        | Commands::Observation(ObservationCommand::Prompt { .. })
        | Commands::Lifecycle(LifecycleCommand::Cache { .. })
        | Commands::Lifecycle(LifecycleCommand::Clean { .. })
        | Commands::Authoring(AuthoringCommand::Context { .. })
        | Commands::Authoring(AuthoringCommand::Completions { .. }) => None,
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
    match command {
        Commands::Authoring(command) => authoring::run(command, options),
        Commands::Submission(command) => submission::run(command, options),
        Commands::Observation(command) => observation::run(command, options),
        Commands::Reports(command) => reports::run(command, options),
        Commands::Lifecycle(command) => lifecycle::run(command, options),
        Commands::Access(command) => access::run(command, options),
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
    maybe_announce_parent_compose_file(options, &context);
    Ok(context)
}

/// Prints a brief stderr notice (`using ../compose.yaml`) when default
/// discovery walked up from a subdirectory to find the project's compose file
/// (`CLI-22`). Skipped under `--quiet` or structured JSON/CSV output modes.
fn maybe_announce_parent_compose_file(options: &GlobalCommandOptions, context: &ResolvedContext) {
    if options.quiet
        || context.compose_file.source != ValueSource::Builtin
        || !context.compose_file.value.is_file()
    {
        return;
    }
    let Some(parent) = context.compose_file.value.parent() else {
        return;
    };
    let cwd = hpc_compose::path_util::normalize_path(context.cwd.clone());
    let parent_norm = hpc_compose::path_util::normalize_path(parent.to_path_buf());
    if parent_norm == cwd {
        return;
    }
    if invocation_uses_structured_format(options) {
        return;
    }
    let display = crate::path_util::relative_path_from(&context.compose_file.value, &cwd);
    let style = hpc_compose::term::StyleContext::stderr();
    eprintln!("{}", style.muted(&format!("using {display}")));
}

fn invocation_uses_structured_format(options: &GlobalCommandOptions) -> bool {
    effective_format_arg(options.invocation.arguments())
        .is_some_and(|val| !val.eq_ignore_ascii_case("text"))
}

/// Writes `bytes` to `writer`, treating `BrokenPipe` as a clean early exit
/// (for commands piped into `head`, `jq`, or `less`) and attaching
/// `context_msg` to any other I/O error.
pub(super) fn write_all_ignoring_broken_pipe(
    writer: &mut impl std::io::Write,
    bytes: &[u8],
    context_msg: &str,
) -> Result<()> {
    if let Err(err) = writer.write_all(bytes) {
        if err.kind() == std::io::ErrorKind::BrokenPipe {
            return Ok(());
        }
        return Err(err).context(context_msg.to_string());
    }
    Ok(())
}

/// Writes `bytes` to standard output, ignoring `BrokenPipe` cleanly.
pub(super) fn write_stdout_ignoring_broken_pipe(bytes: &[u8], context_msg: &str) -> Result<()> {
    write_all_ignoring_broken_pipe(&mut std::io::stdout(), bytes, context_msg)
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
        .invocation
        .arguments()
        .iter()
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
    use super::authoring::parse_doctor_timeout;
    use super::lifecycle::cancel_requires_confirmation;
    use super::observation::merge_logs_service;
    use super::reports::pairwise_diff_format;
    use super::submission::ensure_run_image_mode_uses_separator;
    use super::submission::split_run_service_args;
    fn raw_args_request_json_output(raw_args: &[OsString]) -> bool {
        requests_json_output(Invocation::capture(raw_args, &mut Vec::new()).arguments())
    }

    use std::path::Path;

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
            "--offline",
            "run",
            "app",
            "echo",
            "--format",
            "json",
        ])));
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
            invocation: Invocation::capture(
                &[
                    OsString::from("hpc-compose"),
                    OsString::from("--srun-bin=/opt/slurm/bin/srun"),
                    OsString::from("--sbatch-bin"),
                    OsString::from("--"),
                    OsString::from("--enroot-bin=/ignored/after/separator"),
                ],
                &mut Vec::new(),
            ),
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

        let missing_cache_strategy = run_command(Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Prune {
                cache_dir: None,
                age: None,
                all_unused: false,
                dry_run: false,
                yes: false,
                format: None,
            },
        }))
        .expect_err("cache prune should require a strategy");
        assert!(
            missing_cache_strategy
                .to_string()
                .contains("either --age DAYS or --all-unused")
        );

        let conflicting_cache_strategy = run_command_with_file(
            Commands::Lifecycle(LifecycleCommand::Cache {
                command: CacheCommands::Prune {
                    cache_dir: None,
                    age: Some(1),
                    all_unused: true,
                    dry_run: false,
                    yes: false,
                    format: None,
                },
            }),
            Some(PathBuf::from("compose.yaml")),
        )
        .expect_err("cache prune should reject multiple strategies");
        assert!(
            conflicting_cache_strategy
                .to_string()
                .contains("accepts only one strategy")
        );

        let all_unused_without_file = run_command(Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Prune {
                cache_dir: None,
                age: None,
                all_unused: true,
                dry_run: false,
                yes: false,
                format: None,
            },
        }))
        .expect_err("all-unused requires a file");
        assert!(
            all_unused_without_file
                .to_string()
                .contains("requires -f/--file")
        );

        let missing_clean_strategy = run_command(Commands::Lifecycle(LifecycleCommand::Clean {
            age: None,
            all: false,
            dry_run: false,
            deep: false,
            yes: false,
            disk_usage: false,
            format: None,
        }))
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
            run_cli(crate::cli::parse_cli_from(
                &["hpc-compose", "jobs", "list", "--format", "json"].map(OsString::from),
            ))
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
    fn pairwise_diff_rejects_csv_but_keeps_text_json_and_markdown() {
        assert_eq!(
            pairwise_diff_format(Some(CsvOutputFormat::Json), false).expect("json"),
            Some(runtime::DiffOutputFormat::Json)
        );
        assert_eq!(
            pairwise_diff_format(Some(CsvOutputFormat::Markdown), false).expect("markdown"),
            Some(runtime::DiffOutputFormat::Markdown)
        );
        assert_eq!(
            pairwise_diff_format(Some(CsvOutputFormat::Markdown), true).expect("against-spec md"),
            Some(runtime::DiffOutputFormat::Markdown)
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
        let options = GlobalCommandOptions {
            invocation: Invocation::capture(
                &[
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
                &mut Vec::new(),
            ),
            ..GlobalCommandOptions::default()
        };
        ensure_run_image_mode_uses_separator(&options)
            .expect("--huggingface-cli-bin value should not be mistaken for a service name");
    }

    #[test]
    fn offline_allows_doctor_phases_while_rejecting_other_doctor_probes() {
        let phases_cmd = Commands::Authoring(AuthoringCommand::Doctor {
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
        });
        assert_eq!(offline_rejection_reason(&phases_cmd), None);

        let general_doctor = Commands::Authoring(AuthoringCommand::Doctor {
            command: None,
            format: None,
            enroot_bin: "enroot".to_string(),
            apptainer_bin: "apptainer".to_string(),
            singularity_bin: "singularity".to_string(),
            sbatch_bin: "sbatch".to_string(),
            srun_bin: "srun".to_string(),
            scontrol_bin: "scontrol".to_string(),
        });
        assert!(offline_rejection_reason(&general_doctor).is_some());
    }

    #[test]
    fn offline_allows_stats_markdown_and_archived_jobs_list_with_status() {
        let parse = |argv: &[&str]| {
            crate::cli::parse_cli_from(&argv.iter().map(OsString::from).collect::<Vec<_>>()).command
        };

        assert_eq!(
            offline_rejection_reason(&parse(&["hpc-compose", "stats", "--format", "markdown"])),
            None,
            "stats --format markdown must be allowed offline"
        );
        assert!(
            offline_rejection_reason(&parse(&[
                "hpc-compose",
                "stats",
                "--format",
                "markdown",
                "--remote=login01"
            ]))
            .is_some(),
            "stats --format markdown --remote must still be rejected offline"
        );
        assert!(
            offline_rejection_reason(&parse(&["hpc-compose", "stats", "--format", "json"]))
                .is_some(),
            "live stats --format json without archive-root remains rejected offline"
        );
        assert_eq!(
            offline_rejection_reason(&parse(&[
                "hpc-compose",
                "jobs",
                "list",
                "--archive-root",
                "/tmp/archive",
                "--with-status"
            ])),
            None,
            "jobs list --archive-root --with-status must be allowed offline"
        );
        assert!(
            offline_rejection_reason(&parse(&["hpc-compose", "jobs", "list", "--with-status"]))
                .is_some(),
            "live jobs list --with-status without archive-root remains rejected offline"
        );
    }

    #[test]
    fn invocation_uses_structured_format_recognizes_matrix_format_and_last_flag_precedence() {
        let opts_for = |argv: &[&str]| GlobalCommandOptions {
            invocation: Invocation::capture(
                &argv.iter().map(OsString::from).collect::<Vec<_>>(),
                &mut Vec::new(),
            ),
            ..GlobalCommandOptions::default()
        };

        assert!(invocation_uses_structured_format(&opts_for(&[
            "hpc-compose",
            "diff",
            "--jobs",
            "1,2",
            "--matrix-format",
            "json",
        ])));
        assert!(invocation_uses_structured_format(&opts_for(&[
            "hpc-compose",
            "diff",
            "--jobs",
            "1,2",
            "--matrix-format=csv",
        ])));
        assert!(!invocation_uses_structured_format(&opts_for(&[
            "hpc-compose",
            "diff",
            "--jobs",
            "1,2",
            "--matrix-format",
            "json",
            "--format",
            "text",
        ])));
        assert!(!invocation_uses_structured_format(&opts_for(&[
            "hpc-compose",
            "run",
            "app",
            "--",
            "--matrix-format",
            "json",
        ])));
    }

    #[test]
    fn relative_parent_display_and_parent_compose_announcement_cover_paths() {
        assert_eq!(
            crate::path_util::relative_path_from(
                Path::new("/work/project/compose.yaml"),
                Path::new("/work/project/sub/deep"),
            ),
            "../../compose.yaml"
        );
        assert_eq!(
            crate::path_util::relative_path_from(
                Path::new("alpha/compose.yaml"),
                Path::new("beta/sub"),
            ),
            "alpha/compose.yaml"
        );

        let temp = tempfile::tempdir().unwrap();
        let parent_dir = temp.path();
        let child_dir = parent_dir.join("nested");
        std::fs::create_dir_all(&child_dir).unwrap();
        let compose = parent_dir.join("compose.yaml");
        std::fs::write(
            &compose,
            "services:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
        )
        .unwrap();
        let ctx = resolve_with_compose_files(
            &ResolveRequest {
                cwd: child_dir,
                ..Default::default()
            },
            &[],
        )
        .unwrap();
        assert_eq!(ctx.compose_file.source, ValueSource::Builtin);

        // Text invocation exercises the stderr announcement path.
        let text_opts = GlobalCommandOptions::default();
        maybe_announce_parent_compose_file(&text_opts, &ctx);

        // Structured output invocation suppresses the stderr announcement.
        let json_opts = GlobalCommandOptions {
            invocation: Invocation::capture(
                &["hpc-compose", "plan", "--format", "json"].map(OsString::from),
                &mut Vec::new(),
            ),
            ..GlobalCommandOptions::default()
        };
        maybe_announce_parent_compose_file(&json_opts, &ctx);
    }

    #[test]
    fn write_all_ignoring_broken_pipe_swallows_broken_pipe_and_propagates_other_errors() {
        struct FailingWriter(std::io::ErrorKind);

        impl std::io::Write for FailingWriter {
            fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::new(self.0, "simulated write failure"))
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let mut buf = Vec::new();
        write_all_ignoring_broken_pipe(&mut buf, b"hello", "write failed")
            .expect("normal write succeeds");
        assert_eq!(buf, b"hello");

        write_all_ignoring_broken_pipe(
            &mut FailingWriter(std::io::ErrorKind::BrokenPipe),
            b"hello",
            "write failed",
        )
        .expect("broken pipe returns Ok");

        let err = write_all_ignoring_broken_pipe(
            &mut FailingWriter(std::io::ErrorKind::PermissionDenied),
            b"hello",
            "failed to write output",
        )
        .expect_err("non-broken-pipe error propagates");
        assert!(
            err.to_string().contains("failed to write output"),
            "{err:#}"
        );
    }

    #[test]
    fn effective_format_and_completion_endpoint_stop_at_double_dash() {
        let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
        assert_eq!(
            effective_format_arg(&args(&["hpc-compose", "run", "--", "--format", "json"])),
            None
        );
        assert_eq!(
            completion_values_command_index(&args(&["hpc-compose", "--", "__complete-values"])),
            None
        );
    }

    #[test]
    fn run_completion_values_from_raw_args_parses_all_flag_forms_and_env_default() {
        let _lock = crate::test_support::env_lock().lock().expect("env lock");
        let prev_file = env::var_os("HPC_COMPOSE_FILE");
        let temp = tempfile::tempdir().unwrap();
        let compose = temp.path().join("compose.yaml");
        let settings = temp.path().join("settings.toml");
        std::fs::write(
            &compose,
            "services:\n  alpha:\n    image: alpine:3.20\n    command: [echo, hi]\n",
        )
        .unwrap();
        std::fs::write(&settings, "").unwrap();

        let args = |list: &[&str]| list.iter().map(OsString::from).collect::<Vec<_>>();
        let compose_str = compose.to_str().unwrap();
        let settings_str = settings.to_str().unwrap();

        // Separate-token flags
        let handled = run_completion_values_from_raw_args(&args(&[
            "hpc-compose",
            "--profile",
            "dev",
            "--settings-file",
            settings_str,
            "-f",
            compose_str,
            "--quiet",
            "--offline",
            "__complete-values",
            "--kind",
            "service",
            "--job-id",
            "42",
            "--prefix",
            "a",
        ]))
        .expect("separate-token completion");
        assert!(handled);

        // Inline `=` and short `-f<path>` forms
        let handled_inline = run_completion_values_from_raw_args(&args(&[
            "hpc-compose",
            "--profile=dev",
            &format!("--settings-file={settings_str}"),
            &format!("-f{compose_str}"),
            "__complete-values",
            "--kind=service",
            "--job-id=42",
            "--prefix=a",
        ]))
        .expect("inline completion");
        assert!(handled_inline);

        // Trailing flags missing their values fall through cleanly and error on missing --kind.
        let err = run_completion_values_from_raw_args(&args(&[
            "hpc-compose",
            "__complete-values",
            "--prefix",
        ]))
        .expect_err("missing kind");
        assert!(err.to_string().contains("requires --kind"));
        assert!(
            run_completion_values_from_raw_args(&args(&[
                "hpc-compose",
                "__complete-values",
                "--file",
            ]))
            .is_err()
        );
        assert!(
            run_completion_values_from_raw_args(&args(&[
                "hpc-compose",
                "__complete-values",
                "--kind",
            ]))
            .is_err()
        );

        // Environment fallback HPC_COMPOSE_FILE
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            env::set_var("HPC_COMPOSE_FILE", &compose);
        }
        let handled_env = run_completion_values_from_raw_args(&args(&[
            "hpc-compose",
            "__complete-values",
            "--kind",
            "service",
        ]));
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            match prev_file {
                Some(v) => env::set_var("HPC_COMPOSE_FILE", v),
                None => env::remove_var("HPC_COMPOSE_FILE"),
            }
        }
        assert!(handled_env.expect("env file completion"));
    }

    #[test]
    fn offline_rejection_reason_covers_submission_access_lifecycle_and_report_variants() {
        let parse = |argv: &[&str]| {
            crate::cli::parse_cli_from(&argv.iter().map(OsString::from).collect::<Vec<_>>()).command
        };

        let rejected: &[&[&str]] = &[
            &["hpc-compose", "prepare"],
            &["hpc-compose", "test"],
            &["hpc-compose", "dev"],
            &["hpc-compose", "alloc"],
            &["hpc-compose", "diff", "1", "2"],
            &["hpc-compose", "diff", "1", "2", "--remote=login01"],
            &["hpc-compose", "artifacts", "--remote=login01"],
            &["hpc-compose", "pull", "--remote=login01"],
            &["hpc-compose", "watch", "--remote=login01"],
            &["hpc-compose", "debug", "--remote=login01"],
            &["hpc-compose", "remote", "login"],
            &["hpc-compose", "cancel", "--remote=login01"],
            &["hpc-compose", "restart", "app"],
            &["hpc-compose", "run", "app", "--", "echo", "hi"],
            &[
                "hpc-compose",
                "shell",
                "--service",
                "app",
                "--remote=login01",
            ],
            &["hpc-compose", "shell", "--service", "app"],
            &["hpc-compose", "reach", "app"],
            &["hpc-compose", "jobs", "list", "--all-profiles"],
        ];
        for argv in rejected {
            assert!(
                offline_rejection_reason(&parse(argv)).is_some(),
                "expected offline rejection for {argv:?}"
            );
        }

        let allowed: &[&[&str]] = &[
            &["hpc-compose", "diff", "1", "2", "--svg", "out.svg"],
            &["hpc-compose", "diff", "1", "2", "--open"],
            &["hpc-compose", "artifacts"],
            &["hpc-compose", "pull"],
            &["hpc-compose", "remote", "status"],
            &["hpc-compose", "remote", "logout"],
        ];
        for argv in allowed {
            assert_eq!(
                offline_rejection_reason(&parse(argv)),
                None,
                "expected offline allowance for {argv:?}"
            );
        }
    }
}
