//! Top-level CLI command router, shared global option resolution, and
//! command-family dispatch.

use std::env;
use std::ffi::OsString;
use std::path::PathBuf;

use crate::cli::{
    AccessCommand, AuthoringCommand, Invocation, LifecycleCommand, ObservationCommand,
    ReportsCommand, SubmissionCommand,
};
use crate::cli::{
    CacheCommands, Cli, Commands, CompletionValueKind, CsvOutputFormat, DoctorCommands,
    JobsCommands, NotebookCommands, OutputFormat, RemoteCommands, StatsOutputFormat, WatchMode,
};
use crate::context::{
    BinaryOverrides, ResolveRequest, ResolvedContext, ValueSource, resolve_binaries_only,
    resolve_cluster_report_context, resolve_with_compose_files,
};
use crate::diagnostics::{self, NoticeFormat};
use crate::job::observations::parse_queue_warn_after_duration;
use crate::term;
use anyhow::{Context, Result};
use clap::{CommandFactory as _, FromArgMatches as _, Parser};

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
}

/// Dispatches a parsed CLI invocation with its original argument boundaries.
pub fn run_cli(cli: Cli) -> Result<()> {
    term::init_color(cli.color);
    crate::output::diagnostics::init_logging(cli.verbose, cli.debug);
    diagnostics::set_notice_format(if cli.invocation.requests_json_output() {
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
        },
    )
}

fn usage_error<T>(message: impl Into<String>) -> Result<T> {
    Err(crate::exit::UsageError::new(message).into())
}

/// Private Clap parser for the hidden `__complete-values` live-completion
/// endpoint. Keeping it out of [`Cli`] prevents generated shell completions
/// from advertising it as a normal subcommand while reusing Clap's flag and
/// environment-default handling.
#[derive(Debug, Parser)]
#[command(name = "hpc-compose __complete-values")]
struct CompleteValuesCli {
    #[arg(
        short = 'f',
        long = "file",
        env = crate::cli::ENV_COMPOSE_FILE,
        action = clap::ArgAction::Append
    )]
    file: Vec<PathBuf>,
    #[arg(
        long,
        env = crate::cli::ENV_COMPOSE_PROFILE,
        value_parser = clap::builder::NonEmptyStringValueParser::new()
    )]
    profile: Option<String>,
    #[arg(long, env = crate::cli::ENV_COMPOSE_SETTINGS_FILE)]
    settings_file: Option<PathBuf>,
    #[arg(short = 'q', long)]
    quiet: bool,
    #[arg(short = 'v', long, action = clap::ArgAction::Count)]
    verbose: u8,
    #[arg(long)]
    debug: bool,
    #[arg(
        long,
        env = crate::cli::ENV_COMPOSE_OFFLINE,
        value_parser = clap::builder::FalseyValueParser::new()
    )]
    offline: bool,
    #[arg(long, default_value = "auto")]
    color: crate::cli::ColorPolicy,
    #[arg(long, value_enum)]
    kind: Option<CompletionValueKind>,
    #[arg(long, allow_hyphen_values = true)]
    job_id: Option<String>,
    #[arg(long, default_value = "", allow_hyphen_values = true)]
    prefix: String,
}

/// Handles the internal live-completion value endpoint before Clap parses the
/// public command tree. Keeping this endpoint out of [`Cli`] prevents generated
/// shell completions from advertising it as a normal subcommand.
pub fn run_completion_values_from_raw_args(raw_args: &[OsString]) -> Result<bool> {
    let Some(command_index) = completion_values_command_index(raw_args) else {
        return Ok(false);
    };
    crate::cli::init_early_presentation(raw_args);
    let filtered_args = raw_args
        .iter()
        .enumerate()
        .filter_map(|(idx, arg)| (idx != command_index).then_some(arg.clone()));
    let cmd = crate::cli::ignore_empty_env_defaults(CompleteValuesCli::command(), |name| {
        env::var_os(name).is_some_and(|value| value.is_empty())
    });
    let matches = cmd
        .try_get_matches_from(filtered_args)
        .map_err(|err| anyhow::anyhow!("{err}"))?;
    let mut parsed = CompleteValuesCli::from_arg_matches(&matches)
        .context("failed to decode __complete-values arguments")?;
    let file_from_env =
        matches.value_source("file") == Some(clap::parser::ValueSource::EnvVariable);
    if file_from_env && parsed.file.len() == 1 {
        parsed.file = crate::cli::split_compose_file_env(parsed.file[0].as_os_str());
    }
    let kind = parsed
        .kind
        .context("__complete-values requires --kind <kind>")?;
    let options = GlobalCommandOptions {
        files: parsed.file.clone(),
        file_from_env,
        quiet: parsed.quiet,
        verbose: parsed.verbose,
        debug: parsed.debug,
        offline: parsed.offline,
        profile: parsed.profile,
        settings_file: parsed.settings_file,
        ..GlobalCommandOptions::default()
    };
    completion_values::complete_values(&options, kind, parsed.file, parsed.job_id, parsed.prefix)?;
    Ok(true)
}

/// Finds the hidden `__complete-values` endpoint when it is the first
/// non-option word, driven by the shared Clap command scan tree.
fn completion_values_command_index(raw_args: &[OsString]) -> Option<usize> {
    crate::cli::top_level_command_index(raw_args, "__complete-values")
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
        Commands::Authoring(AuthoringCommand::Prepare(_)) => {
            Some("image preparation and runtime artifact writes")
        }
        Commands::Authoring(AuthoringCommand::Preflight(_)) => {
            Some("preflight runtime and scheduler probing")
        }
        Commands::Authoring(AuthoringCommand::Doctor(args)) => {
            if matches!(args.command, Some(DoctorCommands::Phases(_))) {
                None
            } else {
                Some("doctor runtime and cluster probes")
            }
        }
        Commands::Submission(SubmissionCommand::Up(args)) => {
            (!args.dry_run).then_some("real up submission or local launch")
        }
        Commands::Submission(SubmissionCommand::Test(_)) => Some("test launches and submissions"),
        Commands::Submission(SubmissionCommand::Dev(_)) => Some("development launches"),
        Commands::Submission(SubmissionCommand::Alloc(_)) => Some("Slurm allocation"),
        Commands::Observation(ObservationCommand::Status(args)) => args
            .remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Observation(ObservationCommand::Events(args)) => args
            .remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Reports(ReportsCommand::Stats(args)) => {
            if args.remote.remote.is_some() {
                Some("remote follow-up over SSH")
            } else if args.target.archive_root.is_some()
                || matches!(args.format, Some(StatsOutputFormat::Markdown))
                || args.html.is_some()
                || args.svg.is_some()
                || args.open
                || args.receipt
                || args.receipt_svg.is_some()
                || args.badge.is_some()
            {
                None
            } else {
                Some("Slurm scheduler/accounting statistics queries")
            }
        }
        Commands::Reports(ReportsCommand::Diff(args)) => {
            if args.remote.remote.is_some() {
                Some("remote follow-up over SSH")
            } else if args.against_spec
                || args.archive_root.is_some()
                || args.html.is_some()
                || args.svg.is_some()
                || args.open
            {
                None
            } else {
                Some("tracked-job scheduler comparison queries")
            }
        }
        Commands::Lifecycle(LifecycleCommand::Artifacts(args)) => args
            .remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Access(AccessCommand::Pull(args)) => args
            .remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Observation(ObservationCommand::Logs(args)) => args
            .remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Observation(ObservationCommand::Ps(args)) => args
            .target
            .archive_root
            .is_none()
            .then_some("Slurm scheduler process-state queries"),
        Commands::Observation(ObservationCommand::Watch(args)) => {
            if args.remote.remote.is_some() {
                Some("remote follow-up over SSH")
            } else {
                args.target
                    .archive_root
                    .is_none()
                    .then_some("live scheduler watching")
            }
        }
        Commands::Observation(ObservationCommand::Debug(args)) => {
            if args.remote.remote.is_some() {
                Some("remote follow-up over SSH")
            } else {
                args.target
                    .archive_root
                    .is_none()
                    .then_some("debug scheduler/preflight probes")
            }
        }
        Commands::Access(AccessCommand::Remote { command }) => match command {
            RemoteCommands::Login { .. } => Some("interactive SSH ControlMaster login"),
            RemoteCommands::Status { .. } | RemoteCommands::Logout { .. } => None,
        },
        Commands::Lifecycle(LifecycleCommand::Restart(args)) => {
            if args.remote.remote.is_some() {
                Some("remote follow-up over SSH")
            } else {
                Some("live service restart control")
            }
        }
        Commands::Lifecycle(LifecycleCommand::Cancel(args)) => {
            if args.remote.remote.is_some() {
                Some("remote follow-up over SSH")
            } else {
                Some("Slurm cancellation")
            }
        }
        Commands::Lifecycle(LifecycleCommand::Down(args)) => {
            if args.remote.remote.is_some() {
                Some("remote follow-up over SSH")
            } else {
                Some("Slurm cancellation")
            }
        }
        Commands::Submission(SubmissionCommand::Run(_)) => Some("one-off launches or submissions"),
        Commands::Access(AccessCommand::Shell(args)) => {
            if args.remote.remote.is_some() {
                Some("remote follow-up over SSH")
            } else {
                Some("interactive Slurm shell allocation")
            }
        }
        Commands::Lifecycle(LifecycleCommand::Workspace { .. }) => Some("workspace tool calls"),
        Commands::Submission(SubmissionCommand::Notebook(args)) => {
            if matches!(args.command, Some(NotebookCommands::Promote { .. })) {
                None
            } else {
                (!args.dry_run).then_some("notebook submission")
            }
        }
        Commands::Access(AccessCommand::Reach(_)) => Some("scheduler-backed reachability lookup"),
        Commands::Reports(ReportsCommand::Jobs {
            command: Some(JobsCommands::Export(args)),
        }) => args
            .remote
            .remote
            .is_some()
            .then_some("remote follow-up over SSH"),
        Commands::Reports(ReportsCommand::Jobs {
            command: Some(JobsCommands::List(args)),
        }) => {
            if args.remote.remote.is_some() || args.all_profiles {
                Some("remote follow-up over SSH")
            } else if args.with_status && args.archive_root.is_none() {
                Some("Slurm scheduler status queries")
            } else {
                None
            }
        }
        Commands::Reports(ReportsCommand::Jobs { .. })
        | Commands::Authoring(AuthoringCommand::Validate { .. })
        | Commands::Authoring(AuthoringCommand::Lint { .. })
        | Commands::Authoring(AuthoringCommand::Inspect(_))
        | Commands::Authoring(AuthoringCommand::Render { .. })
        | Commands::Authoring(AuthoringCommand::Explain { .. })
        | Commands::Authoring(AuthoringCommand::Config { .. })
        | Commands::Authoring(AuthoringCommand::Schema { .. })
        | Commands::Authoring(AuthoringCommand::Plan(_))
        | Commands::Observation(ObservationCommand::MetricsProbe { .. })
        | Commands::Observation(ObservationCommand::Prompt(_))
        | Commands::Lifecycle(LifecycleCommand::Cache { .. })
        | Commands::Lifecycle(LifecycleCommand::Clean(_))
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
    crate::spec::parse_short_duration(raw).map_err(|err| {
        err.context(crate::exit::UsageError::new(format!(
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
/// discovery walked up from a subdirectory to find the project's compose file.
/// Skipped under `--quiet` or structured JSON/CSV output modes.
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
    let cwd = crate::path_util::normalize_path(context.cwd.clone());
    let parent_norm = crate::path_util::normalize_path(parent.to_path_buf());
    if parent_norm == cwd {
        return;
    }
    if invocation_uses_structured_format(options) {
        return;
    }
    let display = crate::path_util::relative_path_from(&context.compose_file.value, &cwd);
    let style = crate::term::StyleContext::stderr();
    eprintln!("{}", style.muted(&format!("using {display}")));
}

fn invocation_uses_structured_format(options: &GlobalCommandOptions) -> bool {
    options.invocation.uses_structured_format()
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

fn resolve_command_binaries(
    options: &GlobalCommandOptions,
    binary_overrides: BinaryOverrides,
) -> Result<crate::context::ResolvedBinaries> {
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

fn has_long_flag(options: &GlobalCommandOptions, long_flag: &str) -> bool {
    let prefix = format!("{long_flag}=");
    options
        .invocation
        .arguments()
        .iter()
        .any(|arg| arg == long_flag || arg.to_str().is_some_and(|value| value.starts_with(&prefix)))
}

#[cfg(test)]
mod tests;
