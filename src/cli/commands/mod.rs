//! Modular CLI command definitions grouped by workflow family.

use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};

use super::ColorPolicy;
use super::help::{
    ENV_COMPOSE_FILE, ENV_COMPOSE_OFFLINE, ENV_COMPOSE_PROFILE, ENV_COMPOSE_SETTINGS_FILE,
    FILE_ARG_HELP, FILE_ARG_LONG_HELP,
};

mod access;
mod authoring;
mod lifecycle;
mod observation;
mod reports;
mod shared_args;
mod submission;

pub use access::{AccessCommand, PullArgs, ReachArgs, RemoteCommands, ShellArgs};
pub use authoring::{
    AuthoringCommand, ClusterReportArgs, DoctorArgs, DoctorCommands, FabricSmokeArgs, InspectArgs,
    MpiSmokeArgs, PhasesArgs, PlanArgs, PreflightArgs, PrepareArgs, ReadinessArgs,
};
pub use lifecycle::{
    ArtifactsArgs, CacheCommands, CancelArgs, CleanArgs, DownArgs, LifecycleCommand, RestartArgs,
    WorkspaceCommands,
};
pub use observation::{
    DebugArgs, EventsArgs, LogsArgs, ObservationCommand, PromptArgs, PsArgs, StatusArgs, WatchArgs,
};
pub use reports::{
    DiffArgs, JobsCommands, JobsExportArgs, JobsListArgs, JobsTrendsArgs, ReportsCommand, StatsArgs,
};
pub use shared_args::{
    ArtifactSigningArgs, ContainerBinArgs, DoctorBinArgs, EphemeralResourceArgs, RemoteArgs,
    RuntimeLaunchArgs, SlurmQueryBinArgs, SlurmSubmitBinArgs, TrackedJobTargetArgs,
    WorkspaceToolArgs,
};
pub(crate) use shared_args::{GLOBAL_OPTIONS_HEADING, REMOTE_HEADING, TOOL_OVERRIDES_HEADING};
pub use submission::{
    AllocArgs, DevArgs, NotebookArgs, NotebookCommands, RunArgs, SubmissionCommand, TestArgs,
    UpArgs,
};

/// Top-level CLI. The root help layout (styles, the `Start here:` guide, and the
/// described workflow groups) is attached by [`super::build_cli_command`], which
/// every parser, completion generator, and manpage renderer goes through.
#[derive(Debug, Parser)]
#[command(
    author,
    version,
    about = "Compile a compose-like spec into a single Slurm job",
    long_about = "Compile a compose-like specification into one Slurm batch job that launches one or more services through Pyxis/Enroot, Apptainer, Singularity, or host runtime software inside a single allocation. Use plan for static authoring, up for the normal run, and debug for one-command triage.",
    arg_required_else_help = true
)]
pub struct Cli {
    /// Compose specification file(s) (`-f/--file`), merged left-to-right.
    #[arg(
        short = 'f',
        long,
        global = true,
        env = ENV_COMPOSE_FILE,
        value_name = "FILE",
        action = clap::ArgAction::Append,
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = FILE_ARG_HELP,
        long_help = FILE_ARG_LONG_HELP
    )]
    pub file: Vec<PathBuf>,
    /// Terminal color output policy (`--color`).
    #[arg(
        long,
        global = true,
        value_name = "WHEN",
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Controls colored output",
        default_value = "auto"
    )]
    pub color: ColorPolicy,
    /// Suppress progress indicators and non-essential labels (`-q/--quiet`).
    #[arg(
        short = 'q',
        long,
        global = true,
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Suppress progress indicators and non-essential labels"
    )]
    pub quiet: bool,
    /// Diagnostic verbosity level counted from repeated `-v/--verbose` flags.
    #[arg(
        short = 'v',
        long,
        global = true,
        action = clap::ArgAction::Count,
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Increase diagnostic verbosity; repeat for debug-level logs"
    )]
    pub verbose: u8,
    /// Enable debug-level diagnostics (`--debug`).
    #[arg(
        long,
        global = true,
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Enable debug-level diagnostics (equivalent to -vv unless RUST_LOG is set)"
    )]
    pub debug: bool,
    /// Settings profile name selected from `.hpc-compose/settings.toml`.
    #[arg(
        long,
        global = true,
        env = ENV_COMPOSE_PROFILE,
        value_name = "NAME",
        value_parser = clap::builder::NonEmptyStringValueParser::new(),
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Profile name to load from .hpc-compose/settings.toml"
    )]
    pub profile: Option<String>,
    /// Explicit settings file path overriding upward `.hpc-compose/settings.toml` search.
    #[arg(
        long,
        global = true,
        env = ENV_COMPOSE_SETTINGS_FILE,
        value_name = "PATH",
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Explicit settings file path; defaults to upward search for .hpc-compose/settings.toml"
    )]
    pub settings_file: Option<PathBuf>,
    /// Forbid network, SSH, and Slurm scheduler contact (`--offline`).
    #[arg(
        long,
        global = true,
        env = ENV_COMPOSE_OFFLINE,
        value_parser = clap::builder::FalseyValueParser::new(),
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Forbid SSH, remote delegation, Slurm scheduler contact, submissions, allocations, and cancels",
        long_help = "Forbid SSH, remote delegation, Slurm scheduler contact, submissions, allocations, and cancels. Static authoring commands and explicit dry-run previews keep working. HPC_COMPOSE_OFFLINE accepts 1/true/yes/on (0, false, no, off, or empty disable it)."
    )]
    pub offline: bool,
    /// True when `file` came from `HPC_COMPOSE_FILE` rather than `-f/--file`.
    /// Commands that synthesize their own spec (`notebook`, `run --image`)
    /// ignore an inherited environment default but still reject an explicit flag.
    #[arg(skip)]
    pub file_from_env: bool,
    /// Original application arguments and workload tail, split at parse time.
    #[arg(skip)]
    pub(crate) invocation: super::Invocation,
    /// Dispatched top-level subcommand.
    #[command(subcommand)]
    pub command: Commands,
}

/// Top-level subcommand enum grouped into six command families.
#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Static authoring, validation, rendering, and diagnostic commands.
    #[command(flatten)]
    Authoring(AuthoringCommand),
    /// Job submission and interactive launch commands.
    #[command(flatten)]
    Submission(SubmissionCommand),
    /// Runtime observation, log streaming, and triage commands.
    #[command(flatten)]
    Observation(ObservationCommand),
    /// Metrics, run comparison, and job history commands.
    #[command(flatten)]
    Reports(ReportsCommand),
    /// Artifact export, restart, cancel, teardown, cache, and workspace commands.
    #[command(flatten)]
    Lifecycle(LifecycleCommand),
    /// Remote session, artifact pull, shell, and tunnel commands.
    #[command(flatten)]
    Access(AccessCommand),
}

impl Commands {
    /// Returns `true` only for pure read-only, non-interactive commands whose
    /// stdout output is safe to terminate directly via `SIGPIPE` (`SIG_DFL`).
    ///
    /// Stateful, file-writing, interactive, SSH/remote, or lock-holding
    /// commands keep Rust's default `SIG_IGN` so RAII guards (invocation locks,
    /// raw-mode terminal state, child cleanup, and atomic state commits) always
    /// unwind, and commands with explicit `BrokenPipe => Ok(())` handlers
    /// (`schema`, `completions`) keep exiting 0 cleanly.
    #[must_use]
    pub fn allows_default_sigpipe(&self) -> bool {
        matches!(
            self,
            Self::Authoring(
                AuthoringCommand::Validate { .. }
                    | AuthoringCommand::Plan(_)
                    | AuthoringCommand::Inspect(_)
                    | AuthoringCommand::Config { .. }
                    | AuthoringCommand::Context { .. }
                    | AuthoringCommand::Explain { .. }
                    | AuthoringCommand::Render { output: None, .. }
                    | AuthoringCommand::Lint {
                        fix: false,
                        migrate: false,
                        ..
                    }
                    | AuthoringCommand::Lint { dry_run: true, .. }
            ) | Self::Observation(ObservationCommand::Prompt(_))
                | Self::Lifecycle(LifecycleCommand::Cache {
                    command: CacheCommands::List { .. } | CacheCommands::Inspect { .. }
                })
        )
    }
}

/// Dynamic completion value category queried by generated shell completion scripts.
#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum CompletionValueKind {
    /// Slurm partition names from the cluster profile.
    Partition,
    /// Settings profile names from `.hpc-compose/settings.toml`.
    Profile,
    /// Resource profile names from `.hpc-compose/settings.toml`.
    Resources,
    /// Service names declared in the active compose file.
    Service,
    /// Tracked Slurm job identifiers under `.hpc-compose/`.
    JobId,
    /// Artifact bundle names declared in the compose file.
    Bundle,
}

/// CLI value enum for `up --relation` when recording explicit parent-child lineage.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum LineageRelationArg {
    /// Resumed from a predecessor's shared resume directory.
    Resume,
    /// Explicit rerun of a previous tracked job.
    #[default]
    Rerun,
    /// Derived follow-up run building on a previous tracked job.
    Derived,
}

impl LineageRelationArg {
    /// Converts the CLI argument into the persisted job lineage relation.
    #[must_use]
    pub fn into_relation(self) -> crate::job::LineageRelation {
        match self {
            Self::Resume => crate::job::LineageRelation::Resume,
            Self::Rerun => crate::job::LineageRelation::Rerun,
            Self::Derived => crate::job::LineageRelation::Derived,
        }
    }

    /// Returns the CLI flag spelling for remote forwarding.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Resume => "resume",
            Self::Rerun => "rerun",
            Self::Derived => "derived",
        }
    }
}
