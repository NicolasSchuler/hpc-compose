use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};
use clap_complete::Shell;

use super::help::*;
use super::{
    ColorPolicy, CsvOutputFormat, DependencyOutputFormat, HoldOnExit, OutputFormat,
    RemoteInstallMode, SchemaKind, StatsOutputFormat, WatchMode,
};

/// Help heading for the flags every command accepts.
pub(super) const GLOBAL_OPTIONS_HEADING: &str = "Global options";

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
    #[arg(
        short = 'f',
        long,
        global = true,
        env = "HPC_COMPOSE_FILE",
        value_name = "FILE",
        action = clap::ArgAction::Append,
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = FILE_ARG_HELP,
        long_help = FILE_ARG_LONG_HELP
    )]
    pub file: Vec<PathBuf>,
    #[arg(
        long,
        global = true,
        value_name = "WHEN",
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Controls colored output",
        default_value = "auto"
    )]
    pub color: ColorPolicy,
    #[arg(
        short = 'q',
        long,
        global = true,
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Suppress progress indicators and non-essential labels"
    )]
    pub quiet: bool,
    #[arg(
        short = 'v',
        long,
        global = true,
        action = clap::ArgAction::Count,
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Increase diagnostic verbosity; repeat for debug-level logs"
    )]
    pub verbose: u8,
    #[arg(
        long,
        global = true,
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Enable debug-level diagnostics (equivalent to -vv unless RUST_LOG is set)"
    )]
    pub debug: bool,
    #[arg(
        long,
        global = true,
        env = "HPC_COMPOSE_PROFILE",
        value_name = "NAME",
        value_parser = clap::builder::NonEmptyStringValueParser::new(),
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Profile name to load from .hpc-compose/settings.toml"
    )]
    pub profile: Option<String>,
    #[arg(
        long,
        global = true,
        env = "HPC_COMPOSE_SETTINGS_FILE",
        value_name = "PATH",
        help_heading = GLOBAL_OPTIONS_HEADING,
        help = "Explicit settings file path; defaults to upward search for .hpc-compose/settings.toml"
    )]
    pub settings_file: Option<PathBuf>,
    #[arg(
        long,
        global = true,
        env = "HPC_COMPOSE_OFFLINE",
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
    #[command(subcommand)]
    pub command: Commands,
}

/// Common runtime launch flags shared across `up`, `test`, `dev`,
/// `alloc`, `run`, and `notebook`.
#[derive(Debug, clap::Args)]
pub struct RuntimeLaunchArgs {
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Keep failed preparation state on disk for later inspection"
    )]
    pub keep_failed_prep: bool,
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Skip image import and prepare reuse checks"
    )]
    pub skip_prepare: bool,
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Refresh imported and prepared artifacts before running"
    )]
    pub force_rebuild: bool,
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Skip host and cluster preflight checks; up still reports static findings"
    )]
    pub no_preflight: bool,
    #[arg(
        long,
        value_name = "PATH",
        default_value = "enroot",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the enroot executable"
    )]
    pub enroot_bin: String,
    #[arg(
        long,
        value_name = "PATH",
        default_value = "apptainer",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the apptainer executable"
    )]
    pub apptainer_bin: String,
    #[arg(
        long,
        value_name = "PATH",
        default_value = "singularity",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the singularity executable"
    )]
    pub singularity_bin: String,
    #[arg(
        long,
        value_name = "PATH",
        default_value = "huggingface-cli",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the huggingface-cli used by hf:// stage_in inside the job (default: huggingface-cli)"
    )]
    pub huggingface_cli_bin: String,
}

const TARGET_HEADING: &str = "Target";
const LAUNCH_HEADING: &str = "Launch";
const WATCH_HEADING: &str = "Watch";
const OUTPUT_HEADING: &str = "Output";
pub(super) const REMOTE_HEADING: &str = "Remote";
pub(super) const TOOL_OVERRIDES_HEADING: &str = "Tool overrides";

/// The `--remote[=HOST]` follow-up delegation flag shared by the tracked-job
/// commands (`status`, `stats`, `pull`, `logs`, `ps`, `watch`, `debug`,
/// `cancel`, `down`). Runs the command on the login node's staged checkout
/// from a prior `up --remote`. (`up`'s own `--remote` has different help and
/// delegation semantics, so it keeps its own field rather than flattening this.)
#[derive(Debug, Default, clap::Args)]
pub struct RemoteArgs {
    #[arg(
        long,
        value_name = "HOST",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "",
        help_heading = REMOTE_HEADING,
        help = "Run this command on the login node's staged checkout from a prior `up --remote`",
        long_help = "Run this command on the login node's staged checkout from a prior `up --remote`, over SSH, streaming output back. With no value, uses the configured login_host; accepts user@host (otherwise HPC_COMPOSE_REMOTE_USER / login_user / ~/.ssh/config)."
    )]
    pub remote: Option<String>,
}

#[derive(Debug, Subcommand)]
pub enum NotebookCommands {
    #[command(
        about = "Promote a tracked notebook session into a batch compose spec",
        long_about = "Read a tracked notebook session record and write a static compose YAML spec that runs the notebook through Papermill. This is an authoring-only command: it does not contact Slurm, run preflight or prepare, or execute Papermill."
    )]
    Promote {
        #[arg(value_name = "NOTEBOOK.ipynb", help = "Notebook to execute in batch")]
        notebook: PathBuf,
        #[arg(
            long,
            value_name = "PATH",
            help = "Tracked notebook record to read; defaults to .hpc-compose/latest-notebook.json"
        )]
        record: Option<PathBuf>,
        #[arg(
            long,
            value_name = "PATH",
            help = "Compose YAML output path; defaults to <notebook-stem>.promoted.yaml"
        )]
        output: Option<PathBuf>,
        #[arg(long, help = "Overwrite the output file if it already exists")]
        force: bool,
        #[arg(
            long,
            value_name = "IMAGE",
            help = "Container image to use when the tracked record has no recoverable image"
        )]
        image: Option<String>,
        #[arg(
            long = "volume",
            value_name = "HOST:CONTAINER",
            help = "Additional runtime mount to include in the promoted service"
        )]
        volumes: Vec<String>,
        #[arg(long, value_name = "PATH", help = "Container working directory")]
        working_dir: Option<String>,
        #[arg(
            long,
            value_name = "PATH",
            help = "requirements.txt to mount and install during services.<svc>.prepare"
        )]
        requirements: Option<PathBuf>,
        #[arg(
            long = "prepare-command",
            value_name = "CMD",
            help = "Additional services.<svc>.prepare.commands entry; may be passed multiple times"
        )]
        prepare_commands: Vec<String>,
        #[arg(
            long = "param",
            value_name = "NAME=DEFAULT",
            help = "Papermill parameter exposed via ${NAME:-DEFAULT}; may be passed multiple times"
        )]
        params: Vec<String>,
    },
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
pub enum Commands {
    #[command(flatten)]
    Authoring(AuthoringCommand),
    #[command(flatten)]
    Submission(SubmissionCommand),
    #[command(flatten)]
    Observation(ObservationCommand),
    #[command(flatten)]
    Reports(ReportsCommand),
    #[command(flatten)]
    Lifecycle(LifecycleCommand),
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
                    | AuthoringCommand::Plan { .. }
                    | AuthoringCommand::Inspect { .. }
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
            ) | Self::Observation(ObservationCommand::Prompt { .. })
                | Self::Lifecycle(LifecycleCommand::Cache {
                    command: CacheCommands::List { .. } | CacheCommands::Inspect { .. }
                })
        )
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
pub enum AuthoringCommand {
    #[command(
        display_order = 400,
        about = "Validate a compose spec without submitting a job",
        long_about = "Parse, normalize, and validate the compose specification without touching cluster state or submitting a Slurm job.",
        after_help = VALIDATE_HELP
    )]
    Validate {
        #[arg(
            long,
            help = "Fail when ${VAR:-default} or ${VAR-default} fallbacks are used because VAR is missing"
        )]
        strict_env: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 405,
        about = "Run opinionated static lint checks on a compose spec",
        long_about = "Run stricter static checks on a validated compose specification. Lint reports risky dependencies, conflicting declared resource requests, and explicit thread settings without probing the host or cluster. Use --verbose or --format json to inspect analysis limitations; an unknown result is not a passed check.",
        after_help = LINT_HELP
    )]
    Lint {
        #[arg(
            long,
            help = "Fail when ${VAR:-default} or ${VAR-default} fallbacks are used because VAR is missing"
        )]
        strict_env: bool,
        #[arg(
            long,
            help = "Exit successfully when only warning-level findings are present"
        )]
        allow_warnings: bool,
        #[arg(
            long,
            help = "Apply every auto-fixable finding to the compose file in place"
        )]
        fix: bool,
        #[arg(
            long,
            help = "Upgrade v1 (v0.4.x) compose specs to v2 (v0.5.0+) in place"
        )]
        migrate: bool,
        #[arg(
            long,
            help = "With --fix or --migrate, print a unified diff of the proposed changes without writing"
        )]
        dry_run: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 430,
        about = "Render the generated sbatch script",
        long_about = "Render the sbatch script produced from the normalized plan. Use this to inspect generated SBATCH directives, srun invocations, mounts, and environment forwarding without submitting the job. With --annotate, provenance comments (`# <- slurm.mem` markers and `# --- section ---` banners) map script lines back to the spec fields that produced them; annotations are preview-only and never appear in submitted scripts.",
        after_help = RENDER_HELP
    )]
    Render {
        #[arg(
            short,
            long,
            value_name = "OUTPUT",
            help = "Write the rendered batch script to this path instead of stdout"
        )]
        output: Option<PathBuf>,
        #[arg(
            long,
            help = "Interleave provenance comments mapping script lines back to spec fields (preview-only)"
        )]
        annotate: bool,
        #[arg(
            long,
            value_name = "[SERVICE=]ARGV",
            help = "Wrap all services or one SERVICE with a profiler/launcher argv (repeatable)"
        )]
        wrap: Vec<String>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 435,
        about = "Explain which spec fields produced which script lines",
        long_about = "Map the rendered preview script back to the compose spec fields that produced it, in both directions: `--field` lists the script lines a spec field generated, `--line` names the field behind one script line, and the bare command prints the full provenance map. Static-safe: renders the same preview script as `render` and `plan --show-script` without contacting Slurm, so line numbers match those previews exactly (submitted scripts can differ once submission paths bake absolute runtime paths). Coverage is best-effort: SBATCH directives, feature-block sections, readiness gates, and dependency waits are mapped. Echoed script lines are secret-redacted like other diagnostics; the full map lists line ranges without echoing contents.",
        after_help = EXPLAIN_HELP
    )]
    Explain {
        #[arg(
            long,
            value_name = "SPEC_PATH",
            help = "Show the script lines produced by this spec field (prefix match, e.g. slurm.mem or services.app.readiness)"
        )]
        field: Option<String>,
        #[arg(
            long,
            value_name = "N",
            conflicts_with = "field",
            help = "Show the spec field(s) that produced script line N (1-based, matching render / plan --show-script line numbers)"
        )]
        line: Option<usize>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 440,
        about = "Prepare imported and customized runtime images",
        long_about = "Import base images and build prepared runtime artifacts on the submission host with the selected runtime backend. This is the login-node image preparation phase reused later by up and run.",
        after_help = PREPARE_HELP
    )]
    Prepare {
        #[arg(
            long,
            help = "Keep failed preparation state on disk for later inspection"
        )]
        keep_failed_prep: bool,
        #[arg(
            long = "force-rebuild",
            help = "Refresh imported and prepared artifacts before running"
        )]
        force_rebuild: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "enroot",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the enroot executable"
        )]
        enroot_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "apptainer",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the apptainer executable"
        )]
        apptainer_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "singularity",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the singularity executable"
        )]
        singularity_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "huggingface-cli",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the huggingface-cli used by hf:// stage_in inside the job (default: huggingface-cli)"
        )]
        huggingface_cli_bin: String,
    },
    #[command(
        display_order = 450,
        about = "Check cluster prerequisites on the submission host",
        long_about = "Check static spec findings, recognized SBATCH resource environment overrides, and prerequisites on the submission host: required binaries, cache path safety, local mounts, selected runtime backend availability, Slurm availability, and any discovered cluster profile. Use --verbose or --format json to inspect analysis limitations, which do not count as warnings or passed checks.",
        after_help = PREFLIGHT_HELP
    )]
    Preflight {
        #[arg(long, help = "Treat warnings as failures")]
        strict: bool,
        #[arg(
            long,
            help = "Submit a tiny Slurm job to actively probe shared filesystem visibility, rename atomicity, and compute-node headroom"
        )]
        fs_probes: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "enroot",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the enroot executable"
        )]
        enroot_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sbatch",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sbatch executable"
        )]
        sbatch_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "scancel",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the scancel executable used to clean up timed-out filesystem probes"
        )]
        scancel_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "srun",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the srun executable"
        )]
        srun_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "scontrol",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the scontrol executable"
        )]
        scontrol_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "apptainer",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the apptainer executable"
        )]
        apptainer_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "singularity",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the singularity executable"
        )]
        singularity_bin: String,
    },
    #[command(
        display_order = 410,
        about = "Inspect the normalized runtime plan",
        long_about = "Show the normalized runtime plan derived from the compose specification. Use verbose mode when you need cache, mount, or resolved environment details.",
        after_help = INSPECT_HELP
    )]
    Inspect {
        #[arg(
            long,
            conflicts_with = "dependencies",
            help = "Show services as a dependency tree"
        )]
        tree: bool,
        #[arg(
            long,
            conflicts_with = "tree",
            help = "Show the normalized service dependency graph"
        )]
        dependencies: bool,
        #[arg(
            long = "dependencies-format",
            requires = "dependencies",
            value_enum,
            value_name = "FORMAT",
            default_value = "text",
            help = "Dependency graph output format"
        )]
        dependencies_format: DependencyOutputFormat,
        #[arg(
            long,
            value_name = "[SERVICE=]ARGV",
            help = "Wrap all services or one SERVICE with a profiler/launcher argv (repeatable)"
        )]
        wrap: Vec<String>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 420,
        about = "Render the fully interpolated effective config",
        long_about = "Print the normalized effective compose config after interpolation, readiness normalization, and default application. Use this to inspect what plan, up, and inspect receive.",
        after_help = CONFIG_HELP
    )]
    Config {
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(long, help = "Show resolved interpolation variables and their sources")]
        variables: bool,
        #[arg(
            long,
            help = "Show sensitive values (secret-sourced or sensitive-named) instead of redacting them, in both the effective config and --variables output"
        )]
        show_values: bool,
    },
    #[command(
        display_order = 470,
        about = "Print the hpc-compose JSON Schema",
        long_about = "Print the checked-in JSON Schema for compose authoring tools (default) or settings.toml authoring tools (--kind settings). Rust validation remains the semantic source of truth.",
        after_help = SCHEMA_HELP
    )]
    Schema {
        #[arg(
            long,
            value_name = "KIND",
            help = "Which schema to print: 'compose' (default) or 'settings'"
        )]
        kind: Option<SchemaKind>,
        #[arg(
            long,
            value_name = "COMMAND",
            help = "Print the JSON Schema for a command's --format json output (e.g. status, jobs-list)"
        )]
        output: Option<String>,
        #[arg(
            long,
            conflicts_with_all = ["kind", "output"],
            help = "Print the YAML Language Server $schema modeline header for compose files"
        )]
        modeline: bool,
    },
    #[command(
        display_order = 100,
        about = "Validate and preview a static execution plan",
        long_about = "Run the safe static authoring path: validate the compose file, build the normalized runtime plan, and optionally print the generated launcher script without touching Slurm, preparing images, or writing script files.",
        after_help = PLAN_HELP
    )]
    Plan {
        #[arg(
            long,
            help = "Fail when ${VAR:-default} or ${VAR-default} fallbacks are used because VAR is missing"
        )]
        strict_env: bool,
        #[arg(long, help = "Show services as a dependency tree")]
        tree: bool,
        #[arg(
            long,
            help = "Print the rendered launcher script to stdout after the plan"
        )]
        show_script: bool,
        #[arg(
            long,
            requires = "show_script",
            help = "With --show-script, interleave provenance comments mapping script lines back to spec fields"
        )]
        annotate: bool,
        #[arg(long, help = "Show cache, runtime, and next-step planning hints")]
        explain: bool,
        #[arg(
            long,
            value_name = "[SERVICE=]ARGV",
            help = "Wrap all services or one SERVICE with a profiler/launcher argv (repeatable)"
        )]
        wrap: Vec<String>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 460,
        about = "Check cluster readiness and tool availability",
        long_about = "Run environment diagnostics without requiring a compose file. Checks Slurm, runtime backend tools, GPU, and cache directory availability. Use the cluster-report, mpi-smoke, and fabric-smoke subcommands for targeted probes.",
        after_help = DOCTOR_HELP
    )]
    Doctor {
        #[command(subcommand)]
        command: Option<DoctorCommands>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            global = true,
            value_name = "PATH",
            default_value = "sbatch",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sbatch executable"
        )]
        sbatch_bin: String,
        #[arg(
            long,
            global = true,
            value_name = "PATH",
            default_value = "srun",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the srun executable"
        )]
        srun_bin: String,
        #[arg(
            long,
            global = true,
            value_name = "PATH",
            default_value = "scontrol",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the scontrol executable"
        )]
        scontrol_bin: String,
        #[arg(
            long,
            global = true,
            value_name = "PATH",
            default_value = "enroot",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the enroot executable"
        )]
        enroot_bin: String,
        #[arg(
            long,
            global = true,
            value_name = "PATH",
            default_value = "apptainer",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the apptainer executable"
        )]
        apptainer_bin: String,
        #[arg(
            long,
            global = true,
            value_name = "PATH",
            default_value = "singularity",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the singularity executable"
        )]
        singularity_bin: String,
    },
    #[command(
        display_order = 30,
        about = "Print resolved project-local settings context",
        long_about = "Print the effective project-local settings, selected profile, binaries, interpolation variables, and derived runtime paths for the active invocation context.",
        after_help = CONTEXT_HELP
    )]
    Context {
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            help = "Show sensitive-looking interpolation values instead of redacting them"
        )]
        show_values: bool,
    },
    #[command(
        display_order = 480,
        about = "Generate shell completions",
        long_about = "Generate shell completion scripts for the supported shells.",
        after_help = COMPLETIONS_HELP
    )]
    Completions {
        #[arg(
            value_enum,
            value_name = "SHELL",
            help = "Shell to generate completions for"
        )]
        shell: Shell,
    },
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
pub enum SubmissionCommand {
    #[command(
        display_order = 110,
        about = "Submit, watch, and stream logs in one command",
        long_about = "Run the normal end-to-end workflow: static spec checks, optional host and cluster preflight, image preparation, script rendering, sbatch submission or local launch, and immediate live watching with log streaming and exit-code propagation. Static findings remain visible with --dry-run or --no-preflight.",
        after_help = UP_HELP
    )]
    #[group(id = "up_output_mode", args = ["detach", "dry_run"], multiple = true)]
    Up {
        #[arg(
            long,
            help_heading = LAUNCH_HEADING,
            help = "Stream raw image-prepare tool output instead of summarized phase lines",
            long_help = "Stream the raw image-prepare tool output (enroot/apptainer) live instead of summarized phase lines. With --remote this enables verbose prepare on the login node, where a local HPC_COMPOSE_PREPARE_VERBOSE would not reach."
        )]
        prepare_verbose: bool,
        #[arg(
            long,
            value_name = "OUTPUT",
            help_heading = LAUNCH_HEADING,
            help = "Write the rendered launcher script to this path before submission or local launch"
        )]
        script_out: Option<PathBuf>,
        #[arg(
            long,
            value_name = "[SERVICE=]ARGV",
            help_heading = LAUNCH_HEADING,
            help = "Wrap all services or one SERVICE with a profiler/launcher argv (repeatable)"
        )]
        wrap: Vec<String>,
        #[arg(
            long,
            help_heading = LAUNCH_HEADING,
            help = "Launch the plan locally on this Linux host instead of submitting it to Slurm",
            conflicts_with_all = ["sbatch_bin", "srun_bin", "squeue_bin", "sacct_bin"]
        )]
        local: bool,
        #[arg(
            long,
            help_heading = LAUNCH_HEADING,
            help = "Allow submission even when resume config drift is detected"
        )]
        allow_resume_changes: bool,
        #[arg(
            long,
            help_heading = LAUNCH_HEADING,
            help = "Print the resume config diff and exit without preparing or submitting"
        )]
        resume_diff_only: bool,
        #[arg(
            long,
            help_heading = LAUNCH_HEADING,
            help = "Preview static findings, the allocation summary, and the submission script without submitting",
            long_help = "Report static findings and the allocation summary, then render an owner-only submission-script preview without host probes, preparation, SSH, Slurm, launch, or tracking. The preview is written next to the compose file as hpc-compose.sbatch unless --script-out is set."
        )]
        dry_run: bool,
        #[arg(
            long,
            help_heading = LAUNCH_HEADING,
            help = "Submit or launch and return without watching logs"
        )]
        detach: bool,
        #[arg(
            long,
            conflicts_with_all = ["detach", "dry_run", "local"],
            help_heading = WATCH_HEADING,
            help = "Wait in the queue view until the job reaches RUNNING, then open the watch view"
        )]
        watch_queue: bool,
        #[arg(
            long,
            value_name = "DURATION",
            requires = "watch_queue",
            help_heading = WATCH_HEADING,
            help = "Warn when --watch-queue stays PENDING longer than this (default 10m; 0 disables)"
        )]
        queue_warn_after: Option<String>,
        #[arg(
            long,
            value_enum,
            value_name = "MODE",
            default_value = "auto",
            help_heading = WATCH_HEADING,
            help = "Watch output mode; use line to avoid alternate-screen controls for recording, piping, or assistive tools"
        )]
        watch_mode: WatchMode,
        #[arg(
            long,
            value_enum,
            value_name = "WHEN",
            default_value = "failure",
            help_heading = WATCH_HEADING,
            help = "Keep the watch UI open after terminal states"
        )]
        hold_on_exit: HoldOnExit,
        #[arg(
            long,
            value_enum,
            value_name = "MODE",
            num_args = 0..=1,
            require_equals = true,
            default_missing_value = "auto",
            conflicts_with_all = ["detach", "dry_run"],
            help_heading = WATCH_HEADING,
            help = "Emit terminal notifications (OSC 777/9 + bell) on job transitions (auto|osc|bell|off; env: HPC_COMPOSE_NOTIFY)"
        )]
        notify: Option<super::TerminalNotificationMode>,
        #[arg(
            long,
            help_heading = WATCH_HEADING,
            help = "Do not print the run receipt after a watched run reaches a terminal state"
        )]
        no_receipt: bool,
        #[arg(
            long,
            value_enum,
            value_name = "FORMAT",
            requires = "up_output_mode",
            help_heading = OUTPUT_HEADING,
            help = "Output format for --detach or --dry-run"
        )]
        format: Option<OutputFormat>,
        #[arg(
            long,
            help_heading = OUTPUT_HEADING,
            help = "Include service endpoints and next commands in --detach/--dry-run JSON",
            long_help = "Include readiness-derived service endpoints (host/port/url) and suggested next commands in the JSON output (with --detach or --dry-run)."
        )]
        print_endpoints: bool,
        #[arg(
            long,
            value_name = "SECONDS",
            conflicts_with = "no_metrics",
            help_heading = LAUNCH_HEADING,
            help = "Enable metrics sampling at this interval for this run",
            long_help = "Enable runtime metrics sampling and override slurm.metrics.interval for this run."
        )]
        metrics_interval: Option<u64>,
        #[arg(
            long,
            help_heading = LAUNCH_HEADING,
            help = "Disable runtime metrics sampling for this run"
        )]
        no_metrics: bool,
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = LAUNCH_HEADING,
            help = "Record parent-child lineage linking this submission to a previous job id"
        )]
        parent_job: Option<String>,
        #[arg(
            long,
            value_enum,
            value_name = "RELATION",
            requires = "parent_job",
            default_value = "rerun",
            help_heading = LAUNCH_HEADING,
            help = "Lineage relation to --parent-job (resume, rerun, or derived)"
        )]
        relation: LineageRelationArg,
        #[arg(
            short = 'y',
            long,
            help_heading = REMOTE_HEADING,
            help = "Skip interactive confirmation prompts (e.g. --remote sync deletions on the login node)"
        )]
        yes: bool,
        #[arg(
            long,
            value_name = "HOST",
            num_args = 0..=1,
            require_equals = true,
            default_missing_value = "",
            conflicts_with_all = ["local", "watch_queue"],
            help_heading = REMOTE_HEADING,
            help = "Delegate this submission to a login node over SSH and stream output back",
            long_help = "Delegate this submission to a login node over SSH: rsync the project there and run `hpc-compose up` remotely, streaming output back. With no value, uses the configured login_host. Accepts user@host; otherwise the user comes from HPC_COMPOSE_REMOTE_USER / login_user / your ~/.ssh/config. Port and identity come from ~/.ssh/config (or set HPC_COMPOSE_REMOTE_SSH_OPTS for ad-hoc ssh flags)."
        )]
        remote: Option<String>,
        #[arg(
            long,
            value_enum,
            value_name = "MODE",
            default_value = "auto",
            help_heading = REMOTE_HEADING,
            help = "With --remote, install or upgrade hpc-compose on the login node first",
            long_help = "With --remote, bootstrap/upgrade hpc-compose on the login node before delegating: auto installs the matching release version (v<local>) when it is missing or older than the local version (or latest for dirty dev builds), force always reinstalls, never only probes and errors (override with HPC_COMPOSE_REMOTE_INSTALL)."
        )]
        remote_install: RemoteInstallMode,
        #[command(flatten)]
        launch: RuntimeLaunchArgs,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sbatch",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sbatch executable"
        )]
        sbatch_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "srun",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the srun executable"
        )]
        srun_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
    },
    #[command(
        name = "test",
        display_order = 113,
        about = "Smoke-test a compose spec end to end",
        long_about = "Validate, prepare, render, launch, and evaluate a finite compose smoke test. Choose --local for the local Pyxis/Enroot or Apptainer supervisor, --submit for a short Slurm submission, or --submit --dev-cluster to delegate the submission to the checked-in local Slurm dev cluster.",
        after_help = TEST_HELP
    )]
    Test {
        #[arg(
            long,
            help_heading = LAUNCH_HEADING,
            help = "Run the smoke test through the local Linux supervisor"
        )]
        local: bool,
        #[arg(
            long,
            help_heading = LAUNCH_HEADING,
            help = "Submit the smoke test to Slurm"
        )]
        submit: bool,
        #[arg(
            long,
            requires = "submit",
            help_heading = LAUNCH_HEADING,
            help = "Run test --submit inside the checked-in local Slurm dev-cluster container"
        )]
        dev_cluster: bool,
        #[arg(
            long,
            help_heading = LAUNCH_HEADING,
            help = "Submit a synthetic preemption drill and evaluate resume assertions",
            long_help = "Submit a synthetic preemption drill: signal, requeue, observe attempt 2, and evaluate resume assertions."
        )]
        preemption: bool,
        #[arg(
            long,
            value_name = "TIME",
            default_value = "00:01:00",
            help_heading = LAUNCH_HEADING,
            help = "Walltime override for --submit and --preemption smoke tests"
        )]
        time: String,
        #[arg(
            long,
            value_name = "[SERVICE=]ARGV",
            help_heading = LAUNCH_HEADING,
            help = "Wrap all services or one SERVICE with a profiler/launcher argv (repeatable)"
        )]
        wrap: Vec<String>,
        #[arg(
            long,
            value_name = "DURATION",
            default_value = "180s",
            help_heading = LAUNCH_HEADING,
            help = "Maximum time to wait for the smoke test to reach a terminal result"
        )]
        timeout: String,
        #[arg(
            long,
            value_name = "DURATION",
            help_heading = LAUNCH_HEADING,
            help = "Grace period between the synthetic preemption signal and requeue",
            long_help = "Checkpoint grace period between the synthetic preemption signal and requeue (default: 10s; only valid with --preemption)."
        )]
        preemption_grace: Option<String>,
        #[arg(
            long,
            value_name = "OUTPUT",
            help_heading = LAUNCH_HEADING,
            help = "Write the rendered launcher script to this path"
        )]
        script_out: Option<PathBuf>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[command(flatten)]
        launch: RuntimeLaunchArgs,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sbatch",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sbatch executable"
        )]
        sbatch_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "srun",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the srun executable"
        )]
        srun_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "scontrol",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the scontrol executable"
        )]
        scontrol_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "scancel",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the scancel executable"
        )]
        scancel_bin: String,
    },
    #[command(
        display_order = 114,
        about = "Run a local hot-reload development loop",
        long_about = "Launch the compose spec with the local Linux supervisor, watch bind-mounted source directories, and request targeted service restarts when files change.",
        after_help = DEV_HELP
    )]
    Dev {
        #[arg(
            long = "watch-paths",
            alias = "watch-path",
            value_name = "PATH",
            help = "Additional source directory to watch; restarts all services when it changes"
        )]
        watch_paths: Vec<PathBuf>,
        #[arg(
            long,
            value_name = "MILLISECONDS",
            default_value_t = 300,
            help = "Debounce file changes before requesting a restart"
        )]
        debounce_ms: u64,
        #[arg(long, help = "Leave the local supervisor running when dev exits")]
        keep_running: bool,
        #[arg(
            long,
            value_name = "OUTPUT",
            help = "Write the rendered local launcher script to this path"
        )]
        script_out: Option<PathBuf>,
        #[arg(
            long,
            help = "Open the live watch TUI while file-watching restarts services in the background"
        )]
        tui: bool,
        #[command(flatten)]
        launch: RuntimeLaunchArgs,
    },
    #[command(
        display_order = 115,
        about = "Open an interactive Slurm allocation for iterative service runs",
        long_about = "Request one Slurm allocation using the compose file's top-level slurm settings, prepare images, export HPC_COMPOSE_* allocation metadata, and open a login shell or run the command after --.",
        after_help = ALLOC_HELP
    )]
    Alloc {
        #[arg(
            value_name = "COMMAND",
            num_args = 0..,
            trailing_var_arg = true,
            allow_hyphen_values = true,
            help = "Optional command to run inside the allocation after --; defaults to $SHELL -l"
        )]
        command: Vec<String>,
        #[command(flatten)]
        launch: RuntimeLaunchArgs,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "salloc",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the salloc executable"
        )]
        salloc_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "srun",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the srun executable"
        )]
        srun_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "scontrol",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the scontrol executable"
        )]
        scontrol_bin: String,
    },
    #[command(
        display_order = 120,
        about = "Run a one-off command in one service environment",
        long_about = "Submit a fresh one-off job using either one service's image, environment, mounts, working directory, and prepare rules, or an ephemeral image supplied with --image. Service mode uses: hpc-compose run [-f compose.yaml] SERVICE -- CMD, and the -- separator is required so hpc-compose flags are never mistaken for command arguments. Image mode uses: hpc-compose run --image IMAGE [resources] -- CMD.",
        after_help = RUN_HELP
    )]
    Run {
        #[arg(
            value_name = "ARGS",
            required = true,
            num_args = 1..,
            trailing_var_arg = true,
            allow_hyphen_values = true,
            help = "Service plus command in service mode, or command argv in --image mode"
        )]
        args: Vec<String>,
        #[arg(
            long,
            value_name = "[SERVICE=]ARGV",
            help = "Wrap the launched command with a profiler/launcher argv (repeatable)"
        )]
        wrap: Vec<String>,
        #[arg(
            long,
            value_name = "IMAGE",
            help = "Container image for ephemeral image mode"
        )]
        image: Option<String>,
        #[arg(
            long,
            value_name = "NAME",
            help = "Settings resource profile to apply in ephemeral image mode"
        )]
        resources: Option<String>,
        #[arg(
            long,
            value_name = "TIME",
            help = "Slurm time limit for ephemeral image mode"
        )]
        time: Option<String>,
        #[arg(
            long,
            value_name = "MEM",
            help = "Slurm memory request for ephemeral image mode"
        )]
        mem: Option<String>,
        #[arg(
            long,
            value_name = "N",
            help = "Slurm CPUs per task for ephemeral image mode"
        )]
        cpus_per_task: Option<u32>,
        #[arg(
            long,
            value_name = "N",
            help = "Slurm GPU count for ephemeral image mode"
        )]
        gpus: Option<u32>,
        #[arg(
            long,
            value_name = "PARTITION",
            help = "Slurm partition for ephemeral image mode"
        )]
        partition: Option<String>,
        #[arg(
            long = "env",
            value_name = "KEY=VALUE",
            help = "Environment variable to pass into the ephemeral container"
        )]
        env: Vec<String>,
        #[arg(
            long,
            value_name = "PATH",
            help = "Shared-FS dataset path to bind read-only and expose as HPC_COMPOSE_DATASET_DIR (image mode only)"
        )]
        dataset: Option<PathBuf>,
        #[arg(
            long,
            value_name = "DIR",
            help = "Directory to export job artifacts into; exposed in-job as HPC_COMPOSE_OUTPUT_DIR (image mode only)"
        )]
        output: Option<PathBuf>,
        #[arg(
            long,
            help = "Run the ephemeral image locally through the local Linux launcher"
        )]
        local: bool,
        #[arg(
            long,
            value_name = "OUTPUT",
            help = "Write the rendered launcher script to this path before submission"
        )]
        script_out: Option<PathBuf>,
        #[arg(
            long,
            value_enum,
            value_name = "MODE",
            help_heading = WATCH_HEADING,
            help = "Watch output mode; run defaults to line so command output stays in the terminal scrollback (auto when only --hold-on-exit is given)"
        )]
        watch_mode: Option<WatchMode>,
        #[arg(
            long,
            value_enum,
            value_name = "WHEN",
            help_heading = WATCH_HEADING,
            help = "Keep the watch UI open after terminal states (default: failure); without --watch-mode this selects auto"
        )]
        hold_on_exit: Option<HoldOnExit>,
        #[command(flatten)]
        launch: RuntimeLaunchArgs,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sbatch",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sbatch executable"
        )]
        sbatch_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "srun",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the srun executable"
        )]
        srun_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
    },
    #[command(
        display_order = 126,
        about = "Launch a tracked JupyterLab, Marimo, RStudio, or VS Code server",
        long_about = "Submit a long-running, tracked interactive server (JupyterLab, Marimo, RStudio Server, or VS Code `code tunnel`) as a single-service Slurm job, wait for it to become ready, and print the connection URL. Use --local to run on the current host through the local supervisor, or --backend host to launch without a container image. Manage the session with `hpc-compose status` and stop it with `hpc-compose cancel`.",
        after_help = NOTEBOOK_HELP
    )]
    Notebook {
        #[command(subcommand)]
        command: Option<NotebookCommands>,
        #[arg(
            long,
            value_enum,
            default_value_t = super::NotebookKindArg::Jupyter,
            value_name = "KIND",
            help = "Interactive server preset (jupyter, marimo, rstudio, or vscode)"
        )]
        kind: super::NotebookKindArg,
        #[arg(
            long,
            value_enum,
            default_value_t = super::RuntimeBackendArg::Pyxis,
            value_name = "BACKEND",
            help = "Runtime backend for the notebook service (use host to run without a container image)"
        )]
        backend: super::RuntimeBackendArg,
        #[arg(
            long,
            value_name = "IMAGE",
            help = "Container image override (required for --kind vscode, and for --kind marimo unless --backend host)"
        )]
        image: Option<String>,
        #[arg(
            long,
            value_name = "PORT",
            help = "Server HTTP port override (defaults: jupyter=8888, marimo=2718, rstudio=8787; ignored for --kind vscode)"
        )]
        port: Option<u16>,
        #[arg(
            long,
            value_name = "TOKEN",
            help = "Server auth token/password (Jupyter token, Marimo token password, or RStudio PASSWORD; random when omitted)"
        )]
        token: Option<String>,
        #[arg(
            long = "volume",
            value_name = "HOST:CONTAINER",
            help = "Additional host:container mount; may be passed multiple times"
        )]
        volumes: Vec<String>,
        #[arg(long, value_name = "PATH", help = "Container working directory")]
        working_dir: Option<String>,
        #[arg(
            long,
            value_name = "NAME",
            default_value = "hpc-compose",
            help = "VS Code tunnel name"
        )]
        tunnel_name: String,
        #[arg(
            long,
            value_name = "DURATION",
            default_value = "10m",
            help = "Give up waiting for the notebook to become ready after this duration"
        )]
        timeout: String,
        #[arg(
            long,
            help = "Stream service logs after readiness instead of detaching"
        )]
        follow: bool,
        #[arg(long, help = "Render the launcher script without submitting")]
        dry_run: bool,
        #[arg(
            value_name = "ARGS",
            num_args = 0..,
            trailing_var_arg = true,
            allow_hyphen_values = true,
            help = "Extra argv forwarded to the server command after --"
        )]
        args: Vec<String>,
        #[arg(long, value_name = "NAME", help = "Settings resource profile to apply")]
        resources: Option<String>,
        #[arg(long, value_name = "TIME", help = "Slurm time limit")]
        time: Option<String>,
        #[arg(long, value_name = "MEM", help = "Slurm memory request")]
        mem: Option<String>,
        #[arg(long, value_name = "N", help = "Slurm CPUs per task")]
        cpus_per_task: Option<u32>,
        #[arg(long, value_name = "N", help = "Slurm GPU count")]
        gpus: Option<u32>,
        #[arg(long, value_name = "PARTITION", help = "Slurm partition")]
        partition: Option<String>,
        #[arg(
            long = "env",
            value_name = "KEY=VALUE",
            help = "Environment variable to pass into the notebook container"
        )]
        env: Vec<String>,
        #[arg(
            long,
            help = "Run on the current Linux host through the local launcher"
        )]
        local: bool,
        #[arg(
            long,
            value_name = "OUTPUT",
            help = "Write the rendered launcher script to this path"
        )]
        script_out: Option<PathBuf>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[command(flatten)]
        launch: RuntimeLaunchArgs,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sbatch",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sbatch executable"
        )]
        sbatch_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "srun",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the srun executable"
        )]
        srun_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
    },
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
pub enum ObservationCommand {
    #[command(
        display_order = 220,
        about = "Show tracked scheduler state and log locations",
        long_about = "Read tracked submission metadata and query the scheduler to show the batch state, the services, and the log files of the job.",
        after_help = STATUS_HELP
    )]
    Status {
        /// Narrow internal transport for remote spec comparisons.
        #[arg(long, hide = true, requires = "format", conflicts_with_all = ["archive_root", "remote", "array", "verify"])]
        for_spec_diff: bool,
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to inspect instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            value_name = "DIR",
            conflicts_with = "remote",
            help_heading = TARGET_HEADING,
            help = "Read-only unpacked archive directory to inspect offline"
        )]
        archive_root: Option<PathBuf>,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            help = "Include Slurm array task rows from squeue --array and sacct --array"
        )]
        array: bool,
        #[arg(
            long,
            help = "Cross-check scheduler, tracked runtime files, logs, checkpoints, and artifacts for drift"
        )]
        verify: bool,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
    },
    #[command(
        display_order = 225,
        about = "Read append-only supervisor lifecycle events",
        long_about = "Read the append-only events.jsonl lifecycle stream written by the in-allocation supervisor, including monotonic sequence numbers, timestamps, service transitions, signals, and service log byte offsets. Pass --since <SEQ> for incremental polling or --archive-root <DIR> for offline replay.",
        after_help = EVENTS_HELP
    )]
    Events {
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to inspect instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            value_name = "DIR",
            conflicts_with = "remote",
            help_heading = TARGET_HEADING,
            help = "Read-only unpacked archive directory to inspect offline"
        )]
        archive_root: Option<PathBuf>,
        #[arg(
            long,
            value_name = "SEQ",
            help = "Return only events with sequence number strictly greater than SEQ"
        )]
        since: Option<u64>,
        #[arg(
            long,
            value_name = "SERVICE",
            help_heading = TARGET_HEADING,
            help = "Filter events to a single service name"
        )]
        service: Option<String>,
        #[arg(
            long,
            value_name = "PREFIX",
            help = "Filter events whose kind starts with PREFIX (for example: service., job., phase.)"
        )]
        kind: Option<String>,
        #[arg(
            long,
            value_name = "ATTEMPT",
            help = "Read events from a specific resume attempt under attempts/<ATTEMPT>/events.jsonl"
        )]
        attempt: Option<u32>,
        #[arg(
            long,
            value_name = "COUNT",
            help = "Maximum number of matching events to return"
        )]
        limit: Option<usize>,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 230,
        about = "Print tracked service logs or open a tmux pane dashboard",
        long_about = "Print tracked service logs from a previous run. Follow mode tails appended log data as it appears, and --tmux opens one local tmux pane per tracked service log.",
        after_help = LOGS_HELP
    )]
    Logs {
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to read instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            value_name = "DIR",
            conflicts_with_all = ["remote", "follow", "tmux"],
            help_heading = TARGET_HEADING,
            help = "Read-only unpacked archive directory to inspect offline"
        )]
        archive_root: Option<PathBuf>,
        #[arg(
            value_name = "SERVICE",
            help = "Service name whose log should be printed (same as --service)"
        )]
        service_name: Option<String>,
        #[arg(
            long,
            value_name = "SERVICE",
            help_heading = TARGET_HEADING,
            help = "Service name whose log should be printed"
        )]
        service: Option<String>,
        #[arg(long, help = "Follow appended log output until interrupted")]
        follow: bool,
        #[arg(
            long = "grep",
            value_name = "PATTERN",
            help = "Only print log lines matching this Rust regex pattern"
        )]
        grep: Option<String>,
        #[arg(
            long,
            value_name = "DURATION",
            help = "Only show initial tails of logs updated within this duration (30s, 15m, 2h, 1d)",
            long_help = "Only print initial log tails for files updated within this coarse duration, e.g. 30s, 15m, 2h, or 1d. Follow mode still streams every new line."
        )]
        since: Option<String>,
        #[arg(
            short = 'n',
            long,
            value_name = "LINES",
            default_value_t = 100,
            help = "Number of trailing log lines to show before follow mode begins"
        )]
        lines: usize,
        #[arg(
            long,
            conflicts_with_all = ["remote", "follow", "grep", "since"],
            help = "Open a local tmux pane dashboard tailing tracked service logs"
        )]
        tmux: bool,
        #[arg(
            long,
            value_name = "NAME",
            requires = "tmux",
            help = "tmux session name; defaults to hpc-compose-<job-id>"
        )]
        session: Option<String>,
        #[arg(
            long,
            requires = "tmux",
            help = "Create or update the tmux session without attaching"
        )]
        no_attach: bool,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(
            long,
            value_name = "PATH",
            requires = "tmux",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the tmux executable (defaults to tmux)"
        )]
        tmux_bin: Option<String>,
    },
    #[command(
        display_order = 240,
        about = "Show tracked per-service runtime state",
        long_about = "Read tracked runtime state, log metadata, and scheduler state for each service in a submitted job. This is the compose-style per-service process view.",
        after_help = PS_HELP
    )]
    Ps {
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to inspect instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            value_name = "DIR",
            conflicts_with = "remote",
            help_heading = TARGET_HEADING,
            help = "Read-only unpacked archive directory to inspect offline"
        )]
        archive_root: Option<PathBuf>,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
    },
    #[command(
        display_order = 210,
        about = "Watch a tracked job in a live terminal UI",
        long_about = "Open a live watch view for a tracked job. On TTYs this uses the alternate-screen watch UI; otherwise it falls back to line-oriented scheduler and log streaming.",
        after_help = WATCH_HELP
    )]
    Watch {
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to watch instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            value_name = "DIR",
            conflicts_with = "remote",
            help_heading = TARGET_HEADING,
            help = "Read-only unpacked archive directory to inspect offline"
        )]
        archive_root: Option<PathBuf>,
        #[arg(
            long,
            value_name = "SERVICE",
            help_heading = TARGET_HEADING,
            help = "Service to focus initially in the watch UI"
        )]
        service: Option<String>,
        #[arg(
            long,
            value_name = "LINES",
            default_value_t = 100,
            help_heading = WATCH_HEADING,
            help = "Number of trailing log lines to seed into the watch view"
        )]
        lines: usize,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(
            long,
            value_enum,
            value_name = "MODE",
            default_value = "auto",
            help_heading = WATCH_HEADING,
            help = "Watch output mode; use line to avoid alternate-screen controls for recording, piping, or assistive tools"
        )]
        watch_mode: WatchMode,
        #[arg(
            long,
            value_enum,
            value_name = "WHEN",
            default_value = "failure",
            help_heading = WATCH_HEADING,
            help = "Keep the watch UI open after terminal states"
        )]
        hold_on_exit: HoldOnExit,
        #[arg(
            long,
            help_heading = WATCH_HEADING,
            help = "Disable mutating TUI controls (service restart and graceful stop)"
        )]
        readonly: bool,
        #[arg(
            long,
            value_enum,
            value_name = "MODE",
            default_value = "auto",
            help_heading = WATCH_HEADING,
            help = "Glyph set for the watch TUI (auto detects UTF-8 locale, ascii forces 7-bit ASCII)"
        )]
        glyphs: super::WatchGlyphMode,
        #[arg(
            long,
            requires = "archive_root",
            conflicts_with = "remote",
            help_heading = WATCH_HEADING,
            help = "Play back an archived run as a timeline DVR (Space play/pause, Left/Right step, +/- speed)"
        )]
        replay: bool,
        #[arg(
            long,
            value_name = "FILE",
            requires = "archive_root",
            conflicts_with_all = ["remote", "replay"],
            help_heading = WATCH_HEADING,
            help = "Export an offline, byte-deterministic asciinema v2 (.cast) screencast from --archive-root"
        )]
        export_cast: Option<PathBuf>,
        #[arg(
            long,
            value_name = "MULTIPLIER",
            requires = "export_cast",
            default_value_t = 15.0,
            help_heading = WATCH_HEADING,
            help = "Playback speed multiplier for --export-cast relative to recorded wall time (0.05..=1000, e.g. 15)"
        )]
        cast_speed: f64,
        #[arg(
            long,
            value_name = "COLS",
            requires = "export_cast",
            default_value_t = 120,
            help_heading = WATCH_HEADING,
            help = "Virtual terminal width in columns for --export-cast (40..=300)"
        )]
        cast_cols: u16,
        #[arg(
            long,
            value_name = "ROWS",
            requires = "export_cast",
            default_value_t = 30,
            help_heading = WATCH_HEADING,
            help = "Virtual terminal height in rows for --export-cast (12..=120)"
        )]
        cast_rows: u16,
        #[arg(
            long,
            value_enum,
            value_name = "MODE",
            num_args = 0..=1,
            require_equals = true,
            default_missing_value = "auto",
            conflicts_with = "archive_root",
            help_heading = WATCH_HEADING,
            help = "Emit terminal notifications (OSC 777/9 + bell) on job transitions (auto|osc|bell|off; env: HPC_COMPOSE_NOTIFY)"
        )]
        notify: Option<super::TerminalNotificationMode>,
        #[arg(
            long,
            help_heading = WATCH_HEADING,
            help = "Do not print the run receipt after the watched job reaches a terminal state"
        )]
        no_receipt: bool,
        #[arg(long = "hint-remote", hide = true)]
        hint_remote: Option<String>,
        #[arg(long = "hint-file", hide = true)]
        hint_file: Vec<String>,
        #[arg(long = "hint-profile", hide = true)]
        hint_profile: Option<String>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
    },
    #[command(
        display_order = 212,
        about = "Print a fast, local-only shell prompt segment (Starship, zsh, fish, tmux)",
        long_about = "Emit a compact one-line status segment for shell prompts (Starship, zsh, fish, tmux) using strictly local files: `.hpc-compose/` tracked state and/or `hpc-compose-bar`'s cached `snapshot.json`. Never forks `squeue`/`sacct` or opens SSH connections, and prints nothing (exit 0) when idle.",
        after_help = PROMPT_HELP
    )]
    Prompt {
        #[arg(
            long,
            value_enum,
            value_name = "FORMAT",
            default_value = "text",
            help_heading = OUTPUT_HEADING,
            help = "Prompt output format (text, starship, tmux, json)"
        )]
        format: super::PromptFormat,
        #[arg(
            long,
            value_enum,
            value_name = "SOURCE",
            default_value = "auto",
            help_heading = TARGET_HEADING,
            help = "Local state source to read without contacting Slurm or SSH (auto, local, bar)"
        )]
        source: super::PromptSource,
        #[arg(
            long,
            value_name = "DIR",
            help_heading = TARGET_HEADING,
            help = "Override hpc-compose-bar state directory containing snapshot.json (env: HPC_COMPOSE_BAR_STATE_DIR)"
        )]
        bar_state_dir: Option<PathBuf>,
        #[arg(
            long,
            help = "Also render cleanly completed jobs (hidden by default so idle prompts stay quiet)"
        )]
        show_completed: bool,
        #[arg(
            long,
            help = "Use 7-bit ASCII status glyphs instead of Unicode symbols"
        )]
        ascii: bool,
        #[arg(
            long,
            value_name = "SECONDS",
            default_value_t = 1800,
            help = "Hide cached snapshots or pending records older than this many seconds (0 disables expiry)"
        )]
        max_age_seconds: u64,
    },
    #[command(
        display_order = 200,
        about = "Diagnose the latest tracked run",
        long_about = "Say why the latest tracked run failed: the likely cause, a fix, and the next command, then service state and log tails. Add --preflight to rerun cluster prerequisite checks.",
        after_help = DEBUG_HELP
    )]
    Debug {
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to diagnose instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            value_name = "DIR",
            conflicts_with_all = ["remote", "preflight"],
            help_heading = TARGET_HEADING,
            help = "Read-only unpacked archive directory to diagnose offline"
        )]
        archive_root: Option<PathBuf>,
        #[arg(
            long,
            value_name = "SERVICE",
            help_heading = TARGET_HEADING,
            help = "Service whose log tail should be emphasized"
        )]
        service: Option<String>,
        #[arg(
            long,
            value_name = "LINES",
            default_value_t = 100,
            help = "Number of trailing log lines to include"
        )]
        lines: usize,
        #[arg(long, help = "Rerun preflight and include its findings")]
        preflight: bool,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "enroot",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the enroot executable"
        )]
        enroot_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sbatch",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sbatch executable"
        )]
        sbatch_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "srun",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the srun executable"
        )]
        srun_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "scontrol",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the scontrol executable"
        )]
        scontrol_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "apptainer",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the apptainer executable"
        )]
        apptainer_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "singularity",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the singularity executable"
        )]
        singularity_bin: String,
    },
    #[command(name = "metrics-probe", hide = true)]
    MetricsProbe {
        #[arg(
            long,
            value_name = "SECONDS",
            default_value_t = 5,
            help = "Duration of the internal CPU workload used for perf counter probing"
        )]
        duration_seconds: u64,
        #[arg(
            long,
            value_enum,
            value_name = "FORMAT",
            default_value = "json",
            help = "Output format"
        )]
        format: OutputFormat,
        #[arg(
            long,
            help = "Also time one nvidia-smi query for rough overhead comparison"
        )]
        compare_nvidia_smi: bool,
    },
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
pub enum ReportsCommand {
    #[command(
        display_order = 250,
        about = "Show tracked runtime metrics and step stats",
        long_about = "Read tracked metrics and Slurm step statistics for a submitted job. Prefer machine-readable formats when integrating with dashboards or scripts.",
        after_help = STATS_HELP,
        group = clap::ArgGroup::new("stats_html_target").args(["html", "open"]).multiple(true),
        group = clap::ArgGroup::new("stats_receipt_target").args(["receipt", "receipt_svg"]).multiple(true),
    )]
    Stats {
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to inspect instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            value_name = "DIR",
            conflicts_with = "remote",
            help_heading = TARGET_HEADING,
            help = "Read-only unpacked archive directory to inspect offline"
        )]
        archive_root: Option<PathBuf>,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<StatsOutputFormat>,
        #[arg(
            long,
            help = "Include on-demand sacct accounting rollups for completed or visible Slurm jobs"
        )]
        accounting: bool,
        #[arg(
            long,
            help = "Include run-level telemetry rollups and host hardware facts"
        )]
        summary: bool,
        #[arg(
            long,
            help = "Include per-phase boundary-clipped telemetry rollups and conservation check"
        )]
        by_phase: bool,
        #[arg(
            long,
            value_name = "START..END",
            help = "Clip telemetry summary to an explicit Unix timestamp window (<start_unix>..<end_unix>)"
        )]
        window: Option<String>,
        #[arg(
            long,
            value_name = "FILE",
            conflicts_with = "remote",
            help_heading = OUTPUT_HEADING,
            help = "Write a zero-CDN offline interactive HTML report for this run to FILE"
        )]
        html: Option<PathBuf>,
        #[arg(
            long,
            value_name = "FILE",
            conflicts_with = "remote",
            help_heading = OUTPUT_HEADING,
            help = "Write a deterministic publication-grade SVG figure for this run to FILE"
        )]
        svg: Option<PathBuf>,
        #[arg(
            long,
            conflicts_with = "remote",
            help_heading = OUTPUT_HEADING,
            help = "Render an offline HTML report (to --html or a private temp file) and open it in the default browser"
        )]
        open: bool,
        #[arg(
            long,
            help_heading = OUTPUT_HEADING,
            help = "Print a terminal run receipt: what ran, what it cost, how much was measured, and the dataset digests"
        )]
        receipt: bool,
        #[arg(
            long,
            value_name = "FILE",
            conflicts_with = "remote",
            help_heading = OUTPUT_HEADING,
            help = "Write a deterministic thermal-printer SVG run receipt card to FILE"
        )]
        receipt_svg: Option<PathBuf>,
        #[arg(
            long,
            value_enum,
            value_name = "LAYOUT",
            default_value_t = super::StatsReceiptLayout::Full,
            requires = "stats_receipt_target",
            help_heading = OUTPUT_HEADING,
            help = "Receipt layout for --receipt / --receipt-svg: full adds utilization details and app metrics; summary keeps what ran, what it cost, and how much was measured"
        )]
        receipt_layout: super::StatsReceiptLayout,
        #[arg(
            long,
            value_enum,
            value_name = "BACKDROP",
            default_value_t = super::StatsReceiptBackdrop::Tinted,
            requires = "receipt_svg",
            conflicts_with = "remote",
            help_heading = OUTPUT_HEADING,
            help = "What --receipt-svg draws behind the paper card: a tinted panel, or nothing so the card sits on the page"
        )]
        receipt_backdrop: super::StatsReceiptBackdrop,
        #[arg(
            long,
            value_name = "G_PER_KWH",
            requires = "stats_receipt_target",
            help_heading = OUTPUT_HEADING,
            help = "Optional grid carbon intensity (gCO2/kWh) for opt-in CO2 estimate on --receipt / --receipt-svg"
        )]
        co2_g_per_kwh: Option<f64>,
        #[arg(
            long,
            value_name = "FILE",
            conflicts_with = "remote",
            help_heading = OUTPUT_HEADING,
            help = "Write a Shields-style offline SVG summary badge for this run to FILE"
        )]
        badge: Option<PathBuf>,
        #[arg(
            long,
            requires = "stats_html_target",
            conflicts_with = "remote",
            help_heading = OUTPUT_HEADING,
            help = "Add a panel of the local, non-authoritative annotations.jsonl notes (redacted) to the HTML report (omitted by default)"
        )]
        include_annotations: bool,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sstat",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sstat executable"
        )]
        sstat_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
    },
    #[command(
        display_order = 255,
        about = "Compare two tracked job submissions",
        long_about = "Compare tracked submission metadata, effective config snapshots, selected resource settings, and observed outcomes between two jobs. With --jobs <a,b,c> the comparison becomes an N-way matrix (one column per run, one row per field that differs in at least one run). With --against-spec the current compose file's effective config (interpolated and profile-merged, so an environment-variable change shows up even when the file is untouched) is compared against the config snapshot recorded on a tracked run — a pre-submit \"what changed since job X\" check. Secret values are redacted on both sides of that comparison, so a changed secret does not appear as a change.",
        after_help = DIFF_HELP
    )]
    Diff {
        #[arg(value_name = "JOB_ID_1", help = "Earlier or left-hand tracked job id")]
        job_id_1: Option<String>,
        #[arg(value_name = "JOB_ID_2", help = "Later or right-hand tracked job id")]
        job_id_2: Option<String>,
        #[arg(
            long,
            value_name = "JOB_IDS",
            value_delimiter = ',',
            conflicts_with_all = ["job_id_1", "job_id_2"],
            help = "Compare these tracked job ids as an N-way matrix (comma-separated)"
        )]
        jobs: Vec<String>,
        #[arg(
            long,
            requires = "jobs",
            help = "Include phase-aligned telemetry comparisons across --jobs runs"
        )]
        by_phase: bool,
        #[arg(
            long,
            value_name = "PATH",
            conflicts_with = "against_spec",
            help = "Primary independent-variable config/resource field path for multi-run Factor-Isolation Matrix"
        )]
        factor: Option<String>,
        #[arg(
            long,
            value_name = "FILE",
            conflicts_with_all = ["against_spec", "remote"],
            help_heading = OUTPUT_HEADING,
            help = "Write a zero-CDN offline interactive comparison HTML report to FILE"
        )]
        html: Option<PathBuf>,
        #[arg(
            long,
            value_name = "FILE",
            conflicts_with_all = ["against_spec", "remote"],
            help_heading = OUTPUT_HEADING,
            help = "Write a deterministic publication-grade comparison SVG figure to FILE"
        )]
        svg: Option<PathBuf>,
        #[arg(
            long,
            conflicts_with_all = ["against_spec", "remote"],
            help_heading = OUTPUT_HEADING,
            help = "Render an offline HTML comparison report (to --html or a private temp file) and open it in the default browser"
        )]
        open: bool,
        #[arg(
            long,
            conflicts_with_all = ["job_id_1", "job_id_2", "jobs"],
            help = "Compare the current compose file's effective config against a tracked run",
            long_help = "Compare the current compose file's effective config (interpolated and profile-merged) against a tracked run's recorded config snapshot. Secret values are redacted on both sides."
        )]
        against_spec: bool,
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            requires = "against_spec",
            help = "Tracked run whose snapshot --against-spec compares against (default: the latest tracked run)"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            value_name = "DIR",
            conflicts_with = "remote",
            help_heading = TARGET_HEADING,
            help = "Read-only unpacked archive directory to inspect offline"
        )]
        archive_root: Option<PathBuf>,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(
            long,
            requires = "against_spec",
            help = "Exit non-zero when --against-spec finds any change (scripted pre-submit gate)"
        )]
        fail_on_change: bool,
        #[arg(
            long,
            value_enum,
            value_name = "FORMAT",
            help_heading = OUTPUT_HEADING,
            help = "Output format: text, json, markdown, or csv (csv only for --jobs matrices)",
            long_help = "Output format. text, json, and markdown work for every comparison mode; csv is only available for the N-way --jobs matrix and is rejected for pairwise and --against-spec comparisons."
        )]
        format: Option<CsvOutputFormat>,
        /// Deprecated spelling of `--format` kept so existing matrix scripts keep working.
        #[arg(
            long = "matrix-format",
            value_enum,
            value_name = "FORMAT",
            conflicts_with = "format",
            hide = true
        )]
        matrix_format: Option<CsvOutputFormat>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
    },
    #[command(
        display_order = 310,
        about = "List tracked jobs under the current repo tree",
        long_about = "Scan the current repository tree for tracked hpc-compose submissions and list the recorded jobs without querying the scheduler.",
        after_help = JOBS_HELP
    )]
    Jobs {
        /// Defaults to `list` when omitted.
        #[command(subcommand)]
        command: Option<JobsCommands>,
    },
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
pub enum LifecycleCommand {
    #[command(
        display_order = 260,
        about = "Export tracked artifact bundles after a run",
        long_about = "Export tracked artifact bundles collected under the tracked job directory into the configured export directory.",
        after_help = ARTIFACTS_HELP
    )]
    Artifacts {
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to export instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long = "bundle",
            value_name = "NAME",
            help = "Artifact bundle name to export; may be passed multiple times"
        )]
        bundles: Vec<String>,
        #[arg(long, help = "Also create tar.gz archives for exported bundles")]
        tarball: bool,
        #[arg(
            long,
            conflicts_with = "verify",
            help = "Sign each exported bundle's .sha256 manifest with SSHSIG (smart SSH key auto-discovery)"
        )]
        sign: bool,
        #[arg(
            long,
            value_name = "PATH",
            conflicts_with = "verify",
            help = "Explicit SSH signing key path for --sign"
        )]
        sign_key: Option<PathBuf>,
        #[arg(
            long,
            value_name = "DIR",
            help = "Verify an existing exported artifact directory offline (checksums and optional detached signatures)"
        )]
        verify: Option<PathBuf>,
        #[arg(
            long,
            value_name = "PUB_OR_STR",
            conflicts_with = "allowed_signers",
            help = "Verify detached SSHSIG signatures against this OpenSSH public key path or inline key (implies fail-closed)"
        )]
        verify_key: Option<String>,
        #[arg(
            long,
            value_name = "FILE",
            conflicts_with = "verify_key",
            help = "Verify detached SSHSIG signatures against this OpenSSH allowed_signers file (implies fail-closed)"
        )]
        allowed_signers: Option<PathBuf>,
    },
    #[command(
        display_order = 335,
        about = "Restart one or more running services inside an active allocation",
        long_about = "Publish a file-based restart request under the active job's <job>/control/restart/ directory (zero login-node daemon, zero sockets) so the in-allocation supervisor gracefully stops and relaunches the requested service(s). Pass --wait to wait for supervisor acknowledgement, or --remote[=<HOST>] to delegate over ControlMaster SSH.",
        after_help = RESTART_HELP
    )]
    Restart {
        #[arg(
            value_name = "SERVICE",
            help = "One or more service names to restart (omit when using --all)"
        )]
        services: Vec<String>,
        #[arg(long, help = "Restart all services belonging to the tracked job")]
        all: bool,
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked job id to target instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            help = "Wait until the in-allocation supervisor acknowledges that the service(s) were relaunched"
        )]
        wait: bool,
        #[arg(
            long,
            value_name = "DURATION",
            default_value = "30s",
            requires = "wait",
            help = "Maximum time to wait for supervisor restart acknowledgement (requires --wait)"
        )]
        timeout: String,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
    },
    #[command(
        display_order = 340,
        about = "Stop a tracked job but keep its metadata and logs",
        long_about = "Stop a tracked Slurm job (scancel) or local supervisor by explicit job id or by the latest submission recorded for the compose file. Tracked metadata, logs, and runtime state are preserved so `logs`, `status`, `debug`, and `artifacts` keep working afterwards; use `down` to also export artifacts and remove tracked state.",
        after_help = CANCEL_HELP
    )]
    Cancel {
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to stop instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(
            long,
            help = "Request graceful in-allocation shutdown via the job's shared control file so cleanup, artifacts, and stage-out finish before exit"
        )]
        graceful: bool,
        #[arg(
            long,
            value_name = "DURATION",
            requires = "graceful",
            help = "Maximum time to wait for graceful supervisor teardown (requires --graceful; defaults to 30s)"
        )]
        timeout: Option<String>,
        #[arg(
            short = 'y',
            long,
            help = "Confirm without prompting. An explicit --job-id that matches a tracked submission skips the prompt; the prompt appears when targeting the latest tracked job or a job id with no tracked metadata"
        )]
        yes: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "scancel",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the scancel executable"
        )]
        scancel_bin: String,
    },
    #[command(
        display_order = 330,
        about = "Stop a tracked job, export artifacts, and remove tracked state",
        long_about = "Stop a tracked Slurm job (if still active) by compose context or job id, auto-export collected artifacts to slurm.artifacts.export_dir unless --no-export is set, then remove the tracked metadata, logs, and runtime state for that job, and optionally purge its tracked cached image artifacts. Use `cancel` to stop a job while keeping its logs and tracking.",
        after_help = DOWN_HELP
    )]
    Down {
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to tear down instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, help = "Also purge tracked cached image artifacts for this job")]
        purge_cache: bool,
        #[arg(
            long,
            help = "Skip auto-exporting tracked artifacts to slurm.artifacts.export_dir before reaping runtime state"
        )]
        no_export: bool,
        #[arg(
            long,
            help = "Request graceful in-allocation shutdown via the job's shared control file so cleanup and artifact collection finish before auto-export and metadata removal"
        )]
        graceful: bool,
        #[arg(
            long,
            value_name = "DURATION",
            requires = "graceful",
            help = "Maximum time to wait for graceful supervisor teardown (requires --graceful; defaults to 30s)"
        )]
        timeout: Option<String>,
        #[arg(
            short = 'y',
            long,
            help = "Confirm this destructive action without prompting. Required in non-interactive shells whenever logs or tracked metadata will be removed (including with an explicit --job-id)"
        )]
        yes: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "scancel",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the scancel executable"
        )]
        scancel_bin: String,
    },
    #[command(
        display_order = 300,
        about = "Inspect and prune cached image artifacts",
        long_about = "Inspect reusable imported and prepared image artifacts stored under the cache directory, or prune entries that are no longer needed.",
        after_help = CACHE_HELP
    )]
    Cache {
        #[command(subcommand)]
        command: CacheCommands,
    },
    #[command(
        display_order = 320,
        about = "Remove old tracked job directories",
        long_about = "Preview or remove tracked job metadata and runtime directories for the active compose context while keeping recent tracking data available.",
        after_help = CLEAN_HELP
    )]
    Clean {
        #[arg(
            long,
            value_name = "DAYS",
            help = "Remove tracked job directories older than this many days",
            conflicts_with = "all"
        )]
        age: Option<u64>,
        #[arg(
            long,
            help = "Remove all tracked job directories except the latest one",
            conflicts_with = "age"
        )]
        all: bool,
        #[arg(
            long,
            help = "Preview the tracked job cleanup plan without deleting files"
        )]
        dry_run: bool,
        #[arg(long, help = "Also prune orphaned per-job enroot runtime dirs")]
        deep: bool,
        #[arg(
            short = 'y',
            long,
            help = "Confirm this destructive action without prompting"
        )]
        yes: bool,
        #[arg(
            long,
            help = "Include recursive disk-usage totals for tracked job paths"
        )]
        disk_usage: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 302,
        about = "Manage the expiring scratch workspace (hpc-workspace ws_* tools)",
        long_about = "Allocate, inspect, extend, or release the hpc-workspace-managed scratch workspace configured in settings, using the site's ws_find/ws_allocate/ws_extend/ws_release/ws_list tools. Runs the tools locally (on the login node or a dev machine); resolved facts are persisted per profile in .hpc-compose/workspace-state.toml.",
        after_help = WORKSPACE_HELP
    )]
    Workspace {
        #[command(subcommand)]
        command: WorkspaceCommands,
    },
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
pub enum AccessCommand {
    #[command(
        display_order = 261,
        about = "Resolve a tracked artifact bundle and print an rsync line",
        long_about = "Resolve a tracked job's artifact payload directory and print the rsync command to copy it to a laptop, with SSH connection multiplexing so an OTP login node prompts only once. Read-only: it never copies anything, opens a connection, or contacts the scheduler.",
        after_help = PULL_HELP
    )]
    Pull {
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to pull instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            value_name = "DIR",
            help = "Local destination directory shown in the rsync command (default: .)"
        )]
        into: Option<PathBuf>,
        #[arg(
            long,
            help = "Target the exported artifact directory (populated by `artifacts`, including tarballs and .sha256 checksums) instead of the raw job payload"
        )]
        exported: bool,
        #[arg(long = "ssh-host-override", hide = true)]
        ssh_host_override: Option<String>,
        #[arg(long = "ssh-opts-override", hide = true, allow_hyphen_values = true)]
        ssh_opts_override: Option<String>,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        display_order = 325,
        about = "Inspect, open, or close remote ControlMaster SSH sessions",
        long_about = "Manage the local SSH ControlMaster session used by --remote commands without triggering unexpected 2FA/OTP prompts. `remote status` inspects only the local socket (zero network packets); `remote login` establishes an interactive multiplexed session; `remote logout` closes it cleanly.",
        after_help = REMOTE_HELP
    )]
    Remote {
        #[command(subcommand)]
        command: RemoteCommands,
    },
    #[command(
        display_order = 125,
        about = "Open an interactive shell in a Slurm container or alongside a running service",
        long_about = "Launch an interactive srun --pty shell either in a standalone container image (--image) or as an honest sibling srun --jobid=<id> --overlap step alongside a tracked running service (--service, reusing the service's prepared image, mounts, environment, workdir, and compute node without claiming to attach to the live process namespace). Defaults to bash -l.",
        after_help = SHELL_HELP
    )]
    Shell {
        #[arg(
            long,
            value_name = "IMAGE",
            conflicts_with = "service",
            required_unless_present = "service",
            help = "Container image to run interactively in a standalone srun step"
        )]
        image: Option<String>,
        #[arg(
            long,
            value_name = "SERVICE",
            conflicts_with = "image",
            required_unless_present = "image",
            help = "Tracked running service to launch an interactive sibling srun step alongside"
        )]
        service: Option<String>,
        #[arg(
            long,
            value_name = "JOB_ID",
            requires = "service",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to join with --service instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            requires = "service",
            help = "Proceed with shell --service even if the local spec drifted from the submitted job's config snapshot"
        )]
        allow_drift: bool,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(
            value_name = "COMMAND",
            num_args = 0..,
            trailing_var_arg = true,
            allow_hyphen_values = true,
            help = "Optional command to run after --; defaults to bash -l"
        )]
        command: Vec<String>,
        #[arg(long, value_name = "NAME", help = "Settings resource profile to apply")]
        resources: Option<String>,
        #[arg(long, value_name = "TIME", help = "Slurm time limit")]
        time: Option<String>,
        #[arg(long, value_name = "MEM", help = "Slurm memory request")]
        mem: Option<String>,
        #[arg(long, value_name = "N", help = "Slurm CPUs per task")]
        cpus_per_task: Option<u32>,
        #[arg(long, value_name = "N", help = "Slurm GPU count")]
        gpus: Option<u32>,
        #[arg(long, value_name = "PARTITION", help = "Slurm partition")]
        partition: Option<String>,
        #[arg(
            long = "env",
            value_name = "KEY=VALUE",
            help = "Environment variable to pass into the interactive container"
        )]
        env: Vec<String>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "srun",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the srun executable"
        )]
        srun_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "apptainer",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the apptainer executable"
        )]
        apptainer_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "singularity",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the singularity executable"
        )]
        singularity_bin: String,
    },
    #[command(
        display_order = 225,
        about = "Print the SSH tunnel to reach a tracked service from a laptop",
        long_about = "Resolve the SSH port-forward needed to reach a tracked service's TCP/HTTP readiness port from a laptop: the compute node comes from tracked status and the port from the service readiness. Prints the `ssh -L` command (with connection multiplexing so an OTP login node prompts only once), or runs it in the foreground with --open. Read-only; never daemonizes a tunnel.",
        after_help = REACH_HELP
    )]
    Reach {
        #[arg(
            value_name = "SERVICE",
            help = "Service whose readiness port should be forwarded"
        )]
        service: String,
        #[arg(
            long,
            value_name = "JOB_ID",
            help_heading = TARGET_HEADING,
            help = "Tracked Slurm job id to reach instead of the latest recorded submission"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            value_name = "PORT",
            help = "Override the forwarded port; required for services without TCP/HTTP readiness"
        )]
        port: Option<u16>,
        #[arg(
            long,
            value_name = "PORT",
            help = "Laptop-side port for the tunnel (default: same as the forwarded port)",
            long_help = "Laptop-side port to bind with `ssh -L LOCAL:COMPUTE:REMOTE`. Defaults to the forwarded service port; set it when that port is already in use locally. The printed URL uses this local port."
        )]
        local_port: Option<u16>,
        #[arg(
            long,
            help = "Run the port-forward in the foreground (Ctrl-C to stop) instead of printing the command"
        )]
        open: bool,
        #[arg(
            long,
            help = "Print an OpenSSH ~/.ssh/config Host block with ProxyJump instead of an ssh -L command"
        )]
        ssh_config: bool,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
    },
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, ValueEnum)]
pub enum CompletionValueKind {
    Partition,
    Profile,
    Resources,
    Service,
    JobId,
    Bundle,
}

#[derive(Debug, Subcommand)]
pub enum DoctorCommands {
    #[command(
        about = "Generate or diff a best-effort cluster capability profile",
        long_about = "Generate a best-effort cluster capability profile (.hpc-compose/cluster.toml by default; preserves site-maintained policy sections when updating an existing profile unless --replace-policy is passed). Use --out - to print TOML without writing, --diff to compare against the checked-in profile without writing, --check to exit non-zero on capability drift, or --remote[=<HOST>] to probe a login node over ControlMaster SSH.",
        after_help = DOCTOR_HELP
    )]
    ClusterReport {
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long = "out",
            value_name = "PATH",
            help = "Write the cluster profile to this path (default: .hpc-compose/cluster.toml); use '-' to print TOML"
        )]
        out: Option<PathBuf>,
        #[arg(
            long,
            help = "Probe live cluster capabilities and diff against the baseline profile without writing"
        )]
        diff: bool,
        #[arg(
            long,
            help = "Like --diff, but exit non-zero when non-volatile capability drift is detected"
        )]
        check: bool,
        #[arg(
            long,
            value_name = "PATH",
            help = "Baseline cluster profile TOML to compare against for --diff/--check (defaults to active profile's cluster_profile or .hpc-compose/cluster.toml)"
        )]
        against: Option<PathBuf>,
        #[arg(
            long,
            help = "Include volatile fields (generated_at_unix, partitions[].state, shared_cache_paths) in --diff/--check"
        )]
        include_volatile: bool,
        #[arg(
            long,
            help = "Overwrite human-maintained policy sections instead of preserving them when updating an existing cluster profile"
        )]
        replace_policy: bool,
        #[arg(
            long,
            value_name = "HOST",
            num_args = 0..=1,
            require_equals = true,
            default_missing_value = "",
            help_heading = REMOTE_HEADING,
            help = "Probe cluster capabilities on the login node over SSH",
            long_help = "Probe cluster capabilities from the login node over SSH without needing a staged checkout. Requires a matching hpc-compose binary on the login node (does not support --remote-install). With no value, uses the configured login_host; accepts user@host (otherwise HPC_COMPOSE_REMOTE_USER / login_user / ~/.ssh/config)."
        )]
        remote: Option<String>,
    },
    #[command(
        about = "Render or run an MPI smoke probe for one service",
        after_help = DOCTOR_HELP
    )]
    MpiSmoke {
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "SERVICE",
            help = "MPI service to smoke-test; inferred when exactly one MPI service exists"
        )]
        service: Option<String>,
        #[arg(
            long,
            help = "Submit the MPI smoke probe to Slurm; without this, only render/explain it"
        )]
        submit: bool,
        #[arg(
            long,
            value_name = "OUTPUT",
            help = "Write the rendered MPI smoke batch script to this path"
        )]
        script_out: Option<PathBuf>,
        #[arg(
            long,
            value_name = "DURATION",
            default_value = "5m",
            help = "Timeout for a submitted MPI smoke job"
        )]
        timeout: String,
    },
    #[command(
        about = "Render or run MPI and fabric smoke probes for one service",
        after_help = DOCTOR_HELP
    )]
    FabricSmoke {
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "SERVICE",
            help = "MPI service to smoke-test; inferred when exactly one MPI service exists"
        )]
        service: Option<String>,
        #[arg(
            long,
            value_name = "CHECKS",
            help = "Fabric smoke checks: auto, mpi, nccl, ucx, ofi, or a comma-separated list"
        )]
        checks: Option<String>,
        #[arg(
            long,
            help = "Submit the fabric smoke probe to Slurm; without this, only render/explain it"
        )]
        submit: bool,
        #[arg(
            long,
            value_name = "OUTPUT",
            help = "Write the rendered fabric smoke batch script to this path"
        )]
        script_out: Option<PathBuf>,
        #[arg(
            long,
            value_name = "DURATION",
            default_value = "5m",
            help = "Timeout for a submitted fabric smoke job"
        )]
        timeout: String,
    },
    #[command(
        about = "Explain or run one service readiness probe from the current host",
        after_help = DOCTOR_HELP
    )]
    Readiness {
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "SERVICE",
            help = "Service readiness probe to inspect; inferred when exactly one service defines readiness"
        )]
        service: Option<String>,
        #[arg(
            long,
            help = "Run the readiness probe from the current host instead of only explaining it"
        )]
        run: bool,
        #[arg(
            long,
            value_name = "PATH",
            help = "Log file to inspect for readiness.type=log when --run is used"
        )]
        log_file: Option<PathBuf>,
        #[arg(
            long,
            value_name = "DURATION",
            help = "Override the probe timeout for this doctor run only"
        )]
        timeout: Option<String>,
    },
    #[command(
        about = "Dry-run declared slurm.phases log triggers locally against a log file",
        after_help = DOCTOR_HELP
    )]
    Phases {
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "SERVICE",
            help = "Service whose log triggers to dry-run; inferred when only one service defines type: log phase triggers"
        )]
        service: Option<String>,
        #[arg(
            long,
            value_name = "PATH",
            help = "Log file to scan against declared phase triggers"
        )]
        log_file: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
pub enum CacheCommands {
    #[command(
        about = "List cached image artifacts",
        long_about = "List imported and prepared image artifacts already present in a cache directory.",
        after_help = CACHE_LIST_HELP
    )]
    List {
        #[arg(
            long,
            value_name = "CACHE_DIR",
            help = "Cache directory to inspect instead of the default cache path"
        )]
        cache_dir: Option<PathBuf>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        about = "Inspect cache reuse for the current plan",
        long_about = "Show which cached artifacts the current compose plan expects to reuse or rebuild.",
        after_help = CACHE_INSPECT_HELP
    )]
    Inspect {
        #[arg(long, value_name = "SERVICE", help = "Limit the report to one service")]
        service: Option<String>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        about = "Prune cached image artifacts",
        long_about = "Delete cached artifacts by age or delete artifacts that the current compose plan no longer references. In age mode, the active context resolves the cache directory unless --cache-dir is passed.",
        after_help = CACHE_PRUNE_HELP
    )]
    Prune {
        #[arg(
            long,
            value_name = "CACHE_DIR",
            help = "Cache directory to prune directly; in --age mode this overrides active context resolution and skips compose loading"
        )]
        cache_dir: Option<PathBuf>,
        #[arg(
            long,
            value_name = "DAYS",
            help = "Remove cached artifacts older than this many days; without --cache-dir, use the active context cache dir or the default cache path"
        )]
        age: Option<u64>,
        #[arg(
            long,
            help = "Remove cached artifacts that the current compose plan no longer references; requires -f/--file"
        )]
        all_unused: bool,
        #[arg(
            long,
            help = "Preview the cached artifacts that would be pruned without deleting anything"
        )]
        dry_run: bool,
        #[arg(
            short = 'y',
            long,
            help = "Confirm this destructive action without prompting"
        )]
        yes: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        about = "Sign a container image with a detached SSHSIG sidecar",
        long_about = "Create a detached `<image>.sshsig` OpenSSH signature (namespace `hpc-compose:container:v1`) for a `.sqsh` or `.sif` container image so `runtime.verify` can verify it offline.",
        after_help = CACHE_SIGN_HELP
    )]
    Sign {
        #[arg(
            value_name = "IMAGE_PATH",
            help = "Path to the `.sqsh` or `.sif` container image to sign"
        )]
        image: PathBuf,
        #[arg(
            long,
            value_name = "KEY",
            help = "SSH private key (or `.pub` agent handle) to sign with; defaults to auto-discovery"
        )]
        sign_key: Option<PathBuf>,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
}

/// hpc-workspace tool-path overrides shared by every `workspace` subcommand.
#[derive(Debug, clap::Args)]
pub struct WorkspaceToolArgs {
    #[arg(
        long,
        value_name = "PATH",
        default_value = "ws_find",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the ws_find executable"
    )]
    pub ws_find_bin: String,
    #[arg(
        long,
        value_name = "PATH",
        default_value = "ws_allocate",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the ws_allocate executable"
    )]
    pub ws_allocate_bin: String,
    #[arg(
        long,
        value_name = "PATH",
        default_value = "ws_extend",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the ws_extend executable"
    )]
    pub ws_extend_bin: String,
    #[arg(
        long,
        value_name = "PATH",
        default_value = "ws_release",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the ws_release executable"
    )]
    pub ws_release_bin: String,
    #[arg(
        long,
        value_name = "PATH",
        default_value = "ws_list",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the ws_list executable"
    )]
    pub ws_list_bin: String,
}

#[derive(Debug, Subcommand)]
pub enum WorkspaceCommands {
    #[command(
        about = "Show the configured workspace's path and expiry",
        long_about = "Look up the configured workspace with ws_find and ws_list, refresh the persisted workspace state, and print its path, remaining lifetime, and available extensions. Read-only against the workspace tools.",
        after_help = WORKSPACE_STATUS_HELP
    )]
    Status {
        #[command(flatten)]
        tools: WorkspaceToolArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        about = "Allocate the configured workspace if it does not exist",
        long_about = "Idempotently allocate the configured workspace: when ws_find already locates it, report it as already allocated; otherwise run ws_allocate, confirm with ws_find, and record the resolved facts in the workspace state file.",
        after_help = WORKSPACE_ALLOCATE_HELP
    )]
    Allocate {
        #[arg(
            long,
            value_name = "DAYS",
            help = "Workspace duration in days passed to ws_allocate; defaults to the settings duration_days or 30"
        )]
        duration_days: Option<u32>,
        #[command(flatten)]
        tools: WorkspaceToolArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        about = "Extend the configured workspace's lifetime",
        long_about = "Run ws_extend for the configured workspace and refresh the persisted expiry and remaining-extension facts from ws_list.",
        after_help = WORKSPACE_EXTEND_HELP
    )]
    Extend {
        #[arg(
            long,
            value_name = "DAYS",
            help = "Days passed to ws_extend; defaults to the settings duration_days or 30"
        )]
        days: Option<u32>,
        #[command(flatten)]
        tools: WorkspaceToolArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        about = "Release the configured workspace (destructive)",
        long_about = "Run ws_release for the configured workspace after a confirmation prompt. Refuses to release while tracked job records keep cache or runtime state under the workspace path; run `down` or `clean` for those jobs first.",
        after_help = WORKSPACE_RELEASE_HELP
    )]
    Release {
        #[arg(
            short = 'y',
            long,
            help = "Confirm this destructive action without prompting"
        )]
        yes: bool,
        #[command(flatten)]
        tools: WorkspaceToolArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
}

#[derive(Debug, Subcommand)]
pub enum JobsCommands {
    #[command(
        about = "List tracked jobs discovered under the repo tree",
        long_about = "Scan the nearest git repository root, or the current directory when no git root exists, for tracked hpc-compose submissions and list the recorded jobs.",
        after_help = JOBS_HELP
    )]
    List {
        #[arg(
            long,
            help = "Include recursive disk-usage totals for tracked job paths"
        )]
        disk_usage: bool,
        #[arg(
            long,
            help = "Show parent-child lineage edges between resumed, rerun, and derived jobs"
        )]
        lineage: bool,
        #[arg(
            long,
            value_name = "DIR",
            conflicts_with_all = ["remote", "all_profiles"],
            help_heading = TARGET_HEADING,
            help = "Read tracked jobs offline from an unpacked --archive-root directory"
        )]
        archive_root: Option<PathBuf>,
        #[arg(
            long,
            value_name = "N",
            conflicts_with = "all",
            help = "Maximum number of newest jobs to display (default: 20 in text output)"
        )]
        limit: Option<usize>,
        #[arg(
            long,
            conflicts_with = "limit",
            help = "Show all discovered jobs without truncating to the default display limit"
        )]
        all: bool,
        #[arg(long, help = "Show only active (non-terminal) jobs")]
        active: bool,
        #[arg(
            long,
            help = "Query tracked jobs across the local repo and every settings.toml profile that defines login_host"
        )]
        all_profiles: bool,
        #[arg(
            long,
            help = "Batch-probe scheduler state, attention level, freshness, and brief telemetry for listed jobs in a single scheduler/remote round-trip"
        )]
        with_status: bool,
        #[arg(
            long,
            help = "Fail closed with zero network packets when no live SSH ControlMaster socket exists (never triggers 2FA/OTP prompts)"
        )]
        mux_only: bool,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "squeue",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the squeue executable"
        )]
        squeue_bin: String,
        #[arg(
            long,
            value_name = "PATH",
            default_value = "sacct",
            help_heading = TOOL_OVERRIDES_HEADING,
            help = "Path to the sacct executable"
        )]
        sacct_bin: String,
    },
    #[command(
        about = "Export one or more tracked jobs into a publish-safe, --archive-root-replayable bundle",
        long_about = "Export allowlisted job metadata, redacted effective config snapshots, sealed #SBATCH scripts, hardware facts, runtime state, and metrics into a self-contained directory replayable offline via --archive-root. Strictly excludes raw cluster diagnostics, gpu_processes.jsonl, control directories, and .env files, sealing bundle-receipt.json, redaction-report.json, and SHA256SUMS. Pass --verify <DIR> to verify an existing bundle offline.",
        after_help = JOBS_EXPORT_HELP
    )]
    Export {
        #[arg(
            long,
            value_name = "JOB_ID",
            conflicts_with = "jobs",
            help = "Export one tracked job by ID (defaults to the latest tracked run)"
        )]
        job_id: Option<String>,
        #[arg(
            long,
            value_delimiter = ',',
            value_name = "JOB_IDS",
            help = "Export multiple tracked jobs together with consistent node/GPU pseudonyms (comma-separated)"
        )]
        jobs: Vec<String>,
        #[arg(
            long,
            value_name = "DIR",
            help = "Destination directory for the exported publish-safe bundle"
        )]
        out: Option<PathBuf>,
        #[arg(long, help = "Also write <OUT>.tar.gz and <OUT>.tar.gz.sha256")]
        tarball: bool,
        #[arg(
            long,
            help = "Include secret-scrubbed batch and service logs (omitted by default)"
        )]
        include_logs: bool,
        #[arg(
            long,
            help = "Include collected job artifacts when present (omitted by default)"
        )]
        include_artifacts: bool,
        #[arg(
            long,
            help = "Include redacted non-authoritative annotations.jsonl (omitted by default)"
        )]
        include_annotations: bool,
        #[arg(
            long,
            help = "Also write Workflow Run RO-Crate metadata (ro-crate-metadata.json)"
        )]
        ro_crate: bool,
        #[arg(
            long,
            conflicts_with = "verify",
            help = "Also generate and seal an offline zero-CDN report.html inside the bundle before SHA256SUMS"
        )]
        report: bool,
        #[arg(
            long,
            conflicts_with = "verify",
            help = "Also generate and seal a Shields-style offline SVG summary badge (badge.svg) inside the bundle before SHA256SUMS"
        )]
        badge: bool,
        #[arg(
            long,
            conflicts_with = "verify",
            help = "Sign SHA256SUMS (and tarball .sha256 when --tarball is set) with SSHSIG (smart SSH key auto-discovery)"
        )]
        sign: bool,
        #[arg(
            long,
            value_name = "PATH",
            conflicts_with = "verify",
            help = "Explicit SSH signing key path for --sign"
        )]
        sign_key: Option<PathBuf>,
        #[arg(
            long,
            value_name = "DIR_OR_TARBALL",
            help = "Verify an existing exported bundle directory or .tar.gz tarball offline (checksums, receipt digests, --archive-root replay, and signatures)"
        )]
        verify: Option<PathBuf>,
        #[arg(
            long,
            value_name = "PUB_OR_STR",
            conflicts_with = "allowed_signers",
            help = "Verify detached SSHSIG signatures against this OpenSSH public key path or inline key (implies fail-closed)"
        )]
        verify_key: Option<String>,
        #[arg(
            long,
            value_name = "FILE",
            conflicts_with = "verify_key",
            help = "Verify detached SSHSIG signatures against this OpenSSH allowed_signers file (implies fail-closed)"
        )]
        allowed_signers: Option<PathBuf>,
        #[arg(
            long,
            value_name = "DIR",
            help = "Read source job records from an existing --archive-root directory"
        )]
        archive_root: Option<PathBuf>,
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        about = "Show local experiment trends and sparklines across recent runs",
        long_about = "Summarize the most recent tracked runs for the active compose context (or an unpacked --archive-root directory) in chronological order with Unicode/ASCII sparklines, git commit SHAs, config changes vs. the previous run, GPU/CPU telemetry, and application metrics (`slurm.extract` / `$HPC_COMPOSE_APP_METRICS_FILE`). Strictly local and read-only: never contacts Slurm or SSH.",
        after_help = JOBS_TRENDS_HELP
    )]
    Trends {
        #[arg(
            long,
            value_name = "N",
            default_value_t = 12,
            help = "Maximum number of most recent runs to display (1..=200, oldest -> newest)"
        )]
        limit: usize,
        #[arg(
            long = "metric",
            value_name = "NAME",
            help = "Application metric name to include (repeat for multiple; defaults to top 4 observed metrics)"
        )]
        metrics: Vec<String>,
        #[arg(
            long,
            help = "Include one-off `run` and `notebook` submissions alongside main compose runs"
        )]
        all_kinds: bool,
        #[arg(
            long,
            value_name = "DURATION|DATE",
            help = "Only include runs submitted within this period (e.g. 30d, 2w, 2026-12-01)"
        )]
        since: Option<String>,
        #[arg(
            long,
            help = "Print period totals (runs, allocated vs used GPU-hours, measured GPU energy with coverage)"
        )]
        totals: bool,
        #[arg(
            long,
            value_name = "DIR",
            help_heading = TARGET_HEADING,
            help = "Read tracked runs offline from an unpacked --archive-root directory"
        )]
        archive_root: Option<PathBuf>,
        #[arg(
            long,
            value_enum,
            value_name = "FORMAT",
            help_heading = OUTPUT_HEADING,
            help = "Output format (text, json, csv, or markdown)"
        )]
        format: Option<CsvOutputFormat>,
    },
}

#[derive(Debug, Subcommand)]
pub enum RemoteCommands {
    #[command(
        about = "Check local SSH ControlMaster session state with zero network packets",
        long_about = "Inspect the local SSH ControlMaster socket for the active profile, explicit --remote host, or all configured profiles in settings.toml. Runs only local `ssh -O check` and socket metadata inspection so an expired 2FA/OTP session never touches sshd.",
        after_help = REMOTE_HELP
    )]
    Status {
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(
            long,
            help = "Check ControlMaster session status for every profile in settings.toml that defines login_host"
        )]
        all_profiles: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        about = "Open or reuse an interactive SSH ControlMaster session (1 OTP prompt)",
        long_about = "Remove any stale non-responding control socket and establish a background ControlMaster SSH session (`ssh -MNf`) interactively so subsequent --remote commands reuse one 2FA/OTP authentication.",
        after_help = REMOTE_HELP
    )]
    Login {
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    #[command(
        about = "Close an active SSH ControlMaster session cleanly",
        long_about = "Send `ssh -O exit` to the local ControlMaster socket for the active profile, explicit --remote host, or all configured profiles in settings.toml.",
        after_help = REMOTE_HELP
    )]
    Logout {
        #[command(flatten)]
        remote: RemoteArgs,
        #[arg(
            long,
            help = "Close active ControlMaster sessions for every profile in settings.toml that defines login_host"
        )]
        all_profiles: bool,
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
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
