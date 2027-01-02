//! Submission and interactive launch CLI command definitions (`up`, `test`,
//! `dev`, `alloc`, `run`, `notebook`).

use std::path::PathBuf;

use clap::Subcommand;

use super::super::help::*;
use super::super::{
    HoldOnExit, NotebookKindArg, OutputFormat, RemoteInstallMode, RuntimeBackendArg,
    TerminalNotificationMode, WatchMode,
};
use super::LineageRelationArg;
use super::shared_args::{
    EphemeralResourceArgs, LAUNCH_HEADING, OUTPUT_HEADING, REMOTE_HEADING, RuntimeLaunchArgs,
    SlurmQueryBinArgs, SlurmSubmitBinArgs, TOOL_OVERRIDES_HEADING, WATCH_HEADING,
};

/// Subcommands under `hpc-compose notebook`.
#[derive(Debug, Subcommand)]
pub enum NotebookCommands {
    /// Promote a tracked notebook session into a batch compose spec.
    #[command(
        about = "Promote a tracked notebook session into a batch compose spec",
        long_about = "Read a tracked notebook session record and write a static compose YAML spec that runs the notebook through Papermill. This is an authoring-only command: it does not contact Slurm, run preflight or prepare, or execute Papermill."
    )]
    Promote {
        /// Path to the `.ipynb` notebook to execute in batch.
        #[arg(value_name = "NOTEBOOK.ipynb", help = "Notebook to execute in batch")]
        notebook: PathBuf,
        /// Tracked notebook record path to read.
        #[arg(
            long,
            value_name = "PATH",
            help = "Tracked notebook record to read; defaults to .hpc-compose/latest-notebook.json"
        )]
        record: Option<PathBuf>,
        /// Output compose YAML path.
        #[arg(
            long,
            value_name = "PATH",
            help = "Compose YAML output path; defaults to <notebook-stem>.promoted.yaml"
        )]
        output: Option<PathBuf>,
        /// Overwrite the output compose file if it already exists.
        #[arg(long, help = "Overwrite the output file if it already exists")]
        force: bool,
        /// Container image override when the record has no recoverable image.
        #[arg(
            long,
            value_name = "IMAGE",
            help = "Container image to use when the tracked record has no recoverable image"
        )]
        image: Option<String>,
        /// Additional runtime bind mounts (`HOST:CONTAINER`).
        #[arg(
            long = "volume",
            value_name = "HOST:CONTAINER",
            help = "Additional runtime mount to include in the promoted service"
        )]
        volumes: Vec<String>,
        /// Container working directory.
        #[arg(long, value_name = "PATH", help = "Container working directory")]
        working_dir: Option<String>,
        /// Path to a `requirements.txt` installed during preparation.
        #[arg(
            long,
            value_name = "PATH",
            help = "requirements.txt to mount and install during services.<svc>.prepare"
        )]
        requirements: Option<PathBuf>,
        /// Additional `services.<svc>.prepare.commands` entries.
        #[arg(
            long = "prepare-command",
            value_name = "CMD",
            help = "Additional services.<svc>.prepare.commands entry; may be passed multiple times"
        )]
        prepare_commands: Vec<String>,
        /// Papermill parameters exposed via `${NAME:-DEFAULT}`.
        #[arg(
            long = "param",
            value_name = "NAME=DEFAULT",
            help = "Papermill parameter exposed via ${NAME:-DEFAULT}; may be passed multiple times"
        )]
        params: Vec<String>,
    },
}

/// Arguments for `hpc-compose up`.
#[derive(Debug, clap::Args)]
#[command(group = clap::ArgGroup::new("up_output_mode").args(["detach", "dry_run"]).multiple(true))]
pub struct UpArgs {
    /// Stream raw image-prepare tool output live instead of summarized phase lines.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Stream raw image-prepare tool output instead of summarized phase lines",
        long_help = "Stream the raw image-prepare tool output (enroot/apptainer) live instead of summarized phase lines. With --remote this enables verbose prepare on the login node, where a local HPC_COMPOSE_PREPARE_VERBOSE would not reach."
    )]
    pub prepare_verbose: bool,
    /// Destination path for the rendered launcher script.
    #[arg(
        long,
        value_name = "OUTPUT",
        help_heading = LAUNCH_HEADING,
        help = "Write the rendered launcher script to this path before submission or local launch"
    )]
    pub script_out: Option<PathBuf>,
    /// Profiler/launcher wrapper specs (`[SERVICE=]ARGV`).
    #[arg(
        long,
        value_name = "[SERVICE=]ARGV",
        help_heading = LAUNCH_HEADING,
        help = "Wrap all services or one SERVICE with a profiler/launcher argv (repeatable)"
    )]
    pub wrap: Vec<String>,
    /// Launch the plan locally on this Linux host instead of submitting to Slurm.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Launch the plan locally on this Linux host instead of submitting it to Slurm",
        conflicts_with_all = ["sbatch_bin", "srun_bin", "squeue_bin", "sacct_bin"]
    )]
    pub local: bool,
    /// Allow submission even when resume config drift is detected.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Allow submission even when resume config drift is detected"
    )]
    pub allow_resume_changes: bool,
    /// Print the resume config diff and exit without preparing or submitting.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Print the resume config diff and exit without preparing or submitting"
    )]
    pub resume_diff_only: bool,
    /// Preview static findings, allocation summary, and script without submitting.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Preview static findings, the allocation summary, and the submission script without submitting",
        long_help = "Report static findings and the allocation summary, then render an owner-only submission-script preview without host probes, preparation, SSH, Slurm, launch, or tracking. The preview is written next to the compose file as hpc-compose.sbatch unless --script-out is set."
    )]
    pub dry_run: bool,
    /// Submit or launch and return immediately without watching logs.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Submit or launch and return without watching logs"
    )]
    pub detach: bool,
    /// Wait in the queue view until the job starts running, then open watch.
    #[arg(
        long,
        conflicts_with_all = ["detach", "dry_run", "local"],
        help_heading = WATCH_HEADING,
        help = "Wait in the queue view until the job reaches RUNNING, then open the watch view"
    )]
    pub watch_queue: bool,
    /// Duration threshold before warning on long `PENDING` queue waits.
    #[arg(
        long,
        value_name = "DURATION",
        requires = "watch_queue",
        help_heading = WATCH_HEADING,
        help = "Warn when --watch-queue stays PENDING longer than this (default 10m; 0 disables)"
    )]
    pub queue_warn_after: Option<String>,
    /// Watch output mode (`auto`, `tui`, or `line`).
    #[arg(
        long,
        value_enum,
        value_name = "MODE",
        default_value = "auto",
        help_heading = WATCH_HEADING,
        help = "Watch output mode; use line to avoid alternate-screen controls for recording, piping, or assistive tools"
    )]
    pub watch_mode: WatchMode,
    /// Policy for keeping the watch UI open after terminal states.
    #[arg(
        long,
        value_enum,
        value_name = "WHEN",
        default_value = "failure",
        help_heading = WATCH_HEADING,
        help = "Keep the watch UI open after terminal states"
    )]
    pub hold_on_exit: HoldOnExit,
    /// Terminal notification mode for job transitions.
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
    pub notify: Option<TerminalNotificationMode>,
    /// Suppress printing the run receipt after reaching a terminal state.
    #[arg(
        long,
        help_heading = WATCH_HEADING,
        help = "Do not print the run receipt after a watched run reaches a terminal state"
    )]
    pub no_receipt: bool,
    /// Output format for `--detach` or `--dry-run`.
    #[arg(
        long,
        value_enum,
        value_name = "FORMAT",
        requires = "up_output_mode",
        help_heading = OUTPUT_HEADING,
        help = "Output format for --detach or --dry-run"
    )]
    pub format: Option<OutputFormat>,
    /// Include readiness-derived service endpoints and next commands in JSON output.
    #[arg(
        long,
        help_heading = OUTPUT_HEADING,
        help = "Include service endpoints and next commands in --detach/--dry-run JSON",
        long_help = "Include readiness-derived service endpoints (host/port/url) and suggested next commands in the JSON output (with --detach or --dry-run)."
    )]
    pub print_endpoints: bool,
    /// Runtime metrics sampling interval override in seconds.
    #[arg(
        long,
        value_name = "SECONDS",
        conflicts_with = "no_metrics",
        help_heading = LAUNCH_HEADING,
        help = "Enable metrics sampling at this interval for this run",
        long_help = "Enable runtime metrics sampling and override slurm.metrics.interval for this run."
    )]
    pub metrics_interval: Option<u64>,
    /// Disable runtime metrics sampling for this run.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Disable runtime metrics sampling for this run"
    )]
    pub no_metrics: bool,
    /// Predecessor job id for recording explicit parent-child lineage.
    #[arg(
        long,
        value_name = "JOB_ID",
        help_heading = LAUNCH_HEADING,
        help = "Record parent-child lineage linking this submission to a previous job id"
    )]
    pub parent_job: Option<String>,
    /// Lineage relation kind linking this submission to `--parent-job`.
    #[arg(
        long,
        value_enum,
        value_name = "RELATION",
        requires = "parent_job",
        default_value = "rerun",
        help_heading = LAUNCH_HEADING,
        help = "Lineage relation to --parent-job (resume, rerun, or derived)"
    )]
    pub relation: LineageRelationArg,
    /// Skip interactive confirmation prompts.
    #[arg(
        short = 'y',
        long,
        help_heading = REMOTE_HEADING,
        help = "Skip interactive confirmation prompts (e.g. --remote sync deletions on the login node)"
    )]
    pub yes: bool,
    /// Delegate submission to a login node over SSH.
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
    pub remote: Option<String>,
    /// Remote binary bootstrap/upgrade policy for `--remote`.
    #[arg(
        long,
        value_enum,
        value_name = "MODE",
        default_value = "auto",
        help_heading = REMOTE_HEADING,
        help = "With --remote, install or upgrade hpc-compose on the login node first",
        long_help = "With --remote, bootstrap/upgrade hpc-compose on the login node before delegating: auto installs the matching release version (v<local>) when it is missing or older than the local version (or latest for dirty dev builds), force always reinstalls, never only probes and errors (override with HPC_COMPOSE_REMOTE_INSTALL)."
    )]
    pub remote_install: RemoteInstallMode,
    /// Common prepare, preflight, and container binary launch options.
    #[command(flatten)]
    pub launch: RuntimeLaunchArgs,
    /// Slurm submission executable overrides (`sbatch`, `srun`).
    #[command(flatten)]
    pub submit_bins: SlurmSubmitBinArgs,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Arguments for `hpc-compose test`.
#[derive(Debug, clap::Args)]
pub struct TestArgs {
    /// Run the smoke test through the local Linux supervisor.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Run the smoke test through the local Linux supervisor"
    )]
    pub local: bool,
    /// Submit the smoke test to Slurm.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Submit the smoke test to Slurm"
    )]
    pub submit: bool,
    /// Delegate `test --submit` to the local Slurm dev-cluster container.
    #[arg(
        long,
        requires = "submit",
        help_heading = LAUNCH_HEADING,
        help = "Run test --submit inside the checked-in local Slurm dev-cluster container"
    )]
    pub dev_cluster: bool,
    /// Submit a synthetic preemption drill and evaluate resume assertions.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Submit a synthetic preemption drill and evaluate resume assertions",
        long_help = "Submit a synthetic preemption drill: signal, requeue, observe attempt 2, and evaluate resume assertions."
    )]
    pub preemption: bool,
    /// Walltime override for `--submit` and `--preemption` smoke tests.
    #[arg(
        long,
        value_name = "TIME",
        default_value = "00:01:00",
        help_heading = LAUNCH_HEADING,
        help = "Walltime override for --submit and --preemption smoke tests"
    )]
    pub time: String,
    /// Profiler/launcher wrapper specs (`[SERVICE=]ARGV`).
    #[arg(
        long,
        value_name = "[SERVICE=]ARGV",
        help_heading = LAUNCH_HEADING,
        help = "Wrap all services or one SERVICE with a profiler/launcher argv (repeatable)"
    )]
    pub wrap: Vec<String>,
    /// Maximum time to wait for the smoke test to reach a terminal result.
    #[arg(
        long,
        value_name = "DURATION",
        default_value = "180s",
        help_heading = LAUNCH_HEADING,
        help = "Maximum time to wait for the smoke test to reach a terminal result"
    )]
    pub timeout: String,
    /// Grace period between synthetic preemption signal and requeue.
    #[arg(
        long,
        value_name = "DURATION",
        help_heading = LAUNCH_HEADING,
        help = "Grace period between the synthetic preemption signal and requeue",
        long_help = "Checkpoint grace period between the synthetic preemption signal and requeue (default: 10s; only valid with --preemption)."
    )]
    pub preemption_grace: Option<String>,
    /// Write the rendered launcher script to this path.
    #[arg(
        long,
        value_name = "OUTPUT",
        help_heading = LAUNCH_HEADING,
        help = "Write the rendered launcher script to this path"
    )]
    pub script_out: Option<PathBuf>,
    /// Output format selector.
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    /// Common prepare, preflight, and container binary launch options.
    #[command(flatten)]
    pub launch: RuntimeLaunchArgs,
    /// Slurm submission executable overrides (`sbatch`, `srun`).
    #[command(flatten)]
    pub submit_bins: SlurmSubmitBinArgs,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
    /// Path to the `scontrol` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the scontrol executable (default: scontrol)"
    )]
    pub scontrol_bin: Option<String>,
    /// Path to the `scancel` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the scancel executable (default: scancel)"
    )]
    pub scancel_bin: Option<String>,
}

/// Arguments for `hpc-compose dev`.
#[derive(Debug, clap::Args)]
pub struct DevArgs {
    /// Additional source directories watched for hot-reload restarts.
    #[arg(
        long = "watch-paths",
        alias = "watch-path",
        value_name = "PATH",
        help = "Additional source directory to watch; restarts all services when it changes"
    )]
    pub watch_paths: Vec<PathBuf>,
    /// Debounce window in milliseconds before requesting a service restart.
    #[arg(
        long,
        value_name = "MILLISECONDS",
        default_value_t = 300,
        help = "Debounce file changes before requesting a restart"
    )]
    pub debounce_ms: u64,
    /// Leave the local supervisor running when `dev` exits.
    #[arg(long, help = "Leave the local supervisor running when dev exits")]
    pub keep_running: bool,
    /// Write the rendered local launcher script to this path.
    #[arg(
        long,
        value_name = "OUTPUT",
        help = "Write the rendered local launcher script to this path"
    )]
    pub script_out: Option<PathBuf>,
    /// Open the live watch TUI while file-watching restarts services.
    #[arg(
        long,
        help = "Open the live watch TUI while file-watching restarts services in the background"
    )]
    pub tui: bool,
    /// Common prepare, preflight, and container binary launch options.
    #[command(flatten)]
    pub launch: RuntimeLaunchArgs,
}

/// Arguments for `hpc-compose alloc`.
#[derive(Debug, Default, clap::Args)]
pub struct AllocArgs {
    /// Optional command argv to execute inside the Slurm allocation.
    #[arg(
        value_name = "COMMAND",
        num_args = 0..,
        trailing_var_arg = true,
        allow_hyphen_values = true,
        help = "Optional command to run inside the allocation after --; defaults to $SHELL -l"
    )]
    pub command: Vec<String>,
    /// Common prepare, preflight, and container binary launch options.
    #[command(flatten)]
    pub launch: RuntimeLaunchArgs,
    /// Path to the `salloc` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the salloc executable (default: salloc)"
    )]
    pub salloc_bin: Option<String>,
    /// Path to the `srun` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the srun executable (default: srun)"
    )]
    pub srun_bin: Option<String>,
    /// Path to the `scontrol` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the scontrol executable (default: scontrol)"
    )]
    pub scontrol_bin: Option<String>,
}

/// Arguments for `hpc-compose run`.
#[derive(Debug, Default, clap::Args)]
pub struct RunArgs {
    /// Service name plus command in service mode, or command argv in `--image` mode.
    #[arg(
        value_name = "ARGS",
        required = true,
        num_args = 1..,
        trailing_var_arg = true,
        allow_hyphen_values = true,
        help = "Service plus command in service mode, or command argv in --image mode"
    )]
    pub args: Vec<String>,
    /// Profiler/launcher wrapper specs (`[SERVICE=]ARGV`).
    #[arg(
        long,
        value_name = "[SERVICE=]ARGV",
        help = "Wrap the launched command with a profiler/launcher argv (repeatable)"
    )]
    pub wrap: Vec<String>,
    /// Container image for ephemeral `--image` mode.
    #[arg(
        long,
        value_name = "IMAGE",
        help = "Container image for ephemeral image mode"
    )]
    pub image: Option<String>,
    /// Ephemeral Slurm allocation resource overrides.
    #[command(flatten)]
    pub resources: EphemeralResourceArgs,
    /// Read-only dataset directory bound into the container in `--image` mode.
    #[arg(
        long,
        value_name = "PATH",
        help = "Shared-FS dataset path to bind read-only and expose as HPC_COMPOSE_DATASET_DIR (image mode only)"
    )]
    pub dataset: Option<PathBuf>,
    /// Output directory exported for artifacts in `--image` mode.
    #[arg(
        long,
        value_name = "DIR",
        help = "Directory to export job artifacts into; exposed in-job as HPC_COMPOSE_OUTPUT_DIR (image mode only)"
    )]
    pub output: Option<PathBuf>,
    /// Run the ephemeral image locally through the Linux launcher.
    #[arg(
        long,
        help = "Run the ephemeral image locally through the local Linux launcher"
    )]
    pub local: bool,
    /// Write the rendered launcher script to this path before submission.
    #[arg(
        long,
        value_name = "OUTPUT",
        help = "Write the rendered launcher script to this path before submission"
    )]
    pub script_out: Option<PathBuf>,
    /// Watch output mode override.
    #[arg(
        long,
        value_enum,
        value_name = "MODE",
        help_heading = WATCH_HEADING,
        help = "Watch output mode; run defaults to line so command output stays in the terminal scrollback (auto when only --hold-on-exit is given)"
    )]
    pub watch_mode: Option<WatchMode>,
    /// Hold-on-exit policy for the watch UI.
    #[arg(
        long,
        value_enum,
        value_name = "WHEN",
        help_heading = WATCH_HEADING,
        help = "Keep the watch UI open after terminal states (default: failure); without --watch-mode this selects auto"
    )]
    pub hold_on_exit: Option<HoldOnExit>,
    /// Common prepare, preflight, and container binary launch options.
    #[command(flatten)]
    pub launch: RuntimeLaunchArgs,
    /// Slurm submission executable overrides (`sbatch`, `srun`).
    #[command(flatten)]
    pub submit_bins: SlurmSubmitBinArgs,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Arguments for `hpc-compose notebook`.
#[derive(Debug, clap::Args)]
pub struct NotebookArgs {
    /// Optional `notebook` subcommand (such as `promote`).
    #[command(subcommand)]
    pub command: Option<NotebookCommands>,
    /// Interactive server preset (`jupyter`, `marimo`, `rstudio`, or `vscode`).
    #[arg(
        long,
        value_enum,
        default_value_t = NotebookKindArg::Jupyter,
        value_name = "KIND",
        help = "Interactive server preset (jupyter, marimo, rstudio, or vscode)"
    )]
    pub kind: NotebookKindArg,
    /// Runtime backend for the notebook service.
    #[arg(
        long,
        value_enum,
        default_value_t = RuntimeBackendArg::Pyxis,
        value_name = "BACKEND",
        help = "Runtime backend for the notebook service (use host to run without a container image)"
    )]
    pub backend: RuntimeBackendArg,
    /// Container image override for the notebook server.
    #[arg(
        long,
        value_name = "IMAGE",
        help = "Container image override (required for --kind vscode, and for --kind marimo unless --backend host)"
    )]
    pub image: Option<String>,
    /// Server HTTP port override.
    #[arg(
        long,
        value_name = "PORT",
        help = "Server HTTP port override (defaults: jupyter=8888, marimo=2718, rstudio=8787; ignored for --kind vscode)"
    )]
    pub port: Option<u16>,
    /// Server authentication token or password.
    #[arg(
        long,
        value_name = "TOKEN",
        help = "Server auth token/password (Jupyter token, Marimo token password, or RStudio PASSWORD; random when omitted)"
    )]
    pub token: Option<String>,
    /// Additional `HOST:CONTAINER` bind mounts.
    #[arg(
        long = "volume",
        value_name = "HOST:CONTAINER",
        help = "Additional host:container mount; may be passed multiple times"
    )]
    pub volumes: Vec<String>,
    /// Container working directory.
    #[arg(long, value_name = "PATH", help = "Container working directory")]
    pub working_dir: Option<String>,
    /// VS Code tunnel name (`--kind vscode`).
    #[arg(
        long,
        value_name = "NAME",
        default_value = "hpc-compose",
        help = "VS Code tunnel name"
    )]
    pub tunnel_name: String,
    /// Maximum duration to wait for notebook readiness.
    #[arg(
        long,
        value_name = "DURATION",
        default_value = "10m",
        help = "Give up waiting for the notebook to become ready after this duration"
    )]
    pub timeout: String,
    /// Stream service logs after readiness instead of detaching.
    #[arg(
        long,
        help = "Stream service logs after readiness instead of detaching"
    )]
    pub follow: bool,
    /// Render the launcher script without submitting.
    #[arg(long, help = "Render the launcher script without submitting")]
    pub dry_run: bool,
    /// Extra argv forwarded to the server command after `--`.
    #[arg(
        value_name = "ARGS",
        num_args = 0..,
        trailing_var_arg = true,
        allow_hyphen_values = true,
        help = "Extra argv forwarded to the server command after --"
    )]
    pub args: Vec<String>,
    /// Ephemeral Slurm allocation resource overrides.
    #[command(flatten)]
    pub resources: EphemeralResourceArgs,
    /// Run on the current Linux host through the local launcher.
    #[arg(
        long,
        help = "Run on the current Linux host through the local launcher"
    )]
    pub local: bool,
    /// Write the rendered launcher script to this path.
    #[arg(
        long,
        value_name = "OUTPUT",
        help = "Write the rendered launcher script to this path"
    )]
    pub script_out: Option<PathBuf>,
    /// Output format selector.
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    /// Common prepare, preflight, and container binary launch options.
    #[command(flatten)]
    pub launch: RuntimeLaunchArgs,
    /// Slurm submission executable overrides (`sbatch`, `srun`).
    #[command(flatten)]
    pub submit_bins: SlurmSubmitBinArgs,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Submission-family top-level commands (`up`, `test`, `dev`, `alloc`, `run`,
/// `notebook`).
#[derive(Debug, Subcommand)]
pub enum SubmissionCommand {
    /// Submit, watch, and stream logs in one command.
    #[command(
        display_order = 110,
        about = "Submit, watch, and stream logs in one command",
        long_about = "Run the normal end-to-end workflow: static spec checks, optional host and cluster preflight, image preparation, script rendering, sbatch submission or local launch, and immediate live watching with log streaming and exit-code propagation. Static findings remain visible with --dry-run or --no-preflight.",
        after_help = UP_HELP
    )]
    Up(Box<UpArgs>),
    /// Smoke-test a compose spec end to end.
    #[command(
        name = "test",
        display_order = 113,
        about = "Smoke-test a compose spec end to end",
        long_about = "Validate, prepare, render, launch, and evaluate a finite compose smoke test. Choose --local for the local Pyxis/Enroot or Apptainer supervisor, --submit for a short Slurm submission, or --submit --dev-cluster to delegate the submission to the checked-in local Slurm dev cluster.",
        after_help = TEST_HELP
    )]
    Test(Box<TestArgs>),
    /// Run a local hot-reload development loop.
    #[command(
        display_order = 114,
        about = "Run a local hot-reload development loop",
        long_about = "Launch the compose spec with the local Linux supervisor, watch bind-mounted source directories, and request targeted service restarts when files change.",
        after_help = DEV_HELP
    )]
    Dev(Box<DevArgs>),
    /// Open an interactive Slurm allocation for iterative service runs.
    #[command(
        display_order = 115,
        about = "Open an interactive Slurm allocation for iterative service runs",
        long_about = "Request one Slurm allocation using the compose file's top-level slurm settings, prepare images, export HPC_COMPOSE_* allocation metadata, and open a login shell or run the command after --.",
        after_help = ALLOC_HELP
    )]
    Alloc(Box<AllocArgs>),
    /// Run a one-off command in one service or ephemeral image environment.
    #[command(
        display_order = 120,
        about = "Run a one-off command in one service environment",
        long_about = "Submit a fresh one-off job using either one service's image, environment, mounts, working directory, and prepare rules, or an ephemeral image supplied with --image. Service mode uses: hpc-compose run [-f compose.yaml] SERVICE -- CMD, and the -- separator is required so hpc-compose flags are never mistaken for command arguments. Image mode uses: hpc-compose run --image IMAGE [resources] -- CMD.",
        after_help = RUN_HELP
    )]
    Run(Box<RunArgs>),
    /// Launch a tracked JupyterLab, Marimo, RStudio, or VS Code server.
    #[command(
        display_order = 126,
        about = "Launch a tracked JupyterLab, Marimo, RStudio, or VS Code server",
        long_about = "Submit a long-running, tracked interactive server (JupyterLab, Marimo, RStudio Server, or VS Code `code tunnel`) as a single-service Slurm job, wait for it to become ready, and print the connection URL. Use --local to run on the current host through the local supervisor, or --backend host to launch without a container image. Manage the session with `hpc-compose status` and stop it with `hpc-compose cancel`.",
        after_help = NOTEBOOK_HELP
    )]
    Notebook(Box<NotebookArgs>),
}
