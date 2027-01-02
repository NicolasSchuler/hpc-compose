//! Lifecycle, artifact export, cache, cleanup, and workspace CLI command
//! definitions (`artifacts`, `restart`, `cancel`, `down`, `cache`, `clean`,
//! `workspace`).

use std::path::PathBuf;

use clap::Subcommand;

use super::super::OutputFormat;
use super::super::help::*;
use super::shared_args::{
    ArtifactSigningArgs, OUTPUT_HEADING, RemoteArgs, SlurmQueryBinArgs, TARGET_HEADING,
    TOOL_OVERRIDES_HEADING, WorkspaceToolArgs,
};

/// Arguments for `hpc-compose artifacts`.
#[derive(Debug, Default, clap::Args)]
pub struct ArtifactsArgs {
    #[arg(
        long,
        value_name = "JOB_ID",
        help_heading = TARGET_HEADING,
        help = "Tracked Slurm job id to export instead of the latest recorded submission"
    )]
    pub job_id: Option<String>,
    #[command(flatten)]
    pub remote: RemoteArgs,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[arg(
        long = "bundle",
        value_name = "NAME",
        help = "Artifact bundle name to export; may be passed multiple times"
    )]
    pub bundles: Vec<String>,
    #[arg(long, help = "Also create tar.gz archives for exported bundles")]
    pub tarball: bool,
    #[command(flatten)]
    pub signing: ArtifactSigningArgs,
    #[arg(
        long,
        value_name = "DIR",
        help = "Verify an existing exported artifact directory offline (checksums and optional detached signatures)"
    )]
    pub verify: Option<PathBuf>,
}

/// Arguments for `hpc-compose restart`.
#[derive(Debug, clap::Args)]
pub struct RestartArgs {
    #[arg(
        value_name = "SERVICE",
        help = "One or more service names to restart (omit when using --all)"
    )]
    pub services: Vec<String>,
    #[arg(long, help = "Restart all services belonging to the tracked job")]
    pub all: bool,
    #[arg(
        long,
        value_name = "JOB_ID",
        help_heading = TARGET_HEADING,
        help = "Tracked job id to target instead of the latest recorded submission"
    )]
    pub job_id: Option<String>,
    #[arg(
        long,
        help = "Wait until the in-allocation supervisor acknowledges that the service(s) were relaunched"
    )]
    pub wait: bool,
    #[arg(
        long,
        value_name = "DURATION",
        default_value = "30s",
        requires = "wait",
        help = "Maximum time to wait for supervisor restart acknowledgement (requires --wait)"
    )]
    pub timeout: String,
    #[command(flatten)]
    pub remote: RemoteArgs,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Arguments for `hpc-compose cancel`.
#[derive(Debug, Default, clap::Args)]
pub struct CancelArgs {
    #[arg(
        long,
        value_name = "JOB_ID",
        help_heading = TARGET_HEADING,
        help = "Tracked Slurm job id to stop instead of the latest recorded submission"
    )]
    pub job_id: Option<String>,
    #[command(flatten)]
    pub remote: RemoteArgs,
    #[arg(
        long,
        help = "Request graceful in-allocation shutdown via the job's shared control file so cleanup, artifacts, and stage-out finish before exit"
    )]
    pub graceful: bool,
    #[arg(
        long,
        value_name = "DURATION",
        requires = "graceful",
        help = "Maximum time to wait for graceful supervisor teardown (requires --graceful; defaults to 30s)"
    )]
    pub timeout: Option<String>,
    #[arg(
        short = 'y',
        long,
        help = "Confirm without prompting. An explicit --job-id that matches a tracked submission skips the prompt; the prompt appears when targeting the latest tracked job or a job id with no tracked metadata"
    )]
    pub yes: bool,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the scancel executable (default: scancel)"
    )]
    pub scancel_bin: Option<String>,
}

/// Arguments for `hpc-compose down`.
#[derive(Debug, Default, clap::Args)]
pub struct DownArgs {
    #[arg(
        long,
        value_name = "JOB_ID",
        help_heading = TARGET_HEADING,
        help = "Tracked Slurm job id to tear down instead of the latest recorded submission"
    )]
    pub job_id: Option<String>,
    #[command(flatten)]
    pub remote: RemoteArgs,
    #[arg(long, help = "Also purge tracked cached image artifacts for this job")]
    pub purge_cache: bool,
    #[arg(
        long,
        help = "Skip auto-exporting tracked artifacts to slurm.artifacts.export_dir before reaping runtime state"
    )]
    pub no_export: bool,
    #[arg(
        long,
        help = "Request graceful in-allocation shutdown via the job's shared control file so cleanup and artifact collection finish before auto-export and metadata removal"
    )]
    pub graceful: bool,
    #[arg(
        long,
        value_name = "DURATION",
        requires = "graceful",
        help = "Maximum time to wait for graceful supervisor teardown (requires --graceful; defaults to 30s)"
    )]
    pub timeout: Option<String>,
    #[arg(
        short = 'y',
        long,
        help = "Confirm this destructive action without prompting. Required in non-interactive shells whenever logs or tracked metadata will be removed (including with an explicit --job-id)"
    )]
    pub yes: bool,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the scancel executable (default: scancel)"
    )]
    pub scancel_bin: Option<String>,
}

/// Arguments for `hpc-compose clean`.
#[derive(Debug, Default, clap::Args)]
pub struct CleanArgs {
    #[arg(
        long,
        value_name = "DAYS",
        help = "Remove tracked job directories older than this many days",
        conflicts_with = "all"
    )]
    pub age: Option<u64>,
    #[arg(
        long,
        help = "Remove all tracked job directories except the latest one",
        conflicts_with = "age"
    )]
    pub all: bool,
    #[arg(
        long,
        help = "Preview the tracked job cleanup plan without deleting files"
    )]
    pub dry_run: bool,
    #[arg(long, help = "Also prune orphaned per-job enroot runtime dirs")]
    pub deep: bool,
    #[arg(
        short = 'y',
        long,
        help = "Confirm this destructive action without prompting"
    )]
    pub yes: bool,
    #[arg(
        long,
        help = "Include recursive disk-usage totals for tracked job paths"
    )]
    pub disk_usage: bool,
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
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
pub enum LifecycleCommand {
    #[command(
        display_order = 260,
        about = "Export tracked artifact bundles after a run",
        long_about = "Export tracked artifact bundles collected under the tracked job directory into the configured export directory.",
        after_help = ARTIFACTS_HELP
    )]
    Artifacts(Box<ArtifactsArgs>),
    #[command(
        display_order = 335,
        about = "Restart one or more running services inside an active allocation",
        long_about = "Publish a file-based restart request under the active job's <job>/control/restart/ directory (zero login-node daemon, zero sockets) so the in-allocation supervisor gracefully stops and relaunches the requested service(s). Pass --wait to wait for supervisor acknowledgement, or --remote[=<HOST>] to delegate over ControlMaster SSH.",
        after_help = RESTART_HELP
    )]
    Restart(Box<RestartArgs>),
    #[command(
        display_order = 340,
        about = "Stop a tracked job but keep its metadata and logs",
        long_about = "Stop a tracked Slurm job (scancel) or local supervisor by explicit job id or by the latest submission recorded for the compose file. Tracked metadata, logs, and runtime state are preserved so `logs`, `status`, `debug`, and `artifacts` keep working afterwards; use `down` to also export artifacts and remove tracked state.",
        after_help = CANCEL_HELP
    )]
    Cancel(Box<CancelArgs>),
    #[command(
        display_order = 330,
        about = "Stop a tracked job, export artifacts, and remove tracked state",
        long_about = "Stop a tracked Slurm job (if still active) by compose context or job id, auto-export collected artifacts to slurm.artifacts.export_dir unless --no-export is set, then remove the tracked metadata, logs, and runtime state for that job, and optionally purge its tracked cached image artifacts. Use `cancel` to stop a job while keeping its logs and tracking.",
        after_help = DOWN_HELP
    )]
    Down(Box<DownArgs>),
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
    Clean(Box<CleanArgs>),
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
