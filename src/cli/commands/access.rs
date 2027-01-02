//! Remote session, artifact pull, interactive shell, and tunnel access CLI
//! command definitions (`pull`, `remote`, `shell`, `reach`).

use std::path::PathBuf;

use clap::Subcommand;

use super::super::OutputFormat;
use super::super::help::*;
use super::shared_args::{
    EphemeralResourceArgs, OUTPUT_HEADING, RemoteArgs, SlurmQueryBinArgs, TARGET_HEADING,
    TOOL_OVERRIDES_HEADING,
};

/// Arguments for `hpc-compose pull`.
#[derive(Debug, Default, clap::Args)]
pub struct PullArgs {
    /// Tracked Slurm job id to pull instead of the latest submission.
    #[arg(
        long,
        value_name = "JOB_ID",
        help_heading = TARGET_HEADING,
        help = "Tracked Slurm job id to pull instead of the latest recorded submission"
    )]
    pub job_id: Option<String>,
    /// Local destination directory shown in the `rsync` command.
    #[arg(
        long,
        value_name = "DIR",
        help = "Local destination directory shown in the rsync command (default: .)"
    )]
    pub into: Option<PathBuf>,
    /// Target the exported artifact directory instead of the raw job payload.
    #[arg(
        long,
        help = "Target the exported artifact directory (populated by `artifacts`, including tarballs and .sha256 checksums) instead of the raw job payload"
    )]
    pub exported: bool,
    /// Hidden SSH host override used by remote delegation forwarding.
    #[arg(long = "ssh-host-override", hide = true)]
    pub ssh_host_override: Option<String>,
    /// Hidden SSH options override used by remote delegation forwarding.
    #[arg(long = "ssh-opts-override", hide = true, allow_hyphen_values = true)]
    pub ssh_opts_override: Option<String>,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Output format selector.
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
}

/// Arguments for `hpc-compose shell`.
#[derive(Debug, Default, clap::Args)]
pub struct ShellArgs {
    /// Container image to run interactively in a standalone `srun` step.
    #[arg(
        long,
        value_name = "IMAGE",
        conflicts_with = "service",
        required_unless_present = "service",
        help = "Container image to run interactively in a standalone srun step"
    )]
    pub image: Option<String>,
    /// Tracked running service to launch a sibling `srun` step alongside.
    #[arg(
        long,
        value_name = "SERVICE",
        conflicts_with = "image",
        required_unless_present = "image",
        help = "Tracked running service to launch an interactive sibling srun step alongside"
    )]
    pub service: Option<String>,
    /// Tracked Slurm job id to join with `--service`.
    #[arg(
        long,
        value_name = "JOB_ID",
        requires = "service",
        help_heading = TARGET_HEADING,
        help = "Tracked Slurm job id to join with --service instead of the latest recorded submission"
    )]
    pub job_id: Option<String>,
    /// Proceed even when the local compose spec drifted from the job snapshot.
    #[arg(
        long,
        requires = "service",
        help = "Proceed with shell --service even if the local spec drifted from the submitted job's config snapshot"
    )]
    pub allow_drift: bool,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Optional command argv to run inside the shell step.
    #[arg(
        value_name = "COMMAND",
        num_args = 0..,
        trailing_var_arg = true,
        allow_hyphen_values = true,
        help = "Optional command to run after --; defaults to bash -l"
    )]
    pub command: Vec<String>,
    /// Ephemeral Slurm allocation resource overrides.
    #[command(flatten)]
    pub resources: EphemeralResourceArgs,
    /// Path to the `srun` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the srun executable (default: srun)"
    )]
    pub srun_bin: Option<String>,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
    /// Path to the `apptainer` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the apptainer executable (default: apptainer)"
    )]
    pub apptainer_bin: Option<String>,
    /// Path to the `singularity` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the singularity executable (default: singularity)"
    )]
    pub singularity_bin: Option<String>,
}

/// Arguments for `hpc-compose reach`.
#[derive(Debug, clap::Args)]
pub struct ReachArgs {
    /// Service whose readiness port should be forwarded.
    #[arg(
        value_name = "SERVICE",
        help = "Service whose readiness port should be forwarded"
    )]
    pub service: String,
    /// Tracked Slurm job id to reach instead of the latest submission.
    #[arg(
        long,
        value_name = "JOB_ID",
        help_heading = TARGET_HEADING,
        help = "Tracked Slurm job id to reach instead of the latest recorded submission"
    )]
    pub job_id: Option<String>,
    /// Explicit remote port override when readiness does not declare one.
    #[arg(
        long,
        value_name = "PORT",
        help = "Override the forwarded port; required for services without TCP/HTTP readiness"
    )]
    pub port: Option<u16>,
    /// Laptop-side local port bound by `ssh -L`.
    #[arg(
        long,
        value_name = "PORT",
        help = "Laptop-side port for the tunnel (default: same as the forwarded port)",
        long_help = "Laptop-side port to bind with `ssh -L LOCAL:COMPUTE:REMOTE`. Defaults to the forwarded service port; set it when that port is already in use locally. The printed URL uses this local port."
    )]
    pub local_port: Option<u16>,
    /// Run the port-forward in the foreground instead of only printing it.
    #[arg(
        long,
        help = "Run the port-forward in the foreground (Ctrl-C to stop) instead of printing the command"
    )]
    pub open: bool,
    /// Print an OpenSSH `~/.ssh/config` `Host` block with `ProxyJump`.
    #[arg(
        long,
        help = "Print an OpenSSH ~/.ssh/config Host block with ProxyJump instead of an ssh -L command"
    )]
    pub ssh_config: bool,
    /// Remote login-node delegation options.
    #[command(flatten)]
    pub remote: RemoteArgs,
    /// Output format selector.
    #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
    pub format: Option<OutputFormat>,
    /// Slurm query executable overrides (`squeue`, `sacct`).
    #[command(flatten)]
    pub query_bins: SlurmQueryBinArgs,
}

/// Subcommands under `hpc-compose remote`.
#[derive(Debug, Subcommand)]
pub enum RemoteCommands {
    /// Check local SSH ControlMaster session state without sending network packets.
    #[command(
        about = "Check local SSH ControlMaster session state with zero network packets",
        long_about = "Inspect the local SSH ControlMaster socket for the active profile, explicit --remote host, or all configured profiles in settings.toml. Runs only local `ssh -O check` and socket metadata inspection so an expired 2FA/OTP session never touches sshd.",
        after_help = REMOTE_HELP
    )]
    Status {
        /// Remote login-node selection options.
        #[command(flatten)]
        remote: RemoteArgs,
        /// Check ControlMaster sessions across all profiles defining `login_host`.
        #[arg(
            long,
            help = "Check ControlMaster session status for every profile in settings.toml that defines login_host"
        )]
        all_profiles: bool,
        /// Output format selector.
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    /// Open or reuse an interactive SSH ControlMaster session.
    #[command(
        about = "Open or reuse an interactive SSH ControlMaster session (1 OTP prompt)",
        long_about = "Remove any stale non-responding control socket and establish a background ControlMaster SSH session (`ssh -MNf`) interactively so subsequent --remote commands reuse one 2FA/OTP authentication.",
        after_help = REMOTE_HELP
    )]
    Login {
        /// Remote login-node selection options.
        #[command(flatten)]
        remote: RemoteArgs,
        /// Output format selector.
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
    /// Close an active SSH ControlMaster session.
    #[command(
        about = "Close an active SSH ControlMaster session cleanly",
        long_about = "Send `ssh -O exit` to the local ControlMaster socket for the active profile, explicit --remote host, or all configured profiles in settings.toml.",
        after_help = REMOTE_HELP
    )]
    Logout {
        /// Remote login-node selection options.
        #[command(flatten)]
        remote: RemoteArgs,
        /// Close active ControlMaster sessions across all profiles defining `login_host`.
        #[arg(
            long,
            help = "Close active ControlMaster sessions for every profile in settings.toml that defines login_host"
        )]
        all_profiles: bool,
        /// Output format selector.
        #[arg(long, value_enum, value_name = "FORMAT", help_heading = OUTPUT_HEADING, help = "Output format")]
        format: Option<OutputFormat>,
    },
}

/// Access-family top-level commands (`pull`, `remote`, `shell`, `reach`).
#[derive(Debug, Subcommand)]
pub enum AccessCommand {
    /// Resolve a tracked artifact bundle and print an `rsync` line.
    #[command(
        display_order = 261,
        about = "Resolve a tracked artifact bundle and print an rsync line",
        long_about = "Resolve a tracked job's artifact payload directory and print the rsync command to copy it to a laptop, with SSH connection multiplexing so an OTP login node prompts only once. Read-only: it never copies anything, opens a connection, or contacts the scheduler.",
        after_help = PULL_HELP
    )]
    Pull(Box<PullArgs>),
    /// Inspect, open, or close remote ControlMaster SSH sessions.
    #[command(
        display_order = 325,
        about = "Inspect, open, or close remote ControlMaster SSH sessions",
        long_about = "Manage the local SSH ControlMaster session used by --remote commands without triggering unexpected 2FA/OTP prompts. `remote status` inspects only the local socket (zero network packets); `remote login` establishes an interactive multiplexed session; `remote logout` closes it cleanly.",
        after_help = REMOTE_HELP
    )]
    Remote {
        /// Selected `remote` subcommand.
        #[command(subcommand)]
        command: RemoteCommands,
    },
    /// Open an interactive shell in a Slurm container or alongside a running service.
    #[command(
        display_order = 125,
        about = "Open an interactive shell in a Slurm container or alongside a running service",
        long_about = "Launch an interactive srun --pty shell either in a standalone container image (--image) or as an honest sibling srun --jobid=<id> --overlap step alongside a tracked running service (--service, reusing the service's prepared image, mounts, environment, workdir, and compute node without claiming to attach to the live process namespace). Defaults to bash -l.",
        after_help = SHELL_HELP
    )]
    Shell(Box<ShellArgs>),
    /// Print or open the SSH tunnel to reach a tracked service from a laptop.
    #[command(
        display_order = 225,
        about = "Print the SSH tunnel to reach a tracked service from a laptop",
        long_about = "Resolve the SSH port-forward needed to reach a tracked service's TCP/HTTP readiness port from a laptop: the compute node comes from tracked status and the port from the service readiness. Prints the `ssh -L` command (with connection multiplexing so an OTP login node prompts only once), or runs it in the foreground with --open. Read-only; never daemonizes a tunnel.",
        after_help = REACH_HELP
    )]
    Reach(Box<ReachArgs>),
}
