//! Shared `clap::Args` bundles and typed binary-override helpers reused across
//! CLI command families.

use std::path::PathBuf;

use crate::context::BinaryOverrides;

pub(crate) const GLOBAL_OPTIONS_HEADING: &str = "Global options";
pub(super) const TARGET_HEADING: &str = "Target";
pub(super) const LAUNCH_HEADING: &str = "Launch";
pub(super) const WATCH_HEADING: &str = "Watch";
pub(super) const OUTPUT_HEADING: &str = "Output";
pub(crate) const REMOTE_HEADING: &str = "Remote";
pub(crate) const TOOL_OVERRIDES_HEADING: &str = "Tool overrides";

/// Container runtime executable overrides (`enroot`, `apptainer`, `singularity`).
#[derive(Debug, Default, Clone, clap::Args)]
pub struct ContainerBinArgs {
    /// Path to the `enroot` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the enroot executable (default: enroot)"
    )]
    pub enroot_bin: Option<String>,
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

impl ContainerBinArgs {
    /// Applies any explicitly supplied container binary overrides onto `overrides`.
    pub(crate) fn apply_overrides(&self, overrides: &mut BinaryOverrides) {
        if let Some(bin) = &self.enroot_bin {
            overrides.enroot = Some(bin.clone());
        }
        if let Some(bin) = &self.apptainer_bin {
            overrides.apptainer = Some(bin.clone());
        }
        if let Some(bin) = &self.singularity_bin {
            overrides.singularity = Some(bin.clone());
        }
    }

    /// Converts explicitly supplied container binary overrides into [`BinaryOverrides`].
    #[must_use]
    pub(crate) fn into_binary_overrides(self) -> BinaryOverrides {
        BinaryOverrides {
            enroot: self.enroot_bin,
            apptainer: self.apptainer_bin,
            singularity: self.singularity_bin,
            ..BinaryOverrides::default()
        }
    }
}

/// Slurm submission executable overrides (`sbatch`, `srun`).
#[derive(Debug, Default, Clone, clap::Args)]
pub struct SlurmSubmitBinArgs {
    /// Path to the `sbatch` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the sbatch executable (default: sbatch)"
    )]
    pub sbatch_bin: Option<String>,
    /// Path to the `srun` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the srun executable (default: srun)"
    )]
    pub srun_bin: Option<String>,
}

impl SlurmSubmitBinArgs {
    /// Applies any explicitly supplied Slurm submission binary overrides onto `overrides`.
    pub(crate) fn apply_overrides(&self, overrides: &mut BinaryOverrides) {
        if let Some(bin) = &self.sbatch_bin {
            overrides.sbatch = Some(bin.clone());
        }
        if let Some(bin) = &self.srun_bin {
            overrides.srun = Some(bin.clone());
        }
    }
}

/// Slurm scheduler query executable overrides (`squeue`, `sacct`).
#[derive(Debug, Default, Clone, clap::Args)]
pub struct SlurmQueryBinArgs {
    /// Path to the `squeue` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the squeue executable (default: squeue)"
    )]
    pub squeue_bin: Option<String>,
    /// Path to the `sacct` executable.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the sacct executable (default: sacct)"
    )]
    pub sacct_bin: Option<String>,
}

impl SlurmQueryBinArgs {
    /// Applies any explicitly supplied Slurm query binary overrides onto `overrides`.
    pub(crate) fn apply_overrides(&self, overrides: &mut BinaryOverrides) {
        if let Some(bin) = &self.squeue_bin {
            overrides.squeue = Some(bin.clone());
        }
        if let Some(bin) = &self.sacct_bin {
            overrides.sacct = Some(bin.clone());
        }
    }

    /// Converts explicitly supplied Slurm query binary overrides into [`BinaryOverrides`].
    #[must_use]
    pub(crate) fn into_binary_overrides(self) -> BinaryOverrides {
        BinaryOverrides {
            squeue: self.squeue_bin,
            sacct: self.sacct_bin,
            ..BinaryOverrides::default()
        }
    }
}

/// Global tool overrides scoped to `doctor` and all `doctor <subcommand>` invocations.
#[derive(Debug, Default, Clone, clap::Args)]
pub struct DoctorBinArgs {
    /// Path to the `sbatch` executable.
    #[arg(
        long,
        global = true,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the sbatch executable (default: sbatch)"
    )]
    pub sbatch_bin: Option<String>,
    /// Path to the `srun` executable.
    #[arg(
        long,
        global = true,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the srun executable (default: srun)"
    )]
    pub srun_bin: Option<String>,
    /// Path to the `scontrol` executable.
    #[arg(
        long,
        global = true,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the scontrol executable (default: scontrol)"
    )]
    pub scontrol_bin: Option<String>,
    /// Path to the `enroot` executable.
    #[arg(
        long,
        global = true,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the enroot executable (default: enroot)"
    )]
    pub enroot_bin: Option<String>,
    /// Path to the `apptainer` executable.
    #[arg(
        long,
        global = true,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the apptainer executable (default: apptainer)"
    )]
    pub apptainer_bin: Option<String>,
    /// Path to the `singularity` executable.
    #[arg(
        long,
        global = true,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the singularity executable (default: singularity)"
    )]
    pub singularity_bin: Option<String>,
}

impl DoctorBinArgs {
    /// Converts explicitly supplied `doctor` binary overrides into [`BinaryOverrides`].
    #[must_use]
    pub(crate) fn into_binary_overrides(self) -> BinaryOverrides {
        BinaryOverrides {
            sbatch: self.sbatch_bin,
            srun: self.srun_bin,
            scontrol: self.scontrol_bin,
            enroot: self.enroot_bin,
            apptainer: self.apptainer_bin,
            singularity: self.singularity_bin,
            ..BinaryOverrides::default()
        }
    }
}

/// Common runtime launch flags shared across `up`, `test`, `dev`, `alloc`,
/// `run`, and `notebook`.
#[derive(Debug, Default, clap::Args)]
pub struct RuntimeLaunchArgs {
    /// Keep failed preparation state on disk for later inspection.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Keep failed preparation state on disk for later inspection"
    )]
    pub keep_failed_prep: bool,
    /// Skip image import and prepare reuse checks.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Skip image import and prepare reuse checks"
    )]
    pub skip_prepare: bool,
    /// Refresh imported and prepared artifacts before running.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Refresh imported and prepared artifacts before running"
    )]
    pub force_rebuild: bool,
    /// Skip host and cluster preflight checks while keeping static findings.
    #[arg(
        long,
        help_heading = LAUNCH_HEADING,
        help = "Skip host and cluster preflight checks; up still reports static findings"
    )]
    pub no_preflight: bool,
    /// Container runtime executable overrides.
    #[command(flatten)]
    pub container_bins: ContainerBinArgs,
    /// Path to the `huggingface-cli` executable used by `hf://` stage-in.
    #[arg(
        long,
        value_name = "PATH",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the huggingface-cli used by hf:// stage_in inside the job (default: huggingface-cli)"
    )]
    pub huggingface_cli_bin: Option<String>,
}

impl RuntimeLaunchArgs {
    /// Builds [`BinaryOverrides`] from any explicitly supplied container runtime
    /// binary flags without consuming the other launch flags.
    #[must_use]
    pub(crate) fn binary_overrides(&self) -> BinaryOverrides {
        let mut overrides = BinaryOverrides::default();
        self.container_bins.apply_overrides(&mut overrides);
        overrides
    }
}

/// Shared `--job-id` and `--archive-root` flags for tracked-job inspection commands.
#[derive(Debug, Default, clap::Args)]
pub struct TrackedJobTargetArgs {
    /// Tracked Slurm job id to inspect instead of the latest submission.
    #[arg(
        long,
        value_name = "JOB_ID",
        help_heading = TARGET_HEADING,
        help = "Tracked Slurm job id to inspect instead of the latest recorded submission"
    )]
    pub job_id: Option<String>,
    /// Read-only unpacked archive directory to inspect offline.
    #[arg(
        long,
        value_name = "DIR",
        conflicts_with = "remote",
        help_heading = TARGET_HEADING,
        help = "Read-only unpacked archive directory to inspect offline"
    )]
    pub archive_root: Option<PathBuf>,
}

/// Shared ephemeral Slurm allocation resource flags for `run`, `notebook`, and `shell`.
#[derive(Debug, Default, clap::Args)]
pub struct EphemeralResourceArgs {
    /// Settings resource profile to apply.
    #[arg(long, value_name = "NAME", help = "Settings resource profile to apply")]
    pub resources: Option<String>,
    /// Slurm time limit override.
    #[arg(long, value_name = "TIME", help = "Slurm time limit")]
    pub time: Option<String>,
    /// Slurm memory request override.
    #[arg(long, value_name = "MEM", help = "Slurm memory request")]
    pub mem: Option<String>,
    /// Slurm CPUs per task override.
    #[arg(long, value_name = "N", help = "Slurm CPUs per task")]
    pub cpus_per_task: Option<u32>,
    /// Slurm GPU count override.
    #[arg(long, value_name = "N", help = "Slurm GPU count")]
    pub gpus: Option<u32>,
    /// Slurm partition override.
    #[arg(long, value_name = "PARTITION", help = "Slurm partition")]
    pub partition: Option<String>,
    /// Environment variables forwarded into the container (`KEY=VALUE`).
    #[arg(
        long = "env",
        value_name = "KEY=VALUE",
        help = "Environment variable to pass into the container"
    )]
    pub env: Vec<String>,
}

impl EphemeralResourceArgs {
    /// Returns `true` when any Slurm allocation sizing/partition flag is set
    /// (excluding `--env`).
    #[must_use]
    pub(crate) fn has_allocation_flags(&self) -> bool {
        self.resources.is_some()
            || self.time.is_some()
            || self.mem.is_some()
            || self.cpus_per_task.is_some()
            || self.gpus.is_some()
            || self.partition.is_some()
    }

    /// Returns `true` when any allocation or `--env` flag is set.
    #[must_use]
    pub(crate) fn is_any_set(&self) -> bool {
        self.has_allocation_flags() || !self.env.is_empty()
    }
}

/// Shared SSHSIG signing and verification flags for `artifacts` and `jobs export`.
#[derive(Debug, Default, clap::Args)]
pub struct ArtifactSigningArgs {
    /// Sign exported checksum manifests with SSHSIG.
    #[arg(
        long,
        conflicts_with = "verify",
        help = "Sign exported checksum manifests with SSHSIG (smart SSH key auto-discovery)"
    )]
    pub sign: bool,
    /// Explicit SSH signing key path for `--sign`.
    #[arg(
        long,
        value_name = "PATH",
        conflicts_with = "verify",
        help = "Explicit SSH signing key path for --sign"
    )]
    pub sign_key: Option<PathBuf>,
    /// OpenSSH public key path or inline key for fail-closed SSHSIG verification.
    #[arg(
        long,
        value_name = "PUB_OR_STR",
        conflicts_with = "allowed_signers",
        help = "Verify detached SSHSIG signatures against this OpenSSH public key path or inline key (implies fail-closed)"
    )]
    pub verify_key: Option<String>,
    /// OpenSSH `allowed_signers` file for fail-closed SSHSIG verification.
    #[arg(
        long,
        value_name = "FILE",
        conflicts_with = "verify_key",
        help = "Verify detached SSHSIG signatures against this OpenSSH allowed_signers file (implies fail-closed)"
    )]
    pub allowed_signers: Option<PathBuf>,
}

/// The `--remote[=HOST]` follow-up delegation flag shared by the tracked-job
/// commands (`status`, `stats`, `pull`, `logs`, `ps`, `watch`, `debug`,
/// `cancel`, `down`). Runs the command on the login node's staged checkout
/// from a prior `up --remote`. (`up`'s own `--remote` has different help and
/// delegation semantics, so it keeps its own field rather than flattening this.)
#[derive(Debug, Default, clap::Args)]
pub struct RemoteArgs {
    /// Delegate execution to the login node's staged checkout over SSH.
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

/// hpc-workspace tool-path overrides shared by every `workspace` subcommand.
#[derive(Debug, clap::Args)]
pub struct WorkspaceToolArgs {
    /// Path to the `ws_find` executable.
    #[arg(
        long,
        value_name = "PATH",
        default_value = "ws_find",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the ws_find executable"
    )]
    pub ws_find_bin: String,
    /// Path to the `ws_allocate` executable.
    #[arg(
        long,
        value_name = "PATH",
        default_value = "ws_allocate",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the ws_allocate executable"
    )]
    pub ws_allocate_bin: String,
    /// Path to the `ws_extend` executable.
    #[arg(
        long,
        value_name = "PATH",
        default_value = "ws_extend",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the ws_extend executable"
    )]
    pub ws_extend_bin: String,
    /// Path to the `ws_release` executable.
    #[arg(
        long,
        value_name = "PATH",
        default_value = "ws_release",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the ws_release executable"
    )]
    pub ws_release_bin: String,
    /// Path to the `ws_list` executable.
    #[arg(
        long,
        value_name = "PATH",
        default_value = "ws_list",
        help_heading = TOOL_OVERRIDES_HEADING,
        help = "Path to the ws_list executable"
    )]
    pub ws_list_bin: String,
}
