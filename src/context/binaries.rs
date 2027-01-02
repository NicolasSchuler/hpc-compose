//! Value provenance types and executable binary path resolution.

use serde::{Deserialize, Serialize};

const DEFAULT_HUGGINGFACE_CLI_BIN: &str = "huggingface-cli";
const DEFAULT_ENROOT_BIN: &str = "enroot";
const DEFAULT_APPTAINER_BIN: &str = "apptainer";
const DEFAULT_SINGULARITY_BIN: &str = "singularity";
const DEFAULT_SALLOC_BIN: &str = "salloc";
const DEFAULT_SBATCH_BIN: &str = "sbatch";
const DEFAULT_SRUN_BIN: &str = "srun";
const DEFAULT_SCONTROL_BIN: &str = "scontrol";
const DEFAULT_SINFO_BIN: &str = "sinfo";
const DEFAULT_SQUEUE_BIN: &str = "squeue";
const DEFAULT_SACCT_BIN: &str = "sacct";
pub(super) const DEFAULT_SSTAT_BIN: &str = "sstat";
const DEFAULT_SCANCEL_BIN: &str = "scancel";
const DEFAULT_SSH_BIN: &str = "ssh";
const DEFAULT_RSYNC_BIN: &str = "rsync";
const DEFAULT_SSH_KEYGEN_BIN: &str = "ssh-keygen";
const DEFAULT_COSIGN_BIN: &str = "cosign";

/// Source that provided a resolved value.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ValueSource {
    /// Explicit CLI argument.
    Cli,
    /// Active profile in settings.
    Profile,
    /// Shared defaults in settings.
    Defaults,
    /// Compose file adjacency (for example `.env`).
    Compose,
    /// Built-in fallback.
    Builtin,
    /// Process environment variable.
    ProcessEnv,
    /// A value resolved through the top-level `secrets:` block (file or env).
    /// Always treated as sensitive for redaction regardless of its name.
    Secret,
}

/// A resolved value and where it came from.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ResolvedValue<T> {
    /// Final value.
    pub value: T,
    /// Source that won resolution.
    pub source: ValueSource,
}

/// Binary override settings.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BinaryOverrides {
    /// Path to `enroot` for Pyxis/Enroot container image import and preparation.
    /// Defaults to `enroot` on `PATH`.
    #[serde(default)]
    pub enroot: Option<String>,
    /// Path to `apptainer` for Apptainer SIF builds and container execution.
    /// Defaults to `apptainer` on `PATH`.
    #[serde(default)]
    pub apptainer: Option<String>,
    /// Path to `singularity` for Singularity SIF builds and container execution.
    /// Defaults to `singularity` on `PATH`.
    #[serde(default)]
    pub singularity: Option<String>,
    /// Path to Slurm's `salloc` command for interactive allocations.
    /// Defaults to `salloc` on `PATH`.
    #[serde(default)]
    pub salloc: Option<String>,
    /// Path to Slurm's `sbatch` command for batch job submission.
    /// Defaults to `sbatch` on `PATH`.
    #[serde(default)]
    pub sbatch: Option<String>,
    /// Path to Slurm's `srun` command for launching job steps.
    /// Defaults to `srun` on `PATH`.
    #[serde(default)]
    pub srun: Option<String>,
    /// Path to Slurm's `scontrol` command for cluster and job inspection.
    /// Defaults to `scontrol` on `PATH`.
    #[serde(default)]
    pub scontrol: Option<String>,
    /// Path to Slurm's `sinfo` command for partition and node queries.
    /// Defaults to `sinfo` on `PATH`.
    #[serde(default)]
    pub sinfo: Option<String>,
    /// Path to Slurm's `squeue` command for active queue status queries.
    /// Defaults to `squeue` on `PATH`.
    #[serde(default)]
    pub squeue: Option<String>,
    /// Path to Slurm's `sacct` command for job accounting queries.
    /// Defaults to `sacct` on `PATH`.
    #[serde(default)]
    pub sacct: Option<String>,
    /// Path to Slurm's `sstat` command for live running-step statistics.
    /// Defaults to `sstat` on `PATH`.
    #[serde(default)]
    pub sstat: Option<String>,
    /// Path to Slurm's `scancel` command for job cancellation and signaling.
    /// Defaults to `scancel` on `PATH`.
    #[serde(default)]
    pub scancel: Option<String>,
    /// Path to the `ssh` client used by the `up --remote` / follow-up delegation
    /// path (mkdir, probe, install, delegate) and the `reach --open` forward.
    /// Defaults to `ssh` on `PATH`.
    #[serde(default)]
    pub ssh: Option<String>,
    /// Path to `rsync`, used by `up --remote` to mirror the project to the login
    /// node. Defaults to `rsync` on `PATH`.
    #[serde(default)]
    pub rsync: Option<String>,
    /// Path to `ssh-keygen`, used as fallback for encrypted/agent/FIDO2 `SSHSIG` signing.
    /// Defaults to `ssh-keygen` on `PATH`.
    #[serde(default)]
    pub ssh_keygen: Option<String>,
    /// Path to `cosign`, used for opt-in OCI image verification (`runtime.verify`).
    /// Defaults to `cosign` on `PATH`.
    #[serde(default)]
    pub cosign: Option<String>,
}

/// Fully resolved binaries.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ResolvedBinaries {
    /// Resolved `enroot` binary for Pyxis/Enroot container image operations.
    pub enroot: ResolvedValue<String>,
    /// Resolved `apptainer` binary for Apptainer container operations.
    pub apptainer: ResolvedValue<String>,
    /// Resolved `singularity` binary for Singularity container operations.
    pub singularity: ResolvedValue<String>,
    /// Resolved Slurm `salloc` binary for interactive allocations.
    pub salloc: ResolvedValue<String>,
    /// Resolved Slurm `sbatch` binary for batch job submission.
    pub sbatch: ResolvedValue<String>,
    /// Resolved Slurm `srun` binary for launching job steps.
    pub srun: ResolvedValue<String>,
    /// Resolved Slurm `scontrol` binary for cluster and job inspection.
    pub scontrol: ResolvedValue<String>,
    /// Resolved Slurm `sinfo` binary for partition and node queries.
    pub sinfo: ResolvedValue<String>,
    /// Resolved Slurm `squeue` binary for active queue queries.
    pub squeue: ResolvedValue<String>,
    /// Resolved Slurm `sacct` binary for job accounting queries.
    pub sacct: ResolvedValue<String>,
    /// Resolved Slurm `sstat` binary for live running-step statistics.
    pub sstat: ResolvedValue<String>,
    /// Resolved Slurm `scancel` binary for job cancellation and signaling.
    pub scancel: ResolvedValue<String>,
    /// `ssh` client for the remote delegation path (`up --remote`, follow-ups,
    /// `reach --open`). Overridable via the settings `binaries` block; defaults
    /// to bare `ssh` on `PATH`.
    pub ssh: ResolvedValue<String>,
    /// `rsync` used by `up --remote` to mirror the project to the login node.
    /// Overridable via the settings `binaries` block; defaults to bare `rsync`.
    pub rsync: ResolvedValue<String>,
    /// `ssh-keygen` fallback for encrypted/agent/FIDO2 `SSHSIG` signing.
    #[serde(default = "default_ssh_keygen_resolved")]
    pub ssh_keygen: ResolvedValue<String>,
    /// `cosign` binary for opt-in OCI image verification.
    #[serde(default = "default_cosign_resolved")]
    pub cosign: ResolvedValue<String>,
}

impl ResolvedBinaries {
    /// Returns the configured executable path for a container runtime backend,
    /// or `None` for the containerless [`crate::spec::RuntimeBackend::Host`]
    /// backend.
    #[must_use]
    pub fn container_runtime(&self, backend: crate::spec::RuntimeBackend) -> Option<&str> {
        match backend {
            crate::spec::RuntimeBackend::Pyxis => Some(self.enroot.value.as_str()),
            crate::spec::RuntimeBackend::Apptainer => Some(self.apptainer.value.as_str()),
            crate::spec::RuntimeBackend::Singularity => Some(self.singularity.value.as_str()),
            crate::spec::RuntimeBackend::Host => None,
        }
    }
}

/// Built-in default for the `huggingface-cli` used by `hf://` stage-in.
pub(super) fn default_huggingface_cli_bin() -> String {
    DEFAULT_HUGGINGFACE_CLI_BIN.to_string()
}

fn default_ssh_keygen_resolved() -> ResolvedValue<String> {
    ResolvedValue {
        value: DEFAULT_SSH_KEYGEN_BIN.to_string(),
        source: ValueSource::Builtin,
    }
}

fn default_cosign_resolved() -> ResolvedValue<String> {
    ResolvedValue {
        value: DEFAULT_COSIGN_BIN.to_string(),
        source: ValueSource::Builtin,
    }
}

pub(super) fn resolve_binaries(
    cli: &BinaryOverrides,
    profile: Option<&BinaryOverrides>,
    defaults: Option<&BinaryOverrides>,
) -> ResolvedBinaries {
    macro_rules! resolve_field {
        ($field:ident, $builtin:expr) => {
            resolve_binary(
                cli.$field.as_deref(),
                profile.and_then(|p| p.$field.as_deref()),
                defaults.and_then(|d| d.$field.as_deref()),
                $builtin,
            )
        };
    }

    ResolvedBinaries {
        enroot: resolve_field!(enroot, DEFAULT_ENROOT_BIN),
        apptainer: resolve_field!(apptainer, DEFAULT_APPTAINER_BIN),
        singularity: resolve_field!(singularity, DEFAULT_SINGULARITY_BIN),
        salloc: resolve_field!(salloc, DEFAULT_SALLOC_BIN),
        sbatch: resolve_field!(sbatch, DEFAULT_SBATCH_BIN),
        srun: resolve_field!(srun, DEFAULT_SRUN_BIN),
        scontrol: resolve_field!(scontrol, DEFAULT_SCONTROL_BIN),
        sinfo: resolve_field!(sinfo, DEFAULT_SINFO_BIN),
        squeue: resolve_field!(squeue, DEFAULT_SQUEUE_BIN),
        sacct: resolve_field!(sacct, DEFAULT_SACCT_BIN),
        sstat: resolve_field!(sstat, DEFAULT_SSTAT_BIN),
        scancel: resolve_field!(scancel, DEFAULT_SCANCEL_BIN),
        ssh: resolve_field!(ssh, DEFAULT_SSH_BIN),
        rsync: resolve_field!(rsync, DEFAULT_RSYNC_BIN),
        ssh_keygen: resolve_field!(ssh_keygen, DEFAULT_SSH_KEYGEN_BIN),
        cosign: resolve_field!(cosign, DEFAULT_COSIGN_BIN),
    }
}

fn resolve_binary(
    cli: Option<&str>,
    profile: Option<&str>,
    defaults: Option<&str>,
    builtin: &str,
) -> ResolvedValue<String> {
    if let Some(value) = cli {
        return ResolvedValue {
            value: value.to_string(),
            source: ValueSource::Cli,
        };
    }
    if let Some(value) = profile {
        return ResolvedValue {
            value: value.to_string(),
            source: ValueSource::Profile,
        };
    }
    if let Some(value) = defaults {
        return ResolvedValue {
            value: value.to_string(),
            source: ValueSource::Defaults,
        };
    }
    ResolvedValue {
        value: builtin.to_string(),
        source: ValueSource::Builtin,
    }
}
