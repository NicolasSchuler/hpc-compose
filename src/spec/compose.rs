use std::collections::BTreeMap;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use super::env::SoftwareEnvConfig;
use super::observability::{PhaseServiceEvent, PhaseTriggerSpec};
use super::service::ServiceSpec;
use super::slurm::SlurmConfig;
use super::validation::{
    validate_mount_syntax, validate_safe_env_name, validate_sbatch_safe_string,
};
use crate::spec_error::SpecError;

/// Top-level compose file accepted by `hpc-compose`.
#[derive(Debug, Clone, Deserialize)]
pub struct ComposeSpec {
    /// Optional application / Slurm job name.
    #[serde(default)]
    pub name: Option<String>,
    /// Top-level runtime backend and GPU visibility policy.
    #[serde(default)]
    pub runtime: RuntimeConfig,
    /// Top-level `x-env` software/module activation defaults.
    #[serde(rename = "x-env", default)]
    pub software_env: SoftwareEnvConfig,
    /// Top-level `x-slurm` allocation, logging, cache, and lifecycle settings.
    #[serde(rename = "x-slurm", default)]
    pub slurm: SlurmConfig,
    /// Named secrets resolved from local files or environment variables.
    /// Each resolved value feeds the interpolation map tagged as a secret, so
    /// `${secret_name}` works in `environment:` and is redacted in
    /// `config`/`context`/inspect output.
    #[serde(default)]
    pub secrets: BTreeMap<String, SecretSpec>,
    /// Service definitions keyed by service name.
    pub services: BTreeMap<String, ServiceSpec>,
}

/// One declared secret under the top-level `secrets:` block.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SecretSpec {
    /// Read the secret value from this file (contents are trimmed).
    #[serde(default)]
    pub file: Option<String>,
    /// Read the secret value from this named environment variable.
    #[serde(default)]
    pub env: Option<String>,
}

impl SecretSpec {
    /// Exactly one of `file` or `env` must be set.
    ///
    /// # Errors
    ///
    /// Returns an error when both or neither source is configured.
    pub fn validate(&self, name: &str) -> Result<()> {
        validate_safe_env_name(name, "secrets")?;
        match (&self.file, &self.env) {
            (Some(_), None) => Ok(()),
            (None, Some(_)) => Ok(()),
            (Some(_), Some(_)) => {
                bail!("secret '{name}' must set exactly one of 'file' or 'env', not both")
            }
            (None, None) => bail!("secret '{name}' must set either 'file' or 'env'"),
        }
    }
}

/// Top-level runtime backend configuration.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RuntimeConfig {
    #[serde(default)]
    pub backend: RuntimeBackend,
    #[serde(default)]
    pub gpu: RuntimeGpuPolicy,
}

/// Runtime backend used to launch each service inside a Slurm step.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeBackend {
    /// Pyxis/Enroot through Slurm `srun --container-*` flags.
    #[default]
    Pyxis,
    /// Apptainer SIF images launched through `apptainer exec/run`.
    Apptainer,
    /// Singularity SIF images launched through `singularity exec/run`.
    Singularity,
    /// Host runtime without a container image.
    Host,
}

impl RuntimeBackend {
    /// Returns the config spelling for this backend.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pyxis => "pyxis",
            Self::Apptainer => "apptainer",
            Self::Singularity => "singularity",
            Self::Host => "host",
        }
    }

    /// Returns true when this backend launches a container image.
    #[must_use]
    pub fn is_containerized(self) -> bool {
        !matches!(self, Self::Host)
    }

    /// Returns true when this backend runs directly on the host without containers.
    #[must_use]
    pub fn is_host(self) -> bool {
        matches!(self, Self::Host)
    }

    /// Returns true when this backend uses Enroot/Pyxis image artifacts.
    #[must_use]
    pub fn uses_pyxis(self) -> bool {
        matches!(self, Self::Pyxis)
    }

    /// Returns true when this backend uses SIF image artifacts.
    #[must_use]
    pub fn uses_sif(self) -> bool {
        matches!(self, Self::Apptainer | Self::Singularity)
    }

    /// Returns true when this backend supports container bind-mount volumes.
    #[must_use]
    pub fn supports_bind_mounts(self) -> bool {
        self.is_containerized()
    }

    /// Returns true when this backend supports container-context prologue/epilogue hooks.
    #[must_use]
    pub fn supports_container_hooks(self) -> bool {
        self.is_containerized()
    }

    /// Returns true when this backend supports image prepare blocks.
    #[must_use]
    pub fn supports_image_prepare(self) -> bool {
        self.is_containerized()
    }

    /// Returns true when this backend accepts the legacy `x-enroot.prepare` alias.
    #[must_use]
    pub fn supports_enroot_prepare_alias(self) -> bool {
        self.uses_pyxis()
    }

    /// Returns true when Slurm steps pass `--container-*` Pyxis flags.
    #[must_use]
    pub fn uses_srun_container_flags(self) -> bool {
        self.uses_pyxis()
    }

    /// Returns the human-readable CLI name of the container runtime binary, if any.
    #[must_use]
    pub fn binary_display_name(self) -> Option<&'static str> {
        match self {
            Self::Pyxis => Some("Enroot"),
            Self::Apptainer => Some("Apptainer"),
            Self::Singularity => Some("Singularity"),
            Self::Host => None,
        }
    }

    /// Returns the CLI flag used to override this backend's runtime binary, if any.
    #[must_use]
    pub fn binary_flag_name(self) -> Option<&'static str> {
        match self {
            Self::Pyxis => Some("--enroot-bin"),
            Self::Apptainer => Some("--apptainer-bin"),
            Self::Singularity => Some("--singularity-bin"),
            Self::Host => None,
        }
    }

    /// Selects the configured binary path for this backend when it uses one.
    #[must_use]
    pub fn select_binary<'a>(
        self,
        enroot: &'a str,
        apptainer: &'a str,
        singularity: &'a str,
    ) -> Option<&'a str> {
        match self {
            Self::Pyxis => Some(enroot),
            Self::Apptainer => Some(apptainer),
            Self::Singularity => Some(singularity),
            Self::Host => None,
        }
    }

    /// Selects the configured SIF runtime binary path when this backend uses SIF images.
    #[must_use]
    pub fn select_sif_binary<'a>(
        self,
        apptainer: &'a str,
        singularity: &'a str,
    ) -> Option<&'a str> {
        match self {
            Self::Apptainer => Some(apptainer),
            Self::Singularity => Some(singularity),
            Self::Pyxis | Self::Host => None,
        }
    }
}

/// GPU passthrough policy for container backends that need an explicit flag.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeGpuPolicy {
    /// Enable backend GPU passthrough when the job or service requests GPUs.
    #[default]
    Auto,
    /// Do not add backend GPU passthrough flags.
    None,
    /// Always use NVIDIA GPU passthrough flags for supported backends.
    Nvidia,
}

impl ComposeSpec {
    /// Runs full semantic validation and normalization of the spec.
    ///
    /// This is the interpolation-independent half of `load`: it validates every
    /// invariant the planner and renderer assume and normalizes services
    /// (script/command promotion, healthcheck-into-readiness). It is idempotent
    /// -- running it again on an already-normalized spec is a no-op and never
    /// errors -- so the planner can re-run it as an enforcement chokepoint even
    /// after `load` already validated once.
    ///
    /// # Errors
    ///
    /// Returns an error when any semantic validation rule is violated.
    pub(crate) fn validate(&mut self) -> Result<()> {
        self.validate_with_pending_profile(false)
    }

    pub(super) fn validate_with_pending_profile(&mut self, pending: bool) -> Result<()> {
        // `name` is the job-name fallback rendered into the #SBATCH header.
        validate_sbatch_safe_string(self.name.as_deref(), "name")?;
        self.software_env.validate("x-env")?;
        for (name, secret) in &self.secrets {
            secret.validate(name)?;
        }
        self.slurm.software_env = self.software_env.clone();
        self.slurm.validate_with_pending_profile(pending)?;
        for (name, service) in &mut self.services {
            service.normalize_script_and_command(name)?;
            service.normalize_healthcheck(name)?;
            if let Some(readiness) = &service.readiness {
                readiness.validate(name)?;
            }
            if service.runtime.prepare.is_some() && service.enroot.prepare.is_some() {
                return Err(SpecError::DuplicatePrepareHook {
                    service: name.clone(),
                }
                .into());
            }
            if !self.runtime.backend.supports_enroot_prepare_alias()
                && service.enroot.prepare.is_some()
            {
                return Err(SpecError::EnrootPrepareRequiresPyxis {
                    service: name.clone(),
                    backend: self.runtime.backend.as_str().to_string(),
                }
                .into());
            }
            for (index, volume) in service.volumes.iter().enumerate() {
                validate_mount_syntax(volume, &format!("service '{name}' volumes[{index}]"))?;
            }
            service
                .environment
                .validate_names(&format!("service '{name}' environment"))?;
            service
                .software_env
                .validate(&format!("service '{name}' x-env"))?;
            if let Some(assertions) = &service.assertions {
                assertions.validate(name)?;
            }
            service.slurm.software_env = service.software_env.clone();
            service.slurm.validate(name)?;
            service.runtime.validate(name)?;
            service.enroot.validate(name)?;
        }
        if let Some(complete_on) = &self.slurm.complete_on {
            let service_names: Vec<&str> = self.services.keys().map(String::as_str).collect();
            for driver in complete_on {
                if !self.services.contains_key(driver) {
                    anyhow::bail!(
                        "{}",
                        crate::suggest::unknown_name(
                            "x-slurm.complete_on service",
                            driver,
                            &service_names
                        )
                    );
                }
            }
            let drivers_display = complete_on.join(", ");
            for (name, service) in &self.services {
                if complete_on.contains(name) {
                    continue;
                }
                if service
                    .assertions
                    .as_ref()
                    .and_then(|assertions| assertions.exit_code)
                    == Some(0)
                {
                    anyhow::bail!(
                        "service '{name}' sets assert.exit_code: 0, which conflicts with x-slurm.complete_on ([{drivers_display}]): companion services are stopped via signal by the supervisor once driver services complete"
                    );
                }
            }
        }
        if !self.slurm.phases.is_empty() {
            let service_names: Vec<&str> = self.services.keys().map(String::as_str).collect();
            for (index, phase) in self.slurm.phases.iter().enumerate() {
                for (slot, trigger) in
                    [("enter", Some(&phase.enter)), ("exit", phase.exit.as_ref())]
                {
                    let Some(trigger) = trigger else {
                        continue;
                    };
                    if let Some(svc) = trigger.service_name()
                        && !self.services.contains_key(svc)
                    {
                        anyhow::bail!(
                            "{}",
                            crate::suggest::unknown_name(
                                &format!("x-slurm.phases[{index}].{slot}.service"),
                                svc,
                                &service_names
                            )
                        );
                    }
                    if let PhaseTriggerSpec::Service {
                        service,
                        on: PhaseServiceEvent::Healthy,
                    } = trigger
                        && self
                            .services
                            .get(service)
                            .is_some_and(|spec| spec.readiness.is_none())
                    {
                        anyhow::bail!(
                            "x-slurm.phases[{index}] ('{}') {slot} trigger watches service '{service}' on: healthy, but service '{service}' has no readiness or healthcheck probe configured; add a readiness/healthcheck probe or use on: started",
                            phase.name
                        );
                    }
                }
            }
        }
        if !self.slurm.extract.is_empty() {
            let service_names: Vec<&str> = self.services.keys().map(String::as_str).collect();
            for (index, rule) in self.slurm.extract.iter().enumerate() {
                if !self.services.contains_key(&rule.service) {
                    anyhow::bail!(
                        "{}",
                        crate::suggest::unknown_name(
                            &format!("x-slurm.extract[{index}].service"),
                            &rule.service,
                            &service_names
                        )
                    );
                }
            }
        }
        Ok(())
    }
}
