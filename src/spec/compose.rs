//! Top-level compose spec model, runtime backend configuration, and validation.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use super::env::{EnvironmentSpec, ModuleEnvSpec, SoftwareEnvConfig};
use super::interpolate::{
    InterpolationMode, InterpolationVars, interpolate_optional_string, interpolate_vec_strings,
    job_time_variable_reference,
};
use super::observability::{PhaseServiceEvent, PhaseTriggerSpec};
use super::service::ServiceSpec;
use super::slurm::SlurmConfig;
use super::validation::{
    validate_mount_syntax, validate_safe_env_name, validate_sbatch_safe_string,
    validate_service_name,
};

/// Top-level compose file accepted by `hpc-compose`.
#[derive(Debug, Clone, Deserialize)]
pub struct ComposeSpec {
    /// Optional schema version (`"2"`).
    #[serde(default)]
    pub version: Option<String>,
    /// Optional application / Slurm job name.
    #[serde(default)]
    pub name: Option<String>,
    /// Top-level runtime backend and GPU visibility policy.
    #[serde(default)]
    pub runtime: RuntimeConfig,
    /// Top-level environment modules loaded in the batch script before hooks and steps.
    #[serde(default)]
    pub modules: ModuleEnvSpec,
    /// Optional top-level Spack environment view path activated in the batch script.
    #[serde(default)]
    pub spack: Option<String>,
    /// Shared container environment defaults folded beneath every service's
    /// `env_file:` and `environment:` (never exported to the outer batch shell).
    #[serde(default)]
    pub environment: EnvironmentSpec,
    /// Top-level `slurm` allocation, logging, cache, host env, and lifecycle settings.
    #[serde(default)]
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

/// Cryptographic verification method under `runtime.verify`.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeVerifyMethod {
    /// Select verifier automatically based on image source (`.sqsh` -> `ssh_sig`,
    /// `.sif` -> `apptainer` / `ssh_sig`, remote OCI -> `cosign` or `digest`).
    #[default]
    Auto,
    /// Enforce `@sha256:` digest pinning without invoking an external verifier.
    Digest,
    /// Detached OpenSSH `SSHSIG` sidecar (`<image>.sshsig`).
    SshSig,
    /// Air-gapped keyed or keyless OIDC `cosign verify` on remote OCI images.
    Cosign,
    /// Native `apptainer verify --local/--key` on `.sif` images.
    Apptainer,
}

/// Opt-in container verification policy (`runtime.verify`).
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RuntimeVerifyConfig {
    /// Enforcement mode (`off`, `warn`, `base`, or `strict`).
    #[serde(default)]
    pub policy: crate::trust::ContainerTrustPolicy,
    /// Verification mechanism (`auto`, `digest`, `ssh_sig`, `cosign`, or `apptainer`).
    #[serde(default)]
    pub method: RuntimeVerifyMethod,
    /// Public key path or `allowed_signers` path for offline verification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Expected certificate identity for keyless OIDC `cosign` verification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert_identity: Option<String>,
    /// Expected OIDC issuer URL for keyless `cosign` verification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert_oidc_issuer: Option<String>,
    /// Whether remote OCI references must include an immutable `@sha256:` digest pin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_digest: Option<bool>,
    /// Re-verify materialized container artifact digests at launch time.
    #[serde(default, skip_serializing_if = "is_false")]
    pub at_launch: bool,
}

impl RuntimeVerifyConfig {
    /// Returns `true` when remote OCI references must carry an explicit `@sha256:` pin.
    #[must_use]
    pub fn enforces_digest_pin(&self) -> bool {
        self.require_digest.unwrap_or(self.policy.is_enforcing())
            || matches!(self.method, RuntimeVerifyMethod::Digest)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.cert_identity.is_some() != self.cert_oidc_issuer.is_some() {
            bail!(
                "runtime.verify must set both `cert_identity` and `cert_oidc_issuer` together for keyless OIDC verification"
            );
        }
        if matches!(self.method, RuntimeVerifyMethod::Cosign)
            && self.policy.is_active()
            && self.key.is_none()
            && self.cert_identity.is_none()
        {
            bail!(
                "runtime.verify with method=cosign requires either `key` (offline keyed mode) or `cert_identity` + `cert_oidc_issuer`"
            );
        }
        Ok(())
    }
}

/// Opt-in portable container filesystem & user-namespace hardening (`runtime.isolation`).
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RuntimeIsolationConfig {
    /// Disable automatic `$HOME` bind-mounting when explicitly `false`
    /// (Pyxis `--no-container-mount-home`, Apptainer/Singularity `--no-home`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount_home: Option<bool>,
    /// Disable Pyxis root-remapping when explicitly `false`
    /// (`--no-container-remap-root`; Apptainer/Singularity are already unprivileged).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remap_root: Option<bool>,
}

impl RuntimeIsolationConfig {
    /// Returns `true` when any hardening flag explicitly requests container isolation.
    #[must_use]
    pub fn disables_any_default(&self) -> bool {
        self.mount_home == Some(false) || self.remap_root == Some(false)
    }
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// Top-level runtime backend configuration.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RuntimeConfig {
    /// Container or host execution backend (`pyxis`, `apptainer`, `singularity`, or `host`).
    #[serde(default)]
    pub backend: RuntimeBackend,
    /// GPU passthrough policy applied by container backends.
    #[serde(default)]
    pub gpu: RuntimeGpuPolicy,
    /// Optional container image verification policy (`runtime.verify`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify: Option<RuntimeVerifyConfig>,
    /// Optional container filesystem and user-namespace hardening settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolation: Option<RuntimeIsolationConfig>,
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
    fn reject_job_time_variables(&self) -> Result<()> {
        self.software_env().reject_job_time_variables("slurm.env")?;
        for (key, value) in self.environment.to_pairs()? {
            if let Some(var) = job_time_variable_reference(&value) {
                bail!(
                    "environment.{key} references ${var}, which is set only inside the running job, but this field is interpolated on the submission host when the spec is loaded and passed to the job literally; read ${var} at run time in a string-form command or script (for example `python train.py --rank ${var}`) or in the program itself"
                );
            }
        }
        Ok(())
    }

    pub(super) fn interpolate(
        &mut self,
        vars: &InterpolationVars,
        mode: InterpolationMode,
    ) -> Result<()> {
        interpolate_optional_string(&mut self.name, vars)?;
        if mode == InterpolationMode::Strict {
            self.reject_job_time_variables()?;
        }
        interpolate_vec_strings(&mut self.modules.load, vars)?;
        interpolate_optional_string(&mut self.spack, vars)?;
        self.environment.interpolate_values(vars)?;
        self.slurm.interpolate(vars)?;
        for (name, service) in &mut self.services {
            service
                .interpolate(vars, mode)
                .with_context(|| format!("failed to interpolate service '{name}'"))?;
        }
        Ok(())
    }

    /// Returns the normalized top-level host-side software environment assembled
    /// from `modules`, `spack`, and `slurm.env`.
    #[must_use]
    pub fn software_env(&self) -> SoftwareEnvConfig {
        SoftwareEnvConfig::from_v2_fields(&self.modules, self.spack.as_deref(), &self.slurm.env)
    }

    /// Runs full semantic validation and normalization of the spec.
    ///
    /// This is the interpolation-independent half of `load`: it validates every
    /// invariant the planner and renderer assume and normalizes services
    /// (script/command promotion). It is idempotent -- running it again on an
    /// already-normalized spec is a no-op and never errors -- so the planner
    /// can re-run it as an enforcement chokepoint even after `load` already
    /// validated once.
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
        self.environment.validate_names("environment")?;
        let top_software_env = self.software_env();
        top_software_env.validate("root")?;
        for (name, secret) in &self.secrets {
            secret.validate(name)?;
        }
        self.slurm.software_env = top_software_env;
        self.slurm.validate_with_pending_profile(pending)?;
        if let Some(verify) = &self.runtime.verify {
            verify.validate()?;
            if self.runtime.backend.is_host() && verify.policy.is_active() {
                bail!("runtime.verify is not supported with runtime.backend: host");
            }
        }
        if let Some(isolation) = &self.runtime.isolation
            && self.runtime.backend.is_host()
            && isolation.disables_any_default()
        {
            bail!("runtime.isolation is not supported with runtime.backend: host");
        }
        for (name, service) in &mut self.services {
            validate_service_name(name)?;
            if service.read_only && self.runtime.backend.is_host() {
                bail!(
                    "service '{name}' sets read_only: true, which is not supported with runtime.backend: host"
                );
            }
            if let Some(verify) = &self.runtime.verify
                && verify.policy.is_active()
                && let Some(image) = service.image.as_deref()
            {
                let trimmed = image.trim();
                let is_local_artifact = trimmed.starts_with('.')
                    || trimmed.starts_with('/')
                    || trimmed.starts_with('~')
                    || trimmed.ends_with(".sqsh")
                    || trimmed.ends_with(".squashfs")
                    || trimmed.ends_with(".sif");
                if !is_local_artifact {
                    if verify.policy.is_enforcing()
                        && (trimmed.starts_with("dockerd://") || trimmed.starts_with("podman://"))
                    {
                        bail!(
                            "service '{name}' image '{trimmed}' uses a local daemon scheme disallowed under enforcing runtime.verify policy '{}'",
                            verify.policy.as_str()
                        );
                    }
                    if verify.enforces_digest_pin() && !crate::trust::has_sha256_digest_pin(trimmed)
                    {
                        bail!(
                            "service '{name}' image '{trimmed}' must be pinned with an immutable @sha256:<64-hex> digest when runtime.verify requires digest pinning"
                        );
                    }
                }
            }
            service.normalize_script_and_command(name)?;
            if let Some(readiness) = &service.readiness {
                readiness.validate(name)?;
            }
            for (index, volume) in service.volumes.iter().enumerate() {
                validate_mount_syntax(volume, &format!("service '{name}' volumes[{index}]"))?;
            }
            service
                .environment
                .validate_names(&format!("service '{name}' environment"))?;
            let svc_software_env = service.software_env();
            svc_software_env.validate(&format!("service '{name}'"))?;
            if let Some(assertions) = &service.assertions {
                assertions.validate(name)?;
            }
            service.slurm.software_env = svc_software_env;
            service.slurm.validate(name)?;
            if let Some(prepare) = &service.prepare {
                prepare.validate(&format!("service '{name}' prepare"))?;
            }
        }
        let all_service_names: Vec<&str> = self.services.keys().map(String::as_str).collect();
        for (name, service) in &self.services {
            for dep in service.depends_on.entries()? {
                if !self.services.contains_key(&dep.name) {
                    let other_services: Vec<&str> = all_service_names
                        .iter()
                        .copied()
                        .filter(|candidate| *candidate != name.as_str())
                        .collect();
                    let defined_list = all_service_names.join(", ");
                    let help_text = if other_services.is_empty() {
                        format!(
                            "Defined services: {defined_list} (a service cannot depend on itself). Add '{}' under `services:` or remove it from `depends_on`.",
                            dep.name
                        )
                    } else if let Some(best) =
                        crate::suggest::nearest_default(&dep.name, &other_services)
                    {
                        format!("Did you mean \"{best}\"? Defined services: {defined_list}.")
                    } else {
                        format!(
                            "Defined services: {defined_list}. Add '{}' under `services:` or update `depends_on`.",
                            dep.name
                        )
                    };
                    return Err(crate::spec_error::SpecError::UndefinedDependency {
                        service: name.clone(),
                        dependency: dep.name,
                        help_text,
                    }
                    .into());
                }
            }
        }
        if let Some(complete_on) = &self.slurm.complete_on {
            let service_names: Vec<&str> = self.services.keys().map(String::as_str).collect();
            for driver in complete_on {
                if !self.services.contains_key(driver) {
                    anyhow::bail!(
                        "{}",
                        crate::suggest::unknown_name(
                            "slurm.complete_on service",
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
                        "service '{name}' sets assert.exit_code: 0, which conflicts with slurm.complete_on ([{drivers_display}]): companion services are stopped via signal by the supervisor once driver services complete"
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
                                &format!("slurm.phases[{index}].{slot}.service"),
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
                            "slurm.phases[{index}] ('{}') {slot} trigger watches service '{service}' on: healthy, but service '{service}' has no readiness probe configured; add a readiness probe or use on: started",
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
                            &format!("slurm.extract[{index}].service"),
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
