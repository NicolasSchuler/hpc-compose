//! First-class MPI step configuration and host MPI binding declarations.

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use super::env::EnvironmentSpec;
use super::interpolate::{InterpolationVars, interpolate_vec_strings};
use super::validation::{validate_mount_syntax, validate_positive_u32};

/// First-class MPI launch configuration for one service step.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MpiConfig {
    /// Exact Slurm `srun --mpi=<type>` plugin token (for example `pmix` or `pmi2`).
    #[serde(rename = "type")]
    pub mpi_type: MpiType,
    /// Optional high-level MPI compatibility profile (`openmpi`, `mpich`, `intel_mpi`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<MpiProfile>,
    /// Explicit MPI implementation family override used for diagnostics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub implementation: Option<MpiImplementation>,
    /// Expected total MPI rank count validated against resolved step task geometry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_ranks: Option<u32>,
    /// Optional host MPI bind mounts and environment overrides injected into containers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_mpi: Option<HostMpiConfig>,
}

/// MPI compatibility profile used for validation and diagnostics.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MpiProfile {
    /// Open MPI with Slurm PMI/PMIx launch.
    Openmpi,
    /// MPICH with Slurm PMI/PMIx launch.
    Mpich,
    /// Intel MPI with Slurm PMI-2 launch.
    IntelMpi,
}

impl MpiProfile {
    /// Returns the config spelling for this profile.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Openmpi => "openmpi",
            Self::Mpich => "mpich",
            Self::IntelMpi => "intel_mpi",
        }
    }

    /// Returns the matching MPI implementation family for this profile.
    #[must_use]
    pub fn implementation(self) -> MpiImplementation {
        match self {
            Self::Openmpi => MpiImplementation::Openmpi,
            Self::Mpich => MpiImplementation::Mpich,
            Self::IntelMpi => MpiImplementation::IntelMpi,
        }
    }
}

/// Slurm MPI plugin type used for `srun --mpi=<type>`.
#[derive(Debug, Clone, PartialEq, Eq, schemars::JsonSchema)]
pub struct MpiType(String);

impl MpiType {
    /// Builds an MPI type from an exact `srun --mpi` plugin token.
    ///
    /// # Errors
    ///
    /// Returns an error when the value is empty or not a safe single CLI token.
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_mpi_type_token(&value)?;
        Ok(Self(value))
    }

    /// Returns the exact value passed to `srun --mpi`.
    #[must_use]
    pub fn as_srun_value(&self) -> &str {
        self.0.as_str()
    }
}

impl Serialize for MpiType {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_srun_value())
    }
}

impl<'de> Deserialize<'de> for MpiType {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

/// MPI implementation family used by a service image or host bind path.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum MpiImplementation {
    /// Open MPI.
    Openmpi,
    /// MPICH.
    Mpich,
    /// Intel MPI.
    IntelMpi,
    /// MVAPICH2.
    Mvapich2,
    /// Cray MPI.
    CrayMpi,
    /// HPE MPI.
    HpeMpi,
    /// Implementation is intentionally unspecified.
    #[default]
    Unknown,
}

impl MpiImplementation {
    /// Returns the config spelling for this MPI implementation.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Openmpi => "openmpi",
            Self::Mpich => "mpich",
            Self::IntelMpi => "intel_mpi",
            Self::Mvapich2 => "mvapich2",
            Self::CrayMpi => "cray_mpi",
            Self::HpeMpi => "hpe_mpi",
            Self::Unknown => "unknown",
        }
    }
}

/// Host MPI installation bindings injected into a containerized MPI service.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HostMpiConfig {
    /// Bind-mount specifications exposing host MPI libraries into the container.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bind_paths: Vec<String>,
    /// Extra environment variables exported to wire host MPI libraries inside the container.
    #[serde(default, skip_serializing_if = "EnvironmentSpec::is_none")]
    pub env: EnvironmentSpec,
}

impl MpiConfig {
    /// Returns the explicit implementation or the implementation implied by a profile.
    #[must_use]
    pub fn resolved_implementation(&self) -> Option<MpiImplementation> {
        self.implementation
            .or_else(|| self.profile.map(MpiProfile::implementation))
    }

    pub(super) fn validate(&self, service_name: &str) -> Result<()> {
        if let (Some(profile), Some(implementation)) = (self.profile, self.implementation)
            && profile.implementation() != implementation
        {
            bail!(
                "service '{service_name}' slurm.mpi.profile={} conflicts with slurm.mpi.implementation={}",
                profile.as_str(),
                implementation.as_str()
            );
        }
        validate_positive_u32(
            self.expected_ranks,
            &format!("service '{service_name}' slurm.mpi.expected_ranks"),
        )?;
        if let Some(host_mpi) = &self.host_mpi {
            host_mpi.validate(service_name)?;
        }
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        if let Some(host_mpi) = &mut self.host_mpi {
            host_mpi.interpolate(vars)?;
        }
        Ok(())
    }
}

impl HostMpiConfig {
    fn validate(&self, service_name: &str) -> Result<()> {
        for (index, mount) in self.bind_paths.iter().enumerate() {
            validate_mount_syntax(
                mount,
                &format!("service '{service_name}' slurm.mpi.host_mpi.bind_paths[{index}]"),
            )?;
        }
        self.env
            .validate_names(&format!("service '{service_name}' slurm.mpi.host_mpi.env"))?;
        Ok(())
    }

    fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        interpolate_vec_strings(&mut self.bind_paths, vars)?;
        self.env.interpolate_values(vars)?;
        Ok(())
    }
}

fn validate_mpi_type_token(value: &str) -> Result<()> {
    if value.is_empty() {
        bail!("slurm.mpi.type must not be empty");
    }
    if value.starts_with('-') {
        bail!("slurm.mpi.type must not start with '-'");
    }
    if !value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b'+'))
    {
        bail!(
            "slurm.mpi.type must be a safe single CLI token using letters, numbers, '_', '-', '.', or '+'"
        );
    }
    Ok(())
}
