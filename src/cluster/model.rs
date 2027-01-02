//! Cluster-internal layer 0: pure data models and policy schema types for
//! generated and site-maintained cluster profiles.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::diagnostics::Report;
use crate::spec::{MpiImplementation, MpiProfile};

/// Relative location of the generated cluster profile.
pub(crate) const CLUSTER_PROFILE_RELATIVE_PATH: &str = ".hpc-compose/cluster.toml";

pub(super) const CLUSTER_PROFILE_SCHEMA_VERSION: u32 = 1;
const DEFAULT_RDZV_PORT_BASE: u16 = 29_500;
const DEFAULT_RDZV_PORT_SPAN: u16 = 1_000;

/// Complete generated cluster profile.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ClusterProfile {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub generated_at_unix: Option<u64>,
    #[serde(default)]
    pub slurm_version: Option<String>,
    #[serde(default)]
    pub mpi_types: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mpi_installations: Vec<MpiInstallationProfile>,
    #[serde(default)]
    pub partitions: Vec<PartitionProfile>,
    #[serde(default)]
    pub qos: Vec<String>,
    #[serde(default)]
    pub gpu_models: Vec<String>,
    #[serde(default)]
    pub runtimes: RuntimeAvailability,
    #[serde(default)]
    pub shared_cache_paths: Vec<String>,
    #[serde(default)]
    pub distributed: DistributedProfile,
    #[serde(default)]
    pub site: SiteProfile,
    #[serde(default)]
    pub software: SoftwareProfile,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filesystems: Vec<FilesystemProfile>,
    #[serde(default)]
    pub gpu: GpuProfile,
    #[serde(default)]
    pub network: NetworkProfile,
    #[serde(default)]
    pub containers: ContainerPolicyProfile,
    #[serde(default)]
    pub slurm: SlurmPolicyProfile,
}

/// Best-effort MPI installation snapshot discovered from the login-node environment.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MpiInstallationProfile {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub implementation: MpiImplementation,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub mpi_types: Vec<String>,
    #[serde(default)]
    pub bin_dir: Option<String>,
    #[serde(default)]
    pub lib_dir: Option<String>,
    #[serde(default)]
    pub bind_paths: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub pmi_library: Option<String>,
    /// Marks a human-maintained (for example module-only) MPI installation that
    /// live probing cannot auto-discover. Manual entries are preserved during
    /// `doctor cluster-report` refreshes and skipped during capability drift checks.
    #[serde(default, skip_serializing_if = "is_false")]
    pub manual: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Per-partition capability snapshot.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PartitionProfile {
    pub name: String,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub max_time: Option<String>,
    #[serde(default)]
    pub default_time: Option<String>,
    #[serde(default)]
    pub nodes: Option<u32>,
    #[serde(default)]
    pub cpus_per_node: Option<u32>,
    #[serde(default)]
    pub gres: Option<String>,
    #[serde(default)]
    pub features: Vec<String>,
    #[serde(default)]
    pub qos: Vec<String>,
    #[serde(default)]
    pub default_qos: Option<String>,
}

/// Runtime backend availability snapshot.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RuntimeAvailability {
    #[serde(default)]
    pub pyxis: bool,
    #[serde(default)]
    pub enroot: bool,
    #[serde(default)]
    pub apptainer: bool,
    #[serde(default)]
    pub singularity: bool,
    #[serde(default = "default_true")]
    pub host: bool,
}

/// Distributed ML launch defaults and fabric environment captured for a cluster.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DistributedProfile {
    #[serde(default)]
    pub rdzv_port: Option<u16>,
    #[serde(default)]
    pub rdzv_port_base: Option<u16>,
    #[serde(default)]
    pub rdzv_port_span: Option<u16>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

impl DistributedProfile {
    pub(crate) fn effective_rdzv_port_base(&self) -> u16 {
        self.rdzv_port_base.unwrap_or(DEFAULT_RDZV_PORT_BASE)
    }

    pub(crate) fn effective_rdzv_port_span(&self) -> u16 {
        self.rdzv_port_span.unwrap_or(DEFAULT_RDZV_PORT_SPAN)
    }
}

/// Human-maintained site metadata for support-team distributed profiles.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SiteProfile {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub support_url: Option<String>,
    #[serde(default)]
    pub contact: Option<String>,
}

/// Site software stacks that can be loaded through modules or path views.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SoftwareProfile {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub modules: Vec<SoftwareModuleProfile>,
}

/// One module or software stack advertised by a site profile.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SoftwareModuleProfile {
    pub name: String,
    #[serde(default)]
    pub implementation: Option<String>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

/// Shared filesystem or scratch hint advertised by a site profile.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FilesystemProfile {
    pub path: String,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub quota_hint: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
}

/// GPU and accelerator facts that are stable enough to document for users.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GpuProfile {
    #[serde(default)]
    pub vendor: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub mig_profiles: Vec<String>,
    #[serde(default)]
    pub cuda_driver: Option<String>,
    #[serde(default)]
    pub rocm_driver: Option<String>,
}

/// Network fabric hints for distributed frameworks and collectives.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NetworkProfile {
    #[serde(default)]
    pub preferred_interfaces: Vec<String>,
    #[serde(default)]
    pub nccl_env: BTreeMap<String, String>,
    #[serde(default)]
    pub ucx_env: BTreeMap<String, String>,
    #[serde(default)]
    pub ofi_env: BTreeMap<String, String>,
    #[serde(default)]
    pub ray_env: BTreeMap<String, String>,
    #[serde(default)]
    pub dask_env: BTreeMap<String, String>,
}

/// Container runtime and registry policy hints.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ContainerPolicyProfile {
    #[serde(default)]
    pub approved_backends: Vec<String>,
    #[serde(default)]
    pub registry_mirrors: BTreeMap<String, String>,
    #[serde(default)]
    pub required_env: BTreeMap<String, String>,
    #[serde(default)]
    pub required_bind_paths: Vec<String>,
}

/// Slurm defaults and requirements recommended by the site profile.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SlurmPolicyProfile {
    #[serde(default)]
    pub defaults: BTreeMap<String, String>,
    #[serde(default)]
    pub required: BTreeMap<String, String>,
}

/// One cluster-profile compatibility warning.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterValidationWarning {
    pub message: String,
    pub remediation: Option<String>,
}

/// Structured record of which capability probes failed during local cluster
/// profile generation so drift checks do not scrape human diagnostic text.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct IncompleteClusterProbes {
    /// `sinfo` or `scontrol show partition` failed.
    pub partitions: bool,
    /// Both `sbatch --version` and `srun --version` failed.
    pub slurm_version: bool,
    /// `srun --mpi=list` failed.
    pub mpi_types: bool,
}

/// Result of generating a cluster profile.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct ClusterReportGeneration {
    pub profile: ClusterProfile,
    pub diagnostics: Report,
    #[serde(skip)]
    pub incomplete_probes: IncompleteClusterProbes,
}

fn default_schema_version() -> u32 {
    CLUSTER_PROFILE_SCHEMA_VERSION
}

fn default_true() -> bool {
    true
}

impl Default for ClusterProfile {
    fn default() -> Self {
        Self {
            schema_version: CLUSTER_PROFILE_SCHEMA_VERSION,
            generated_at_unix: None,
            slurm_version: None,
            mpi_types: Vec::new(),
            mpi_installations: Vec::new(),
            partitions: Vec::new(),
            qos: Vec::new(),
            gpu_models: Vec::new(),
            runtimes: RuntimeAvailability::default(),
            shared_cache_paths: Vec::new(),
            distributed: DistributedProfile::default(),
            site: SiteProfile::default(),
            software: SoftwareProfile::default(),
            filesystems: Vec::new(),
            gpu: GpuProfile::default(),
            network: NetworkProfile::default(),
            containers: ContainerPolicyProfile::default(),
            slurm: SlurmPolicyProfile::default(),
        }
    }
}

/// Returns whether an `srun --mpi` token is a preferred match for an MPI profile.
#[must_use]
pub(crate) fn mpi_type_compatible_with_profile(profile: MpiProfile, mpi_type: &str) -> bool {
    match profile {
        MpiProfile::Openmpi => mpi_type == "pmi2" || mpi_type.starts_with("pmix"),
        MpiProfile::Mpich => mpi_type == "pmi2" || mpi_type.starts_with("pmix"),
        MpiProfile::IntelMpi => mpi_type == "pmi2",
    }
}
