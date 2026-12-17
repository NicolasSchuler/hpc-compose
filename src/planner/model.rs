use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::spec::{
    ReadinessSpec, ResourceProfile, RuntimeConfig, ServiceAssertSpec, ServiceDependency,
    ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig,
};

/// A normalized application plan derived from a compose file.
#[derive(Debug, Clone)]
pub struct Plan {
    /// Resolved application / job name.
    pub name: String,
    /// Project root directory containing the compose file.
    pub project_dir: PathBuf,
    /// Normalized path to the source compose file.
    pub spec_path: PathBuf,
    /// Selected container/host runtime configuration.
    pub runtime: RuntimeConfig,
    /// Shared cache root for base, prepared, and staged artifacts.
    pub cache_dir: PathBuf,
    /// Top-level Slurm allocation settings.
    pub slurm: SlurmConfig,
    /// Dependency-ordered list of normalized service plans.
    pub ordered_services: Vec<PlannedService>,
}

/// Optional inputs used while building a normalized plan.
#[derive(Debug, Clone, Default)]
pub struct PlanOptions {
    /// Cache directory to use when the compose spec omits `slurm.cache_dir`.
    pub cache_dir_default: Option<PathBuf>,
    /// Settings-defined Slurm resource profiles addressable through `slurm.resources`.
    pub resource_profiles: BTreeMap<String, ResourceProfile>,
    /// Project directory to use when the spec path is synthetic.
    pub project_dir_override: Option<PathBuf>,
    /// Allow planning against a synthetic spec path that does not exist on disk.
    pub allow_missing_spec_path: bool,
    /// Explicit home directory used for `~` expansion and the fallback
    /// `<home>/.cache/hpc-compose` cache path. When `None`, reads `$HOME`
    /// once at the planning boundary.
    pub home_dir: Option<PathBuf>,
}

/// A normalized service entry inside a [`Plan`].
#[derive(Debug, Clone)]
pub struct PlannedService {
    /// Compose service name.
    pub name: String,
    /// Resolved image source (`remote` URI or local image path).
    pub image: ImageSource,
    /// Normalized command/entrypoint execution mode.
    pub execution: ExecutionSpec,
    /// Optional resolved profiler/wrapper argv prepended to the service execution.
    pub wrap: Option<Vec<String>>,
    /// Resolved `KEY=VALUE` environment variables in launch order.
    pub environment: Vec<(String, String)>,
    /// Normalized bind-mount specifications (`host:container[:mode]`).
    pub volumes: Vec<String>,
    /// Container working directory override, if configured.
    pub working_dir: Option<String>,
    /// Mount container rootfs read-only when `true`.
    pub read_only: bool,
    /// Upstream service dependencies and completion conditions.
    pub depends_on: Vec<ServiceDependency>,
    /// Readiness probe configuration, if configured.
    pub readiness: Option<ReadinessSpec>,
    /// Post-run service assertion rules, if configured.
    pub assertions: Option<ServiceAssertSpec>,
    /// Restart and failure propagation policy for this service.
    pub failure_policy: ServiceFailurePolicy,
    /// Node placement geometry within the Slurm allocation.
    pub placement: ServicePlacement,
    /// Per-service Slurm step resource overrides.
    pub slurm: ServiceSlurmConfig,
    /// Optional prepared-image build recipe derived from `services.<svc>.prepare`.
    pub prepare: Option<PreparedImageSpec>,
}

/// Service placement mode inside one Slurm allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ServicePlacementMode {
    /// The service is pinned to the allocation's primary node.
    PrimaryNode,
    /// The service is pinned to an explicit subset of allocation nodes.
    Partitioned,
    /// The service spans the full allocation.
    Distributed,
}

impl ServicePlacementMode {
    /// Returns the stable label used in rendered scripts and runtime output.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::PrimaryNode => "primary_node",
            Self::Partitioned => "partitioned",
            Self::Distributed => "distributed",
        }
    }
}

/// The effective `srun` placement geometry for one service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ServicePlacement {
    /// Placement mode used for this service.
    pub mode: ServicePlacementMode,
    /// Number of nodes requested for the step.
    pub nodes: u32,
    /// Explicit task count for the step when one is requested.
    pub ntasks: Option<u32>,
    /// Explicit tasks-per-node count for the step when one is requested.
    pub ntasks_per_node: Option<u32>,
    /// Whether this step should be pinned to the primary node.
    pub pin_to_primary_node: bool,
    /// Zero-based allocation node indices selected for this step when known.
    pub node_indices: Option<Vec<u32>>,
    /// Zero-based allocation node indices excluded from this step.
    pub exclude_indices: Vec<u32>,
    /// Whether this step is allowed to overlap another service placement.
    pub allow_overlap: bool,
}

impl Default for ServicePlacement {
    fn default() -> Self {
        Self {
            mode: ServicePlacementMode::PrimaryNode,
            nodes: 1,
            ntasks: Some(1),
            ntasks_per_node: None,
            pin_to_primary_node: false,
            node_indices: None,
            exclude_indices: Vec::new(),
            allow_overlap: false,
        }
    }
}

/// Where a service image comes from after normalization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, schemars::JsonSchema)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum ImageSource {
    /// A local `.sqsh` or `.squashfs` file used directly at runtime.
    LocalSqsh(PathBuf),
    /// A local Apptainer/Singularity `.sif` file used directly at runtime.
    LocalSif(PathBuf),
    /// A remote image reference imported through Enroot.
    Remote(String),
    /// No container image because the service runs on the host runtime.
    Host,
}

/// The final command form passed to the runtime container.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, schemars::JsonSchema)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum ExecutionSpec {
    /// Use the image's default entrypoint and command.
    ImageDefault,
    /// Run a shell-form command.
    Shell(String),
    /// Run an exec-form argv vector.
    Exec(Vec<String>),
}

/// A normalized image prepare block attached to a service.
#[allow(missing_docs)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, schemars::JsonSchema)]
pub struct PreparedImageSpec {
    pub commands: Vec<String>,
    pub mounts: Vec<String>,
    pub env: Vec<(String, String)>,
    pub root: bool,
    pub force_rebuild: bool,
}
