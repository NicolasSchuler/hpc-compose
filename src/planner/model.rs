//! Normalized planner data structures, execution forms, and ceiling estimates.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::spec::{
    ReadinessSpec, ResourceProfile, RuntimeConfig, ServiceAssertSpec, ServiceDependency,
    ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig, gres_gpu_count, parse_slurm_time_limit,
};

/// Upper-bound compute budget consumed if an allocation (or all tasks of a
/// finite `slurm.array` job) runs to its full `slurm.time` limit.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AllocationCeiling {
    /// Configured `slurm.time` walltime limit in hours (per task).
    pub wall_hours: f64,
    /// Worst-case GPU-hours (`total_gpus * wall_hours * array_tasks`) when GPU
    /// count is known.
    pub gpu_hours: Option<f64>,
    /// Worst-case CPU-hours (`total_cpus * wall_hours * array_tasks`) when CPU
    /// count is known.
    pub cpu_hours: Option<f64>,
}

/// Computes the total number of Slurm array tasks declared by a `slurm.array`
/// specification (for example `"0-9"` -> `10`, `"1,3,5-7"` -> `5`,
/// `"0-9%2"` -> `10`, `"0-10:2"` -> `6`).
///
/// Concurrency throttles (`%N`) limit simultaneously running tasks rather than
/// total compute consumed across the array, so they are validated and ignored
/// for the total task count. Returns `None` if `raw` is malformed or overflows.
fn slurm_array_task_count(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_whitespace) {
        return None;
    }
    let mut throttle_parts = trimmed.split('%');
    let indexes = throttle_parts.next()?;
    if let Some(limit) = throttle_parts.next() {
        if throttle_parts.next().is_some() {
            return None;
        }
        let parsed_limit = parse_ascii_u64(limit)?;
        if parsed_limit == 0 {
            return None;
        }
    }
    if indexes.is_empty() {
        return None;
    }

    let mut total: u64 = 0;
    for item in indexes.split(',') {
        if item.is_empty() {
            return None;
        }
        let mut step_parts = item.split(':');
        let range = step_parts.next()?;
        let step = match step_parts.next() {
            Some(raw_step) => {
                if step_parts.next().is_some() {
                    return None;
                }
                let parsed = parse_ascii_u64(raw_step)?;
                if parsed == 0 {
                    return None;
                }
                Some(parsed)
            }
            None => None,
        };

        let mut range_parts = range.split('-');
        let start = parse_ascii_u64(range_parts.next()?)?;
        let item_count = match range_parts.next() {
            Some(raw_end) => {
                if range_parts.next().is_some() {
                    return None;
                }
                let end = parse_ascii_u64(raw_end)?;
                if end < start {
                    return None;
                }
                let step = step.unwrap_or(1);
                ((end - start) / step).checked_add(1)?
            }
            None => {
                if step.is_some() {
                    return None;
                }
                1
            }
        };
        total = total.checked_add(item_count)?;
    }
    (total > 0).then_some(total)
}

fn parse_ascii_u64(raw: &str) -> Option<u64> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u64>().ok()
}

impl AllocationCeiling {
    /// Computes the upper-bound compute budget for a Slurm allocation config,
    /// scaling totals by the declared `slurm.array` task count when set.
    ///
    /// Returns `None` when `slurm.time` is unset/unparseable/zero, when
    /// `slurm.array` is malformed, or when neither a GPU count nor a CPU count
    /// can be derived from the allocation.
    #[must_use]
    pub fn from_slurm(slurm: &SlurmConfig) -> Option<Self> {
        let time_raw = slurm.time.as_deref()?;
        let secs = parse_slurm_time_limit(time_raw).ok()?;
        if secs == 0 {
            return None;
        }
        let array_tasks = match slurm.array.as_deref() {
            Some(raw) => slurm_array_task_count(raw)?,
            None => 1,
        };
        let wall_hours = secs as f64 / 3_600.0;
        let nodes = u64::from(slurm.allocation_nodes().max(1));
        let explicit_tasks = slurm.ntasks.filter(|&n| n > 0).map(u64::from).or_else(|| {
            slurm
                .ntasks_per_node
                .filter(|&n| n > 0)
                .map(|per_node| u64::from(per_node).saturating_mul(nodes))
        });

        let gpus_total = slurm
            .gres
            .as_deref()
            .and_then(gres_gpu_count)
            .map(|per_node| u64::from(per_node).saturating_mul(nodes))
            .or_else(|| slurm.gpus.map(u64::from))
            .or_else(|| {
                slurm
                    .gpus_per_node
                    .map(|per_node| u64::from(per_node).saturating_mul(nodes))
            })
            .or_else(|| {
                slurm.gpus_per_task.and_then(|per_task| {
                    let tasks = explicit_tasks.or_else(|| (nodes == 1).then_some(1))?;
                    Some(u64::from(per_task).saturating_mul(tasks))
                })
            })
            .filter(|&count| count > 0);

        let cpus_total = if let Some(cpus_per_task) = slurm.cpus_per_task.filter(|&c| c > 0) {
            let tasks = explicit_tasks.unwrap_or(nodes);
            Some(tasks.saturating_mul(u64::from(cpus_per_task)))
        } else if let Some(cpus_per_gpu) = slurm.cpus_per_gpu.filter(|&c| c > 0) {
            gpus_total.map(|gpus| gpus.saturating_mul(u64::from(cpus_per_gpu)))
        } else {
            explicit_tasks
        }
        .filter(|&count| count > 0);

        let gpu_hours = gpus_total.map(|count| count as f64 * wall_hours * array_tasks as f64);
        let cpu_hours = cpus_total.map(|count| count as f64 * wall_hours * array_tasks as f64);
        if gpu_hours.is_none() && cpu_hours.is_none() {
            return None;
        }
        Some(Self {
            wall_hours,
            gpu_hours,
            cpu_hours,
        })
    }
}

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

impl Plan {
    /// Returns the worst-case GPU-hour and CPU-hour ceiling for this plan's
    /// Slurm allocation when `slurm.time` and at least one compute budget are
    /// declared.
    #[must_use]
    pub fn allocation_ceiling(&self) -> Option<AllocationCeiling> {
        AllocationCeiling::from_slurm(&self.slurm)
    }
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

impl ImageSource {
    /// Returns the local container image path and canonical extension
    /// (`".sqsh"` or `".sif"`) when this source points to a local image file.
    #[must_use]
    pub fn local_path_and_ext(&self) -> Option<(&Path, &'static str)> {
        match self {
            Self::LocalSqsh(path) => Some((path.as_path(), ".sqsh")),
            Self::LocalSif(path) => Some((path.as_path(), ".sif")),
            Self::Remote(_) | Self::Host => None,
        }
    }

    /// Returns `true` when this source references a local `.sqsh` or `.sif` file.
    #[must_use]
    pub fn is_local(&self) -> bool {
        self.local_path_and_ext().is_some()
    }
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
///
/// ## `force_rebuild` handshake with [`crate::runtime_plan`]
///
/// During planning, [`crate::planner`] sets [`Self::force_rebuild`] to
/// `!mounts.is_empty()` as a conservative default so prepared images that depend
/// on mounted host inputs are never reused stale if those inputs cannot be
/// fingerprinted. When [`crate::runtime_plan::build_runtime_plan`] or
/// [`crate::runtime_plan::build_runtime_plan_with_fingerprinter`] subsequently
/// fingerprints every host source in [`Self::mounts`] locally, it folds those
/// content digests into the prepared cache key and clears `force_rebuild` to
/// `false` so unchanged inputs hit the prepared cache. If any mount source is
/// missing, unreadable, outside the walk safety bounds, or mount fingerprinting
/// is skipped (for example during pure static analysis), `force_rebuild` stays
/// `true` to preserve conservative rebuild-on-prepare behavior.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, schemars::JsonSchema)]
pub struct PreparedImageSpec {
    /// Shell commands executed sequentially inside the container during image preparation.
    pub commands: Vec<String>,
    /// Normalized `host:container[:mode]` bind mounts exposed while running prepare commands.
    pub mounts: Vec<String>,
    /// Resolved `KEY=VALUE` environment variables passed to prepare commands.
    pub env: Vec<(String, String)>,
    /// Whether prepare commands run with container root privileges.
    pub root: bool,
    /// Forces prepared-image rebuild instead of cache reuse when mounted host
    /// inputs cannot be content-fingerprinted; initialized to
    /// `!mounts.is_empty()` by the planner and cleared by `runtime_plan` once
    /// all `mounts` have verified local content digests.
    pub force_rebuild: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan_with_slurm(slurm: SlurmConfig) -> Plan {
        Plan {
            name: "ceiling-test".into(),
            project_dir: PathBuf::from("/project"),
            spec_path: PathBuf::from("/project/compose.yaml"),
            runtime: RuntimeConfig::default(),
            cache_dir: PathBuf::from("/cache"),
            slurm,
            ordered_services: Vec::new(),
        }
    }

    #[test]
    fn allocation_ceiling_returns_none_without_time_or_known_resources() {
        assert_eq!(AllocationCeiling::from_slurm(&SlurmConfig::default()), None);
        assert_eq!(
            AllocationCeiling::from_slurm(&SlurmConfig {
                gpus: Some(2),
                cpus_per_task: Some(8),
                ..SlurmConfig::default()
            }),
            None
        );
        assert_eq!(
            AllocationCeiling::from_slurm(&SlurmConfig {
                time: Some("01:00:00".into()),
                ..SlurmConfig::default()
            }),
            None
        );
        assert_eq!(
            AllocationCeiling::from_slurm(&SlurmConfig {
                time: Some("00:00:00".into()),
                gpus: Some(1),
                ..SlurmConfig::default()
            }),
            None
        );
    }

    #[test]
    fn allocation_ceiling_computes_gpu_and_cpu_hours_across_slurm_forms() {
        let single_gpu = plan_with_slurm(SlurmConfig {
            time: Some("01:00:00".into()),
            gpus: Some(1),
            cpus_per_task: Some(8),
            ..SlurmConfig::default()
        });
        assert_eq!(
            single_gpu.allocation_ceiling(),
            Some(AllocationCeiling {
                wall_hours: 1.0,
                gpu_hours: Some(1.0),
                cpu_hours: Some(8.0),
            })
        );

        // Multi-node gpus_per_node + ntasks_per_node + cpus_per_task.
        let multi_node = SlurmConfig {
            time: Some("02:00:00".into()),
            nodes: Some(2),
            gpus_per_node: Some(4),
            ntasks_per_node: Some(4),
            cpus_per_task: Some(2),
            ..SlurmConfig::default()
        };
        assert_eq!(
            AllocationCeiling::from_slurm(&multi_node),
            Some(AllocationCeiling {
                wall_hours: 2.0,
                gpu_hours: Some(16.0),
                cpu_hours: Some(32.0),
            })
        );

        // GPU GRES scales by node count, and cpus_per_gpu derives CPU hours.
        let gres_job = SlurmConfig {
            time: Some("30".into()),
            nodes: Some(2),
            gres: Some("gpu:h100:4".into()),
            cpus_per_gpu: Some(6),
            ..SlurmConfig::default()
        };
        assert_eq!(
            AllocationCeiling::from_slurm(&gres_job),
            Some(AllocationCeiling {
                wall_hours: 0.5,
                gpu_hours: Some(4.0),
                cpu_hours: Some(24.0),
            })
        );

        // CPU-only job with non-GPU gres produces cpu_hours only.
        let cpu_only = SlurmConfig {
            time: Some("1-00:00:00".into()),
            ntasks: Some(4),
            cpus_per_task: Some(2),
            gres: Some("nvme:1".into()),
            ..SlurmConfig::default()
        };
        assert_eq!(
            AllocationCeiling::from_slurm(&cpu_only),
            Some(AllocationCeiling {
                wall_hours: 24.0,
                gpu_hours: None,
                cpu_hours: Some(192.0),
            })
        );

        // GPU-only job without explicit CPU declarations omits cpu_hours.
        let gpu_only = SlurmConfig {
            time: Some("00:30:00".into()),
            gpus_per_node: Some(2),
            ..SlurmConfig::default()
        };
        assert_eq!(
            AllocationCeiling::from_slurm(&gpu_only),
            Some(AllocationCeiling {
                wall_hours: 0.5,
                gpu_hours: Some(1.0),
                cpu_hours: None,
            })
        );

        // gpus_per_task and bare ntasks (1 CPU per task default).
        let per_task = SlurmConfig {
            time: Some("02:00:00".into()),
            ntasks: Some(4),
            gpus_per_task: Some(1),
            ..SlurmConfig::default()
        };
        assert_eq!(
            AllocationCeiling::from_slurm(&per_task),
            Some(AllocationCeiling {
                wall_hours: 2.0,
                gpu_hours: Some(8.0),
                cpu_hours: Some(8.0),
            })
        );
    }

    #[test]
    fn allocation_ceiling_scales_by_slurm_array_task_count() {
        assert_eq!(slurm_array_task_count("0"), Some(1));
        assert_eq!(slurm_array_task_count("0-9"), Some(10));
        assert_eq!(slurm_array_task_count("1,3,5-7"), Some(5));
        assert_eq!(slurm_array_task_count("0-9%2"), Some(10));
        assert_eq!(slurm_array_task_count("0-10:2"), Some(6));
        assert_eq!(slurm_array_task_count("0-9:2"), Some(5));
        assert_eq!(slurm_array_task_count(""), None);
        assert_eq!(slurm_array_task_count("5-2"), None);
        assert_eq!(slurm_array_task_count("0-9%0"), None);
        assert_eq!(slurm_array_task_count("0-9:0"), None);
        assert_eq!(slurm_array_task_count("0:2"), None);

        let array_job = SlurmConfig {
            time: Some("01:00:00".into()),
            gpus: Some(1),
            cpus_per_task: Some(8),
            array: Some("0-9".into()),
            ..SlurmConfig::default()
        };
        assert_eq!(
            AllocationCeiling::from_slurm(&array_job),
            Some(AllocationCeiling {
                wall_hours: 1.0,
                gpu_hours: Some(10.0),
                cpu_hours: Some(80.0),
            })
        );

        let stepped_throttled = SlurmConfig {
            time: Some("00:30:00".into()),
            gpus: Some(2),
            cpus_per_task: Some(4),
            array: Some("0-10:2%3".into()),
            ..SlurmConfig::default()
        };
        assert_eq!(
            AllocationCeiling::from_slurm(&stepped_throttled),
            Some(AllocationCeiling {
                wall_hours: 0.5,
                gpu_hours: Some(6.0),
                cpu_hours: Some(12.0),
            })
        );

        let malformed_array = SlurmConfig {
            time: Some("01:00:00".into()),
            gpus: Some(1),
            array: Some("9-0".into()),
            ..SlurmConfig::default()
        };
        assert_eq!(AllocationCeiling::from_slurm(&malformed_array), None);
    }

    #[test]
    fn image_source_local_helpers_classify_all_variants() {
        let sqsh = ImageSource::LocalSqsh(PathBuf::from("/images/app.sqsh"));
        assert!(sqsh.is_local());
        assert_eq!(
            sqsh.local_path_and_ext(),
            Some((Path::new("/images/app.sqsh"), ".sqsh"))
        );

        let sif = ImageSource::LocalSif(PathBuf::from("/images/app.sif"));
        assert!(sif.is_local());
        assert_eq!(
            sif.local_path_and_ext(),
            Some((Path::new("/images/app.sif"), ".sif"))
        );

        let remote = ImageSource::Remote("docker://alpine:3.20".into());
        assert!(!remote.is_local());
        assert_eq!(remote.local_path_and_ext(), None);

        assert!(!ImageSource::Host.is_local());
        assert_eq!(ImageSource::Host.local_path_and_ext(), None);
    }
}
