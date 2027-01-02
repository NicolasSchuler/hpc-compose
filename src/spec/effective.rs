//! Materialized effective compose configuration snapshots for `config` and resume diffs.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::Result;
use serde::{Deserialize, Serialize};

use super::compose::{ComposeSpec, RuntimeConfig};
use super::env::ModuleEnvSpec;
use super::healthcheck::ReadinessSpec;
use super::migrate_v1::parse_upgraded_snapshot_yaml;
use super::mpi::MpiConfig;
use super::observability::{
    DEFAULT_CPU_WATCHDOG_COMPUTE_BELOW_PCT, DEFAULT_CPU_WATCHDOG_WINDOW_SECONDS,
    DEFAULT_GPU_WATCHDOG_COMPUTE_BELOW_PCT, DEFAULT_GPU_WATCHDOG_WINDOW_SECONDS,
    DEFAULT_WATCHDOG_MEMORY_RESIDENT_ABOVE_PCT, ExtractRuleSpec, MetricsCollector, NotifyEvent,
    PhaseSpec, WatchdogAction, WatchdogConfig, WatchdogResourceConfig, normalize_notify_events,
};
use super::service::{CommandSpec, DependencyCondition, ServiceAssertSpec};
use super::slurm::{
    JobDependencyCondition, ParallelismConfig, ServiceEventHookSpec, ServiceFailureMode,
    ServiceFailurePolicy, ServiceHookSpec, ServicePlacementSpec, ServiceSlurmConfig, SlurmConfig,
};
use super::storage::{
    ArtifactBundleSpec, ArtifactCollectPolicy, BurstBufferConfig, CleanupConfig, ResumeConfig,
    ScratchConfig, ServiceScratchConfig, StageInConfig, StageOutConfig, is_default_cleanup,
};
use super::validation::SpecDuration;

/// Stable, fully interpolated config surface used by `hpc-compose config`
/// and persisted for resume-diff checks.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveComposeConfig {
    /// Optional application or Slurm job name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Resolved runtime backend, GPU policy, verification, and isolation settings.
    pub runtime: RuntimeConfig,
    /// Top-level environment modules loaded before hooks and service steps.
    #[serde(default, skip_serializing_if = "ModuleEnvSpec::is_empty")]
    pub modules: ModuleEnvSpec,
    /// Optional top-level Spack environment view path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spack: Option<String>,
    /// Top-level default container environment variables folded beneath services.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, String>,
    /// Materialized top-level Slurm allocation settings.
    pub slurm: EffectiveSlurmConfig,
    /// Materialized per-service configurations keyed by service name.
    pub services: BTreeMap<String, EffectiveServiceConfig>,
}

/// Stable top-level `slurm` config with defaults materialized.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveSlurmConfig {
    /// Optional named resource profile from settings applied to this allocation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resources: Option<String>,
    /// Explicit Slurm `--job-name` override.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_name: Option<String>,
    /// Target Slurm `--partition`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    /// Slurm billing `--account`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    /// Slurm quality of service (`--qos`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub qos: Option<String>,
    /// Slurm reservation name (`--reservation`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reservation: Option<String>,
    /// Slurm software `--licenses` request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub licenses: Option<String>,
    /// Slurm walltime limit (`--time`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time: Option<String>,
    /// Requested allocation node count (`--nodes`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nodes: Option<u32>,
    /// Requested total task count (`--ntasks`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ntasks: Option<u32>,
    /// Requested tasks per node (`--ntasks-per-node`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ntasks_per_node: Option<u32>,
    /// Requested CPUs per task (`--cpus-per-task`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpus_per_task: Option<u32>,
    /// Requested memory per node (`--mem`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem: Option<String>,
    /// Generic resource request (`--gres`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gres: Option<String>,
    /// Total GPU count (`--gpus`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus: Option<u32>,
    /// GPUs per node (`--gpus-per-node`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus_per_node: Option<u32>,
    /// GPUs per task (`--gpus-per-task`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus_per_task: Option<u32>,
    /// CPUs per GPU (`--cpus-per-gpu`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpus_per_gpu: Option<u32>,
    /// Memory per GPU (`--mem-per-gpu`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_per_gpu: Option<String>,
    /// GPU binding policy (`--gpu-bind`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_bind: Option<String>,
    /// CPU binding policy (`--cpu-bind`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_bind: Option<String>,
    /// Memory binding policy (`--mem-bind`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_bind: Option<String>,
    /// Task distribution policy (`--distribution`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub distribution: Option<String>,
    /// Slurm compute/memory hint (`--hint`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    /// Node feature constraint expression (`--constraint`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub constraint: Option<String>,
    /// Batch stdout log pattern (`--output`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    /// Batch stderr log pattern (`--error`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Slurm working directory (`--chdir`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chdir: Option<String>,
    /// Slurm job array expression (`--array`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub array: Option<String>,
    /// Resolved scheduler-level job dependency (`--dependency`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dependency: Option<EffectiveJobDependency>,
    /// Explicit `--requeue` / `--no-requeue` policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requeue: Option<bool>,
    /// Early-warning `--signal` configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<super::slurm::SignalConfig>,
    /// Host-side environment variables exported in the batch script.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Resolved shared cache directory for container artifacts and staged inputs.
    pub cache_dir: String,
    /// Optional prepare-time temporary extraction directory (`ENROOT_TEMP_PATH`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enroot_temp_dir: Option<String>,
    /// Optional shared directory override for per-job runtime state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_root: Option<String>,
    /// Per-job runtime-cache cleanup policy during teardown.
    #[serde(default, skip_serializing_if = "is_default_cleanup")]
    pub cleanup: CleanupConfig,
    /// Optional job-level scratch storage configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scratch: Option<ScratchConfig>,
    /// Stage-in mappings executed before service launch.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub stage_in: Vec<StageInConfig>,
    /// Stage-out mappings executed during batch teardown.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub stage_out: Vec<StageOutConfig>,
    /// Optional site-specific burst-buffer directives.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burst_buffer: Option<BurstBufferConfig>,
    /// Materialized telemetry sampler configuration, if enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<EffectiveMetricsConfig>,
    /// Materialized idle-resource watchdog configuration, if enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub watchdog: Option<EffectiveWatchdogConfig>,
    /// Materialized teardown artifact export configuration, if enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifacts: Option<EffectiveArtifactsConfig>,
    /// Optional shared checkpoint resume directory configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<ResumeConfig>,
    /// Materialized Slurm email notification configuration, if enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notify: Option<EffectiveNotifyConfig>,
    /// Shell commands executed in the batch script before services start.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub setup: Vec<String>,
    /// Additional raw `#SBATCH` directive arguments.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub submit_args: Vec<String>,
    /// Optional descriptive tensor/pipeline parallelism geometry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallelism: Option<ParallelismConfig>,
    /// Driver service names whose completion ends the allocation cleanly.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub complete_on: Vec<String>,
    /// Teardown grace period in seconds between `SIGTERM` and `SIGKILL`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub teardown_grace: Option<u64>,
    /// Declared semantic lifecycle phases for telemetry attribution.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub phases: Vec<PhaseSpec>,
    /// Declared application log-metric extraction rules.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extract: Vec<ExtractRuleSpec>,
}

/// Stable effective representation of a unified Slurm dependency.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveJobDependency {
    /// Upstream Slurm job or array task ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Resolved dependency condition applied to `id` (defaults to `afterok`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<JobDependencyCondition>,
    /// Whether Slurm `singleton` mutual exclusion is enabled.
    #[serde(default, skip_serializing_if = "is_false")]
    pub singleton: bool,
}

/// Stable effective metrics config with defaults applied.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveMetricsConfig {
    /// Whether runtime metrics sampling is enabled.
    pub enabled: bool,
    /// Effective sampling interval in seconds.
    pub interval: u64,
    /// Effective list of enabled telemetry collectors.
    pub collectors: Vec<MetricsCollector>,
}

/// Stable effective watchdog config with defaults applied.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveWatchdogConfig {
    /// Whether the idle-resource watchdog is enabled.
    pub enabled: bool,
    /// Effective action on sustained idleness.
    pub action: WatchdogAction,
    /// Effective startup grace period in seconds.
    pub grace_period: u64,
    /// Effective GPU idleness thresholds.
    pub gpu: EffectiveWatchdogResourceConfig,
    /// Effective CPU idleness thresholds.
    pub cpu: EffectiveWatchdogResourceConfig,
}

/// Stable effective per-resource watchdog thresholds with defaults applied.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveWatchdogResourceConfig {
    /// Sustained idleness window in seconds.
    pub window: u64,
    /// Compute utilization threshold percentage (`0..=100`).
    pub compute_below_pct: u32,
    /// Resident memory threshold percentage (`0..=100`).
    pub memory_resident_above_pct: u32,
}

impl EffectiveWatchdogResourceConfig {
    /// Returns the compute threshold as a percentage.
    #[must_use]
    pub fn compute_below_pct_f64(&self) -> f64 {
        f64::from(self.compute_below_pct)
    }

    /// Returns the residency threshold as a percentage.
    #[must_use]
    pub fn memory_resident_above_pct_f64(&self) -> f64 {
        f64::from(self.memory_resident_above_pct)
    }

    fn default_gpu() -> Self {
        Self {
            window: DEFAULT_GPU_WATCHDOG_WINDOW_SECONDS,
            compute_below_pct: DEFAULT_GPU_WATCHDOG_COMPUTE_BELOW_PCT,
            memory_resident_above_pct: DEFAULT_WATCHDOG_MEMORY_RESIDENT_ABOVE_PCT,
        }
    }

    fn default_cpu() -> Self {
        Self {
            window: DEFAULT_CPU_WATCHDOG_WINDOW_SECONDS,
            compute_below_pct: DEFAULT_CPU_WATCHDOG_COMPUTE_BELOW_PCT,
            memory_resident_above_pct: DEFAULT_WATCHDOG_MEMORY_RESIDENT_ABOVE_PCT,
        }
    }
}

/// Stable effective artifacts config with defaults applied.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveArtifactsConfig {
    /// Exit condition controlling when artifacts are exported.
    pub collect: ArtifactCollectPolicy,
    /// Shared destination directory for exported artifacts.
    pub export_dir: String,
    /// Default artifact source paths collected under the implicit `default` bundle.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub paths: Vec<String>,
    /// Named artifact bundles keyed by bundle identifier.
    #[serde(skip_serializing_if = "BTreeMap::is_empty", default)]
    pub bundles: BTreeMap<String, ArtifactBundleSpec>,
    /// Whether teardown SHA-256 digest computation is enabled.
    #[serde(skip_serializing_if = "is_false", default)]
    pub digests: bool,
    /// Optional teardown SHA-256 digest budget in seconds.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub digest_timeout: Option<u64>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Stable effective notify config with normalized event order.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveNotifyConfig {
    /// Recipient email address passed to Slurm `--mail-user`.
    pub to: String,
    /// Normalized Slurm notification events in canonical order.
    pub on: Vec<NotifyEvent>,
}

/// Stable service config surface with defaults applied where needed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveServiceConfig {
    /// Container image reference or local image path.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// Normalized command override.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<CommandSpec>,
    /// Normalized entrypoint override.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<CommandSpec>,
    /// Tokenized command wrapper prefix argv, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wrap: Option<Vec<String>>,
    /// Merged container environment variables for this service.
    #[serde(skip_serializing_if = "BTreeMap::is_empty", default)]
    pub environment: BTreeMap<String, String>,
    /// Per-service environment modules loaded before launch.
    #[serde(default, skip_serializing_if = "ModuleEnvSpec::is_empty")]
    pub modules: ModuleEnvSpec,
    /// Optional per-service Spack environment view path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spack: Option<String>,
    /// Bind-mount specifications (`host:container[:mode]`).
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub volumes: Vec<String>,
    /// Optional container or host working directory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<String>,
    /// Whether the container root filesystem is mounted read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub read_only: bool,
    /// Normalized dependency conditions keyed by upstream service name.
    #[serde(skip_serializing_if = "BTreeMap::is_empty", default)]
    pub depends_on: BTreeMap<String, EffectiveDependsOnCondition>,
    /// Optional readiness probe specification.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub readiness: Option<ReadinessSpec>,
    /// Optional post-run service assertions.
    #[serde(rename = "assert", skip_serializing_if = "Option::is_none")]
    pub assertions: Option<ServiceAssertSpec>,
    /// Materialized image preparation recipe, if configured.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prepare: Option<EffectivePrepareSpec>,
    /// Materialized per-service Slurm step configuration.
    pub slurm: EffectiveServiceSlurmConfig,
}

/// Stable dependency representation used by effective config output.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveDependsOnCondition {
    /// Required lifecycle or readiness condition on the upstream service.
    pub condition: DependencyCondition,
}

/// Stable per-service `slurm` config with advisory defaults applied.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveServiceSlurmConfig {
    /// Per-service host-side environment variables exported before `srun`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Explicit node count requested for this step (`--nodes`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nodes: Option<u32>,
    /// Optional intra-allocation node placement selector.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub placement: Option<ServicePlacementSpec>,
    /// Step task count (`--ntasks`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ntasks: Option<u32>,
    /// Step tasks per node (`--ntasks-per-node`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ntasks_per_node: Option<u32>,
    /// Step CPUs per task (`--cpus-per-task`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpus_per_task: Option<u32>,
    /// Step GPU count (`--gpus`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus: Option<u32>,
    /// Step generic resource request (`--gres`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gres: Option<String>,
    /// Step GPUs per node (`--gpus-per-node`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus_per_node: Option<u32>,
    /// Step GPUs per task (`--gpus-per-task`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus_per_task: Option<u32>,
    /// Step CPUs per GPU (`--cpus-per-gpu`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpus_per_gpu: Option<u32>,
    /// Step memory per GPU (`--mem-per-gpu`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_per_gpu: Option<String>,
    /// Step GPU binding policy (`--gpu-bind`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_bind: Option<String>,
    /// Step CPU binding policy (`--cpu-bind`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_bind: Option<String>,
    /// Step memory binding policy (`--mem-bind`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_bind: Option<String>,
    /// Step task distribution policy (`--distribution`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub distribution: Option<String>,
    /// Step compute/memory hint (`--hint`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    /// Advisory per-service walltime limit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_limit: Option<String>,
    /// Extra literal `srun` arguments appended to the step command.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub extra_srun_args: Vec<String>,
    /// Optional first-class MPI configuration for this step.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mpi: Option<MpiConfig>,
    /// Optional prologue hook run before the service starts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prologue: Option<ServiceHookSpec>,
    /// Optional epilogue hook run after the service exits.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub epilogue: Option<ServiceHookSpec>,
    /// Optional event-driven hooks run on restart or window exhaustion.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub hooks: Vec<ServiceEventHookSpec>,
    /// Optional per-service scratch mount override.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scratch: Option<ServiceScratchConfig>,
    /// Normalized failure-handling policy with defaults materialized.
    pub failure_policy: EffectiveFailurePolicyConfig,
    /// Optional descriptive tensor/pipeline parallelism geometry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallelism: Option<ParallelismConfig>,
}

/// Stable effective per-service failure policy.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveFailurePolicyConfig {
    /// Failure handling mode (`fail_job`, `ignore`, or `restart_on_failure`).
    pub mode: ServiceFailureMode,
    /// Maximum restart attempts when `mode` is `restart_on_failure`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_restarts: Option<u32>,
    /// Delay in seconds before each restart attempt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backoff: Option<u64>,
    /// Rolling restart-window length in seconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window: Option<u64>,
    /// Maximum restart attempts permitted within `window`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_restarts_in_window: Option<u32>,
}

impl EffectiveFailurePolicyConfig {
    fn from_policy(policy: &ServiceFailurePolicy) -> Self {
        let restart_mode = policy.mode == ServiceFailureMode::RestartOnFailure;
        Self {
            mode: policy.mode,
            max_restarts: restart_mode.then_some(policy.max_restarts),
            backoff: restart_mode.then_some(policy.backoff_seconds),
            window: restart_mode.then_some(policy.window_seconds),
            max_restarts_in_window: restart_mode.then_some(policy.max_restarts_in_window),
        }
    }
}

/// Stable effective prepare config with defaults applied.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectivePrepareSpec {
    /// Shell commands executed inside the build container during `prepare`.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub commands: Vec<String>,
    /// Temporary bind mounts mounted while running prepare commands.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub mounts: Vec<String>,
    /// Environment variables exposed during prepare commands.
    #[serde(skip_serializing_if = "BTreeMap::is_empty", default)]
    pub env: BTreeMap<String, String>,
    /// Whether prepare commands run as root inside the build container.
    pub root: bool,
}

impl WatchdogConfig {
    /// Returns this config with all watchdog defaults materialized.
    #[must_use]
    pub fn effective_config(&self) -> EffectiveWatchdogConfig {
        EffectiveWatchdogConfig {
            enabled: self.enabled.unwrap_or(true),
            action: self.action(),
            grace_period: self.grace_period_seconds(),
            gpu: self.gpu.as_ref().map_or_else(
                EffectiveWatchdogResourceConfig::default_gpu,
                WatchdogResourceConfig::effective_gpu,
            ),
            cpu: self.cpu.as_ref().map_or_else(
                EffectiveWatchdogResourceConfig::default_cpu,
                WatchdogResourceConfig::effective_cpu,
            ),
        }
    }
}

impl WatchdogResourceConfig {
    fn effective_gpu(&self) -> EffectiveWatchdogResourceConfig {
        EffectiveWatchdogResourceConfig {
            window: self
                .window
                .map(SpecDuration::as_seconds)
                .unwrap_or(DEFAULT_GPU_WATCHDOG_WINDOW_SECONDS),
            compute_below_pct: self
                .compute_below_pct
                .unwrap_or(DEFAULT_GPU_WATCHDOG_COMPUTE_BELOW_PCT),
            memory_resident_above_pct: self
                .memory_resident_above_pct
                .unwrap_or(DEFAULT_WATCHDOG_MEMORY_RESIDENT_ABOVE_PCT),
        }
    }

    fn effective_cpu(&self) -> EffectiveWatchdogResourceConfig {
        EffectiveWatchdogResourceConfig {
            window: self
                .window
                .map(SpecDuration::as_seconds)
                .unwrap_or(DEFAULT_CPU_WATCHDOG_WINDOW_SECONDS),
            compute_below_pct: self
                .compute_below_pct
                .unwrap_or(DEFAULT_CPU_WATCHDOG_COMPUTE_BELOW_PCT),
            memory_resident_above_pct: self
                .memory_resident_above_pct
                .unwrap_or(DEFAULT_WATCHDOG_MEMORY_RESIDENT_ABOVE_PCT),
        }
    }
}

impl SlurmConfig {
    /// Returns the effective watchdog config when the block is present.
    #[must_use]
    pub fn effective_watchdog_config(&self) -> Option<EffectiveWatchdogConfig> {
        self.watchdog.as_ref().map(WatchdogConfig::effective_config)
    }
}

impl ComposeSpec {
    /// Builds a stable, fully interpolated effective config snapshot suitable
    /// for `hpc-compose config` output and resume-diff persistence.
    ///
    /// # Errors
    ///
    /// Returns an error when dependency or environment normalization fails.
    pub fn effective_config(
        &self,
        cache_dir: &Path,
        normalized_policies: &BTreeMap<String, ServiceFailurePolicy>,
    ) -> Result<EffectiveComposeConfig> {
        let top_environment = self
            .environment
            .to_pairs()?
            .into_iter()
            .collect::<BTreeMap<_, _>>();
        let mut services = BTreeMap::new();
        for (name, service) in &self.services {
            let environment = service
                .environment
                .to_pairs()?
                .into_iter()
                .collect::<BTreeMap<_, _>>();
            let depends_on = service
                .depends_on
                .entries()?
                .into_iter()
                .map(|dependency| {
                    (
                        dependency.name,
                        EffectiveDependsOnCondition {
                            condition: dependency.condition,
                        },
                    )
                })
                .collect::<BTreeMap<_, _>>();
            let normalized_policy = normalized_policies.get(name).cloned().unwrap_or_default();
            let prepare = match service.prepare.as_ref() {
                Some(prepare) => Some(EffectivePrepareSpec {
                    commands: prepare.commands.clone(),
                    mounts: prepare.mounts.clone(),
                    env: prepare
                        .env
                        .to_pairs()?
                        .into_iter()
                        .collect::<BTreeMap<_, _>>(),
                    root: prepare.root,
                }),
                None => None,
            };
            let wrap = service.resolved_wrap_argv(name)?;
            // Exhaustive destructuring (zero `..` wildcards) guarantees every
            // new `ServiceSlurmConfig` field fails compilation here until it is
            // mapped into `EffectiveServiceSlurmConfig` or explicitly ignored.
            let ServiceSlurmConfig {
                software_env: _,
                env,
                nodes,
                placement,
                ntasks,
                ntasks_per_node,
                cpus_per_task,
                gpus,
                gres,
                gpus_per_node,
                gpus_per_task,
                cpus_per_gpu,
                mem_per_gpu,
                gpu_bind,
                cpu_bind,
                mem_bind,
                distribution,
                hint,
                time_limit,
                extra_srun_args,
                mpi,
                failure_policy: _,
                prologue,
                epilogue,
                hooks,
                scratch,
                parallelism,
            } = &service.slurm;
            services.insert(
                name.clone(),
                EffectiveServiceConfig {
                    image: service.image.clone(),
                    command: service.command.clone(),
                    entrypoint: service.entrypoint.clone(),
                    wrap,
                    environment,
                    modules: service.modules.clone(),
                    spack: service.spack.clone(),
                    volumes: service.volumes.clone(),
                    working_dir: service.working_dir.clone(),
                    read_only: service.read_only,
                    depends_on,
                    readiness: service.readiness.clone(),
                    assertions: service.assertions.clone(),
                    prepare,
                    slurm: EffectiveServiceSlurmConfig {
                        env: env.clone(),
                        nodes: *nodes,
                        placement: placement.clone(),
                        ntasks: *ntasks,
                        ntasks_per_node: *ntasks_per_node,
                        cpus_per_task: *cpus_per_task,
                        gpus: *gpus,
                        gres: gres.clone(),
                        gpus_per_node: *gpus_per_node,
                        gpus_per_task: *gpus_per_task,
                        cpus_per_gpu: *cpus_per_gpu,
                        mem_per_gpu: mem_per_gpu.clone(),
                        gpu_bind: gpu_bind.clone(),
                        cpu_bind: cpu_bind.clone(),
                        mem_bind: mem_bind.clone(),
                        distribution: distribution.clone(),
                        hint: hint.clone(),
                        time_limit: time_limit.clone(),
                        extra_srun_args: extra_srun_args.clone(),
                        mpi: mpi.clone(),
                        prologue: prologue.clone(),
                        epilogue: epilogue.clone(),
                        hooks: hooks.clone(),
                        scratch: scratch.clone(),
                        failure_policy: EffectiveFailurePolicyConfig::from_policy(
                            &normalized_policy,
                        ),
                        parallelism: parallelism.clone(),
                    },
                },
            );
        }

        // Exhaustive destructuring (zero `..` wildcards) guarantees every new
        // `SlurmConfig` field fails compilation here until it is mapped into
        // `EffectiveSlurmConfig` or explicitly ignored.
        let SlurmConfig {
            software_env: _,
            resources,
            job_name,
            partition,
            account,
            qos,
            reservation,
            licenses,
            time,
            nodes,
            ntasks,
            ntasks_per_node,
            cpus_per_task,
            mem,
            gres,
            gpus,
            gpus_per_node,
            gpus_per_task,
            cpus_per_gpu,
            mem_per_gpu,
            gpu_bind,
            cpu_bind,
            mem_bind,
            distribution,
            hint,
            constraint,
            output,
            error,
            chdir,
            array,
            dependency,
            requeue,
            signal,
            env,
            cache_dir: _,
            enroot_temp_dir,
            runtime_root,
            cleanup,
            scratch,
            stage_in,
            stage_out,
            burst_buffer,
            metrics,
            watchdog,
            artifacts,
            resume,
            notify,
            setup,
            submit_args,
            parallelism,
            complete_on,
            teardown_grace,
            phases,
            extract,
        } = &self.slurm;

        Ok(EffectiveComposeConfig {
            name: self.name.clone(),
            runtime: self.runtime.clone(),
            modules: self.modules.clone(),
            spack: self.spack.clone(),
            environment: top_environment,
            slurm: EffectiveSlurmConfig {
                resources: resources.clone(),
                job_name: job_name.clone(),
                partition: partition.clone(),
                account: account.clone(),
                qos: qos.clone(),
                reservation: reservation.clone(),
                licenses: licenses.clone(),
                time: time.clone(),
                nodes: *nodes,
                ntasks: *ntasks,
                ntasks_per_node: *ntasks_per_node,
                cpus_per_task: *cpus_per_task,
                mem: mem.clone(),
                gres: gres.clone(),
                gpus: *gpus,
                gpus_per_node: *gpus_per_node,
                gpus_per_task: *gpus_per_task,
                cpus_per_gpu: *cpus_per_gpu,
                mem_per_gpu: mem_per_gpu.clone(),
                gpu_bind: gpu_bind.clone(),
                cpu_bind: cpu_bind.clone(),
                mem_bind: mem_bind.clone(),
                distribution: distribution.clone(),
                hint: hint.clone(),
                constraint: constraint.clone(),
                output: output.clone(),
                error: error.clone(),
                chdir: chdir.clone(),
                array: array.clone(),
                dependency: dependency.as_ref().map(|dep| EffectiveJobDependency {
                    id: dep.id.clone(),
                    condition: dep.resolved_condition(),
                    singleton: dep.singleton,
                }),
                requeue: *requeue,
                signal: signal.clone(),
                env: env.clone(),
                cache_dir: cache_dir.display().to_string(),
                enroot_temp_dir: enroot_temp_dir.clone(),
                runtime_root: runtime_root.clone(),
                cleanup: cleanup.clone(),
                scratch: scratch.clone(),
                stage_in: stage_in.clone(),
                stage_out: stage_out.clone(),
                burst_buffer: burst_buffer.clone(),
                metrics: metrics.as_ref().map(|_| EffectiveMetricsConfig {
                    enabled: self.slurm.metrics_enabled(),
                    interval: self.slurm.metrics_interval_seconds(),
                    collectors: self.slurm.metrics_collectors(),
                }),
                watchdog: watchdog.as_ref().map(WatchdogConfig::effective_config),
                artifacts: artifacts
                    .as_ref()
                    .map(|artifacts| EffectiveArtifactsConfig {
                        collect: self.slurm.artifacts_collect_policy(),
                        export_dir: artifacts.export_dir.clone().unwrap_or_default(),
                        paths: artifacts.paths.clone(),
                        bundles: artifacts.bundles.clone(),
                        digests: artifacts.digests,
                        digest_timeout: artifacts.digest_timeout.map(SpecDuration::as_seconds),
                    }),
                resume: resume.clone(),
                notify: notify.as_ref().map(|notify| EffectiveNotifyConfig {
                    to: notify.to.clone(),
                    on: normalize_notify_events(&notify.on),
                }),
                setup: setup.clone(),
                submit_args: submit_args.clone(),
                parallelism: parallelism.clone(),
                complete_on: complete_on.clone().unwrap_or_default(),
                teardown_grace: teardown_grace.map(SpecDuration::as_seconds),
                phases: phases.clone(),
                extract: extract.clone(),
            },
            services,
        })
    }
}

fn slurm_section(doc: &serde_norway::Value) -> Option<&serde_norway::Mapping> {
    doc.get("slurm")
        .or_else(|| doc.get("x-slurm"))
        .and_then(serde_norway::Value::as_mapping)
}

fn slurm_mapping_requests_gpu(map: &serde_norway::Mapping) -> bool {
    ["gpus", "gpus_per_node", "gpus_per_task", "cpus_per_gpu"]
        .iter()
        .any(|key| {
            map.get(*key)
                .and_then(serde_norway::Value::as_u64)
                .unwrap_or(0)
                > 0
        })
        || map.get("mem_per_gpu").is_some_and(|value| !value.is_null())
        || map
            .get("gres")
            .and_then(serde_norway::Value::as_str)
            .is_some_and(super::validation::gres_requests_gpu)
}

/// The resources a persisted config snapshot asks Slurm for. Fields the spec
/// leaves to the cluster are `None`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(default)]
pub(crate) struct SnapshotResources {
    pub(crate) nodes: Option<u64>,
    pub(crate) ntasks: Option<u64>,
    pub(crate) ntasks_per_node: Option<u64>,
    pub(crate) cpus_per_task: Option<u64>,
    pub(crate) gpus: Option<u64>,
    pub(crate) gpus_per_node: Option<u64>,
    pub(crate) gpus_per_task: Option<u64>,
    pub(crate) gres: Option<String>,
    pub(crate) mem: Option<String>,
    pub(crate) partition: Option<String>,
}

impl EffectiveComposeConfig {
    /// The Slurm resources a persisted or publish-redacted config snapshot
    /// asks for; `None` when it cannot be read.
    #[must_use]
    pub(crate) fn snapshot_resources(snapshot_yaml: &str) -> Option<SnapshotResources> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?.clone();
        serde_norway::from_value(serde_norway::Value::Mapping(slurm)).ok()
    }

    /// Parses declared `slurm.phases` directly from a persisted or
    /// publish-redacted config snapshot (upgrading legacy v1 snapshots in
    /// memory) without requiring unrelated fields to remain intact.
    #[must_use]
    pub(crate) fn snapshot_declared_phases(snapshot_yaml: &str) -> Option<Vec<PhaseSpec>> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?;
        match slurm.get("phases") {
            Some(value) if !value.is_null() => serde_norway::from_value(value.clone()).ok(),
            _ => Some(Vec::new()),
        }
    }

    /// Parses `slurm.watchdog` directly from a persisted or publish-redacted
    /// config snapshot (upgrading legacy v1 snapshots in memory), ignoring
    /// redacted fields outside `slurm.watchdog`.
    pub(crate) fn snapshot_watchdog_config(
        snapshot_yaml: &str,
    ) -> Result<Option<EffectiveWatchdogConfig>> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml)?;
        let Some(slurm) = slurm_section(&doc) else {
            anyhow::bail!("missing slurm section in config snapshot");
        };
        match slurm.get("watchdog") {
            Some(value) if !value.is_null() => Ok(Some(serde_norway::from_value(value.clone())?)),
            _ => Ok(None),
        }
    }

    /// Parses the requested allocation node count (`slurm.nodes`, defaulting
    /// to `1`) from a persisted or publish-redacted config snapshot.
    #[must_use]
    pub(crate) fn snapshot_allocation_nodes(snapshot_yaml: &str) -> Option<u32> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?;
        match slurm.get("nodes") {
            Some(value) if !value.is_null() => value
                .as_u64()
                .filter(|&nodes| nodes > 0)
                .and_then(|nodes| u32::try_from(nodes).ok()),
            _ => Some(1),
        }
    }

    /// Parses the positive telemetry sampler interval (`slurm.metrics.interval`)
    /// from a persisted or publish-redacted config snapshot.
    #[must_use]
    pub(crate) fn snapshot_metrics_interval_seconds(snapshot_yaml: &str) -> Option<u64> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?;
        let metrics = slurm.get("metrics")?.as_mapping()?;
        let interval = metrics
            .get("interval")
            .or_else(|| metrics.get("interval_seconds"))?;
        let duration: SpecDuration = serde_norway::from_value(interval.clone()).ok()?;
        let seconds = duration.as_seconds();
        (seconds > 0).then_some(seconds)
    }

    /// Reports whether the allocation or any service in a persisted or
    /// publish-redacted config snapshot explicitly requests GPUs.
    #[must_use]
    pub(crate) fn snapshot_requests_gpu(snapshot_yaml: &str) -> Option<bool> {
        let doc = parse_upgraded_snapshot_yaml(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?;
        if slurm_mapping_requests_gpu(slurm) {
            return Some(true);
        }
        let service_requests = doc
            .get("services")
            .and_then(serde_norway::Value::as_mapping)
            .is_some_and(|services| {
                services.values().any(|service| {
                    service
                        .as_mapping()
                        .and_then(|map| map.get("slurm").or_else(|| map.get("x-slurm")))
                        .and_then(serde_norway::Value::as_mapping)
                        .is_some_and(slurm_mapping_requests_gpu)
                })
            });
        Some(service_requests)
    }

    /// Parses `slurm.extract` rules from a persisted or publish-redacted
    /// config snapshot.
    #[must_use]
    pub(crate) fn snapshot_extract_rules(snapshot_yaml: &str) -> Vec<ExtractRuleSpec> {
        let Ok(doc) = parse_upgraded_snapshot_yaml(snapshot_yaml) else {
            return Vec::new();
        };
        slurm_section(&doc)
            .and_then(|slurm| slurm.get("extract"))
            .and_then(|value| serde_norway::from_value(value.clone()).ok())
            .unwrap_or_default()
    }
}
