use std::collections::BTreeMap;
use std::path::Path;

use anyhow::Result;
use serde::{Deserialize, Serialize};

use super::compose::{ComposeSpec, RuntimeConfig};
use super::env::SoftwareEnvConfig;
use super::healthcheck::ReadinessSpec;
use super::mpi::MpiConfig;
use super::observability::{
    DEFAULT_CPU_WATCHDOG_COMPUTE_BELOW_PCT, DEFAULT_CPU_WATCHDOG_WINDOW_SECONDS,
    DEFAULT_GPU_WATCHDOG_COMPUTE_BELOW_PCT, DEFAULT_GPU_WATCHDOG_WINDOW_SECONDS,
    DEFAULT_WATCHDOG_MEMORY_RESIDENT_ABOVE_PCT, ExtractRuleSpec, MetricsCollector, NotifyEvent,
    PhaseSpec, WatchdogAction, WatchdogConfig, WatchdogResourceConfig, normalize_notify_events,
};
use super::service::{CommandSpec, DependencyCondition, ServiceAssertSpec};
use super::slurm::{
    JobDependencyCondition, JobDependencyMode, ParallelismConfig, ServiceEventHookSpec,
    ServiceFailureMode, ServiceFailurePolicy, ServiceHookSpec, ServicePlacementSpec, SlurmConfig,
};
use super::storage::{
    ArtifactBundleSpec, ArtifactCollectPolicy, BurstBufferConfig, CleanupConfig, ResumeConfig,
    ScratchConfig, ServiceScratchConfig, StageInConfig, StageOutConfig, is_default_cleanup,
};

/// Stable, fully interpolated config surface used by `hpc-compose config`
/// and persisted for resume-diff checks.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveComposeConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub runtime: RuntimeConfig,
    // `default` keeps the snapshot loadable: an empty value is not serialized.
    #[serde(
        rename = "x-env",
        default,
        skip_serializing_if = "SoftwareEnvConfig::is_empty"
    )]
    pub software_env: SoftwareEnvConfig,
    #[serde(rename = "x-slurm")]
    pub slurm: EffectiveSlurmConfig,
    pub services: BTreeMap<String, EffectiveServiceConfig>,
}

/// Stable top-level `x-slurm` config with defaults materialized.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveSlurmConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resources: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub qos: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reservation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub licenses: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nodes: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ntasks: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ntasks_per_node: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpus_per_task: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gres: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus_per_node: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus_per_task: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpus_per_gpu: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_per_gpu: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_bind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_bind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_bind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub distribution: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub constraint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chdir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub array: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after_job: Option<EffectiveJobDependency>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dependency: Option<JobDependencyMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requeue: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<super::slurm::SignalConfig>,
    pub cache_dir: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_root: Option<String>,
    #[serde(default, skip_serializing_if = "is_default_cleanup")]
    pub cleanup: CleanupConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scratch: Option<ScratchConfig>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub stage_in: Vec<StageInConfig>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub stage_out: Vec<StageOutConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burst_buffer: Option<BurstBufferConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<EffectiveMetricsConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub watchdog: Option<EffectiveWatchdogConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifacts: Option<EffectiveArtifactsConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<ResumeConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notify: Option<EffectiveNotifyConfig>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub setup: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub submit_args: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallelism: Option<ParallelismConfig>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub complete_on: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub teardown_grace_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub phases: Vec<PhaseSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extract: Vec<ExtractRuleSpec>,
}

/// Stable effective representation of an id-based Slurm dependency.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveJobDependency {
    pub id: String,
    pub condition: JobDependencyCondition,
}

/// Stable effective metrics config with defaults applied.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveMetricsConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub collectors: Vec<MetricsCollector>,
}

/// Stable effective watchdog config with defaults applied.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveWatchdogConfig {
    pub enabled: bool,
    pub action: WatchdogAction,
    pub grace_period_seconds: u64,
    pub gpu: EffectiveWatchdogResourceConfig,
    pub cpu: EffectiveWatchdogResourceConfig,
}

/// Stable effective per-resource watchdog thresholds with defaults applied.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveWatchdogResourceConfig {
    pub window_seconds: u64,
    pub compute_below_pct: u32,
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
            window_seconds: DEFAULT_GPU_WATCHDOG_WINDOW_SECONDS,
            compute_below_pct: DEFAULT_GPU_WATCHDOG_COMPUTE_BELOW_PCT,
            memory_resident_above_pct: DEFAULT_WATCHDOG_MEMORY_RESIDENT_ABOVE_PCT,
        }
    }

    fn default_cpu() -> Self {
        Self {
            window_seconds: DEFAULT_CPU_WATCHDOG_WINDOW_SECONDS,
            compute_below_pct: DEFAULT_CPU_WATCHDOG_COMPUTE_BELOW_PCT,
            memory_resident_above_pct: DEFAULT_WATCHDOG_MEMORY_RESIDENT_ABOVE_PCT,
        }
    }
}

/// Stable effective artifacts config with defaults applied.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveArtifactsConfig {
    pub collect: ArtifactCollectPolicy,
    pub export_dir: String,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub paths: Vec<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty", default)]
    pub bundles: BTreeMap<String, ArtifactBundleSpec>,
    #[serde(skip_serializing_if = "is_false", default)]
    pub digests: bool,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub digest_timeout_seconds: Option<u64>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Stable effective notify config with defaults applied.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveNotifyConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub email: Option<EffectiveEmailNotifyConfig>,
}

/// Stable effective email notify config with normalized event order.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveEmailNotifyConfig {
    pub to: String,
    pub on: Vec<NotifyEvent>,
}

/// Stable service config surface with defaults applied where needed.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveServiceConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<CommandSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<CommandSpec>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty", default)]
    pub environment: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub volumes: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty", default)]
    pub depends_on: BTreeMap<String, EffectiveDependsOnCondition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub readiness: Option<ReadinessSpec>,
    #[serde(rename = "assert", skip_serializing_if = "Option::is_none")]
    pub assertions: Option<ServiceAssertSpec>,
    // `default` keeps the snapshot loadable: an empty value is not serialized.
    #[serde(
        rename = "x-env",
        default,
        skip_serializing_if = "SoftwareEnvConfig::is_empty"
    )]
    pub software_env: SoftwareEnvConfig,
    #[serde(rename = "x-slurm")]
    pub slurm: EffectiveServiceSlurmConfig,
    #[serde(rename = "x-runtime", skip_serializing_if = "Option::is_none")]
    pub runtime: Option<EffectiveServiceRuntimeConfig>,
    #[serde(rename = "x-enroot", skip_serializing_if = "Option::is_none")]
    pub enroot: Option<EffectiveServiceEnrootConfig>,
}

/// Stable dependency representation used by effective config output.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveDependsOnCondition {
    pub condition: DependencyCondition,
}

/// Stable per-service `x-slurm` config with advisory defaults applied.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveServiceSlurmConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nodes: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub placement: Option<ServicePlacementSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ntasks: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ntasks_per_node: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpus_per_task: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gres: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus_per_node: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpus_per_task: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpus_per_gpu: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_per_gpu: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu_bind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_bind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_bind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub distribution: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_limit: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub extra_srun_args: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mpi: Option<MpiConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prologue: Option<ServiceHookSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub epilogue: Option<ServiceHookSpec>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub hooks: Vec<ServiceEventHookSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scratch: Option<ServiceScratchConfig>,
    pub failure_policy: EffectiveFailurePolicyConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallelism: Option<ParallelismConfig>,
}

/// Stable effective `x-runtime` service config.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveServiceRuntimeConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prepare: Option<EffectivePrepareSpec>,
}

/// Stable effective per-service failure policy.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveFailurePolicyConfig {
    pub mode: ServiceFailureMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_restarts: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backoff_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_restarts_in_window: Option<u32>,
}

impl EffectiveFailurePolicyConfig {
    fn from_policy(policy: &ServiceFailurePolicy) -> Self {
        let restart_mode = policy.mode == ServiceFailureMode::RestartOnFailure;
        Self {
            mode: policy.mode,
            max_restarts: restart_mode.then_some(policy.max_restarts),
            backoff_seconds: restart_mode.then_some(policy.backoff_seconds),
            window_seconds: restart_mode.then_some(policy.window_seconds),
            max_restarts_in_window: restart_mode.then_some(policy.max_restarts_in_window),
        }
    }
}

/// Stable effective `x-enroot` config.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectiveServiceEnrootConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prepare: Option<EffectivePrepareSpec>,
}

/// Stable effective prepare config with defaults applied.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct EffectivePrepareSpec {
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub commands: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub mounts: Vec<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty", default)]
    pub env: BTreeMap<String, String>,
    pub root: bool,
}

impl WatchdogConfig {
    /// Returns this config with all watchdog defaults materialized.
    #[must_use]
    pub fn effective_config(&self) -> EffectiveWatchdogConfig {
        EffectiveWatchdogConfig {
            enabled: self.enabled.unwrap_or(true),
            action: self.action(),
            grace_period_seconds: self.grace_period_seconds(),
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
            window_seconds: self
                .window_seconds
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
            window_seconds: self
                .window_seconds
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
            let enroot = match service.enroot.prepare.as_ref() {
                Some(prepare) => Some(EffectiveServiceEnrootConfig {
                    prepare: Some(EffectivePrepareSpec {
                        commands: prepare.commands.clone(),
                        mounts: prepare.mounts.clone(),
                        env: prepare
                            .env
                            .to_pairs()?
                            .into_iter()
                            .collect::<BTreeMap<_, _>>(),
                        root: prepare.root,
                    }),
                }),
                None => None,
            };
            let runtime = match service.runtime.prepare.as_ref() {
                Some(prepare) => Some(EffectiveServiceRuntimeConfig {
                    prepare: Some(EffectivePrepareSpec {
                        commands: prepare.commands.clone(),
                        mounts: prepare.mounts.clone(),
                        env: prepare
                            .env
                            .to_pairs()?
                            .into_iter()
                            .collect::<BTreeMap<_, _>>(),
                        root: prepare.root,
                    }),
                }),
                None => None,
            };
            services.insert(
                name.clone(),
                EffectiveServiceConfig {
                    image: service.image.clone(),
                    command: service.command.clone(),
                    entrypoint: service.entrypoint.clone(),
                    environment,
                    volumes: service.volumes.clone(),
                    working_dir: service.working_dir.clone(),
                    depends_on,
                    readiness: service.readiness.clone(),
                    assertions: service.assertions.clone(),
                    software_env: service.software_env.clone(),
                    slurm: EffectiveServiceSlurmConfig {
                        nodes: service.slurm.nodes,
                        placement: service.slurm.placement.clone(),
                        ntasks: service.slurm.ntasks,
                        ntasks_per_node: service.slurm.ntasks_per_node,
                        cpus_per_task: service.slurm.cpus_per_task,
                        gpus: service.slurm.gpus,
                        gres: service.slurm.gres.clone(),
                        gpus_per_node: service.slurm.gpus_per_node,
                        gpus_per_task: service.slurm.gpus_per_task,
                        cpus_per_gpu: service.slurm.cpus_per_gpu,
                        mem_per_gpu: service.slurm.mem_per_gpu.clone(),
                        gpu_bind: service.slurm.gpu_bind.clone(),
                        cpu_bind: service.slurm.cpu_bind.clone(),
                        mem_bind: service.slurm.mem_bind.clone(),
                        distribution: service.slurm.distribution.clone(),
                        hint: service.slurm.hint.clone(),
                        time_limit: service.slurm.time_limit.clone(),
                        extra_srun_args: service.slurm.extra_srun_args.clone(),
                        mpi: service.slurm.mpi.clone(),
                        prologue: service.slurm.prologue.clone(),
                        epilogue: service.slurm.epilogue.clone(),
                        hooks: service.slurm.hooks.clone(),
                        scratch: service.slurm.scratch.clone(),
                        failure_policy: EffectiveFailurePolicyConfig::from_policy(
                            &normalized_policy,
                        ),
                        parallelism: service.slurm.parallelism.clone(),
                    },
                    runtime,
                    enroot,
                },
            );
        }

        Ok(EffectiveComposeConfig {
            name: self.name.clone(),
            runtime: self.runtime.clone(),
            software_env: self.software_env.clone(),
            slurm: EffectiveSlurmConfig {
                resources: self.slurm.resources.clone(),
                job_name: self.slurm.job_name.clone(),
                partition: self.slurm.partition.clone(),
                account: self.slurm.account.clone(),
                qos: self.slurm.qos.clone(),
                reservation: self.slurm.reservation.clone(),
                licenses: self.slurm.licenses.clone(),
                time: self.slurm.time.clone(),
                nodes: self.slurm.nodes,
                ntasks: self.slurm.ntasks,
                ntasks_per_node: self.slurm.ntasks_per_node,
                cpus_per_task: self.slurm.cpus_per_task,
                mem: self.slurm.mem.clone(),
                gres: self.slurm.gres.clone(),
                gpus: self.slurm.gpus,
                gpus_per_node: self.slurm.gpus_per_node,
                gpus_per_task: self.slurm.gpus_per_task,
                cpus_per_gpu: self.slurm.cpus_per_gpu,
                mem_per_gpu: self.slurm.mem_per_gpu.clone(),
                gpu_bind: self.slurm.gpu_bind.clone(),
                cpu_bind: self.slurm.cpu_bind.clone(),
                mem_bind: self.slurm.mem_bind.clone(),
                distribution: self.slurm.distribution.clone(),
                hint: self.slurm.hint.clone(),
                constraint: self.slurm.constraint.clone(),
                output: self.slurm.output.clone(),
                error: self.slurm.error.clone(),
                chdir: self.slurm.chdir.clone(),
                array: self.slurm.array.clone(),
                after_job: self
                    .slurm
                    .after_job
                    .as_ref()
                    .map(|dependency| EffectiveJobDependency {
                        id: dependency.id().to_string(),
                        condition: dependency.condition(),
                    }),
                dependency: self.slurm.dependency,
                requeue: self.slurm.requeue,
                signal: self.slurm.signal.clone(),
                cache_dir: cache_dir.display().to_string(),
                runtime_root: self.slurm.runtime_root.clone(),
                cleanup: self.slurm.cleanup.clone(),
                scratch: self.slurm.scratch.clone(),
                stage_in: self.slurm.stage_in.clone(),
                stage_out: self.slurm.stage_out.clone(),
                burst_buffer: self.slurm.burst_buffer.clone(),
                metrics: self.slurm.metrics.as_ref().map(|_| EffectiveMetricsConfig {
                    enabled: self.slurm.metrics_enabled(),
                    interval_seconds: self.slurm.metrics_interval_seconds(),
                    collectors: self.slurm.metrics_collectors(),
                }),
                watchdog: self
                    .slurm
                    .watchdog
                    .as_ref()
                    .map(WatchdogConfig::effective_config),
                artifacts: self.slurm.artifacts.as_ref().map(|artifacts| {
                    EffectiveArtifactsConfig {
                        collect: self.slurm.artifacts_collect_policy(),
                        export_dir: artifacts.export_dir.clone().unwrap_or_default(),
                        paths: artifacts.paths.clone(),
                        bundles: artifacts.bundles.clone(),
                        digests: artifacts.digests,
                        digest_timeout_seconds: artifacts.digest_timeout_seconds,
                    }
                }),
                resume: self.slurm.resume.clone(),
                notify: self
                    .slurm
                    .notify
                    .as_ref()
                    .map(|notify| EffectiveNotifyConfig {
                        email: notify
                            .email
                            .as_ref()
                            .map(|email| EffectiveEmailNotifyConfig {
                                to: email.to.clone(),
                                on: normalize_notify_events(&email.on),
                            }),
                    }),
                setup: self.slurm.setup.clone(),
                submit_args: self.slurm.submit_args.clone(),
                parallelism: self.slurm.parallelism.clone(),
                complete_on: self.slurm.complete_on.clone().unwrap_or_default(),
                teardown_grace_seconds: self.slurm.teardown_grace_seconds,
                phases: self.slurm.phases.clone(),
                extract: self.slurm.extract.clone(),
            },
            services,
        })
    }
}

fn slurm_section(doc: &serde_norway::Value) -> Option<&serde_norway::Mapping> {
    doc.get("x-slurm")
        .or_else(|| doc.get("slurm"))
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

impl EffectiveComposeConfig {
    /// Parses declared `x-slurm.phases` directly from a persisted or
    /// publish-redacted config snapshot without requiring unrelated fields
    /// (such as redacted `readiness.url` / `readiness.pattern`) to remain
    /// intact. Returns `None` when the YAML is invalid or lacks `x-slurm`.
    #[must_use]
    pub(crate) fn snapshot_declared_phases(snapshot_yaml: &str) -> Option<Vec<PhaseSpec>> {
        let doc: serde_norway::Value = serde_norway::from_str(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?;
        match slurm.get("phases") {
            Some(value) if !value.is_null() => serde_norway::from_value(value.clone()).ok(),
            _ => Some(Vec::new()),
        }
    }

    /// Parses `x-slurm.watchdog` directly from a persisted or publish-redacted
    /// config snapshot, ignoring redacted fields outside `x-slurm.watchdog`.
    pub(crate) fn snapshot_watchdog_config(
        snapshot_yaml: &str,
    ) -> Result<Option<EffectiveWatchdogConfig>> {
        let doc: serde_norway::Value = serde_norway::from_str(snapshot_yaml)?;
        let Some(slurm) = slurm_section(&doc) else {
            anyhow::bail!("missing x-slurm section in config snapshot");
        };
        match slurm.get("watchdog") {
            Some(value) if !value.is_null() => Ok(Some(serde_norway::from_value(value.clone())?)),
            _ => Ok(None),
        }
    }

    /// Parses the requested allocation node count (`x-slurm.nodes`, defaulting
    /// to `1`) from a persisted or publish-redacted config snapshot.
    #[must_use]
    pub(crate) fn snapshot_allocation_nodes(snapshot_yaml: &str) -> Option<u32> {
        let doc: serde_norway::Value = serde_norway::from_str(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?;
        match slurm.get("nodes") {
            Some(value) if !value.is_null() => value
                .as_u64()
                .filter(|&nodes| nodes > 0)
                .and_then(|nodes| u32::try_from(nodes).ok()),
            _ => Some(1),
        }
    }

    /// Parses the positive telemetry sampler interval (`x-slurm.metrics.interval_seconds`)
    /// from a persisted or publish-redacted config snapshot.
    #[must_use]
    pub(crate) fn snapshot_metrics_interval_seconds(snapshot_yaml: &str) -> Option<u64> {
        let doc: serde_norway::Value = serde_norway::from_str(snapshot_yaml).ok()?;
        let slurm = slurm_section(&doc)?;
        slurm
            .get("metrics")?
            .as_mapping()?
            .get("interval_seconds")?
            .as_u64()
            .filter(|&seconds| seconds > 0)
    }

    /// Reports whether the allocation or any service in a persisted or
    /// publish-redacted config snapshot explicitly requests GPUs.
    #[must_use]
    pub(crate) fn snapshot_requests_gpu(snapshot_yaml: &str) -> Option<bool> {
        let doc: serde_norway::Value = serde_norway::from_str(snapshot_yaml).ok()?;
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
                        .and_then(|map| map.get("x-slurm").or_else(|| map.get("slurm")))
                        .and_then(serde_norway::Value::as_mapping)
                        .is_some_and(slurm_mapping_requests_gpu)
                })
            });
        Some(service_requests)
    }

    /// Parses `x-slurm.extract` rules from a persisted or publish-redacted
    /// config snapshot.
    #[must_use]
    pub(crate) fn snapshot_extract_rules(snapshot_yaml: &str) -> Vec<ExtractRuleSpec> {
        let Ok(doc) = serde_norway::from_str::<serde_norway::Value>(snapshot_yaml) else {
            return Vec::new();
        };
        slurm_section(&doc)
            .and_then(|slurm| slurm.get("extract"))
            .and_then(|value| serde_norway::from_value(value.clone()).ok())
            .unwrap_or_default()
    }
}
