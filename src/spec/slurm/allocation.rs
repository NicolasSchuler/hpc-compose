//! Allocation-level Slurm configuration, accessors, validation, and interpolation.

use std::collections::BTreeMap;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use super::profile_deps::{
    JobDependencySpec, ParallelismConfig, deserialize_optional_slurm_time, validate_parallelism,
};
use super::signal::{SignalConfig, SignalShellTarget};
use crate::spec::env::SoftwareEnvConfig;
use crate::spec::interpolate::{
    InterpolationVars, interpolate_optional_string, interpolate_string, interpolate_vec_strings,
};
use crate::spec::observability::{
    ExtractRuleSpec, MetricsCollector, MetricsConfig, NotifyConfig, NotifyEvent, PhaseSpec,
    WatchdogConfig, normalize_notify_events, notify_event_mail_type, validate_extract_rules,
    validate_phases,
};
use crate::spec::raw_options::{SubmitArgConflictContext, validate_submit_arg_conflicts};
use crate::spec::storage::{
    ArtifactCollectPolicy, ArtifactsConfig, BurstBufferConfig, CleanupConfig,
    DEFAULT_ARTIFACT_DIGEST_TIMEOUT_SECONDS, ResumeConfig, ScratchConfig, StageInConfig,
    StageOutConfig,
};
use crate::spec::validation::{
    SpecDuration, gres_requests_gpu, validate_gpu_gres, validate_gpus_gres_conflict,
    validate_gpus_per_node_gres, validate_hint_cpu_bind, validate_positive_u32,
    validate_sbatch_safe_string, validate_sbatch_safe_strings, validate_slurm_array_spec,
    validate_slurm_log_pattern, validate_slurm_memory_size, validate_slurm_time_format,
};
use crate::spec_error::SpecError;

/// Default graceful SIGTERM->SIGKILL teardown grace period in seconds.
const DEFAULT_TEARDOWN_GRACE_SECONDS: u64 = 15;
const MAX_TEARDOWN_GRACE_SECONDS: u64 = 600;

/// Top-level `slurm` configuration shared by all services.
#[derive(Debug, Clone, Default, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SlurmConfig {
    /// Derived host-side software environment populated during validation.
    #[serde(skip)]
    pub software_env: SoftwareEnvConfig,
    /// Optional named resource profile from settings supplying default allocation fields.
    #[serde(default)]
    pub resources: Option<String>,
    /// Explicit Slurm `--job-name` override.
    #[serde(default)]
    pub job_name: Option<String>,
    /// Target Slurm `--partition`.
    #[serde(default)]
    pub partition: Option<String>,
    /// Slurm billing `--account`.
    #[serde(default)]
    pub account: Option<String>,
    /// Slurm quality of service (`--qos`).
    #[serde(default)]
    pub qos: Option<String>,
    /// Slurm reservation name (`--reservation`).
    #[serde(default)]
    pub reservation: Option<String>,
    /// Slurm software `--licenses` request.
    #[serde(default)]
    pub licenses: Option<String>,
    /// Slurm `--time` walltime limit string or non-negative integer minutes.
    #[serde(default, deserialize_with = "deserialize_optional_slurm_time")]
    pub time: Option<String>,
    /// Requested allocation node count (`--nodes`).
    #[serde(default)]
    pub nodes: Option<u32>,
    /// Requested total task count (`--ntasks`).
    #[serde(default)]
    pub ntasks: Option<u32>,
    /// Requested tasks per node (`--ntasks-per-node`).
    #[serde(default)]
    pub ntasks_per_node: Option<u32>,
    /// Requested CPUs per task (`--cpus-per-task`).
    #[serde(default)]
    pub cpus_per_task: Option<u32>,
    /// Requested memory per node (`--mem`).
    #[serde(default)]
    pub mem: Option<String>,
    /// Generic resource request (`--gres`).
    #[serde(default)]
    pub gres: Option<String>,
    /// Total GPU count (`--gpus`).
    #[serde(default)]
    pub gpus: Option<u32>,
    /// GPUs per node (`--gpus-per-node`).
    #[serde(default)]
    pub gpus_per_node: Option<u32>,
    /// GPUs per task (`--gpus-per-task`).
    #[serde(default)]
    pub gpus_per_task: Option<u32>,
    /// CPUs per GPU (`--cpus-per-gpu`).
    #[serde(default)]
    pub cpus_per_gpu: Option<u32>,
    /// Memory per GPU (`--mem-per-gpu`).
    #[serde(default)]
    pub mem_per_gpu: Option<String>,
    /// GPU binding policy (`--gpu-bind`).
    #[serde(default)]
    pub gpu_bind: Option<String>,
    /// CPU binding policy (`--cpu-bind`).
    #[serde(default)]
    pub cpu_bind: Option<String>,
    /// Memory binding policy (`--mem-bind`).
    #[serde(default)]
    pub mem_bind: Option<String>,
    /// Task distribution policy (`--distribution`).
    #[serde(default)]
    pub distribution: Option<String>,
    /// Slurm compute/memory hint (`--hint`).
    #[serde(default)]
    pub hint: Option<String>,
    /// Node feature constraint expression (`--constraint`).
    #[serde(default)]
    pub constraint: Option<String>,
    /// Batch stdout log pattern (`--output`).
    #[serde(default)]
    pub output: Option<String>,
    /// Batch stderr log pattern (`--error`).
    #[serde(default)]
    pub error: Option<String>,
    /// Slurm working directory (`--chdir`).
    #[serde(default)]
    pub chdir: Option<String>,
    /// Slurm job array specification (`--array`).
    #[serde(default)]
    pub array: Option<String>,
    /// Scheduler-level job dependency configuration (`--dependency`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependency: Option<JobDependencySpec>,
    /// Explicit `--requeue` / `--no-requeue` policy.
    #[serde(default)]
    pub requeue: Option<bool>,
    /// Early-warning `--signal` configuration.
    #[serde(default)]
    pub signal: Option<SignalConfig>,
    /// Host-side environment variables exported in the batch script.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Shared cache root directory visible to login and compute nodes.
    #[serde(default)]
    pub cache_dir: Option<String>,
    /// Optional override for enroot's prepare-time temporary extraction scratch
    /// directory (`ENROOT_TEMP_PATH`), separate from the persistent
    /// [`Self::cache_dir`]. Point it at fast node-local storage (e.g.
    /// `/tmp/${USER}-hpc-compose-enroot`) when the shared cache filesystem causes
    /// `Stale file handle` errors during image import; the final image and layer
    /// cache still live under `cache_dir`. Interpolated; defaults to
    /// `<cache_dir>/enroot/tmp` when unset.
    #[serde(default)]
    pub enroot_temp_dir: Option<String>,
    /// Optional override for the directory that holds per-job runtime state
    /// (`<runtime_root>/<job_id>/{logs,metrics,state.json,artifacts}`). Defaults
    /// to `<submit_dir>/.hpc-compose`. Relative values resolve against the submit
    /// directory. Must be visible from both login and compute nodes.
    #[serde(default)]
    pub runtime_root: Option<String>,
    /// Per-job runtime-cache cleanup policy during teardown.
    #[serde(default)]
    pub cleanup: CleanupConfig,
    /// Optional job-level scratch storage configuration.
    #[serde(default)]
    pub scratch: Option<ScratchConfig>,
    /// Stage-in mappings executed before service launch.
    #[serde(default)]
    pub stage_in: Vec<StageInConfig>,
    /// Stage-out mappings executed during batch teardown.
    #[serde(default)]
    pub stage_out: Vec<StageOutConfig>,
    /// Optional site-specific burst-buffer directives.
    #[serde(default)]
    pub burst_buffer: Option<BurstBufferConfig>,
    /// Optional runtime telemetry sampling configuration.
    #[serde(default)]
    pub metrics: Option<MetricsConfig>,
    /// Optional advisory idle-resource watchdog configuration.
    #[serde(default)]
    pub watchdog: Option<WatchdogConfig>,
    /// Optional teardown artifact collection configuration.
    #[serde(default)]
    pub artifacts: Option<ArtifactsConfig>,
    /// Optional shared checkpoint resume directory configuration.
    #[serde(default)]
    pub resume: Option<ResumeConfig>,
    /// Optional Slurm email notification configuration.
    #[serde(default)]
    pub notify: Option<NotifyConfig>,
    /// Shell commands executed in the batch script before services start.
    #[serde(default)]
    pub setup: Vec<String>,
    /// Additional raw `#SBATCH` directive arguments.
    #[serde(default)]
    pub submit_args: Vec<String>,
    /// Optional descriptive tensor/pipeline parallelism geometry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallelism: Option<ParallelismConfig>,
    /// Driver services whose joint successful completion ends the allocation cleanly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub complete_on: Option<Vec<String>>,
    /// Grace period after SIGTERM before escalating live services to SIGKILL during teardown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub teardown_grace: Option<SpecDuration>,
    /// Optional declared semantic lifecycle phases for read-side telemetry attribution and watch progress.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub phases: Vec<PhaseSpec>,
    /// Optional declarative log-metric extraction rules (`train_loss`, `tokens/s`, etc.).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extract: Vec<ExtractRuleSpec>,
}

impl SlurmConfig {
    /// Returns the effective Slurm allocation node count.
    #[must_use]
    pub fn allocation_nodes(&self) -> u32 {
        self.nodes.unwrap_or(1)
    }

    /// Returns whether the allocation spans multiple nodes.
    #[must_use]
    pub fn is_multi_node(&self) -> bool {
        self.allocation_nodes() > 1
    }

    /// Returns the value of a raw `slurm.submit_args` option supplied as
    /// `--name=value` or `--name value` (the last occurrence wins, matching
    /// `sbatch`).
    #[must_use]
    pub fn raw_submit_arg_value(&self, name: &str) -> Option<&str> {
        let mut value = None;
        let mut args = self.submit_args.iter();
        while let Some(arg) = args.next() {
            if arg == name {
                value = args.next().map(String::as_str).or(value);
            } else if let Some(inline) = arg
                .strip_prefix(name)
                .and_then(|rest| rest.strip_prefix('='))
            {
                value = Some(inline);
            }
        }
        value
    }

    /// Returns whether runtime metrics sampling is enabled.
    #[must_use]
    pub fn metrics_enabled(&self) -> bool {
        self.metrics
            .as_ref()
            .is_some_and(|metrics| metrics.enabled.unwrap_or(true))
    }

    /// Returns the runtime metrics sampling interval in seconds.
    #[must_use]
    pub fn metrics_interval_seconds(&self) -> u64 {
        self.metrics
            .as_ref()
            .and_then(|metrics| metrics.interval)
            .map(SpecDuration::as_seconds)
            .unwrap_or(5)
    }

    /// Returns the configured runtime metrics collectors with defaults applied.
    #[must_use]
    pub fn metrics_collectors(&self) -> Vec<MetricsCollector> {
        let Some(metrics) = &self.metrics else {
            return Vec::new();
        };
        if metrics.collectors.is_empty() {
            vec![
                MetricsCollector::Gpu,
                MetricsCollector::Slurm,
                MetricsCollector::Cpu,
            ]
        } else {
            metrics.collectors.clone()
        }
    }

    /// Returns the effective runtime metrics collectors given whether the
    /// allocation or any service requests GPUs.
    ///
    /// Explicit `slurm.metrics.collectors` lists are always preserved verbatim.
    /// When `collectors` is defaulted and no GPUs are requested, the GPU
    /// collector is omitted so CPU-only jobs do not emit false GPU degradation.
    #[must_use]
    pub fn effective_metrics_collectors(&self, gpu_requested: bool) -> Vec<MetricsCollector> {
        let Some(metrics) = &self.metrics else {
            return Vec::new();
        };
        if !metrics.collectors.is_empty() {
            return metrics.collectors.clone();
        }
        if gpu_requested || self.requests_gpu() {
            vec![
                MetricsCollector::Gpu,
                MetricsCollector::Slurm,
                MetricsCollector::Cpu,
            ]
        } else {
            vec![MetricsCollector::Slurm, MetricsCollector::Cpu]
        }
    }

    /// Returns whether the advisory idle-resource watchdog is enabled.
    #[must_use]
    pub fn watchdog_enabled(&self) -> bool {
        self.watchdog
            .as_ref()
            .is_some_and(|watchdog| watchdog.enabled.unwrap_or(true))
    }

    /// Returns whether this allocation requests any GPU resources.
    #[must_use]
    pub fn requests_gpu(&self) -> bool {
        self.gpus.unwrap_or(0) > 0
            || self.gpus_per_node.unwrap_or(0) > 0
            || self.gpus_per_task.unwrap_or(0) > 0
            || self.cpus_per_gpu.unwrap_or(0) > 0
            || self.mem_per_gpu.is_some()
            || self.gres.as_deref().is_some_and(gres_requests_gpu)
    }

    /// Returns whether teardown artifact collection is enabled.
    #[must_use]
    pub fn artifacts_enabled(&self) -> bool {
        self.artifacts.is_some()
    }

    /// Returns the configured artifact collection policy or the default.
    #[must_use]
    pub fn artifacts_collect_policy(&self) -> ArtifactCollectPolicy {
        self.artifacts
            .as_ref()
            .map(|artifacts| artifacts.collect)
            .unwrap_or_default()
    }

    /// Returns whether compute-node teardown SHA-256 digesting is enabled.
    #[must_use]
    pub fn artifacts_digests_enabled(&self) -> bool {
        self.artifacts
            .as_ref()
            .is_some_and(|artifacts| artifacts.digests)
    }

    /// Returns the compute-node teardown SHA-256 digest budget in seconds.
    #[must_use]
    pub fn artifacts_digest_timeout_seconds(&self) -> u64 {
        self.artifacts
            .as_ref()
            .and_then(|artifacts| artifacts.digest_timeout)
            .map(SpecDuration::as_seconds)
            .unwrap_or(DEFAULT_ARTIFACT_DIGEST_TIMEOUT_SECONDS)
    }

    /// Returns the configured driver services whose joint successful completion
    /// cleanly ends the allocation.
    #[must_use]
    pub fn complete_on_services(&self) -> &[String] {
        self.complete_on.as_deref().unwrap_or(&[])
    }

    /// Returns the graceful `SIGTERM`→`SIGKILL` teardown grace period in seconds.
    #[must_use]
    pub fn teardown_grace_seconds(&self) -> u64 {
        self.teardown_grace
            .map(SpecDuration::as_seconds)
            .unwrap_or(DEFAULT_TEARDOWN_GRACE_SECONDS)
    }

    /// Returns the configured shared resume directory when resume semantics are enabled.
    #[must_use]
    pub fn resume_dir(&self) -> Option<&str> {
        self.resume.as_ref().map(|resume| resume.path.as_str())
    }

    /// Returns normalized email events in stable order.
    #[must_use]
    pub fn notify_email_events(&self) -> Vec<NotifyEvent> {
        let Some(notify) = self.notify.as_ref() else {
            return Vec::new();
        };
        normalize_notify_events(&notify.on)
    }

    /// Returns the configured notification email recipient, if any.
    #[must_use]
    pub fn notify_email_recipient(&self) -> Option<&str> {
        self.notify.as_ref().map(|notify| notify.to.as_str())
    }

    /// Returns the normalized Slurm mail-type value when first-class
    /// notifications are configured.
    #[must_use]
    pub fn notify_mail_type_value(&self) -> Option<String> {
        let events = self.notify_email_events();
        if events.is_empty() {
            return None;
        }
        Some(
            events
                .into_iter()
                .map(notify_event_mail_type)
                .collect::<Vec<_>>()
                .join(","),
        )
    }

    /// Returns the normalized Slurm dependency CLI value, if configured.
    #[must_use]
    pub fn dependency_cli_value(&self) -> Option<String> {
        self.dependency
            .as_ref()
            .and_then(JobDependencySpec::cli_value)
    }

    /// Returns whether this config uses a scheduler-level dependency.
    #[must_use]
    pub fn has_scheduler_dependency(&self) -> bool {
        self.dependency.is_some()
    }

    /// Returns the `--signal` directive value (`[B:]<name>@<sec>`) when a
    /// first-class signal is configured.
    #[must_use]
    pub fn signal_directive_value(&self) -> Option<String> {
        self.signal.as_ref().map(|signal| {
            let prefix = match signal.shell {
                SignalShellTarget::Step => "",
                SignalShellTarget::Batch => "B:",
            };
            format!(
                "{prefix}{}@{}",
                signal.name.as_sbatch_token(),
                signal.at.as_seconds()
            )
        })
    }

    /// Validates semantic rules that serde alone cannot express.
    ///
    /// # Errors
    ///
    /// Returns an error when allocation, metrics, artifact, or resume settings
    /// violate `hpc-compose`'s supported Slurm model.
    pub fn validate(&self) -> Result<()> {
        self.validate_with_pending_profile(false)
    }

    pub(in super::super) fn validate_with_pending_profile(&self, pending: bool) -> Result<()> {
        validate_sbatch_safe_string(self.resources.as_deref(), "slurm.resources")?;
        if self
            .resources
            .as_deref()
            .is_some_and(|value| value.trim().is_empty())
        {
            return Err(SpecError::EmptyField {
                field: "slurm.resources".into(),
            }
            .into());
        }
        validate_positive_u32(self.nodes, "slurm.nodes")?;
        validate_positive_u32(self.ntasks, "slurm.ntasks")?;
        validate_positive_u32(self.ntasks_per_node, "slurm.ntasks_per_node")?;
        validate_positive_u32(self.cpus_per_task, "slurm.cpus_per_task")?;
        validate_positive_u32(self.gpus, "slurm.gpus")?;
        validate_positive_u32(self.gpus_per_node, "slurm.gpus_per_node")?;
        validate_positive_u32(self.gpus_per_task, "slurm.gpus_per_task")?;
        validate_positive_u32(self.cpus_per_gpu, "slurm.cpus_per_gpu")?;
        if self.cpus_per_task.is_some() && self.cpus_per_gpu.is_some() {
            bail!("slurm.cpus_per_task cannot be combined with slurm.cpus_per_gpu");
        }
        if self.mem.is_some() && self.mem_per_gpu.is_some() {
            bail!("slurm.mem cannot be combined with slurm.mem_per_gpu");
        }
        validate_sbatch_safe_string(self.job_name.as_deref(), "slurm.job_name")?;
        validate_sbatch_safe_string(self.partition.as_deref(), "slurm.partition")?;
        validate_sbatch_safe_string(self.account.as_deref(), "slurm.account")?;
        validate_sbatch_safe_string(self.qos.as_deref(), "slurm.qos")?;
        validate_sbatch_safe_string(self.reservation.as_deref(), "slurm.reservation")?;
        validate_sbatch_safe_string(self.licenses.as_deref(), "slurm.licenses")?;
        validate_sbatch_safe_string(self.constraint.as_deref(), "slurm.constraint")?;
        validate_sbatch_safe_string(self.time.as_deref(), "slurm.time")?;
        validate_slurm_time_format(self.time.as_deref(), "slurm.time")?;
        validate_sbatch_safe_string(self.mem.as_deref(), "slurm.mem")?;
        validate_sbatch_safe_string(self.gres.as_deref(), "slurm.gres")?;
        validate_sbatch_safe_string(self.mem_per_gpu.as_deref(), "slurm.mem_per_gpu")?;
        validate_slurm_memory_size(self.mem.as_deref(), "slurm.mem")?;
        validate_slurm_memory_size(self.mem_per_gpu.as_deref(), "slurm.mem_per_gpu")?;
        validate_gpu_gres(self.gres.as_deref(), "slurm.gres")?;
        validate_sbatch_safe_string(self.gpu_bind.as_deref(), "slurm.gpu_bind")?;
        validate_sbatch_safe_string(self.cpu_bind.as_deref(), "slurm.cpu_bind")?;
        validate_sbatch_safe_string(self.mem_bind.as_deref(), "slurm.mem_bind")?;
        validate_sbatch_safe_string(self.distribution.as_deref(), "slurm.distribution")?;
        validate_sbatch_safe_string(self.hint.as_deref(), "slurm.hint")?;
        validate_hint_cpu_bind(self.hint.as_deref(), self.cpu_bind.as_deref(), "slurm")?;
        validate_sbatch_safe_string(self.output.as_deref(), "slurm.output")?;
        validate_sbatch_safe_string(self.error.as_deref(), "slurm.error")?;
        validate_slurm_log_pattern(self.output.as_deref(), "slurm.output")?;
        validate_slurm_log_pattern(self.error.as_deref(), "slurm.error")?;
        validate_sbatch_safe_string(self.chdir.as_deref(), "slurm.chdir")?;
        // The runtime root becomes the default #SBATCH --output directory.
        validate_sbatch_safe_string(self.runtime_root.as_deref(), "slurm.runtime_root")?;
        validate_slurm_array_spec(self.array.as_deref(), "slurm.array")?;
        if let Some(dependency) = &self.dependency {
            dependency.validate("slurm.dependency")?;
        }
        validate_sbatch_safe_strings(
            self.submit_args.iter().map(String::as_str),
            "slurm.submit_args",
        )?;
        validate_submit_arg_conflicts(&SubmitArgConflictContext {
            submit_args: &self.submit_args,
            has_mem: self.mem.is_some(),
            has_mem_per_gpu: self.mem_per_gpu.is_some(),
            has_gpus_per_task: self.gpus_per_task.is_some(),
            has_ntasks_per_node: self.ntasks_per_node.is_some(),
            has_hint: self.hint.is_some(),
            has_email_notify: self.notify.is_some(),
        })?;
        validate_gpus_gres_conflict(self.gpus, self.gres.as_deref(), "slurm")?;
        validate_gpus_per_node_gres(self.gpus_per_node, self.gres.as_deref(), "slurm")?;
        if let Some(scratch) = &self.scratch {
            scratch.validate()?;
        }
        for (index, entry) in self.stage_in.iter().enumerate() {
            entry.validate(index)?;
        }
        for (index, entry) in self.stage_out.iter().enumerate() {
            entry.validate(index)?;
        }
        if let Some(burst_buffer) = &self.burst_buffer {
            burst_buffer.validate()?;
        }
        if let Some(metrics) = &self.metrics {
            metrics.validate()?;
        }
        if let Some(watchdog) = &self.watchdog {
            watchdog.validate()?;
        }
        if let Some(artifacts) = &self.artifacts {
            artifacts.validate()?;
        }
        if let Some(resume) = &self.resume {
            resume.validate()?;
        }
        if let Some(notify) = &self.notify {
            notify.validate(self.array.is_some())?;
        }
        // Validate positive factors now. The planner repeats this check with
        // profile defaults in place before interpreting omitted nodes as one.
        let unresolved_nodes = pending && self.nodes.is_none();
        validate_parallelism(
            self.parallelism.as_ref(),
            self.nodes,
            if unresolved_nodes {
                None
            } else {
                self.gpus_per_node
            },
            "slurm",
        )?;
        if let Some(signal) = &self.signal {
            signal.validate()?;
        }
        if let Some(complete_on) = &self.complete_on {
            if complete_on.is_empty() {
                bail!(
                    "slurm.complete_on must list at least one driver service when specified (omit the key to wait for all services)"
                );
            }
            let mut seen = std::collections::BTreeSet::new();
            for (index, service) in complete_on.iter().enumerate() {
                if service.trim().is_empty() {
                    return Err(SpecError::EmptyField {
                        field: format!("slurm.complete_on[{index}]"),
                    }
                    .into());
                }
                if !seen.insert(service.as_str()) {
                    bail!("slurm.complete_on contains duplicate service '{service}'");
                }
            }
        }
        if let Some(grace) = self.teardown_grace.map(SpecDuration::as_seconds)
            && !(1..=MAX_TEARDOWN_GRACE_SECONDS).contains(&grace)
        {
            bail!(
                "slurm.teardown_grace must be between 1 and {MAX_TEARDOWN_GRACE_SECONDS} seconds, got {grace}s"
            );
        }
        validate_phases(&self.phases)?;
        validate_extract_rules(&self.extract)?;
        Ok(())
    }

    pub(in super::super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        interpolate_optional_string(&mut self.resources, vars)?;
        interpolate_optional_string(&mut self.job_name, vars)?;
        interpolate_optional_string(&mut self.partition, vars)?;
        interpolate_optional_string(&mut self.account, vars)?;
        interpolate_optional_string(&mut self.qos, vars)?;
        interpolate_optional_string(&mut self.reservation, vars)?;
        interpolate_optional_string(&mut self.licenses, vars)?;
        interpolate_optional_string(&mut self.time, vars)?;
        interpolate_optional_string(&mut self.mem, vars)?;
        interpolate_optional_string(&mut self.gres, vars)?;
        interpolate_optional_string(&mut self.mem_per_gpu, vars)?;
        interpolate_optional_string(&mut self.gpu_bind, vars)?;
        interpolate_optional_string(&mut self.cpu_bind, vars)?;
        interpolate_optional_string(&mut self.mem_bind, vars)?;
        interpolate_optional_string(&mut self.distribution, vars)?;
        interpolate_optional_string(&mut self.hint, vars)?;
        interpolate_optional_string(&mut self.constraint, vars)?;
        interpolate_optional_string(&mut self.output, vars)?;
        interpolate_optional_string(&mut self.error, vars)?;
        interpolate_optional_string(&mut self.chdir, vars)?;
        interpolate_optional_string(&mut self.array, vars)?;
        if let Some(dependency) = &mut self.dependency {
            dependency.interpolate(vars)?;
        }
        for value in self.env.values_mut() {
            *value = interpolate_string(value, vars)?;
        }
        interpolate_optional_string(&mut self.cache_dir, vars)?;
        interpolate_optional_string(&mut self.enroot_temp_dir, vars)?;
        interpolate_optional_string(&mut self.runtime_root, vars)?;
        if let Some(scratch) = &mut self.scratch {
            scratch.interpolate(vars)?;
        }
        for entry in &mut self.stage_in {
            entry.interpolate(vars)?;
        }
        for entry in &mut self.stage_out {
            entry.interpolate(vars)?;
        }
        if let Some(artifacts) = &mut self.artifacts {
            artifacts.interpolate(vars)?;
        }
        if let Some(resume) = &mut self.resume {
            resume.interpolate(vars)?;
        }
        if let Some(notify) = &mut self.notify {
            notify.interpolate(vars)?;
        }
        interpolate_vec_strings(&mut self.submit_args, vars)?;
        if let Some(complete_on) = &mut self.complete_on {
            interpolate_vec_strings(complete_on, vars)?;
        }
        for phase in &mut self.phases {
            phase.interpolate(vars)?;
        }
        for rule in &mut self.extract {
            rule.interpolate(vars)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn effective_metrics_collectors_skips_gpu_when_none_requested_unless_explicit() {
        let mut cfg = SlurmConfig {
            metrics: Some(MetricsConfig {
                enabled: Some(true),
                interval: None,
                collectors: Vec::new(),
            }),
            ..SlurmConfig::default()
        };
        assert_eq!(
            cfg.effective_metrics_collectors(false),
            vec![MetricsCollector::Slurm, MetricsCollector::Cpu]
        );
        assert_eq!(
            cfg.effective_metrics_collectors(true),
            vec![
                MetricsCollector::Gpu,
                MetricsCollector::Slurm,
                MetricsCollector::Cpu
            ]
        );

        cfg.metrics = Some(MetricsConfig {
            enabled: Some(true),
            interval: None,
            collectors: vec![MetricsCollector::Gpu, MetricsCollector::Cpu],
        });
        assert_eq!(
            cfg.effective_metrics_collectors(false),
            vec![MetricsCollector::Gpu, MetricsCollector::Cpu]
        );
    }

    #[test]
    fn raw_submit_arg_value_handles_separate_inline_and_last_override_forms() {
        let cfg = SlurmConfig {
            submit_args: vec![
                "--cpus-per-task".into(),
                "4".into(),
                "--mem-per-cpu=2G".into(),
                "--cpus-per-task=8".into(),
                "-c".into(),
                "16".into(),
                "--cpus-per-task-extra=99".into(),
            ],
            ..SlurmConfig::default()
        };
        assert_eq!(cfg.raw_submit_arg_value("--cpus-per-task"), Some("8"));
        assert_eq!(cfg.raw_submit_arg_value("--mem-per-cpu"), Some("2G"));
        assert_eq!(cfg.raw_submit_arg_value("-c"), Some("16"));
        assert_eq!(cfg.raw_submit_arg_value("--partition"), None);

        // A dangling flag at the end keeps any previously parsed value.
        let dangling = SlurmConfig {
            submit_args: vec!["--mem-per-cpu=4G".into(), "--mem-per-cpu".into()],
            ..SlurmConfig::default()
        };
        assert_eq!(dangling.raw_submit_arg_value("--mem-per-cpu"), Some("4G"));
    }
}
