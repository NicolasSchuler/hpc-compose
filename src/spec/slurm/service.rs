//! Per-service Slurm step override configuration and validation.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use super::failure_policy::{
    ServiceFailurePolicy, ServiceFailurePolicySpec, normalize_failure_policy,
};
use super::hooks::{ServiceEventHookSpec, ServiceHookSpec};
use super::placement::ServicePlacementSpec;
use super::profile_deps::{
    ParallelismConfig, deserialize_optional_slurm_time, validate_parallelism,
};
use crate::spec::env::SoftwareEnvConfig;
use crate::spec::interpolate::{
    InterpolationVars, interpolate_optional_string, interpolate_string, interpolate_vec_strings,
};
use crate::spec::mpi::MpiConfig;
use crate::spec::raw_options::{ExtraSrunArgConflictContext, validate_extra_srun_arg_conflicts};
use crate::spec::storage::ServiceScratchConfig;
use crate::spec::validation::{
    gres_requests_gpu, parse_slurm_time_limit, validate_gpu_gres, validate_gpus_gres_conflict,
    validate_gpus_per_node_gres, validate_hint_cpu_bind, validate_positive_u32,
    validate_sbatch_safe_string, validate_sbatch_safe_strings, validate_slurm_memory_size,
};

/// Per-service `slurm` overrides.
#[derive(Debug, Clone, Default, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ServiceSlurmConfig {
    /// Derived per-service host-side software environment populated during validation.
    #[serde(skip)]
    pub software_env: SoftwareEnvConfig,
    /// Per-service host-side environment variables exported before `srun`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    /// Explicit node count requested for this step (`--nodes`).
    #[serde(default)]
    pub nodes: Option<u32>,
    /// Optional intra-allocation node placement selector.
    #[serde(default)]
    pub placement: Option<ServicePlacementSpec>,
    /// Step task count (`--ntasks`).
    #[serde(default)]
    pub ntasks: Option<u32>,
    /// Step tasks per node (`--ntasks-per-node`).
    #[serde(default)]
    pub ntasks_per_node: Option<u32>,
    /// Step CPUs per task (`--cpus-per-task`).
    #[serde(default)]
    pub cpus_per_task: Option<u32>,
    /// Step GPU count (`--gpus`).
    #[serde(default)]
    pub gpus: Option<u32>,
    /// Step generic resource request (`--gres`).
    #[serde(default)]
    pub gres: Option<String>,
    /// Step GPUs per node (`--gpus-per-node`).
    #[serde(default)]
    pub gpus_per_node: Option<u32>,
    /// Step GPUs per task (`--gpus-per-task`).
    #[serde(default)]
    pub gpus_per_task: Option<u32>,
    /// Step CPUs per GPU (`--cpus-per-gpu`).
    #[serde(default)]
    pub cpus_per_gpu: Option<u32>,
    /// Step memory per GPU (`--mem-per-gpu`).
    #[serde(default)]
    pub mem_per_gpu: Option<String>,
    /// Step GPU binding policy (`--gpu-bind`).
    #[serde(default)]
    pub gpu_bind: Option<String>,
    /// Step CPU binding policy (`--cpu-bind`).
    #[serde(default)]
    pub cpu_bind: Option<String>,
    /// Step memory binding policy (`--mem-bind`).
    #[serde(default)]
    pub mem_bind: Option<String>,
    /// Step task distribution policy (`--distribution`).
    #[serde(default)]
    pub distribution: Option<String>,
    /// Step compute/memory hint (`--hint`).
    #[serde(default)]
    pub hint: Option<String>,
    /// Advisory per-service walltime limit string or non-negative integer minutes.
    #[serde(default, deserialize_with = "deserialize_optional_slurm_time")]
    pub time_limit: Option<String>,
    /// Extra literal `srun` arguments appended to the step command.
    #[serde(default)]
    pub extra_srun_args: Vec<String>,
    /// Optional first-class MPI configuration for this step.
    #[serde(default)]
    pub mpi: Option<MpiConfig>,
    /// Optional failure-handling policy declaration for this service.
    #[serde(default)]
    pub failure_policy: Option<ServiceFailurePolicySpec>,
    /// Optional prologue hook run before the service starts.
    #[serde(default)]
    pub prologue: Option<ServiceHookSpec>,
    /// Optional epilogue hook run after the service exits.
    #[serde(default)]
    pub epilogue: Option<ServiceHookSpec>,
    /// Optional event-driven hooks run on restart or window exhaustion.
    #[serde(default)]
    pub hooks: Vec<ServiceEventHookSpec>,
    /// Optional per-service scratch mount override.
    #[serde(default)]
    pub scratch: Option<ServiceScratchConfig>,
    /// Optional descriptive tensor/pipeline parallelism geometry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallelism: Option<ParallelismConfig>,
}

impl ServiceSlurmConfig {
    /// Returns whether this service step requests any GPU resources.
    #[must_use]
    pub fn requests_gpu(&self) -> bool {
        self.gpus.unwrap_or(0) > 0
            || self.gpus_per_node.unwrap_or(0) > 0
            || self.gpus_per_task.unwrap_or(0) > 0
            || self.cpus_per_gpu.unwrap_or(0) > 0
            || self.mem_per_gpu.is_some()
            || self.gres.as_deref().is_some_and(gres_requests_gpu)
    }

    /// Validates semantic rules on service-level Slurm options.
    ///
    /// # Errors
    ///
    /// Returns an error when service-level node or task counts are invalid.
    pub fn validate(&self, service_name: &str) -> Result<()> {
        validate_positive_u32(self.nodes, &format!("service '{service_name}' slurm.nodes"))?;
        validate_positive_u32(
            self.ntasks,
            &format!("service '{service_name}' slurm.ntasks"),
        )?;
        validate_positive_u32(
            self.ntasks_per_node,
            &format!("service '{service_name}' slurm.ntasks_per_node"),
        )?;
        validate_positive_u32(
            self.cpus_per_task,
            &format!("service '{service_name}' slurm.cpus_per_task"),
        )?;
        validate_positive_u32(self.gpus, &format!("service '{service_name}' slurm.gpus"))?;
        validate_positive_u32(
            self.gpus_per_node,
            &format!("service '{service_name}' slurm.gpus_per_node"),
        )?;
        validate_positive_u32(
            self.gpus_per_task,
            &format!("service '{service_name}' slurm.gpus_per_task"),
        )?;
        validate_positive_u32(
            self.cpus_per_gpu,
            &format!("service '{service_name}' slurm.cpus_per_gpu"),
        )?;
        if self.cpus_per_task.is_some() && self.cpus_per_gpu.is_some() {
            bail!(
                "service '{service_name}' slurm.cpus_per_task cannot be combined with slurm.cpus_per_gpu"
            );
        }
        validate_sbatch_safe_string(
            self.mem_per_gpu.as_deref(),
            &format!("service '{service_name}' slurm.mem_per_gpu"),
        )?;
        validate_slurm_memory_size(
            self.mem_per_gpu.as_deref(),
            &format!("services.{service_name}.slurm.mem_per_gpu"),
        )?;
        validate_sbatch_safe_string(
            self.gpu_bind.as_deref(),
            &format!("service '{service_name}' slurm.gpu_bind"),
        )?;
        validate_sbatch_safe_string(
            self.cpu_bind.as_deref(),
            &format!("service '{service_name}' slurm.cpu_bind"),
        )?;
        validate_sbatch_safe_string(
            self.mem_bind.as_deref(),
            &format!("service '{service_name}' slurm.mem_bind"),
        )?;
        validate_sbatch_safe_string(
            self.distribution.as_deref(),
            &format!("service '{service_name}' slurm.distribution"),
        )?;
        validate_sbatch_safe_string(
            self.hint.as_deref(),
            &format!("service '{service_name}' slurm.hint"),
        )?;
        validate_hint_cpu_bind(
            self.hint.as_deref(),
            self.cpu_bind.as_deref(),
            &format!("service '{service_name}' slurm"),
        )?;
        // Match the top-level gres/submit_args treatment: a newline or null byte
        // (e.g. injected via ${VAR} interpolation) must not reach the rendered
        // `#SBATCH --gres=` directive or `srun` invocation.
        validate_sbatch_safe_string(
            self.gres.as_deref(),
            &format!("service '{service_name}' slurm.gres"),
        )?;
        validate_sbatch_safe_strings(
            self.extra_srun_args.iter().map(String::as_str),
            &format!("service '{service_name}' slurm.extra_srun_args"),
        )?;
        validate_extra_srun_arg_conflicts(
            &ExtraSrunArgConflictContext {
                extra_srun_args: &self.extra_srun_args,
                has_mem_per_gpu: self.mem_per_gpu.is_some(),
                has_gpus_per_task: self.gpus_per_task.is_some(),
                has_ntasks_per_node: self.ntasks_per_node.is_some(),
                has_hint: self.hint.is_some(),
                has_mpi: self.mpi.is_some(),
            },
            service_name,
        )?;
        validate_gpus_gres_conflict(
            self.gpus,
            self.gres.as_deref(),
            &format!("service '{service_name}' slurm"),
        )?;
        validate_gpus_per_node_gres(
            self.gpus_per_node,
            self.gres.as_deref(),
            &format!("service '{service_name}' slurm"),
        )?;
        validate_gpu_gres(
            self.gres.as_deref(),
            &format!("services.{service_name}.slurm.gres"),
        )?;
        if let Some(placement) = &self.placement {
            placement.validate(service_name)?;
        }
        if let Some(limit) = &self.time_limit {
            parse_slurm_time_limit(limit)
                .with_context(|| format!("service '{service_name}' slurm.time_limit is invalid"))?;
        }
        if let Some(mpi) = &self.mpi {
            mpi.validate(service_name)?;
        }
        if let Some(prologue) = &self.prologue {
            prologue.validate(&format!("service '{service_name}' slurm.prologue"))?;
        }
        if let Some(epilogue) = &self.epilogue {
            epilogue.validate(&format!("service '{service_name}' slurm.epilogue"))?;
        }
        for (index, hook) in self.hooks.iter().enumerate() {
            hook.validate(&format!("service '{service_name}' slurm.hooks[{index}]"))?;
        }
        // When a service omits explicit `nodes` but specifies `placement`, its
        // effective node count depends on placement resolution; validate axis
        // positivity here and let `planner::placement` cross-check against
        // resolved placement nodes.
        let defer_gpu_count_check = self.nodes.is_none() && self.placement.is_some();
        validate_parallelism(
            self.parallelism.as_ref(),
            self.nodes,
            if defer_gpu_count_check {
                None
            } else {
                self.gpus_per_node
            },
            &format!("service '{service_name}' slurm"),
        )?;
        Ok(())
    }

    /// Returns true when either service hook requests container execution.
    #[must_use]
    pub fn has_container_hook(&self) -> bool {
        self.prologue
            .as_ref()
            .is_some_and(ServiceHookSpec::is_container)
            || self
                .epilogue
                .as_ref()
                .is_some_and(ServiceHookSpec::is_container)
    }

    /// Returns the validated per-service failure policy with defaults resolved.
    ///
    /// # Errors
    ///
    /// Returns an error when failure-policy fields are used with an
    /// incompatible mode or contain invalid values.
    pub fn normalized_failure_policy(&self, service_name: &str) -> Result<ServiceFailurePolicy> {
        normalize_failure_policy(self.failure_policy.as_ref(), service_name)
    }

    pub(in super::super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        for value in self.env.values_mut() {
            *value = interpolate_string(value, vars)?;
        }
        if let Some(placement) = &mut self.placement {
            placement.interpolate(vars)?;
        }
        interpolate_optional_string(&mut self.gres, vars)?;
        interpolate_optional_string(&mut self.mem_per_gpu, vars)?;
        interpolate_optional_string(&mut self.gpu_bind, vars)?;
        interpolate_optional_string(&mut self.cpu_bind, vars)?;
        interpolate_optional_string(&mut self.mem_bind, vars)?;
        interpolate_optional_string(&mut self.distribution, vars)?;
        interpolate_optional_string(&mut self.hint, vars)?;
        interpolate_optional_string(&mut self.time_limit, vars)?;
        interpolate_vec_strings(&mut self.extra_srun_args, vars)?;
        if let Some(mpi) = &mut self.mpi {
            mpi.interpolate(vars)?;
        }
        Ok(())
    }
}
