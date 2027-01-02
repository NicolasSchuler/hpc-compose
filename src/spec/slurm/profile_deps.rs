//! Reusable Slurm resource profiles, job dependencies, and parallelism geometry.

use anyhow::{Result, bail};
use serde::{Deserialize, Deserializer, Serialize, de};

use crate::spec::interpolate::{InterpolationVars, interpolate_optional_string};
use crate::spec::validation::validate_slurm_job_id;
use crate::spec_error::SpecError;

/// Deserializes optional Slurm walltime values from either a string (`"30"`,
/// `"00:30:00"`, `"1-00:00:00"`) or a non-negative integer number of minutes
/// (`30` -> `"30"`).
pub(super) fn deserialize_optional_slurm_time<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct SlurmTimeVisitor;

    impl<'de> de::Visitor<'de> for SlurmTimeVisitor {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(
                "a Slurm time string (e.g. \"00:30:00\" or \"30\") or non-negative integer minutes (e.g. 30)",
            )
        }

        fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2>(self, deserializer: D2) -> std::result::Result<Self::Value, D2::Error>
        where
            D2: Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }

        fn visit_u64<E>(self, v: u64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }

        fn visit_i64<E>(self, v: i64) -> std::result::Result<Self::Value, E>
        where
            E: de::Error,
        {
            if v < 0 {
                return Err(E::invalid_value(
                    de::Unexpected::Signed(v),
                    &"a non-negative integer number of minutes (e.g. 30) or a Slurm time string (e.g. \"00:30:00\")",
                ));
            }
            Ok(Some(v.to_string()))
        }

        fn visit_str<E>(self, v: &str) -> std::result::Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }

        fn visit_string<E>(self, v: String) -> std::result::Result<Self::Value, E> {
            Ok(Some(v))
        }
    }

    deserializer.deserialize_option(SlurmTimeVisitor)
}

/// Reusable Slurm resource defaults defined in settings and resolved by the planner.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ResourceProfile {
    /// Default Slurm `--partition` name.
    #[serde(default)]
    pub partition: Option<String>,
    /// Default Slurm `--account` name.
    #[serde(default)]
    pub account: Option<String>,
    /// Default Slurm `--qos` quality of service.
    #[serde(default)]
    pub qos: Option<String>,
    /// Default Slurm `--time` walltime limit string (also accepts non-negative integer minutes).
    #[serde(default, deserialize_with = "deserialize_optional_slurm_time")]
    pub time: Option<String>,
    /// Default allocation node count (`--nodes`).
    #[serde(default)]
    pub nodes: Option<u32>,
    /// Default total task count (`--ntasks`).
    #[serde(default)]
    pub ntasks: Option<u32>,
    /// Default tasks per node (`--ntasks-per-node`).
    #[serde(default)]
    pub ntasks_per_node: Option<u32>,
    /// Default CPUs allocated per task (`--cpus-per-task`).
    #[serde(default)]
    pub cpus_per_task: Option<u32>,
    /// Default memory per node (`--mem`).
    #[serde(default)]
    pub mem: Option<String>,
    /// Default generic resource request (`--gres`).
    #[serde(default)]
    pub gres: Option<String>,
    /// Default allocation GPU count (`--gpus`).
    #[serde(default)]
    pub gpus: Option<u32>,
    /// Default GPUs per node (`--gpus-per-node`).
    #[serde(default)]
    pub gpus_per_node: Option<u32>,
    /// Default GPUs per task (`--gpus-per-task`).
    #[serde(default)]
    pub gpus_per_task: Option<u32>,
    /// Default CPUs per GPU (`--cpus-per-gpu`).
    #[serde(default)]
    pub cpus_per_gpu: Option<u32>,
    /// Default memory per GPU (`--mem-per-gpu`).
    #[serde(default)]
    pub mem_per_gpu: Option<String>,
    /// Default `--gpu-bind` binding policy.
    #[serde(default)]
    pub gpu_bind: Option<String>,
    /// Default `--cpu-bind` binding policy.
    #[serde(default)]
    pub cpu_bind: Option<String>,
    /// Default `--mem-bind` binding policy.
    #[serde(default)]
    pub mem_bind: Option<String>,
    /// Default Slurm `--distribution` task distribution layout.
    #[serde(default)]
    pub distribution: Option<String>,
    /// Default Slurm `--hint` compute/memory hint.
    #[serde(default)]
    pub hint: Option<String>,
    /// Default node feature `--constraint` expression.
    #[serde(default)]
    pub constraint: Option<String>,
}

fn is_false_slurm(value: &bool) -> bool {
    !*value
}

/// Unified Slurm job dependency configuration (`slurm.dependency`).
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobDependencySpec {
    /// Upstream Slurm job ID or array task ID (`12345` or `12345_7`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Scheduler dependency condition applied to `id` (defaults to `afterok`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<JobDependencyCondition>,
    /// Whether to require Slurm `singleton` execution per job name.
    #[serde(default, skip_serializing_if = "is_false_slurm")]
    pub singleton: bool,
}

impl JobDependencySpec {
    /// Returns the normalized dependency condition when `id` is set (defaulting
    /// to `afterok`).
    #[must_use]
    pub fn resolved_condition(&self) -> Option<JobDependencyCondition> {
        self.id
            .as_ref()
            .map(|_| self.condition.unwrap_or(JobDependencyCondition::AfterOk))
    }

    /// Formats the Slurm `--dependency=...` CLI value.
    #[must_use]
    pub fn cli_value(&self) -> Option<String> {
        let mut parts = Vec::new();
        if let Some(id) = self.id.as_deref() {
            let condition = self.condition.unwrap_or(JobDependencyCondition::AfterOk);
            parts.push(format!("{}:{id}", condition.as_str()));
        }
        if self.singleton {
            parts.push("singleton".to_string());
        }
        (!parts.is_empty()).then(|| parts.join(","))
    }

    pub(super) fn validate(&self, field: &str) -> Result<()> {
        if self.id.is_none() && !self.singleton {
            bail!("{field} must set `id`, `singleton: true`, or both");
        }
        if self.id.is_none() && self.condition.is_some() {
            bail!("{field}.condition requires {field}.id");
        }
        if let Some(id) = self.id.as_deref() {
            validate_slurm_job_id(id, field)?;
        }
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        interpolate_optional_string(&mut self.id, vars)
    }
}

/// Slurm job dependency condition for id-based dependencies.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
pub enum JobDependencyCondition {
    /// Start after the target job succeeds.
    #[default]
    #[serde(rename = "afterok")]
    AfterOk,
    /// Start after the target job terminates in any state.
    #[serde(rename = "afterany")]
    AfterAny,
    /// Start after the target job fails.
    #[serde(rename = "afternotok")]
    AfterNotOk,
}

impl JobDependencyCondition {
    /// Returns the Slurm CLI token.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AfterOk => "afterok",
            Self::AfterAny => "afterany",
            Self::AfterNotOk => "afternotok",
        }
    }
}

/// Descriptive tensor/pipeline parallelism geometry for one Slurm scope.
///
/// This is advisory metadata only. It emits no `#SBATCH`/`srun` flag and does
/// not change allocation or placement; it surfaces as the
/// `HPC_COMPOSE_TP_SIZE`/`HPC_COMPOSE_PP_SIZE` launch-environment variables and
/// is cross-checked against `gpus_per_node` at validation time.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ParallelismConfig {
    /// Tensor-parallel degree (`>= 1`).
    pub tensor: u32,
    /// Pipeline-parallel degree (`>= 1`).
    pub pipeline: u32,
}

/// Cross-checks a tensor/pipeline parallelism declaration against the GPU geometry.
///
/// `tensor` and `pipeline` must each be at least 1. When `gpus_per_node` is set,
/// `tensor * pipeline` must equal the total GPU count (`nodes * gpus_per_node`),
/// where `nodes` defaults to 1 when unset at this scope. The product is widened
/// to `u64` to guard against `u32` overflow. This is descriptive-only: it emits
/// no Slurm flags and never changes the allocation.
pub(crate) fn validate_parallelism(
    parallelism: Option<&ParallelismConfig>,
    nodes: Option<u32>,
    gpus_per_node: Option<u32>,
    scope: &str,
) -> Result<()> {
    let Some(parallelism) = parallelism else {
        return Ok(());
    };
    if parallelism.tensor == 0 {
        return Err(SpecError::ParallelismNonPositive {
            scope: scope.to_string(),
            field: "tensor".to_string(),
        }
        .into());
    }
    if parallelism.pipeline == 0 {
        return Err(SpecError::ParallelismNonPositive {
            scope: scope.to_string(),
            field: "pipeline".to_string(),
        }
        .into());
    }
    let Some(gpus_per_node) = gpus_per_node else {
        return Ok(());
    };
    let nodes = nodes.unwrap_or(1);
    let product = u64::from(parallelism.tensor) * u64::from(parallelism.pipeline);
    let expected = u64::from(nodes) * u64::from(gpus_per_node);
    if product != expected {
        return Err(SpecError::ParallelismGpuMismatch {
            scope: scope.to_string(),
            tensor: parallelism.tensor,
            pipeline: parallelism.pipeline,
            nodes,
            gpus_per_node,
            product,
            expected,
        }
        .into());
    }
    Ok(())
}
