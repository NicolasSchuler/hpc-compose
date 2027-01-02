use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Deserializer, Serialize, de};

use super::env::SoftwareEnvConfig;
use super::interpolate::{
    InterpolationVars, interpolate_optional_string, interpolate_string, interpolate_vec_strings,
};
use super::mpi::MpiConfig;
use super::observability::{
    ExtractRuleSpec, MetricsCollector, MetricsConfig, NotifyConfig, NotifyEvent, PhaseSpec,
    WatchdogConfig, normalize_notify_events, notify_event_mail_type, validate_extract_rules,
    validate_phases,
};
use super::raw_options::{
    ExtraSrunArgConflictContext, SubmitArgConflictContext, validate_extra_srun_arg_conflicts,
    validate_submit_arg_conflicts,
};
use super::storage::{
    ArtifactCollectPolicy, ArtifactsConfig, BurstBufferConfig, CleanupConfig, ResumeConfig,
    ScratchConfig, ServiceScratchConfig, StageInConfig, StageOutConfig,
};
use super::validation::{
    SpecDuration, gres_requests_gpu, parse_slurm_time_limit, validate_gpu_gres,
    validate_gpus_gres_conflict, validate_gpus_per_node_gres, validate_hint_cpu_bind,
    validate_positive_u32, validate_sbatch_safe_string, validate_sbatch_safe_strings,
    validate_shell_hook_script, validate_slurm_array_spec, validate_slurm_job_id,
    validate_slurm_log_pattern, validate_slurm_memory_size, validate_slurm_time_format,
};
use crate::domain::parse_node_index_ranges;
use crate::spec_error::SpecError;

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

/// Default graceful SIGTERM->SIGKILL teardown grace period in seconds.
pub(crate) const DEFAULT_TEARDOWN_GRACE_SECONDS: u64 = 15;
const MAX_TEARDOWN_GRACE_SECONDS: u64 = 600;

/// Top-level `slurm` configuration shared by all services.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SlurmConfig {
    #[serde(skip)]
    pub software_env: SoftwareEnvConfig,
    #[serde(default)]
    pub resources: Option<String>,
    #[serde(default)]
    pub job_name: Option<String>,
    #[serde(default)]
    pub partition: Option<String>,
    #[serde(default)]
    pub account: Option<String>,
    #[serde(default)]
    pub qos: Option<String>,
    #[serde(default)]
    pub reservation: Option<String>,
    #[serde(default)]
    pub licenses: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_slurm_time")]
    pub time: Option<String>,
    #[serde(default)]
    pub nodes: Option<u32>,
    #[serde(default)]
    pub ntasks: Option<u32>,
    #[serde(default)]
    pub ntasks_per_node: Option<u32>,
    #[serde(default)]
    pub cpus_per_task: Option<u32>,
    #[serde(default)]
    pub mem: Option<String>,
    #[serde(default)]
    pub gres: Option<String>,
    #[serde(default)]
    pub gpus: Option<u32>,
    #[serde(default)]
    pub gpus_per_node: Option<u32>,
    #[serde(default)]
    pub gpus_per_task: Option<u32>,
    #[serde(default)]
    pub cpus_per_gpu: Option<u32>,
    #[serde(default)]
    pub mem_per_gpu: Option<String>,
    #[serde(default)]
    pub gpu_bind: Option<String>,
    #[serde(default)]
    pub cpu_bind: Option<String>,
    #[serde(default)]
    pub mem_bind: Option<String>,
    #[serde(default)]
    pub distribution: Option<String>,
    #[serde(default)]
    pub hint: Option<String>,
    #[serde(default)]
    pub constraint: Option<String>,
    #[serde(default)]
    pub output: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub chdir: Option<String>,
    #[serde(default)]
    pub array: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependency: Option<JobDependencySpec>,
    #[serde(default)]
    pub requeue: Option<bool>,
    #[serde(default)]
    pub signal: Option<SignalConfig>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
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
    #[serde(default)]
    pub cleanup: CleanupConfig,
    #[serde(default)]
    pub scratch: Option<ScratchConfig>,
    #[serde(default)]
    pub stage_in: Vec<StageInConfig>,
    #[serde(default)]
    pub stage_out: Vec<StageOutConfig>,
    #[serde(default)]
    pub burst_buffer: Option<BurstBufferConfig>,
    #[serde(default)]
    pub metrics: Option<MetricsConfig>,
    #[serde(default)]
    pub watchdog: Option<WatchdogConfig>,
    #[serde(default)]
    pub artifacts: Option<ArtifactsConfig>,
    #[serde(default)]
    pub resume: Option<ResumeConfig>,
    #[serde(default)]
    pub notify: Option<NotifyConfig>,
    #[serde(default)]
    pub setup: Vec<String>,
    #[serde(default)]
    pub submit_args: Vec<String>,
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

fn is_false_slurm(value: &bool) -> bool {
    !*value
}

/// Deserializes optional Slurm walltime values from either a string (`"30"`,
/// `"00:30:00"`, `"1-00:00:00"`) or a non-negative integer number of minutes
/// (`30` -> `"30"`).
fn deserialize_optional_slurm_time<'de, D>(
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

/// Unified Slurm job dependency configuration (`slurm.dependency`).
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobDependencySpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<JobDependencyCondition>,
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

    fn validate(&self, field: &str) -> Result<()> {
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

    fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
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

/// Per-service `slurm` overrides.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ServiceSlurmConfig {
    #[serde(skip)]
    pub software_env: SoftwareEnvConfig,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub nodes: Option<u32>,
    #[serde(default)]
    pub placement: Option<ServicePlacementSpec>,
    #[serde(default)]
    pub ntasks: Option<u32>,
    #[serde(default)]
    pub ntasks_per_node: Option<u32>,
    #[serde(default)]
    pub cpus_per_task: Option<u32>,
    #[serde(default)]
    pub gpus: Option<u32>,
    #[serde(default)]
    pub gres: Option<String>,
    #[serde(default)]
    pub gpus_per_node: Option<u32>,
    #[serde(default)]
    pub gpus_per_task: Option<u32>,
    #[serde(default)]
    pub cpus_per_gpu: Option<u32>,
    #[serde(default)]
    pub mem_per_gpu: Option<String>,
    #[serde(default)]
    pub gpu_bind: Option<String>,
    #[serde(default)]
    pub cpu_bind: Option<String>,
    #[serde(default)]
    pub mem_bind: Option<String>,
    #[serde(default)]
    pub distribution: Option<String>,
    #[serde(default)]
    pub hint: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_slurm_time")]
    pub time_limit: Option<String>,
    #[serde(default)]
    pub extra_srun_args: Vec<String>,
    #[serde(default)]
    pub mpi: Option<MpiConfig>,
    #[serde(default)]
    pub failure_policy: Option<ServiceFailurePolicySpec>,
    #[serde(default)]
    pub prologue: Option<ServiceHookSpec>,
    #[serde(default)]
    pub epilogue: Option<ServiceHookSpec>,
    #[serde(default)]
    pub hooks: Vec<ServiceEventHookSpec>,
    #[serde(default)]
    pub scratch: Option<ServiceScratchConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallelism: Option<ParallelismConfig>,
}

/// Where a per-service hook runs.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ServiceHookContext {
    /// Run the hook in the generated batch-script supervisor on the host.
    #[default]
    Host,
    /// Run the hook inside the service container.
    Container,
}

/// Per-service prologue or epilogue hook.
///
/// YAML accepts either a string shorthand, which defaults to host execution, or
/// an object with explicit `context` and `script` fields.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ServiceHookSpec {
    /// Execution context for this hook.
    pub context: ServiceHookContext,
    /// Shell script body to run for this hook.
    pub script: String,
}

/// Event emitted by the service failure-policy supervisor.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ServiceHookEvent {
    /// A failed service is about to be relaunched by `restart_on_failure`.
    Restart,
    /// A failed service exceeded the rolling restart-window guard.
    WindowExhausted,
}

/// Per-service failure-policy event hook.
#[allow(missing_docs)]
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ServiceEventHookSpec {
    pub on: ServiceHookEvent,
    #[serde(default)]
    pub context: ServiceHookContext,
    pub script: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RawServiceHookSpec {
    Script(String),
    Object(RawServiceHookObject),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawServiceHookObject {
    #[serde(default)]
    context: ServiceHookContext,
    script: String,
}

impl<'de> Deserialize<'de> for ServiceHookSpec {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        match RawServiceHookSpec::deserialize(deserializer)? {
            RawServiceHookSpec::Script(script) => Ok(Self {
                context: ServiceHookContext::Host,
                script,
            }),
            RawServiceHookSpec::Object(raw) => Ok(Self {
                context: raw.context,
                script: raw.script,
            }),
        }
    }
}

/// First-class service placement selector inside one Slurm allocation.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ServicePlacementSpec {
    #[serde(default)]
    pub node_range: Option<String>,
    #[serde(default)]
    pub node_count: Option<u32>,
    #[serde(default)]
    pub node_percent: Option<u32>,
    #[serde(default)]
    pub share_with: Option<String>,
    #[serde(default)]
    pub start_index: Option<u32>,
    #[serde(default)]
    pub exclude: Option<String>,
    #[serde(default)]
    pub allow_overlap: bool,
}

/// Descriptive tensor/pipeline parallelism geometry for one Slurm scope.
///
/// This is advisory metadata only. It emits no `#SBATCH`/`srun` flag and does
/// not change allocation or placement; it surfaces as the
/// `HPC_COMPOSE_TP_SIZE`/`HPC_COMPOSE_PP_SIZE` launch-environment variables and
/// is cross-checked against `gpus_per_node` at validation time.
#[allow(missing_docs)]
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ParallelismConfig {
    pub tensor: u32,
    pub pipeline: u32,
}

/// POSIX signal that Slurm's `--signal` may deliver to a job before its time
/// limit, restricted to the safe early-warning set.
// Manual `Serialize`/`Deserialize` below emit/accept uppercase names; keep the
// generated JSON Schema's enum values in sync so a published output schema
// matches the real serialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, schemars::JsonSchema)]
#[schemars(rename_all = "UPPERCASE")]
pub enum SignalName {
    /// `SIGHUP` (1).
    Hup,
    /// `SIGINT` (2).
    Int,
    /// `SIGQUIT` (3).
    Quit,
    /// `SIGUSR1` (10) — the conventional checkpoint/preemption signal.
    Usr1,
    /// `SIGUSR2` (12).
    Usr2,
    /// `SIGTERM` (15).
    Term,
}

/// Human-readable whitelist reused in the deserialization error.
const SIGNAL_NAME_WHITELIST: &str =
    "HUP, INT, QUIT, USR1, USR2, TERM (or the numeric aliases 1, 2, 3, 10, 12, 15)";

impl SignalName {
    /// Returns the canonical uppercase signal name (no `SIG` prefix).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hup => "HUP",
            Self::Int => "INT",
            Self::Quit => "QUIT",
            Self::Usr1 => "USR1",
            Self::Usr2 => "USR2",
            Self::Term => "TERM",
        }
    }

    /// Returns the token embedded into the `--signal` directive value.
    #[must_use]
    pub fn as_sbatch_token(self) -> &'static str {
        self.as_str()
    }

    /// Whether the batch teardown already installs an INT/TERM trap that
    /// performs graceful shutdown, so no extra forwarding trap is required.
    fn is_teardown_signal(self) -> bool {
        matches!(self, Self::Int | Self::Term)
    }

    fn from_name(value: &str) -> Option<Self> {
        match value {
            "HUP" => Some(Self::Hup),
            "INT" => Some(Self::Int),
            "QUIT" => Some(Self::Quit),
            "USR1" => Some(Self::Usr1),
            "USR2" => Some(Self::Usr2),
            "TERM" => Some(Self::Term),
            _ => None,
        }
    }

    fn from_number(value: u16) -> Option<Self> {
        match value {
            1 => Some(Self::Hup),
            2 => Some(Self::Int),
            3 => Some(Self::Quit),
            10 => Some(Self::Usr1),
            12 => Some(Self::Usr2),
            15 => Some(Self::Term),
            _ => None,
        }
    }
}

impl Serialize for SignalName {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

/// Accepts either the signal name (`USR1`) or its numeric alias (`10`) before
/// the whitelist is enforced, mirroring `MpiType`'s manual parse.
#[derive(Deserialize)]
#[serde(untagged)]
enum RawSignalName {
    Text(String),
    Num(u16),
}

impl<'de> Deserialize<'de> for SignalName {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawSignalName::deserialize(deserializer)?;
        let (resolved, got) = match raw {
            RawSignalName::Text(text) => {
                let normalized = text.trim().to_ascii_uppercase();
                let resolved = Self::from_name(&normalized)
                    .or_else(|| normalized.parse::<u16>().ok().and_then(Self::from_number));
                (resolved, text)
            }
            RawSignalName::Num(number) => (Self::from_number(number), number.to_string()),
        };
        resolved.ok_or_else(|| {
            de::Error::custom(format!(
                "unsupported slurm.signal.name '{got}'; use one of {SIGNAL_NAME_WHITELIST}"
            ))
        })
    }
}

/// Which process the `--signal` reaches.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum SignalShellTarget {
    /// Deliver straight to each service's job step (no directive prefix). The
    /// application handles the signal itself; no trap is rendered.
    #[default]
    Step,
    /// Deliver only to the batch shell (`B:` prefix); a non-exiting forwarding
    /// trap relays the signal to the running services.
    Batch,
}

/// First-class Slurm `--signal` early-warning configuration.
#[allow(missing_docs)]
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SignalConfig {
    pub name: SignalName,
    pub at: SpecDuration,
    #[serde(default)]
    pub shell: SignalShellTarget,
}

impl SignalConfig {
    /// Returns the signal lead time in seconds.
    #[must_use]
    pub const fn at_seconds(&self) -> u64 {
        self.at.as_seconds()
    }

    /// Validates the `at` bound.
    ///
    /// # Errors
    ///
    /// Returns an error when `at` is outside Slurm's supported
    /// `1..=65535` range (`0` is rejected because it defeats the early warning).
    pub fn validate(&self) -> Result<()> {
        let secs = self.at.as_seconds();
        if !(1..=65_535).contains(&secs) {
            return Err(SpecError::SignalDelayOutOfRange { value: secs }.into());
        }
        Ok(())
    }

    /// Returns the signal name a batch-shell forwarding trap must install, or
    /// `None` when no extra trap is needed: step delivery reaches the job step
    /// directly, and a batch INT/TERM is already handled by the teardown traps.
    #[must_use]
    pub fn extra_trap_target(&self) -> Option<&'static str> {
        (self.shell == SignalShellTarget::Batch && !self.name.is_teardown_signal())
            .then(|| self.name.as_sbatch_token())
    }
}

/// Per-service failure mode inside a single batch job.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ServiceFailureMode {
    /// Any non-zero service exit fails the whole job.
    #[default]
    FailJob,
    /// Non-zero exits are recorded but do not fail the whole job.
    Ignore,
    /// Non-zero exits trigger bounded restarts before failing the job.
    RestartOnFailure,
}

impl ServiceFailureMode {
    /// Returns the stable label used in rendered scripts and runtime state.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::FailJob => "fail_job",
            Self::Ignore => "ignore",
            Self::RestartOnFailure => "restart_on_failure",
        }
    }
}

/// Raw per-service failure policy declaration under `slurm.failure_policy`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ServiceFailurePolicySpec {
    #[serde(default)]
    pub mode: ServiceFailureMode,
    #[serde(default)]
    pub max_restarts: Option<u32>,
    #[serde(default)]
    pub backoff: Option<SpecDuration>,
    #[serde(default)]
    pub window: Option<SpecDuration>,
    #[serde(default)]
    pub max_restarts_in_window: Option<u32>,
}

impl Default for ServiceFailurePolicySpec {
    fn default() -> Self {
        Self {
            mode: ServiceFailureMode::FailJob,
            max_restarts: None,
            backoff: None,
            window: None,
            max_restarts_in_window: None,
        }
    }
}

/// Normalized per-service failure policy with defaults resolved.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ServiceFailurePolicy {
    pub mode: ServiceFailureMode,
    pub max_restarts: u32,
    #[serde(rename = "backoff")]
    pub backoff_seconds: u64,
    #[serde(rename = "window")]
    pub window_seconds: u64,
    pub max_restarts_in_window: u32,
}

impl Default for ServiceFailurePolicy {
    fn default() -> Self {
        Self {
            mode: ServiceFailureMode::FailJob,
            max_restarts: 0,
            backoff_seconds: 0,
            window_seconds: 0,
            max_restarts_in_window: 0,
        }
    }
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
    /// allocation or any service requests GPUs (`ANA-21`).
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
            .unwrap_or(super::storage::DEFAULT_ARTIFACT_DIGEST_TIMEOUT_SECONDS)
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

    pub(super) fn validate_with_pending_profile(&self, pending: bool) -> Result<()> {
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

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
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
        const DEFAULT_MAX_RESTARTS: u32 = 3;
        const DEFAULT_BACKOFF_SECONDS: u64 = 5;
        const DEFAULT_WINDOW_SECONDS: u64 = 60;

        let Some(policy) = &self.failure_policy else {
            return Ok(ServiceFailurePolicy::default());
        };

        match policy.mode {
            ServiceFailureMode::FailJob | ServiceFailureMode::Ignore => {
                if policy.max_restarts.is_some()
                    || policy.backoff.is_some()
                    || policy.window.is_some()
                    || policy.max_restarts_in_window.is_some()
                {
                    bail!(
                        "service '{service_name}' sets slurm.failure_policy.max_restarts/backoff/window/max_restarts_in_window, but those fields are only valid when mode is restart_on_failure"
                    );
                }
                Ok(ServiceFailurePolicy {
                    mode: policy.mode,
                    max_restarts: 0,
                    backoff_seconds: 0,
                    window_seconds: 0,
                    max_restarts_in_window: 0,
                })
            }
            ServiceFailureMode::RestartOnFailure => {
                let max_restarts = policy.max_restarts.unwrap_or(DEFAULT_MAX_RESTARTS);
                let backoff_seconds = policy
                    .backoff
                    .map(SpecDuration::as_seconds)
                    .unwrap_or(DEFAULT_BACKOFF_SECONDS);
                let window_seconds = policy
                    .window
                    .map(SpecDuration::as_seconds)
                    .unwrap_or(DEFAULT_WINDOW_SECONDS);
                let max_restarts_in_window = policy.max_restarts_in_window.unwrap_or(max_restarts);
                if max_restarts == 0 {
                    bail!(
                        "service '{service_name}' sets slurm.failure_policy.max_restarts to 0; use a value of at least 1"
                    );
                }
                if backoff_seconds == 0 {
                    bail!(
                        "service '{service_name}' sets slurm.failure_policy.backoff to 0; use a value of at least 1 second"
                    );
                }
                if window_seconds == 0 {
                    bail!(
                        "service '{service_name}' sets slurm.failure_policy.window to 0; use a value of at least 1 second"
                    );
                }
                if max_restarts_in_window == 0 {
                    bail!(
                        "service '{service_name}' sets slurm.failure_policy.max_restarts_in_window to 0; use a value of at least 1"
                    );
                }
                Ok(ServiceFailurePolicy {
                    mode: policy.mode,
                    max_restarts,
                    backoff_seconds,
                    window_seconds,
                    max_restarts_in_window,
                })
            }
        }
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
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

impl ServiceHookSpec {
    fn validate(&self, field: &str) -> Result<()> {
        validate_shell_hook_script(&self.script, field)
    }

    /// Returns true when this hook runs inside the service container.
    #[must_use]
    pub fn is_container(&self) -> bool {
        self.context == ServiceHookContext::Container
    }
}

impl ServiceEventHookSpec {
    fn validate(&self, field: &str) -> Result<()> {
        validate_shell_hook_script(&self.script, field)?;
        if self.context != ServiceHookContext::Host {
            bail!(
                "{field}.context must be host; event-driven hooks do not support container context"
            );
        }
        Ok(())
    }
}

impl ServicePlacementSpec {
    fn validate(&self, service_name: &str) -> Result<()> {
        let selector_count = usize::from(self.node_range.is_some())
            + usize::from(self.node_count.is_some())
            + usize::from(self.node_percent.is_some())
            + usize::from(self.share_with.is_some());
        if selector_count != 1 {
            bail!(
                "service '{service_name}' slurm.placement must set exactly one of node_range, node_count, node_percent, or share_with"
            );
        }

        validate_node_index_expr(
            self.node_range.as_deref(),
            &format!("service '{service_name}' slurm.placement.node_range"),
        )?;
        validate_node_index_expr(
            self.exclude.as_deref(),
            &format!("service '{service_name}' slurm.placement.exclude"),
        )?;

        if let Some(count) = self.node_count
            && count == 0
        {
            bail!("service '{service_name}' slurm.placement.node_count must be at least 1");
        }
        if let Some(percent) = self.node_percent
            && !(1..=100).contains(&percent)
        {
            bail!(
                "service '{service_name}' slurm.placement.node_percent must be between 1 and 100"
            );
        }
        if let Some(target) = self.share_with.as_deref() {
            if target.trim().is_empty() {
                bail!("service '{service_name}' slurm.placement.share_with must not be empty");
            }
            if self.start_index.is_some() || self.exclude.is_some() {
                bail!(
                    "service '{service_name}' slurm.placement.share_with cannot be combined with start_index or exclude"
                );
            }
        } else if self.start_index.is_some()
            && self.node_count.is_none()
            && self.node_percent.is_none()
        {
            bail!(
                "service '{service_name}' slurm.placement.start_index is only valid with node_count or node_percent"
            );
        }
        Ok(())
    }

    fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        interpolate_optional_string(&mut self.node_range, vars)?;
        interpolate_optional_string(&mut self.share_with, vars)?;
        interpolate_optional_string(&mut self.exclude, vars)?;
        Ok(())
    }
}

fn validate_node_index_expr(value: Option<&str>, label: &str) -> Result<()> {
    let Some(value) = value else {
        return Ok(());
    };
    parse_node_index_ranges(value, label)?;
    Ok(())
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
