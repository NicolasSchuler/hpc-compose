//! Compose-like spec parsing, interpolation, and validation.

mod compose;
mod effective;
mod env;
mod healthcheck;
mod interpolate;
mod load;
mod migrate_v1;
mod mpi;
mod observability;
mod parse;
mod raw_options;
mod service;
mod slurm;
mod storage;
mod validation;

pub use compose::{
    ComposeSpec, RuntimeBackend, RuntimeConfig, RuntimeGpuPolicy, RuntimeIsolationConfig,
    RuntimeVerifyConfig, RuntimeVerifyMethod, SecretSpec,
};
pub use effective::{
    EffectiveArtifactsConfig, EffectiveComposeConfig, EffectiveDependsOnCondition,
    EffectiveFailurePolicyConfig, EffectiveJobDependency, EffectiveMetricsConfig,
    EffectiveNotifyConfig, EffectivePrepareSpec, EffectiveServiceConfig,
    EffectiveServiceSlurmConfig, EffectiveSlurmConfig, EffectiveWatchdogConfig,
    EffectiveWatchdogResourceConfig,
};
pub use env::{EnvFileSpec, EnvironmentSpec, ModuleEnvSpec, SoftwareEnvConfig, SpackEnvSpec};
pub use healthcheck::ReadinessSpec;
pub(crate) use interpolate::contains_interpolation_reference;
pub(crate) use load::{ComposeInput, ResolvedSpec};
pub use load::{
    missing_defaulted_variables, missing_defaulted_variables_many, referenced_variables,
    referenced_variables_many,
};
pub(crate) use migrate_v1::{
    DurationPathSegment, DurationSiblingGuard, V1_DURATION_RENAMES, visit_duration_mappings_mut,
};
pub use migrate_v1::{
    parse_upgraded_snapshot_yaml, upgrade_v1_authoring_yaml_value, upgrade_v1_yaml_value,
};
pub use mpi::{HostMpiConfig, MpiConfig, MpiImplementation, MpiProfile, MpiType};
pub(crate) use observability::extract_value_capture_index;
pub use observability::{
    DEFAULT_PHASE_TRACK, ExtractRuleSpec, MetricDirection, MetricsCollector, MetricsConfig,
    NotifyConfig, NotifyEvent, PhaseIdleResource, PhaseServiceEvent, PhaseSpec, PhaseTriggerSpec,
    PhaseWatchdogOverride, WatchdogAction, WatchdogConfig, WatchdogResourceConfig,
};
pub use parse::OverlayProvenance;
pub(crate) use parse::extract_service_names_best_effort;
pub(crate) use raw_options::{raw_options, raw_options_are_opaque};
pub use service::{
    CommandSpec, DependencyCondition, DependsOnConditionSpec, DependsOnSpec, PrepareSpec,
    ServiceAssertSpec, ServiceDependency, ServiceSpec,
};
pub(crate) use slurm::validate_parallelism;
pub use slurm::{
    JobDependencyCondition, JobDependencySpec, ParallelismConfig, ResourceProfile,
    ServiceEventHookSpec, ServiceFailureMode, ServiceFailurePolicy, ServiceFailurePolicySpec,
    ServiceHookContext, ServiceHookEvent, ServiceHookSpec, ServicePlacementSpec,
    ServiceSlurmConfig, SignalConfig, SignalName, SignalShellTarget, SlurmConfig,
};
pub use storage::{
    ArtifactBundleSpec, ArtifactCollectPolicy, ArtifactsConfig, BurstBufferConfig, CleanupConfig,
    HfStageKind, HfStageSource, ResumeConfig, RuntimeCacheCleanupPolicy, ScratchCleanupPolicy,
    ScratchConfig, ScratchScope, ServiceScratchConfig, StageInConfig, StageMode, StageOutConfig,
    StageOutWhen,
};
pub(crate) use validation::gres_gpu_count;
pub use validation::{
    SpecDuration, gres_requests_gpu, parse_short_duration, parse_slurm_time_limit,
    parse_spec_duration,
};

#[cfg(test)]
use std::path::Path;

#[cfg(test)]
use crate::spec_error::SpecError;
#[cfg(test)]
use interpolate::interpolate_string;
#[cfg(test)]
use parse::load_raw_spec;
#[cfg(test)]
use validation::{
    default_true, parse_healthcheck_argv, parse_http_probe, parse_nc_probe,
    validate_artifact_bundle_name, validate_artifact_path, validate_resume_path,
    validate_safe_env_name, validate_service_assert_artifact_pattern, validate_service_script,
    validate_slurm_job_id, validate_slurm_log_pattern,
};

#[cfg(test)]
mod tests;
