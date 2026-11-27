//! Compose-like spec parsing, interpolation, and validation.

mod compose;
mod effective;
mod env;
mod healthcheck;
mod interpolate;
mod load;
mod mpi;
mod observability;
mod parse;
mod raw_options;
mod rendezvous;
mod service;
mod slurm;
mod storage;
mod sweep;
mod validation;

pub use compose::{ComposeSpec, RuntimeBackend, RuntimeConfig, RuntimeGpuPolicy, SecretSpec};
pub use effective::{
    EffectiveArtifactsConfig, EffectiveComposeConfig, EffectiveDependsOnCondition,
    EffectiveEmailNotifyConfig, EffectiveFailurePolicyConfig, EffectiveJobDependency,
    EffectiveMetricsConfig, EffectiveNotifyConfig, EffectivePrepareSpec, EffectiveServiceConfig,
    EffectiveServiceEnrootConfig, EffectiveServiceRuntimeConfig, EffectiveServiceSlurmConfig,
    EffectiveSlurmConfig, EffectiveWatchdogConfig, EffectiveWatchdogResourceConfig,
};
pub use env::{EnvFileSpec, EnvironmentSpec, ModuleEnvSpec, SoftwareEnvConfig, SpackEnvSpec};
pub use healthcheck::{HealthcheckDuration, HealthcheckSpec, HealthcheckTest, ReadinessSpec};
pub use interpolate::LiteralSensitiveValue;
pub(crate) use load::missing_defaulted_variables_from_str_at_path;
pub use load::{
    literal_sensitive_environment, literal_sensitive_environment_from_str,
    missing_defaulted_variables, missing_defaulted_variables_from_str, referenced_variables,
};
pub use mpi::{HostMpiConfig, MpiConfig, MpiImplementation, MpiLauncher, MpiProfile, MpiType};
pub use observability::{
    EmailNotifyConfig, MetricsCollector, MetricsConfig, NotifyConfig, NotifyEvent, WatchdogAction,
    WatchdogConfig, WatchdogResourceConfig,
};
pub(crate) use raw_options::{
    RawOption, complete_sbatch_option, raw_options, raw_options_are_opaque,
    submit_args_contain_option,
};
pub use rendezvous::{RendezvousClientConfig, RendezvousRegisterConfig, ServiceRendezvousConfig};
pub use service::{
    CommandSpec, DependencyCondition, DependsOnConditionSpec, DependsOnSpec, PrepareSpec,
    ServiceAssertSpec, ServiceDependency, ServiceEnrootConfig, ServiceRuntimeConfig, ServiceSpec,
};
pub use slurm::{
    JobDependency, JobDependencyCondition, JobDependencyMode, JobDependencySpec, ParallelismConfig,
    ResourceProfile, ServiceEventHookSpec, ServiceFailureMode, ServiceFailurePolicy,
    ServiceFailurePolicySpec, ServiceHookContext, ServiceHookEvent, ServiceHookSpec,
    ServicePlacementSpec, ServiceSlurmConfig, SignalConfig, SignalName, SignalShellTarget,
    SlurmConfig,
};
pub use storage::{
    ArtifactBundleSpec, ArtifactCollectPolicy, ArtifactsConfig, BurstBufferConfig, CleanupConfig,
    HfStageKind, HfStageSource, ResumeConfig, RuntimeCacheCleanupPolicy, ScratchCleanupPolicy,
    ScratchConfig, ScratchScope, ServiceScratchConfig, StageInConfig, StageMode, StageOutConfig,
    StageOutWhen,
};
pub use sweep::{
    ObjectiveDirection, SweepConfig, SweepMatrix, SweepObjective, SweepParameterValue,
};
pub(crate) use validation::gres_gpu_count;
pub use validation::{gres_requests_gpu, parse_short_duration, parse_slurm_time_limit};

#[cfg(test)]
use std::path::Path;

#[cfg(test)]
use crate::spec_error::SpecError;
#[cfg(test)]
use interpolate::interpolate_string;
#[cfg(test)]
use parse::load_raw_spec;
#[cfg(test)]
use rendezvous::{validate_rendezvous_metadata_key, validate_rendezvous_name};
#[cfg(test)]
use validation::{
    default_true, parse_duration_seconds, parse_healthcheck_argv, parse_http_probe, parse_nc_probe,
    validate_artifact_bundle_name, validate_artifact_path, validate_resume_path,
    validate_safe_env_name, validate_service_assert_artifact_pattern, validate_service_script,
    validate_slurm_job_id, validate_slurm_log_pattern,
};

#[cfg(test)]
mod tests;
