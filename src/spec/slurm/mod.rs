//! Slurm allocation, per-service step, signal, placement, hook, and failure-policy specs.

mod allocation;
mod failure_policy;
mod hooks;
mod placement;
mod profile_deps;
mod service;
mod signal;

pub use self::allocation::SlurmConfig;
pub use self::failure_policy::{
    ServiceFailureMode, ServiceFailurePolicy, ServiceFailurePolicySpec,
};
pub use self::hooks::{
    ServiceEventHookSpec, ServiceHookContext, ServiceHookEvent, ServiceHookSpec,
};
pub use self::placement::ServicePlacementSpec;
pub(crate) use self::profile_deps::validate_parallelism;
pub use self::profile_deps::{
    JobDependencyCondition, JobDependencySpec, ParallelismConfig, ResourceProfile,
};
pub use self::service::ServiceSlurmConfig;
pub use self::signal::{SignalConfig, SignalName, SignalShellTarget};
