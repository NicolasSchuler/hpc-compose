//! Batch-script rendering for prepared runtime plans.

mod annotate;
mod artifact;
mod assertions;
mod command;
mod distributed;
mod features;
mod hooks;
mod host_facts;
mod launchers;
mod local;
mod metrics;
mod options;
mod phases;
mod readiness;
mod runtime_env;
mod sbatch;
mod script;
mod service;
mod sibling_shell;
mod software_env;
mod stage;
mod supervisor;
mod text;

pub use annotate::ProvenanceSpan;
pub use command::{
    build_srun_command, build_srun_command_for_backend, display_srun_command,
    display_srun_command_for_backend, execution_argv,
};
pub use distributed::{
    distributed_environment_names_for_service, parallelism_environment_names_for_service,
};
pub(crate) use launchers::{
    AllocationBootstrapOptions, RSTUDIO_LAUNCH_SCRIPT, build_interactive_image_shell_args,
    push_slurm_salloc_options, push_slurm_srun_options, render_allocation_bootstrap_script,
};
pub use local::{LocalRenderOptions, render_local_script_with_options};
pub use options::{RenderOptions, RenderTarget};
pub use script::{
    RenderedScript, render_script, render_script_annotated, render_script_for_target,
    render_script_with_options, render_structured_script,
};
pub use sibling_shell::{
    SiblingShellInvocation, SiblingShellRequest, build_sibling_shell_step_args,
};
pub use text::log_file_name_for_service;

#[cfg(test)]
use crate::domain::{service_step_name, service_token};
#[cfg(test)]
use crate::planner::ExecutionSpec;
#[cfg(test)]
use crate::runtime_plan::{RuntimePlan, RuntimeService};
#[cfg(test)]
use crate::spec::{ArtifactCollectPolicy, MetricsCollector, RuntimeBackend, gres_gpu_count};
#[cfg(test)]
use artifact::render_artifact_helpers;
#[cfg(test)]
use command::service_needs_nv;
#[cfg(test)]
use distributed::derive_nproc_per_node;
#[cfg(test)]
use metrics::render_metrics_helpers;
#[cfg(test)]
use readiness::render_readiness_wait;
#[cfg(test)]
use text::{bash_array_literal, shell_quote};

#[cfg(test)]
mod tests;
