use std::collections::BTreeMap;

use crate::launch_environment::distributed_helpers_enabled;
use crate::runtime_plan::RuntimePlan;
use crate::spec::{SignalConfig, SlurmConfig, gres_requests_gpu};

pub(super) struct ScriptFeatures {
    pub(super) metrics_enabled: bool,
    pub(super) artifacts_enabled: bool,
    pub(super) resume_enabled: bool,
    pub(super) scratch_enabled: bool,
    pub(super) stage_enabled: bool,
    pub(super) hf_stage_enabled: bool,
    pub(super) transfer_helpers_enabled: bool,
    pub(super) mpi_enabled: bool,
    pub(super) distributed_env_enabled: bool,
    pub(super) hooks_enabled: bool,
    pub(super) assertions_enabled: bool,
    pub(super) rendezvous_client_names: Vec<String>,
    pub(super) rendezvous_enabled: bool,
    pub(super) software_env_enabled: bool,
    pub(super) signal_forward_target: Option<&'static str>,
    pub(super) allocation_gpu_requested: bool,
    pub(super) artifact_bundle_names: Vec<String>,
    pub(super) artifact_pattern_bundles: Vec<String>,
    pub(super) artifact_source_patterns: Vec<String>,
    pub(super) dependents_by_service: BTreeMap<String, Vec<String>>,
}

impl ScriptFeatures {
    pub(super) fn from_plan(plan: &RuntimePlan) -> Self {
        let metrics_enabled = plan.slurm.metrics_enabled();
        let artifacts_enabled = plan.slurm.artifacts_enabled();
        let resume_enabled = plan.slurm.resume_dir().is_some();
        let scratch_enabled = plan.slurm.scratch.is_some();
        let stage_enabled = !plan.slurm.stage_in.is_empty() || !plan.slurm.stage_out.is_empty();
        let hf_stage_enabled = plan.slurm.stage_in.iter().any(|entry| entry.hf.is_some());
        let transfer_helpers_enabled = scratch_enabled || stage_enabled;
        let mpi_enabled = plan
            .ordered_services
            .iter()
            .any(|service| service.slurm.mpi.is_some());
        let distributed_env_enabled = plan
            .ordered_services
            .iter()
            .any(distributed_helpers_enabled);
        let hooks_enabled = plan.ordered_services.iter().any(|service| {
            service.slurm.prologue.is_some()
                || service.slurm.epilogue.is_some()
                || !service.slurm.hooks.is_empty()
        });
        let assertions_enabled = plan
            .ordered_services
            .iter()
            .any(|service| service.assertions.is_some());
        let rendezvous_client_names = plan
            .slurm
            .rendezvous
            .as_ref()
            .map(|rendezvous| rendezvous.discover.clone())
            .unwrap_or_default();
        let rendezvous_enabled = !rendezvous_client_names.is_empty()
            || plan.ordered_services.iter().any(|service| {
                service
                    .slurm
                    .rendezvous
                    .as_ref()
                    .and_then(|rendezvous| rendezvous.register.as_ref())
                    .is_some()
            });
        let software_env_enabled = !plan.slurm.software_env.is_empty()
            || plan
                .ordered_services
                .iter()
                .any(|service| !service.slurm.software_env.is_empty());
        // Only `Batch` (`B:`) signal delivery with a non-teardown signal needs a
        // forwarding trap; `Step` delivery reaches the job step directly and INT/TERM
        // are already handled by the existing teardown traps.
        let signal_forward_target = plan
            .slurm
            .signal
            .as_ref()
            .and_then(SignalConfig::extra_trap_target);
        let allocation_gpu_requested = allocation_requests_gpu(&plan.slurm);
        let artifact_bundles = plan
            .slurm
            .artifacts
            .as_ref()
            .map(|artifacts| artifacts.normalized_bundles())
            .unwrap_or_default();
        let artifact_bundle_names = artifact_bundles.keys().cloned().collect::<Vec<_>>();
        let mut artifact_pattern_bundles = Vec::new();
        let mut artifact_source_patterns = Vec::new();
        for (bundle, patterns) in &artifact_bundles {
            for pattern in patterns {
                artifact_pattern_bundles.push(bundle.clone());
                artifact_source_patterns.push(pattern.clone());
            }
        }
        let mut dependents_by_service = BTreeMap::<String, Vec<String>>::new();
        for service in &plan.ordered_services {
            for dependency in &service.depends_on {
                dependents_by_service
                    .entry(dependency.name.clone())
                    .or_default()
                    .push(service.name.clone());
            }
        }

        Self {
            metrics_enabled,
            artifacts_enabled,
            resume_enabled,
            scratch_enabled,
            stage_enabled,
            hf_stage_enabled,
            transfer_helpers_enabled,
            mpi_enabled,
            distributed_env_enabled,
            hooks_enabled,
            assertions_enabled,
            rendezvous_client_names,
            rendezvous_enabled,
            software_env_enabled,
            signal_forward_target,
            allocation_gpu_requested,
            artifact_bundle_names,
            artifact_pattern_bundles,
            artifact_source_patterns,
            dependents_by_service,
        }
    }
}

pub(super) fn allocation_requests_gpu(slurm: &SlurmConfig) -> bool {
    slurm.gpus.unwrap_or(0) > 0
        || slurm.gpus_per_node.unwrap_or(0) > 0
        || slurm.gpus_per_task.unwrap_or(0) > 0
        || slurm.cpus_per_gpu.unwrap_or(0) > 0
        || slurm.mem_per_gpu.is_some()
        || slurm.gres.as_deref().is_some_and(gres_requests_gpu)
}
