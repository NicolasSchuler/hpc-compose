//! Cluster-internal layer 1: runtime-plan compatibility checks against a
//! loaded [`ClusterProfile`].

use std::path::Path;

use super::model::{ClusterProfile, ClusterValidationWarning, PartitionProfile};
use crate::runtime_plan::RuntimePlan;
use crate::spec::{RuntimeBackend, ScratchScope, gres_requests_gpu, parse_slurm_time_limit};

impl ClusterProfile {
    /// Returns compatibility warnings for a runtime plan.
    #[must_use]
    pub fn validate_runtime_plan(&self, plan: &RuntimePlan) -> Vec<ClusterValidationWarning> {
        let mut warnings = Vec::new();
        self.check_runtime_backend(plan.runtime.backend, &mut warnings);
        self.check_partition(plan, &mut warnings);
        self.check_mpi(plan, &mut warnings);
        self.check_shared_paths(plan, &mut warnings);
        warnings
    }

    fn check_runtime_backend(
        &self,
        backend: RuntimeBackend,
        warnings: &mut Vec<ClusterValidationWarning>,
    ) {
        let available = match backend {
            RuntimeBackend::Pyxis => self.runtimes.pyxis && self.runtimes.enroot,
            RuntimeBackend::Apptainer => self.runtimes.apptainer,
            RuntimeBackend::Singularity => self.runtimes.singularity,
            RuntimeBackend::Host => self.runtimes.host,
        };
        if !available {
            warnings.push(ClusterValidationWarning {
                message: format!(
                    "cluster profile does not report runtime.backend={} as available",
                    backend.as_str()
                ),
                remediation: Some(
                    "Choose a supported runtime.backend for this cluster or regenerate the cluster profile on the target login node.".to_string(),
                ),
            });
        }
    }

    fn check_partition(&self, plan: &RuntimePlan, warnings: &mut Vec<ClusterValidationWarning>) {
        let Some(requested_partition) = plan.slurm.partition.as_deref() else {
            return;
        };
        if self.partitions.is_empty() {
            return;
        }
        let Some(partition) = self
            .partitions
            .iter()
            .find(|partition| partition.name == requested_partition)
        else {
            let candidates = self
                .partitions
                .iter()
                .map(|partition| partition.name.as_str())
                .collect::<Vec<_>>();
            warnings.push(ClusterValidationWarning {
                message: format!(
                    "slurm.partition='{requested_partition}' is not present in the cluster profile{}",
                    crate::suggest::suggestion_suffix(requested_partition, &candidates)
                ),
                remediation: Some(
                    "Run 'hpc-compose doctor cluster-report' on the target cluster or choose an available partition.".to_string(),
                ),
            });
            return;
        };

        if let Some(state) = partition.state.as_deref()
            && !partition_state_looks_available(state)
        {
            warnings.push(ClusterValidationWarning {
                message: format!(
                    "partition '{requested_partition}' is reported as state '{state}'"
                ),
                remediation: Some("Choose an available partition before submitting.".to_string()),
            });
        }

        if let (Some(requested), Some(max_time)) =
            (plan.slurm.time.as_deref(), partition.max_time.as_deref())
            && let (Ok(requested_seconds), Ok(max_seconds)) = (
                parse_slurm_time_limit(requested),
                parse_slurm_time_limit(max_time),
            )
            && requested_seconds > max_seconds
        {
            warnings.push(ClusterValidationWarning {
                message: format!(
                    "slurm.time='{requested}' exceeds partition '{requested_partition}' max_time='{max_time}'"
                ),
                remediation: Some(
                    "Reduce slurm.time or use a partition with a longer walltime.".to_string(),
                ),
            });
        }

        if plan_requests_gpu(plan) && !partition_supports_gpu(partition) {
            warnings.push(ClusterValidationWarning {
                message: format!(
                    "partition '{requested_partition}' does not report GPU GRES, but the plan requests GPUs"
                ),
                remediation: Some("Use a GPU-capable partition or remove GPU requests.".to_string()),
            });
        }

        if let Some(constraint) = plan.slurm.constraint.as_deref()
            && !constraint_matches_features(constraint, &partition.features)
        {
            warnings.push(ClusterValidationWarning {
                message: format!(
                    "slurm.constraint='{constraint}' was not found in partition '{requested_partition}' features"
                ),
                remediation: Some(
                    "Choose a known partition feature/constraint from the cluster profile."
                        .to_string(),
                ),
            });
        }

        if let Some(qos) = plan.slurm.qos.as_deref()
            && !self.qos.is_empty()
            && !self.qos.iter().any(|known| known == qos)
            && !partition
                .qos
                .iter()
                .any(|known| known == "ALL" || known == qos)
        {
            let mut candidates = self.qos.iter().map(String::as_str).collect::<Vec<_>>();
            candidates.extend(
                partition
                    .qos
                    .iter()
                    .map(String::as_str)
                    .filter(|known| *known != "ALL" && !self.qos.iter().any(|qos| qos == known)),
            );
            warnings.push(ClusterValidationWarning {
                message: format!(
                    "slurm.qos='{qos}' is not present in the cluster profile{}",
                    crate::suggest::suggestion_suffix(qos, &candidates)
                ),
                remediation: Some(
                    "Choose an available QOS for the target account/partition.".to_string(),
                ),
            });
        }
    }

    fn check_mpi(&self, plan: &RuntimePlan, warnings: &mut Vec<ClusterValidationWarning>) {
        if self.mpi_types.is_empty() {
            return;
        }
        for service in &plan.ordered_services {
            let Some(mpi) = &service.slurm.mpi else {
                continue;
            };
            let requested = mpi.mpi_type.as_srun_value();
            if !self.mpi_types.iter().any(|known| known == requested) {
                let candidates = self
                    .mpi_types
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>();
                warnings.push(ClusterValidationWarning {
                    message: format!(
                        "service '{}' requests MPI type '{requested}', but the cluster profile does not list it{}",
                        service.name,
                        crate::suggest::suggestion_suffix(requested, &candidates)
                    ),
                    remediation: Some(
                        "Use one of the MPI types reported by srun --mpi=list.".to_string(),
                    ),
                });
            }
        }
    }

    fn check_shared_paths(&self, plan: &RuntimePlan, warnings: &mut Vec<ClusterValidationWarning>) {
        if self.shared_cache_paths.is_empty() {
            return;
        }
        let cache = plan.cache_dir.display().to_string();
        if !self.path_under_shared_candidate(&cache) {
            warnings.push(ClusterValidationWarning {
                message: format!(
                    "slurm.cache_dir '{}' is not under a shared path recorded in the cluster profile",
                    plan.cache_dir.display()
                ),
                remediation: Some(
                    "Use a shared filesystem path visible from login and compute nodes.".to_string(),
                ),
            });
        }
        if let Some(scratch) = &plan.slurm.scratch
            && scratch.scope == ScratchScope::Shared
            && !self.path_under_shared_candidate(&scratch.base)
        {
            warnings.push(ClusterValidationWarning {
                message: format!(
                    "slurm.scratch.base '{}' is marked shared but is not under a shared path recorded in the cluster profile",
                    scratch.base
                ),
                remediation: Some(
                    "Use a known shared scratch/work path or set scratch.scope=node_local."
                        .to_string(),
                ),
            });
        }
    }

    fn path_under_shared_candidate(&self, path: &str) -> bool {
        let path = Path::new(path);
        self.shared_cache_paths
            .iter()
            .any(|candidate| !candidate.is_empty() && path.starts_with(Path::new(candidate)))
    }
}

pub(super) fn partition_state_looks_available(state: &str) -> bool {
    let normalized = state.to_ascii_lowercase();
    normalized == "up" || normalized == "idle" || normalized == "mixed"
}

pub(super) fn partition_supports_gpu(partition: &PartitionProfile) -> bool {
    partition.gres.as_deref().is_some_and(gres_requests_gpu)
}

pub(super) fn constraint_matches_features(constraint: &str, features: &[String]) -> bool {
    constraint
        .split('&')
        .map(|group| {
            group
                .split('|')
                .map(normalize_constraint_token)
                .filter(|part| !part.is_empty())
                .collect::<Vec<_>>()
        })
        .filter(|alternatives| !alternatives.is_empty())
        .all(|alternatives| {
            alternatives
                .iter()
                .any(|part| features.iter().any(|feature| feature == part))
        })
}

pub(super) fn normalize_constraint_token(part: &str) -> &str {
    part.trim_matches(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_' && ch != '-')
}

fn plan_requests_gpu(plan: &RuntimePlan) -> bool {
    plan.slurm.requests_gpu()
        || plan
            .ordered_services
            .iter()
            .any(|service| service.slurm.requests_gpu())
}
