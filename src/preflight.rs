//! Login-node environment checks run before submission.

mod mpi;
mod options;
mod policy;
mod registry;
mod shared_fs_probe;
mod storage;
mod tools;

pub(crate) use options::Options;
pub(crate) use shared_fs_probe::{FsProbeReporter, NoopFsProbeReporter};

use crate::diagnostics::Report;
use crate::runtime_plan::RuntimePlan;

/// Runs login-node and cluster-profile preflight checks for a prepared runtime
/// plan, reporting active filesystem probes (`--fs-probes`) to `reporter`
/// ([`NoopFsProbeReporter`] when nobody renders them).
pub(crate) fn run_with_fs_probe_reporter(
    plan: &RuntimePlan,
    options: &Options,
    reporter: &dyn FsProbeReporter,
) -> Report {
    let mut report = Report::default();

    tools::check_runtime_backend(&mut report, plan, options);

    if options.require_submit_tools {
        let srun_available = tools::check_binary(
            &mut report,
            &options.srun_bin,
            "srun is available",
            "Use a node with Slurm client tools installed or pass --srun-bin.",
        );
        tools::check_binary(
            &mut report,
            &options.sbatch_bin,
            "sbatch is available",
            "Use a node with Slurm client tools installed or pass --sbatch-bin.",
        );
        if plan.slurm.is_multi_node() {
            tools::check_binary(
                &mut report,
                &options.scontrol_bin,
                "scontrol is available",
                "Multi-node runs need scontrol on the submission host so hpc-compose can expand SLURM_JOB_NODELIST at runtime.",
            );
        }
        if srun_available {
            if plan.runtime.backend.uses_pyxis() {
                tools::check_pyxis_support_for_plan(&mut report, &options.srun_bin, Some(plan));
            }
            mpi::check_mpi_support(
                &mut report,
                &options.srun_bin,
                plan,
                options.cluster_profile.as_ref(),
            );
        }
        if plan.runtime.backend.uses_pyxis() {
            tools::check_cluster_bind_paths(&mut report, options.cluster_profile.as_ref());
        }
    }

    storage::check_cache_path_policy(&mut report, plan);
    storage::check_runtime_root_policy(&mut report, plan);
    storage::check_cache_dir_access(&mut report, &plan.cache_dir);
    storage::check_disk_space(&mut report, &plan.cache_dir);
    if options.fs_probes {
        storage::check_shared_fs_probes(&mut report, plan, options, reporter);
    }
    storage::check_local_and_mount_paths(&mut report, plan);
    storage::check_resume_path(&mut report, plan);
    registry::check_registry_credentials(&mut report, plan);
    tools::check_readiness_host_tools(&mut report, plan);
    tools::check_metrics_collectors(&mut report, plan);
    tools::check_container_verification_prerequisites(&mut report, plan);
    tools::check_software_environment(&mut report, plan);

    if options.skip_prepare {
        storage::check_skip_prepare_readiness(&mut report, plan);
    }
    policy::check_distributed_launch_hints(&mut report, plan, options.cluster_profile.as_ref());
    if let Some(profile) = &options.cluster_profile {
        policy::check_cluster_profile(&mut report, plan, profile);
    }

    report
}

#[cfg(test)]
mod tests;
