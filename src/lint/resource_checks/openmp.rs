//! Static lint check comparing injected `OMP_NUM_THREADS` against explicit CPU requests (`HPC012`).

use crate::cluster::ClusterProfile;
use crate::findings::{LimitationScope, LintFinding, RULE_HPC012};
use crate::launch_environment::LaunchEnvironment;
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::raw_options_are_opaque;

use super::estimates::positive_scalar;
use super::limitations::{Limitations, Reason};

pub(super) fn check_openmp(
    runtime: &RuntimePlan,
    service: &RuntimeService,
    profile: Option<&ClusterProfile>,
    findings: &mut Vec<LintFinding>,
    limitations: &mut Limitations,
) {
    let env = LaunchEnvironment::for_service(service, &runtime.slurm.software_env, profile);
    let Some(value) = env.value("OMP_NUM_THREADS") else {
        return;
    };
    let (field, source) = openmp_origin(runtime, service);
    let mut limitations = limitations.context(RULE_HPC012.code, Some(&service.name));
    let Some(threads) = positive_scalar(value) else {
        limitations.record_at(Reason::OpenmpValue, field, LimitationScope::InjectedThreads);
        return;
    };
    if raw_options_are_opaque(&runtime.slurm.submit_args, &service.slurm.extra_srun_args)
        || service.slurm.cpus_per_gpu.is_some()
    {
        let field = if raw_options_are_opaque(&runtime.slurm.submit_args, &[]) {
            "slurm.submit_args".to_string()
        } else if service.slurm.cpus_per_gpu.is_some() {
            format!("services.{}.slurm.cpus_per_gpu", service.name)
        } else {
            format!("services.{}.slurm.extra_srun_args", service.name)
        };
        limitations.record_at(
            Reason::OpenmpOverride,
            field,
            LimitationScope::InjectedThreads,
        );
        return;
    }
    let Some(cpus) = service.slurm.cpus_per_task.filter(|&value| value > 0) else {
        limitations.record(
            Reason::MissingCpuRequest,
            "cpus_per_task",
            LimitationScope::InjectedThreads,
        );
        return;
    };
    if threads <= u64::from(cpus) {
        return;
    }
    findings.push(LintFinding::from_rule(
        RULE_HPC012,
        format!(
            "Explicit OpenMP threads: service '{}' injects OMP_NUM_THREADS={threads} from {source}, exceeding its explicit cpus_per_task={cpus}. This compares the injected launch setting; image startup, login shells, or application code may change it.",
            service.name
        ),
        Some(service.name.clone()),
        Some(field),
        Some(
            "Set the injected OMP_NUM_THREADS no higher than the explicit service cpus_per_task, or increase that CPU request if the additional threads are intended. Slurm CPU units need not correspond to physical cores."
                .to_string(),
        ),
    ));
}

fn openmp_origin(runtime: &RuntimePlan, service: &RuntimeService) -> (String, &'static str) {
    if service
        .slurm
        .software_env
        .env
        .contains_key("OMP_NUM_THREADS")
    {
        (
            format!("services.{}.slurm.env.OMP_NUM_THREADS", service.name),
            "service slurm.env",
        )
    } else if runtime
        .slurm
        .software_env
        .env
        .contains_key("OMP_NUM_THREADS")
    {
        ("slurm.env.OMP_NUM_THREADS".to_string(), "global slurm.env")
    } else if service
        .slurm
        .mpi
        .as_ref()
        .and_then(|mpi| mpi.host_mpi.as_ref())
        .and_then(|host_mpi| host_mpi.env.to_pairs().ok())
        .is_some_and(|pairs| pairs.iter().any(|(key, _)| key == "OMP_NUM_THREADS"))
    {
        (
            format!(
                "services.{}.slurm.mpi.host_mpi.env.OMP_NUM_THREADS",
                service.name
            ),
            "service slurm.mpi.host_mpi.env",
        )
    } else if service
        .environment
        .iter()
        .any(|(key, _)| key == "OMP_NUM_THREADS")
    {
        (
            format!("services.{}.environment.OMP_NUM_THREADS", service.name),
            "service environment",
        )
    } else {
        (
            format!("services.{}.slurm.cpus_per_task", service.name),
            "cluster profile distributed.env",
        )
    }
}
