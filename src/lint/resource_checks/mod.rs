//! Conservative, host-independent checks over generated Slurm launch requests (`HPC008`, `HPC010`–`HPC013`).

mod conflicts;
mod estimates;
mod limitations;
mod openmp;
#[cfg(test)]
mod tests;

use crate::cluster::ClusterProfile;
use crate::findings::{LintFinding, RULE_HPC008, RULE_HPC013, StaticAnalysis};
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{DependencyCondition, ReadinessSpec};

use conflicts::ConflictAnalyzer;
use estimates::{Resource, allocation_requests, any_gpu_declared, service_requests};
use limitations::Limitations;

/// Analyze declarations only: no environment, filesystem, or scheduler reads.
pub(crate) fn analyze(runtime: &RuntimePlan, profile: Option<&ClusterProfile>) -> StaticAnalysis {
    let mut findings = Vec::new();
    let mut limitations = Limitations::default();
    lint_task_geometry(runtime, &mut findings);
    let check_missing_gpu = any_gpu_declared(runtime);
    let allocation = allocation_requests(runtime, check_missing_gpu, &mut limitations);
    let requests = runtime
        .ordered_services
        .iter()
        .map(|service| service_requests(runtime, service, check_missing_gpu, &mut limitations))
        .collect::<Vec<_>>();

    let mut analyzer = ConflictAnalyzer::new(runtime, requests, findings, limitations);
    let mut active = Vec::<usize>::new();
    for (index, service) in runtime.ordered_services.iter().enumerate() {
        // Only a successful-completion wait proves an earlier step has stopped.
        // A restart replaces that step; it does not add another launch here.
        active.retain(|&previous| {
            !service.depends_on.iter().any(|dependency| {
                dependency.condition == DependencyCondition::ServiceCompletedSuccessfully
                    && dependency.name == runtime.ordered_services[previous].name
            })
        });
        active.push(index);
        for resource in [Resource::Cpu, Resource::Gpu] {
            analyzer.compare_nodes(index, &active, allocation.get(resource), resource);
            analyzer.compare_total(index, &active, allocation.get(resource), resource);
        }
        openmp::check_openmp(
            runtime,
            service,
            profile,
            &mut analyzer.findings,
            &mut analyzer.limitations,
        );
        check_sleep_readiness(runtime, service, &mut analyzer.findings);
    }

    analyzer.into_static_analysis()
}

/// HPC008: the total exceeds the declared maximum tasks across all nodes.
pub(super) fn lint_task_geometry(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    check_task_geometry(
        runtime_plan.slurm.nodes,
        runtime_plan.slurm.ntasks,
        runtime_plan.slurm.ntasks_per_node,
        None,
        "slurm",
        findings,
    );
    for service in &runtime_plan.ordered_services {
        check_task_geometry(
            Some(service.placement.nodes),
            service.placement.ntasks,
            service.placement.ntasks_per_node,
            Some(&service.name),
            &format!("services.{}.slurm", service.name),
            findings,
        );
    }
}

fn check_task_geometry(
    nodes: Option<u32>,
    ntasks: Option<u32>,
    ntasks_per_node: Option<u32>,
    service: Option<&str>,
    field: &str,
    findings: &mut Vec<LintFinding>,
) {
    let (Some(nodes), Some(ntasks), Some(ntasks_per_node)) = (nodes, ntasks, ntasks_per_node)
    else {
        return;
    };
    let expected = u64::from(nodes) * u64::from(ntasks_per_node);
    if u64::from(ntasks) <= expected {
        return;
    }
    let scope = service.map_or_else(String::new, |name| format!("service '{name}' "));
    findings.push(LintFinding::from_rule(
        RULE_HPC008,
        format!(
            "Task geometry: {scope}requests ntasks({ntasks}), exceeding nodes({nodes}) * ntasks_per_node({ntasks_per_node}) = {expected}"
        ),
        service.map(str::to_string),
        Some(field.to_string()),
        Some(
            "Review the task count or per-node maximum. With ntasks set, ntasks_per_node is a maximum; a smaller total is valid."
                .to_string(),
        ),
    ));
}

fn check_sleep_readiness(
    runtime: &RuntimePlan,
    service: &RuntimeService,
    findings: &mut Vec<LintFinding>,
) {
    for dependency in &service.depends_on {
        if dependency.condition != DependencyCondition::ServiceHealthy {
            continue;
        }
        let upstream = runtime
            .ordered_services
            .iter()
            .find(|candidate| candidate.name == dependency.name);
        let Some(ReadinessSpec::Sleep { duration }) =
            upstream.and_then(|upstream| upstream.readiness.as_ref())
        else {
            continue;
        };
        let seconds = duration.as_seconds();
        findings.push(LintFinding::from_rule(
            RULE_HPC013,
            format!(
                "Fixed-delay readiness: service '{}' waits for service '{}' with service_healthy, but its sleep readiness only delays {seconds} second(s) and does not check readiness.",
                service.name, dependency.name
            ),
            Some(service.name.clone()),
            Some(format!(
                "services.{}.depends_on.{}.condition",
                service.name, dependency.name
            )),
            Some(
                "Use an upstream TCP, HTTP, or log readiness probe when the dependent requires observed readiness; retain sleep only when a fixed delay is intentional."
                    .to_string(),
            ),
        ));
    }
}
