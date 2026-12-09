use crate::cluster::ClusterProfile;
use crate::diagnostics::{Item, Level, Report};
use crate::planner::ExecutionSpec;
use crate::runtime_plan::{RuntimePlan, RuntimeService};

pub(super) fn check_cluster_profile(
    report: &mut Report,
    plan: &RuntimePlan,
    profile: &ClusterProfile,
) {
    let warnings = profile.validate_runtime_plan(plan);
    if warnings.is_empty() {
        report.items.push(Item {
            level: Level::Ok,
            contextual: false,
            message: "cluster profile is compatible with this plan".to_string(),
            remediation: None,
        });
    } else {
        for warning in warnings {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: warning.message,
                remediation: warning.remediation,
            });
        }
    }
    check_distributed_profile_context(report, plan, profile);
    check_site_policy(report, plan, profile);
}

pub(super) fn check_distributed_profile_context(
    report: &mut Report,
    plan: &RuntimePlan,
    profile: &ClusterProfile,
) {
    if !plan
        .ordered_services
        .iter()
        .any(|service| service.placement.nodes > 1)
    {
        return;
    }
    if !profile.distributed.env.is_empty() {
        report.items.push(Item {
            level: Level::Ok,
            contextual: false,
            message: format!(
                "cluster profile distributed env applies to multi-node services: {}",
                profile
                    .distributed
                    .env
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            remediation: None,
        });
    }
    if let Some(port) = profile.distributed.rdzv_port {
        report.items.push(Item {
            level: Level::Ok,
            contextual: false,
            message: format!("cluster profile distributed rendezvous port is fixed at {port}"),
            remediation: None,
        });
    } else if profile.distributed.rdzv_port_base.is_some()
        || profile.distributed.rdzv_port_span.is_some()
    {
        let base = profile.distributed.effective_rdzv_port_base();
        let span = profile.distributed.effective_rdzv_port_span();
        report.items.push(Item {
            level: Level::Ok,
            contextual: false,
            message: format!(
                "cluster profile distributed rendezvous ports derive from range {}..={}",
                base,
                u32::from(base) + u32::from(span) - 1
            ),
            remediation: None,
        });
    }
}

pub(super) fn check_distributed_launch_hints(
    report: &mut Report,
    plan: &RuntimePlan,
    cluster_profile: Option<&ClusterProfile>,
) {
    for service in &plan.ordered_services {
        if service.placement.nodes <= 1 {
            continue;
        }
        let command_text = execution_text(&service.execution);
        if !command_text.contains("HPC_COMPOSE_DIST_RDZV_ENDPOINT")
            && !command_text.contains("HPC_COMPOSE_DIST_MASTER_ADDR")
            && !command_text.contains("HPC_COMPOSE_DIST_MASTER_PORT")
            && !command_text.contains("HPC_COMPOSE_DIST_HOSTFILE")
        {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: format!(
                    "multi-node service '{}' does not reference generated distributed rendezvous env",
                    service.name
                ),
                remediation: Some(
                    "Use HPC_COMPOSE_DIST_MASTER_ADDR/PORT, HPC_COMPOSE_DIST_RDZV_ENDPOINT, or HPC_COMPOSE_DIST_HOSTFILE in the launcher command."
                        .to_string(),
                ),
            });
        }
        if let Some(profile) = cluster_profile
            && profile_has_fabric_recommendations(profile)
            && !service_has_any_env_prefix(service, &["NCCL_", "UCX_", "FI_"])
            && !profile.distributed.env.keys().any(|name| {
                name.starts_with("NCCL_") || name.starts_with("UCX_") || name.starts_with("FI_")
            })
        {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: format!(
                    "multi-node service '{}' has no NCCL/UCX/OFI env and cluster profile has distributed env hints",
                    service.name
                ),
                remediation: Some(
                    "Copy site fabric settings into [distributed.env] or service environment when required by the framework."
                        .to_string(),
                ),
            });
        }
        if let (Some(gpus), Some(nproc)) = (
            service.slurm.gpus_per_node.or(plan.slurm.gpus_per_node),
            service_env_value(service, "HPC_COMPOSE_DIST_NPROC_PER_NODE")
                .or_else(|| service_env_value(service, "NPROC_PER_NODE"))
                .and_then(|value| value.parse::<u32>().ok()),
        ) && gpus != nproc
        {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: format!(
                    "service '{}' sets nproc_per_node={nproc}, but GPU request implies {gpus} process(es) per node",
                    service.name
                ),
                remediation: Some(
                    "Align HPC_COMPOSE_DIST_NPROC_PER_NODE/NPROC_PER_NODE with x-slurm.gpus_per_node unless this launcher intentionally uses a different process count."
                        .to_string(),
                ),
            });
        }
    }
}

fn profile_has_fabric_recommendations(profile: &ClusterProfile) -> bool {
    profile.distributed.env.keys().any(|name| {
        name.starts_with("NCCL_") || name.starts_with("UCX_") || name.starts_with("FI_")
    }) || !profile.network.nccl_env.is_empty()
        || !profile.network.ucx_env.is_empty()
        || !profile.network.ofi_env.is_empty()
}

pub(super) fn execution_text(execution: &ExecutionSpec) -> String {
    match execution {
        ExecutionSpec::ImageDefault => String::new(),
        ExecutionSpec::Shell(command) => command.clone(),
        ExecutionSpec::Exec(argv) => argv.join(" "),
    }
}

pub(super) fn service_has_any_env_prefix(service: &RuntimeService, prefixes: &[&str]) -> bool {
    service.environment.iter().any(|(name, _)| {
        prefixes
            .iter()
            .any(|prefix| name.to_ascii_uppercase().starts_with(prefix))
    })
}

pub(super) fn service_env_value<'a>(service: &'a RuntimeService, key: &str) -> Option<&'a str> {
    service
        .environment
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.as_str())
}

pub(super) fn check_site_policy(report: &mut Report, plan: &RuntimePlan, profile: &ClusterProfile) {
    if !profile.containers.approved_backends.is_empty() {
        let backend = plan.runtime.backend.as_str();
        if profile
            .containers
            .approved_backends
            .iter()
            .any(|known| known == backend)
        {
            report.items.push(Item {
                level: Level::Ok,
                contextual: false,
                message: format!("cluster profile approves runtime.backend={backend}"),
                remediation: None,
            });
        } else {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: format!(
                    "runtime.backend={backend} is not listed in cluster profile containers.approved_backends"
                ),
                remediation: Some(format!(
                    "Use one of the site-approved backends: {}",
                    profile.containers.approved_backends.join(", ")
                )),
            });
        }
    }

    for (key, value) in &profile.slurm.defaults {
        if slurm_policy_value(plan, key).is_none() {
            report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: format!(
                    "cluster profile recommends x-slurm.{key}={value}, but the spec does not set it"
                ),
                remediation: Some(format!(
                    "Add x-slurm.{key}: {value} if it applies to this job."
                )),
            });
        }
    }

    for (key, expected) in &profile.slurm.required {
        match slurm_policy_value(plan, key) {
            Some(actual) if actual == *expected => report.items.push(Item {
                level: Level::Ok,
                contextual: false,
                message: format!("cluster profile required x-slurm.{key} is set to {expected}"),
                remediation: None,
            }),
            Some(actual) => report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: format!(
                    "cluster profile requires x-slurm.{key}={expected}, but the spec sets {actual}"
                ),
                remediation: Some(format!("Set x-slurm.{key}: {expected} for this site policy.")),
            }),
            None => report.items.push(Item {
                level: Level::Warn,
                contextual: false,
                message: format!(
                    "cluster profile requires x-slurm.{key}={expected}, but the spec does not set it"
                ),
                remediation: Some(format!("Add x-slurm.{key}: {expected} for this site policy.")),
            }),
        }
    }
}

fn slurm_policy_value(plan: &RuntimePlan, key: &str) -> Option<String> {
    match key {
        "partition" => plan.slurm.partition.clone(),
        "account" => plan.slurm.account.clone(),
        "qos" => plan.slurm.qos.clone(),
        "reservation" => plan.slurm.reservation.clone(),
        "licenses" => plan.slurm.licenses.clone(),
        "time" => plan.slurm.time.clone(),
        "constraint" => plan.slurm.constraint.clone(),
        "gres" => plan.slurm.gres.clone(),
        "mem" => plan.slurm.mem.clone(),
        "mem_per_gpu" => plan.slurm.mem_per_gpu.clone(),
        "nodes" => plan.slurm.nodes.map(|value| value.to_string()),
        "ntasks" => plan.slurm.ntasks.map(|value| value.to_string()),
        "ntasks_per_node" => plan.slurm.ntasks_per_node.map(|value| value.to_string()),
        "cpus_per_task" => plan.slurm.cpus_per_task.map(|value| value.to_string()),
        "cpus_per_gpu" => plan.slurm.cpus_per_gpu.map(|value| value.to_string()),
        "gpus" => plan.slurm.gpus.map(|value| value.to_string()),
        "gpus_per_node" => plan.slurm.gpus_per_node.map(|value| value.to_string()),
        "gpus_per_task" => plan.slurm.gpus_per_task.map(|value| value.to_string()),
        "gpu_bind" => plan.slurm.gpu_bind.clone(),
        "cpu_bind" => plan.slurm.cpu_bind.clone(),
        "mem_bind" => plan.slurm.mem_bind.clone(),
        "distribution" => plan.slurm.distribution.clone(),
        "hint" => plan.slurm.hint.clone(),
        "cache_dir" => plan.slurm.cache_dir.clone(),
        "output" => plan.slurm.output.clone(),
        "error" => plan.slurm.error.clone(),
        _ => None,
    }
}
