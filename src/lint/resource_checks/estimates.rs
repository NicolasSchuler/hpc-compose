//! Conservative CPU, GPU, task-geometry, and node-placement request estimates for static analysis.

use std::collections::BTreeSet;

use crate::findings::{LimitationScope, LintRuleMeta, RULE_HPC010, RULE_HPC011};
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{gres_requests_gpu, raw_options_are_opaque};

use super::limitations::{LimitationContext, Limitations, Reason};

#[derive(Clone, Copy)]
pub(super) enum Resource {
    Cpu,
    Gpu,
}

impl Resource {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Cpu => "CPU",
            Self::Gpu => "GPU",
        }
    }

    pub(super) fn rule(self) -> LintRuleMeta {
        match self {
            Self::Cpu => RULE_HPC010,
            Self::Gpu => RULE_HPC011,
        }
    }

    pub(super) fn code(self) -> &'static str {
        self.rule().code
    }

    /// What happens to oversubscribed requests: generated service steps run
    /// with `--overlap`, which shares CPUs since Slurm 20.11 and GPUs since 22.05.
    pub(super) fn sharing_note(self) -> &'static str {
        match self {
            Self::Cpu => {
                "generated service steps run with --overlap, so the services share and contend for the allocated CPUs"
            }
            Self::Gpu => {
                "generated service steps run with --overlap, so the services time-share the allocated GPUs (before Slurm 22.05 the later step may wait instead)"
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct Amount {
    pub(super) count: u64,
    pub(super) calculation: String,
}

#[derive(Default)]
pub(super) struct Estimate {
    pub(super) total: Option<Amount>,
    pub(super) per_node: Option<Amount>,
    pub(super) field: &'static str,
}

pub(super) struct Requests {
    pub(super) cpu: Estimate,
    pub(super) gpu: Estimate,
    pub(super) nodes: NodeSelection,
}

impl Requests {
    pub(super) fn get(&self, resource: Resource) -> &Estimate {
        match resource {
            Resource::Cpu => &self.cpu,
            Resource::Gpu => &self.gpu,
        }
    }
}

pub(super) enum NodeSelection {
    All(u32),
    Indices(Vec<u32>),
    Unknown,
}

impl NodeSelection {
    pub(super) fn contains(&self, index: u64) -> Option<bool> {
        match self {
            Self::All(count) => Some(index < u64::from(*count)),
            Self::Indices(indices) => Some(indices.iter().any(|&item| u64::from(item) == index)),
            Self::Unknown => None,
        }
    }

    pub(super) fn add_boundaries(&self, boundaries: &mut BTreeSet<u64>) {
        match self {
            Self::All(count) => {
                boundaries.extend([0, u64::from(*count)]);
            }
            Self::Indices(indices) => {
                for &index in indices {
                    boundaries.extend([u64::from(index), u64::from(index) + 1]);
                }
            }
            Self::Unknown => {}
        }
    }
}

#[derive(Default)]
struct TaskGeometry {
    total: Option<Amount>,
    per_node: Option<Amount>,
}

fn task_geometry(
    ntasks: Option<u32>,
    ntasks_per_node: Option<u32>,
    nodes: Option<u32>,
    allocation: bool,
) -> TaskGeometry {
    let total = ntasks.filter(|&value| value > 0).map(|value| Amount {
        count: u64::from(value),
        calculation: format!("{value} tasks"),
    });
    // For steps, --ntasks-per-node alone does not override inherited
    // SLURM_NTASKS. Only an emitted --ntasks establishes a step's total.
    let total = total.or_else(|| {
        if !allocation {
            return None;
        }
        let per_node = u64::from(ntasks_per_node.filter(|&value| value > 0)?);
        let nodes = u64::from(nodes.filter(|&value| value > 0)?);
        per_node.checked_mul(nodes).map(|count| Amount {
            count,
            calculation: format!("{nodes} nodes × {per_node} tasks/node = {count} tasks"),
        })
    });
    let per_node = if nodes == Some(1) {
        total.clone()
    } else {
        ntasks_per_node
            .filter(|&value| value > 0)
            .zip(nodes.filter(|&value| value > 0))
            .and_then(|(per_node, nodes)| {
                let per_node = u64::from(per_node);
                let expected = per_node.checked_mul(u64::from(nodes))?;
                (total.as_ref()?.count == expected).then(|| Amount {
                    count: per_node,
                    calculation: format!("{per_node} tasks/node"),
                })
            })
    };
    TaskGeometry { total, per_node }
}

fn cpu_estimate(
    tasks: &TaskGeometry,
    cpus_per_task: Option<u32>,
    cpus_per_gpu: Option<u32>,
    limitations: &mut LimitationContext<'_>,
) -> Estimate {
    let cpus = cpus_per_task.filter(|&value| value > 0);
    if cpus.is_none() || cpus_per_gpu.is_some() {
        let (reason, field) = if cpus_per_gpu.is_some() {
            (Reason::CpuPerGpu, "cpus_per_gpu")
        } else {
            (Reason::MissingCpuRequest, "cpus_per_task")
        };
        limitations.record(reason, field, LimitationScope::TotalAndPerNode);
        return Estimate {
            field: "cpus_per_task",
            ..Estimate::default()
        };
    }
    let cpus = u64::from(cpus.expect("checked CPU request"));
    let mut multiply = |tasks: &Amount, scope| {
        product(tasks.count, cpus, limitations, "cpus_per_task", scope).map(|count| Amount {
            count,
            calculation: format!("({}) × {cpus} CPUs/task = {count} CPUs", tasks.calculation),
        })
    };
    let total = tasks
        .total
        .as_ref()
        .and_then(|tasks| multiply(tasks, LimitationScope::Total));
    let per_node = tasks
        .per_node
        .as_ref()
        .and_then(|tasks| multiply(tasks, LimitationScope::PerNode));
    if tasks.total.is_none() {
        limitations.record(Reason::InheritedTaskCount, "ntasks", LimitationScope::Total);
    }
    if tasks.per_node.is_none() {
        limitations.record(
            Reason::NodeDistribution,
            "ntasks_per_node",
            LimitationScope::PerNode,
        );
    }
    Estimate {
        total,
        per_node,
        field: "cpus_per_task",
    }
}

struct GpuDeclaration<'a> {
    gpus: Option<u32>,
    gpus_per_node: Option<u32>,
    gpus_per_task: Option<u32>,
    gres: Option<&'a str>,
}

fn slurm_declares_gpu(
    gpus: Option<u32>,
    gpus_per_node: Option<u32>,
    gpus_per_task: Option<u32>,
    gres: Option<&str>,
) -> bool {
    gpus.is_some()
        || gpus_per_node.is_some()
        || gpus_per_task.is_some()
        || gres.is_some_and(gres_requests_gpu)
}

pub(super) fn any_gpu_declared(runtime: &RuntimePlan) -> bool {
    let slurm = &runtime.slurm;
    slurm_declares_gpu(
        slurm.gpus,
        slurm.gpus_per_node,
        slurm.gpus_per_task,
        slurm.gres.as_deref(),
    ) || runtime.ordered_services.iter().any(|service| {
        slurm_declares_gpu(
            service.slurm.gpus,
            service.slurm.gpus_per_node,
            service.slurm.gpus_per_task,
            service.slurm.gres.as_deref(),
        )
    })
}

fn gpu_estimate(
    gpu: GpuDeclaration<'_>,
    tasks: &TaskGeometry,
    nodes: Option<u32>,
    check_missing_gpu: bool,
    limitations: &mut LimitationContext<'_>,
) -> Estimate {
    let declarations = usize::from(gpu.gpus.is_some())
        + usize::from(gpu.gpus_per_node.is_some())
        + usize::from(gpu.gpus_per_task.is_some())
        + usize::from(gpu.gres.is_some());
    if declarations != 1 {
        let field = if gpu.gpus.is_some() || declarations == 0 {
            "gpus"
        } else if gpu.gpus_per_node.is_some() {
            "gpus_per_node"
        } else if gpu.gpus_per_task.is_some() {
            "gpus_per_task"
        } else {
            "gres"
        };
        if declarations > 0 {
            limitations.record(
                Reason::MixedGpuRequests,
                field,
                LimitationScope::TotalAndPerNode,
            );
        } else if check_missing_gpu {
            limitations.record(
                Reason::MissingGpuRequest,
                field,
                LimitationScope::TotalAndPerNode,
            );
        }
        return Estimate {
            field,
            ..Estimate::default()
        };
    }
    let mut result = if let Some(gpus) = gpu.gpus.filter(|&value| value > 0) {
        let total = Amount {
            count: u64::from(gpus),
            calculation: format!("{gpus} GPUs"),
        };
        Estimate {
            per_node: (nodes == Some(1)).then(|| total.clone()),
            total: Some(total),
            field: "gpus",
        }
    } else if let Some(per_task) = gpu.gpus_per_task.filter(|&value| value > 0) {
        let per_task = u64::from(per_task);
        let mut multiply = |tasks: &Amount, scope| {
            product(tasks.count, per_task, limitations, "gpus_per_task", scope).map(|count| {
                Amount {
                    count,
                    calculation: format!(
                        "({}) × {per_task} GPUs/task = {count} GPUs",
                        tasks.calculation
                    ),
                }
            })
        };
        Estimate {
            total: tasks
                .total
                .as_ref()
                .and_then(|tasks| multiply(tasks, LimitationScope::Total)),
            per_node: tasks
                .per_node
                .as_ref()
                .and_then(|tasks| multiply(tasks, LimitationScope::PerNode)),
            field: "gpus_per_task",
        }
    } else {
        let count = gpu
            .gpus_per_node
            .filter(|&value| value > 0)
            .map(u64::from)
            .or_else(|| gpu.gres.and_then(strict_gpu_gres_count));
        let field = if gpu.gres.is_some() {
            "gres"
        } else {
            "gpus_per_node"
        };
        let per_node = count.map(|count| Amount {
            count,
            calculation: format!("{count} GPUs/node"),
        });
        let total = count
            .zip(nodes.filter(|&value| value > 0))
            .and_then(|(per_node, nodes)| {
                product(
                    per_node,
                    u64::from(nodes),
                    limitations,
                    field,
                    LimitationScope::Total,
                )
                .map(|count| Amount {
                    count,
                    calculation: format!("{nodes} nodes × {per_node} GPUs/node = {count} GPUs"),
                })
            });
        Estimate {
            total,
            per_node,
            field,
        }
    };
    let unsupported = gpu.gpus == Some(0)
        || gpu.gpus_per_task == Some(0)
        || gpu.gpus_per_node == Some(0)
        || gpu
            .gres
            .is_some_and(|gres| strict_gpu_gres_count(gres).is_none());
    if unsupported {
        limitations.record(
            Reason::UnsupportedGpuRequest,
            result.field,
            LimitationScope::TotalAndPerNode,
        );
    } else if result.total.is_none()
        && (nodes.is_none() || (gpu.gpus_per_task.is_some() && tasks.total.is_none()))
    {
        limitations.record(
            if gpu.gpus_per_task.is_some() {
                Reason::InheritedTaskCount
            } else {
                Reason::MissingNodeCount
            },
            if gpu.gpus_per_task.is_some() {
                "ntasks"
            } else {
                "nodes"
            },
            LimitationScope::Total,
        );
    }
    if !unsupported && result.per_node.is_none() && (gpu.gpus.is_some() || tasks.per_node.is_none())
    {
        limitations.record(
            Reason::NodeDistribution,
            result.field,
            LimitationScope::PerNode,
        );
    }
    // A zero-valued or malformed selector must not accidentally become known.
    if result
        .total
        .as_ref()
        .is_some_and(|amount| amount.count == 0)
    {
        result.total = None;
        result.per_node = None;
    }
    result
}

pub(super) fn strict_gpu_gres_count(gres: &str) -> Option<u64> {
    let fields = gres.split(':').collect::<Vec<_>>();
    let count = match fields.as_slice() {
        ["gpu", count] => *count,
        ["gpu", kind, count]
            if !kind.is_empty()
                && kind
                    .bytes()
                    .all(|ch| ch.is_ascii_alphanumeric() || b"_.-".contains(&ch)) =>
        {
            *count
        }
        _ => return None,
    };
    if count.trim() != count {
        return None;
    }
    positive_scalar(count)
}

fn product(
    left: u64,
    right: u64,
    limitations: &mut LimitationContext<'_>,
    field: &str,
    scope: LimitationScope,
) -> Option<u64> {
    let result = left.checked_mul(right);
    if result.is_none() {
        limitations.record(Reason::Overflow, field, scope);
    }
    result
}

pub(super) fn allocation_requests(
    runtime: &RuntimePlan,
    check_missing_gpu: bool,
    limitations: &mut Limitations,
) -> Requests {
    let slurm = &runtime.slurm;
    if raw_options_are_opaque(&slurm.submit_args, &[]) {
        for resource in [Resource::Cpu, Resource::Gpu] {
            limitations.context(resource.code(), None).record(
                Reason::OpaqueOptions,
                "submit_args",
                LimitationScope::TotalAndPerNode,
            );
        }
        return Requests {
            cpu: Estimate::default(),
            gpu: Estimate::default(),
            nodes: NodeSelection::Unknown,
        };
    }
    let tasks = task_geometry(slurm.ntasks, slurm.ntasks_per_node, slurm.nodes, true);
    Requests {
        cpu: cpu_estimate(
            &tasks,
            slurm.cpus_per_task,
            slurm.cpus_per_gpu,
            &mut limitations.context(RULE_HPC010.code, None),
        ),
        gpu: gpu_estimate(
            GpuDeclaration {
                gpus: slurm.gpus,
                gpus_per_node: slurm.gpus_per_node,
                gpus_per_task: slurm.gpus_per_task,
                gres: slurm.gres.as_deref(),
            },
            &tasks,
            slurm.nodes,
            check_missing_gpu,
            &mut limitations.context(RULE_HPC011.code, None),
        ),
        nodes: slurm
            .nodes
            .map_or(NodeSelection::Unknown, NodeSelection::All),
    }
}

pub(super) fn service_requests(
    runtime: &RuntimePlan,
    service: &RuntimeService,
    check_missing_gpu: bool,
    limitations: &mut Limitations,
) -> Requests {
    let slurm = &service.slurm;
    let nodes = service_node_selection(runtime, service);
    if raw_options_are_opaque(&[], &slurm.extra_srun_args) {
        for resource in [Resource::Cpu, Resource::Gpu] {
            limitations
                .context(resource.code(), Some(&service.name))
                .record(
                    Reason::OpaqueOptions,
                    "extra_srun_args",
                    LimitationScope::TotalAndPerNode,
                );
        }
        return Requests {
            cpu: Estimate::default(),
            gpu: Estimate::default(),
            nodes: NodeSelection::Unknown,
        };
    }
    let tasks = task_geometry(
        service.placement.ntasks,
        service.placement.ntasks_per_node,
        Some(service.placement.nodes),
        false,
    );
    if matches!(nodes, NodeSelection::Unknown) {
        limitations
            .context(Resource::Cpu.code(), Some(&service.name))
            .record(Reason::NodeSelection, "placement", LimitationScope::PerNode);
    }
    // Rendered batch scripts export `SRUN_CPUS_PER_TASK="$SLURM_CPUS_PER_TASK"`,
    // so single-task services without their own cpus_per_task/cpus_per_gpu
    // inherit top-level `slurm.cpus_per_task` directly.
    let single_task_service = service.placement.nodes == 1
        && service.placement.ntasks == Some(1)
        && service.placement.ntasks_per_node.is_none_or(|n| n == 1);
    let effective_cpus_per_task = slurm.cpus_per_task.or_else(|| {
        (single_task_service
            && slurm.cpus_per_gpu.is_none()
            && runtime.slurm.cpus_per_gpu.is_none()
            && !raw_options_are_opaque(&runtime.slurm.submit_args, &[]))
        .then_some(runtime.slurm.cpus_per_task)
        .flatten()
    });
    Requests {
        cpu: cpu_estimate(
            &tasks,
            effective_cpus_per_task,
            slurm.cpus_per_gpu,
            &mut limitations.context(RULE_HPC010.code, Some(&service.name)),
        ),
        gpu: gpu_estimate(
            GpuDeclaration {
                gpus: slurm.gpus,
                gpus_per_node: slurm.gpus_per_node,
                gpus_per_task: slurm.gpus_per_task,
                gres: slurm.gres.as_deref(),
            },
            &tasks,
            Some(service.placement.nodes),
            check_missing_gpu,
            &mut limitations.context(RULE_HPC011.code, Some(&service.name)),
        ),
        nodes,
    }
}

fn service_node_selection(runtime: &RuntimePlan, service: &RuntimeService) -> NodeSelection {
    let placement = &service.placement;
    if let Some(indices) = &placement.node_indices {
        return NodeSelection::Indices(indices.clone());
    }
    if placement.pin_to_primary_node {
        return NodeSelection::Indices(vec![0]);
    }
    if runtime.slurm.nodes == Some(placement.nodes) && placement.exclude_indices.is_empty() {
        return NodeSelection::All(placement.nodes);
    }
    NodeSelection::Unknown
}

pub(super) fn positive_scalar(value: &str) -> Option<u64> {
    let value = value.trim();
    if value.is_empty() || !value.bytes().all(|ch| ch.is_ascii_digit()) {
        return None;
    }
    value.parse::<u64>().ok().filter(|&value| value > 0)
}
