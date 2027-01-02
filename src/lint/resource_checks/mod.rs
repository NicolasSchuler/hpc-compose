//! Conservative, host-independent checks over the generated launch requests.

mod limitations;

use std::collections::{BTreeMap, BTreeSet};

use crate::cluster::ClusterProfile;
use crate::findings::{
    LimitationScope, LintFinding, LintRuleMeta, RULE_HPC008, RULE_HPC010, RULE_HPC011, RULE_HPC012,
    RULE_HPC013, StaticAnalysis,
};
use crate::launch_environment::LaunchEnvironment;
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{DependencyCondition, ReadinessSpec, raw_options_are_opaque};
use limitations::{LimitationContext, Limitations, Reason};

/// Analyze declarations only: no environment, filesystem, or scheduler reads.
pub(crate) fn analyze(runtime: &RuntimePlan, profile: Option<&ClusterProfile>) -> StaticAnalysis {
    ResourceAnalyzer::analyze(runtime, profile)
}

struct ResourceAnalyzer<'a> {
    runtime: &'a RuntimePlan,
    requests: Vec<Requests>,
    findings: Vec<LintFinding>,
    limitations: Limitations,
    reported: BTreeMap<ConflictKey, ReportedConflict>,
}

impl<'a> ResourceAnalyzer<'a> {
    fn analyze(runtime: &'a RuntimePlan, profile: Option<&ClusterProfile>) -> StaticAnalysis {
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

        let mut analyzer = Self {
            runtime,
            requests,
            findings,
            limitations,
            reported: BTreeMap::new(),
        };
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
            check_openmp(
                runtime,
                service,
                profile,
                &mut analyzer.findings,
                &mut analyzer.limitations,
            );
            check_sleep_readiness(runtime, service, &mut analyzer.findings);
        }

        StaticAnalysis {
            findings: analyzer.findings,
            limitations: analyzer
                .limitations
                .summaries
                .into_iter()
                .map(str::to_string)
                .collect(),
            limitation_details: analyzer.limitations.details.into_iter().collect(),
        }
    }

    fn compare_total(
        &mut self,
        launching_index: usize,
        active: &[usize],
        capacity: &Estimate,
        resource: Resource,
    ) {
        let Some(capacity) = &capacity.total else {
            return;
        };
        if active
            .iter()
            .any(|&index| self.requests[index].get(resource).total.is_none())
        {
            return;
        }
        self.report_excess(
            launching_index,
            active,
            capacity,
            ConflictScope::Allocation,
            resource,
        );
    }

    fn compare_nodes(
        &mut self,
        launching_index: usize,
        active: &[usize],
        capacity: &Estimate,
        resource: Resource,
    ) {
        let Some(capacity) = &capacity.per_node else {
            return;
        };
        // Analyze intervals with identical membership; never enumerate every node
        // of a potentially huge allocation.
        let mut boundaries = BTreeSet::new();
        for &index in active {
            self.requests[index].nodes.add_boundaries(&mut boundaries);
        }
        let boundaries = boundaries.into_iter().collect::<Vec<_>>();
        for interval in boundaries.windows(2) {
            let node = interval[0];
            let mut contributors = Vec::new();
            let mut known = true;
            for &index in active {
                match self.requests[index].nodes.contains(node) {
                    Some(false) => {}
                    Some(true) => {
                        if self.requests[index].get(resource).per_node.is_some() {
                            contributors.push(index);
                        } else {
                            known = false;
                            break;
                        }
                    }
                    None => {
                        known = false;
                        break;
                    }
                }
            }
            if !known || contributors.is_empty() {
                continue;
            }
            let scope = if interval[1] == node + 1 {
                ConflictScope::SingleNode(node)
            } else {
                ConflictScope::NodeRange {
                    start: node,
                    end: interval[1] - 1,
                }
            };
            self.report_excess(launching_index, &contributors, capacity, scope, resource);
        }
    }

    fn report_excess(
        &mut self,
        launching_index: usize,
        contributor_indices: &[usize],
        capacity: &Amount,
        scope: ConflictScope,
        resource: Resource,
    ) {
        let launching = &self.runtime.ordered_services[launching_index];
        let field = self.requests[launching_index].get(resource).field;
        let amount_for = |index: usize| -> Option<&Amount> {
            let estimate = self.requests[index].get(resource);
            if scope.is_allocation() {
                estimate.total.as_ref()
            } else {
                estimate.per_node.as_ref()
            }
        };
        let Some(total) = contributor_indices.iter().try_fold(0_u64, |sum, &index| {
            let amount = amount_for(index)?;
            sum.checked_add(amount.count)
        }) else {
            self.limitations
                .context(resource.code(), Some(&launching.name))
                .record(Reason::Overflow, field, scope.limitation_scope());
            return;
        };
        if total <= capacity.count {
            return;
        }
        let key = ConflictKey {
            code: resource.code(),
            contributors: contributor_indices
                .iter()
                .filter_map(|&index| {
                    let amount = amount_for(index)?;
                    Some((
                        self.runtime.ordered_services[index].name.clone(),
                        amount.count,
                    ))
                })
                .collect(),
            capacity: capacity.count,
        };
        let previous = self
            .reported
            .entry(key)
            .or_insert_with(|| ReportedConflict {
                finding_index: self.findings.len(),
                scopes: BTreeSet::new(),
            });
        // Keep all affected node scopes with the same arithmetic, while avoiding
        // redundant total evidence and repeated warnings at unrelated launches.
        if scope.is_allocation() && !previous.scopes.is_empty() {
            return;
        }
        if !scope.is_allocation() {
            previous.scopes.remove(&ConflictScope::Allocation);
        }
        if !previous.scopes.insert(scope) {
            return;
        }
        let scope_text = previous
            .scopes
            .iter()
            .map(|item| item.describe())
            .collect::<Vec<_>>()
            .join(" and ");
        let contributions = contributor_indices
            .iter()
            .filter_map(|&index| {
                let amount = amount_for(index)?;
                let name = &self.runtime.ordered_services[index].name;
                Some(format!("'{name}' ({})", amount.calculation))
            })
            .collect::<Vec<_>>()
            .join(" + ");
        let launch_name = self
            .findings
            .get(previous.finding_index)
            .and_then(|finding| finding.service.as_deref())
            .unwrap_or(&launching.name);
        let message = format!(
            "Concurrent {} requests: at launch of '{launch_name}', potentially active services {contributions} request {total} {}s {scope_text}, exceeding the explicit allocation request of {} ({}). This compares declared requests; {}; actual utilization is unknown.",
            resource.label(),
            resource.label(),
            capacity.count,
            capacity.calculation,
            resource.sharing_note()
        );
        if let Some(existing) = self.findings.get_mut(previous.finding_index) {
            existing.message = message;
            return;
        }
        self.findings.push(LintFinding::from_rule(
            resource.rule(),
            message,
            Some(launching.name.clone()),
            Some(format!("services.{}.slurm.{field}", launching.name)),
            Some(
                "Reduce simultaneous step requests, select disjoint node placements where appropriate, or increase the explicit allocation request. Use service_completed_successfully for one-shot services only when sequential execution fits the intended workflow."
                    .to_string(),
            ),
        ));
    }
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

#[derive(Clone, Copy)]
enum Resource {
    Cpu,
    Gpu,
}

impl Resource {
    fn label(self) -> &'static str {
        match self {
            Self::Cpu => "CPU",
            Self::Gpu => "GPU",
        }
    }

    fn rule(self) -> LintRuleMeta {
        match self {
            Self::Cpu => RULE_HPC010,
            Self::Gpu => RULE_HPC011,
        }
    }

    fn code(self) -> &'static str {
        self.rule().code
    }

    /// What happens to oversubscribed requests: generated service steps run
    /// with `--overlap`, which shares CPUs since Slurm 20.11 and GPUs since 22.05.
    fn sharing_note(self) -> &'static str {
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
struct Amount {
    count: u64,
    calculation: String,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct ConflictKey {
    code: &'static str,
    contributors: Vec<(String, u64)>,
    capacity: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ConflictScope {
    Allocation,
    SingleNode(u64),
    NodeRange { start: u64, end: u64 },
}

impl ConflictScope {
    fn is_allocation(self) -> bool {
        matches!(self, Self::Allocation)
    }

    fn limitation_scope(self) -> LimitationScope {
        if self.is_allocation() {
            LimitationScope::Total
        } else {
            LimitationScope::PerNode
        }
    }

    fn describe(self) -> String {
        match self {
            Self::Allocation => "across the allocation".to_string(),
            Self::SingleNode(node) => format!("on allocation node index {node}"),
            Self::NodeRange { start, end } => {
                format!("on each allocation node index {start}-{end}")
            }
        }
    }
}

struct ReportedConflict {
    finding_index: usize,
    scopes: BTreeSet<ConflictScope>,
}

#[derive(Default)]
struct Estimate {
    total: Option<Amount>,
    per_node: Option<Amount>,
    field: &'static str,
}

struct Requests {
    cpu: Estimate,
    gpu: Estimate,
    nodes: NodeSelection,
}

impl Requests {
    fn get(&self, resource: Resource) -> &Estimate {
        match resource {
            Resource::Cpu => &self.cpu,
            Resource::Gpu => &self.gpu,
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
        || gres.is_some_and(crate::spec::gres_requests_gpu)
}

fn any_gpu_declared(runtime: &RuntimePlan) -> bool {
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

fn strict_gpu_gres_count(gres: &str) -> Option<u64> {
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

fn allocation_requests(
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

fn service_requests(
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

enum NodeSelection {
    All(u32),
    Indices(Vec<u32>),
    Unknown,
}

impl NodeSelection {
    fn contains(&self, index: u64) -> Option<bool> {
        match self {
            Self::All(count) => Some(index < u64::from(*count)),
            Self::Indices(indices) => Some(indices.iter().any(|&item| u64::from(item) == index)),
            Self::Unknown => None,
        }
    }

    fn add_boundaries(&self, boundaries: &mut BTreeSet<u64>) {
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

fn positive_scalar(value: &str) -> Option<u64> {
    let value = value.trim();
    if value.is_empty() || !value.bytes().all(|ch| ch.is_ascii_digit()) {
        return None;
    }
    value.parse::<u64>().ok().filter(|&value| value > 0)
}

fn check_openmp(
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
        format!("Explicit OpenMP threads: service '{}' injects OMP_NUM_THREADS={threads} from {source}, exceeding its explicit cpus_per_task={cpus}. This compares the injected launch setting; image startup, login shells, or application code may change it.", service.name),
        Some(service.name.clone()),
        Some(field),
        Some("Set the injected OMP_NUM_THREADS no higher than the explicit service cpus_per_task, or increase that CPU request if the additional threads are intended. Slurm CPU units need not correspond to physical cores.".to_string()),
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
            format!("Fixed-delay readiness: service '{}' waits for service '{}' with service_healthy, but its sleep readiness only delays {seconds} second(s) and does not check readiness.", service.name, dependency.name),
            Some(service.name.clone()),
            Some(format!("services.{}.depends_on.{}.condition", service.name, dependency.name)),
            Some("Use an upstream TCP, HTTP, or log readiness probe when the dependent requires observed readiness; retain sleep only when a fixed delay is intentional.".to_string()),
        ));
    }
}

#[cfg(test)]
mod tests;
