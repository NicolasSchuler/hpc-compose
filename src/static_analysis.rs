//! Conservative, host-independent checks over the generated launch requests.

mod limitations;

use std::collections::{BTreeMap, BTreeSet};

use crate::cluster::ClusterProfile;
pub(crate) use crate::findings::StaticAnalysis;
use crate::findings::{LimitationScope, LintFinding};
use crate::launch_environment::LaunchEnvironment;
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{DependencyCondition, ReadinessSpec, raw_options_are_opaque};
use limitations::{LimitationContext, Limitations, Reason};

const INCOMPLETE_RESOURCES: &str = "Resource request analysis: some CPU/GPU comparisons are unavailable because explicit resource bounds or task counts are missing, inherited, or ambiguous; omitted requests are not treated as zero.";
const INCOMPLETE_PLACEMENT: &str = "Per-node request analysis: some comparisons are unavailable because node selection or tasks per node are not explicit; total requests are not divided equally across nodes.";
const OPAQUE_OPTIONS: &str = "Resource request analysis: opaque raw Slurm options make the affected resource comparisons unknown.";
const ARITHMETIC_OVERFLOW: &str = "Resource request analysis: arithmetic exceeding the u64 range makes the affected comparison unknown.";
const UNKNOWN_OPENMP: &str = "OpenMP thread analysis: a supplied OMP_NUM_THREADS value is not a positive scalar integer (for example a nested list or unresolved expression); its thread count is unknown.";
const UNKNOWN_OPENMP_OVERRIDES: &str = "OpenMP thread analysis: raw Slurm options or CPUs-per-GPU settings leave environment forwarding or CPU semantics unresolved.";

/// Analyze declarations only: no environment, filesystem, or scheduler reads.
pub(crate) fn analyze(runtime: &RuntimePlan, profile: Option<&ClusterProfile>) -> StaticAnalysis {
    let mut result = StaticAnalysis::default();
    let mut limitations = Limitations::default();
    let mut reported = BTreeMap::new();
    lint_task_geometry(runtime, &mut result.findings);
    let allocation = allocation_requests(runtime, &mut limitations);
    let requests = runtime
        .ordered_services
        .iter()
        .map(|service| service_requests(runtime, service, &mut limitations))
        .collect::<Vec<_>>();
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
            compare_nodes(
                runtime,
                service,
                &active,
                &requests,
                allocation.get(resource),
                resource,
                &mut result.findings,
                &mut limitations,
                &mut reported,
            );
            compare_total(
                runtime,
                service,
                &active,
                &requests,
                allocation.get(resource),
                resource,
                &mut result.findings,
                &mut limitations,
                &mut reported,
            );
        }
        check_openmp(
            runtime,
            service,
            profile,
            &mut result.findings,
            &mut limitations,
        );
        check_sleep_readiness(runtime, service, &mut result.findings);
    }
    // Catalog-coded spec checks share this pass, so lint, the language server,
    // preflight and `up` report the same findings.
    crate::rules::checks::check(runtime, &mut result.findings);
    result.limitations = limitations
        .summaries
        .into_iter()
        .map(str::to_string)
        .collect();
    result.limitation_details = limitations.details.into_iter().collect();
    result
}

/// HPC008: the total exceeds the declared maximum tasks across all nodes.
pub(crate) fn lint_task_geometry(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    check_task_geometry(
        runtime_plan.slurm.nodes,
        runtime_plan.slurm.ntasks,
        runtime_plan.slurm.ntasks_per_node,
        None,
        "x-slurm",
        findings,
    );
    for service in &runtime_plan.ordered_services {
        check_task_geometry(
            Some(service.placement.nodes),
            service.placement.ntasks,
            service.placement.ntasks_per_node,
            Some(&service.name),
            &format!("services.{}.x-slurm", service.name),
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
    findings.push(LintFinding::warning(
        "HPC008",
        format!(
            "Task geometry: {scope}requests ntasks({ntasks}), exceeding nodes({nodes}) * ntasks_per_node({ntasks_per_node}) = {expected}"
        ),
        service.map(str::to_string),
        Some(field.to_string()),
        "Review the task count or per-node maximum. With ntasks set, ntasks_per_node is a maximum; a smaller total is valid.",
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

    fn code(self) -> &'static str {
        match self {
            Self::Cpu => "HPC010",
            Self::Gpu => "HPC011",
        }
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

struct ReportedConflict {
    finding_index: usize,
    scopes: BTreeSet<String>,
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

fn gpu_estimate(
    gpu: GpuDeclaration<'_>,
    tasks: &TaskGeometry,
    nodes: Option<u32>,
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
        limitations.record(
            if declarations == 0 {
                Reason::MissingGpuRequest
            } else {
                Reason::MixedGpuRequests
            },
            field,
            LimitationScope::TotalAndPerNode,
        );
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

fn allocation_requests(runtime: &RuntimePlan, limitations: &mut Limitations) -> Requests {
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
            &mut limitations.context("HPC010", None),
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
            &mut limitations.context("HPC011", None),
        ),
        nodes: slurm
            .nodes
            .map_or(NodeSelection::Unknown, NodeSelection::All),
    }
}

fn service_requests(
    runtime: &RuntimePlan,
    service: &RuntimeService,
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
        for resource in [Resource::Cpu, Resource::Gpu] {
            limitations
                .context(resource.code(), Some(&service.name))
                .record(Reason::NodeSelection, "placement", LimitationScope::PerNode);
        }
    }
    Requests {
        cpu: cpu_estimate(
            &tasks,
            slurm.cpus_per_task,
            slurm.cpus_per_gpu,
            &mut limitations.context("HPC010", Some(&service.name)),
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
            &mut limitations.context("HPC011", Some(&service.name)),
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

#[allow(clippy::too_many_arguments)]
fn compare_total(
    runtime: &RuntimePlan,
    launching: &RuntimeService,
    active: &[usize],
    requests: &[Requests],
    capacity: &Estimate,
    resource: Resource,
    findings: &mut Vec<LintFinding>,
    limitations: &mut Limitations,
    reported: &mut BTreeMap<ConflictKey, ReportedConflict>,
) {
    let Some(capacity) = &capacity.total else {
        return;
    };
    let mut contributors = Vec::new();
    for &index in active {
        let Some(amount) = requests[index].get(resource).total.as_ref() else {
            return;
        };
        contributors.push((&runtime.ordered_services[index], amount));
    }
    report_excess(
        launching,
        requests[active[active.len() - 1]].get(resource).field,
        &contributors,
        capacity,
        "across the allocation",
        resource,
        findings,
        limitations,
        reported,
    );
}

#[allow(clippy::too_many_arguments)]
fn compare_nodes(
    runtime: &RuntimePlan,
    launching: &RuntimeService,
    active: &[usize],
    requests: &[Requests],
    capacity: &Estimate,
    resource: Resource,
    findings: &mut Vec<LintFinding>,
    limitations: &mut Limitations,
    reported: &mut BTreeMap<ConflictKey, ReportedConflict>,
) {
    let Some(capacity) = &capacity.per_node else {
        return;
    };
    // Analyze intervals with identical membership; never enumerate every node
    // of a potentially huge allocation.
    let mut boundaries = BTreeSet::new();
    for &index in active {
        requests[index].nodes.add_boundaries(&mut boundaries);
    }
    let boundaries = boundaries.into_iter().collect::<Vec<_>>();
    for interval in boundaries.windows(2) {
        let node = interval[0];
        let mut contributors = Vec::new();
        let mut known = true;
        for &index in active {
            match requests[index].nodes.contains(node) {
                Some(false) => {}
                Some(true) => {
                    if let Some(amount) = requests[index].get(resource).per_node.as_ref() {
                        contributors.push((&runtime.ordered_services[index], amount));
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
            format!("on allocation node index {node}")
        } else {
            format!("on each allocation node index {node}-{}", interval[1] - 1)
        };
        report_excess(
            launching,
            requests[active[active.len() - 1]].get(resource).field,
            &contributors,
            capacity,
            &scope,
            resource,
            findings,
            limitations,
            reported,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn report_excess(
    launching: &RuntimeService,
    field: &str,
    contributors: &[(&RuntimeService, &Amount)],
    capacity: &Amount,
    scope: &str,
    resource: Resource,
    findings: &mut Vec<LintFinding>,
    limitations: &mut Limitations,
    reported: &mut BTreeMap<ConflictKey, ReportedConflict>,
) {
    let Some(total) = contributors
        .iter()
        .try_fold(0_u64, |sum, (_, amount)| sum.checked_add(amount.count))
    else {
        limitations
            .context(resource.code(), Some(&launching.name))
            .record(
                Reason::Overflow,
                field,
                if scope == "across the allocation" {
                    LimitationScope::Total
                } else {
                    LimitationScope::PerNode
                },
            );
        return;
    };
    if total <= capacity.count {
        return;
    }
    let key = ConflictKey {
        code: resource.code(),
        contributors: contributors
            .iter()
            .map(|(service, amount)| (service.name.clone(), amount.count))
            .collect(),
        capacity: capacity.count,
    };
    let previous = reported.entry(key).or_insert_with(|| ReportedConflict {
        finding_index: findings.len(),
        scopes: BTreeSet::new(),
    });
    // Keep all affected node scopes with the same arithmetic, while avoiding
    // redundant total evidence and repeated warnings at unrelated launches.
    if scope == "across the allocation" && !previous.scopes.is_empty() {
        return;
    }
    if scope != "across the allocation" {
        previous.scopes.remove("across the allocation");
    }
    if !previous.scopes.insert(scope.to_string()) {
        return;
    }
    let scope = previous
        .scopes
        .iter()
        .cloned()
        .collect::<Vec<_>>()
        .join(" and ");
    let contributions = contributors
        .iter()
        .map(|(service, amount)| format!("'{}' ({})", service.name, amount.calculation))
        .collect::<Vec<_>>()
        .join(" + ");
    let launch_name = findings
        .get(previous.finding_index)
        .and_then(|finding| finding.service.as_deref())
        .unwrap_or(&launching.name);
    let message = format!(
        "Concurrent {} requests: at launch of '{launch_name}', potentially active services {contributions} request {total} {}s {scope}, exceeding the explicit allocation request of {} ({}). This compares declared requests; {}; actual utilization is unknown.",
        resource.label(),
        resource.label(),
        capacity.count,
        capacity.calculation,
        resource.sharing_note()
    );
    if let Some(existing) = findings.get_mut(previous.finding_index) {
        existing.message = message;
        return;
    }
    findings.push(LintFinding::warning(
        resource.code(),
        message,
        Some(launching.name.clone()),
        Some(format!("services.{}.x-slurm.{field}", launching.name)),
        "Reduce simultaneous step requests, select disjoint node placements where appropriate, or increase the explicit allocation request. Use service_completed_successfully for one-shot services only when sequential execution fits the intended workflow.",
    ));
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
    let mut limitations = limitations.context("HPC012", Some(&service.name));
    let Some(threads) = positive_scalar(value) else {
        limitations.record_at(Reason::OpenmpValue, field, LimitationScope::InjectedThreads);
        return;
    };
    if raw_options_are_opaque(&runtime.slurm.submit_args, &service.slurm.extra_srun_args)
        || service.slurm.cpus_per_gpu.is_some()
    {
        let field = if raw_options_are_opaque(&runtime.slurm.submit_args, &[]) {
            "x-slurm.submit_args".to_string()
        } else if service.slurm.cpus_per_gpu.is_some() {
            format!("services.{}.x-slurm.cpus_per_gpu", service.name)
        } else {
            format!("services.{}.x-slurm.extra_srun_args", service.name)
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
    findings.push(LintFinding::warning(
        "HPC012",
        format!("Explicit OpenMP threads: service '{}' injects OMP_NUM_THREADS={threads} from {source}, exceeding its explicit cpus_per_task={cpus}. This compares the injected launch setting; image startup, login shells, or application code may change it.", service.name),
        Some(service.name.clone()),
        Some(field),
        "Set the injected OMP_NUM_THREADS no higher than the explicit service cpus_per_task, or increase that CPU request if the additional threads are intended. Slurm CPU units need not correspond to physical cores.",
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
            format!("services.{}.x-env.env.OMP_NUM_THREADS", service.name),
            "service x-env.env",
        )
    } else if runtime
        .slurm
        .software_env
        .env
        .contains_key("OMP_NUM_THREADS")
    {
        ("x-env.env.OMP_NUM_THREADS".to_string(), "global x-env.env")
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
                "services.{}.x-slurm.mpi.host_mpi.env.OMP_NUM_THREADS",
                service.name
            ),
            "service x-slurm.mpi.host_mpi.env",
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
            format!("services.{}.x-slurm.cpus_per_task", service.name),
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
        let Some(ReadinessSpec::Sleep { seconds }) =
            upstream.and_then(|upstream| upstream.readiness.as_ref())
        else {
            continue;
        };
        findings.push(LintFinding::warning(
            "HPC013",
            format!("Fixed-delay readiness: service '{}' waits for service '{}' with service_healthy, but its sleep readiness only delays {seconds} second(s) and does not check readiness.", service.name, dependency.name),
            Some(service.name.clone()),
            Some(format!("services.{}.depends_on.{}.condition", service.name, dependency.name)),
            "Use an upstream TCP, HTTP, or log readiness probe when the dependent requires observed readiness; retain sleep only when a fixed delay is intentional.",
        ));
    }
}

#[cfg(test)]
mod tests;
