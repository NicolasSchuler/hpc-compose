//! Catalog-coded checks over task layout, binding, filename patterns, ports
//! and job-scoped storage.

use std::collections::BTreeMap;

use super::{
    allocation_requests_gpus, concurrent_pairs, execution_text, service_env, service_requests_gpus,
    step_gpus_per_node, step_tasks, warn,
};
use crate::findings::LintFinding;
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{DependencyCondition, ScratchScope, submit_args_contain_option};

/// Affinity variables that pin OpenMP threads.
const THREAD_AFFINITY_VARIABLES: &[&str] = &[
    "OMP_PROC_BIND",
    "OMP_PLACES",
    "KMP_AFFINITY",
    "GOMP_CPU_AFFINITY",
];

pub(super) fn check(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    filename_patterns(plan, findings);
    names_and_paths(plan, findings);
    fixed_ports(plan, findings);
    shared_writers(plan, findings);
    temporary_storage(plan, findings);
    thread_affinity(plan, findings);
    binding_values(plan, findings);
    constraint_expression(plan, findings);
    task_layout(plan, findings);
    declared_rank_counts(plan, findings);
    phase_demand(plan, findings);
}

/// AP-A06: filename patterns where Slurm does not expand them as intended.
fn filename_patterns(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let slurm = &plan.slurm;
    for (field, pattern) in [
        ("x-slurm.output", &slurm.output),
        ("x-slurm.error", &slurm.error),
    ] {
        let Some(pattern) = pattern.as_deref() else {
            continue;
        };
        let problem = if slurm.array.is_none() && (pattern.contains("%A") || pattern.contains("%a"))
        {
            Some(
                "%A/%a, which only array jobs fill in (a plain job gets its job ID and an unset task ID)",
            )
        } else if pattern.contains("%t") {
            Some(
                "%t, but the batch-level file receives only the batch script's output, not one file per task",
            )
        } else {
            None
        };
        if let Some(problem) = problem {
            findings.push(warn(
                "AP-A06",
                format!("{field}='{pattern}' uses {problem}"),
                None,
                field.to_string(),
                "Use %j for plain jobs and %A_%a only with x-slurm.array; per-service logs already separate the services.",
            ));
        }
    }
    if let Some(chdir) = slurm.chdir.as_deref().filter(|chdir| chdir.contains('%')) {
        findings.push(warn(
            "AP-A06",
            format!("x-slurm.chdir='{chdir}' contains a % filename pattern, which not every Slurm version expands in --chdir"),
            None,
            "x-slurm.chdir".to_string(),
            "Use a literal directory, or an interpolated ${VAR} resolved before submission.",
        ));
    }
}

fn awkward(value: &str) -> bool {
    value
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control() || !ch.is_ascii())
}

/// AP-J20: spaces or unusual characters in the job name and paths.
fn names_and_paths(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let slurm = &plan.slurm;
    let (field, name) = match slurm.job_name.as_deref() {
        Some(job_name) => ("x-slurm.job_name", job_name),
        None => ("name", plan.name.as_str()),
    };
    if !name
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-'))
    {
        findings.push(warn(
            "AP-J20",
            format!("{field}='{name}' contains characters other than letters, digits, '.', '_' and '-', which break unquoted uses in squeue output, log names and scripts"),
            None,
            field.to_string(),
            "Use letters, digits, '.', '_' and '-' only.",
        ));
    }
    let cache_dir = plan.cache_dir.display().to_string();
    let mut paths = vec![
        ("x-slurm.output".to_string(), slurm.output.clone(), None),
        ("x-slurm.error".to_string(), slurm.error.clone(), None),
        ("x-slurm.chdir".to_string(), slurm.chdir.clone(), None),
        ("x-slurm.cache_dir".to_string(), Some(cache_dir), None),
        (
            "x-slurm.scratch.base".to_string(),
            slurm.scratch.as_ref().map(|scratch| scratch.base.clone()),
            None,
        ),
    ];
    for service in &plan.ordered_services {
        let name = Some(service.name.as_str());
        paths.extend(service.volumes.iter().map(|volume| {
            (
                format!("services.{}.volumes", service.name),
                Some(volume.clone()),
                name,
            )
        }));
        paths.push((
            format!("services.{}.working_dir", service.name),
            service.working_dir.clone(),
            name,
        ));
    }
    for (field, path, service) in paths {
        if let Some(path) = path.filter(|path| awkward(path)) {
            findings.push(warn(
                "AP-J20",
                format!("{field}='{path}' contains whitespace, control or non-ASCII characters"),
                service,
                field,
                "Use paths without spaces or uncommon characters; tools outside hpc-compose often split or mangle them.",
            ));
        }
    }
}

/// A literal TCP port the service listens on, as written in its readiness
/// probe, environment or exec-form arguments.
fn literal_port(service: &RuntimeService) -> Option<(String, u16)> {
    use crate::spec::ReadinessSpec;
    match &service.readiness {
        Some(ReadinessSpec::Tcp { port, .. }) => {
            return Some((format!("services.{}.readiness.port", service.name), *port));
        }
        Some(ReadinessSpec::Http { url, .. }) => {
            let authority = url
                .split("://")
                .nth(1)
                .unwrap_or(url)
                .split('/')
                .next()
                .unwrap_or("");
            if let Some(port) = authority
                .rsplit_once(':')
                .and_then(|(_, port)| port.parse().ok())
            {
                return Some((format!("services.{}.readiness.url", service.name), port));
            }
        }
        _ => {}
    }
    service_env(service).find_map(|(key, value)| {
        (key.contains("PORT") && !key.starts_with("HPC_COMPOSE_"))
            .then(|| value.trim().parse::<u16>().ok())
            .flatten()
            .map(|port| (format!("services.{}.environment.{key}", service.name), port))
    })
}

/// AP-J32: a server inside the job listens on a fixed port while the node may
/// be shared with other jobs.
fn fixed_ports(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    if submit_args_contain_option(&plan.slurm.submit_args, "--exclusive") {
        return;
    }
    for service in &plan.ordered_services {
        if let Some((field, port)) = literal_port(service) {
            findings.push(warn(
                "AP-J32",
                format!("service '{}' listens on the fixed port {port}, which another job on a shared node may already use", service.name),
                Some(&service.name),
                field,
                "Derive the port from the job (for example 20000 + SLURM_JOB_ID % 20000) in the command, or request --exclusive nodes.",
            ));
        }
    }
}

fn writable_mounts(service: &RuntimeService) -> Vec<&str> {
    service
        .volumes
        .iter()
        .filter_map(|volume| {
            let parts = volume.split(':').collect::<Vec<_>>();
            (parts.len() < 3 || parts[2] != "ro").then(|| parts[0].trim_end_matches('/'))
        })
        .collect()
}

/// AP-I33: fixed log names shared by every run of the spec, and host paths
/// mounted writable by two services that run at the same time.
fn shared_writers(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for (field, pattern) in [
        ("x-slurm.output", &plan.slurm.output),
        ("x-slurm.error", &plan.slurm.error),
    ] {
        if let Some(pattern) = pattern.as_deref()
            && !["%j", "%J", "%A"]
                .iter()
                .any(|token| pattern.contains(token))
        {
            findings.push(warn(
                "AP-I33",
                format!("{field}='{pattern}' has no job ID (%j), so concurrent runs of this spec write to the same file"),
                None,
                field.to_string(),
                "Include %j (or %A_%a for arrays) in the file name.",
            ));
        }
    }
    let mut reported = BTreeMap::new();
    for (earlier, later) in concurrent_pairs(plan) {
        let (first, second) = (
            &plan.ordered_services[earlier],
            &plan.ordered_services[later],
        );
        let second_paths = writable_mounts(second);
        if let Some(path) = writable_mounts(first)
            .into_iter()
            .find(|path| second_paths.contains(path))
            && reported.insert((path.to_string(), later), ()).is_none()
        {
            findings.push(warn(
                "AP-I33",
                format!("services '{}' and '{}' both mount {path} writable while they may run at the same time", first.name, second.name),
                Some(&second.name),
                format!("services.{}.volumes", second.name),
                "Give each writer its own directory, mount the path read-only where one service only reads, or order them with service_completed_successfully.",
            ));
        }
    }
}

/// AP-I03 (temporary files on shared scratch) and AP-I14 (downloads billed to
/// the allocation). TMPDIR follows the scratch directory by default (AP-I04).
fn temporary_storage(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    if let Some(scratch) = &plan.slurm.scratch
        && scratch.scope == ScratchScope::Shared
    {
        findings.push(warn(
            "AP-I03",
            "x-slurm.scratch.scope is shared, so temporary and intermediate files go to shared storage".to_string(),
            None,
            "x-slurm.scratch.scope".to_string(),
            "Use scope: node_local for per-node temporary files; keep shared scratch for files several nodes must read.",
        ));
    }
    for (index, entry) in plan.slurm.stage_in.iter().enumerate() {
        let remote = entry.from.as_deref().is_some_and(|from| {
            from.contains("://")
                || from
                    .split_once(':')
                    .is_some_and(|(host, _)| !host.is_empty() && !host.contains('/'))
        });
        if entry.hf.is_some() || remote {
            findings.push(warn(
                "AP-I14",
                format!("x-slurm.stage_in[{index}] downloads data after the job starts, while its nodes wait"),
                None,
                format!("x-slurm.stage_in[{index}]"),
                "Download it before submission into shared storage (for example under x-slurm.cache_dir) and stage it from there.",
            ));
        }
    }
}

fn env_lookup<'a>(
    plan: &'a RuntimePlan,
    service: &'a RuntimeService,
    key: &str,
) -> Option<&'a str> {
    service_env(service)
        .find(|(name, _)| *name == key)
        .map(|(_, value)| value)
        .or_else(|| plan.slurm.software_env.env.get(key).map(String::as_str))
}

/// AP-E10 (OpenMP threads without any affinity setting), AP-E11 (vendor
/// affinity variables without the OpenMP ones) and AP-E19 (Slurm GPU binding
/// under GPU-aware MPI).
fn thread_affinity(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for service in &plan.ordered_services {
        let text = execution_text(service).unwrap_or_default();
        let set = |key: &str| env_lookup(plan, service, key).is_some() || text.contains(key);
        let threads = env_lookup(plan, service, "OMP_NUM_THREADS")
            .and_then(|value| value.trim().parse::<u32>().ok())
            .unwrap_or(0);
        let field = format!("services.{}.environment", service.name);
        if threads > 1 && !THREAD_AFFINITY_VARIABLES.iter().any(|key| set(key)) {
            findings.push(warn(
                "AP-E10",
                format!("service '{}' runs {threads} OpenMP threads without OMP_PROC_BIND or OMP_PLACES, so threads can migrate between the task's cores", service.name),
                Some(&service.name),
                field.clone(),
                "Set OMP_PROC_BIND (close or spread) and OMP_PLACES (cores or threads), and compare with an unpinned run.",
            ));
        }
        if threads > 1
            && (set("KMP_AFFINITY") || set("GOMP_CPU_AFFINITY"))
            && !set("OMP_PLACES")
            && !set("OMP_PROC_BIND")
        {
            findings.push(warn(
                "AP-E11",
                format!("service '{}' pins threads with a runtime-specific variable (KMP_AFFINITY or GOMP_CPU_AFFINITY), which the other OpenMP runtimes ignore", service.name),
                Some(&service.name),
                field.clone(),
                "Use OMP_PLACES and OMP_PROC_BIND, which every OpenMP runtime reads.",
            ));
        }
        let gpu_aware_mpi = env_lookup(plan, service, "MPICH_GPU_SUPPORT_ENABLED") == Some("1")
            || env_lookup(plan, service, "OMPI_MCA_opal_cuda_support")
                .is_some_and(|value| matches!(value, "1" | "true"))
            || service_env(service).any(|(key, _)| key.starts_with("UCX_MEMTYPE"));
        let slurm_binds = service.slurm.gpus_per_task.is_some()
            || service.slurm.gpu_bind.as_deref().is_some_and(|bind| {
                !bind
                    .split(',')
                    .all(|token| matches!(token, "none" | "verbose"))
            });
        if gpu_aware_mpi
            && slurm_binds
            && env_lookup(plan, service, "OMPI_MCA_btl_smcuda_use_cuda_ipc") != Some("0")
        {
            findings.push(warn(
                "AP-E19",
                format!("service '{}' uses GPU-aware MPI while Slurm binds each task to its own GPUs (gpus_per_task or gpu_bind), which blocks peer-to-peer transfers between the ranks' GPUs", service.name),
                Some(&service.name),
                format!("services.{}.x-slurm.gpu_bind", service.name),
                "Use gpu_bind: none and select each rank's device from SLURM_LOCALID in the command, or set OMPI_MCA_btl_smcuda_use_cuda_ipc=0.",
            ));
        }
    }
}

/// AP-E12 (literal CPU maps) and AP-E16 (memory binding other than none or
/// local) in the typed binding fields.
fn binding_values(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let mut values = vec![(
        None,
        "x-slurm",
        plan.slurm.cpu_bind.as_deref(),
        plan.slurm.mem_bind.as_deref(),
    )];
    values.extend(plan.ordered_services.iter().map(|service| {
        (
            Some(service.name.as_str()),
            "services",
            service.slurm.cpu_bind.as_deref(),
            service.slurm.mem_bind.as_deref(),
        )
    }));
    for (service, scope, cpu_bind, mem_bind) in values {
        let prefix = match service {
            Some(name) => format!("{scope}.{name}.x-slurm"),
            None => scope.to_string(),
        };
        if let Some(cpu_bind) = cpu_bind
            && cpu_bind.split(',').any(|token| {
                ["map_cpu:", "mask_cpu:", "map_ldom:", "mask_ldom:"]
                    .iter()
                    .any(|kind| token.trim().starts_with(kind))
            })
        {
            findings.push(warn(
                "AP-E12",
                format!("{prefix}.cpu_bind='{cpu_bind}' lists CPU IDs literally, which fit one node type and one allocation shape"),
                service,
                format!("{prefix}.cpu_bind"),
                "Bind by topology (cpu_bind: cores, threads, sockets or ldoms, with distribution) and let Slurm choose the CPUs.",
            ));
        }
        if let Some(mem_bind) = mem_bind
            && mem_bind.split(',').any(|token| {
                let token = token.trim().to_ascii_lowercase();
                token == "rank"
                    || token == "prefer"
                    || token.starts_with("map_mem")
                    || token.starts_with("mask_mem")
            })
        {
            findings.push(warn(
                "AP-E16",
                format!("{prefix}.mem_bind='{mem_bind}' forces a memory placement that can fail or slow tasks when the binding does not match the CPUs"),
                service,
                format!("{prefix}.mem_bind"),
                "Use mem_bind: local (or none); keep prefer for flat-mode high-bandwidth memory where the site recommends it.",
            ));
        }
    }
}

/// AP-A07: `&` and `|` mixed at one level without parentheses, or a plain OR
/// across a multi-node job.
fn constraint_expression(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let Some(constraint) = plan.slurm.constraint.as_deref() else {
        return;
    };
    // Operators seen per open group; index 0 is the top level.
    let mut groups: Vec<(bool, bool, char)> = vec![(false, false, ' ')];
    let mut mixed = false;
    let mut top_level_or = false;
    for ch in constraint.chars() {
        match ch {
            '(' | '[' => groups.push((false, false, ch)),
            ')' | ']' => {
                if groups.len() > 1 {
                    groups.pop();
                }
            }
            '&' | '|' => {
                let in_brackets = groups.iter().any(|(_, _, open)| *open == '[');
                let group = groups.last_mut().expect("top level group");
                if ch == '&' {
                    group.0 = true;
                } else {
                    group.1 = true;
                    top_level_or |= !in_brackets;
                }
                mixed |= group.0 && group.1;
            }
            _ => {}
        }
    }
    let problem = if mixed {
        Some("mixes & and | without parentheses, so the grouping may not be the intended one")
    } else if top_level_or && plan.slurm.allocation_nodes() > 1 {
        Some(
            "uses | outside square brackets in a multi-node job, so nodes with different features can be combined",
        )
    } else {
        None
    };
    if let Some(problem) = problem {
        findings.push(warn(
            "AP-A07",
            format!("x-slurm.constraint='{constraint}' {problem}"),
            None,
            "x-slurm.constraint".to_string(),
            "Group mixed operators with parentheses (a&(b|c)), and use matching OR ([a|b]) when all nodes must be the same type.",
        ));
    }
}

/// AP-B02 (a multi-node allocation with no task, CPU or GPU request) and
/// AP-D11 (a task total without a per-node count on several nodes).
fn task_layout(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let slurm = &plan.slurm;
    let nodes = slurm.allocation_nodes();
    if nodes > 1
        && slurm.ntasks.is_none()
        && slurm.ntasks_per_node.is_none()
        && slurm.cpus_per_task.is_none()
        && slurm.cpus_per_gpu.is_none()
        && !allocation_requests_gpus(slurm)
        && !submit_args_contain_option(&slurm.submit_args, "--exclusive")
    {
        findings.push(warn(
            "AP-B02",
            format!("x-slurm.nodes={nodes} without ntasks, ntasks_per_node, cpus_per_task or a GPU request, so the allocation holds one task and one CPU per node"),
            None,
            "x-slurm.ntasks_per_node".to_string(),
            "State the task layout (ntasks_per_node, cpus_per_task) the services need.",
        ));
    }
    if let Some(ntasks) = slurm.ntasks
        && nodes > 1
        && slurm.ntasks_per_node.is_none()
    {
        let uneven = if ntasks % nodes == 0 {
            String::new()
        } else {
            format!(", and {ntasks} tasks do not divide evenly over {nodes} nodes")
        };
        findings.push(warn(
            "AP-D11",
            format!("x-slurm.ntasks={ntasks} on {nodes} nodes has no ntasks_per_node, so Slurm decides how many tasks each node gets{uneven}"),
            None,
            "x-slurm.ntasks_per_node".to_string(),
            "Set x-slurm.ntasks_per_node so every node gets the intended number of tasks.",
        ));
    }
    for service in &plan.ordered_services {
        if let Some(ntasks) = service.slurm.ntasks
            && service.placement.nodes > 1
            && service.slurm.ntasks_per_node.is_none()
            && ntasks % service.placement.nodes != 0
        {
            findings.push(warn(
                "AP-D11",
                format!("service '{}' spreads {ntasks} tasks over {} nodes without ntasks_per_node, so the nodes get different task counts", service.name, service.placement.nodes),
                Some(&service.name),
                format!("services.{}.x-slurm.ntasks_per_node", service.name),
                "Set ntasks_per_node, or a task count that divides evenly over the nodes.",
            ));
        }
    }
}

/// AP-B04: a declared job-wide rank count that equals the per-node count of a
/// multi-node step, as if a per-node figure were the total.
fn declared_rank_counts(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for service in &plan.ordered_services {
        let Some(expected) = service
            .slurm
            .mpi
            .as_ref()
            .and_then(|mpi| mpi.expected_ranks)
        else {
            continue;
        };
        let nodes = service.placement.nodes;
        let (total, per_node) = step_tasks(&service.placement);
        if nodes > 1 && expected == per_node && expected != total {
            findings.push(warn(
                "AP-B04",
                format!("service '{}' expects {expected} MPI ranks, the per-node count, but its {nodes} nodes run {total}", service.name),
                Some(&service.name),
                format!("services.{}.x-slurm.mpi.expected_ranks", service.name),
                "Check whether the figure is per node or per job: ntasks and gpus are per job, ntasks_per_node and gpus_per_node per node.",
            ));
        }
    }
}

/// GPUs a service's own request holds across its nodes (0 without one).
fn service_gpu_total(service: &RuntimeService) -> u32 {
    if !service_requests_gpus(&service.slurm) {
        return 0;
    }
    step_gpus_per_node(&service.slurm, &service.placement)
        .unwrap_or(0)
        .saturating_mul(service.placement.nodes.max(1))
}

/// AP-G35: a stage that completes before the GPU work starts holds the whole
/// GPU allocation while using little of it.
fn phase_demand(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let services = &plan.ordered_services;
    let peak = services.iter().map(service_gpu_total).sum::<u32>();
    if peak == 0 || !allocation_requests_gpus(&plan.slurm) {
        return;
    }
    let mut active = Vec::<usize>::new();
    let mut phases = Vec::new();
    for service in services {
        let finished = active
            .iter()
            .copied()
            .filter(|&previous| {
                service.depends_on.iter().any(|dependency| {
                    dependency.condition == DependencyCondition::ServiceCompletedSuccessfully
                        && dependency.name == services[previous].name
                })
            })
            .collect::<Vec<_>>();
        if !finished.is_empty() && finished.len() == active.len() {
            phases.push(active.clone());
        }
        active.retain(|previous| !finished.contains(previous));
        active.push(
            services
                .iter()
                .position(|other| other.name == service.name)
                .unwrap_or(0),
        );
    }
    let busiest = phases
        .iter()
        .chain(std::iter::once(&active))
        .map(|phase| {
            phase
                .iter()
                .map(|&index| service_gpu_total(&services[index]))
                .sum::<u32>()
        })
        .max()
        .unwrap_or(0);
    for phase in &phases {
        let demand = phase
            .iter()
            .map(|&index| service_gpu_total(&services[index]))
            .sum::<u32>();
        if demand.saturating_mul(4) <= busiest {
            let names = phase
                .iter()
                .map(|&index| format!("'{}'", services[index].name))
                .collect::<Vec<_>>()
                .join(", ");
            let first = &services[phase[0]];
            findings.push(warn(
                "AP-G35",
                format!("{names} run as a stage of their own that requests {demand} of the job's GPUs, while a later stage needs {busiest}, so the allocation holds idle GPUs during that stage"),
                Some(&first.name),
                format!("services.{}", first.name),
                "Run the stage as a separate job chained with x-slurm.after_job, sized for its own needs, if it takes long enough to matter.",
            ));
        }
    }
}
