//! Catalog-coded spec checks.
//!
//! Each check reads only the resolved runtime plan and emits findings coded by
//! the catalog entry it detects; `lint`, the language server and preflight
//! share them through `lint::analyze_plan`. The catalog's own name, mechanism,
//! best practice and benign cases are attached by `lint::apply_rule_codes`, so
//! messages here state only what was found and recommendations what to change.

use std::collections::BTreeSet;

use crate::findings::LintFinding;
use crate::launch_environment::{LaunchEnvironment, framework_launcher};
use crate::memory::parse_slurm_memory_request_bytes;
use crate::planner::{ExecutionSpec, ServicePlacement, ServicePlacementMode};
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{
    DependencyCondition, MetricsCollector, RuntimeBackend, RuntimeGpuPolicy, ScratchCleanupPolicy,
    ServiceSlurmConfig, SlurmConfig, gres_gpu_count, gres_requests_gpu, parse_slurm_time_limit,
    submit_args_contain_option,
};

/// Arrays at or above this many tasks get the missing-throttle warning (AP-G06).
const LARGE_ARRAY_TASKS: u64 = 100;
/// Time limits at or above this many seconds count as long runs (AP-C12).
const LONG_RUN_SECONDS: u64 = 24 * 60 * 60;
/// Time limits at or above this many seconds warrant stall monitoring (AP-F22).
const MONITORED_RUN_SECONDS: u64 = 8 * 60 * 60;
/// Library thread-pool variables beyond `OMP_NUM_THREADS`, which HPC012 checks.
const LIBRARY_THREAD_VARIABLES: &[&str] = &[
    "MKL_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "NUMEXPR_NUM_THREADS",
    "BLIS_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS",
];
/// Search-path variables that an environment map replaces instead of extending.
const SEARCH_PATH_VARIABLES: &[&str] = &[
    "PATH",
    "LD_LIBRARY_PATH",
    "LIBRARY_PATH",
    "PYTHONPATH",
    "CPATH",
    "MANPATH",
    "PKG_CONFIG_PATH",
];
const GPU_VISIBILITY_VARIABLES: &[&str] = &[
    "CUDA_VISIBLE_DEVICES",
    "ROCR_VISIBLE_DEVICES",
    "HIP_VISIBLE_DEVICES",
    "NVIDIA_VISIBLE_DEVICES",
];
/// Text (compared in lower case) that makes a multi-task command aware of its
/// place in the job: rank, Slurm and hpc-compose layout variables, MPI and
/// framework launchers, and runtimes whose workers join a scheduler.
const RANK_MARKERS: &[&str] = &[
    "rank",
    "slurm_",
    "hpc_compose_",
    "mpirun",
    "mpiexec",
    "mpi4py",
    "charmrun",
    "torchrun",
    "deepspeed",
    "accelerate",
    "horovod",
    "torch.distributed",
    "slurmmanager",
    "dask",
    "spark",
    "ray start",
];
/// Environment keys that fix a framework rendezvous point.
const RENDEZVOUS_VARIABLES: &[&str] = &["MASTER_ADDR", "MASTER_PORT", "TF_PORT", "TF_CONFIG"];
/// Text that gives a framework launcher a rendezvous point at run time.
const RENDEZVOUS_SOURCES: &[&str] = &[
    "HPC_COMPOSE_DIST_",
    "MASTER_ADDR",
    "rdzv",
    "master_addr",
    "master-addr",
    "hostfile",
    "SLURM_JOB_NODELIST",
    "SLURM_NODELIST",
    "scontrol",
];
/// Text in a command that assigns each rank its own GPU.
const PER_RANK_GPU_MARKERS: &[&str] = &[
    "LOCAL_RANK",
    "SLURM_LOCALID",
    "CUDA_VISIBLE_DEVICES",
    "ROCR_VISIBLE_DEVICES",
    "HIP_VISIBLE_DEVICES",
];
const ARRAY_VARIABLES: &[&str] = &[
    "SLURM_ARRAY_TASK_ID",
    "SLURM_ARRAY_JOB_ID",
    "SLURM_ARRAY_TASK_COUNT",
    "SLURM_ARRAY_TASK_MIN",
    "SLURM_ARRAY_TASK_MAX",
];

/// Runs every catalog-coded spec check.
pub(crate) fn check(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    time_limits(plan, findings);
    gpu_intent(plan, findings);
    memory_zero_without_exclusive(plan, findings);
    results_on_job_scoped_storage(plan, findings);
    shell_syntax_in_directives(plan, findings);
    arrays(plan, findings);
    unused_allocated_nodes(plan, findings);
    restart_contract(plan, findings);
    in_job_time_budgets(plan, findings);
    service_only_requests(plan, findings);
    inert_directive_lines(plan, findings);
    environment_variables(plan, findings);
    thread_counts(plan, findings);
    allocation_gpus_per_task(plan, findings);
    duplicated_launches(plan, findings);
    distributed_launches(plan, findings);
    gpu_task_mapping(plan, findings);
    concurrent_step_shares(plan, findings);
    raw::check(plan, findings);
    software::check(plan, findings);
    layout::check(plan, findings);
    shell::check(plan, findings);
}

fn warn(
    code: &str,
    message: String,
    service: Option<&str>,
    field: String,
    recommendation: &str,
) -> LintFinding {
    LintFinding::warning(
        code,
        message,
        service.map(str::to_string),
        Some(field),
        recommendation,
    )
}

fn seconds(value: Option<&str>) -> Option<u64> {
    value.and_then(|value| parse_slurm_time_limit(value).ok())
}

/// `MM:SS` reading of a two-field time value, which Slurm takes as minutes and
/// seconds even when hours were meant (`24:00` is 24 minutes).
fn minutes_seconds_reading(value: &str) -> Option<String> {
    let (minutes, seconds) = value.trim().split_once(':')?;
    if seconds.len() != 2 || seconds.contains(':') {
        return None;
    }
    let minutes = minutes.parse::<u64>().ok()?;
    let seconds = seconds.parse::<u64>().ok()?;
    (seconds < 60).then(|| format!("{:02}:{:02}:{seconds:02}", minutes / 60, minutes % 60))
}

/// AP-C03 (no time limit) and AP-C06 (`24:00` read as 24 minutes).
fn time_limits(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    match plan.slurm.time.as_deref() {
        None => findings.push(warn(
            "AP-C03",
            "x-slurm.time is not set, so the partition's default time limit applies".to_string(),
            None,
            "x-slurm.time".to_string(),
            "Set x-slurm.time to the expected runtime plus a margin, within the partition limit.",
        )),
        Some(time) => {
            if let Some(reading) = minutes_seconds_reading(time) {
                findings.push(warn(
                    "AP-C06",
                    format!("x-slurm.time='{time}' means minutes:seconds to Slurm ({reading})"),
                    None,
                    "x-slurm.time".to_string(),
                    "Write HH:MM:SS (for example 24:00:00) if hours were meant.",
                ));
            }
        }
    }
    for service in &plan.ordered_services {
        if let Some(limit) = service.slurm.time_limit.as_deref()
            && let Some(reading) = minutes_seconds_reading(limit)
        {
            findings.push(warn(
                "AP-C06",
                format!(
                    "service '{}' time_limit='{limit}' means minutes:seconds to Slurm ({reading})",
                    service.name
                ),
                Some(&service.name),
                format!("services.{}.x-slurm.time_limit", service.name),
                "Write HH:MM:SS if hours were meant.",
            ));
        }
    }
}

fn allocation_requests_gpus(slurm: &SlurmConfig) -> bool {
    slurm.gpus.unwrap_or(0) > 0
        || slurm.gpus_per_node.unwrap_or(0) > 0
        || slurm.gpus_per_task.unwrap_or(0) > 0
        || slurm.cpus_per_gpu.unwrap_or(0) > 0
        || slurm.mem_per_gpu.is_some()
        || slurm.gres.as_deref().is_some_and(gres_requests_gpu)
}

fn service_requests_gpus(slurm: &ServiceSlurmConfig) -> bool {
    slurm.gpus.unwrap_or(0) > 0
        || slurm.gpus_per_node.unwrap_or(0) > 0
        || slurm.gpus_per_task.unwrap_or(0) > 0
        || slurm.cpus_per_gpu.unwrap_or(0) > 0
        || slurm.mem_per_gpu.is_some()
        || slurm.gres.as_deref().is_some_and(gres_requests_gpu)
}

/// AP-B03 (GPU intent without a GPU request) and AP-H43 (GPUs requested but
/// passthrough disabled for Apptainer/Singularity).
fn gpu_intent(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let requested = allocation_requests_gpus(&plan.slurm)
        || plan
            .ordered_services
            .iter()
            .any(|service| service_requests_gpus(&service.slurm));
    let mut signals = Vec::new();
    if plan.runtime.gpu == RuntimeGpuPolicy::Nvidia {
        signals.push("runtime.gpu: nvidia");
    }
    if plan.slurm.metrics_enabled()
        && plan
            .slurm
            .metrics
            .as_ref()
            .is_some_and(|metrics| metrics.collectors.contains(&MetricsCollector::Gpu))
    {
        signals.push("the gpu metrics collector");
    }
    if plan
        .slurm
        .watchdog
        .as_ref()
        .is_some_and(|watchdog| watchdog.enabled != Some(false) && watchdog.gpu.is_some())
    {
        signals.push("the GPU watchdog");
    }
    if !requested && !signals.is_empty() {
        findings.push(warn(
            "AP-B03",
            format!(
                "{} imply GPU work, but neither the allocation nor any service requests GPUs",
                signals.join(" and ")
            ),
            None,
            "x-slurm.gpus".to_string(),
            "Request GPUs with x-slurm.gpus, gpus_per_node or a GPU gres, and per service where steps need them.",
        ));
    }
    if requested
        && plan.runtime.gpu == RuntimeGpuPolicy::None
        && matches!(
            plan.runtime.backend,
            RuntimeBackend::Apptainer | RuntimeBackend::Singularity
        )
    {
        findings.push(warn(
            "AP-H43",
            format!(
                "runtime.gpu: none disables GPU passthrough (--nv) for {}, so containers cannot use the requested GPUs",
                plan.runtime.backend.as_str()
            ),
            None,
            "runtime.gpu".to_string(),
            "Remove runtime.gpu: none; the default (auto) adds --nv when the job or service requests GPUs.",
        ));
    }
}

/// AP-B06: `mem: 0` asks for all memory of each node but the nodes stay shared.
fn memory_zero_without_exclusive(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let Some(mem) = plan.slurm.mem.as_deref() else {
        return;
    };
    if parse_slurm_memory_request_bytes(mem) == Some(0)
        && !submit_args_contain_option(&plan.slurm.submit_args, "--exclusive")
    {
        findings.push(warn(
            "AP-B06",
            format!("x-slurm.mem='{mem}' requests all memory of every node, but the nodes are not requested exclusively"),
            None,
            "x-slurm.mem".to_string(),
            "Request the memory the job needs, or add --exclusive to x-slurm.submit_args when the job should own whole nodes.",
        ));
    }
}

/// AP-I09: job-scoped storage is removed at the end without a copy-back.
fn results_on_job_scoped_storage(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    if !plan.slurm.stage_out.is_empty() {
        return;
    }
    if let Some(scratch) = &plan.slurm.scratch
        && matches!(
            scratch.cleanup,
            ScratchCleanupPolicy::Always | ScratchCleanupPolicy::OnSuccess
        )
    {
        findings.push(warn(
            "AP-I09",
            "x-slurm.scratch is removed when the job ends, but no x-slurm.stage_out copies results back".to_string(),
            None,
            "x-slurm.scratch.cleanup".to_string(),
            "Add x-slurm.stage_out entries for the results, or set cleanup: never if the scratch holds only temporary files.",
        ));
    }
    if plan
        .slurm
        .burst_buffer
        .as_ref()
        .is_some_and(|buffer| !buffer.directives.is_empty())
    {
        findings.push(warn(
            "AP-I09",
            "burst-buffer storage lasts only as long as the job, but no x-slurm.stage_out copies results back".to_string(),
            None,
            "x-slurm.burst_buffer.directives".to_string(),
            "Copy results to persistent storage with x-slurm.stage_out (or the burst buffer's own stage-out directives).",
        ));
    }
}

fn shell_syntax(value: &str, path: bool) -> Option<&'static str> {
    if value.contains('`') || value.contains("$(") {
        Some("a command substitution")
    } else if value.contains('$') {
        Some("a shell variable")
    } else if path && value.starts_with('~') {
        Some("a leading ~")
    } else {
        None
    }
}

/// AP-A04: shell syntax left in an `#SBATCH` value, which sbatch never expands.
fn shell_syntax_in_directives(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let slurm = &plan.slurm;
    let mut values = vec![("name", Some(plan.name.as_str()), false)];
    for (field, value, path) in [
        ("x-slurm.partition", &slurm.partition, false),
        ("x-slurm.account", &slurm.account, false),
        ("x-slurm.qos", &slurm.qos, false),
        ("x-slurm.reservation", &slurm.reservation, false),
        ("x-slurm.licenses", &slurm.licenses, false),
        ("x-slurm.constraint", &slurm.constraint, false),
        ("x-slurm.mem", &slurm.mem, false),
        ("x-slurm.gres", &slurm.gres, false),
        ("x-slurm.mem_per_gpu", &slurm.mem_per_gpu, false),
        ("x-slurm.gpu_bind", &slurm.gpu_bind, false),
        ("x-slurm.mem_bind", &slurm.mem_bind, false),
        ("x-slurm.distribution", &slurm.distribution, false),
        ("x-slurm.hint", &slurm.hint, false),
        ("x-slurm.output", &slurm.output, true),
        ("x-slurm.error", &slurm.error, true),
        ("x-slurm.chdir", &slurm.chdir, true),
    ] {
        values.push((field, value.as_deref(), path));
    }
    let submit_fields = (0..slurm.submit_args.len())
        .map(|index| format!("x-slurm.submit_args[{index}]"))
        .collect::<Vec<_>>();
    let submit = submit_fields
        .iter()
        .zip(&slurm.submit_args)
        .map(|(field, value)| (field.as_str(), Some(value.as_str()), false));
    for (field, value, path) in values.into_iter().chain(submit) {
        let Some(value) = value else { continue };
        if let Some(syntax) = shell_syntax(value, path) {
            findings.push(warn(
                "AP-A04",
                format!("{field}='{value}' contains {syntax}, which sbatch does not expand in an #SBATCH line"),
                None,
                field.to_string(),
                "Compute the value before submission (${VAR} interpolation in the spec), or use Slurm filename patterns such as %u, %x and %j in output, error and chdir.",
            ));
        }
    }
}

/// Number of tasks in an `x-slurm.array` index list (without its `%N` part).
fn array_task_count(spec: &str) -> Option<u64> {
    spec.split(',').try_fold(0_u64, |total, item| {
        let (range, step) = item.split_once(':').unwrap_or((item, "1"));
        let step = step.trim().parse::<u64>().ok().filter(|step| *step > 0)?;
        let count = match range.split_once('-') {
            Some((first, last)) => {
                let first = first.trim().parse::<u64>().ok()?;
                let last = last.trim().parse::<u64>().ok()?;
                (last.checked_sub(first)? / step) + 1
            }
            None => {
                range.trim().parse::<u64>().ok()?;
                1
            }
        };
        total.checked_add(count)
    })
}

fn plan_mentions(plan: &RuntimePlan, names: &[&str]) -> bool {
    let mentions = |text: &str| names.iter().any(|name| text.contains(name));
    plan.slurm.setup.iter().any(|line| mentions(line))
        || plan
            .slurm
            .software_env
            .env
            .values()
            .any(|value| mentions(value))
        || plan.ordered_services.iter().any(|service| {
            let execution = match &service.execution {
                ExecutionSpec::Exec(argv) => argv.iter().any(|arg| mentions(arg)),
                ExecutionSpec::Shell(script) => mentions(script),
                ExecutionSpec::ImageDefault => false,
            };
            execution
                || service.environment.iter().any(|(_, value)| mentions(value))
                || service
                    .slurm
                    .software_env
                    .env
                    .values()
                    .any(|value| mentions(value))
        })
}

/// AP-G06 (no `%N` throttle), AP-G08 (log names without `%a`) and AP-G05
/// (the task index is never read).
fn arrays(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let Some(array) = plan.slurm.array.as_deref() else {
        return;
    };
    let (indices, throttle) = array
        .split_once('%')
        .map_or((array, None), |(indices, limit)| (indices, Some(limit)));
    if throttle.is_none()
        && let Some(count) = array_task_count(indices).filter(|count| *count >= LARGE_ARRAY_TASKS)
    {
        findings.push(warn(
            "AP-G06",
            format!("x-slurm.array has {count} tasks and no %N limit on how many run at once"),
            None,
            "x-slurm.array".to_string(),
            "Append a concurrency limit sized to the shared resource or site guidance, for example \"1-500%50\".",
        ));
    }
    for (field, pattern) in [
        ("x-slurm.output", &plan.slurm.output),
        ("x-slurm.error", &plan.slurm.error),
    ] {
        if let Some(pattern) = pattern.as_deref()
            && !pattern.contains("%a")
        {
            findings.push(warn(
                "AP-G08",
                format!("{field}='{pattern}' has no %a, so the logs of array tasks are not told apart by index"),
                None,
                field.to_string(),
                "Name array logs with %A_%a, for example logs/%x_%A_%a.out.",
            ));
        }
    }
    if !plan_mentions(plan, ARRAY_VARIABLES) {
        findings.push(warn(
            "AP-G05",
            "x-slurm.array is set, but no command, script, environment value or setup line reads SLURM_ARRAY_TASK_ID".to_string(),
            None,
            "x-slurm.array".to_string(),
            "Select each task's input from SLURM_ARRAY_TASK_ID, read at run time in a string-form command or script or in the program (exec-form arguments and environment values are not expanded in the job).",
        ));
    }
}

/// AP-D01: allocated nodes that no service is placed on. Works on index
/// ranges so allocations with very large node counts stay cheap.
fn unused_allocated_nodes(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let nodes = plan.slurm.allocation_nodes();
    if nodes <= 1 || plan.ordered_services.is_empty() {
        return;
    }
    let mut placed = BTreeSet::new();
    // Indices every distributed service excludes; `None` while no
    // distributed service covers the allocation.
    let mut not_distributed: Option<BTreeSet<u32>> = None;
    for service in &plan.ordered_services {
        let placement = &service.placement;
        match placement.mode {
            ServicePlacementMode::PrimaryNode => {
                placed.insert(0);
            }
            ServicePlacementMode::Partitioned => {
                placed.extend(placement.node_indices.iter().flatten().copied());
            }
            ServicePlacementMode::Distributed => {
                let excluded = placement
                    .exclude_indices
                    .iter()
                    .copied()
                    .collect::<BTreeSet<_>>();
                not_distributed = Some(match not_distributed {
                    None => excluded,
                    Some(previous) => previous.intersection(&excluded).copied().collect(),
                });
            }
        }
    }
    let idle = match not_distributed {
        Some(excluded) => index_ranges(
            excluded
                .into_iter()
                .filter(|index| *index < nodes && !placed.contains(index)),
        ),
        None => {
            let mut gaps = Vec::new();
            let mut next = 0;
            for index in placed.range(..nodes) {
                if *index > next {
                    gaps.push((next, index - 1));
                }
                next = index + 1;
            }
            if next < nodes {
                gaps.push((next, nodes - 1));
            }
            gaps
        }
    };
    if !idle.is_empty() {
        let idle = idle
            .iter()
            .map(|(start, end)| {
                if start == end {
                    start.to_string()
                } else {
                    format!("{start}-{end}")
                }
            })
            .collect::<Vec<_>>();
        findings.push(warn(
            "AP-D01",
            format!(
                "the allocation requests {nodes} nodes, but no service runs on node index {}",
                idle.join(", ")
            ),
            None,
            "x-slurm.nodes".to_string(),
            "Reduce x-slurm.nodes, or place services on the idle nodes (placement, or distributed services).",
        ));
    }
}

/// Groups ascending indices into inclusive ranges of consecutive values.
fn index_ranges(indices: impl IntoIterator<Item = u32>) -> Vec<(u32, u32)> {
    let mut ranges: Vec<(u32, u32)> = Vec::new();
    for index in indices {
        match ranges.last_mut() {
            Some((_, end)) if end.checked_add(1) == Some(index) => *end = index,
            _ => ranges.push((index, index)),
        }
    }
    ranges
}

/// AP-C15 (requeue without resume), AP-F08 (no pre-timeout signal, or one at
/// or beyond the limit), AP-F09 (a signal with no declared checkpoint),
/// AP-F22 (long run without monitoring) and AP-C12 (long run without a
/// checkpoint location).
fn restart_contract(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let slurm = &plan.slurm;
    let time = seconds(slurm.time.as_deref());
    if slurm.requeue == Some(true) && slurm.resume.is_none() {
        findings.push(warn(
            "AP-C15",
            "x-slurm.requeue is enabled without x-slurm.resume, so a requeued attempt starts from scratch".to_string(),
            None,
            "x-slurm.requeue".to_string(),
            "Declare x-slurm.resume (with x-slurm.signal) so attempts continue from a checkpoint, or disable requeue for a job that is not restart-safe.",
        ));
    }
    if slurm.resume.is_some() && slurm.signal.is_none() {
        findings.push(warn(
            "AP-F08",
            "x-slurm.resume declares a checkpoint location, but no x-slurm.signal warns the job before its time limit".to_string(),
            None,
            "x-slurm.signal".to_string(),
            "Set x-slurm.signal (for example USR1 with at_seconds longer than a checkpoint write) and checkpoint when it arrives.",
        ));
    }
    if let (Some(signal), Some(time)) = (&slurm.signal, time.filter(|time| *time > 0))
        && signal.at_seconds >= time
    {
        findings.push(warn(
            "AP-F08",
            format!(
                "x-slurm.signal.at_seconds={} is not shorter than x-slurm.time ({time} s), so the warning comes as the job starts",
                signal.at_seconds
            ),
            None,
            "x-slurm.signal.at_seconds".to_string(),
            "Set at_seconds well below the time limit, leaving the run time the job needs.",
        ));
    }
    if let Some(signal) = &slurm.signal
        && slurm.resume.is_none()
    {
        findings.push(warn(
            "AP-F09",
            format!(
                "x-slurm.signal sends {} before the time limit, but no x-slurm.resume declares what the handler saves, so nothing shows the application handles it",
                signal.name.as_str()
            ),
            None,
            "x-slurm.signal".to_string(),
            "Run `hpc-compose test --preemption` to check that the service reacts to the signal, and declare x-slurm.resume for its checkpoint.",
        ));
    }
    let monitored = slurm.metrics_enabled()
        || slurm
            .watchdog
            .as_ref()
            .is_some_and(|watchdog| watchdog.enabled != Some(false));
    if !monitored && time.is_some_and(|time| time == 0 || time >= MONITORED_RUN_SECONDS) {
        findings.push(warn(
            "AP-F22",
            "x-slurm.time allows a run of 8 hours or more, but neither x-slurm.metrics nor x-slurm.watchdog watches it, so a stalled run holds the allocation unnoticed".to_string(),
            None,
            "x-slurm.metrics".to_string(),
            "Enable x-slurm.metrics (and x-slurm.watchdog for idle GPUs or log silence) for long runs.",
        ));
    }
    if slurm.resume.is_none() && time.is_some_and(|time| time == 0 || time >= LONG_RUN_SECONDS) {
        let length = match time {
            Some(0) => "unlimited".to_string(),
            Some(time) => format!("{} h", time / 3600),
            None => unreachable!("checked above"),
        };
        findings.push(warn(
            "AP-C12",
            format!("x-slurm.time is {length}, but the job declares no checkpoint location (x-slurm.resume)"),
            None,
            "x-slurm.time".to_string(),
            "Checkpoint long runs and declare x-slurm.resume with x-slurm.signal and requeue, or split the run into shorter chained jobs.",
        ));
    }
}

/// AP-C07: in-job time budgets longer than the allocation leaves.
fn in_job_time_budgets(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let Some(time) = seconds(plan.slurm.time.as_deref()).filter(|time| *time > 0) else {
        return;
    };
    let lead = plan
        .slurm
        .signal
        .as_ref()
        .map_or(0, |signal| signal.at_seconds);
    let usable = time.saturating_sub(lead);
    for service in &plan.ordered_services {
        let limit = seconds(service.slurm.time_limit.as_deref());
        let assertion = service
            .assertions
            .as_ref()
            .and_then(|assertions| assertions.max_duration_seconds);
        let Some((budget, field)) = [
            (limit, "x-slurm.time_limit"),
            (assertion, "assert.max_duration_seconds"),
        ]
        .into_iter()
        .filter_map(|(value, field)| value.map(|value| (value, field)))
        .max_by_key(|(value, _)| *value) else {
            continue;
        };
        if budget > usable {
            let lead_note = if lead > 0 {
                format!(" minus the {lead} s signal lead")
            } else {
                String::new()
            };
            findings.push(warn(
                "AP-C07",
                format!(
                    "service '{}' allows {budget} s ({field}), more than the {usable} s that x-slurm.time{lead_note} leaves",
                    service.name
                ),
                Some(&service.name),
                format!("services.{}.{field}", service.name),
                "Keep in-job budgets within x-slurm.time minus signal.at_seconds, or raise x-slurm.time.",
            ));
        }
    }
}

fn tasks_per_node(nodes: u32, ntasks: Option<u32>, ntasks_per_node: Option<u32>) -> u32 {
    ntasks_per_node
        .or_else(|| ntasks.map(|tasks| tasks.div_ceil(nodes.max(1))))
        .unwrap_or(1)
}

/// AP-A12: a service requests GPUs or CPUs per node that the allocation
/// header does not, so its step cannot get them.
fn service_only_requests(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let slurm = &plan.slurm;
    let allocation_gpus = allocation_requests_gpus(slurm);
    let exclusive = submit_args_contain_option(&slurm.submit_args, "--exclusive");
    let allocation_nodes = slurm.allocation_nodes();
    let allocation_cpus_per_node =
        tasks_per_node(allocation_nodes, slurm.ntasks, slurm.ntasks_per_node)
            .saturating_mul(slurm.cpus_per_task.unwrap_or(1));
    for service in &plan.ordered_services {
        if service_requests_gpus(&service.slurm) && !allocation_gpus {
            findings.push(warn(
                "AP-A12",
                format!(
                    "service '{}' requests GPUs, but the allocation requests none, so its step cannot get them",
                    service.name
                ),
                Some(&service.name),
                format!("services.{}.x-slurm", service.name),
                "Request the GPUs at the top level as well (x-slurm.gpus, gpus_per_node or a GPU gres).",
            ));
        }
        let Some(cpus_per_task) = service.slurm.cpus_per_task.filter(|cpus| *cpus > 1) else {
            continue;
        };
        if exclusive || slurm.cpus_per_task.is_some() || slurm.cpus_per_gpu.is_some() {
            continue;
        }
        let placement = &service.placement;
        let service_cpus_per_node =
            tasks_per_node(placement.nodes, placement.ntasks, placement.ntasks_per_node)
                .saturating_mul(cpus_per_task);
        if service_cpus_per_node > allocation_cpus_per_node {
            findings.push(warn(
                "AP-A12",
                format!(
                    "service '{}' needs {service_cpus_per_node} CPUs per node, but the allocation requests only {allocation_cpus_per_node}",
                    service.name
                ),
                Some(&service.name),
                format!("services.{}.x-slurm.cpus_per_task", service.name),
                "Set x-slurm.cpus_per_task (or a task layout covering the step) at the top level as well.",
            ));
        }
    }
}

fn directive_line(text: &str) -> Option<(&'static str, String)> {
    text.lines().find_map(|line| {
        let trimmed = line.trim_start();
        let body = trimmed.strip_prefix('#')?;
        if body.starts_with('!') {
            return None;
        }
        let word = body
            .trim_start_matches('#')
            .trim_start()
            .split(|ch: char| ch.is_whitespace())
            .next()
            .unwrap_or("");
        if word.eq_ignore_ascii_case("SBATCH") {
            Some(("AP-A01", trimmed.to_string()))
        } else if word.eq_ignore_ascii_case("PBS")
            || word.eq_ignore_ascii_case("BSUB")
            || body.starts_with("$ ")
            || body.starts_with("@ ")
        {
            Some(("AP-A09", trimmed.to_string()))
        } else {
            None
        }
    })
}

/// AP-A01 (`#SBATCH` lines after the header) and AP-A09 (foreign scheduler
/// directives) in setup lines and service scripts, where no scheduler reads them.
fn inert_directive_lines(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let mut texts = plan
        .slurm
        .setup
        .iter()
        .enumerate()
        .map(|(index, line)| (None, format!("x-slurm.setup[{index}]"), line.as_str()))
        .collect::<Vec<_>>();
    for service in &plan.ordered_services {
        if let ExecutionSpec::Shell(script) = &service.execution {
            texts.push((
                Some(service.name.as_str()),
                format!("services.{}.command", service.name),
                script.as_str(),
            ));
        }
    }
    for (service, field, text) in texts {
        if let Some((code, line)) = directive_line(text) {
            findings.push(warn(
                code,
                format!(
                    "{field} contains the directive line '{line}', which no scheduler reads there"
                ),
                service,
                field,
                "Express the request with typed x-slurm fields or x-slurm.submit_args.",
            ));
        }
    }
}

fn is_device_list(value: &str) -> bool {
    !value.is_empty()
        && value
            .split(',')
            .all(|part| !part.is_empty() && part.chars().all(|ch| ch.is_ascii_digit()))
}

/// Table-driven environment rules: SLURM_*/SRUN_*/SBATCH_* step overrides
/// (AP-A11), literal GPU lists (AP-E22), HIP without ROCR masking (AP-E24),
/// replaced search paths (AP-H09), process-wide preloads (AP-H53), SSH
/// bootstraps (AP-D07) and fixed MPS directories (AP-E28).
fn environment_variables(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for service in &plan.ordered_services {
        let entries = service
            .environment
            .iter()
            .map(|(key, value)| ("environment", key.as_str(), value.as_str()))
            .chain(
                service
                    .slurm
                    .software_env
                    .env
                    .iter()
                    .map(|(key, value)| ("x-env.env", key.as_str(), value.as_str())),
            )
            .collect::<Vec<_>>();
        let has = |name: &str| entries.iter().any(|(_, key, _)| *key == name);
        for (source, key, value) in &entries {
            let field = format!("services.{}.{source}.{key}", service.name);
            let mut rules = Vec::new();
            if key.starts_with("SLURM_") || key.starts_with("SRUN_") || key.starts_with("SBATCH_") {
                rules.push((
                    "AP-A11",
                    format!(
                        "{key} reaches srun, where it sets a Slurm option for the step that the spec does not show"
                    ),
                    "Use the typed x-slurm fields for step options; keep the variable only if the override is intended.",
                ));
            }
            if GPU_VISIBILITY_VARIABLES.contains(key)
                && (is_device_list(value) || value.contains("SLURM_JOB_GPUS"))
            {
                rules.push((
                    "AP-E22",
                    format!(
                        "{key}='{value}' fixes device indices instead of using the GPUs Slurm assigns to the step"
                    ),
                    "Leave GPU visibility to Slurm (gpus_per_task or gpu_bind); select devices from SLURM_LOCALID inside the command if needed.",
                ));
            }
            if *key == "HIP_VISIBLE_DEVICES" && !has("ROCR_VISIBLE_DEVICES") {
                rules.push((
                    "AP-E24",
                    "HIP_VISIBLE_DEVICES masks AMD GPUs only for HIP, not for the ROCm runtime"
                        .to_string(),
                    "Use ROCR_VISIBLE_DEVICES for GPU masking on AMD GPUs.",
                ));
            }
            if SEARCH_PATH_VARIABLES.contains(key) {
                rules.push((
                    "AP-H09",
                    format!(
                        "{key} replaces the runtime search path instead of extending it (${{{key}}} would expand on the submission host)"
                    ),
                    "Extend search paths in the image, a module or Spack view, or with an export in the service script.",
                ));
            }
            if matches!(*key, "LD_PRELOAD" | "LD_AUDIT") {
                rules.push((
                    "AP-H53",
                    format!("{key} preloads a library into every process of the step"),
                    "Preload only for the target program, for example in a wrapper script that execs it.",
                ));
            }
            if (matches!(*key, "HYDRA_BOOTSTRAP" | "I_MPI_HYDRA_BOOTSTRAP")
                && matches!(value.to_ascii_lowercase().as_str(), "ssh" | "rsh"))
                || *key == "OMPI_MCA_plm_rsh_agent"
            {
                rules.push((
                    "AP-D07",
                    format!(
                        "{key}={value} makes the MPI launcher start remote ranks over SSH instead of through Slurm"
                    ),
                    "Launch ranks with srun (x-slurm.mpi) or an mpirun that bootstraps through Slurm.",
                ));
            }
            if matches!(*key, "CUDA_MPS_PIPE_DIRECTORY" | "CUDA_MPS_LOG_DIRECTORY") {
                rules.push((
                    "AP-E28",
                    format!("{key} is a fixed path that every job on the node shares"),
                    "Start MPS with a per-job directory (for example under the job's scratch) inside the service command.",
                ));
            }
            for (code, message, recommendation) in rules {
                findings.push(warn(
                    code,
                    format!("service '{}': {message}", service.name),
                    Some(&service.name),
                    field.clone(),
                    recommendation,
                ));
            }
        }
    }
}

/// AP-D27 for library thread pools above an explicit cpus_per_task (HPC012
/// covers OMP_NUM_THREADS) and AP-D29 for thread counts with no CPUs per task.
fn thread_counts(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for service in &plan.ordered_services {
        // The value that wins in the launch environment, not every layer's.
        let env = LaunchEnvironment::for_service(service, &plan.slurm.software_env, None);
        let threads = std::iter::once("OMP_NUM_THREADS")
            .chain(LIBRARY_THREAD_VARIABLES.iter().copied())
            .filter_map(|key| {
                env.value(key)
                    .and_then(|value| value.trim().parse::<u32>().ok())
                    .map(|count| (key, count))
            })
            .collect::<Vec<_>>();
        let explicit = service.slurm.cpus_per_task;
        for (key, count) in &threads {
            if LIBRARY_THREAD_VARIABLES.contains(key)
                && let Some(cpus) = explicit
                && *count > cpus
            {
                findings.push(warn(
                    "AP-D27",
                    format!(
                        "service '{}' sets {key}={count}, more threads than its cpus_per_task={cpus}",
                        service.name
                    ),
                    Some(&service.name),
                    format!("services.{}.environment.{key}", service.name),
                    "Derive thread counts from the CPUs per task, or raise cpus_per_task if the threads are intended.",
                ));
            }
        }
        let inherited = plan.slurm.cpus_per_task.is_some() || service.slurm.cpus_per_gpu.is_some();
        if explicit.is_none()
            && !inherited
            && let Some((key, count)) = threads.iter().find(|(_, count)| *count > 1)
        {
            findings.push(warn(
                "AP-D29",
                format!(
                    "service '{}' sets {key}={count}, but requests no cpus_per_task, so each task keeps one CPU",
                    service.name
                ),
                Some(&service.name),
                format!("services.{}.x-slurm.cpus_per_task", service.name),
                "Set services.<name>.x-slurm.cpus_per_task to the thread count.",
            ));
        }
    }
}

fn execution_text(service: &RuntimeService) -> Option<String> {
    match &service.execution {
        ExecutionSpec::Exec(argv) => Some(argv.join(" ")),
        ExecutionSpec::Shell(script) => Some(script.clone()),
        ExecutionSpec::ImageDefault => None,
    }
}

/// Tasks the step starts in total and at most on one node, as rendered:
/// `--ntasks` when the plan sets it, otherwise tasks per node on every node.
fn step_tasks(placement: &ServicePlacement) -> (u32, u32) {
    let nodes = placement.nodes.max(1);
    let total = placement
        .ntasks
        .unwrap_or_else(|| placement.ntasks_per_node.unwrap_or(1).saturating_mul(nodes));
    let per_node = placement
        .ntasks_per_node
        .unwrap_or_else(|| total.div_ceil(nodes));
    (total, per_node)
}

/// GPUs a service's own request gives its step on each node, when the
/// request names a count.
fn step_gpus_per_node(slurm: &ServiceSlurmConfig, placement: &ServicePlacement) -> Option<u32> {
    let nodes = placement.nodes.max(1);
    slurm
        .gpus_per_node
        .or_else(|| slurm.gres.as_deref().and_then(gres_gpu_count))
        .or_else(|| slurm.gpus.map(|gpus| gpus.div_ceil(nodes)))
        .or_else(|| {
            slurm
                .gpus_per_task
                .map(|gpus| gpus.saturating_mul(step_tasks(placement).1))
        })
}

fn service_env(service: &RuntimeService) -> impl Iterator<Item = (&str, &str)> {
    service
        .environment
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .chain(
            service
                .slurm
                .software_env
                .env
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
}

/// AP-E21: `gpus_per_task` at allocation scope with no task count to apply
/// it to (sbatch(1) requires one), so Slurm sizes the request for one task
/// per node.
fn allocation_gpus_per_task(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let slurm = &plan.slurm;
    if slurm.gpus_per_task.is_some()
        && slurm.ntasks.is_none()
        && slurm.ntasks_per_node.is_none()
        && slurm.gpus.is_none()
    {
        findings.push(warn(
            "AP-E21",
            "x-slurm.gpus_per_task is set without x-slurm.ntasks, ntasks_per_node or gpus, so the allocation holds GPUs for one task per node".to_string(),
            None,
            "x-slurm.gpus_per_task".to_string(),
            "Set x-slurm.ntasks (or ntasks_per_node) to the number of GPU tasks, or request the total with x-slurm.gpus.",
        ));
    }
}

/// AP-D13 (a step inherits the allocation's task count) and AP-D35 (several
/// tasks for a program that shows no sign of coordinating them). An MPI
/// program in the same position is AP-D04, so the advice names x-slurm.mpi.
fn duplicated_launches(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for service in &plan.ordered_services {
        if service.slurm.mpi.is_some() {
            continue;
        }
        let Some(text) = execution_text(service) else {
            continue;
        };
        let (total, _) = step_tasks(&service.placement);
        let lower = text.to_ascii_lowercase();
        if total <= 1 || RANK_MARKERS.iter().any(|marker| lower.contains(marker)) {
            continue;
        }
        let inherited = service.slurm.ntasks.is_none()
            && service.slurm.ntasks_per_node.is_none()
            && (plan.slurm.ntasks.is_some() || plan.slurm.ntasks_per_node.is_some());
        let (code, message, recommendation) = if inherited {
            (
                "AP-D13",
                format!(
                    "service '{}' inherits the allocation's task layout and starts {total} tasks, but its command shows no MPI, launcher or rank variable, so {total} copies of it run",
                    service.name
                ),
                "Give the service its own x-slurm.ntasks (1 for a serial program or helper), or declare x-slurm.mpi if it is an MPI program.",
            )
        } else {
            (
                "AP-D35",
                format!(
                    "service '{}' starts {total} tasks, but its command shows no MPI, launcher or rank variable, so each task runs the same program independently",
                    service.name
                ),
                "Use one task with cpus_per_task for a threaded or serial program, declare x-slurm.mpi for an MPI program, or read SLURM_PROCID when independent copies are intended.",
            )
        };
        findings.push(warn(
            code,
            message,
            Some(&service.name),
            format!("services.{}.x-slurm.ntasks", service.name),
            recommendation,
        ));
    }
}

/// AP-D47 (a framework launcher started in several tasks per node) and
/// AP-D46 (a multi-node framework job with a fixed rendezvous point, or none).
fn distributed_launches(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for service in &plan.ordered_services {
        let text = execution_text(service);
        let launcher = text.as_deref().and_then(framework_launcher);
        let (_, per_node) = step_tasks(&service.placement);
        if let Some(launcher) = launcher
            && per_node > 1
        {
            findings.push(warn(
                "AP-D47",
                format!(
                    "service '{}' starts {launcher} in {per_node} tasks per node, and each of them spawns its own workers",
                    service.name
                ),
                Some(&service.name),
                format!("services.{}.x-slurm.ntasks_per_node", service.name),
                "Run the launcher once per node (ntasks_per_node: 1) and let it start the workers, or start one task per GPU with srun and drop the launcher.",
            ));
        }
        if service.placement.nodes <= 1 {
            continue;
        }
        let fixed = service_env(service)
            .filter(|(key, _)| RENDEZVOUS_VARIABLES.contains(key) || key.ends_with("RDZV_ENDPOINT"))
            .map(|(key, _)| key)
            .collect::<Vec<_>>();
        for key in &fixed {
            findings.push(warn(
                "AP-D46",
                format!(
                    "multi-node service '{}' fixes {key} in its environment instead of deriving it from the allocation",
                    service.name
                ),
                Some(&service.name),
                format!("services.{}.environment.{key}", service.name),
                "Derive the rendezvous point at run time from HPC_COMPOSE_DIST_MASTER_ADDR/PORT or HPC_COMPOSE_DIST_RDZV_ENDPOINT in the service command.",
            ));
        }
        if let (Some(launcher), Some(text)) = (launcher, text.as_deref())
            && fixed.is_empty()
            && !RENDEZVOUS_SOURCES
                .iter()
                .any(|source| text.contains(source))
        {
            findings.push(warn(
                "AP-D46",
                format!(
                    "multi-node service '{}' runs {launcher} without a rendezvous address, so the nodes do not join one job",
                    service.name
                ),
                Some(&service.name),
                format!("services.{}.command", service.name),
                "Pass the generated rendezvous to the launcher, for example --rdzv-endpoint=$HPC_COMPOSE_DIST_RDZV_ENDPOINT in a string-form command.",
            ));
        }
    }
}

/// AP-B32 (fewer CPU cores than GPUs), AP-E26 (more GPU ranks than GPUs, no
/// MPS), AP-D36 (fewer ranks than GPUs) and AP-E18 (one rank per GPU but no
/// per-rank assignment). Only steps with their own GPU request count;
/// a step that inherits the job's GPUs may not use them.
fn gpu_task_mapping(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let allocation_cpus = plan.slurm.cpus_per_task.is_some() || plan.slurm.cpus_per_gpu.is_some();
    for service in &plan.ordered_services {
        let slurm = &service.slurm;
        if !service_requests_gpus(slurm) {
            continue;
        }
        let Some(gpus) = step_gpus_per_node(slurm, &service.placement).filter(|gpus| *gpus > 0)
        else {
            continue;
        };
        let (_, tasks) = step_tasks(&service.placement);
        // Without a CPU request each task gets one core (--exact); fewer
        // cores than GPUs is the case that holds on any site.
        if tasks < gpus
            && slurm.cpus_per_task.is_none()
            && slurm.cpus_per_gpu.is_none()
            && !allocation_cpus
        {
            findings.push(warn(
                "AP-B32",
                format!(
                    "service '{}' requests {gpus} GPUs per node but no CPUs per task, so its {tasks} task(s) per node get {tasks} CPU core(s) to feed them",
                    service.name
                ),
                Some(&service.name),
                format!("services.{}.x-slurm.cpus_per_task", service.name),
                "Set cpus_per_task (or cpus_per_gpu) to the cores the GPU work needs, for example the launcher's workers and their data loaders.",
            ));
        }
        if slurm.gpus_per_task.is_some() || tasks <= 1 {
            continue;
        }
        let text = execution_text(service).unwrap_or_default();
        let shared_gpu = [slurm.gres.as_deref(), plan.slurm.gres.as_deref()]
            .into_iter()
            .flatten()
            .any(|gres| gres.contains("mps") || gres.contains("shard"))
            || text.contains("nvidia-cuda-mps");
        let field = format!("services.{}.x-slurm.ntasks_per_node", service.name);
        if tasks > gpus {
            if !shared_gpu {
                findings.push(warn(
                    "AP-E26",
                    format!(
                        "service '{}' runs {tasks} tasks per node on {gpus} GPUs per node, so its ranks time-share GPUs without MPS",
                        service.name
                    ),
                    Some(&service.name),
                    field,
                    "Run one task per GPU (ntasks_per_node equal to the GPUs per node), or enable MPS when ranks are meant to share a GPU.",
                ));
            }
        } else if tasks < gpus {
            if framework_launcher(&text).is_none() {
                findings.push(warn(
                    "AP-D36",
                    format!(
                        "service '{}' runs {tasks} tasks per node on {gpus} GPUs per node, so a one-rank-per-GPU program leaves GPUs idle",
                        service.name
                    ),
                    Some(&service.name),
                    field,
                    "Match ntasks_per_node to the GPUs per node, or request only the GPUs the tasks drive.",
                ));
            }
        } else if slurm.gpu_bind.is_none()
            && framework_launcher(&text).is_none()
            && !PER_RANK_GPU_MARKERS
                .iter()
                .any(|marker| text.contains(marker))
        {
            findings.push(warn(
                "AP-E18",
                format!(
                    "service '{}' runs {tasks} tasks per node on {gpus} GPUs per node, but nothing assigns each rank its own GPU, so every rank sees all of them",
                    service.name
                ),
                Some(&service.name),
                format!("services.{}.x-slurm.gpus_per_task", service.name),
                "Set gpus_per_task: 1 (or gpu_bind), or select the device from SLURM_LOCALID in the command.",
            ));
        }
    }
}

/// Allocation node indices a placement can use: either an explicit set, or
/// every node except an excluded set.
enum NodeSet {
    Only(BTreeSet<u32>),
    AllExcept(BTreeSet<u32>),
}

fn node_set(placement: &ServicePlacement) -> NodeSet {
    match placement.mode {
        ServicePlacementMode::PrimaryNode => NodeSet::Only(BTreeSet::from([0])),
        ServicePlacementMode::Partitioned => {
            NodeSet::Only(placement.node_indices.iter().flatten().copied().collect())
        }
        ServicePlacementMode::Distributed => {
            NodeSet::AllExcept(placement.exclude_indices.iter().copied().collect())
        }
    }
}

fn share_a_node(left: &NodeSet, right: &NodeSet, nodes: u32) -> bool {
    match (left, right) {
        (NodeSet::Only(left), NodeSet::Only(right)) => !left.is_disjoint(right),
        (NodeSet::Only(only), NodeSet::AllExcept(excluded))
        | (NodeSet::AllExcept(excluded), NodeSet::Only(only)) => {
            only.iter().any(|index| !excluded.contains(index))
        }
        (NodeSet::AllExcept(left), NodeSet::AllExcept(right)) => {
            (left.union(right).count() as u64) < u64::from(nodes)
        }
    }
}

fn limits_step_memory(slurm: &ServiceSlurmConfig) -> bool {
    slurm.mem_per_gpu.is_some()
        || slurm.extra_srun_args.iter().any(|arg| {
            ["--mem", "--mem-per-cpu", "--mem-per-gpu"]
                .iter()
                .any(|flag| arg == flag || arg.starts_with(&format!("{flag}=")))
        })
}

/// Ordered pairs `(earlier, later)` of service indices that may run at the
/// same time on a shared node. Concurrency follows the static analysis: only
/// a successful-completion wait ends a service.
fn concurrent_pairs(plan: &RuntimePlan) -> Vec<(usize, usize)> {
    let services = &plan.ordered_services;
    let nodes = plan.slurm.allocation_nodes();
    let sets = services
        .iter()
        .map(|service| node_set(&service.placement))
        .collect::<Vec<_>>();
    let mut pairs = BTreeSet::new();
    let mut active = Vec::<usize>::new();
    for (index, service) in services.iter().enumerate() {
        active.retain(|&previous| {
            !service.depends_on.iter().any(|dependency| {
                dependency.condition == DependencyCondition::ServiceCompletedSuccessfully
                    && dependency.name == services[previous].name
            })
        });
        for &previous in &active {
            if share_a_node(&sets[previous], &sets[index], nodes) {
                pairs.insert((previous, index));
            }
        }
        active.push(index);
    }
    pairs.into_iter().collect()
}

/// AP-D24 (a step with no GPU request gets every GPU of the job, including
/// those a concurrent service requests) and AP-D23 (concurrent compute steps
/// share the job's per-node memory with no step limit).
fn concurrent_step_shares(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let services = &plan.ordered_services;
    let gpu_job = allocation_requests_gpus(&plan.slurm);
    let job_memory = plan
        .slurm
        .mem
        .as_deref()
        .filter(|mem| parse_slurm_memory_request_bytes(mem).is_some_and(|bytes| bytes > 0));
    // Parallel workers rather than helpers: several tasks or their own GPUs.
    let compute = |service: &RuntimeService| {
        step_tasks(&service.placement).0 > 1 || service_requests_gpus(&service.slurm)
    };
    let mut reported_gpu = BTreeSet::new();
    for (earlier, later) in concurrent_pairs(plan) {
        for (without, with) in [(earlier, later), (later, earlier)] {
            let (first, second) = (&services[without], &services[with]);
            if gpu_job
                && !service_requests_gpus(&first.slurm)
                && first.slurm.gres.is_none()
                && service_requests_gpus(&second.slurm)
                && reported_gpu.insert(without)
            {
                findings.push(warn(
                    "AP-D24",
                    format!(
                        "service '{}' requests no GPUs, so its step gets all of the job's GPUs, including those '{}' requests while both run",
                        first.name, second.name
                    ),
                    Some(&first.name),
                    format!("services.{}.x-slurm.gres", first.name),
                    "Set gres: none for a service that needs no GPU, or give it its own GPU request.",
                ));
            }
        }
        let (first, second) = (&services[earlier], &services[later]);
        if let Some(mem) = job_memory
            && compute(first)
            && compute(second)
            && !limits_step_memory(&first.slurm)
            && !limits_step_memory(&second.slurm)
        {
            findings.push(warn(
                "AP-D23",
                format!(
                    "services '{}' and '{}' run at the same time on shared nodes and both draw on x-slurm.mem={mem} per node, but neither step limits its own memory",
                    first.name, second.name
                ),
                Some(&second.name),
                format!("services.{}.x-slurm.extra_srun_args", second.name),
                "Give each concurrent step a memory share (--mem=<size> in extra_srun_args, or mem_per_gpu) so the shares fit x-slurm.mem.",
            ));
        }
    }
}

mod layout;
mod raw;
mod shell;
mod software;
#[cfg(test)]
mod tests;
