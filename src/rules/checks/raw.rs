//! Catalog-coded checks over the raw escape hatches (`x-slurm.submit_args`
//! and `services.*.x-slurm.extra_srun_args`), read through the same lexer that
//! validation uses, so option names are complete and values are separated.

use std::collections::BTreeSet;

use super::{allocation_requests_gpus, concurrent_pairs, service_requests_gpus, step_tasks, warn};
use crate::findings::LintFinding;
use crate::runtime_plan::RuntimePlan;
use crate::spec::{JobDependencyCondition, RawOption, ScratchScope, raw_options};

/// Slurm's default task accounting interval in seconds (`JobAcctGatherFrequency`).
const DEFAULT_ACCOUNTING_SECONDS: u64 = 30;
/// Memory-backed mount points; scratch there counts against job memory.
const MEMORY_BACKED_ROOTS: &[&str] = &["/dev/shm", "/run/shm"];

pub(super) fn check(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let submit = raw_options(&plan.slurm.submit_args, false);
    let has = |flags: &[&str]| {
        submit
            .iter()
            .any(|option| flags.contains(&option.flag.as_str()))
    };
    let field = |option: &RawOption| format!("x-slurm.submit_args[{}]", option.index);
    for option in &submit {
        let value = option.value.as_deref().unwrap_or("");
        match option.flag.as_str() {
            "--begin" | "-b" if is_clock_time(value) => findings.push(warn(
                "AP-A08",
                format!("--begin={value} is a clock time without a date, so the job starts at its next occurrence, today or tomorrow depending on when it is submitted"),
                None,
                field(option),
                "Give a full date and time (YYYY-MM-DDTHH:MM) or a relative time such as now+1hour.",
            )),
            "--export" => export_value(value, field(option), findings),
            "--switches" if !value.contains('@') => findings.push(warn(
                "AP-E34",
                format!("--switches={value} has no maximum wait, so the job can wait for a matching switch layout indefinitely (up to the site maximum)"),
                None,
                field(option),
                "Add a maximum wait (--switches=<count>@<time>) so the job starts on any layout after that time.",
            )),
            "--gres-flags" if value.contains("enforce-binding") => findings.push(warn(
                "AP-E34",
                "--gres-flags=enforce-binding lets the job start only where GPUs and CPUs share a socket, which can delay it".to_string(),
                None,
                field(option),
                "Keep enforce-binding only when the measured gain justifies the extra wait.",
            )),
            "--nodelist" | "-w" | "--exclude" | "-x" | "--nodefile" | "-F" => findings.push(warn(
                "AP-E35",
                format!("{} names hosts literally, which pins the job to (or away from) machines instead of describing the nodes it needs", option.flag),
                None,
                field(option),
                "Describe the needed nodes with x-slurm.constraint and the resource request, and leave faulty-node handling to the site.",
            )),
            "--time-min" if plan.slurm.signal.is_none() => findings.push(warn(
                "AP-C10",
                format!("--time-min={value} lets Slurm grant less than x-slurm.time, but no x-slurm.signal warns the job before the granted limit"),
                None,
                field(option),
                "Set x-slurm.signal so services can checkpoint before the granted limit, and make sure the work fits within the minimum time.",
            )),
            _ => {}
        }
    }
    if has(&["--mail-type"])
        && !has(&["--mail-user"])
        && plan
            .slurm
            .notify
            .as_ref()
            .and_then(|notify| notify.email.as_ref())
            .is_none()
    {
        findings.push(warn(
            "AP-A32",
            "x-slurm.submit_args requests mail with --mail-type but names no --mail-user, so mail goes to the Slurm account name, which is not always a deliverable address".to_string(),
            None,
            "x-slurm.submit_args".to_string(),
            "Use x-slurm.notify.email, which sets the recipient and the events together.",
        ));
    }
    if has(&["--overcommit", "-O"])
        && (plan.slurm.ntasks_per_node.is_some()
            || has(&["--ntasks-per-socket", "--ntasks-per-core"]))
    {
        findings.push(warn(
            "AP-D16",
            "--overcommit is combined with a per-node, per-socket or per-core task count, which it overrides".to_string(),
            None,
            "x-slurm.submit_args".to_string(),
            "Drop --overcommit when per-node task counts must hold; it does not let other jobs share the nodes (that is --oversubscribe).",
        ));
    }
    oversubscribe(plan, &submit, findings);
    accounting_interval(plan, &submit, findings);
    exclusive_small_job(plan, &submit, findings);
    after_job_failure_path(plan, &submit, findings);
    scratch_capacity(plan, &submit, findings);
    power_caps(plan, findings);
}

/// `HH:MM` or `HH:MM:SS`, which `--begin` reads as the next such time of day.
fn is_clock_time(value: &str) -> bool {
    let parts = value.split(':').collect::<Vec<_>>();
    (2..=3).contains(&parts.len())
        && parts
            .iter()
            .all(|part| (1..=2).contains(&part.len()) && part.chars().all(|ch| ch.is_ascii_digit()))
}

/// AP-A34: a variable list without `ALL` or `NONE` exports only those
/// variables to the job. (Generated steps get their environment back through
/// `SLURM_EXPORT_ENV=ALL`, which prevents AP-A33.)
fn export_value(value: &str, field: String, findings: &mut Vec<LintFinding>) {
    let first = value.split(',').next().unwrap_or("").trim();
    let full = ["ALL", "NONE", "NIL"]
        .iter()
        .any(|keyword| first.eq_ignore_ascii_case(keyword));
    if !full && !value.is_empty() {
        findings.push(warn(
            "AP-A34",
            format!("--export={value} lists variables without ALL or NONE, so only those variables (and SLURM_*) reach the job"),
            None,
            field,
            "Declare the variables in environment or x-env.env instead; if raw --export stays, start the list with ALL.",
        ));
    }
}

/// AP-E30: `--oversubscribe` lets the job share CPUs with other jobs.
fn oversubscribe(plan: &RuntimePlan, submit: &[RawOption], findings: &mut Vec<LintFinding>) {
    let mut sources = submit
        .iter()
        .map(|option| {
            (
                None,
                format!("x-slurm.submit_args[{}]", option.index),
                option,
            )
        })
        .collect::<Vec<_>>();
    let steps = plan
        .ordered_services
        .iter()
        .map(|service| (service, raw_options(&service.slurm.extra_srun_args, true)))
        .collect::<Vec<_>>();
    for (service, options) in &steps {
        sources.extend(options.iter().map(|option| {
            (
                Some(service.name.as_str()),
                format!(
                    "services.{}.x-slurm.extra_srun_args[{}]",
                    service.name, option.index
                ),
                option,
            )
        }));
    }
    for (service, field, option) in sources {
        if matches!(option.flag.as_str(), "--oversubscribe" | "-s") {
            findings.push(warn(
                "AP-E30",
                format!(
                    "{} lets the job share its CPUs with other jobs, so run times vary with their load",
                    option.flag
                ),
                service,
                field,
                "Omit --oversubscribe for work whose run time matters.",
            ));
        }
    }
}

/// AP-A41: a task accounting interval below Slurm's 30 s default.
fn accounting_interval(plan: &RuntimePlan, submit: &[RawOption], findings: &mut Vec<LintFinding>) {
    let mut sources = submit
        .iter()
        .map(|option| {
            (
                None,
                format!("x-slurm.submit_args[{}]", option.index),
                option.clone(),
            )
        })
        .collect::<Vec<_>>();
    for service in &plan.ordered_services {
        for option in raw_options(&service.slurm.extra_srun_args, true) {
            sources.push((
                Some(service.name.as_str()),
                format!(
                    "services.{}.x-slurm.extra_srun_args[{}]",
                    service.name, option.index
                ),
                option,
            ));
        }
    }
    for (service, field, option) in sources {
        if option.flag != "--acctg-freq" {
            continue;
        }
        let Some(value) = option.value.as_deref() else {
            continue;
        };
        let task = value
            .split(',')
            .find_map(|item| match item.split_once('=') {
                Some((kind, seconds)) if kind.trim() == "task" => {
                    seconds.trim().parse::<u64>().ok()
                }
                None => item.trim().parse::<u64>().ok(),
                Some(_) => None,
            });
        if let Some(seconds) =
            task.filter(|seconds| (1..DEFAULT_ACCOUNTING_SECONDS).contains(seconds))
        {
            findings.push(warn(
                "AP-A41",
                format!("--acctg-freq samples every task every {seconds} s, more often than Slurm's {DEFAULT_ACCOUNTING_SECONDS} s default, which adds overhead to every task"),
                service,
                field,
                "Keep the default interval, or a larger one.",
            ));
        }
    }
}

/// AP-B15: a whole node reserved for a one-node job that declares at most one CPU.
fn exclusive_small_job(plan: &RuntimePlan, submit: &[RawOption], findings: &mut Vec<LintFinding>) {
    let Some(option) = submit.iter().find(|option| option.flag == "--exclusive") else {
        return;
    };
    if !matches!(option.value.as_deref(), None | Some("1")) || plan.slurm.allocation_nodes() != 1 {
        return;
    }
    if allocation_requests_gpus(&plan.slurm)
        || plan
            .ordered_services
            .iter()
            .any(|service| service_requests_gpus(&service.slurm))
    {
        return;
    }
    let allocation = step_count(plan.slurm.ntasks, plan.slurm.ntasks_per_node)
        .saturating_mul(plan.slurm.cpus_per_task.unwrap_or(1));
    let services: u32 = plan
        .ordered_services
        .iter()
        .map(|service| {
            step_tasks(&service.placement)
                .0
                .saturating_mul(service.slurm.cpus_per_task.unwrap_or(1))
        })
        .sum();
    if allocation.max(services) <= 1 {
        findings.push(warn(
            "AP-B15",
            "--exclusive reserves a whole node for a one-node job that declares a single CPU".to_string(),
            None,
            format!("x-slurm.submit_args[{}]", option.index),
            "Omit --exclusive and request the CPUs and memory the job needs, unless it needs the whole node for measurements.",
        ));
    }
}

fn step_count(ntasks: Option<u32>, ntasks_per_node: Option<u32>) -> u32 {
    ntasks.or(ntasks_per_node).unwrap_or(1)
}

/// AP-G11: an `afterok` dependency leaves the job pending forever when the
/// predecessor fails, unless Slurm is told to cancel it.
fn after_job_failure_path(
    plan: &RuntimePlan,
    submit: &[RawOption],
    findings: &mut Vec<LintFinding>,
) {
    let Some(after_job) = &plan.slurm.after_job else {
        return;
    };
    if after_job.condition() != JobDependencyCondition::AfterOk {
        return;
    }
    let cancels = submit.iter().any(|option| {
        option.flag == "--kill-on-invalid-dep" && option.value.as_deref() != Some("no")
    });
    if !cancels {
        findings.push(warn(
            "AP-G11",
            format!(
                "x-slurm.after_job waits for job {} to succeed; if it fails, this job stays pending with DependencyNeverSatisfied",
                after_job.id()
            ),
            None,
            "x-slurm.after_job".to_string(),
            "Add --kill-on-invalid-dep=yes to x-slurm.submit_args, or use afterany for post-processing that should run regardless.",
        ));
    }
}

/// AP-I10: node-local scratch in memory without a memory request.
fn scratch_capacity(plan: &RuntimePlan, submit: &[RawOption], findings: &mut Vec<LintFinding>) {
    let Some(scratch) = &plan.slurm.scratch else {
        return;
    };
    if scratch.scope != ScratchScope::NodeLocal {
        return;
    }
    let in_memory = MEMORY_BACKED_ROOTS
        .iter()
        .any(|root| scratch.base == *root || scratch.base.starts_with(&format!("{root}/")));
    let memory_requested = plan.slurm.mem.is_some()
        || plan.slurm.mem_per_gpu.is_some()
        || submit.iter().any(|option| option.flag == "--mem-per-cpu");
    if in_memory && !memory_requested {
        findings.push(warn(
            "AP-I10",
            format!(
                "x-slurm.scratch.base={} is memory-backed, but the job requests no memory to hold what it writes there",
                scratch.base
            ),
            None,
            "x-slurm.scratch.base".to_string(),
            "Include the scratch footprint in x-slurm.mem, or put scratch on node-local disk.",
        ));
    }
}

/// AP-A39: concurrent services with different `--power-cap` values.
fn power_caps(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let caps = plan
        .ordered_services
        .iter()
        .map(|service| {
            raw_options(&service.slurm.extra_srun_args, true)
                .into_iter()
                .find(|option| option.flag == "--power-cap")
                .and_then(|option| option.value)
        })
        .collect::<Vec<_>>();
    let mut reported = BTreeSet::new();
    for (earlier, later) in concurrent_pairs(plan) {
        if (caps[earlier].is_some() || caps[later].is_some())
            && caps[earlier] != caps[later]
            && reported.insert(later)
        {
            let service = &plan.ordered_services[later];
            findings.push(warn(
                "AP-A39",
                format!(
                    "services '{}' and '{}' run at the same time with different --power-cap values",
                    plan.ordered_services[earlier].name, service.name
                ),
                Some(&service.name),
                format!("services.{}.x-slurm.extra_srun_args", service.name),
                "Use the same --power-cap value for all concurrent steps.",
            ));
        }
    }
}
