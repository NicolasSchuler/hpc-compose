//! Runs the shell-text analyzer over the shell a spec carries: service
//! commands and scripts, `x-slurm.setup`, prologue/epilogue/event hooks and
//! image prepare commands, each under the allocation it runs in.

use super::{allocation_requests_gpus, service_requests_gpus, step_tasks, warn};
use crate::findings::LintFinding;
use crate::planner::ExecutionSpec;
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::shell_scan::{Allocation, ScriptKind, scan};
use crate::spec::{ServiceHookContext, submit_args_contain_option};

/// Shells whose `-c` argument is a script.
const SHELLS: &[&str] = &["sh", "bash", "zsh", "dash", "ksh"];

/// Shell options the generated script gives each piece of spec shell text,
/// prepended on its first line so finding line numbers stay the same.
const BATCH_SHELL: &str = "set -euo pipefail; ";
const CONTAINER_HOOK_SHELL: &str = "set -eu; ";

pub(super) fn check(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let exclusive = submit_args_contain_option(&plan.slurm.submit_args, "--exclusive");
    let memory = plan.slurm.mem.is_some() || plan.slurm.mem_per_gpu.is_some();
    let allocation = Allocation {
        nodes: Some(plan.slurm.allocation_nodes()),
        tasks: plan.slurm.ntasks,
        cpus_per_task: plan.slurm.cpus_per_task,
        ntasks_per_node: plan.slurm.ntasks_per_node,
        gpus: allocation_requests_gpus(&plan.slurm),
        memory,
        exclusive,
        cpu_bind: plan.slurm.cpu_bind.clone(),
        // The generated script restores the step environment after a raw
        // --export (SLURM_EXPORT_ENV=ALL).
        export_none: false,
    };
    if !plan.slurm.setup.is_empty() {
        report(
            &format!("{BATCH_SHELL}{}", plan.slurm.setup.join("\n")),
            ScriptKind::Setup,
            &allocation,
            None,
            "x-slurm.setup",
            findings,
        );
    }
    for service in &plan.ordered_services {
        let step = service_allocation(plan, service, &allocation);
        if let Some(script) = service_script(service) {
            report(
                &script,
                ScriptKind::Service,
                &step,
                Some(&service.name),
                &format!("services.{}.command", service.name),
                findings,
            );
        }
        let hooks = [
            ("prologue", service.slurm.prologue.as_ref()),
            ("epilogue", service.slurm.epilogue.as_ref()),
        ];
        for (name, hook) in hooks {
            if let Some(hook) = hook {
                let (kind, context, options) = hook_kind(hook.context, &step, &allocation);
                report(
                    &format!("{options}{}", hook.script),
                    kind,
                    context,
                    Some(&service.name),
                    &format!("services.{}.x-slurm.{name}.script", service.name),
                    findings,
                );
            }
        }
        for (index, hook) in service.slurm.hooks.iter().enumerate() {
            let (kind, context, options) = hook_kind(hook.context, &step, &allocation);
            report(
                &format!("{options}{}", hook.script),
                kind,
                context,
                Some(&service.name),
                &format!("services.{}.x-slurm.hooks[{index}].script", service.name),
                findings,
            );
        }
        if let Some(prepare) = &service.prepare
            && !prepare.commands.is_empty()
        {
            report(
                &prepare.commands.join("\n"),
                ScriptKind::Prepare,
                &allocation,
                Some(&service.name),
                &format!("services.{}.x-runtime.prepare.commands", service.name),
                findings,
            );
        }
    }
}

/// The step a service runs in.
fn service_allocation(
    plan: &RuntimePlan,
    service: &RuntimeService,
    allocation: &Allocation,
) -> Allocation {
    Allocation {
        nodes: Some(service.placement.nodes),
        tasks: Some(step_tasks(&service.placement).0),
        cpus_per_task: service.slurm.cpus_per_task.or(plan.slurm.cpus_per_task),
        ntasks_per_node: service.placement.ntasks_per_node,
        gpus: allocation.gpus || service_requests_gpus(&service.slurm),
        cpu_bind: service
            .slurm
            .cpu_bind
            .clone()
            .or(allocation.cpu_bind.clone()),
        ..allocation.clone()
    }
}

/// Host hooks run in the batch shell; container hooks in the service step.
/// Both run from generated files with strict shell options.
fn hook_kind<'a>(
    context: ServiceHookContext,
    step: &'a Allocation,
    allocation: &'a Allocation,
) -> (ScriptKind, &'a Allocation, &'static str) {
    match context {
        ServiceHookContext::Host => (ScriptKind::Setup, allocation, BATCH_SHELL),
        ServiceHookContext::Container => (ScriptKind::Service, step, CONTAINER_HOOK_SHELL),
    }
}

/// The shell a service runs: a string-form command, or the script of an
/// exec-form `sh -c` / `bash -lc` (which `script:` becomes), with `set -e`
/// in front when the shell is started with `-e` (`sh -ec`).
fn service_script(service: &RuntimeService) -> Option<String> {
    match &service.execution {
        ExecutionSpec::Shell(script) => Some(script.clone()),
        ExecutionSpec::Exec(argv) => {
            let shell = argv.first()?;
            let base = shell.rsplit('/').next().unwrap_or(shell);
            if !SHELLS.contains(&base) {
                return None;
            }
            let flag = argv.iter().position(|word| {
                word.starts_with('-') && !word.starts_with("--") && word.contains('c')
            })?;
            let errexit = argv[1..=flag]
                .iter()
                .any(|word| !word.starts_with("--") && word.contains('e'));
            let script = argv.get(flag + 1)?;
            Some(if errexit {
                format!("set -e; {script}")
            } else {
                script.clone()
            })
        }
        ExecutionSpec::ImageDefault => None,
    }
}

fn report(
    text: &str,
    kind: ScriptKind,
    allocation: &Allocation,
    service: Option<&str>,
    field: &str,
    findings: &mut Vec<LintFinding>,
) {
    for finding in scan(text, kind, allocation) {
        findings.push(warn(
            &finding.code,
            format!("{field} line {}: {}", finding.line, finding.message),
            service,
            field.to_string(),
            &finding.recommendation,
        ));
    }
}
