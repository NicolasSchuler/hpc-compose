//! Static lint checks for metrics sampler budgets and phase log buffering (`HPC015`, `HPC016`).

use std::collections::BTreeSet;

use crate::findings::{LintFinding, RULE_HPC015, RULE_HPC016};
use crate::planner::{ExecutionSpec, ImageSource};
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{MetricsCollector, PhaseTriggerSpec, SoftwareEnvConfig, parse_slurm_time_limit};

const SLURM_DEFAULT_MAX_STEP_COUNT: u64 = 40_000;
const METRICS_STEP_BUDGET_WARNING_THRESHOLD: u64 = 30_000;

/// HPC015: warns when multi-node metrics fan-out sampling can approach Slurm's
/// default `MaxStepCount` limit across the configured walltime.
pub(super) fn lint_metrics_step_budget(
    runtime_plan: &RuntimePlan,
    findings: &mut Vec<LintFinding>,
) {
    let nodes = runtime_plan.slurm.nodes.unwrap_or(1);
    if nodes <= 1 || !runtime_plan.slurm.metrics_enabled() {
        return;
    }
    let fanout_collectors = runtime_plan
        .slurm
        .metrics_collectors()
        .into_iter()
        .filter(|collector| matches!(collector, MetricsCollector::Gpu | MetricsCollector::Cpu))
        .count() as u64;
    if fanout_collectors == 0 {
        return;
    }
    let Some(time_raw) = runtime_plan.slurm.time.as_deref() else {
        return;
    };
    let Ok(wall_seconds) = parse_slurm_time_limit(time_raw) else {
        return;
    };
    if wall_seconds == 0 {
        return;
    }
    let interval = runtime_plan.slurm.metrics_interval_seconds().max(1);
    let estimated_steps = (wall_seconds / interval).saturating_mul(fanout_collectors);
    if estimated_steps < METRICS_STEP_BUDGET_WARNING_THRESHOLD {
        return;
    }
    findings.push(LintFinding::from_rule(
        RULE_HPC015,
        format!(
            "multi-node metrics sampling ({nodes} nodes, interval {interval}s, {fanout_collectors} fan-out collector(s)) across walltime '{time_raw}' can emit ~{estimated_steps} cumulative srun steps, approaching or exceeding Slurm's default MaxStepCount ({SLURM_DEFAULT_MAX_STEP_COUNT})"
        ),
        None,
        Some("slurm.metrics.interval".to_string()),
        Some(
            "Increase slurm.metrics.interval (for example 15-30s on multi-hour multi-node runs) or narrow slurm.metrics.collectors so cumulative sampler steps stay safely below MaxStepCount."
                .to_string(),
        ),
    ));
}

/// HPC016: a `type: log` phase trigger targets a service whose stdout may
/// block-buffer under non-TTY `srun` redirection.
pub(super) fn lint_phase_log_buffering(
    runtime_plan: &RuntimePlan,
    findings: &mut Vec<LintFinding>,
) {
    if runtime_plan.slurm.phases.is_empty() {
        return;
    }
    let mut warned_services = BTreeSet::new();
    for (index, phase) in runtime_plan.slurm.phases.iter().enumerate() {
        for (slot, trigger) in [("enter", Some(&phase.enter)), ("exit", phase.exit.as_ref())] {
            let Some(PhaseTriggerSpec::Log { service, .. }) = trigger else {
                continue;
            };
            if !warned_services.insert(service.as_str()) {
                continue;
            }
            let Some(svc) = runtime_plan
                .ordered_services
                .iter()
                .find(|candidate| candidate.name == *service)
            else {
                continue;
            };
            if service_uses_unbuffered_or_python_runtime(svc, &runtime_plan.slurm.software_env) {
                continue;
            }
            let python_disabled = matches!(
                effective_service_env(svc, &runtime_plan.slurm.software_env, "PYTHONUNBUFFERED"),
                Some("" | "0")
            );
            let message = if python_disabled {
                format!(
                    "phase '{}' {slot} uses a type: log trigger on service '{service}', which disables PYTHONUNBUFFERED and may block-buffer stdout when redirected under srun",
                    phase.name
                )
            } else {
                format!(
                    "phase '{}' {slot} uses a type: log trigger on service '{service}', whose non-Python command/image may block-buffer stdout when redirected under srun",
                    phase.name
                )
            };
            findings.push(LintFinding::from_rule(
                RULE_HPC016,
                message,
                Some(service.clone()),
                Some(format!("slurm.phases[{index}].{slot}")),
                Some(
                    "Flush stdout per line (e.g. `stdbuf -oL` or explicit `fflush(stdout)`), or switch to a `type: marker` trigger writing JSON lines to `$HPC_COMPOSE_PHASE_FILE`."
                        .to_string(),
                ),
            ));
        }
    }
}

fn effective_service_env<'a>(
    service: &'a RuntimeService,
    global_software_env: &'a SoftwareEnvConfig,
    key: &str,
) -> Option<&'a str> {
    service
        .slurm
        .software_env
        .env
        .get(key)
        .or_else(|| global_software_env.env.get(key))
        .map(String::as_str)
        .or_else(|| {
            service
                .environment
                .iter()
                .rev()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.as_str())
        })
}

fn service_uses_unbuffered_or_python_runtime(
    service: &RuntimeService,
    global_software_env: &SoftwareEnvConfig,
) -> bool {
    let python_unbuffered = effective_service_env(service, global_software_env, "PYTHONUNBUFFERED");
    let python_unbuffered_disabled = matches!(python_unbuffered, Some("" | "0"));
    let has_env_hint = matches!(python_unbuffered, Some(v) if !v.is_empty() && v != "0")
        || effective_service_env(service, global_software_env, "RUST_LOG")
            .is_some_and(|v| !v.is_empty())
        || effective_service_env(service, global_software_env, "_STDBUF_O")
            .is_some_and(|v| !v.is_empty());
    if has_env_hint {
        return true;
    }
    let image_lower = match &service.source {
        ImageSource::Remote(r) => r.to_ascii_lowercase(),
        ImageSource::LocalSqsh(p) | ImageSource::LocalSif(p) => {
            p.to_string_lossy().to_ascii_lowercase()
        }
        ImageSource::Host => String::new(),
    };
    if !python_unbuffered_disabled
        && (image_lower.contains("python")
            || image_lower.contains("pytorch")
            || image_lower.contains("vllm")
            || image_lower.contains("conda"))
    {
        return true;
    }
    let cmd_text = match &service.execution {
        ExecutionSpec::Shell(s) => s.to_ascii_lowercase(),
        ExecutionSpec::Exec(args) => args.join(" ").to_ascii_lowercase(),
        ExecutionSpec::ImageDefault => String::new(),
    };
    (!python_unbuffered_disabled && cmd_text.contains("python"))
        || cmd_text.contains("stdbuf")
        || cmd_text.contains("unbuffer")
        || cmd_text.contains("echo ")
        || cmd_text.contains("printf ")
}
