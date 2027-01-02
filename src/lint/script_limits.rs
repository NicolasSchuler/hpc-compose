//! Static lint checks for `script:` interpolation pitfalls and batch script size limits (`HPC018`, `HPC021`).

use std::sync::OnceLock;

use regex::Regex;

use crate::findings::{LintFinding, RULE_HPC018, RULE_HPC021};
use crate::planner::ExecutionSpec;
use crate::runtime_plan::RuntimePlan;
use crate::spec::ComposeSpec;

const SLURM_DEFAULT_MAX_SCRIPT_SIZE_MB: f64 = 4.0;
/// Warn once the estimated rendered batch script exceeds 3.5 MB (~730+ services),
/// approaching Slurm's default 4 MB `max_script_size`.
const BATCH_SCRIPT_SIZE_WARNING_THRESHOLD_BYTES: usize = 3_500_000;
const BASE_BATCH_SCRIPT_OVERHEAD_BYTES: usize = 67_000;
const MULTI_NODE_METRICS_OVERHEAD_BYTES: usize = 83_000;
const PER_SERVICE_SCRIPT_OVERHEAD_BYTES: usize = 4_700;

/// Estimates the rendered Slurm batch script byte size without invoking the
/// renderer (keeping `lint` below `render` in the module DAG).
fn estimate_rendered_batch_script_bytes(runtime_plan: &RuntimePlan) -> usize {
    let mut total = BASE_BATCH_SCRIPT_OVERHEAD_BYTES;
    if runtime_plan.slurm.is_multi_node() && runtime_plan.slurm.metrics_enabled() {
        total = total.saturating_add(MULTI_NODE_METRICS_OVERHEAD_BYTES);
    }
    for line in &runtime_plan.slurm.setup {
        total = total.saturating_add(line.len().saturating_add(1));
    }
    for arg in &runtime_plan.slurm.submit_args {
        total = total.saturating_add(arg.len().saturating_add(16));
    }
    if let Some(bb) = &runtime_plan.slurm.burst_buffer {
        for directive in &bb.directives {
            total = total.saturating_add(directive.len().saturating_add(1));
        }
    }
    for (k, v) in &runtime_plan.slurm.env {
        total = total.saturating_add(k.len().saturating_add(v.len()).saturating_add(16));
    }
    for service in &runtime_plan.ordered_services {
        total = total.saturating_add(PER_SERVICE_SCRIPT_OVERHEAD_BYTES);
        total = total.saturating_add(service.name.len().saturating_mul(8));
        match &service.execution {
            ExecutionSpec::Shell(cmd) => total = total.saturating_add(cmd.len()),
            ExecutionSpec::Exec(args) => {
                for arg in args {
                    total = total.saturating_add(arg.len().saturating_add(4));
                }
            }
            ExecutionSpec::ImageDefault => {}
        }
        for (k, v) in &service.environment {
            total = total.saturating_add(k.len().saturating_add(v.len()).saturating_add(16));
        }
        for mount in &service.volumes {
            total = total.saturating_add(mount.len().saturating_add(8));
        }
        for (k, v) in &service.slurm.env {
            total = total.saturating_add(k.len().saturating_add(v.len()).saturating_add(16));
        }
        for arg in &service.slurm.extra_srun_args {
            total = total.saturating_add(arg.len().saturating_add(4));
        }
        if let Some(prologue) = &service.slurm.prologue {
            total = total.saturating_add(prologue.script.len());
        }
        if let Some(epilogue) = &service.slurm.epilogue {
            total = total.saturating_add(epilogue.script.len());
        }
        for hook in &service.slurm.hooks {
            total = total.saturating_add(hook.script.len());
        }
    }
    total
}

/// HPC021: warns when the estimated rendered batch script approaches Slurm's
/// default 4 MB `max_script_size` limit.
pub(super) fn lint_batch_script_size(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let estimated_bytes = estimate_rendered_batch_script_bytes(runtime_plan);
    if estimated_bytes < BATCH_SCRIPT_SIZE_WARNING_THRESHOLD_BYTES {
        return;
    }
    let estimated_mb = estimated_bytes as f64 / 1_000_000.0;
    findings.push(LintFinding::from_rule(
        RULE_HPC021,
        format!(
            "estimated rendered batch script size (~{estimated_mb:.2} MB across {} service(s)) approaches or exceeds Slurm's default {SLURM_DEFAULT_MAX_SCRIPT_SIZE_MB:.0} MB max_script_size limit",
            runtime_plan.ordered_services.len()
        ),
        None,
        Some("services".to_string()),
        Some(
            "Reduce the number of services in one allocation, use `slurm.array` for homogeneous tasks, or move large inline `script:` payloads into executable files on shared storage."
                .to_string(),
        ),
    ));
}

/// HPC018: warns when a `script:` body contains `$$VAR` or `$${VAR}`. Because
/// `script:` is never submit-host interpolated, `$$` is passed verbatim to
/// `/bin/sh -lc` where POSIX shell expands `$$` to the subshell PID instead of
/// a literal `$`.
pub(super) fn lint_script_double_dollar_vars(
    raw_spec: &ComposeSpec,
    findings: &mut Vec<LintFinding>,
) {
    static DOUBLE_DOLLAR_VAR: OnceLock<Regex> = OnceLock::new();
    let re = DOUBLE_DOLLAR_VAR.get_or_init(|| {
        Regex::new(r"\$\$(?:\{[A-Za-z_][A-Za-z0-9_]*\}|[A-Za-z_][A-Za-z0-9_]*)")
            .expect("valid regex")
    });
    for (service_name, service) in &raw_spec.services {
        let Some(script) = service.script.as_deref() else {
            continue;
        };
        if let Some(matched) = re.find(script) {
            findings.push(LintFinding::from_rule(
                RULE_HPC018,
                format!(
                    "service '{service_name}' script contains '{}', which POSIX sh expands as the shell PID (`$$`) followed by literal text because `script:` does not run submit-host interpolation",
                    matched.as_str()
                ),
                Some(service_name.clone()),
                Some(format!("services.{service_name}.script")),
                Some(
                    "Write single `$VAR` / `${VAR}` inside `script:` blocks; `$$` escaping is only needed in submit-host interpolated fields."
                        .to_string(),
                ),
            ));
        }
    }
}
