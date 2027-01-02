//! Opinionated static lint checks and orchestration for `hpc-compose` specs.

mod dependencies;
mod hostname;
mod observability;
mod resource_checks;
mod script_limits;
mod secrets;
mod storage_paths;
#[cfg(test)]
mod tests;

use crate::cluster::ClusterProfile;
pub(crate) use crate::findings::{
    AnalysisLimitation, LintFinding, LintLevel, StaticAnalysis, SuggestedFix,
};
use crate::findings::{RULE_HPC002, RULE_HPC009, RULE_HPC900};
use crate::memory::{format_binary_bytes, parse_slurm_memory_request_bytes};
use crate::planner::Plan;
use crate::runtime_plan::RuntimePlan;
use crate::spec::ComposeSpec;

pub(crate) use dependencies::{LintFixScope, detect_missing_complete_on};

const LOW_MEMORY_PER_CPU_BYTES: u64 = 512 * 1_024 * 1_024;
const HIGH_MEMORY_PER_CPU_BYTES: u64 = 512 * 1_024 * 1_024 * 1_024;

/// Runs lint and the shared static checks, optionally inspecting the
/// pre-interpolation [`ComposeSpec`] for literal credential leaks (`HPC017`).
pub(crate) fn analyze_plan_with_raw_spec(
    plan: &Plan,
    runtime_plan: &RuntimePlan,
    raw_spec: Option<&ComposeSpec>,
    cluster_profile: Option<&ClusterProfile>,
) -> StaticAnalysis {
    analyze_plan_for_scope(
        plan,
        runtime_plan,
        raw_spec,
        cluster_profile,
        LintFixScope::SingleFile,
    )
}

/// Runs lint and the shared static checks with explicit single- vs multi-file
/// auto-fix scope so recommendation copy and `SuggestedFix` attachment are
/// composed once inside `lint` rather than rewritten by downstream callers.
pub(crate) fn analyze_plan_for_scope(
    plan: &Plan,
    runtime_plan: &RuntimePlan,
    raw_spec: Option<&ComposeSpec>,
    cluster_profile: Option<&ClusterProfile>,
    fix_scope: LintFixScope,
) -> StaticAnalysis {
    let mut analysis = resource_checks::analyze(runtime_plan, cluster_profile);
    let findings = &mut analysis.findings;
    dependencies::lint_dependency_readiness(plan, findings);
    dependencies::lint_implicit_dependency_condition(plan, fix_scope, findings);
    lint_memory_cpu_ratio(plan, findings);
    lint_bare_memory_units(plan, runtime_plan, findings);
    storage_paths::lint_ignore_shared_writes(plan, runtime_plan, cluster_profile, findings);
    storage_paths::lint_cache_path_policy(runtime_plan, findings);
    storage_paths::lint_node_local_volumes(runtime_plan, findings);
    storage_paths::lint_image_reproducibility(runtime_plan, findings);
    observability::lint_metrics_step_budget(runtime_plan, findings);
    observability::lint_phase_log_buffering(runtime_plan, findings);
    storage_paths::lint_read_only_writable_scratch(runtime_plan, findings);
    dependencies::lint_missing_complete_on(runtime_plan, fix_scope, findings);
    script_limits::lint_batch_script_size(runtime_plan, findings);
    hostname::check_service_name_as_hostname_with_raw(plan, raw_spec, findings);
    if let Some(raw) = raw_spec {
        secrets::lint_plaintext_secrets(raw, findings);
        script_limits::lint_script_double_dollar_vars(raw, findings);
    }
    if let Some(profile) = cluster_profile {
        for warning in profile.validate_runtime_plan(runtime_plan) {
            findings.push(LintFinding::from_rule(
                RULE_HPC900,
                warning.message,
                None,
                None,
                warning.remediation,
            ));
        }
    }
    analysis
}

/// Runs host-independent static analysis (plus optional submission-environment
/// overrides), returning a report.
pub(crate) fn run_static_report(
    plan: &RuntimePlan,
    profile: Option<&ClusterProfile>,
    inspect_submission_environment: bool,
) -> crate::diagnostics::Report {
    let analysis = resource_checks::analyze(plan, profile);
    let mut report = crate::diagnostics::Report {
        static_findings: analysis.findings,
        limitations: analysis.limitations,
        limitation_details: analysis.limitation_details,
        ..crate::diagnostics::Report::default()
    };
    if inspect_submission_environment {
        let overrides = crate::submission_environment::current_findings(&plan.slurm);
        if !overrides.is_empty() {
            report.limitations.push(
                "Submission environment: resource overrides can change the allocation; static budget comparisons describe the YAML configuration.".to_string(),
            );
        }
        report.static_findings.extend(overrides);
    }
    report
}

fn lint_memory_cpu_ratio(plan: &Plan, findings: &mut Vec<LintFinding>) {
    let Some(mem) = plan.slurm.mem.as_deref() else {
        return;
    };
    let Some(bytes) = parse_slurm_memory_request_bytes(mem) else {
        return;
    };
    // --mem=0 requests all memory of each node; there is no ratio to check.
    if bytes == 0 {
        return;
    }
    let cpus = allocation_cpus_per_node(plan);
    let bytes_per_cpu = bytes / u64::from(cpus);
    let (message, recommendation) = if bytes_per_cpu < LOW_MEMORY_PER_CPU_BYTES {
        (
            format!(
                "slurm.mem='{mem}' gives less than 512 MiB per requested CPU ({})",
                format_binary_bytes(bytes_per_cpu)
            ),
            "Increase slurm.mem or reduce CPU/task counts if the job is not intentionally memory-light.",
        )
    } else if bytes_per_cpu > HIGH_MEMORY_PER_CPU_BYTES {
        (
            format!(
                "slurm.mem='{mem}' gives more than 512 GiB per requested CPU ({})",
                format_binary_bytes(bytes_per_cpu)
            ),
            "Check slurm.mem and CPU counts; very high memory-per-CPU requests can queue poorly or violate site policy.",
        )
    } else {
        return;
    };
    findings.push(LintFinding::from_rule(
        RULE_HPC002,
        message,
        None,
        Some("slurm.mem".to_string()),
        Some(recommendation.to_string()),
    ));
}

/// HPC009: a memory value (`mem` or `mem_per_gpu`) is a bare number with no unit
/// suffix. Slurm interprets an unsuffixed `--mem`/`--mem-per-gpu` as megabytes,
/// which is a frequent surprise; suggest an explicit unit.
fn lint_bare_memory_units(
    plan: &Plan,
    runtime_plan: &RuntimePlan,
    findings: &mut Vec<LintFinding>,
) {
    check_bare_memory_unit(plan.slurm.mem.as_deref(), None, "slurm.mem", findings);
    check_bare_memory_unit(
        plan.slurm.mem_per_gpu.as_deref(),
        None,
        "slurm.mem_per_gpu",
        findings,
    );
    for service in &runtime_plan.ordered_services {
        check_bare_memory_unit(
            service.slurm.mem_per_gpu.as_deref(),
            Some(&service.name),
            &format!("services.{}.slurm.mem_per_gpu", service.name),
            findings,
        );
    }
}

fn check_bare_memory_unit(
    value: Option<&str>,
    service: Option<&str>,
    field: &str,
    findings: &mut Vec<LintFinding>,
) {
    let Some(value) = value else {
        return;
    };
    if !value_is_bare_number(value) {
        return;
    }
    let scope = service.map_or_else(String::new, |name| format!("service '{name}' "));
    findings.push(LintFinding::from_rule(
        RULE_HPC009,
        format!(
            "{scope}{field} is '{}', a bare number Slurm reads as megabytes (MB)",
            value.trim()
        ),
        service.map(str::to_string),
        Some(field.to_string()),
        Some(
            "Add an explicit unit suffix (e.g. '4G', '512M') so the memory request is unambiguous."
                .to_string(),
        ),
    ));
}

/// Returns true when a memory string is a non-empty run of digits (with an
/// optional single decimal point) and no unit suffix — the form Slurm silently
/// reads as megabytes.
fn value_is_bare_number(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return false;
    }
    let mut seen_dot = false;
    for ch in trimmed.chars() {
        match ch {
            '0'..='9' => {}
            '.' if !seen_dot => seen_dot = true,
            _ => return false,
        }
    }
    trimmed.chars().any(|ch| ch.is_ascii_digit())
}

/// CPUs requested on the busiest node. Slurm's `--mem` is per node, so the
/// memory-per-CPU ratio divides by this, not by the allocation total.
fn allocation_cpus_per_node(plan: &Plan) -> u32 {
    let cpus_per_task = plan.slurm.cpus_per_task.unwrap_or(1);
    let nodes = plan.slurm.nodes.unwrap_or(1).max(1);
    let tasks_per_node = plan
        .slurm
        .ntasks_per_node
        .unwrap_or_else(|| plan.slurm.ntasks.map_or(1, |tasks| tasks.div_ceil(nodes)));
    tasks_per_node.saturating_mul(cpus_per_task).max(1)
}
