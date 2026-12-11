//! Opinionated static lint checks for hpc-compose specs.

mod resource_checks;

use crate::cluster::ClusterProfile;
use crate::domain::{MountParts, split_mount_parts};
pub(crate) use crate::findings::{
    AnalysisLimitation, LintFinding, LintLevel, StaticAnalysis, SuggestedFix,
};
use crate::memory::{format_binary_bytes, parse_slurm_memory_request_bytes};
use crate::path_util::{cache_path_policy_issue, is_node_local_path};
use crate::planner::{ExecutionSpec, ImageSource, Plan};
use crate::runtime_plan::{RuntimePlan, service_allows_configured_scratch};
use crate::spec::{
    DependencyCondition, MetricsCollector, PhaseTriggerSpec, ScratchScope, ServiceFailureMode,
    parse_slurm_time_limit,
};

const LOW_MEMORY_PER_CPU_BYTES: u64 = 512 * 1_024 * 1_024;
const HIGH_MEMORY_PER_CPU_BYTES: u64 = 512 * 1_024 * 1_024 * 1_024;
const SLURM_DEFAULT_MAX_STEP_COUNT: u64 = 40_000;
const METRICS_STEP_BUDGET_WARNING_THRESHOLD: u64 = 30_000;

/// Runs lint and the shared static checks, preserving non-failing limitations.
pub(crate) fn analyze_plan(
    plan: &Plan,
    runtime_plan: &RuntimePlan,
    cluster_profile: Option<&ClusterProfile>,
) -> StaticAnalysis {
    let mut analysis = resource_checks::analyze(runtime_plan, cluster_profile);
    let findings = &mut analysis.findings;
    lint_dependency_readiness(plan, findings);
    lint_implicit_dependency_condition(plan, findings);
    lint_memory_cpu_ratio(plan, findings);
    lint_bare_memory_units(plan, runtime_plan, findings);
    lint_ignore_shared_writes(plan, runtime_plan, cluster_profile, findings);
    lint_cache_path_policy(runtime_plan, findings);
    lint_node_local_volumes(runtime_plan, findings);
    lint_image_reproducibility(runtime_plan, findings);
    lint_metrics_step_budget(runtime_plan, findings);
    lint_phase_log_buffering(runtime_plan, findings);
    if let Some(profile) = cluster_profile {
        for warning in profile.validate_runtime_plan(runtime_plan) {
            findings.push(LintFinding {
                level: LintLevel::Warning,
                code: "HPC900".to_string(),
                message: warning.message,
                service: None,
                field: None,
                recommendation: warning.remediation,
                fix: None,
            });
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

fn lint_dependency_readiness(plan: &Plan, findings: &mut Vec<LintFinding>) {
    for service in &plan.ordered_services {
        for dependency in &service.depends_on {
            if dependency.condition != DependencyCondition::ServiceStarted {
                continue;
            }
            let Some(upstream) = plan
                .ordered_services
                .iter()
                .find(|candidate| candidate.name == dependency.name)
            else {
                continue;
            };
            let (message, recommendation) = if upstream.readiness.is_some() {
                (
                    format!(
                        "service '{}' depends on '{}' with service_started; this waits for launch, not the upstream readiness probe",
                        service.name, dependency.name
                    ),
                    "Use service_healthy to wait for the upstream readiness probe, or keep service_started if launch ordering alone is intentional. Use service_completed_successfully for one-shot dependencies.",
                )
            } else {
                (
                    format!(
                        "service '{}' depends on '{}' with service_started; this waits for launch, and '{}' has no readiness probe",
                        service.name, dependency.name, dependency.name
                    ),
                    "If the dependent needs a ready upstream, add an upstream readiness probe and use service_healthy. Keep service_started if launch ordering alone is intentional; use service_completed_successfully for one-shot dependencies.",
                )
            };
            findings.push(LintFinding::warning(
                "HPC001",
                message,
                Some(service.name.clone()),
                Some(format!(
                    "services.{}.depends_on.{}",
                    service.name, dependency.name
                )),
                recommendation,
            ));
        }
    }
}

/// HPC006: `depends_on` edges whose condition is implicit (list-form or
/// mapping form without an explicit `condition:` key). The fix makes the
/// implicit `service_started` default explicit, which is semantics-preserving.
fn lint_implicit_dependency_condition(plan: &Plan, findings: &mut Vec<LintFinding>) {
    for service in &plan.ordered_services {
        for dependency in &service.depends_on {
            if !dependency.implicit {
                continue;
            }
            let condition = dependency.condition.as_str();
            findings.push(LintFinding::warning_with_fix(
                "HPC006",
                format!(
                    "service '{}' depends on '{}' without an explicit condition; it currently resolves to '{}'",
                    service.name, dependency.name, condition
                ),
                Some(service.name.clone()),
                Some(format!("services.{}.depends_on.{}", service.name, dependency.name)),
                "Make the condition explicit so author intent is unambiguous. `lint --fix` writes the current default for you.",
                SuggestedFix::DependsOnCondition {
                    service: service.name.clone(),
                    dependency: dependency.name.clone(),
                    condition: condition.to_string(),
                },
            ));
        }
    }
}

/// HPC004: `x-slurm.cache_dir` resolves under a node-local root. Advisory:
/// the right replacement is cluster-specific, so this is not auto-fixable.
fn lint_cache_path_policy(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    if let Some(issue) = cache_path_policy_issue(&runtime_plan.cache_dir) {
        findings.push(LintFinding::warning(
            "HPC004",
            issue,
            None,
            Some("x-slurm.cache_dir".to_string()),
            "Set x-slurm.cache_dir to a shared workspace or another filesystem visible from both login and compute nodes. This finding is advisory; `lint --fix` will not rewrite paths.",
        ));
    }
}

/// HPC005: a service volume whose host side lives under a node-local root.
/// Advisory: the right replacement is cluster-specific, so this is not
/// auto-fixable.
fn lint_node_local_volumes(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for service in &runtime_plan.ordered_services {
        for mount in &service.volumes {
            let Some((host, _container, _mode)) = split_mount(mount) else {
                continue;
            };
            if !is_node_local_path(host) {
                continue;
            }
            findings.push(LintFinding::warning(
                "HPC005",
                format!(
                    "service '{}' mounts host path '{}' which is typically node-local and not visible from compute nodes",
                    service.name, host
                ),
                Some(service.name.clone()),
                Some(format!("services.{}.volumes", service.name)),
                "Move the host path under shared storage visible from both login and compute nodes, or use job-local scratch. This finding is advisory; `lint --fix` will not rewrite paths.",
            ));
        }
    }
}

/// HPC007: a remote container image referenced by a mutable or imprecise tag
/// (`:latest`, or no tag at all) instead of being pinned to an immutable
/// `@sha256:` digest. Advisory: pinning is reproducibility hygiene, and the
/// correct digest is environment-specific, so this is not auto-fixable.
fn lint_image_reproducibility(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for service in &runtime_plan.ordered_services {
        let ImageSource::Remote(reference) = &service.source else {
            // Local `.sqsh`/`.sif` artifacts and host runtime are already
            // file-pinned; only remote registry references can drift.
            continue;
        };
        if image_reference_is_reproducible(reference) {
            continue;
        }
        findings.push(LintFinding::warning(
            "HPC007",
            format!(
                "service '{}' uses image '{}' which relies on a mutable or missing tag",
                service.name, reference
            ),
            Some(service.name.clone()),
            Some(format!("services.{}.image", service.name)),
            "Pin the image by digest (e.g. repo/name@sha256:...), or at least an explicit non-`latest` version tag, for reproducible runs. This finding is advisory; `lint --fix` will not rewrite image references.",
        ));
    }
}

/// Returns `true` when a remote image reference is reproducible enough to skip
/// the HPC007 warning: it is either pinned to an immutable `@sha256:` digest or
/// carries an explicit, non-`latest` tag. A `:latest` tag or a missing tag both
/// count as unpinned.
fn image_reference_is_reproducible(reference: &str) -> bool {
    // Strip the transport scheme (`docker://`, `dockerd://`, `podman://`, …)
    // and any Enroot registry separator so we inspect the image path itself.
    let path = reference
        .split_once("://")
        .map_or(reference, |(_scheme, rest)| rest);
    let path = path.rsplit('#').next().unwrap_or(path);
    // A digest pin is the gold standard and is always reproducible.
    if path.contains("@sha256:") {
        return true;
    }
    // A tag lives after the last ':' that follows the final '/', so a registry
    // port like `host:5000/repo` is not mistaken for a tag.
    let last_segment = path.rsplit('/').next().unwrap_or(path);
    let Some((_name, tag)) = last_segment.rsplit_once(':') else {
        // No tag at all -> implicitly `:latest`, so not reproducible.
        return false;
    };
    !tag.is_empty() && !tag.eq_ignore_ascii_case("latest")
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
                "x-slurm.mem='{mem}' gives less than 512 MiB per requested CPU ({})",
                format_binary_bytes(bytes_per_cpu)
            ),
            "Increase x-slurm.mem or reduce CPU/task counts if the job is not intentionally memory-light.",
        )
    } else if bytes_per_cpu > HIGH_MEMORY_PER_CPU_BYTES {
        (
            format!(
                "x-slurm.mem='{mem}' gives more than 512 GiB per requested CPU ({})",
                format_binary_bytes(bytes_per_cpu)
            ),
            "Check x-slurm.mem and CPU counts; very high memory-per-CPU requests can queue poorly or violate site policy.",
        )
    } else {
        return;
    };
    findings.push(LintFinding::warning(
        "HPC002",
        message,
        None,
        Some("x-slurm.mem".to_string()),
        recommendation,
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
    check_bare_memory_unit(plan.slurm.mem.as_deref(), None, "x-slurm.mem", findings);
    check_bare_memory_unit(
        plan.slurm.mem_per_gpu.as_deref(),
        None,
        "x-slurm.mem_per_gpu",
        findings,
    );
    for service in &runtime_plan.ordered_services {
        check_bare_memory_unit(
            service.slurm.mem_per_gpu.as_deref(),
            Some(&service.name),
            &format!("services.{}.x-slurm.mem_per_gpu", service.name),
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
    findings.push(LintFinding::warning(
        "HPC009",
        format!(
            "{scope}{field} is '{}', a bare number Slurm reads as megabytes (MB)",
            value.trim()
        ),
        service.map(str::to_string),
        Some(field.to_string()),
        "Add an explicit unit suffix (e.g. '4G', '512M') so the memory request is unambiguous.",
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

fn lint_ignore_shared_writes(
    plan: &Plan,
    runtime_plan: &RuntimePlan,
    cluster_profile: Option<&ClusterProfile>,
    findings: &mut Vec<LintFinding>,
) {
    let shared_roots = cluster_profile
        .map(|profile| profile.shared_cache_paths.as_slice())
        .unwrap_or(&[]);
    for service in &runtime_plan.ordered_services {
        if service.failure_policy.mode != ServiceFailureMode::Ignore {
            continue;
        }
        for mount in &service.volumes {
            let Some((host, container, mode)) = split_mount(mount) else {
                continue;
            };
            if mode == Some("ro") || !host_looks_shared(host, shared_roots) {
                continue;
            }
            findings.push(LintFinding::warning(
                "HPC003",
                format!(
                    "service '{}' ignores failures but has a writable mount from '{}' to '{}'",
                    service.name, host, container
                ),
                Some(service.name.clone()),
                Some(format!("services.{}.volumes", service.name)),
                "Use a read-only mount, write to job-local scratch, or avoid mode=ignore for services that can mutate shared state.",
            ));
        }
        if let Some(scratch) = &plan.slurm.scratch
            && scratch.scope == ScratchScope::Shared
            && service_allows_configured_scratch(service)
        {
            findings.push(LintFinding::warning(
                "HPC003",
                format!(
                    "service '{}' ignores failures while shared scratch is enabled",
                    service.name
                ),
                Some(service.name.clone()),
                Some("x-slurm.scratch".to_string()),
                "Disable service scratch for this sidecar or avoid mode=ignore when it writes to shared scratch.",
            ));
        }
    }
}

fn split_mount(value: &str) -> Option<(&str, &str, Option<&str>)> {
    match split_mount_parts(value) {
        MountParts::HostContainer {
            host,
            container,
            mode,
        } => Some((host.trim(), container.trim(), mode)),
        MountParts::UnsupportedMode(_) | MountParts::InvalidShape => None,
    }
}

fn host_looks_shared(host: &str, shared_roots: &[String]) -> bool {
    if shared_roots.is_empty() {
        return !is_node_local_path(host);
    }
    shared_roots.iter().any(|root| path_is_under(host, root))
}

fn path_is_under(path: &str, root: &str) -> bool {
    let path = std::path::Path::new(path);
    let root = std::path::Path::new(root);
    path == root || path.starts_with(root)
}

fn lint_metrics_step_budget(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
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
    findings.push(LintFinding::warning(
        "HPC015",
        format!(
            "multi-node metrics sampling ({nodes} nodes, interval {interval}s, {fanout_collectors} fan-out collector(s)) across walltime '{time_raw}' can emit ~{estimated_steps} cumulative srun steps, approaching or exceeding Slurm's default MaxStepCount ({SLURM_DEFAULT_MAX_STEP_COUNT})"
        ),
        None,
        Some("x-slurm.metrics.interval_seconds".to_string()),
        "Increase x-slurm.metrics.interval_seconds (for example 15-30s on multi-hour multi-node runs) or narrow x-slurm.metrics.collectors so cumulative sampler steps stay safely below MaxStepCount.",
    ));
}

/// HPC016: a `type: log` phase trigger targets a service whose stdout may
/// block-buffer under non-TTY `srun` redirection.
fn lint_phase_log_buffering(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    if runtime_plan.slurm.phases.is_empty() {
        return;
    }
    let mut warned_services = std::collections::BTreeSet::new();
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
            findings.push(LintFinding::warning(
                "HPC016",
                message,
                Some(service.clone()),
                Some(format!("x-slurm.phases[{index}].{slot}")),
                "Flush stdout per line (e.g. `stdbuf -oL` or explicit `fflush(stdout)`), or switch to a `type: marker` trigger writing JSON lines to `$HPC_COMPOSE_PHASE_FILE`.",
            ));
        }
    }
}

fn effective_service_env<'a>(
    service: &'a crate::runtime_plan::RuntimeService,
    global_software_env: &'a crate::spec::SoftwareEnvConfig,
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
    service: &crate::runtime_plan::RuntimeService,
    global_software_env: &crate::spec::SoftwareEnvConfig,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_parser_accepts_simple_slurm_units() {
        use crate::memory::parse_memory_bytes;

        assert_eq!(parse_memory_bytes("512M"), Some(512 * 1_024 * 1_024));
        assert_eq!(parse_memory_bytes("1.5G"), Some(1_610_612_736));
        assert_eq!(parse_memory_bytes("2GiB"), Some(2 * 1_024 * 1_024 * 1_024));
        assert_eq!(parse_memory_bytes("4Gc"), None);
    }

    #[test]
    fn hpc002_divides_per_node_memory_by_cpus_per_node_and_skips_mem_zero() {
        use std::path::PathBuf;

        use crate::spec::{RuntimeConfig, SlurmConfig};

        // Regression: --mem is per node, but the ratio divided by the CPUs of
        // the whole allocation, so multi-node jobs got false low-memory warnings.
        let plan =
            |mem: &str, nodes: u32, ntasks: Option<u32>, ntasks_per_node: Option<u32>| Plan {
                name: "mem-ratio".into(),
                project_dir: PathBuf::from("/project"),
                spec_path: PathBuf::from("/project/compose.yaml"),
                runtime: RuntimeConfig::default(),
                cache_dir: PathBuf::from("/cache"),
                slurm: SlurmConfig {
                    mem: Some(mem.into()),
                    nodes: Some(nodes),
                    ntasks,
                    ntasks_per_node,
                    cpus_per_task: Some(4),
                    ..SlurmConfig::default()
                },
                ordered_services: Vec::new(),
            };
        let findings = |plan: &Plan| {
            let mut findings = Vec::new();
            lint_memory_cpu_ratio(plan, &mut findings);
            findings
        };

        // 8 nodes x 8 tasks x 4 CPUs: 32 CPUs per node share 64G (2 GiB each).
        assert!(findings(&plan("64G", 8, None, Some(8))).is_empty());
        assert!(findings(&plan("64G", 8, Some(64), None)).is_empty());
        // The busiest node decides: 9 tasks on 8 nodes puts 2 tasks on one node.
        assert!(findings(&plan("4G", 8, Some(9), None)).is_empty());
        let low = findings(&plan("1G", 1, None, Some(8)));
        assert_eq!(low.len(), 1);
        assert!(
            low[0]
                .message
                .contains("less than 512 MiB per requested CPU (32.0 MiB)")
        );
        // --mem=0 means all memory of each node.
        assert!(findings(&plan("0", 8, None, Some(8))).is_empty());
        assert!(findings(&plan("0G", 1, None, None)).is_empty());
    }

    #[test]
    fn hpc003_shared_scratch_keeps_global_scope_mode_and_service_gates() {
        use std::path::PathBuf;

        use crate::planner::{ExecutionSpec, PlannedService, ServicePlacement};
        use crate::runtime_plan::build_runtime_plan;
        use crate::spec::{
            RuntimeConfig, ScratchCleanupPolicy, ScratchConfig, ServiceFailurePolicy,
            ServiceScratchConfig, ServiceSlurmConfig, SlurmConfig,
        };

        let failure_policy = ServiceFailurePolicy {
            mode: ServiceFailureMode::Ignore,
            ..ServiceFailurePolicy::default()
        };
        let service = PlannedService {
            name: "sidecar".into(),
            image: ImageSource::Host,
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy,
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
        };
        let mut plan = Plan {
            name: "scratch-lint".into(),
            project_dir: PathBuf::from("/project"),
            spec_path: PathBuf::from("/project/compose.yaml"),
            runtime: RuntimeConfig::default(),
            cache_dir: PathBuf::from("/cache"),
            slurm: SlurmConfig {
                scratch: Some(ScratchConfig {
                    scope: ScratchScope::Shared,
                    base: "/scratch/jobs".into(),
                    mount: "/scratch".into(),
                    cleanup: ScratchCleanupPolicy::Always,
                }),
                ..SlurmConfig::default()
            },
            ordered_services: vec![service],
        };
        let scratch_findings = |plan: &Plan| {
            let runtime_plan = build_runtime_plan(plan);
            let mut findings = Vec::new();
            lint_ignore_shared_writes(plan, &runtime_plan, None, &mut findings);
            findings
        };

        let findings = scratch_findings(&plan);
        assert_eq!(findings.len(), 1);
        assert_eq!(
            findings[0].message,
            "service 'sidecar' ignores failures while shared scratch is enabled"
        );

        plan.ordered_services[0].slurm.scratch = Some(ServiceScratchConfig {
            enabled: Some(false),
        });
        assert!(scratch_findings(&plan).is_empty());

        plan.ordered_services[0].slurm.scratch = None;
        plan.slurm.scratch.as_mut().expect("scratch").scope = ScratchScope::NodeLocal;
        assert!(scratch_findings(&plan).is_empty());

        plan.slurm.scratch.as_mut().expect("scratch").scope = ScratchScope::Shared;
        plan.ordered_services[0].failure_policy.mode = ServiceFailureMode::FailJob;
        assert!(scratch_findings(&plan).is_empty());

        plan.ordered_services[0].failure_policy.mode = ServiceFailureMode::Ignore;
        plan.slurm.scratch = None;
        assert!(scratch_findings(&plan).is_empty());
    }

    #[test]
    fn hpc007_lint_emits_warning_only_for_mutable_images() {
        use std::path::PathBuf;

        use crate::runtime_plan::{RuntimePlan, RuntimeService};
        use crate::spec::{ServiceFailurePolicy, ServiceSlurmConfig};

        fn service(name: &str, source: ImageSource) -> RuntimeService {
            RuntimeService {
                name: name.into(),
                runtime_image: PathBuf::from("/cache/x.sqsh"),
                execution: crate::planner::ExecutionSpec::ImageDefault,
                environment: Vec::new(),
                volumes: Vec::new(),
                working_dir: None,
                depends_on: Vec::new(),
                readiness: None,
                assertions: None,
                failure_policy: ServiceFailurePolicy::default(),
                placement: crate::planner::ServicePlacement::default(),
                slurm: ServiceSlurmConfig::default(),
                prepare: None,
                source,
            }
        }

        let runtime_plan = RuntimePlan {
            name: "demo".into(),
            cache_dir: PathBuf::from("/cache"),
            runtime: crate::spec::RuntimeConfig::default(),
            slurm: crate::spec::SlurmConfig::default(),
            ordered_services: vec![
                service("mutable", ImageSource::Remote("docker://foo:latest".into())),
                service(
                    "pinned",
                    ImageSource::Remote(
                        "docker://foo@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                            .into(),
                    ),
                ),
                service("local", ImageSource::LocalSqsh(PathBuf::from("/img.sqsh"))),
            ],
        };

        let mut findings = Vec::new();
        lint_image_reproducibility(&runtime_plan, &mut findings);
        assert_eq!(findings.len(), 1);
        let finding = &findings[0];
        assert_eq!(finding.code, "HPC007");
        assert_eq!(finding.level, LintLevel::Warning);
        assert_eq!(finding.service.as_deref(), Some("mutable"));
    }

    #[test]
    fn hpc007_flags_mutable_or_missing_image_tags() {
        // `:latest` and missing tags are mutable -> HPC007.
        assert!(!image_reference_is_reproducible("docker://foo:latest"));
        assert!(!image_reference_is_reproducible("docker://foo"));
        assert!(!image_reference_is_reproducible("foo:LATEST"));
        // Explicit version tags and digests are reproducible -> no HPC007.
        assert!(image_reference_is_reproducible("docker://foo:1.2.3"));
        assert!(image_reference_is_reproducible(
            "docker://foo@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        ));
        // A registry port must not be mistaken for a tag.
        assert!(!image_reference_is_reproducible(
            "docker://registry.example:5000/foo"
        ));
        assert!(image_reference_is_reproducible(
            "docker://registry.example:5000/foo:1.0"
        ));
        // Enroot's `#` registry separator is stripped before tag inspection.
        assert!(!image_reference_is_reproducible(
            "docker://registry.example#proj/app:latest"
        ));
        assert!(image_reference_is_reproducible(
            "docker://registry.example#proj/app:2.0"
        ));
    }

    #[test]
    fn split_mount_trims_parts_and_rejects_malformed() {
        // host/container are trimmed; the mode token must match `ro`/`rw` exactly.
        assert_eq!(
            split_mount("  /data : /mnt :ro"),
            Some(("/data", "/mnt", Some("ro")))
        );
        assert_eq!(split_mount("/data:/mnt"), Some(("/data", "/mnt", None)));
        // An unsupported mode token is rejected.
        assert_eq!(split_mount("/data:/mnt:private"), None);
        // A bare path with no container target has an invalid shape.
        assert_eq!(split_mount("/only-one"), None);
    }

    #[test]
    fn path_is_under_matches_self_and_descendants_only() {
        assert!(path_is_under("/scratch", "/scratch"));
        assert!(path_is_under("/scratch/job/data", "/scratch"));
        assert!(!path_is_under("/scratchpad", "/scratch"));
        assert!(!path_is_under("/home/user", "/scratch"));
    }

    #[test]
    fn host_looks_shared_uses_explicit_roots_when_provided() {
        let roots = vec!["/shared".to_string(), "/projects".to_string()];
        assert!(host_looks_shared("/shared/data", &roots));
        assert!(host_looks_shared("/projects", &roots));
        assert!(!host_looks_shared("/local/tmp", &roots));
    }

    #[test]
    fn hpc008_checks_resolved_placement_geometry_without_a_service_nodes_field() {
        let temp = tempfile::tempdir().expect("temporary project");
        let path = temp.path().join("compose.yaml");
        let yaml = r#"
runtime:
  backend: host
x-slurm:
  nodes: 4
  ntasks: 8
  ntasks_per_node: 2
  cpus_per_task: 2
services:
  worker:
    command: ["true"]
    x-slurm:
      ntasks: 5
      ntasks_per_node: 2
      cpus_per_task: 2
      placement:
        node_count: 2
"#;
        std::fs::write(&path, yaml).expect("compose fixture");
        let spec = crate::spec::ComposeSpec::load_with_interpolation_vars_from_str(
            &path,
            yaml,
            &Default::default(),
        )
        .expect("validated spec");
        let plan = crate::planner::build_plan(&path, spec).expect("planned geometry");
        let runtime = crate::runtime_plan::build_runtime_plan(&plan);
        assert!(runtime.ordered_services[0].slurm.nodes.is_none());
        assert!(
            crate::render::build_srun_command(&runtime.ordered_services[0])
                .contains(&"--nodes=2".into())
        );
        let mut findings = Vec::new();
        resource_checks::lint_task_geometry(&runtime, &mut findings);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].code, "HPC008");
        assert_eq!(findings[0].service.as_deref(), Some("worker"));
        assert!(findings[0].message.contains("ntasks(5)"));
        assert!(findings[0].message.contains("= 4"));
    }

    #[test]
    fn hpc009_flags_only_bare_memory_numbers() {
        assert!(value_is_bare_number("1000"));
        assert!(value_is_bare_number("1.5"));
        assert!(!value_is_bare_number("4G"));
        assert!(!value_is_bare_number("512M"));
        assert!(!value_is_bare_number(""));
        assert!(!value_is_bare_number("."));

        let mut findings = Vec::new();
        check_bare_memory_unit(Some("2000"), None, "x-slurm.mem", &mut findings);
        check_bare_memory_unit(Some("4G"), None, "x-slurm.mem", &mut findings);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].code, "HPC009");
        assert_eq!(findings[0].level, LintLevel::Warning);
        assert!(findings[0].message.contains("megabytes"));
    }

    #[test]
    fn hpc016_respects_pythonunbuffered_empty_or_zero_and_uses_stdbuf_o() {
        use std::path::PathBuf;

        use crate::runtime_plan::RuntimeService;
        use crate::spec::{
            PhaseSpec, RuntimeConfig, ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig,
        };

        let make_plan =
            |source: ImageSource, execution: ExecutionSpec, environment: Vec<(String, String)>| {
                let service = RuntimeService {
                    name: "trainer".into(),
                    runtime_image: PathBuf::from("/cache/trainer.sqsh"),
                    execution,
                    environment,
                    volumes: Vec::new(),
                    working_dir: None,
                    depends_on: Vec::new(),
                    readiness: None,
                    assertions: None,
                    failure_policy: ServiceFailurePolicy::default(),
                    placement: crate::planner::ServicePlacement::default(),
                    slurm: ServiceSlurmConfig::default(),
                    prepare: None,
                    source,
                };
                let phase = PhaseSpec {
                    name: "train".into(),
                    track: None,
                    enter: PhaseTriggerSpec::Log {
                        service: "trainer".into(),
                        pattern: "^epoch 1".into(),
                    },
                    exit: None,
                    expect_idle: Vec::new(),
                    min_seconds: None,
                    expect_seconds: None,
                    warn_after_seconds: None,
                    repeat: false,
                    expect_count: None,
                    watchdog: None,
                };
                RuntimePlan {
                    name: "hpc016-test".into(),
                    cache_dir: PathBuf::from("/cache"),
                    runtime: RuntimeConfig::default(),
                    slurm: SlurmConfig {
                        phases: vec![phase],
                        ..SlurmConfig::default()
                    },
                    ordered_services: vec![service],
                }
            };
        let run = |plan: &RuntimePlan| {
            let mut findings = Vec::new();
            lint_phase_log_buffering(plan, &mut findings);
            findings
        };

        // Native binary with PYTHONUNBUFFERED="" must still warn (empty disables it).
        let empty_unbuf = make_plan(
            ImageSource::Host,
            ExecutionSpec::Exec(vec!["/usr/local/bin/train-native".into()]),
            vec![("PYTHONUNBUFFERED".into(), String::new())],
        );
        assert_eq!(run(&empty_unbuf).len(), 1);
        assert_eq!(run(&empty_unbuf)[0].code, "HPC016");

        // Python image with explicit PYTHONUNBUFFERED=0 must NOT be suppressed.
        let py_zero = make_plan(
            ImageSource::Remote("docker://python:3.12".into()),
            ExecutionSpec::Exec(vec!["python".into(), "train.py".into()]),
            vec![("PYTHONUNBUFFERED".into(), "0".into())],
        );
        assert_eq!(run(&py_zero).len(), 1);
        assert_eq!(run(&py_zero)[0].code, "HPC016");

        // Python image with explicit PYTHONUNBUFFERED="" must NOT be suppressed.
        let py_empty = make_plan(
            ImageSource::Remote("docker://python:3.12".into()),
            ExecutionSpec::ImageDefault,
            vec![("PYTHONUNBUFFERED".into(), String::new())],
        );
        assert_eq!(run(&py_empty).len(), 1);

        // Python image without explicit override gets automatic PYTHONUNBUFFERED=1 -> no warning.
        let py_default = make_plan(
            ImageSource::Remote("docker://python:3.12".into()),
            ExecutionSpec::ImageDefault,
            Vec::new(),
        );
        assert!(run(&py_default).is_empty());

        // Bogus STDBUF env var must NOT suppress HPC016, while real _STDBUF_O=L suppresses it.
        let bogus_stdbuf = make_plan(
            ImageSource::Host,
            ExecutionSpec::Exec(vec!["/usr/local/bin/train-native".into()]),
            vec![("STDBUF".into(), "1".into())],
        );
        assert_eq!(run(&bogus_stdbuf).len(), 1);

        let real_stdbuf = make_plan(
            ImageSource::Host,
            ExecutionSpec::Exec(vec!["/usr/local/bin/train-native".into()]),
            vec![("_STDBUF_O".into(), "L".into())],
        );
        assert!(run(&real_stdbuf).is_empty());
    }
}
