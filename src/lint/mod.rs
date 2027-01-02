//! Opinionated static lint checks for hpc-compose specs.

mod resource_checks;

use std::sync::OnceLock;

use regex::Regex;

use crate::cluster::ClusterProfile;
use crate::domain::{MountParts, is_sensitive_name, split_mount_parts};
pub(crate) use crate::findings::{
    AnalysisLimitation, LintFinding, LintLevel, StaticAnalysis, SuggestedFix,
};
use crate::findings::{
    RULE_HPC001, RULE_HPC002, RULE_HPC003, RULE_HPC004, RULE_HPC005, RULE_HPC006, RULE_HPC007,
    RULE_HPC009, RULE_HPC015, RULE_HPC016, RULE_HPC017, RULE_HPC018, RULE_HPC019, RULE_HPC020,
    RULE_HPC021, RULE_HPC022, RULE_HPC900,
};
use crate::memory::{format_binary_bytes, parse_slurm_memory_request_bytes};
use crate::path_util::{cache_path_policy_issue, is_node_local_path};
use crate::planner::{ExecutionSpec, ImageSource, Plan};
use crate::runtime_plan::{RuntimePlan, service_allows_configured_scratch};
use crate::spec::{
    CommandSpec, ComposeSpec, DependencyCondition, EnvironmentSpec, MetricsCollector,
    PhaseTriggerSpec, ReadinessSpec, ScratchScope, ServiceFailureMode,
    contains_interpolation_reference, parse_slurm_time_limit,
};

const LOW_MEMORY_PER_CPU_BYTES: u64 = 512 * 1_024 * 1_024;
const HIGH_MEMORY_PER_CPU_BYTES: u64 = 512 * 1_024 * 1_024 * 1_024;
const SLURM_DEFAULT_MAX_STEP_COUNT: u64 = 40_000;
const METRICS_STEP_BUDGET_WARNING_THRESHOLD: u64 = 30_000;
const SLURM_DEFAULT_MAX_SCRIPT_SIZE_MB: f64 = 4.0;
/// Warn once the estimated rendered batch script exceeds 3.5 MB (~730+ services),
/// approaching Slurm's default 4 MB `max_script_size`.
const BATCH_SCRIPT_SIZE_WARNING_THRESHOLD_BYTES: usize = 3_500_000;
const BASE_BATCH_SCRIPT_OVERHEAD_BYTES: usize = 67_000;
const MULTI_NODE_METRICS_OVERHEAD_BYTES: usize = 83_000;
const PER_SERVICE_SCRIPT_OVERHEAD_BYTES: usize = 4_700;

/// Whether lint findings are being produced for a single compose file (where
/// `lint --fix` can rewrite the file directly) or a layered multi-file `-f`
/// stack (where `lint --fix` cannot pick one owning file safely).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LintFixScope {
    SingleFile,
    MultiFile,
}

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
    lint_dependency_readiness(plan, findings);
    lint_implicit_dependency_condition(plan, fix_scope, findings);
    lint_memory_cpu_ratio(plan, findings);
    lint_bare_memory_units(plan, runtime_plan, findings);
    lint_ignore_shared_writes(plan, runtime_plan, cluster_profile, findings);
    lint_cache_path_policy(runtime_plan, findings);
    lint_node_local_volumes(runtime_plan, findings);
    lint_image_reproducibility(runtime_plan, findings);
    lint_metrics_step_budget(runtime_plan, findings);
    lint_phase_log_buffering(runtime_plan, findings);
    lint_read_only_writable_scratch(runtime_plan, findings);
    lint_missing_complete_on(runtime_plan, fix_scope, findings);
    lint_batch_script_size(runtime_plan, findings);
    check_service_name_as_hostname_with_raw(plan, raw_spec, findings);
    if let Some(raw) = raw_spec {
        lint_plaintext_secrets(raw, findings);
        lint_script_double_dollar_vars(raw, findings);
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

fn lint_dependency_readiness(plan: &Plan, findings: &mut Vec<LintFinding>) {
    for service in &plan.ordered_services {
        for dependency in &service.depends_on {
            // Implicit edges are already reported by HPC006 (fixable); avoid
            // firing both HPC001 and HPC006 redundantly on the same edge.
            if dependency.implicit || dependency.condition != DependencyCondition::ServiceStarted {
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
            findings.push(LintFinding::from_rule(
                RULE_HPC001,
                message,
                Some(service.name.clone()),
                Some(format!(
                    "services.{}.depends_on.{}",
                    service.name, dependency.name
                )),
                Some(recommendation.to_string()),
            ));
        }
    }
}

const MULTI_FILE_FIX_GUIDANCE: &str =
    "Run `lint --fix` on the owning base or overlay file directly.";

/// HPC006: `depends_on` edges whose condition is implicit (list-form or
/// mapping form without an explicit `condition:` key). The fix makes the
/// implicit `service_started` default explicit, which is semantics-preserving.
fn lint_implicit_dependency_condition(
    plan: &Plan,
    fix_scope: LintFixScope,
    findings: &mut Vec<LintFinding>,
) {
    for service in &plan.ordered_services {
        for dependency in &service.depends_on {
            if !dependency.implicit {
                continue;
            }
            let condition = dependency.condition.as_str();
            let upstream_has_readiness = plan
                .ordered_services
                .iter()
                .find(|candidate| candidate.name == dependency.name)
                .is_some_and(|upstream| upstream.readiness.is_some());
            let fix_suffix = match fix_scope {
                LintFixScope::SingleFile => "`lint --fix` writes the current default for you.",
                LintFixScope::MultiFile => MULTI_FILE_FIX_GUIDANCE,
            };
            let (message, recommendation) = if upstream_has_readiness {
                (
                    format!(
                        "service '{}' depends on '{}' without an explicit condition; it currently resolves to '{}' (waits for launch, not the upstream readiness probe)",
                        service.name, dependency.name, condition
                    ),
                    format!(
                        "Make the condition explicit so author intent is unambiguous (use service_healthy to wait for the upstream readiness probe, or service_completed_successfully for one-shot dependencies). {fix_suffix}"
                    ),
                )
            } else {
                (
                    format!(
                        "service '{}' depends on '{}' without an explicit condition; it currently resolves to '{}'",
                        service.name, dependency.name, condition
                    ),
                    format!(
                        "Make the condition explicit so author intent is unambiguous. {fix_suffix}"
                    ),
                )
            };
            let field = Some(format!(
                "services.{}.depends_on.{}",
                service.name, dependency.name
            ));
            let finding = match fix_scope {
                LintFixScope::SingleFile => LintFinding::from_rule_with_fix(
                    RULE_HPC006,
                    message,
                    Some(service.name.clone()),
                    field,
                    recommendation,
                    SuggestedFix::DependsOnCondition {
                        service: service.name.clone(),
                        dependency: dependency.name.clone(),
                        condition: condition.to_string(),
                    },
                ),
                LintFixScope::MultiFile => LintFinding::from_rule(
                    RULE_HPC006,
                    message,
                    Some(service.name.clone()),
                    field,
                    Some(recommendation),
                ),
            };
            findings.push(finding);
        }
    }
}

/// Result of detecting a server + finite-client workflow missing `slurm.complete_on`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MissingCompleteOnAnalysis {
    /// Persistent/server-like services (observable readiness probe, depended on
    /// via `service_healthy`, and never awaited via `service_completed_successfully`).
    pub(crate) persistent_services: Vec<String>,
    /// Client/sink services with no dependents and no observable readiness probe.
    pub(crate) sink_services: Vec<String>,
    /// Unambiguous `--fix` driver when there is exactly one sink service and
    /// every other service in the spec is depended on.
    pub(crate) unambiguous_driver: Option<String>,
    /// Configured `slurm.time` limit string, if present.
    pub(crate) walltime: Option<String>,
}

impl MissingCompleteOnAnalysis {
    pub(crate) fn servers_label(&self) -> String {
        if self.persistent_services.len() == 1 {
            format!("service '{}'", self.persistent_services[0])
        } else {
            let joined = self
                .persistent_services
                .iter()
                .map(|name| format!("'{name}'"))
                .collect::<Vec<_>>()
                .join(", ");
            format!("services {joined}")
        }
    }

    pub(crate) fn clients_label(&self) -> String {
        self.sink_services
            .iter()
            .map(|name| format!("'{name}'"))
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub(crate) fn wait_clause(&self) -> String {
        match self.walltime.as_deref() {
            Some(time) => format!("until slurm.time ({time})"),
            None => "until the Slurm time limit (slurm.time)".to_string(),
        }
    }
}

fn has_observable_readiness(readiness: Option<&ReadinessSpec>) -> bool {
    matches!(
        readiness,
        Some(ReadinessSpec::Tcp { .. } | ReadinessSpec::Http { .. } | ReadinessSpec::Log { .. })
    )
}

/// Detects specs that pair at least one persistent/server-like service
/// (observable TCP/HTTP/log `readiness` probe with `service_healthy`
/// dependents) with finite client sink service(s) without `slurm.complete_on`.
pub(crate) fn detect_missing_complete_on(
    runtime_plan: &RuntimePlan,
) -> Option<MissingCompleteOnAnalysis> {
    if !runtime_plan.slurm.complete_on_services().is_empty()
        || runtime_plan.ordered_services.len() < 2
    {
        return None;
    }

    let mut has_any_dependent = std::collections::BTreeSet::new();
    let mut has_healthy_dependent = std::collections::BTreeSet::new();
    let mut has_completed_dependent = std::collections::BTreeSet::new();

    for service in &runtime_plan.ordered_services {
        for dep in &service.depends_on {
            has_any_dependent.insert(dep.name.as_str());
            match dep.condition {
                DependencyCondition::ServiceHealthy => {
                    has_healthy_dependent.insert(dep.name.as_str());
                }
                DependencyCondition::ServiceCompletedSuccessfully => {
                    has_completed_dependent.insert(dep.name.as_str());
                }
                DependencyCondition::ServiceStarted => {}
            }
        }
    }

    let persistent_services: Vec<String> = runtime_plan
        .ordered_services
        .iter()
        .filter(|svc| {
            has_observable_readiness(svc.readiness.as_ref())
                && has_healthy_dependent.contains(svc.name.as_str())
                && !has_completed_dependent.contains(svc.name.as_str())
        })
        .map(|svc| svc.name.clone())
        .collect();
    if persistent_services.is_empty() {
        return None;
    }

    let sink_services: Vec<String> = runtime_plan
        .ordered_services
        .iter()
        .filter(|svc| {
            !has_any_dependent.contains(svc.name.as_str())
                && !has_observable_readiness(svc.readiness.as_ref())
        })
        .map(|svc| svc.name.clone())
        .collect();
    if sink_services.is_empty() {
        return None;
    }

    let unambiguous_driver = if sink_services.len() == 1 {
        let candidate = &sink_services[0];
        let all_others_depended_on = runtime_plan
            .ordered_services
            .iter()
            .all(|svc| svc.name == *candidate || has_any_dependent.contains(svc.name.as_str()));
        all_others_depended_on.then(|| candidate.clone())
    } else {
        None
    };

    Some(MissingCompleteOnAnalysis {
        persistent_services,
        sink_services,
        unambiguous_driver,
        walltime: runtime_plan.slurm.time.clone(),
    })
}

/// HPC020: warns when a server-like service with an observable readiness probe
/// is paired with finite client service(s) without `slurm.complete_on`, so the
/// allocation would keep running until `slurm.time` after the client exits.
fn lint_missing_complete_on(
    runtime_plan: &RuntimePlan,
    fix_scope: LintFixScope,
    findings: &mut Vec<LintFinding>,
) {
    let Some(info) = detect_missing_complete_on(runtime_plan) else {
        return;
    };
    let servers = info.servers_label();
    let clients = info.clients_label();
    let wait_clause = info.wait_clause();
    let message = format!(
        "{servers} defines a readiness probe with service_healthy dependent(s) and no slurm.complete_on; after {clients} finishes, the allocation will keep running {wait_clause}"
    );
    let service =
        (info.persistent_services.len() == 1).then(|| info.persistent_services[0].clone());
    let finding = match info.unambiguous_driver {
        Some(driver) => {
            let fix_suffix = match fix_scope {
                LintFixScope::SingleFile => "`lint --fix` can write this for you.",
                LintFixScope::MultiFile => MULTI_FILE_FIX_GUIDANCE,
            };
            let recommendation = format!(
                "Add `slurm.complete_on: {driver}` so the supervisor stops persistent companion service(s) once '{driver}' finishes. {fix_suffix}"
            );
            match fix_scope {
                LintFixScope::SingleFile => LintFinding::from_rule_with_fix(
                    RULE_HPC020,
                    message,
                    service,
                    Some("slurm.complete_on".to_string()),
                    recommendation,
                    SuggestedFix::CompleteOn { service: driver },
                ),
                LintFixScope::MultiFile => LintFinding::from_rule(
                    RULE_HPC020,
                    message,
                    service,
                    Some("slurm.complete_on".to_string()),
                    Some(recommendation),
                ),
            }
        }
        None => {
            let recommendation = format!(
                "Add `slurm.complete_on: [{}]` (or list the driving client service(s)) so the allocation ends cleanly once the client finishes.",
                info.sink_services.join(", ")
            );
            LintFinding::from_rule(
                RULE_HPC020,
                message,
                service,
                Some("slurm.complete_on".to_string()),
                Some(recommendation),
            )
        }
    };
    findings.push(finding);
}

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
fn lint_batch_script_size(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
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

const HPC022_RECOMMENDATION: &str = "Use `127.0.0.1` for services sharing a node, or `${HPC_COMPOSE_PRIMARY_NODE}` in multi-node allocations targeting the primary node.";

/// URL schemes whose authority segment is a container image, bucket, or local
/// path rather than a network service hostname.
const NON_NETWORK_HOST_SCHEMES: &[&str] = &[
    "file",
    "docker",
    "dockerd",
    "docker-daemon",
    "podman",
    "oci",
    "oci-archive",
    "docker-archive",
    "oras",
    "shub",
    "library",
    "s3",
    "gs",
    "hf",
];

/// HPC022: warns when a service's environment, command, or script uses a
/// sibling service name as a Docker Compose-style network hostname.
#[cfg_attr(not(test), allow(dead_code))]
fn check_service_name_as_hostname(plan: &Plan, findings: &mut Vec<LintFinding>) {
    check_service_name_as_hostname_with_raw(plan, None, findings);
}

fn check_service_name_as_hostname_with_raw(
    plan: &Plan,
    raw_spec: Option<&ComposeSpec>,
    findings: &mut Vec<LintFinding>,
) {
    if plan.ordered_services.len() < 2 {
        return;
    }

    let candidate_names: std::collections::BTreeSet<&str> = plan
        .ordered_services
        .iter()
        .map(|svc| svc.name.as_str())
        .filter(|name| {
            !name.is_empty()
                && !name.eq_ignore_ascii_case("localhost")
                && name.parse::<std::net::IpAddr>().is_err()
        })
        .collect();
    if candidate_names.is_empty() {
        return;
    }

    for service in &plan.ordered_services {
        let emit = |findings: &mut Vec<LintFinding>, field: String, target: &str| {
            findings.push(LintFinding::from_rule(
                RULE_HPC022,
                format!(
                    "service '{}' references sibling service '{}' as a network hostname in {field}; services in one Slurm allocation share the node network rather than Docker Compose DNS",
                    service.name, target
                ),
                Some(service.name.clone()),
                Some(field),
                Some(HPC022_RECOMMENDATION.to_string()),
            ));
        };

        for (key, value) in &service.environment {
            let mut matched = std::collections::BTreeSet::new();
            find_service_hostname_refs(value, &service.name, &candidate_names, &mut matched);
            for target in matched {
                emit(
                    findings,
                    format!("services.{}.environment.{key}", service.name),
                    target,
                );
            }
        }

        let exec_is_script = raw_spec
            .and_then(|raw| raw.services.get(&service.name))
            .is_some_and(|raw_svc| raw_svc.script.is_some())
            || matches!(
                &service.execution,
                ExecutionSpec::Exec(argv)
                    if argv.len() == 3
                        && argv[0] == "/bin/sh"
                        && argv[1] == "-lc"
                        && argv[2].contains('\n')
            );
        let exec_field = if exec_is_script {
            format!("services.{}.script", service.name)
        } else {
            format!("services.{}.command", service.name)
        };

        let mut exec_matched = std::collections::BTreeSet::new();
        match &service.execution {
            ExecutionSpec::ImageDefault => {}
            ExecutionSpec::Shell(cmd) => {
                find_service_hostname_refs(cmd, &service.name, &candidate_names, &mut exec_matched);
            }
            ExecutionSpec::Exec(argv) => {
                for arg in argv {
                    find_service_hostname_refs(
                        arg,
                        &service.name,
                        &candidate_names,
                        &mut exec_matched,
                    );
                }
            }
        }
        for target in exec_matched {
            emit(findings, exec_field.clone(), target);
        }
    }
}

/// Scans `text` for Docker Compose-style hostname references to any sibling
/// service name in `candidate_names` (excluding `current_service`).
fn find_service_hostname_refs<'a>(
    text: &str,
    current_service: &str,
    candidate_names: &std::collections::BTreeSet<&'a str>,
    matched: &mut std::collections::BTreeSet<&'a str>,
) {
    // Pass 1: URL authority form (`scheme://[userinfo@]<other>[:port][/|?|#|end]`).
    let bytes = text.as_bytes();
    let mut search_from = 0;
    while let Some(rel) = text[search_from..].find("://") {
        let sep = search_from + rel;
        search_from = sep + 3;

        // Extract valid RFC 3986 scheme immediately preceding `://`.
        let mut scheme_start = sep;
        while scheme_start > 0 {
            let b = bytes[scheme_start - 1];
            if b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.') {
                scheme_start -= 1;
            } else {
                break;
            }
        }
        let scheme = &text[scheme_start..sep];
        if scheme.is_empty()
            || !scheme.as_bytes()[0].is_ascii_alphabetic()
            || NON_NETWORK_HOST_SCHEMES
                .iter()
                .any(|skip| scheme.eq_ignore_ascii_case(skip))
        {
            continue;
        }

        let after_sep = &text[sep + 3..];
        let token_end = after_sep
            .find(|ch: char| {
                ch.is_whitespace()
                    || matches!(
                        ch,
                        '\'' | '"' | '`' | ',' | ';' | ')' | ']' | '}' | '>' | '<' | '\\'
                    )
            })
            .unwrap_or(after_sep.len());
        let after_scheme = &after_sep[..token_end];
        let authority_end = after_scheme
            .find(['/', '?', '#'])
            .unwrap_or(after_scheme.len());
        let authority = &after_scheme[..authority_end];
        let hostport = authority
            .rsplit_once('@')
            .map_or(authority, |(_, host)| host);
        if hostport.is_empty() || hostport.starts_with('[') {
            continue;
        }
        let (host, port_valid) = match hostport.split_once(':') {
            Some((h, port)) => (
                h,
                port.is_empty() || is_valid_port_digits(port) || port.starts_with('$'),
            ),
            None => (hostport, true),
        };
        if port_valid
            && host != current_service
            && let Some(&canonical) = candidate_names.get(host)
        {
            matched.insert(canonical);
        }
    }

    // Pass 2: bare `<other>:<port>` (or `user@<other>:<port>`) at token boundaries.
    for &candidate in candidate_names {
        if candidate == current_service {
            continue;
        }
        let needle_len = candidate.len();
        let mut offset = 0;
        while let Some(rel) = text[offset..].find(candidate) {
            let start = offset + rel;
            let after_name = start + needle_len;
            offset = after_name;

            if bytes.get(after_name) != Some(&b':') {
                continue;
            }
            if !has_hostport_left_boundary(bytes, start) {
                continue;
            }
            let port_start = after_name + 1;
            let mut port_end = port_start;
            while port_end < bytes.len() && bytes[port_end].is_ascii_digit() {
                port_end += 1;
            }
            let port_str = &text[port_start..port_end];
            if !is_valid_port_digits(port_str) {
                continue;
            }
            if !has_hostport_right_boundary(bytes, port_end) {
                continue;
            }
            matched.insert(candidate);
            break;
        }
    }
}

fn is_valid_port_digits(port: &str) -> bool {
    (1..=5).contains(&port.len())
        && port.bytes().all(|b| b.is_ascii_digit())
        && port.parse::<u16>().is_ok_and(|num| num > 0)
}

fn has_hostport_left_boundary(bytes: &[u8], start: usize) -> bool {
    if start == 0 {
        return true;
    }
    let prev = bytes[start - 1];
    // Reject shell parameter expansion `${name:offset:len}`.
    if prev == b'{' && start >= 2 && bytes[start - 2] == b'$' {
        return false;
    }
    prev.is_ascii_whitespace()
        || matches!(
            prev,
            b'=' | b'"' | b'\'' | b'`' | b'(' | b'[' | b'{' | b',' | b';' | b'@'
        )
}

fn has_hostport_right_boundary(bytes: &[u8], end: usize) -> bool {
    let Some(&next) = bytes.get(end) else {
        return true;
    };
    next.is_ascii_whitespace()
        || matches!(
            next,
            b'"' | b'\''
                | b'`'
                | b')'
                | b']'
                | b'}'
                | b','
                | b';'
                | b'/'
                | b'?'
                | b'#'
                | b'&'
                | b'|'
        )
}

/// HPC019: warns when `services.<svc>.read_only: true` is configured without
/// `slurm.scratch` or a writable `/tmp` bind mount, which commonly causes
/// `EROFS` failures in Python `tempfile`, PyTorch, or Triton caches.
fn lint_read_only_writable_scratch(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for service in &runtime_plan.ordered_services {
        if !service.read_only {
            continue;
        }
        let has_scratch = runtime_plan.slurm.scratch.is_some()
            && crate::runtime_plan::service_allows_configured_scratch(service);
        let has_writable_tmp = service.volumes.iter().any(|mount| {
            let Some((_, container, mode)) = split_mount(mount) else {
                return false;
            };
            let is_ro = mode.is_some_and(|m| m.split(',').any(|tok| tok == "ro"));
            !is_ro && (container == "/tmp" || container.starts_with("/tmp/"))
        });
        if !has_scratch && !has_writable_tmp {
            findings.push(LintFinding::from_rule(
                RULE_HPC019,
                format!(
                    "service '{}' sets read_only: true without slurm.scratch or a writable /tmp mount; temporary writes (Python tempfile, Triton, PyTorch caches) may fail with EROFS",
                    service.name
                ),
                Some(service.name.clone()),
                Some(format!("services.{}.read_only", service.name)),
                Some(
                    "Configure top-level `slurm.scratch` or mount a writable `/tmp` volume (e.g. `./tmp:/tmp:rw`) when running with `read_only: true`."
                        .to_string(),
                ),
            ));
        }
    }
}

/// HPC004: `slurm.cache_dir` resolves under a node-local root. Advisory:
/// the right replacement is cluster-specific, so this is not auto-fixable.
fn lint_cache_path_policy(runtime_plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    if let Some(issue) = cache_path_policy_issue(&runtime_plan.cache_dir) {
        findings.push(LintFinding::from_rule(
            RULE_HPC004,
            issue,
            None,
            Some("slurm.cache_dir".to_string()),
            Some(
                "Set slurm.cache_dir to a shared workspace or another filesystem visible from both login and compute nodes. This finding is advisory; `lint --fix` will not rewrite paths."
                    .to_string(),
            ),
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
            findings.push(LintFinding::from_rule(
                RULE_HPC005,
                format!(
                    "service '{}' mounts host path '{}' which is typically node-local and not visible from compute nodes",
                    service.name, host
                ),
                Some(service.name.clone()),
                Some(format!("services.{}.volumes", service.name)),
                Some(
                    "Move the host path under shared storage visible from both login and compute nodes, or use job-local scratch. This finding is advisory; `lint --fix` will not rewrite paths."
                        .to_string(),
                ),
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
        findings.push(LintFinding::from_rule(
            RULE_HPC007,
            format!(
                "service '{}' uses image '{}' which relies on a mutable or missing tag",
                service.name, reference
            ),
            Some(service.name.clone()),
            Some(format!("services.{}.image", service.name)),
            Some(
                "Pin the image by digest (e.g. repo/name@sha256:...), or at least an explicit non-`latest` version tag, for reproducible runs. This finding is advisory; `lint --fix` will not rewrite image references."
                    .to_string(),
            ),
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
            findings.push(LintFinding::from_rule(
                RULE_HPC003,
                format!(
                    "service '{}' ignores failures but has a writable mount from '{}' to '{}'",
                    service.name, host, container
                ),
                Some(service.name.clone()),
                Some(format!("services.{}.volumes", service.name)),
                Some(
                    "Use a read-only mount, write to job-local scratch, or avoid mode=ignore for services that can mutate shared state."
                        .to_string(),
                ),
            ));
        }
        if let Some(scratch) = &plan.slurm.scratch
            && scratch.scope == ScratchScope::Shared
            && service_allows_configured_scratch(service)
        {
            findings.push(LintFinding::from_rule(
                RULE_HPC003,
                format!(
                    "service '{}' ignores failures while shared scratch is enabled",
                    service.name
                ),
                Some(service.name.clone()),
                Some("slurm.scratch".to_string()),
                Some(
                    "Disable service scratch for this sidecar or avoid mode=ignore when it writes to shared scratch."
                        .to_string(),
                ),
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

const HPC017_RECOMMENDATION: &str = "Move credentials out of the compose file into a top-level `secrets:` declaration (`file:` or `env:`) or an ignored `.env` file and reference them via `${VAR}` interpolation.";

/// HPC017: detects hardcoded plaintext credentials written literally into the
/// pre-interpolation compose spec. Never echoes the matched secret value.
fn lint_plaintext_secrets(raw_spec: &ComposeSpec, findings: &mut Vec<LintFinding>) {
    for (key, value) in iter_raw_environment(&raw_spec.environment) {
        check_raw_env_entry(None, &format!("environment.{key}"), key, value, findings);
    }
    for (key, value) in &raw_spec.slurm.env {
        check_raw_env_entry(None, &format!("slurm.env.{key}"), key, value, findings);
    }
    for (service_name, service) in &raw_spec.services {
        for (key, value) in iter_raw_environment(&service.environment) {
            check_raw_env_entry(
                Some(service_name),
                &format!("services.{service_name}.environment.{key}"),
                key,
                value,
                findings,
            );
        }
        for (key, value) in &service.slurm.env {
            check_raw_env_entry(
                Some(service_name),
                &format!("services.{service_name}.slurm.env.{key}"),
                key,
                value,
                findings,
            );
        }
        if let Some(prepare) = service.prepare.as_ref() {
            for (key, value) in iter_raw_environment(&prepare.env) {
                check_raw_env_entry(
                    Some(service_name),
                    &format!("services.{service_name}.prepare.env.{key}"),
                    key,
                    value,
                    findings,
                );
            }
            for (index, cmd) in prepare.commands.iter().enumerate() {
                check_raw_text_secret(
                    Some(service_name),
                    &format!("services.{service_name}.prepare.commands[{index}]"),
                    cmd,
                    findings,
                );
            }
        }
        if let Some(script) = service.script.as_deref() {
            check_raw_text_secret(
                Some(service_name),
                &format!("services.{service_name}.script"),
                script,
                findings,
            );
        }
        if let Some(command) = service.command.as_ref() {
            check_raw_command_spec(
                service_name,
                &format!("services.{service_name}.command"),
                command,
                findings,
            );
        }
        if let Some(entrypoint) = service.entrypoint.as_ref() {
            check_raw_command_spec(
                service_name,
                &format!("services.{service_name}.entrypoint"),
                entrypoint,
                findings,
            );
        }
        if let Some(ReadinessSpec::Http { url, .. }) = service.readiness.as_ref() {
            check_raw_text_secret(
                Some(service_name),
                &format!("services.{service_name}.readiness.url"),
                url,
                findings,
            );
        }
        if let Some(prologue) = service.slurm.prologue.as_ref() {
            check_raw_text_secret(
                Some(service_name),
                &format!("services.{service_name}.slurm.prologue"),
                &prologue.script,
                findings,
            );
        }
        if let Some(epilogue) = service.slurm.epilogue.as_ref() {
            check_raw_text_secret(
                Some(service_name),
                &format!("services.{service_name}.slurm.epilogue"),
                &epilogue.script,
                findings,
            );
        }
        for (index, hook) in service.slurm.hooks.iter().enumerate() {
            check_raw_text_secret(
                Some(service_name),
                &format!("services.{service_name}.slurm.hooks[{index}].script"),
                &hook.script,
                findings,
            );
        }
    }
}

/// HPC018: warns when a `script:` body contains `$$VAR` or `$${VAR}`. Because
/// `script:` is never submit-host interpolated, `$$` is passed verbatim to
/// `/bin/sh -lc` where POSIX shell expands `$$` to the subshell PID instead of
/// a literal `$`.
fn lint_script_double_dollar_vars(raw_spec: &ComposeSpec, findings: &mut Vec<LintFinding>) {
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

fn check_raw_command_spec(
    service_name: &str,
    field: &str,
    command: &CommandSpec,
    findings: &mut Vec<LintFinding>,
) {
    match command {
        CommandSpec::String(text) => {
            check_raw_text_secret(Some(service_name), field, text, findings);
        }
        CommandSpec::Vec(argv) => {
            for arg in argv {
                if check_raw_text_secret(Some(service_name), field, arg, findings) {
                    break;
                }
            }
        }
    }
}

fn iter_raw_environment(env: &EnvironmentSpec) -> Vec<(&str, &str)> {
    match env {
        EnvironmentSpec::None => Vec::new(),
        EnvironmentSpec::Map(map) => map.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect(),
        EnvironmentSpec::List(items) => items
            .iter()
            .filter_map(|item| item.split_once('='))
            .collect(),
    }
}

fn check_raw_env_entry(
    service: Option<&str>,
    field: &str,
    key: &str,
    raw_value: &str,
    findings: &mut Vec<LintFinding>,
) {
    if let Some(kind) = detect_high_confidence_secret_text(raw_value) {
        findings.push(LintFinding::from_rule(
            RULE_HPC017,
            format!("{field} appears to contain {kind} written directly in the compose spec"),
            service.map(str::to_string),
            Some(field.to_string()),
            Some(HPC017_RECOMMENDATION.to_string()),
        ));
        return;
    }
    if is_credential_env_key(key) && is_literal_secret_value(raw_value) {
        findings.push(LintFinding::from_rule(
            RULE_HPC017,
            format!(
                "{field} sets a literal value for sensitive environment variable '{key}' in the compose spec"
            ),
            service.map(str::to_string),
            Some(field.to_string()),
            Some(HPC017_RECOMMENDATION.to_string()),
        ));
    }
}

fn check_raw_text_secret(
    service: Option<&str>,
    field: &str,
    raw_text: &str,
    findings: &mut Vec<LintFinding>,
) -> bool {
    let Some(kind) = detect_high_confidence_secret_text(raw_text) else {
        return false;
    };
    findings.push(LintFinding::from_rule(
        RULE_HPC017,
        format!("{field} appears to contain {kind} written directly in the compose spec"),
        service.map(str::to_string),
        Some(field.to_string()),
        Some(HPC017_RECOMMENDATION.to_string()),
    ));
    true
}

fn is_credential_env_key(key: &str) -> bool {
    if !is_sensitive_name(key) {
        return false;
    }
    let upper = key.to_ascii_uppercase();
    // Common ML/tokenizer knobs contain the substring "TOKEN" without holding credentials.
    !(upper.contains("TOKENIZER")
        || upper.ends_with("_TOKENS")
        || upper.ends_with("_TOKEN_COUNT")
        || upper.ends_with("_TOKEN_LIMIT")
        || upper.ends_with("_TOKEN_BUDGET"))
}

fn is_literal_secret_value(raw_value: &str) -> bool {
    let trimmed = raw_value.trim();
    if trimmed.is_empty() || contains_interpolation_reference(trimmed) {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "true" | "false" | "yes" | "no" | "on" | "off" | "none" | "null" | "unused"
    ) {
        return false;
    }
    // Purely numeric toggles/limits (e.g. `0`, `1`, `3600`) are not credentials.
    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    // Obvious angle-bracket or ALL_CAPS_PLACEHOLDER templates are not real secrets.
    if (trimmed.starts_with('<') && trimmed.ends_with('>'))
        || lower.starts_with("replace_with_")
        || lower.starts_with("your_")
    {
        return false;
    }
    true
}

fn detect_high_confidence_secret_text(text: &str) -> Option<&'static str> {
    static PATTERNS: OnceLock<Vec<(Regex, &'static str)>> = OnceLock::new();
    let patterns = PATTERNS.get_or_init(|| {
        vec![
            (
                Regex::new(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----").expect("valid pem regex"),
                "an embedded private key",
            ),
            (
                Regex::new(r"\bhf_[A-Za-z0-9]{16,}\b").expect("valid hf regex"),
                "a hardcoded HuggingFace token",
            ),
            (
                Regex::new(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b")
                    .expect("valid github regex"),
                "a hardcoded GitHub token",
            ),
            (
                Regex::new(r"\bsk-[A-Za-z0-9_-]{20,}\b").expect("valid api key regex"),
                "a hardcoded API secret key",
            ),
            (
                Regex::new(r"\bAKIA[0-9A-Z]{16}\b").expect("valid aws regex"),
                "a hardcoded AWS access key",
            ),
        ]
    });
    for (regex, label) in patterns {
        if regex.is_match(text) {
            return Some(label);
        }
    }
    static URL_CREDS: OnceLock<Regex> = OnceLock::new();
    let url_creds = URL_CREDS.get_or_init(|| {
        Regex::new(r#"[A-Za-z][A-Za-z0-9+.-]*://[^\s/@:$'"]+:([^\s/@$'"]+)@[^\s'"]+"#)
            .expect("valid url credential regex")
    });
    for captures in url_creds.captures_iter(text) {
        if let Some(pass) = captures.get(1) {
            let password = pass.as_str();
            if !(password.starts_with('<') && password.ends_with('>')) {
                return Some("inline URL credentials");
            }
        }
    }
    None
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
            read_only: false,
            name: "sidecar".into(),
            image: ImageSource::Host,
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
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
                read_only: false,
                name: name.into(),
                runtime_image: PathBuf::from("/cache/x.sqsh"),
                execution: crate::planner::ExecutionSpec::ImageDefault,
                environment: Vec::new(),
                volumes: Vec::new(),
                working_dir: None,
                wrap: None,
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
slurm:
  nodes: 4
  ntasks: 8
  ntasks_per_node: 2
  cpus_per_task: 2
services:
  worker:
    command: ["true"]
    slurm:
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
        check_bare_memory_unit(Some("2000"), None, "slurm.mem", &mut findings);
        check_bare_memory_unit(Some("4G"), None, "slurm.mem", &mut findings);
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
                    read_only: false,
                    name: "trainer".into(),
                    runtime_image: PathBuf::from("/cache/trainer.sqsh"),
                    execution,
                    environment,
                    volumes: Vec::new(),
                    working_dir: None,
                    wrap: None,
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
                    min: None,
                    expect: None,
                    warn_after: None,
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

    #[test]
    fn hpc017_flags_hardcoded_secrets_without_echoing_secret_values() {
        let mut raw: ComposeSpec = serde_norway::from_str(
            r#"
name: secret-leak-test
services:
  app:
    image: python:3.12
    environment:
      HF_TOKEN: "hf_1234567890abcdefghijklmnop"
      DB_PASSWORD: "super-secret-db-pass"
      SAFE_TOKEN: "${MY_TOKEN:?required}"
      TOKENIZERS_PARALLELISM: "false"
      MAX_TOKENS: "512"
      DATABASE_URL: "postgresql://etl:secretpass123@127.0.0.1:5432/db"
      SAFE_URL: "postgresql://etl:${DB_PASS}@127.0.0.1:5432/db"
    script: |
      echo "using sk-proj1234567890abcdefghijkl"
"#,
        )
        .expect("parse compose");
        let mut findings = Vec::new();
        lint_plaintext_secrets(&raw, &mut findings);

        let fields: Vec<_> = findings
            .iter()
            .map(|f| (f.code.as_str(), f.field.as_deref().unwrap_or("")))
            .collect();
        assert_eq!(
            fields,
            vec![
                ("HPC017", "services.app.environment.DATABASE_URL"),
                ("HPC017", "services.app.environment.DB_PASSWORD"),
                ("HPC017", "services.app.environment.HF_TOKEN"),
                ("HPC017", "services.app.script"),
            ]
        );
        for finding in &findings {
            assert!(!finding.message.contains("hf_1234567890"));
            assert!(!finding.message.contains("super-secret-db-pass"));
            assert!(!finding.message.contains("secretpass123"));
            assert!(!finding.message.contains("sk-proj1234567890"));
        }

        // Interpolated and placeholder/boolean values must not trigger HPC017.
        raw.services.clear();
        let clean: ComposeSpec = serde_norway::from_str(
            r#"
name: clean-test
services:
  app:
    image: python:3.12
    environment:
      HF_TOKEN: "${hf_token}"
      API_KEY: "$API_KEY"
      AUTH_ENABLED: "false"
      TOKENIZERS_PARALLELISM: "false"
      OPENAI_API_KEY: "unused"
      EXAMPLE_PASS: "<password>"
"#,
        )
        .expect("parse clean compose");
        let mut clean_findings = Vec::new();
        lint_plaintext_secrets(&clean, &mut clean_findings);
        assert!(clean_findings.is_empty(), "{clean_findings:?}");

        // Entrypoint, readiness URL, healthcheck, and hooks must also be scanned.
        let extra: ComposeSpec = serde_norway::from_str(
            r#"
name: extra-secret-fields
services:
  app:
    image: python:3.12
    entrypoint: ["/bin/sh", "-c", "export T=hf_1234567890abcdefghijklmnop"]
    readiness:
      type: http
      url: "https://svc:topsecret123@127.0.0.1:8080/health"
    healthcheck:
      test: ["CMD", "curl", "-f", "https://hc:otherpass456@127.0.0.1:8080/health"]
    slurm:
      prologue: "curl -H 'Authorization: Bearer sk-proj1234567890abcdefghijkl' https://example.com"
      epilogue: "echo AKIAIOSFODNN7EXAMPLE"
      hooks:
        - on: restart
          script: "echo ghp_1234567890abcdefghijklmnop"
"#,
        )
        .expect("parse extra compose");
        let mut extra_findings = Vec::new();
        lint_plaintext_secrets(&extra, &mut extra_findings);
        let extra_fields: Vec<&str> = extra_findings
            .iter()
            .filter_map(|f| f.field.as_deref())
            .collect();
        assert_eq!(
            extra_fields,
            vec![
                "services.app.entrypoint",
                "services.app.readiness.url",
                "services.app.slurm.prologue",
                "services.app.slurm.epilogue",
                "services.app.slurm.hooks[0].script",
            ]
        );
        for finding in &extra_findings {
            assert!(!finding.message.contains("topsecret123"));
            assert!(!finding.message.contains("otherpass456"));
            assert!(!finding.message.contains("AKIAIOSFODNN7EXAMPLE"));
            assert!(!finding.message.contains("ghp_1234567890"));
        }
    }

    #[test]
    fn hpc019_warns_when_read_only_lacks_scratch_or_writable_tmp() {
        use crate::runtime_plan::RuntimeService;
        use crate::spec::{RuntimeConfig, ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig};
        use std::path::PathBuf;

        let mut plan = RuntimePlan {
            name: "ro-test".into(),
            cache_dir: PathBuf::from("/shared/cache"),
            runtime: RuntimeConfig::default(),
            slurm: SlurmConfig::default(),
            ordered_services: vec![RuntimeService {
                read_only: true,
                name: "worker".into(),
                runtime_image: PathBuf::from("/shared/cache/worker.sqsh"),
                execution: ExecutionSpec::Shell("python train.py".into()),
                environment: Vec::new(),
                volumes: Vec::new(),
                working_dir: None,
                wrap: None,
                depends_on: Vec::new(),
                readiness: None,
                assertions: None,
                failure_policy: ServiceFailurePolicy::default(),
                placement: crate::planner::ServicePlacement::default(),
                slurm: ServiceSlurmConfig::default(),
                prepare: None,
                source: ImageSource::Remote("docker://python:3.12".into()),
            }],
        };
        let mut findings = Vec::new();
        lint_read_only_writable_scratch(&plan, &mut findings);
        assert!(
            findings.iter().any(|f| f.code == "HPC019"),
            "expected HPC019 warning: {findings:?}"
        );

        // Adding a writable /tmp mount clears HPC019.
        plan.ordered_services[0].volumes = vec!["/shared/tmp:/tmp:rw".into()];
        let mut with_tmp = Vec::new();
        lint_read_only_writable_scratch(&plan, &mut with_tmp);
        assert!(
            !with_tmp.iter().any(|f| f.code == "HPC019"),
            "writable /tmp should clear HPC019: {with_tmp:?}"
        );

        // Using slurm.scratch also clears HPC019.
        plan.ordered_services[0].volumes.clear();
        plan.slurm.scratch = Some(crate::spec::ScratchConfig {
            scope: crate::spec::ScratchScope::NodeLocal,
            base: "/local/scratch".into(),
            mount: "/scratch".into(),
            cleanup: crate::spec::ScratchCleanupPolicy::Always,
        });
        let mut with_scratch = Vec::new();
        lint_read_only_writable_scratch(&plan, &mut with_scratch);
        assert!(
            !with_scratch.iter().any(|f| f.code == "HPC019"),
            "slurm.scratch should clear HPC019: {with_scratch:?}"
        );
    }

    #[test]
    fn hpc021_warns_when_estimated_batch_script_approaches_slurm_max_script_size() {
        use std::path::PathBuf;

        use crate::runtime_plan::{RuntimePlan, RuntimeService};
        use crate::spec::{RuntimeConfig, ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig};

        let make_service = |name: String, execution: ExecutionSpec| RuntimeService {
            read_only: false,
            name,
            runtime_image: PathBuf::from("/cache/x.sqsh"),
            execution,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: crate::planner::ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::Host,
        };
        let make_plan = |services: Vec<RuntimeService>| RuntimePlan {
            name: "size-test".into(),
            cache_dir: PathBuf::from("/cache"),
            runtime: RuntimeConfig::default(),
            slurm: SlurmConfig::default(),
            ordered_services: services,
        };

        // 500 services (~2.4 MB) stay safely below the 3.5 MB warning threshold.
        let medium = make_plan(
            (0..500)
                .map(|i| make_service(format!("svc{i}"), ExecutionSpec::ImageDefault))
                .collect(),
        );
        let mut medium_findings = Vec::new();
        lint_batch_script_size(&medium, &mut medium_findings);
        assert!(
            medium_findings.is_empty(),
            "500 services should not trigger HPC021: {medium_findings:?}"
        );

        // 750 services (~3.6 MB) trigger HPC021 approaching Slurm's 4 MB max_script_size.
        let large = make_plan(
            (0..750)
                .map(|i| make_service(format!("svc{i}"), ExecutionSpec::ImageDefault))
                .collect(),
        );
        let mut large_findings = Vec::new();
        lint_batch_script_size(&large, &mut large_findings);
        assert_eq!(large_findings.len(), 1);
        assert_eq!(large_findings[0].code, RULE_HPC021.code);
        assert!(
            large_findings[0].message.contains("max_script_size"),
            "{}",
            large_findings[0].message
        );

        // A single service with a 3.6 MB inline script also triggers HPC021.
        let huge_script = make_plan(vec![make_service(
            "big".into(),
            ExecutionSpec::Exec(vec!["/bin/sh".into(), "-lc".into(), "a".repeat(3_600_000)]),
        )]);
        let mut script_findings = Vec::new();
        lint_batch_script_size(&huge_script, &mut script_findings);
        assert_eq!(script_findings.len(), 1);
        assert_eq!(script_findings[0].code, RULE_HPC021.code);
    }

    #[test]
    fn hpc022_flags_docker_style_service_hostnames_and_avoids_false_positives() {
        let temp = tempfile::tempdir().expect("temporary project");
        let path = temp.path().join("compose.yaml");
        let yaml = r#"
name: hostname-lint-test
services:
  redis:
    image: redis:7-alpine
    environment:
      SELF_URL: "redis://redis:6379"
  vllm:
    image: python:3.12
    command: ["python", "-m", "vllm"]
  db:
    image: postgres:16
  api:
    image: python:3.12
    command: ["python", "-m", "api"]
  worker:
    image: python:3.12
    volumes:
      - ./redis:/data:ro
    environment:
      REDIS_URL: "redis://redis:6379"
      LLM_BASE: "http://vllm:8000/v1"
      DATABASE_URL: "postgresql://u:p@db:5432/app"
      REDIS_ADDR: "redis:6379"
      HEALTH_OK: "http://127.0.0.1:8000/health"
      LOCALHOST_OK: "http://localhost:8000/health"
      EXTERNAL_API: "https://api.openai.com/v1"
      IMAGE_REF: "redis:7-alpine"
      DOCKER_URI: "docker://redis:7"
      LOCAL_PATH: "/path/to/redis:123"
      MOUNT_LIKE: "./redis:/data:ro"
      PROSE_MENTION: "waiting for redis and db"
    command: ["python", "worker.py", "--host", "redis:6379"]
  client:
    image: python:3.12
    script: |
      curl -fsS http://vllm/health
      echo "${redis:0:5}"
"#;
        std::fs::write(&path, yaml).expect("compose fixture");
        let raw_spec: ComposeSpec = serde_norway::from_str(yaml).expect("raw spec");
        let spec =
            ComposeSpec::load_with_interpolation_vars_from_str(&path, yaml, &Default::default())
                .expect("validated spec");
        let plan = crate::planner::build_plan(&path, spec).expect("plan");
        let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);

        let analysis = analyze_plan_with_raw_spec(&plan, &runtime_plan, Some(&raw_spec), None);
        let hpc022: Vec<_> = analysis
            .findings
            .iter()
            .filter(|f| f.code == RULE_HPC022.code)
            .collect();

        let fields: Vec<(&str, &str)> = hpc022
            .iter()
            .map(|f| {
                (
                    f.service.as_deref().unwrap_or(""),
                    f.field.as_deref().unwrap_or(""),
                )
            })
            .collect();
        assert_eq!(
            fields,
            vec![
                ("client", "services.client.script"),
                ("worker", "services.worker.environment.DATABASE_URL"),
                ("worker", "services.worker.environment.LLM_BASE"),
                ("worker", "services.worker.environment.REDIS_ADDR"),
                ("worker", "services.worker.environment.REDIS_URL"),
                ("worker", "services.worker.command"),
            ],
            "unexpected HPC022 findings: {hpc022:?}"
        );
        for finding in &hpc022 {
            assert_eq!(finding.level, LintLevel::Warning);
            assert!(
                finding.message.contains("Docker Compose DNS"),
                "{}",
                finding.message
            );
            let rec = finding.recommendation.as_deref().unwrap_or("");
            assert!(rec.contains("127.0.0.1"), "{rec}");
            assert!(rec.contains("${HPC_COMPOSE_PRIMARY_NODE}"), "{rec}");
        }

        // Direct helper call (without raw_spec) also detects every pattern.
        let mut direct = Vec::new();
        check_service_name_as_hostname(&plan, &mut direct);
        assert_eq!(direct.len(), hpc022.len());
    }

    #[test]
    fn hpc022_triggers_on_zero_shipped_examples() {
        let examples_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("examples");

        let mut checked = 0_usize;
        for entry in std::fs::read_dir(&examples_dir).expect("read examples/") {
            let path = entry.expect("example entry").path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("yaml") {
                continue;
            }
            let input = crate::spec::ComposeInput::capture(std::slice::from_ref(&path));
            let mut vars = std::collections::BTreeMap::new();
            vars.insert("USER".to_string(), "ci".to_string());
            vars.insert("HOME".to_string(), "/tmp/hpc-compose-ci-home".to_string());
            if let Some(secrets) = input.secrets() {
                for secret_name in secrets.keys() {
                    vars.insert(secret_name.clone(), "placeholder".to_string());
                }
            }
            let resolved = input
                .resolve(&vars)
                .unwrap_or_else(|err| panic!("failed to resolve {}: {err:#}", path.display()));
            let plan = crate::planner::build_plan(&path, resolved.spec)
                .unwrap_or_else(|err| panic!("failed to plan {}: {err:#}", path.display()));
            let mut findings = Vec::new();
            check_service_name_as_hostname_with_raw(&plan, Some(&resolved.raw_spec), &mut findings);
            assert!(
                findings.is_empty(),
                "example {} unexpectedly triggered HPC022: {findings:?}",
                path.display()
            );
            checked += 1;
        }
        assert!(checked > 20, "expected shipped examples, checked {checked}");
    }

    #[test]
    fn analyze_plan_covers_cluster_warnings_script_estimation_memory_ratios_and_multi_servers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("compose.yaml");
        let yaml = r##"
version: "2"
slurm:
  partition: unknown-part
  nodes: 1
  ntasks: 1
  cpus_per_task: 1
  mem: 1024G
  time: "00:30:00"
  cache_dir: /scratch/cache
  setup:
    - "module load cuda"
  submit_args:
    - "--exclusive"
  burst_buffer:
    directives:
      - "#BB create_persistent name=demo capacity=10GB access_mode=striped type=scratch"
  env:
    GLOBAL_FLAG: "1"
services:
  db:
    image: postgres:16
    readiness:
      type: tcp
      port: 5432
  cache:
    image: redis:7
    readiness:
      type: tcp
      port: 6379
  worker:
    image: ubuntu:24.04
    depends_on:
      db:
        condition: service_healthy
      cache:
        condition: service_healthy
    volumes:
      - /scratch/shared:/shared
      - /scratch/ro:/ro:ro
      - /tmp/local:/local
    slurm:
      failure_policy:
        mode: ignore
      env:
        SVC_FLAG: "1"
      extra_srun_args:
        - "--unbuffered"
      prologue:
        script: "echo prologue"
      epilogue:
        script: "echo epilogue"
      hooks:
        - on: restart
          script: "echo hook"
    command: ["sh", "-c", "echo ok"]
"##;
        std::fs::write(&path, yaml).expect("write compose");
        let raw_spec: ComposeSpec = serde_norway::from_str(yaml).expect("raw spec");
        let spec =
            ComposeSpec::load_with_interpolation_vars_from_str(&path, yaml, &Default::default())
                .expect("validated spec");
        let plan = crate::planner::build_plan(&path, spec).expect("plan");
        let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);

        let profile: ClusterProfile = serde_json::from_value(serde_json::json!({
            "partitions": [{"name": "gpu"}],
            "shared_cache_paths": ["/scratch"]
        }))
        .expect("cluster profile");

        let analysis =
            analyze_plan_with_raw_spec(&plan, &runtime_plan, Some(&raw_spec), Some(&profile));
        assert!(
            analysis.findings.iter().any(|f| f.code == RULE_HPC900.code),
            "expected cluster validation warning: {:?}",
            analysis.findings
        );
        assert!(
            analysis
                .findings
                .iter()
                .any(|f| f.code == RULE_HPC002.code && f.message.contains("more than 512 GiB")),
            "expected high memory-per-CPU warning: {:?}",
            analysis.findings
        );
        assert!(
            analysis.findings.iter().any(|f| f.code == RULE_HPC020.code
                && f.message.contains("services '")
                && f.fix
                    == Some(SuggestedFix::CompleteOn {
                        service: "worker".to_string(),
                    })),
            "expected multi-server HPC020 label with CompleteOn fix: {:?}",
            analysis.findings
        );
        assert!(
            analysis.findings.iter().any(|f| f.code == RULE_HPC003.code),
            "expected HPC003 ignore-mode shared write warning: {:?}",
            analysis.findings
        );

        // mem=0 (all node memory) skips ratio check.
        let mut plan_mem0 = plan.clone();
        plan_mem0.slurm.mem = Some("0".to_string());
        let mut mem0_findings = Vec::new();
        lint_memory_cpu_ratio(&plan_mem0, &mut mem0_findings);
        assert!(mem0_findings.is_empty());

        // detect_missing_complete_on returns None when every service has a readiness probe (no sink).
        let mut no_sink = runtime_plan.clone();
        for svc in &mut no_sink.ordered_services {
            svc.readiness = Some(ReadinessSpec::Tcp {
                host: None,
                port: 8000,
                timeout: None,
            });
        }
        assert!(detect_missing_complete_on(&no_sink).is_none());

        // Ambiguous multi-sink workflow emits HPC020 with fix: None.
        let mut multi_sink = runtime_plan.clone();
        let mut second_worker = multi_sink
            .ordered_services
            .iter()
            .find(|svc| svc.name == "worker")
            .expect("worker")
            .clone();
        second_worker.name = "worker_b".to_string();
        multi_sink.ordered_services.push(second_worker);
        let mut multi_sink_findings = Vec::new();
        lint_missing_complete_on(
            &multi_sink,
            LintFixScope::SingleFile,
            &mut multi_sink_findings,
        );
        assert_eq!(multi_sink_findings.len(), 1);
        assert_eq!(multi_sink_findings[0].code, RULE_HPC020.code);
        assert_eq!(multi_sink_findings[0].fix, None);
    }

    #[test]
    fn lint_metrics_step_budget_phase_buffering_and_plaintext_secret_edge_cases() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("compose.yaml");
        let yaml = r#"
version: "2"
environment:
  - TOP_API_TOKEN=supersecretvalue12345
  - NUMERIC_TOKEN=3600
  - PLACEHOLDER_SECRET=<replace_me>
  - ESCAPED_SECRET=$$literal_value_xyz
  - INTERP_SECRET=$EXTERNAL_SECRET
slurm:
  nodes: 2
  cache_dir: /scratch/cache
  env:
    SLURM_API_KEY: literal_slurm_secret_value
  metrics:
    enabled: true
    collectors: [slurm]
  phases:
    - name: train
      enter:
        type: log
        service: trainer
        pattern: "start"
      exit:
        type: log
        service: trainer
        pattern: "done"
services:
  trainer:
    image: /scratch/images/custom.sqsh
    environment:
      - _STDBUF_O=L
      - URL_PLACEHOLDER=https://user:<pass>@example.com/api
    slurm:
      env:
        SVC_SECRET_KEY: literal_svc_secret_value
    prepare:
      env:
        - PREPARE_ACCESS_TOKEN=literal_prepare_secret_value
      commands:
        - "echo ok"
    script: "echo running"
"#;
        std::fs::write(&path, yaml).expect("write compose");
        let raw_spec: ComposeSpec = serde_norway::from_str(yaml).expect("raw spec");
        let mut vars = std::collections::BTreeMap::new();
        vars.insert("EXTERNAL_SECRET".to_string(), "resolved".to_string());
        let spec = ComposeSpec::load_with_interpolation_vars_from_str(&path, yaml, &vars)
            .expect("validated spec");
        let plan = crate::planner::build_plan(&path, spec).expect("plan");
        let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);

        // Plaintext secret detection covers top-level env list, slurm.env, service.slurm.env,
        // service.prepare.env, numeric/placeholder/escaped/interpolated exemptions, and URL placeholders.
        let mut secret_findings = Vec::new();
        lint_plaintext_secrets(&raw_spec, &mut secret_findings);
        let secret_fields: Vec<&str> = secret_findings
            .iter()
            .filter_map(|f| f.field.as_deref())
            .collect();
        assert!(secret_fields.contains(&"environment.TOP_API_TOKEN"));
        assert!(secret_fields.contains(&"environment.ESCAPED_SECRET"));
        assert!(secret_fields.contains(&"slurm.env.SLURM_API_KEY"));
        assert!(secret_fields.contains(&"services.trainer.slurm.env.SVC_SECRET_KEY"));
        assert!(secret_fields.contains(&"services.trainer.prepare.env.PREPARE_ACCESS_TOKEN"));
        assert!(!secret_fields.contains(&"environment.NUMERIC_TOKEN"));
        assert!(!secret_fields.contains(&"environment.PLACEHOLDER_SECRET"));
        assert!(!secret_fields.contains(&"environment.INTERP_SECRET"));
        assert!(!secret_fields.contains(&"services.trainer.environment.URL_PLACEHOLDER"));

        // Metrics step budget early returns: 0 fanout collectors, missing time, unparseable time, 0s time.
        let mut step_findings = Vec::new();
        lint_metrics_step_budget(&runtime_plan, &mut step_findings);
        assert!(step_findings.is_empty());

        let mut rp = runtime_plan.clone();
        rp.slurm.metrics = Some(crate::spec::MetricsConfig {
            enabled: Some(true),
            interval: None,
            collectors: vec![MetricsCollector::Gpu],
        });
        rp.slurm.time = None;
        lint_metrics_step_budget(&rp, &mut step_findings);
        rp.slurm.time = Some("not-a-time".to_string());
        lint_metrics_step_budget(&rp, &mut step_findings);
        rp.slurm.time = Some("00:00:00".to_string());
        lint_metrics_step_budget(&rp, &mut step_findings);
        assert!(step_findings.is_empty());

        // Phase log buffering: duplicate service in enter+exit, _STDBUF_O hint, LocalSqsh, and Shell execution.
        let mut phase_findings = Vec::new();
        lint_phase_log_buffering(&runtime_plan, &mut phase_findings);
        assert!(phase_findings.is_empty());

        let mut rp_no_stdbuf = runtime_plan.clone();
        rp_no_stdbuf.ordered_services[0].environment.clear();
        rp_no_stdbuf.ordered_services[0].execution =
            ExecutionSpec::Shell("./train_bin".to_string());
        lint_phase_log_buffering(&rp_no_stdbuf, &mut phase_findings);
        assert_eq!(phase_findings.len(), 1);
        assert_eq!(phase_findings[0].code, RULE_HPC016.code);
    }
}
