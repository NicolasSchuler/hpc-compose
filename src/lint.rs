//! Opinionated static lint checks for hpc-compose specs.

use serde::{Deserialize, Serialize};

use crate::cluster::ClusterProfile;
use crate::domain::{MountParts, split_mount_parts};
use crate::memory::{format_binary_bytes, parse_slurm_memory_request_bytes};
use crate::path_util::{cache_path_policy_issue, is_node_local_path};
use crate::planner::{ImageSource, Plan};
use crate::rules::RuleInfo;
use crate::runtime_plan::{RuntimePlan, service_allows_configured_scratch};
use crate::spec::{DependencyCondition, ScratchScope, ServiceFailureMode};

const LOW_MEMORY_PER_CPU_BYTES: u64 = 512 * 1_024 * 1_024;
const HIGH_MEMORY_PER_CPU_BYTES: u64 = 512 * 1_024 * 1_024 * 1_024;

/// Severity for a lint finding.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LintLevel {
    /// Advisory finding that is worth reviewing.
    Warning,
    /// Finding severe enough to reject a spec.
    Error,
}

/// A machine-readable remediation that `lint --fix` can apply to the source
/// compose file.
///
/// Only findings whose fix is deterministic and semantics-preserving carry a
/// [`SuggestedFix`]; everything else stays advisory.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum SuggestedFix {
    /// Rewrite a `depends_on` edge so its condition is explicit instead of
    /// relying on the implicit `service_started` default.
    DependsOnCondition {
        /// Service that owns the `depends_on` block.
        service: String,
        /// Dependency edge whose condition should be made explicit.
        dependency: String,
        /// Condition to write into the source file.
        condition: String,
    },
}

/// One stable lint finding emitted by `hpc-compose lint`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub(crate) struct LintFinding {
    /// Finding severity.
    pub level: LintLevel,
    /// Stable rule code: the catalog entry the finding detects (`AP-B05`), or
    /// an `HPC` code for rules without a catalog entry.
    pub code: String,
    /// The code the finding had before catalog coding (`HPC009`), kept for
    /// consumers and selectors that use it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub legacy_code: Option<String>,
    /// Human-readable finding message.
    pub message: String,
    /// Service associated with this finding, when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    /// Spec field associated with this finding, when applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    /// Suggested remediation, when available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recommendation: Option<String>,
    /// Machine-readable fix `lint --fix` can apply, when available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fix: Option<SuggestedFix>,
    /// Catalog context (name, mechanism, consequences, best practice) for
    /// catalog-coded rules.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<RuleInfo>,
}

/// Which part of a static comparison could not be established.
#[derive(
    Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LimitationScope {
    /// The total request across the allocation.
    Total,
    /// The request on an individual allocation node.
    PerNode,
    /// Both total and per-node requests.
    TotalAndPerNode,
    /// The injected OpenMP setting compared with a service CPU request.
    InjectedThreads,
}

/// Non-failing explanation of an undetermined static comparison.
#[derive(
    Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, schemars::JsonSchema,
)]
pub(crate) struct AnalysisLimitation {
    /// Stable, descriptive reason identifier, separate from warning codes.
    pub code: String,
    /// The finding rule whose comparison is affected.
    pub rule: String,
    /// Service whose declaration is unresolved; absent for allocation settings.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    /// Full configuration field path associated with the missing information.
    pub field: String,
    /// Comparison scope; a per-node unknown need not prevent a total comparison.
    pub scope: LimitationScope,
    /// Concrete reason the comparison remains undetermined.
    pub message: String,
    /// What information would permit a comparison, without requiring a change.
    pub recommendation: String,
}

impl AnalysisLimitation {
    /// Detailed text shared by lint and preflight; never a warning or pass.
    pub(crate) fn render(&self) -> String {
        format!(
            "[{} / {}] {} (field: {}). {}",
            self.rule, self.code, self.message, self.field, self.recommendation
        )
    }
}

impl LintFinding {
    /// The code as shown to people: `AP-F25 (HPC001)` while the legacy code
    /// is still in use, otherwise the code alone.
    pub(crate) fn display_code(&self) -> String {
        match &self.legacy_code {
            Some(legacy) if *legacy != self.code => format!("{} ({legacy})", self.code),
            _ => self.code.clone(),
        }
    }

    pub(crate) fn warning(
        code: &str,
        message: impl Into<String>,
        service: Option<String>,
        field: Option<String>,
        recommendation: impl Into<String>,
    ) -> Self {
        Self {
            level: LintLevel::Warning,
            code: code.to_string(),
            legacy_code: None,
            message: message.into(),
            service,
            field,
            recommendation: Some(recommendation.into()),
            fix: None,
            catalog: None,
        }
    }

    fn warning_with_fix(
        code: &str,
        message: impl Into<String>,
        service: Option<String>,
        field: Option<String>,
        recommendation: impl Into<String>,
        fix: SuggestedFix,
    ) -> Self {
        Self {
            level: LintLevel::Warning,
            code: code.to_string(),
            legacy_code: None,
            message: message.into(),
            service,
            field,
            recommendation: Some(recommendation.into()),
            fix: Some(fix),
            catalog: None,
        }
    }
}

/// Runs opinionated static lint checks over a validated runtime plan whose
/// spec text is `authored` (an editor buffer, possibly unsaved).
#[must_use]
pub(crate) fn lint_plan(
    plan: &Plan,
    runtime_plan: &RuntimePlan,
    cluster_profile: Option<&ClusterProfile>,
    authored: &str,
) -> Vec<LintFinding> {
    analyze_plan_with_text(plan, runtime_plan, cluster_profile, Some(authored)).findings
}

/// Runs lint and the shared static checks, preserving non-failing limitations.
pub(crate) fn analyze_plan(
    plan: &Plan,
    runtime_plan: &RuntimePlan,
    cluster_profile: Option<&ClusterProfile>,
) -> crate::static_analysis::StaticAnalysis {
    analyze_plan_with_text(plan, runtime_plan, cluster_profile, None)
}

/// [`analyze_plan`]; `authored` is the spec text when it is not the file on
/// disk.
fn analyze_plan_with_text(
    plan: &Plan,
    runtime_plan: &RuntimePlan,
    cluster_profile: Option<&ClusterProfile>,
    authored: Option<&str>,
) -> crate::static_analysis::StaticAnalysis {
    let mut analysis = crate::static_analysis::analyze(runtime_plan, cluster_profile);
    let findings = &mut analysis.findings;
    lint_dependency_readiness(plan, findings);
    lint_implicit_dependency_condition(plan, findings);
    lint_memory_cpu_ratio(plan, findings);
    lint_bare_memory_units(plan, runtime_plan, findings);
    lint_ignore_shared_writes(plan, runtime_plan, cluster_profile, findings);
    lint_cache_path_policy(runtime_plan, findings);
    lint_node_local_volumes(runtime_plan, findings);
    lint_image_reproducibility(runtime_plan, findings);
    lint_literal_secrets(plan, authored, findings);
    lint_mutable_queued_inputs(plan, findings);
    if let Some(profile) = cluster_profile {
        for warning in profile.validate_runtime_plan(runtime_plan) {
            findings.push(LintFinding {
                level: LintLevel::Warning,
                code: warning.rule.to_string(),
                legacy_code: Some("HPC900".to_string()),
                message: warning.message,
                service: None,
                field: None,
                recommendation: warning.remediation,
                fix: None,
                catalog: None,
            });
        }
    }
    apply_rule_codes_to_analysis(&mut analysis);
    analysis
}

/// AP-J29: a credential written literally into the spec, where it is not
/// redacted and travels with every copy of the file. Reads the authored
/// (uninterpolated) document, `authored` or else the file, so specs without
/// a readable document are skipped.
fn lint_literal_secrets(plan: &Plan, authored: Option<&str>, findings: &mut Vec<LintFinding>) {
    let entries = match authored {
        Some(text) => crate::spec::literal_sensitive_environment_from_str(&plan.spec_path, text),
        None => crate::spec::literal_sensitive_environment(&plan.spec_path),
    };
    let Ok(entries) = entries else {
        return;
    };
    for entry in entries {
        findings.push(LintFinding::warning(
            "AP-J29",
            format!(
                "{} looks like a credential written literally into the spec",
                entry.field
            ),
            entry.service,
            Some(entry.field),
            format!(
                "Declare it under secrets: (file: or env:) and reference it as ${{{}}}, so it stays out of the spec and is redacted in output.",
                entry.name
            ),
        ));
    }
}

/// AP-A36: an array or dependent job can start long after submission, and
/// it reads files from the project tree, which may have been edited by then.
fn lint_mutable_queued_inputs(plan: &Plan, findings: &mut Vec<LintFinding>) {
    let delayed = if plan.slurm.array.is_some() {
        "x-slurm.array"
    } else if plan.slurm.after_job.is_some() {
        "x-slurm.after_job"
    } else {
        return;
    };
    for service in &plan.ordered_services {
        let Some(volume) = service.volumes.iter().find(|volume| {
            let host = volume.split(':').next().unwrap_or("");
            std::path::Path::new(host).starts_with(&plan.project_dir)
        }) else {
            continue;
        };
        findings.push(LintFinding::warning(
            "AP-A36",
            format!(
                "service '{}' mounts {} from the project tree, but {delayed} lets the job start after later edits to those files",
                service.name,
                volume.split(':').next().unwrap_or(volume)
            ),
            Some(service.name.clone()),
            Some(format!("services.{}.volumes", service.name)),
            "Keep the files unchanged until every task has started, or mount a per-submission copy (for example a tagged checkout).",
        ));
    }
}

/// Drops the findings a rule selection disables and applies its severity
/// overrides.
pub(crate) fn select_findings(
    findings: Vec<LintFinding>,
    selection: &crate::rules::RuleSelection,
) -> Vec<LintFinding> {
    findings
        .into_iter()
        .filter_map(|mut finding| {
            let key = crate::rules::FindingKey {
                code: &finding.code,
                legacy_code: finding.legacy_code.as_deref(),
            };
            if !selection.is_enabled(&key, finding.service.as_deref()) {
                return None;
            }
            let level = selection.level(&key, finding.level);
            finding.level = level;
            Some(finding)
        })
        .collect()
}

/// Codes an analysis's findings and limitation details by catalog entry.
pub(crate) fn apply_rule_codes_to_analysis(analysis: &mut crate::static_analysis::StaticAnalysis) {
    analysis.findings = apply_rule_codes(std::mem::take(&mut analysis.findings));
    for detail in &mut analysis.limitation_details {
        if let Some(canonical) = crate::rules::canonical_code(&detail.rule) {
            detail.rule = canonical.to_string();
        }
    }
}

/// Codes findings by catalog entry: legacy `HPC` codes that stand for one
/// entry become that entry's code (keeping the legacy code), and every
/// catalog-coded finding gets the catalog's context.
pub(crate) fn apply_rule_codes(findings: Vec<LintFinding>) -> Vec<LintFinding> {
    findings
        .into_iter()
        .map(|mut finding| {
            if let Some(canonical) = crate::rules::canonical_code(&finding.code) {
                finding.legacy_code =
                    Some(std::mem::replace(&mut finding.code, canonical.to_string()));
            }
            if finding.catalog.is_none() {
                finding.catalog = crate::rules::rule_info(&finding.code);
            }
            finding
        })
        .collect()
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
            let condition = match dependency.condition {
                DependencyCondition::ServiceStarted => "service_started",
                DependencyCondition::ServiceHealthy => "service_healthy",
                DependencyCondition::ServiceCompletedSuccessfully => {
                    "service_completed_successfully"
                }
            };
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
    fn hpc008_flags_only_inconsistent_task_geometry() {
        let mut findings = Vec::new();
        // Consistent: 2 * 4 == 8 -> no finding.
        check_task_geometry(Some(2), Some(8), Some(4), None, "x-slurm", &mut findings);
        assert!(findings.is_empty());
        // Any field missing -> no finding.
        check_task_geometry(Some(2), None, Some(4), None, "x-slurm", &mut findings);
        assert!(findings.is_empty());
        // Partial layouts are valid: per-node tasks are a maximum.
        check_task_geometry(Some(2), Some(4), Some(4), None, "x-slurm", &mut findings);
        assert!(findings.is_empty());
        // The requested total exceeds that maximum.
        check_task_geometry(Some(2), Some(9), Some(4), None, "x-slurm", &mut findings);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].code, "HPC008");
        assert_eq!(findings[0].level, LintLevel::Warning);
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
        lint_task_geometry(&runtime, &mut findings);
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
}
