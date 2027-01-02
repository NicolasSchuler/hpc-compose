//! Static lint checks for service dependency conditions and allocation completion (`HPC001`, `HPC006`, `HPC020`).

use std::collections::BTreeSet;

use crate::findings::{LintFinding, RULE_HPC001, RULE_HPC006, RULE_HPC020, SuggestedFix};
use crate::planner::Plan;
use crate::runtime_plan::RuntimePlan;
use crate::spec::{DependencyCondition, ReadinessSpec};

const MULTI_FILE_FIX_GUIDANCE: &str =
    "Run `lint --fix` on the owning base or overlay file directly.";

/// Whether lint findings are being produced for a single compose file (where
/// `lint --fix` can rewrite the file directly) or a layered multi-file `-f`
/// stack (where `lint --fix` cannot pick one owning file safely).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LintFixScope {
    SingleFile,
    MultiFile,
}

/// HPC001: warns when a service explicitly depends on another via `service_started`
/// instead of waiting for readiness or completion.
pub(super) fn lint_dependency_readiness(plan: &Plan, findings: &mut Vec<LintFinding>) {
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

/// HPC006: `depends_on` edges whose condition is implicit (list-form or
/// mapping form without an explicit `condition:` key). The fix makes the
/// implicit `service_started` default explicit, which is semantics-preserving.
pub(super) fn lint_implicit_dependency_condition(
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

    let mut has_any_dependent = BTreeSet::new();
    let mut has_healthy_dependent = BTreeSet::new();
    let mut has_completed_dependent = BTreeSet::new();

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
pub(super) fn lint_missing_complete_on(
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
