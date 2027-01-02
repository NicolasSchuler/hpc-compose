//! Readiness probe helper rendering, per-service readiness wait functions, and
//! dependency-ordered startup synchronization.

use std::collections::BTreeSet;

use super::annotate::Annotations;
use super::text::{log_file_name_for_service, shell_quote};
use crate::domain::service_token;
use crate::readiness_analysis::{EffectiveReadiness, effective_readiness};
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{DependencyCondition, ReadinessSpec};

const READINESS_HELPERS: &str = include_str!("shell/readiness.bash");

pub(super) fn render_readiness_helpers(out: &mut String) {
    out.push_str(READINESS_HELPERS);
    out.push('\n');
}

/// Spec path for a service's readiness gate, e.g.
/// `services.app.readiness.tcp`, or `None` when no readiness is configured.
pub(super) fn readiness_source(service: &RuntimeService) -> Option<String> {
    let kind = match service.readiness.as_ref()? {
        ReadinessSpec::Sleep { .. } => "sleep",
        ReadinessSpec::Tcp { .. } => "tcp",
        ReadinessSpec::Log { .. } => "log",
        ReadinessSpec::Http { .. } => "http",
    };
    Some(format!("services.{}.readiness.{kind}", service.name))
}

pub(super) fn render_readiness_wait(out: &mut String, service: &RuntimeService) {
    let fn_name = format!("wait_until_{}_ready", service_token(&service.name));
    out.push_str(&format!("{fn_name}() {{\n"));
    out.push_str("  local pid=$1\n");
    out.push_str("  local name=$2\n");
    if let Some(readiness) = &service.readiness {
        match effective_readiness(readiness, None) {
            EffectiveReadiness::Sleep {
                configured_seconds, ..
            } => {
                out.push_str(&format!(
                    "  wait_for_sleep \"$pid\" \"$name\" {configured_seconds}\n"
                ));
            }
            EffectiveReadiness::Tcp {
                host,
                port,
                timeout_seconds,
            } => {
                out.push_str(&format!(
                    "  wait_for_tcp \"$pid\" \"$name\" {} {} {}\n",
                    shell_quote(host),
                    port,
                    timeout_seconds
                ));
            }
            EffectiveReadiness::Log {
                pattern,
                timeout_seconds,
            } => {
                out.push_str(&format!(
                    "  wait_for_log \"$pid\" \"$name\" \"$LOG_DIR/{}\" {} {}\n",
                    log_file_name_for_service(&service.name),
                    shell_quote(pattern),
                    timeout_seconds
                ));
            }
            EffectiveReadiness::Http {
                url,
                status_code,
                timeout_seconds,
            } => {
                out.push_str(&format!(
                    "  wait_for_http \"$pid\" \"$name\" {} {} {}\n",
                    shell_quote(url),
                    status_code,
                    timeout_seconds
                ));
            }
        }
    } else {
        out.push_str("  :\n");
    }
    out.push_str("}\n");
}

pub(super) fn render_dependency_waits(
    out: &mut String,
    ann: &mut Annotations,
    service: &RuntimeService,
) {
    for dependency in &service.depends_on {
        let source = format!(
            "services.{}.depends_on[{}].condition",
            service.name, dependency.name
        );
        ann.field(out, &source, |out| match dependency.condition {
            DependencyCondition::ServiceStarted => out.push_str(&format!(
                "wait_for_service_started {} {}\n",
                shell_quote(&dependency.name),
                shell_quote(&service.name)
            )),
            DependencyCondition::ServiceHealthy => out.push_str(&format!(
                "wait_for_service_healthy {} {} wait_until_{}_ready\n",
                shell_quote(&dependency.name),
                shell_quote(&service.name),
                service_token(&dependency.name)
            )),
            DependencyCondition::ServiceCompletedSuccessfully => out.push_str(&format!(
                "wait_for_service_completed_successfully {} {}\n",
                shell_quote(&dependency.name),
                shell_quote(&service.name)
            )),
        });
    }
}

pub(super) fn render_post_launch_readiness_waits(
    out: &mut String,
    ann: &mut Annotations,
    plan: &RuntimePlan,
) {
    let mut covered_by_downstream_healthy = BTreeSet::new();
    for service in &plan.ordered_services {
        for dependency in &service.depends_on {
            if dependency.condition == DependencyCondition::ServiceHealthy {
                covered_by_downstream_healthy.insert(dependency.name.as_str());
            }
        }
    }

    let mut emitted = false;
    for service in &plan.ordered_services {
        if service.readiness.is_none()
            || covered_by_downstream_healthy.contains(service.name.as_str())
        {
            continue;
        }
        let line = format!(
            "wait_for_service_readiness {} wait_until_{}_ready\n",
            shell_quote(&service.name),
            service_token(&service.name)
        );
        match readiness_source(service) {
            Some(source) => ann.field(out, &source, |out| out.push_str(&line)),
            None => out.push_str(&line),
        }
        emitted = true;
    }
    if emitted {
        out.push('\n');
    }
}
