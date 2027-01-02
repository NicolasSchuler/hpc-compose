//! Inspection, dependency graph, resolved context, and validation output
//! formatters (`validate`, `render`, `plan`, `context`, `vars`).

mod context;
mod graph;
mod plan;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::path::PathBuf;

use serde::Serialize;

use crate::cache::observation::{ReuseExpectation, reuse_expectation};
use crate::diagnostics::Report;
use crate::planner::{ExecutionSpec, Plan};
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::term::StyleContext;

use super::common::OUTPUT_SCHEMA_VERSION;

pub(crate) use context::{
    print_context_output, print_interpolation_vars, print_interpolation_vars_with_labels,
    value_source_label,
};
#[cfg(test)]
pub(super) use context::{write_context_output, write_interpolation_vars};
pub(crate) use graph::{
    build_dependency_graph, print_dependency_graph_dot, print_dependency_graph_text,
    print_plan_inspect_tree,
};
#[cfg(test)]
pub(super) use graph::{
    dot_escape, write_dependency_graph_dot, write_dependency_graph_text, write_plan_inspect_tree,
};
#[cfg(test)]
pub(super) use plan::{
    execution_form_label, format_dependencies, format_plan_allocation_summary,
    format_service_step_geometry, readiness_description, service_names, shell_quote_arg,
    write_plan_inspect, write_plan_inspect_verbose,
};
pub(crate) use plan::{print_plan_inspect, print_plan_inspect_verbose_with_profile};

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct ValidateOutput {
    pub(crate) schema_version: u32,
    pub(crate) valid: bool,
    pub(crate) compose_file: PathBuf,
    pub(crate) name: String,
    pub(crate) service_count: usize,
    pub(crate) services: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub(crate) cluster_warnings: Vec<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct RenderOutput {
    pub(crate) schema_version: u32,
    pub(crate) compose_file: PathBuf,
    pub(crate) output_path: Option<PathBuf>,
    pub(crate) script: String,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct DependencyGraphOutput {
    pub(crate) schema_version: u32,
    pub(crate) nodes: Vec<DependencyGraphNode>,
    pub(crate) edges: Vec<DependencyGraphEdge>,
    pub(crate) roots: Vec<String>,
    pub(crate) leaves: Vec<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct DependencyGraphNode {
    pub(crate) service: String,
    pub(crate) readiness: String,
    pub(crate) readiness_type: String,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct DependencyGraphEdge {
    pub(crate) from: String,
    pub(crate) to: String,
    pub(crate) condition: String,
    pub(crate) readiness: String,
    pub(crate) readiness_type: String,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct InterpolationVarsOutput {
    pub schema_version: u32,
    pub variables: BTreeMap<String, String>,
    pub sources: BTreeMap<String, String>,
}

pub(crate) fn build_validate_output(plan: &Plan, cluster_warnings: Vec<String>) -> ValidateOutput {
    ValidateOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        valid: true,
        compose_file: plan.spec_path.clone(),
        name: plan.name.clone(),
        service_count: plan.ordered_services.len(),
        services: plan
            .ordered_services
            .iter()
            .map(|service| service.name.clone())
            .collect(),
        cluster_warnings,
    }
}

/// Writes a grouped report to stderr, where inline gates (the preflight run
/// by `up`, `run`, `alloc`, ...) report without disturbing command output.
pub(crate) fn print_report(title: &str, report: &Report, verbose: bool) {
    let text = super::diagnostics::render_report_with_style(
        title,
        report,
        verbose,
        &StyleContext::stderr(),
    );
    if text.is_empty() {
        return;
    }
    let mut stderr = io::stderr();
    let _ = writeln!(stderr, "{text}");
    let _ = stderr.flush();
}

/// Writes a grouped report to stdout: the result of a standalone `preflight`
/// or `doctor` run.
pub(crate) fn print_report_stdout(title: &str, report: &Report, verbose: bool) {
    let text = super::diagnostics::render_report_with_style(
        title,
        report,
        verbose,
        &StyleContext::stdout(),
    );
    if text.is_empty() {
        return;
    }
    let mut stdout = io::stdout();
    let _ = writeln!(stdout, "{text}");
    let _ = stdout.flush();
}

/// Inspect the real recipe before redaction changes its cache key. The table,
/// tree and hints all consume the same observations and a safe display copy.
pub(crate) struct PlanInspection {
    pub(crate) display: RuntimePlan,
    reuse: BTreeMap<String, ReuseExpectation>,
}

impl PlanInspection {
    pub(crate) fn new(plan: &RuntimePlan, secrets: &BTreeSet<String>) -> Self {
        let reuse = plan
            .ordered_services
            .iter()
            .map(|service| {
                (
                    service.name.clone(),
                    reuse_expectation(service, plan.runtime.backend),
                )
            })
            .collect();
        Self {
            display: redacted_runtime_plan(plan, secrets, false),
            reuse,
        }
    }

    pub(crate) fn reuse_for(&self, service: &RuntimeService) -> ReuseExpectation {
        self.reuse[&service.name]
    }

    pub(super) fn reuse_by_name(&self, name: &str) -> Option<ReuseExpectation> {
        self.reuse.get(name).copied()
    }
}

/// Redacts secret values from the runtime-plan strings that text renderers may
/// print directly, such as resolved argv, environment values, mounts, and
/// prepare commands.
#[must_use]
fn redacted_runtime_plan(
    plan: &RuntimePlan,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> RuntimePlan {
    if show_values {
        return plan.clone();
    }
    let mut plan = plan.clone();
    for service in &mut plan.ordered_services {
        service.execution = redact_execution(&service.execution, secret_values);
        service.environment = service
            .environment
            .iter()
            .map(|(key, value)| {
                (
                    key.clone(),
                    crate::redaction::redact_value(
                        key,
                        value,
                        crate::redaction::ValueOrigin::Standard,
                        secret_values,
                        false,
                    ),
                )
            })
            .collect();
        service.volumes = service
            .volumes
            .iter()
            .map(|value| crate::redaction::redact_freeform_string(value, secret_values, false))
            .collect();
        service.working_dir = service
            .working_dir
            .as_deref()
            .map(|value| crate::redaction::redact_freeform_string(value, secret_values, false));
        if let Some(prepare) = &mut service.prepare {
            prepare.commands = prepare
                .commands
                .iter()
                .map(|value| crate::redaction::redact_freeform_string(value, secret_values, false))
                .collect();
            prepare.mounts = prepare
                .mounts
                .iter()
                .map(|value| crate::redaction::redact_freeform_string(value, secret_values, false))
                .collect();
            prepare.env = prepare
                .env
                .iter()
                .map(|(key, value)| {
                    (
                        key.clone(),
                        crate::redaction::redact_value(
                            key,
                            value,
                            crate::redaction::ValueOrigin::Standard,
                            secret_values,
                            false,
                        ),
                    )
                })
                .collect();
        }
    }
    plan
}

fn redact_execution(execution: &ExecutionSpec, secret_values: &BTreeSet<String>) -> ExecutionSpec {
    match execution {
        ExecutionSpec::ImageDefault => ExecutionSpec::ImageDefault,
        ExecutionSpec::Shell(value) => ExecutionSpec::Shell(
            crate::redaction::redact_freeform_string(value, secret_values, false),
        ),
        ExecutionSpec::Exec(argv) => ExecutionSpec::Exec(
            argv.iter()
                .map(|value| crate::redaction::redact_freeform_string(value, secret_values, false))
                .collect(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacted_runtime_plan_scrubs_service_and_prepare_env_secrets() {
        use crate::planner::{ImageSource, PreparedImageSpec, ServicePlacement};
        use crate::spec::{RuntimeConfig, ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig};

        let pass = "db-pass-9876";
        let secret_values = BTreeSet::from([pass.to_string()]);
        let dsn = format!("postgres://u:{pass}@db/prod");
        let plan = RuntimePlan {
            name: "demo".to_string(),
            cache_dir: PathBuf::from("/shared/cache"),
            runtime: RuntimeConfig::default(),
            slurm: SlurmConfig::default(),
            ordered_services: vec![RuntimeService {
                read_only: false,
                name: "app".to_string(),
                runtime_image: PathBuf::from("/shared/cache/app.sqsh"),
                execution: ExecutionSpec::Shell("echo ok".to_string()),
                environment: vec![("DATABASE_URL".to_string(), dsn.to_string())],
                volumes: Vec::new(),
                working_dir: None,
                wrap: None,
                depends_on: Vec::new(),
                readiness: None,
                assertions: None,
                failure_policy: ServiceFailurePolicy::default(),
                placement: ServicePlacement::default(),
                slurm: ServiceSlurmConfig::default(),
                prepare: Some(PreparedImageSpec {
                    commands: vec!["echo prep".to_string()],
                    mounts: Vec::new(),
                    env: vec![("ENDPOINT".to_string(), dsn.to_string())],
                    root: true,
                    force_rebuild: false,
                }),
                source: ImageSource::Remote("docker://alpine:3.20".to_string()),
            }],
        };

        let redacted_plan = redacted_runtime_plan(&plan, &secret_values, false);
        let svc = &redacted_plan.ordered_services[0];
        assert_eq!(
            svc.environment,
            vec![(
                "DATABASE_URL".to_string(),
                "postgres://u:<redacted>@db/prod".to_string()
            )]
        );
        assert_eq!(
            svc.prepare.as_ref().expect("prepare").env,
            vec![(
                "ENDPOINT".to_string(),
                "postgres://u:<redacted>@db/prod".to_string()
            )]
        );
    }
}
