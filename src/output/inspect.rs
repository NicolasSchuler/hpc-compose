use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::path::PathBuf;

use anyhow::{Context, Result};
use hpc_compose::cluster::ClusterProfile;
use hpc_compose::context::{ResolvedValue, ValueSource};
use hpc_compose::diagnostics::Report;
use hpc_compose::planner::{ExecutionSpec, ImageSource, Plan, ServicePlacementMode};
use hpc_compose::render::{
    display_srun_command_for_backend, distributed_environment_names_for_service, execution_argv,
    parallelism_environment_names_for_service,
};
use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService, base_image_path_for_backend};
use hpc_compose::spec::{DependencyCondition, ServiceDependency, parse_slurm_time_limit};
use hpc_compose::term::StyleContext;
use serde::Serialize;

use crate::cache::observation::{
    ReuseExpectation, base_image_presence, rebuild_reason as cache_rebuild_reason,
    reuse_expectation,
};

use super::cache::source_image_display;
use super::common::OUTPUT_SCHEMA_VERSION;
use super::layout::{write_empty_state, write_kv_block, write_section};
use super::spec::ContextOutput;
use super::table::{Cell, Column, Shrink, Table};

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

/// Inserts a blank line before major diagnostic section headings so `preflight`
/// and `doctor` reports match the vertical rhythm of other commands (`CLI-27`).
pub(crate) fn format_spaced_report(text: &str) -> String {
    if text.is_empty() {
        return String::new();
    }
    let mut out = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let plain = strip_ansi_sequences(line);
        let is_section_heading = plain.starts_with("Blockers:")
            || plain.starts_with("Warnings to review:")
            || plain.starts_with("Expected on this node:")
            || plain.starts_with("Passed checks:")
            || plain.starts_with("Passed:")
            || plain.starts_with("Limitations:");
        if index > 0 && is_section_heading && out.last().is_some_and(|prev: &&str| !prev.is_empty())
        {
            out.push("");
        }
        out.push(line);
    }
    out.join("\n")
}

fn strip_ansi_sequences(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
        } else {
            out.push(ch);
        }
    }
    out
}

/// Writes a grouped report to stderr, where inline gates (the preflight run
/// by `up`, `run`, `alloc`, ...) report without disturbing command output.
pub(crate) fn print_report(title: &str, report: &Report, verbose: bool) {
    let text = format_spaced_report(&super::diagnostics::render_report_with_style(
        title,
        report,
        verbose,
        &StyleContext::stderr(),
    ));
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
    let text = format_spaced_report(&super::diagnostics::render_report_with_style(
        title,
        report,
        verbose,
        &StyleContext::stdout(),
    ));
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

pub(crate) fn print_plan_inspect_verbose_with_profile(
    plan: &Plan,
    inspection: &PlanInspection,
    cluster_profile: Option<&ClusterProfile>,
) -> io::Result<()> {
    write_plan_inspect_verbose(
        &mut io::stdout(),
        &StyleContext::stdout(),
        plan,
        inspection,
        cluster_profile,
    )
}

pub(crate) fn print_plan_inspect(inspection: &PlanInspection) -> io::Result<()> {
    write_plan_inspect(
        &mut io::stdout(),
        &StyleContext::stdout(),
        inspection,
        false,
    )
}

pub(crate) fn print_plan_inspect_tree(plan: &Plan, inspection: &PlanInspection) -> Result<()> {
    let mut writer = io::stdout();
    write_plan_inspect_tree(&mut writer, &StyleContext::stdout(), plan, inspection)
        .context("failed to write tree output")
}

pub(super) fn write_plan_inspect_tree(
    writer: &mut impl Write,
    style: &StyleContext,
    plan: &Plan,
    inspection: &PlanInspection,
) -> io::Result<()> {
    let services: Vec<&hpc_compose::planner::PlannedService> =
        plan.ordered_services.iter().collect();
    let name_to_index: std::collections::HashMap<&str, usize> = services
        .iter()
        .enumerate()
        .map(|(i, s)| (s.name.as_str(), i))
        .collect();

    let mut children: Vec<Vec<usize>> = vec![Vec::new(); services.len()];
    let mut has_parent = vec![false; services.len()];
    for (idx, svc) in services.iter().enumerate() {
        for dep in &svc.depends_on {
            if let Some(&dep_idx) = name_to_index.get(dep.name.as_str()) {
                children[dep_idx].push(idx);
                has_parent[idx] = true;
            }
        }
    }

    let roots: Vec<usize> = (0..services.len()).filter(|&i| !has_parent[i]).collect();

    for (root_i, &root_idx) in roots.iter().enumerate() {
        let is_last_root = root_i == roots.len() - 1;
        write_tree_node(
            writer,
            style,
            root_idx,
            &services,
            &children,
            inspection,
            "",
            is_last_root,
        )?;
        if !is_last_root {
            writeln!(writer)?;
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn write_tree_node(
    writer: &mut impl Write,
    style: &StyleContext,
    idx: usize,
    services: &[&hpc_compose::planner::PlannedService],
    children: &[Vec<usize>],
    inspection: &PlanInspection,
    prefix: &str,
    is_last: bool,
) -> io::Result<()> {
    // Connectors are four columns wide in both glyph sets ("├── " / "|-- ")
    // so nested levels line up identically under UTF-8 and ASCII.
    let branch = format!("{}{} ", style.glyph_tree_branch(), style.glyph_rule());
    let last = format!("{}{} ", style.glyph_tree_last(), style.glyph_rule());
    let connector = if is_last { &last } else { &branch };
    let svc = services[idx];
    let state = inspection.reuse.get(&svc.name).copied();

    let state_colored = match state {
        Some(expectation @ (ReuseExpectation::CacheHit | ReuseExpectation::LocalImagePresent)) => {
            style.success(expectation.label())
        }
        Some(
            expectation @ (ReuseExpectation::RebuildOnPrepare
            | ReuseExpectation::CacheMiss
            | ReuseExpectation::LocalImageMissing),
        ) => style.warning(expectation.label()),
        Some(expectation) => expectation.label().to_string(),
        None => "unknown".to_string(),
    };

    if prefix.is_empty() {
        writeln!(writer, "{} {}", style.heading(&svc.name), state_colored)?;
    } else {
        writeln!(
            writer,
            "{}{}{} {}",
            prefix,
            style.muted(connector),
            style.heading(&svc.name),
            state_colored,
        )?;
    }

    let child_prefix = if prefix.is_empty() {
        "    ".to_string()
    } else if is_last {
        format!("{prefix}    ")
    } else {
        format!("{prefix}{}   ", style.muted(style.glyph_tree_pipe()))
    };

    let deps: Vec<String> = svc
        .depends_on
        .iter()
        .map(|d| {
            format!(
                "{} [{}]",
                d.name.as_str(),
                style.muted(d.condition.as_str())
            )
        })
        .collect();

    let mut details = Vec::new();
    if !deps.is_empty() {
        details.push(format!("depends_on: {}", deps.join(", ")));
    }
    if let Some(ref readiness) = svc.readiness {
        details.push(format!(
            "readiness: {}",
            readiness_description(Some(readiness))
        ));
    }
    if !svc.volumes.is_empty() {
        details.push(format!("mounts: {}", svc.volumes.len()));
    }

    let detail_count = details.len() + children[idx].len();
    for (di, detail) in details.iter().enumerate() {
        let detail_connector = if di == detail_count - 1 {
            &last
        } else {
            &branch
        };
        writeln!(
            writer,
            "{}{}{}",
            child_prefix,
            style.muted(detail_connector),
            detail
        )?;
    }

    for (ci, &child_idx) in children[idx].iter().enumerate() {
        let child_is_last = ci == children[idx].len() - 1;
        write_tree_node(
            writer,
            style,
            child_idx,
            services,
            children,
            inspection,
            &child_prefix,
            child_is_last,
        )?;
    }

    Ok(())
}

pub(crate) fn build_dependency_graph(plan: &Plan) -> DependencyGraphOutput {
    let mut incoming = std::collections::BTreeMap::<String, usize>::new();
    let mut outgoing = std::collections::BTreeMap::<String, usize>::new();
    let mut nodes = Vec::with_capacity(plan.ordered_services.len());
    let mut edges = Vec::new();

    for planned in &plan.ordered_services {
        let readiness = readiness_description(planned.readiness.as_ref());
        let readiness_type = planned
            .readiness
            .as_ref()
            .map(readiness_type)
            .unwrap_or("none")
            .to_string();
        incoming.entry(planned.name.clone()).or_insert(0);
        outgoing.entry(planned.name.clone()).or_insert(0);
        nodes.push(DependencyGraphNode {
            service: planned.name.clone(),
            readiness,
            readiness_type,
        });
    }

    let node_readiness = nodes
        .iter()
        .map(|node| {
            (
                node.service.as_str(),
                (node.readiness.as_str(), node.readiness_type.as_str()),
            )
        })
        .collect::<std::collections::HashMap<_, _>>();

    for planned in &plan.ordered_services {
        for dependency in &planned.depends_on {
            *incoming.entry(planned.name.clone()).or_insert(0) += 1;
            *outgoing.entry(dependency.name.clone()).or_insert(0) += 1;
            let (readiness, readiness_type) = node_readiness
                .get(dependency.name.as_str())
                .copied()
                .unwrap_or(("none", "none"));
            edges.push(DependencyGraphEdge {
                from: dependency.name.clone(),
                to: planned.name.clone(),
                condition: dependency_condition_label(dependency.condition).to_string(),
                readiness: readiness.to_string(),
                readiness_type: readiness_type.to_string(),
            });
        }
    }

    let roots = nodes
        .iter()
        .filter(|node| incoming.get(&node.service).copied().unwrap_or(0) == 0)
        .map(|node| node.service.clone())
        .collect();
    let leaves = nodes
        .iter()
        .filter(|node| outgoing.get(&node.service).copied().unwrap_or(0) == 0)
        .map(|node| node.service.clone())
        .collect();

    DependencyGraphOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        nodes,
        edges,
        roots,
        leaves,
    }
}

pub(crate) fn print_dependency_graph_text(graph: &DependencyGraphOutput) -> io::Result<()> {
    write_dependency_graph_text(&mut io::stdout(), graph)
}

pub(crate) fn print_dependency_graph_dot(graph: &DependencyGraphOutput) -> io::Result<()> {
    write_dependency_graph_dot(&mut io::stdout(), graph)
}

pub(super) fn write_dependency_graph_text(
    writer: &mut impl Write,
    graph: &DependencyGraphOutput,
) -> io::Result<()> {
    writeln!(writer, "dependency graph:")?;
    writeln!(
        writer,
        "  roots: {}",
        if graph.roots.is_empty() {
            "none".to_string()
        } else {
            graph.roots.join(", ")
        }
    )?;
    writeln!(
        writer,
        "  leaves: {}",
        if graph.leaves.is_empty() {
            "none".to_string()
        } else {
            graph.leaves.join(", ")
        }
    )?;
    writeln!(writer)?;
    writeln!(writer, "services:")?;
    for node in &graph.nodes {
        writeln!(
            writer,
            "  {} readiness={} ({})",
            node.service, node.readiness_type, node.readiness
        )?;
    }
    writeln!(writer)?;
    writeln!(writer, "edges:")?;
    if graph.edges.is_empty() {
        writeln!(writer, "  none")?;
    } else {
        for edge in &graph.edges {
            writeln!(
                writer,
                "  {} -> {} condition={} readiness={} ({})",
                edge.from, edge.to, edge.condition, edge.readiness_type, edge.readiness
            )?;
        }
    }
    Ok(())
}

pub(super) fn write_dependency_graph_dot(
    writer: &mut impl Write,
    graph: &DependencyGraphOutput,
) -> io::Result<()> {
    writeln!(writer, "digraph hpc_compose_dependencies {{")?;
    writeln!(writer, "  rankdir=LR;")?;
    for node in &graph.nodes {
        writeln!(
            writer,
            "  \"{}\" [label=\"{}\\nreadiness: {}\"];",
            dot_escape(&node.service),
            dot_escape(&node.service),
            dot_escape(&node.readiness_type)
        )?;
    }
    for edge in &graph.edges {
        writeln!(
            writer,
            "  \"{}\" -> \"{}\" [label=\"{} / {}\"];",
            dot_escape(&edge.from),
            dot_escape(&edge.to),
            dot_escape(&edge.condition),
            dot_escape(&edge.readiness_type)
        )?;
    }
    writeln!(writer, "}}")
}

fn dependency_condition_label(condition: DependencyCondition) -> &'static str {
    condition.as_str()
}

fn readiness_type(readiness: &hpc_compose::spec::ReadinessSpec) -> &'static str {
    match readiness {
        hpc_compose::spec::ReadinessSpec::Sleep { .. } => "sleep",
        hpc_compose::spec::ReadinessSpec::Tcp { .. } => "tcp",
        hpc_compose::spec::ReadinessSpec::Log { .. } => "log",
        hpc_compose::spec::ReadinessSpec::Http { .. } => "http",
    }
}

pub(super) fn dot_escape(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

pub(super) fn write_plan_inspect_verbose(
    writer: &mut impl Write,
    style: &StyleContext,
    plan: &Plan,
    inspection: &PlanInspection,
    cluster_profile: Option<&ClusterProfile>,
) -> io::Result<()> {
    write_plan_inspect(writer, style, inspection, true)?;
    let runtime_plan = &inspection.display;
    write_section(writer, style, "Project")?;
    write_kv_block(
        writer,
        style,
        2,
        &[
            ("compose file", plan.spec_path.display().to_string()),
            ("project dir", plan.project_dir.display().to_string()),
            (
                "allocation geometry",
                format_allocation_geometry(runtime_plan),
            ),
        ],
    )?;

    for (planned, runtime) in plan
        .ordered_services
        .iter()
        .zip(runtime_plan.ordered_services.iter())
    {
        writeln!(writer)?;
        writeln!(
            writer,
            "{} {}",
            style.heading("Service"),
            style.heading(&runtime.name)
        )?;
        let mut pairs = vec![("source image", source_image_display(&runtime.source))];
        if let ImageSource::Remote(_) = &runtime.source {
            let base_path = base_image_path_for_backend(
                &runtime_plan.cache_dir,
                runtime,
                runtime_plan.runtime.backend,
            );
            pairs.push(("base cache artifact", base_path.display().to_string()));
            pairs.push((
                "base cache state",
                base_image_presence(&base_path, runtime)
                    .cache_state_label()
                    .to_string(),
            ));
        }
        pairs.push(("runtime image", runtime.runtime_image.display().to_string()));
        pairs.push((
            "runtime image state",
            inspection.reuse_for(runtime).label().to_string(),
        ));
        pairs.push(("step geometry", format_service_step_geometry(runtime)));
        if let Some(mpi) = &runtime.slurm.mpi {
            pairs.push(("mpi", mpi.mpi_type.as_srun_value().to_string()));
            if let Some(profile) = mpi.profile {
                pairs.push(("mpi profile", profile.as_str().to_string()));
            }
            if let Some(implementation) = mpi.resolved_implementation() {
                pairs.push(("mpi implementation", implementation.as_str().to_string()));
            }
        }
        if let Some(prepare) = &runtime.prepare {
            pairs.push(("prepare commands", prepare.commands.len().to_string()));
        }
        pairs.push(("reuse policy", reuse_policy_label(runtime).to_string()));
        pairs.push((
            "execution form",
            execution_form_label(&runtime.execution).to_string(),
        ));
        pairs.push((
            "resolved argv",
            execution_argv(&runtime.execution, runtime.working_dir.as_deref()).join(" "),
        ));
        pairs.push((
            "working dir",
            runtime
                .working_dir
                .as_deref()
                .unwrap_or("<image default>")
                .to_string(),
        ));
        pairs.push((
            "depends_on",
            if planned.depends_on.is_empty() {
                "0".to_string()
            } else {
                format_dependencies(&planned.depends_on)
            },
        ));
        pairs.push((
            "readiness",
            readiness_description(runtime.readiness.as_ref()),
        ));
        if let Some(reason) = cache_rebuild_reason(runtime, inspection.reuse_for(runtime)) {
            pairs.push(("rebuild reason", reason.label().to_string()));
        }
        write_kv_block(writer, style, 2, &pairs)?;
        for block in [
            format_mount_block(runtime),
            format_environment_block(runtime, cluster_profile),
            format_command_block(
                "effective srun args",
                &display_srun_command_for_backend(runtime, runtime_plan.runtime.backend),
            ),
        ] {
            for line in block.lines() {
                writeln!(writer, "  {line}")?;
            }
        }
    }
    Ok(())
}

/// How the cache treats a service's runtime image across submissions.
fn reuse_policy_label(service: &RuntimeService) -> &'static str {
    match (&service.prepare, &service.source) {
        (Some(prepare), _) if prepare.force_rebuild => {
            "rebuild on prepare because prepare.mounts are present"
        }
        (Some(_), _) => "reuse prepared image when the cached artifact is committed",
        (None, ImageSource::LocalSqsh(_)) => "uses local .sqsh directly",
        (None, ImageSource::LocalSif(_)) => "uses local .sif directly",
        (None, ImageSource::Host) => "host runtime",
        (None, ImageSource::Remote(_)) => {
            "reuse imported base image when the cached artifact is committed"
        }
    }
}

fn format_mount_block(runtime: &RuntimeService) -> String {
    let mut mounts = Vec::with_capacity(runtime.volumes.len() + 1);
    mounts.push(format!(
        "${{SLURM_SUBMIT_DIR:-$PWD}}/{}/${{SLURM_JOB_ID}}:{}",
        crate::tracked_paths::METADATA_DIR_NAME,
        crate::tracked_paths::JOB_CONTAINER_DIR
    ));
    mounts.extend(runtime.volumes.iter().cloned());
    format_debug_block("mounts", &mounts)
}

fn format_environment_block(
    runtime: &RuntimeService,
    cluster_profile: Option<&ClusterProfile>,
) -> String {
    let values = runtime
        .environment
        .iter()
        .map(|(name, _)| name.clone())
        .chain(distributed_environment_names_for_service(
            runtime,
            cluster_profile,
        ))
        .chain(parallelism_environment_names_for_service(runtime))
        .collect::<Vec<_>>();
    format_debug_block("environment", &values)
}

fn format_debug_block(label: &str, values: &[String]) -> String {
    if values.is_empty() {
        return format!("{label}: <none>");
    }

    let mut lines = vec![format!("{label}:")];
    for value in values {
        lines.push(format!("  - {value}"));
    }
    lines.join("\n")
}

fn format_command_block(label: &str, argv: &[String]) -> String {
    if argv.is_empty() {
        return format!("{label}: <none>");
    }
    if argv.len() == 1 {
        return format!("{label}: {}", argv[0]);
    }
    let mut lines = vec![format!("  {}", shell_quote_arg(&argv[0]))];
    for arg in &argv[1..] {
        lines.push(format!("    {}", shell_quote_arg(arg)));
    }
    format!("{label}:\n{}", lines.join(" \\\n"))
}

pub(super) fn shell_quote_arg(value: &str) -> String {
    if value.chars().all(|ch| {
        ch.is_ascii_alphanumeric() || matches!(ch, '/' | '.' | '_' | '-' | ':' | '=' | ',')
    }) {
        value.to_string()
    } else {
        crate::shell_quote::quote_always_with_backslash_apostrophe(value)
    }
}

pub(super) fn format_allocation_geometry(plan: &RuntimePlan) -> String {
    format!(
        "nodes={} ntasks={} ntasks_per_node={}",
        plan.slurm.allocation_nodes(),
        format_optional_u32(plan.slurm.ntasks),
        format_optional_u32(plan.slurm.ntasks_per_node)
    )
}

/// Concise single-line allocation summary for `plan` (`CLI-08`):
/// `1 node · 2 CPUs · 4G · 00:10:00 · partition: cluster default · account: cluster default`.
pub(crate) fn format_plan_allocation_summary(plan: &RuntimePlan, style: &StyleContext) -> String {
    let slurm = &plan.slurm;
    let nodes = slurm.allocation_nodes();
    let mut parts = vec![if nodes == 1 {
        "1 node".to_string()
    } else {
        format!("{nodes} nodes")
    }];

    if let Some(cpus) = slurm.cpus_per_task.map(|c| c.to_string()).or_else(|| {
        raw_submit_arg_value(&slurm.submit_args, "--cpus-per-task")
            .or_else(|| raw_submit_arg_value(&slurm.submit_args, "-c"))
            .map(str::to_string)
    }) {
        if cpus == "1" {
            parts.push("1 CPU".to_string());
        } else {
            parts.push(format!("{cpus} CPUs"));
        }
    }
    if let Some(ntasks) = slurm.ntasks {
        parts.push(if ntasks == 1 {
            "1 task".to_string()
        } else {
            format!("{ntasks} tasks")
        });
    } else if let Some(per_node) = slurm.ntasks_per_node {
        parts.push(format!("{per_node} tasks/node"));
    }

    let gres = slurm.gres.as_deref();
    let gres_requests_gpu = gres.is_some_and(hpc_compose::spec::gres_requests_gpu);
    let mut gpu_parts = Vec::new();
    if let Some(total) = slurm.gpus.filter(|_| !gres_requests_gpu) {
        gpu_parts.push(if total == 1 {
            "1 GPU".to_string()
        } else {
            format!("{total} GPUs")
        });
    }
    if let Some(per_node) = slurm.gpus_per_node {
        gpu_parts.push(if per_node == 1 {
            "1 GPU/node".to_string()
        } else {
            format!("{per_node} GPUs/node")
        });
    }
    if let Some(per_task) = slurm.gpus_per_task {
        gpu_parts.push(if per_task == 1 {
            "1 GPU/task".to_string()
        } else {
            format!("{per_task} GPUs/task")
        });
    }
    if let Some(gres) = gres.filter(|_| gres_requests_gpu) {
        gpu_parts.push(format!("gres {gres}"));
    }
    if !gpu_parts.is_empty() {
        parts.push(gpu_parts.join(", "));
    }

    if let Some(mem) = &slurm.mem {
        parts.push(mem.clone());
    } else if let Some(per_gpu) = &slurm.mem_per_gpu {
        parts.push(format!("{per_gpu}/GPU"));
    } else if let Some(per_cpu) = raw_submit_arg_value(&slurm.submit_args, "--mem-per-cpu") {
        parts.push(format!("{per_cpu}/CPU"));
    }

    if let Some(time) = &slurm.time {
        parts.push(time.clone());
    }

    parts.push(format!(
        "partition: {}",
        slurm.partition.as_deref().unwrap_or("cluster default")
    ));
    if let Some(account) = slurm.account.as_deref() {
        parts.push(format!("account: {account}"));
    }

    let sep = if style.unicode() { " · " } else { " | " };
    parts.join(sep)
}

fn raw_submit_arg_value<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    let mut value = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == name {
            value = args.next().map(String::as_str).or(value);
        } else if let Some(inline) = arg
            .strip_prefix(name)
            .and_then(|rest| rest.strip_prefix('='))
        {
            value = Some(inline);
        }
    }
    value
}

fn inspect_time_limit_warnings(plan: &RuntimePlan) -> Vec<String> {
    let allocation_limit = plan
        .slurm
        .time
        .as_deref()
        .and_then(|value| parse_slurm_time_limit(value).ok());
    let service_limits = plan
        .ordered_services
        .iter()
        .filter_map(|service| {
            service
                .slurm
                .time_limit
                .as_deref()
                .and_then(|value| parse_slurm_time_limit(value).ok())
                .map(|seconds| (service.name.as_str(), seconds))
        })
        .collect::<BTreeMap<_, _>>();
    let mut warnings = std::collections::BTreeSet::new();

    for service in &plan.ordered_services {
        let Some(raw_limit) = service.slurm.time_limit.as_deref() else {
            continue;
        };
        let Some(service_limit) = parse_slurm_time_limit(raw_limit).ok() else {
            continue;
        };
        if let Some(allocation_limit) = allocation_limit
            && service_limit > allocation_limit
        {
            warnings.insert(format!(
                "service '{}' advisory time_limit {} exceeds allocation time {}",
                service.name,
                raw_limit,
                plan.slurm.time.as_deref().unwrap_or("unknown"),
            ));
        }
        for dependency in &service.depends_on {
            let Some(dependency_limit) = service_limits.get(dependency.name.as_str()) else {
                continue;
            };
            let Some(dependency_raw) = plan
                .ordered_services
                .iter()
                .find(|candidate| candidate.name == dependency.name)
                .and_then(|candidate| candidate.slurm.time_limit.as_deref())
            else {
                continue;
            };
            if *dependency_limit < service_limit {
                warnings.insert(format!(
                    "dependency '{}' advisory time_limit {} is shorter than dependent service '{}' ({})",
                    dependency.name, dependency_raw, service.name, raw_limit
                ));
            }
        }
    }

    if let Some(distributed) = plan
        .ordered_services
        .iter()
        .find(|service| service.placement.mode == ServicePlacementMode::Distributed)
        && let Some(distributed_raw) = distributed.slurm.time_limit.as_deref()
        && let Ok(distributed_limit) = parse_slurm_time_limit(distributed_raw)
    {
        for helper in plan
            .ordered_services
            .iter()
            .filter(|service| service.name != distributed.name)
        {
            let Some(helper_raw) = helper.slurm.time_limit.as_deref() else {
                continue;
            };
            let Ok(helper_limit) = parse_slurm_time_limit(helper_raw) else {
                continue;
            };
            if helper_limit > distributed_limit {
                warnings.insert(format!(
                    "helper service '{}' advisory time_limit {} outlives distributed service '{}' ({})",
                    helper.name, helper_raw, distributed.name, distributed_raw
                ));
            } else if helper_limit < distributed_limit {
                warnings.insert(format!(
                    "helper service '{}' advisory time_limit {} may exit before distributed service '{}' ({})",
                    helper.name, helper_raw, distributed.name, distributed_raw
                ));
            }
        }
    }

    warnings.into_iter().collect()
}

pub(super) fn format_service_step_geometry(service: &RuntimeService) -> String {
    let mut parts = vec![
        format!("mode={}", service.placement.mode.label()),
        format!("nodes={}", service.placement.nodes),
        format!("ntasks={}", format_optional_u32(service.placement.ntasks)),
        format!(
            "ntasks_per_node={}",
            format_optional_u32(service.placement.ntasks_per_node)
        ),
    ];
    if service.placement.pin_to_primary_node {
        parts.push("nodelist=$HPC_COMPOSE_PRIMARY_NODE".to_string());
    }
    if let Some(indices) = &service.placement.node_indices {
        parts.push(format!(
            "node_indices={}",
            indices
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    if !service.placement.exclude_indices.is_empty() {
        parts.push(format!(
            "exclude_indices={}",
            service
                .placement
                .exclude_indices
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    parts.join(" ")
}

fn format_optional_u32(value: Option<u32>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "auto".to_string())
}

/// Writes the plan overview. Without `details` it leaves out the cache
/// directory and, when every service uses the defaults, the step geometry.
pub(super) fn write_plan_inspect(
    writer: &mut impl Write,
    style: &StyleContext,
    inspection: &PlanInspection,
    details: bool,
) -> io::Result<()> {
    let plan = &inspection.display;
    writeln!(
        writer,
        "{} {}",
        style.heading("Plan:"),
        style.heading(&plan.name)
    )?;
    let mut overview = vec![("runtime", plan.runtime.backend.as_str().to_string())];
    if details {
        overview.push(("cache dir", plan.cache_dir.display().to_string()));
    }
    overview.push(("allocation", format_plan_allocation_summary(plan, style)));
    overview.push(("service order", service_names(plan).join(" -> ")));
    write_kv_block(writer, style, 2, &overview)?;
    let warnings = inspect_time_limit_warnings(plan);
    if !warnings.is_empty() {
        write_section(writer, style, "Warnings")?;
        for warning in warnings {
            writeln!(writer, "  {} {warning}", style.warning(style.glyph_warn()))?;
        }
    }

    write_section(writer, style, "Services")?;
    let geometry = details
        || plan.ordered_services.iter().any(|service| {
            let placement = &service.placement;
            placement.mode != ServicePlacementMode::PrimaryNode
                || placement.nodes != 1
                || placement.ntasks.is_some_and(|ntasks| ntasks != 1)
        });
    let mut columns = vec![
        Column::new("service"),
        Column::new("image").shrink(Shrink::Middle),
        Column::new("cache"),
    ];
    if geometry {
        columns.extend([
            Column::new("mode"),
            Column::new("nodes").right(),
            Column::new("ntasks").right(),
        ]);
    }
    let mut table = Table::new(columns).indent(2);
    for service in &plan.ordered_services {
        let expectation = inspection.reuse_for(service);
        let cache = match expectation {
            ReuseExpectation::CacheHit | ReuseExpectation::LocalImagePresent => {
                Cell::success(expectation.label())
            }
            ReuseExpectation::RebuildOnPrepare
            | ReuseExpectation::CacheMiss
            | ReuseExpectation::LocalImageMissing => Cell::warning(expectation.label()),
            ReuseExpectation::HostRuntime => Cell::plain(expectation.label()),
        };
        let mut row = vec![
            Cell::heading(service.name.as_str()),
            Cell::plain(source_image_display(&service.source)),
            cache,
        ];
        if geometry {
            row.extend([
                Cell::plain(service.placement.mode.label()),
                Cell::plain(service.placement.nodes.to_string()),
                Cell::plain(format_optional_u32(service.placement.ntasks)),
            ]);
        }
        table.push_row(row);
    }
    table.write(writer, style)
}

pub(super) fn service_names(plan: &RuntimePlan) -> Vec<&str> {
    plan.ordered_services
        .iter()
        .map(|service| service.name.as_str())
        .collect()
}

pub(crate) fn print_interpolation_vars(
    vars: &BTreeMap<String, String>,
    sources: &BTreeMap<String, ValueSource>,
) -> io::Result<()> {
    write_interpolation_vars(&mut io::stdout(), &StyleContext::stdout(), vars, sources)
}

pub(crate) fn print_interpolation_vars_with_labels(
    vars: &BTreeMap<String, String>,
    source_labels: &BTreeMap<String, String>,
) -> io::Result<()> {
    write_interpolation_vars_with_labels(
        &mut io::stdout(),
        &StyleContext::stdout(),
        vars,
        source_labels,
    )
}

pub(super) fn write_interpolation_vars(
    writer: &mut impl Write,
    style: &StyleContext,
    vars: &BTreeMap<String, String>,
    sources: &BTreeMap<String, ValueSource>,
) -> io::Result<()> {
    let source_labels: BTreeMap<String, String> = vars
        .keys()
        .map(|key| {
            let label = sources
                .get(key)
                .map_or("unknown", |source| value_source_label(*source));
            (key.clone(), label.to_string())
        })
        .collect();
    write_interpolation_vars_with_labels(writer, style, vars, &source_labels)
}

pub(super) fn write_interpolation_vars_with_labels(
    writer: &mut impl Write,
    style: &StyleContext,
    vars: &BTreeMap<String, String>,
    source_labels: &BTreeMap<String, String>,
) -> io::Result<()> {
    if vars.is_empty() {
        return write_empty_state(
            writer,
            style,
            0,
            "the compose file references no interpolation variables",
        );
    }
    let mut table = Table::new(vec![
        Column::new("variable"),
        Column::new("value").shrink(Shrink::End),
        Column::new("source"),
    ]);
    for (key, value) in vars {
        let source_label = source_labels
            .get(key)
            .map(String::as_str)
            .unwrap_or("unknown");
        let missing = value == "<missing>" || source_label == "missing";
        table.push_row(vec![
            Cell::heading(key.as_str()),
            if missing {
                Cell::warning(value.as_str())
            } else {
                Cell::plain(value.as_str())
            },
            if missing {
                Cell::warning(source_label)
            } else {
                Cell::muted(source_label)
            },
        ]);
    }
    table.write(writer, style)
}

/// Human label for where an interpolation value came from.
pub(crate) fn value_source_label(source: ValueSource) -> &'static str {
    match source {
        ValueSource::Cli => "cli flag",
        ValueSource::Profile => "settings profile",
        ValueSource::Defaults => "settings defaults",
        ValueSource::Compose => "compose .env",
        ValueSource::Builtin => "built-in default",
        ValueSource::ProcessEnv => "environment",
        ValueSource::Secret => "secret",
    }
}

/// Short lower-case provenance tag used in `context` text output (`CLI-25`).
fn value_source_short_label(source: ValueSource) -> &'static str {
    match source {
        ValueSource::Cli => "cli",
        ValueSource::Profile => "profile",
        ValueSource::Defaults => "defaults",
        ValueSource::Compose => "compose",
        ValueSource::Builtin => "builtin",
        ValueSource::ProcessEnv => "env",
        ValueSource::Secret => "secret",
    }
}

fn format_resolved_value(value: &str, source: ValueSource, style: &StyleContext) -> String {
    format!(
        "{value}  {}",
        style.muted(&format!("({})", value_source_short_label(source)))
    )
}

fn format_resolved_path(value: &ResolvedValue<PathBuf>, style: &StyleContext) -> String {
    format_resolved_value(&value.value.display().to_string(), value.source, style)
}

/// Renders `hpc-compose context` in aligned `Settings`, `Compose`, `Paths`,
/// `Binaries`, and `Interpolation vars` blocks (`CLI-25`).
pub(crate) fn print_context_output(output: &ContextOutput) -> io::Result<()> {
    write_context_output(&mut io::stdout(), &StyleContext::stdout(), output)
}

pub(super) fn write_context_output(
    writer: &mut impl Write,
    style: &StyleContext,
    output: &ContextOutput,
) -> io::Result<()> {
    writeln!(writer, "{}", style.heading("Settings:"))?;
    let mut settings_rows = vec![
        ("cwd", output.cwd.display().to_string()),
        (
            "settings file",
            output
                .settings_path
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| style.muted("none")),
        ),
    ];
    if let Some(base) = &output.settings_base_dir {
        settings_rows.push(("settings base dir", base.display().to_string()));
    }
    settings_rows.push((
        "profile",
        output
            .selected_profile
            .clone()
            .unwrap_or_else(|| style.muted("none (builtin defaults)")),
    ));
    if let Some(login_host) = &output.login_host {
        let host_text = match &output.selected_profile {
            Some(profile) => format!(
                "{login_host}  {}",
                style.muted(&format!("(profile {profile})"))
            ),
            None => login_host.clone(),
        };
        settings_rows.push(("login host", host_text));
    } else {
        settings_rows.push(("login host", style.muted("none")));
    }
    if let Some(remote_dir) = &output.remote_dir {
        settings_rows.push(("remote dir", remote_dir.clone()));
    }
    if let Some(cluster_profile) = &output.cluster_profile {
        settings_rows.push(("cluster profile", cluster_profile.display().to_string()));
    }
    write_kv_block(writer, style, 2, &settings_rows)?;

    write_section(writer, style, "Compose")?;
    let mut compose_rows = vec![(
        "compose file",
        format_resolved_path(&output.compose_file, style),
    )];
    if output.compose_files.len() > 1 {
        let joined = output
            .compose_files
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        compose_rows.push(("compose files", joined));
    }
    if let Some(error) = output.compose_load_error.as_deref() {
        compose_rows.push(("load error", style.danger(error)));
    }
    write_kv_block(writer, style, 2, &compose_rows)?;

    write_section(writer, style, "Paths")?;
    let paths = &output.runtime_paths;
    let mut path_rows = vec![
        ("compose dir", paths.compose_dir.display().to_string()),
        ("submit dir", paths.current_submit_dir.display().to_string()),
        ("script", paths.default_script_path.display().to_string()),
        ("runtime job root", paths.runtime_job_root_pattern.clone()),
        (
            "cache dir",
            paths
                .cache_dir
                .as_ref()
                .map(|c| format_resolved_path(c, style))
                .unwrap_or_else(|| style.muted("unavailable")),
        ),
        (
            "enroot temp dir",
            format_resolved_path(&paths.enroot_temp_dir, style),
        ),
    ];
    if let Some(resume) = &paths.resume_dir {
        path_rows.push(("resume dir", format_resolved_path(resume, style)));
    }
    if let Some(export) = &paths.artifact_export_dir {
        path_rows.push((
            "artifact export",
            format_resolved_value(&export.value, export.source, style),
        ));
    }
    path_rows.push((
        "metadata root",
        format_resolved_path(&paths.metadata_root, style),
    ));
    path_rows.push(("jobs dir", format_resolved_path(&paths.jobs_dir, style)));
    write_kv_block(writer, style, 2, &path_rows)?;

    write_section(writer, style, "Binaries")?;
    let b = &output.binaries;
    let binary_rows = [
        ("enroot", &b.enroot),
        ("apptainer", &b.apptainer),
        ("singularity", &b.singularity),
        ("sbatch", &b.sbatch),
        ("srun", &b.srun),
        ("squeue", &b.squeue),
        ("sacct", &b.sacct),
        ("sstat", &b.sstat),
        ("scancel", &b.scancel),
        ("scontrol", &b.scontrol),
        ("ssh", &b.ssh),
        ("rsync", &b.rsync),
    ]
    .into_iter()
    .map(|(name, resolved)| {
        (
            name,
            format_resolved_value(&resolved.value, resolved.source, style),
        )
    })
    .collect::<Vec<_>>();
    write_kv_block(writer, style, 2, &binary_rows)?;

    write_section(writer, style, "Interpolation vars")?;
    if output.interpolation_vars.is_empty() {
        writeln!(writer, "  {}", style.muted("none"))?;
    } else {
        let var_rows: Vec<(String, String)> = output
            .interpolation_vars
            .iter()
            .map(|(key, value)| {
                let source = output
                    .interpolation_var_sources
                    .get(key)
                    .copied()
                    .unwrap_or(ValueSource::Builtin);
                (key.clone(), format_resolved_value(value, source, style))
            })
            .collect();
        write_kv_block(writer, style, 2, &var_rows)?;
    }
    Ok(())
}

pub(super) fn execution_form_label(execution: &ExecutionSpec) -> &'static str {
    match execution {
        ExecutionSpec::ImageDefault => "image-default",
        ExecutionSpec::Shell(_) => "shell",
        ExecutionSpec::Exec(_) => "exec",
    }
}

pub(super) fn readiness_description(
    readiness: Option<&hpc_compose::spec::ReadinessSpec>,
) -> String {
    match readiness {
        None => "none".to_string(),
        Some(hpc_compose::spec::ReadinessSpec::Sleep { duration }) => {
            format!("sleep {}s", duration.as_seconds())
        }
        Some(hpc_compose::spec::ReadinessSpec::Tcp {
            host,
            port,
            timeout,
        }) => format!(
            "tcp {}:{} (timeout {}s)",
            host.as_deref().unwrap_or("127.0.0.1"),
            port,
            timeout
                .map(hpc_compose::spec::SpecDuration::as_seconds)
                .unwrap_or(60)
        ),
        Some(hpc_compose::spec::ReadinessSpec::Log { pattern, timeout }) => format!(
            "log '{}' (timeout {}s)",
            pattern,
            timeout
                .map(hpc_compose::spec::SpecDuration::as_seconds)
                .unwrap_or(60)
        ),
        Some(hpc_compose::spec::ReadinessSpec::Http {
            url,
            status_code,
            timeout,
        }) => format!(
            "http {} (status {} timeout {}s)",
            url,
            status_code,
            timeout
                .map(hpc_compose::spec::SpecDuration::as_seconds)
                .unwrap_or(60)
        ),
    }
}

pub(super) fn format_dependencies(dependencies: &[ServiceDependency]) -> String {
    let mut formatted = Vec::with_capacity(dependencies.len());
    for dependency in dependencies {
        formatted.push(format!(
            "{}({})",
            dependency.name,
            dependency.condition.as_str()
        ));
    }
    formatted.join(",")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacted_runtime_plan_scrubs_service_and_prepare_env_secrets() {
        use hpc_compose::planner::{PreparedImageSpec, ServicePlacement};
        use hpc_compose::spec::{
            RuntimeConfig, ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig,
        };

        let secret_values = BTreeSet::from(["db-pass-9876".to_string()]);
        let dsn = "postgres://u:db-pass-9876@db/prod";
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
