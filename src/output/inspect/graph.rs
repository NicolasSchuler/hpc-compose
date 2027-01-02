//! Dependency tree and Graphviz DOT / text dependency graph renderers.

use std::collections::{BTreeMap, HashMap};
use std::io::{self, Write};

use anyhow::{Context, Result};

use crate::cache::observation::ReuseExpectation;
use crate::planner::{Plan, PlannedService};
use crate::spec::{DependencyCondition, ReadinessSpec};
use crate::term::StyleContext;

use super::super::common::OUTPUT_SCHEMA_VERSION;
use super::plan::readiness_description;
use super::{DependencyGraphEdge, DependencyGraphNode, DependencyGraphOutput, PlanInspection};

pub(crate) fn print_plan_inspect_tree(plan: &Plan, inspection: &PlanInspection) -> Result<()> {
    let mut writer = io::stdout();
    write_plan_inspect_tree(&mut writer, &StyleContext::stdout(), plan, inspection)
        .context("failed to write tree output")
}

pub(in crate::output) fn write_plan_inspect_tree(
    writer: &mut impl Write,
    style: &StyleContext,
    plan: &Plan,
    inspection: &PlanInspection,
) -> io::Result<()> {
    let services: Vec<&PlannedService> = plan.ordered_services.iter().collect();
    let name_to_index: HashMap<&str, usize> = services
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
    let mut renderer = TreeRenderer {
        writer,
        style,
        services: &services,
        children: &children,
        inspection,
    };

    for (root_i, &root_idx) in roots.iter().enumerate() {
        let is_last_root = root_i == roots.len() - 1;
        renderer.write_node(root_idx, "", is_last_root)?;
        if !is_last_root {
            writeln!(renderer.writer)?;
        }
    }

    Ok(())
}

struct TreeRenderer<'a, W: Write> {
    writer: &'a mut W,
    style: &'a StyleContext,
    services: &'a [&'a PlannedService],
    children: &'a [Vec<usize>],
    inspection: &'a PlanInspection,
}

impl<W: Write> TreeRenderer<'_, W> {
    fn write_node(&mut self, idx: usize, prefix: &str, is_last: bool) -> io::Result<()> {
        // Connectors are four columns wide in both glyph sets ("├── " / "|-- ")
        // so nested levels line up identically under UTF-8 and ASCII.
        let branch = format!(
            "{}{} ",
            self.style.glyph_tree_branch(),
            self.style.glyph_rule()
        );
        let last = format!(
            "{}{} ",
            self.style.glyph_tree_last(),
            self.style.glyph_rule()
        );
        let connector = if is_last { &last } else { &branch };
        let svc = self.services[idx];
        let state = self.inspection.reuse_by_name(&svc.name);

        let state_colored = match state {
            Some(
                expectation @ (ReuseExpectation::CacheHit | ReuseExpectation::LocalImagePresent),
            ) => self.style.success(expectation.label()),
            Some(
                expectation @ (ReuseExpectation::RebuildOnPrepare
                | ReuseExpectation::CacheMiss
                | ReuseExpectation::LocalImageMissing),
            ) => self.style.warning(expectation.label()),
            Some(expectation) => expectation.label().to_string(),
            None => "unknown".to_string(),
        };

        if prefix.is_empty() {
            writeln!(
                self.writer,
                "{} {}",
                self.style.heading(&svc.name),
                state_colored
            )?;
        } else {
            writeln!(
                self.writer,
                "{}{}{} {}",
                prefix,
                self.style.muted(connector),
                self.style.heading(&svc.name),
                state_colored,
            )?;
        }

        let child_prefix = if prefix.is_empty() {
            "    ".to_string()
        } else if is_last {
            format!("{prefix}    ")
        } else {
            format!(
                "{prefix}{}   ",
                self.style.muted(self.style.glyph_tree_pipe())
            )
        };

        let deps: Vec<String> = svc
            .depends_on
            .iter()
            .map(|d| {
                format!(
                    "{} [{}]",
                    d.name.as_str(),
                    self.style.muted(d.condition.as_str())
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

        let detail_count = details.len() + self.children[idx].len();
        for (di, detail) in details.iter().enumerate() {
            let detail_connector = if di == detail_count - 1 {
                &last
            } else {
                &branch
            };
            writeln!(
                self.writer,
                "{}{}{}",
                child_prefix,
                self.style.muted(detail_connector),
                detail
            )?;
        }

        for (ci, &child_idx) in self.children[idx].iter().enumerate() {
            let child_is_last = ci == self.children[idx].len() - 1;
            self.write_node(child_idx, &child_prefix, child_is_last)?;
        }

        Ok(())
    }
}

pub(crate) fn build_dependency_graph(plan: &Plan) -> DependencyGraphOutput {
    let mut incoming = BTreeMap::<String, usize>::new();
    let mut outgoing = BTreeMap::<String, usize>::new();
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
        .collect::<HashMap<_, _>>();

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

pub(in crate::output) fn write_dependency_graph_text(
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

pub(in crate::output) fn write_dependency_graph_dot(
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

fn readiness_type(readiness: &ReadinessSpec) -> &'static str {
    match readiness {
        ReadinessSpec::Sleep { .. } => "sleep",
        ReadinessSpec::Tcp { .. } => "tcp",
        ReadinessSpec::Log { .. } => "log",
        ReadinessSpec::Http { .. } => "http",
    }
}

pub(in crate::output) fn dot_escape(value: &str) -> String {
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
