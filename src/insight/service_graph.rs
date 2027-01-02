//! Service dependency graph for one tracked job, laid out in topological
//! layers so presentation surfaces can draw `depends_on` edges top-down.
//!
//! The graph is decoded through [`TypedConfigSnapshot`] from the job's
//! effective config snapshot (or from its compose file when no snapshot was
//! recorded), tolerating unknown fields from older or newer `hpc-compose`
//! versions without untyped YAML map walks.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::Serialize;

use crate::job::repository::{
    TypedConfigSnapshot, TypedHealthcheckSnapshot, TypedHealthcheckTest, TypedReadinessSnapshot,
    TypedServiceSlurmSnapshot, TypedServiceSnapshot,
};
use crate::job::{PsServiceRow, ServiceStatus, SubmissionRecord, is_regular_file_within_boundary};

/// Compose files larger than this are not parsed for the graph.
const MAX_COMPOSE_BYTES: u64 = 4 * 1024 * 1024;

/// Services and `depends_on` edges of one job, ordered by layer then name.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(crate) struct ServiceGraph {
    pub(crate) nodes: Vec<ServiceGraphNode>,
    pub(crate) edges: Vec<ServiceGraphEdge>,
    /// True when `depends_on` contained a cycle that had to be broken to lay
    /// out the layers. Valid specs never set this; it guards hand-edited or
    /// foreign snapshots.
    pub(crate) cycle_broken: bool,
    /// `slurm.job_name`, else the Compose project `name`, when declared.
    pub(crate) job_name: Option<String>,
}

/// One service in the dependency graph.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ServiceGraphNode {
    pub(crate) name: String,
    /// Longest `depends_on` chain above this service (roots are layer 0).
    pub(crate) layer: usize,
    pub(crate) image: Option<String>,
    /// Declared placement such as `node 0-1`, `2 nodes`, or `with api`.
    pub(crate) node_placement: Option<String>,
    pub(crate) gpus: Option<u32>,
    /// Readiness probe summary such as `http:8000`, `tcp:6379`, `log`, or `cmd`.
    pub(crate) readiness_label: Option<String>,
    pub(crate) ports: Vec<String>,
    /// True when the service is listed in `slurm.complete_on`, so its exit
    /// ends the job.
    pub(crate) completes_job: bool,
}

/// One `depends_on` edge from the upstream service to its dependent.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub(crate) struct ServiceGraphEdge {
    /// Upstream service that must reach `condition` first.
    pub(crate) from: String,
    /// Dependent service.
    pub(crate) to: String,
    /// `started`, `healthy`, or `completed_successfully`.
    pub(crate) condition: &'static str,
}

impl ServiceGraph {
    /// Returns the node for `name`, if the graph knows the service.
    #[must_use]
    pub(crate) fn node(&self, name: &str) -> Option<&ServiceGraphNode> {
        self.nodes.iter().find(|node| node.name == name)
    }

    /// Returns the edges whose dependent is `name`, ordered by upstream name.
    pub(crate) fn upstream_of<'a>(
        &'a self,
        name: &'a str,
    ) -> impl Iterator<Item = &'a ServiceGraphEdge> + 'a {
        self.edges.iter().filter(move |edge| edge.to == name)
    }
}

/// Builds the service graph for `record`.
///
/// Reads `record.config_snapshot_yaml`, falling back to `record.compose_file`
/// when no snapshot parses. Services named in `fallback_services` (for example
/// the rows of a status snapshot) are added as unconnected nodes when the YAML
/// does not declare them, so the graph never hides a running service.
#[must_use]
pub(crate) fn build_service_graph(
    record: &SubmissionRecord,
    fallback_services: &[String],
) -> ServiceGraph {
    build_service_graph_bounded(record, fallback_services, None)
}

/// Builds the service graph for `record`, enforcing an optional canonical
/// `archive_boundary` before falling back to reading `record.compose_file`
/// from disk.
#[must_use]
pub(crate) fn build_service_graph_bounded(
    record: &SubmissionRecord,
    fallback_services: &[String],
    archive_boundary: Option<&Path>,
) -> ServiceGraph {
    let document = load_config_document(record, archive_boundary);
    graph_from_document(document.as_ref(), fallback_services)
}

/// Returns the `depends_on` edges of `service` whose condition the current
/// service rows do not satisfy: what the service is still waiting for.
///
/// Conditions are read the way the supervisor enforces them:
///
/// - `started`: the dependency has been launched;
/// - `healthy`: the dependency's readiness probe has passed;
/// - `completed_successfully`: the dependency is recorded as completed, or it
///   is no longer active and its last exit code is 0.
///
/// A dependency without a row in `rows` counts as unmet, because nothing
/// shows that it ever started. A service the graph does not know, or one
/// without dependencies, yields no edges.
///
/// The edges say nothing about the service itself: one that
/// [`service_was_launched`] already had its conditions met at launch, so a
/// caller that reports what a service is waiting for asks that first.
#[must_use]
pub(crate) fn unmet_dependencies<'a>(
    graph: &'a ServiceGraph,
    service: &str,
    rows: &[PsServiceRow],
) -> Vec<&'a ServiceGraphEdge> {
    graph
        .edges
        .iter()
        .filter(|edge| edge.to == service)
        .filter(|edge| {
            let dependency = rows.iter().find(|row| row.service_name == edge.from);
            !dependency.is_some_and(|row| dependency_condition_met(row, edge.condition))
        })
        .collect()
}

/// True when the dependency described by `row` satisfies a `depends_on`
/// condition as normalized by [`normalize_condition`].
fn dependency_condition_met(row: &PsServiceRow, condition: &str) -> bool {
    match condition {
        "healthy" => row.healthy == Some(true),
        "completed_successfully" => {
            row.completed_successfully == Some(true)
                || (row.last_exit_code == Some(0) && !service_is_active(row))
        }
        _ => service_was_launched(row),
    }
}

fn service_is_active(row: &PsServiceRow) -> bool {
    row.parsed_status().is_some_and(|status| status.is_active())
}

/// True when the row records any fact that only exists once the supervisor
/// launched the service. The status alone is not enough: without runtime
/// state it is derived from the scheduler (`starting` for a local job,
/// `exited` or `failed` for a finished one).
#[must_use]
pub(crate) fn service_was_launched(row: &PsServiceRow) -> bool {
    row.started_at.is_some()
        || row.launcher_pid.is_some()
        || row.ready_at.is_some()
        || row.finished_at.is_some()
        || row.last_exit_code.is_some()
        || row.healthy == Some(true)
        || row.completed_successfully == Some(true)
        || matches!(
            row.parsed_status(),
            Some(ServiceStatus::Ready | ServiceStatus::Running | ServiceStatus::Restarting)
        )
}

fn load_config_document(
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
) -> Option<TypedConfigSnapshot> {
    if let Some(snapshot) = record.config_snapshot_yaml.as_deref()
        && let Ok(parsed) = TypedConfigSnapshot::from_yaml_str(snapshot)
    {
        return Some(parsed);
    }
    if !is_regular_file_within_boundary(&record.compose_file, archive_boundary) {
        return None;
    }
    let metadata = std::fs::metadata(&record.compose_file).ok()?;
    if !metadata.is_file() || metadata.len() > MAX_COMPOSE_BYTES {
        return None;
    }
    let raw = std::fs::read_to_string(&record.compose_file).ok()?;
    TypedConfigSnapshot::from_yaml_str(&raw).ok()
}

fn graph_from_document(
    document: Option<&TypedConfigSnapshot>,
    fallback_services: &[String],
) -> ServiceGraph {
    let complete_on: BTreeSet<String> = document
        .and_then(TypedConfigSnapshot::effective_slurm)
        .map(|slurm| slurm.complete_on.iter().cloned().collect())
        .unwrap_or_default();

    let mut nodes: BTreeMap<String, ServiceGraphNode> = BTreeMap::new();
    let mut edges: BTreeSet<ServiceGraphEdge> = BTreeSet::new();
    let mut cycle_broken = false;
    if let Some(doc) = document {
        for (name, service) in &doc.services {
            nodes.insert(
                name.clone(),
                node_from_service(name, service, complete_on.contains(name)),
            );
            for dep in &service.depends_on {
                if dep.service == *name {
                    cycle_broken = true;
                    continue;
                }
                let condition = dep
                    .condition
                    .as_deref()
                    .map_or("started", normalize_condition);
                edges.insert(ServiceGraphEdge {
                    from: dep.service.clone(),
                    to: name.clone(),
                    condition,
                });
            }
        }
    }
    for name in fallback_services {
        nodes
            .entry(name.clone())
            .or_insert_with(|| bare_node(name, complete_on.contains(name)));
    }
    // Drop edges to services the spec never declares; validation rejects
    // them, but a foreign snapshot must not produce a dangling arrow.
    let edges: Vec<ServiceGraphEdge> = edges
        .into_iter()
        .filter(|edge| nodes.contains_key(&edge.from) && nodes.contains_key(&edge.to))
        .collect();

    let names: Vec<&str> = nodes.keys().map(String::as_str).collect();
    let (layers, layout_cycle) = topological_layers(&names, &edges);
    cycle_broken |= layout_cycle;
    let mut ordered: Vec<ServiceGraphNode> = nodes
        .into_values()
        .map(|mut node| {
            node.layer = layers.get(&node.name).copied().unwrap_or(0);
            node
        })
        .collect();
    ordered.sort_by(|left, right| {
        left.layer
            .cmp(&right.layer)
            .then_with(|| left.name.cmp(&right.name))
    });
    let job_name = document.and_then(TypedConfigSnapshot::effective_job_name);
    ServiceGraph {
        nodes: ordered,
        edges,
        cycle_broken,
        job_name,
    }
}

/// Assigns each service the length of its longest upstream chain using Kahn's
/// algorithm. When only cycle members remain, the one with the fewest
/// unresolved dependencies (then the smallest name) is placed next, so a
/// cyclic spec still produces a deterministic, complete layout.
fn topological_layers(
    names: &[&str],
    edges: &[ServiceGraphEdge],
) -> (BTreeMap<String, usize>, bool) {
    let mut indegree: BTreeMap<&str, usize> = names.iter().map(|name| (*name, 0)).collect();
    let mut downstream: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for edge in edges {
        if let Some(count) = indegree.get_mut(edge.to.as_str()) {
            *count += 1;
        }
        downstream
            .entry(edge.from.as_str())
            .or_default()
            .push(edge.to.as_str());
    }
    let mut layers: BTreeMap<&str, usize> = BTreeMap::new();
    let mut ready: BTreeSet<&str> = indegree
        .iter()
        .filter(|(_, count)| **count == 0)
        .map(|(name, _)| *name)
        .collect();
    let mut placed: BTreeSet<&str> = BTreeSet::new();
    let mut cycle_broken = false;
    while placed.len() < names.len() {
        let next = match ready.pop_first() {
            Some(name) => name,
            None => {
                cycle_broken = true;
                let Some((name, _)) = indegree
                    .iter()
                    .filter(|(name, _)| !placed.contains(*name))
                    .min_by_key(|(name, count)| (**count, **name))
                else {
                    break;
                };
                *name
            }
        };
        if !placed.insert(next) {
            continue;
        }
        let layer = *layers.entry(next).or_insert(0);
        for child in downstream.get(next).map(Vec::as_slice).unwrap_or(&[]) {
            if placed.contains(child) {
                continue;
            }
            let child_layer = layers.entry(child).or_insert(0);
            *child_layer = (*child_layer).max(layer + 1);
            if let Some(count) = indegree.get_mut(child) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    ready.insert(child);
                }
            }
        }
    }
    let layers = layers
        .into_iter()
        .map(|(name, layer)| (name.to_string(), layer))
        .collect();
    (layers, cycle_broken)
}

fn bare_node(name: &str, completes_job: bool) -> ServiceGraphNode {
    ServiceGraphNode {
        name: name.to_string(),
        layer: 0,
        image: None,
        node_placement: None,
        gpus: None,
        readiness_label: None,
        ports: Vec::new(),
        completes_job,
    }
}

fn node_from_service(
    name: &str,
    service: &TypedServiceSnapshot,
    completes_job: bool,
) -> ServiceGraphNode {
    let slurm = service.effective_slurm();
    ServiceGraphNode {
        image: service.image.clone(),
        node_placement: slurm.and_then(placement_label),
        gpus: gpu_count(service),
        readiness_label: service
            .effective_readiness()
            .and_then(readiness_label)
            .or_else(|| service.healthcheck.as_ref().and_then(healthcheck_label)),
        ports: port_labels(service),
        ..bare_node(name, completes_job)
    }
}

fn normalize_condition(raw: &str) -> &'static str {
    match raw.trim() {
        "service_healthy" | "healthy" => "healthy",
        "service_completed_successfully" | "completed_successfully" => "completed_successfully",
        _ => "started",
    }
}

fn readiness_label(readiness: &TypedReadinessSnapshot) -> Option<String> {
    let kind = readiness.kind.as_deref()?;
    Some(match kind {
        "tcp" => match readiness.port.as_deref() {
            Some(port) => format!("tcp:{port}"),
            None => "tcp".to_string(),
        },
        "http" => match readiness.url.as_deref().and_then(url_port) {
            Some(port) => format!("http:{port}"),
            None => "http".to_string(),
        },
        "sleep" => match readiness.seconds {
            Some(seconds) => format!("sleep:{seconds}s"),
            None => "sleep".to_string(),
        },
        other => other.to_string(),
    })
}

/// Summarizes a Compose `healthcheck` the way `hpc-compose` translates it:
/// `curl`/`wget` URLs become `http:<port>`, `nc <host> <port>` becomes
/// `tcp:<port>`, and anything else is an opaque `cmd` probe.
fn healthcheck_label(healthcheck: &TypedHealthcheckSnapshot) -> Option<String> {
    if healthcheck.disable == Some(true) {
        return None;
    }
    let argv: Vec<String> = match healthcheck.test.as_ref()? {
        TypedHealthcheckTest::Sequence(items) => {
            if items.len() == 1 && items[0].trim() == "NONE" {
                return None;
            }
            items
                .iter()
                .flat_map(|item| item.split_whitespace())
                .map(str::to_string)
                .collect()
        }
        TypedHealthcheckTest::Shell(command) => {
            command.split_whitespace().map(str::to_string).collect()
        }
        TypedHealthcheckTest::Opaque => return Some("cmd".to_string()),
    };
    if argv.is_empty() {
        return None;
    }
    if let Some(port) = argv.iter().find_map(|word| url_port(word)) {
        return Some(format!("http:{port}"));
    }
    let uses_nc = argv
        .iter()
        .any(|word| word == "nc" || word.ends_with("/nc"));
    if uses_nc && let Some(port) = argv.iter().rev().find(|word| word.parse::<u16>().is_ok()) {
        return Some(format!("tcp:{port}"));
    }
    Some("cmd".to_string())
}

/// Port of an `http://` or `https://` URL, defaulting to 80/443.
fn url_port(url: &str) -> Option<u16> {
    let (scheme, rest) = url
        .trim_matches(|c| c == '"' || c == '\'')
        .split_once("://")?;
    let default = match scheme.to_ascii_lowercase().as_str() {
        "http" => 80,
        "https" => 443,
        _ => return None,
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    let port_text = if let Some(bracketed) = host_port.strip_prefix('[') {
        bracketed.split_once("]:").map(|(_, port)| port)
    } else {
        host_port.rsplit_once(':').map(|(_, port)| port)
    };
    match port_text {
        Some(port) => port.parse().ok(),
        None => Some(default),
    }
}

fn placement_label(slurm: &TypedServiceSlurmSnapshot) -> Option<String> {
    let placement = slurm.placement.as_ref();
    if let Some(range) = placement.and_then(|p| p.node_range.as_deref()) {
        return Some(format!("node {range}"));
    }
    if let Some(index) = slurm.node_index.as_deref() {
        return Some(format!("node {index}"));
    }
    if let Some(partner) = placement.and_then(|p| p.share_with.as_deref()) {
        return Some(format!("with {partner}"));
    }
    if let Some(count) = placement.and_then(|p| p.node_count) {
        return Some(plural_nodes(count));
    }
    if let Some(percent) = placement.and_then(|p| p.node_percent) {
        return Some(format!("{percent}% of nodes"));
    }
    slurm.nodes.map(plural_nodes)
}

fn plural_nodes(count: u64) -> String {
    if count == 1 {
        "1 node".to_string()
    } else {
        format!("{count} nodes")
    }
}

/// GPUs requested by a service: `slurm.gpus`, then `gpus_per_node`, then a
/// `gres` count (`gpu:4`, `gpu:a100:4`), then a Compose device reservation.
fn gpu_count(service: &TypedServiceSnapshot) -> Option<u32> {
    let slurm = service.effective_slurm();
    slurm
        .and_then(|s| s.gpus)
        .or_else(|| slurm.and_then(|s| s.gpus_per_node))
        .or_else(|| {
            slurm
                .and_then(|s| s.gres.as_deref())
                .and_then(gres_gpu_count)
        })
        .or_else(|| reserved_device_gpus(service))
}

fn gres_gpu_count(gres: &str) -> Option<u32> {
    gres.split(',').find_map(|entry| {
        let mut parts = entry.trim().split(':');
        if parts.next()? != "gpu" {
            return None;
        }
        parts.next_back().and_then(|count| count.parse().ok())
    })
}

fn reserved_device_gpus(service: &TypedServiceSnapshot) -> Option<u32> {
    let devices = &service
        .deploy
        .as_ref()?
        .resources
        .as_ref()?
        .reservations
        .as_ref()?
        .devices;
    let mut total: Option<u32> = None;
    for device in devices {
        let is_gpu = device.capabilities.iter().any(|cap| cap == "gpu")
            || device.driver.as_deref() == Some("nvidia");
        if let (true, Some(count)) = (is_gpu, device.count) {
            total = Some(total.unwrap_or(0).saturating_add(count));
        }
    }
    total
}

/// Published and exposed ports in declaration order, deduplicated.
fn port_labels(service: &TypedServiceSnapshot) -> Vec<String> {
    let mut labels: Vec<String> = Vec::new();
    for entry in service.ports.iter().chain(service.expose.iter()) {
        if !labels.contains(&entry.label) {
            labels.push(entry.label.clone());
        }
    }
    labels
}

#[cfg(test)]
#[path = "service_graph_tests.rs"]
mod tests;
