//! Service dependency graph for one tracked job, laid out in topological
//! layers so presentation surfaces can draw `depends_on` edges top-down.
//!
//! The graph is read tolerantly from the job's effective config snapshot (or
//! from its compose file when no snapshot was recorded) as untyped YAML, so a
//! spec written by an older or newer `hpc-compose` still yields a graph.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::Serialize;
use serde_norway::Value;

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
    /// `x-slurm.job_name`, else the Compose project `name`, when declared.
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
    /// True when the service is listed in `x-slurm.complete_on`, so its exit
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
) -> Option<Value> {
    if let Some(snapshot) = record.config_snapshot_yaml.as_deref()
        && let Ok(value) = crate::spec::parse_upgraded_snapshot_yaml(snapshot)
    {
        return Some(value);
    }
    if !is_regular_file_within_boundary(&record.compose_file, archive_boundary) {
        return None;
    }
    let metadata = std::fs::metadata(&record.compose_file).ok()?;
    if !metadata.is_file() || metadata.len() > MAX_COMPOSE_BYTES {
        return None;
    }
    let raw = std::fs::read_to_string(&record.compose_file).ok()?;
    crate::spec::parse_upgraded_snapshot_yaml(&raw)
        .or_else(|_| serde_norway::from_str::<Value>(&raw).map_err(anyhow::Error::from))
        .ok()
}

fn graph_from_document(document: Option<&Value>, fallback_services: &[String]) -> ServiceGraph {
    let complete_on: BTreeSet<String> = document
        .and_then(|doc| doc.get("slurm").or_else(|| doc.get("x-slurm")))
        .and_then(|slurm| slurm.get("complete_on"))
        .map(string_list)
        .unwrap_or_default()
        .into_iter()
        .collect();

    let mut nodes: BTreeMap<String, ServiceGraphNode> = BTreeMap::new();
    let mut edges: BTreeSet<ServiceGraphEdge> = BTreeSet::new();
    let mut cycle_broken = false;
    if let Some(services) = document
        .and_then(|doc| doc.get("services"))
        .and_then(Value::as_mapping)
    {
        for (name, service) in services {
            let Some(name) = name.as_str() else {
                continue;
            };
            nodes.insert(
                name.to_string(),
                node_from_service(name, service, complete_on.contains(name)),
            );
            for (upstream, condition) in depends_on_entries(service.get("depends_on")) {
                if upstream == name {
                    cycle_broken = true;
                    continue;
                }
                edges.insert(ServiceGraphEdge {
                    from: upstream,
                    to: name.to_string(),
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
    let job_name = document.and_then(|doc| {
        doc.get("slurm")
            .or_else(|| doc.get("x-slurm"))
            .and_then(|slurm| slurm.get("job_name"))
            .or_else(|| doc.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_string)
    });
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

fn node_from_service(name: &str, service: &Value, completes_job: bool) -> ServiceGraphNode {
    let slurm = service.get("slurm").or_else(|| service.get("x-slurm"));
    ServiceGraphNode {
        image: service
            .get("image")
            .and_then(Value::as_str)
            .map(str::to_string),
        node_placement: slurm.and_then(placement_label),
        gpus: gpu_count(service),
        readiness_label: service
            .get("readiness")
            .or_else(|| slurm.and_then(|s| s.get("readiness")))
            .and_then(readiness_label)
            .or_else(|| service.get("healthcheck").and_then(healthcheck_label)),
        ports: port_labels(service),
        ..bare_node(name, completes_job)
    }
}

/// Reads `depends_on` in list form (`[db]`, implying `started`) or mapping
/// form (`{db: {condition: service_healthy}}`).
fn depends_on_entries(value: Option<&Value>) -> Vec<(String, &'static str)> {
    match value {
        Some(Value::Sequence(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(|name| (name.to_string(), "started"))
            .collect(),
        Some(Value::Mapping(map)) => map
            .iter()
            .filter_map(|(name, spec)| {
                let name = name.as_str()?;
                let condition = spec
                    .get("condition")
                    .and_then(Value::as_str)
                    .map_or("started", normalize_condition);
                Some((name.to_string(), condition))
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn normalize_condition(raw: &str) -> &'static str {
    match raw.trim() {
        "service_healthy" | "healthy" => "healthy",
        "service_completed_successfully" | "completed_successfully" => "completed_successfully",
        _ => "started",
    }
}

fn readiness_label(readiness: &Value) -> Option<String> {
    let kind = readiness.get("type").and_then(Value::as_str)?;
    Some(match kind {
        "tcp" => match readiness.get("port").and_then(scalar_text) {
            Some(port) => format!("tcp:{port}"),
            None => "tcp".to_string(),
        },
        "http" => match readiness
            .get("url")
            .and_then(Value::as_str)
            .and_then(url_port)
        {
            Some(port) => format!("http:{port}"),
            None => "http".to_string(),
        },
        "sleep" => match readiness.get("seconds").and_then(Value::as_u64) {
            Some(seconds) => format!("sleep:{seconds}s"),
            None => "sleep".to_string(),
        },
        other => other.to_string(),
    })
}

/// Summarizes a Compose `healthcheck` the way `hpc-compose` translates it:
/// `curl`/`wget` URLs become `http:<port>`, `nc <host> <port>` becomes
/// `tcp:<port>`, and anything else is an opaque `cmd` probe.
fn healthcheck_label(healthcheck: &Value) -> Option<String> {
    if healthcheck.get("disable").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    let argv: Vec<String> = match healthcheck.get("test")? {
        Value::Sequence(items) => {
            if items.len() == 1
                && items[0]
                    .as_str()
                    .is_some_and(|first| first.trim() == "NONE")
            {
                return None;
            }
            items
                .iter()
                .filter_map(Value::as_str)
                .flat_map(str::split_whitespace)
                .map(str::to_string)
                .collect()
        }
        Value::String(command) => command.split_whitespace().map(str::to_string).collect(),
        _ => return Some("cmd".to_string()),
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

fn placement_label(slurm: &Value) -> Option<String> {
    let placement = slurm.get("placement");
    let from_placement = |key: &str| placement.and_then(|p| p.get(key));
    if let Some(range) = from_placement("node_range").and_then(scalar_text) {
        return Some(format!("node {range}"));
    }
    if let Some(index) = slurm.get("node_index").and_then(scalar_text) {
        return Some(format!("node {index}"));
    }
    if let Some(partner) = from_placement("share_with").and_then(Value::as_str) {
        return Some(format!("with {partner}"));
    }
    if let Some(count) = from_placement("node_count").and_then(Value::as_u64) {
        return Some(plural_nodes(count));
    }
    if let Some(percent) = from_placement("node_percent").and_then(Value::as_u64) {
        return Some(format!("{percent}% of nodes"));
    }
    slurm.get("nodes").and_then(Value::as_u64).map(plural_nodes)
}

fn plural_nodes(count: u64) -> String {
    if count == 1 {
        "1 node".to_string()
    } else {
        format!("{count} nodes")
    }
}

/// GPUs requested by a service: `x-slurm.gpus`, then `gpus_per_node`, then a
/// `gres` count (`gpu:4`, `gpu:a100:4`), then a Compose device reservation.
fn gpu_count(service: &Value) -> Option<u32> {
    let slurm = service.get("slurm").or_else(|| service.get("x-slurm"));
    let field = |key: &str| {
        slurm
            .and_then(|s| s.get(key))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
    };
    field("gpus")
        .or_else(|| field("gpus_per_node"))
        .or_else(|| {
            slurm
                .and_then(|s| s.get("gres"))
                .and_then(Value::as_str)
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

fn reserved_device_gpus(service: &Value) -> Option<u32> {
    let devices = service
        .get("deploy")?
        .get("resources")?
        .get("reservations")?
        .get("devices")?
        .as_sequence()?;
    let mut total: Option<u32> = None;
    for device in devices {
        let is_gpu = device
            .get("capabilities")
            .map(string_list)
            .is_some_and(|caps| caps.iter().any(|cap| cap == "gpu"))
            || device.get("driver").and_then(Value::as_str) == Some("nvidia");
        if let (true, Some(count)) = (
            is_gpu,
            device
                .get("count")
                .and_then(Value::as_u64)
                .and_then(|n| u32::try_from(n).ok()),
        ) {
            total = Some(total.unwrap_or(0).saturating_add(count));
        }
    }
    total
}

/// Published and exposed ports in declaration order, deduplicated.
fn port_labels(service: &Value) -> Vec<String> {
    let mut labels: Vec<String> = Vec::new();
    for key in ["ports", "expose"] {
        let Some(items) = service.get(key).and_then(Value::as_sequence) else {
            continue;
        };
        for item in items {
            let label = match item {
                Value::Mapping(_) => {
                    let target = item.get("target").and_then(scalar_text);
                    let published = item.get("published").and_then(scalar_text);
                    match (published, target) {
                        (Some(published), Some(target)) => Some(format!("{published}:{target}")),
                        (None, Some(target)) => Some(target),
                        _ => None,
                    }
                }
                other => scalar_text(other),
            };
            if let Some(label) = label
                && !labels.contains(&label)
            {
                labels.push(label);
            }
        }
    }
    labels
}

fn scalar_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn string_list(value: &Value) -> Vec<String> {
    match value {
        Value::Sequence(items) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        Value::String(single) => vec![single.clone()],
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record_with(snapshot: Option<&str>, compose_file: &std::path::Path) -> SubmissionRecord {
        let mut record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "job_id": "42",
            "submitted_at": 1_000,
            "compose_file": compose_file,
            "submit_dir": "/tmp",
            "script_path": "/tmp/job.sbatch",
            "cache_dir": "/tmp/cache",
            "batch_log": "/tmp/batch.out",
            "service_logs": {}
        }))
        .expect("submission record");
        record.config_snapshot_yaml = snapshot.map(str::to_string);
        record
    }

    fn graph_from_yaml(yaml: &str, fallback: &[&str]) -> ServiceGraph {
        let value: Value = serde_norway::from_str(yaml).expect("yaml");
        let fallback: Vec<String> = fallback.iter().map(|s| s.to_string()).collect();
        graph_from_document(Some(&value), &fallback)
    }

    #[test]
    fn effective_snapshot_yields_layers_labels_edges_and_job_drivers() {
        let snapshot = r#"
name: rag
x-slurm:
  nodes: 2
  complete_on: [bench]
services:
  db:
    image: postgres:16
    readiness: { type: tcp, port: 5432 }
    x-slurm: { placement: { node_range: "1" } }
  api:
    image: vllm/vllm-openai:latest
    depends_on:
      db: { condition: service_healthy }
    readiness: { type: http, url: "http://127.0.0.1:8000/health" }
    x-slurm: { gpus: 4, nodes: 1 }
  prep:
    image: python:3.12
    x-slurm: { gres: "gpu:a100:2" }
  bench:
    image: python:3.12
    depends_on:
      api: { condition: service_started }
      prep: { condition: service_completed_successfully }
    readiness: { type: log, pattern: ready }
"#;
        let tmp = tempfile::tempdir().expect("tmpdir");
        let record = record_with(Some(snapshot), &tmp.path().join("missing.yaml"));
        let graph = build_service_graph(&record, &["bench".to_string()]);

        let order: Vec<(&str, usize)> = graph
            .nodes
            .iter()
            .map(|n| (n.name.as_str(), n.layer))
            .collect();
        assert_eq!(
            order,
            vec![("db", 0), ("prep", 0), ("api", 1), ("bench", 2)]
        );
        let api = graph.node("api").expect("api node");
        assert_eq!(api.readiness_label.as_deref(), Some("http:8000"));
        assert_eq!(api.gpus, Some(4));
        assert_eq!(api.node_placement.as_deref(), Some("1 node"));
        assert_eq!(api.image.as_deref(), Some("vllm/vllm-openai:latest"));
        let db = graph.node("db").expect("db node");
        assert_eq!(db.readiness_label.as_deref(), Some("tcp:5432"));
        assert_eq!(db.node_placement.as_deref(), Some("node 1"));
        assert_eq!(graph.node("prep").and_then(|n| n.gpus), Some(2));
        let bench = graph.node("bench").expect("bench node");
        assert!(bench.completes_job);
        assert!(!api.completes_job);
        assert_eq!(bench.readiness_label.as_deref(), Some("log"));

        let edges: Vec<(&str, &str, &str)> = graph
            .edges
            .iter()
            .map(|e| (e.from.as_str(), e.to.as_str(), e.condition))
            .collect();
        assert_eq!(
            edges,
            vec![
                ("api", "bench", "started"),
                ("db", "api", "healthy"),
                ("prep", "bench", "completed_successfully"),
            ]
        );
        let upstream: Vec<&str> = graph
            .upstream_of("bench")
            .map(|e| e.from.as_str())
            .collect();
        assert_eq!(upstream, vec!["api", "prep"]);
        assert!(!graph.cycle_broken);
        assert_eq!(graph.job_name.as_deref(), Some("rag"));
    }

    #[test]
    fn compose_file_fallback_reads_list_depends_on_healthchecks_ports_and_devices() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        std::fs::write(
            &compose,
            r#"
services:
  redis:
    image: redis:7
    healthcheck:
      test: ["CMD", "nc", "-z", "127.0.0.1", "6379"]
    expose: [6379]
  web:
    image: nginx
    depends_on: [redis]
    ports: ["8080:80", { target: 443, published: 8443 }, "8080:80"]
    healthcheck:
      test: "curl -fsS https://localhost/health"
  trainer:
    image: pytorch
    depends_on: [web]
    healthcheck:
      test: ["CMD-SHELL", "python check.py"]
    deploy:
      resources:
        reservations:
          devices: [{ driver: nvidia, count: 2, capabilities: [gpu] }]
  quiet:
    image: busybox
    healthcheck: { disable: true }
"#,
        )
        .expect("write compose");
        let record = record_with(None, &compose);
        let graph = build_service_graph(&record, &[]);

        let redis = graph.node("redis").expect("redis");
        assert_eq!(redis.readiness_label.as_deref(), Some("tcp:6379"));
        assert_eq!(redis.ports, vec!["6379".to_string()]);
        let web = graph.node("web").expect("web");
        assert_eq!(web.readiness_label.as_deref(), Some("http:443"));
        assert_eq!(
            web.ports,
            vec!["8080:80".to_string(), "8443:443".to_string()]
        );
        assert_eq!(web.layer, 1);
        let trainer = graph.node("trainer").expect("trainer");
        assert_eq!(trainer.readiness_label.as_deref(), Some("cmd"));
        assert_eq!(trainer.gpus, Some(2));
        assert_eq!(trainer.layer, 2);
        assert_eq!(graph.node("quiet").expect("quiet").readiness_label, None);
        assert!(graph.edges.iter().all(|e| e.condition == "started"));
    }

    #[test]
    fn cycles_are_broken_deterministically_and_every_service_is_kept() {
        let graph = graph_from_yaml(
            r#"
services:
  a: { depends_on: [b] }
  b: { depends_on: [a] }
  c: { depends_on: [b] }
  d: { depends_on: [d] }
"#,
            &[],
        );
        assert!(graph.cycle_broken);
        let names: Vec<&str> = graph.nodes.iter().map(|n| n.name.as_str()).collect();
        assert_eq!(names.len(), 4);
        for name in ["a", "b", "c", "d"] {
            assert!(names.contains(&name), "{name} missing from {names:?}");
        }
        // The self-dependency is dropped rather than drawn as an edge.
        assert!(graph.edges.iter().all(|e| e.from != e.to));
        // `a` is placed first (fewest unresolved deps, then name), so `b`
        // follows it and `c` sits below `b`.
        let layer = |name: &str| graph.node(name).map(|n| n.layer);
        assert_eq!(layer("a"), Some(0));
        assert_eq!(layer("b"), Some(1));
        assert_eq!(layer("c"), Some(2));
        // Repeated builds are identical.
        assert_eq!(
            graph,
            graph_from_yaml(
                "services:\n  a: { depends_on: [b] }\n  b: { depends_on: [a] }\n  c: { depends_on: [b] }\n  d: { depends_on: [d] }\n",
                &[]
            )
        );
    }

    #[test]
    fn missing_config_falls_back_to_known_services_and_drops_dangling_edges() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let record = record_with(None, &tmp.path().join("gone.yaml"));
        let graph = build_service_graph(&record, &["worker".to_string(), "api".to_string()]);
        let names: Vec<&str> = graph.nodes.iter().map(|n| n.name.as_str()).collect();
        assert_eq!(names, vec!["api", "worker"]);
        assert!(graph.edges.is_empty());
        assert!(graph.nodes.iter().all(|n| n.layer == 0));

        let graph = graph_from_document(
            Some(&serde_norway::from_str("services:\n  app: { depends_on: [ghost] }\n").unwrap()),
            &[],
        );
        assert!(graph.edges.is_empty());
        assert_eq!(graph.nodes.len(), 1);
    }

    #[test]
    fn unparseable_snapshot_falls_back_to_the_compose_file() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let compose = tmp.path().join("compose.yaml");
        std::fs::write(&compose, "services:\n  solo: { image: busybox }\n").expect("write");
        let record = record_with(Some("services: [unterminated"), &compose);
        let graph = build_service_graph(&record, &[]);
        assert_eq!(graph.nodes.len(), 1);
        assert_eq!(graph.nodes[0].image.as_deref(), Some("busybox"));
        assert_eq!(graph.job_name, None);

        std::fs::write(
            &compose,
            "name: project\nx-slurm: { job_name: \"train-7b\" }\nservices: {}\n",
        )
        .expect("write");
        let graph = build_service_graph(&record_with(None, &compose), &[]);
        assert_eq!(graph.job_name.as_deref(), Some("train-7b"));
    }

    fn service_row(name: &str, fields: serde_json::Value) -> PsServiceRow {
        let mut row = serde_json::json!({
            "service_name": name,
            "path": format!("/logs/{name}.log"),
            "present": true
        });
        for (key, value) in fields.as_object().expect("object") {
            row[key] = value.clone();
        }
        serde_json::from_value(row).expect("service row")
    }

    const DEPENDENCY_CHAIN: &str = r#"
services:
  db: { image: postgres }
  prep: { image: python }
  api:
    depends_on:
      db: { condition: service_healthy }
  bench:
    depends_on:
      api: { condition: service_started }
      prep: { condition: service_completed_successfully }
"#;

    fn unmet(graph: &ServiceGraph, service: &str, rows: &[PsServiceRow]) -> Vec<(String, String)> {
        unmet_dependencies(graph, service, rows)
            .into_iter()
            .map(|edge| (edge.from.clone(), edge.condition.to_string()))
            .collect()
    }

    #[test]
    fn started_dependency_is_unmet_under_service_healthy_until_its_probe_passes() {
        let graph = graph_from_yaml(DEPENDENCY_CHAIN, &[]);
        let waiting = [service_row(
            "db",
            serde_json::json!({ "status": "starting", "started_at": 100, "healthy": false }),
        )];
        assert_eq!(
            unmet(&graph, "api", &waiting),
            [("db".to_string(), "healthy".to_string())]
        );
        let ready = [service_row(
            "db",
            serde_json::json!({ "status": "ready", "started_at": 100, "healthy": true }),
        )];
        assert!(unmet(&graph, "api", &ready).is_empty());
    }

    #[test]
    fn completed_dependency_satisfies_service_completed_successfully() {
        let graph = graph_from_yaml(DEPENDENCY_CHAIN, &[]);
        let api = service_row(
            "api",
            serde_json::json!({ "status": "running", "started_at": 120 }),
        );
        let with_prep = |fields: serde_json::Value| vec![api.clone(), service_row("prep", fields)];

        let completed = with_prep(serde_json::json!({
            "status": "exited", "completed_successfully": true, "last_exit_code": 0
        }));
        assert!(unmet(&graph, "bench", &completed).is_empty());
        // The supervisor also accepts a stopped process whose last exit code is 0.
        let exited_zero = with_prep(serde_json::json!({ "status": "exited", "last_exit_code": 0 }));
        assert!(unmet(&graph, "bench", &exited_zero).is_empty());

        let prep_unmet = [("prep".to_string(), "completed_successfully".to_string())];
        let still_running =
            with_prep(serde_json::json!({ "status": "running", "started_at": 110 }));
        assert_eq!(unmet(&graph, "bench", &still_running), prep_unmet);
        // Relaunched after an earlier clean exit: the exit code is stale.
        let relaunched = with_prep(serde_json::json!({ "status": "running", "last_exit_code": 0 }));
        assert_eq!(unmet(&graph, "bench", &relaunched), prep_unmet);
        let failed = with_prep(serde_json::json!({ "status": "failed", "last_exit_code": 1 }));
        assert_eq!(unmet(&graph, "bench", &failed), prep_unmet);
    }

    #[test]
    fn service_started_needs_a_launch_fact_and_unknown_dependencies_are_unmet() {
        let graph = graph_from_yaml(DEPENDENCY_CHAIN, &[]);
        let prep = service_row(
            "prep",
            serde_json::json!({ "completed_successfully": true }),
        );
        let api_unmet = [("api".to_string(), "started".to_string())];

        // A status derived without runtime state does not show a launch.
        for status in ["starting", "unknown", "exited"] {
            let rows = [
                prep.clone(),
                service_row("api", serde_json::json!({ "status": status })),
            ];
            assert_eq!(unmet(&graph, "bench", &rows), api_unmet, "{status}");
        }
        for launched in [
            serde_json::json!({ "status": "starting", "started_at": 120 }),
            serde_json::json!({ "status": "starting", "launcher_pid": 4242 }),
            serde_json::json!({ "status": "running" }),
            serde_json::json!({ "status": "failed", "last_exit_code": 1 }),
        ] {
            let rows = [prep.clone(), service_row("api", launched.clone())];
            assert!(unmet(&graph, "bench", &rows).is_empty(), "{launched}");
        }

        // No row at all for either dependency: both are unmet, by upstream name.
        assert_eq!(
            unmet(&graph, "bench", &[]),
            [
                ("api".to_string(), "started".to_string()),
                ("prep".to_string(), "completed_successfully".to_string()),
            ]
        );
    }

    #[test]
    fn services_without_dependencies_wait_for_nothing() {
        let graph = graph_from_yaml(DEPENDENCY_CHAIN, &[]);
        assert!(unmet_dependencies(&graph, "db", &[]).is_empty());
        assert!(unmet_dependencies(&graph, "not-in-the-graph", &[]).is_empty());
        assert!(unmet_dependencies(&ServiceGraph::default(), "db", &[]).is_empty());
    }

    #[test]
    fn url_and_gres_parsers_handle_defaults_and_typed_counts() {
        assert_eq!(url_port("http://localhost/health"), Some(80));
        assert_eq!(url_port("https://example.org"), Some(443));
        assert_eq!(url_port("http://user@[::1]:9000/x"), Some(9000));
        assert_eq!(url_port("ftp://host:21"), None);
        assert_eq!(gres_gpu_count("gpu:4"), Some(4));
        assert_eq!(gres_gpu_count("shard:1,gpu:h100:8"), Some(8));
        assert_eq!(gres_gpu_count("mps:100"), None);
    }

    #[test]
    fn healthcheck_none_and_empty_tests_are_treated_as_disabled() {
        let graph = graph_from_yaml(
            r#"
services:
  disabled_none:
    image: busybox
    healthcheck:
      test: ["NONE"]
  disabled_empty:
    image: busybox
    healthcheck:
      test: []
  enabled_cmd:
    image: busybox
    healthcheck:
      test: ["CMD", "true"]
"#,
            &[],
        );
        let disabled_none = graph.node("disabled_none").expect("disabled_none");
        let disabled_empty = graph.node("disabled_empty").expect("disabled_empty");
        let enabled_cmd = graph.node("enabled_cmd").expect("enabled_cmd");
        assert_eq!(disabled_none.readiness_label, None);
        assert_eq!(disabled_empty.readiness_label, None);
        assert_eq!(enabled_cmd.readiness_label.as_deref(), Some("cmd"));
    }

    #[test]
    fn bounded_service_graph_rejects_compose_fallback_outside_archive_boundary() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let archive = tmp.path().join("archive");
        std::fs::create_dir_all(&archive).expect("archive dir");
        let outside_compose = tmp.path().join("outside.yaml");
        std::fs::write(&outside_compose, "services:\n  secret: { image: alpine }\n")
            .expect("write outside");
        let inside_compose = archive.join("compose.yaml");
        std::fs::write(&inside_compose, "services:\n  api: { image: nginx }\n")
            .expect("write inside");
        let canonical_archive = std::fs::canonicalize(&archive).expect("canonical archive");

        // Outside the archive boundary, fallback must not read `compose_file`.
        let outside_record = record_with(None, &outside_compose);
        let bounded = build_service_graph_bounded(
            &outside_record,
            &["fallback".to_string()],
            Some(&canonical_archive),
        );
        assert!(bounded.node("secret").is_none());
        assert!(bounded.node("fallback").is_some());

        // Inside the archive boundary, fallback reads the compose file cleanly.
        let inside_record = record_with(None, &inside_compose);
        let bounded_inside =
            build_service_graph_bounded(&inside_record, &[], Some(&canonical_archive));
        let api = bounded_inside.node("api").expect("api");
        assert_eq!(api.image.as_deref(), Some("nginx"));

        // A symlink inside the archive escaping outside is also rejected.
        #[cfg(unix)]
        {
            let escape = archive.join("escape.yaml");
            std::os::unix::fs::symlink(&outside_compose, &escape).expect("symlink");
            let escape_record = record_with(None, &escape);
            let bounded_escape =
                build_service_graph_bounded(&escape_record, &[], Some(&canonical_archive));
            assert!(bounded_escape.nodes.is_empty());
        }
    }
}
