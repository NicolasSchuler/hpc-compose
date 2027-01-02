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
    let snapshot = TypedConfigSnapshot::from_yaml_str(yaml).expect("typed snapshot");
    let fallback: Vec<String> = fallback.iter().map(|s| s.to_string()).collect();
    graph_from_document(Some(&snapshot), &fallback)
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
        Some(
            &TypedConfigSnapshot::from_yaml_str("services:\n  app: { depends_on: [ghost] }\n")
                .unwrap(),
        ),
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
    let still_running = with_prep(serde_json::json!({ "status": "running", "started_at": 110 }));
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
    std::fs::write(&inside_compose, "services:\n  api: { image: nginx }\n").expect("write inside");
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
    let bounded_inside = build_service_graph_bounded(&inside_record, &[], Some(&canonical_archive));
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
