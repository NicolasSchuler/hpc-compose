use super::*;

#[test]
fn likely_failure_cause_prefers_specific_evidence() {
    assert_eq!(
        likely_failure_cause(
            "FAILED",
            Some(1),
            None,
            Some("torch.OutOfMemoryError: CUDA out of memory"),
            Some("train")
        )
        .as_deref(),
        Some("GPU out of memory")
    );
    assert_eq!(
        likely_failure_cause("OUT_OF_MEMORY", Some(137), None, None, None).as_deref(),
        Some("host out of memory (Slurm OUT_OF_MEMORY)")
    );
    assert_eq!(
        likely_failure_cause("TIMEOUT", None, None, None, None).as_deref(),
        Some("walltime limit reached")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(137), None, None, None).as_deref(),
        Some("killed by SIGKILL (often out of memory)")
    );
    assert_eq!(
        likely_failure_cause("FAILED", None, Some("SIGSEGV"), None, None).as_deref(),
        Some("segmentation fault (SIGSEGV)")
    );
    assert_eq!(
        likely_failure_cause(
            "FAILED",
            Some(1),
            None,
            Some("Traceback (most recent call last):"),
            Some("api")
        )
        .as_deref(),
        Some("Python exception in api")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(2), None, None, Some("api")).as_deref(),
        Some("api exited with code 2")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(0), None, None, None),
        None
    );
}

/// A `ps` row with the given status; `launched` adds the supervisor's
/// start time, which only a launched service has.
fn service_row(name: &str, status: &str, launched: bool) -> crate::job::observations::PsServiceRow {
    serde_json::from_value(serde_json::json!({
        "service_name": name,
        "path": format!("/tmp/{name}.log"),
        "present": true,
        "updated_at": null,
        "updated_age_seconds": null,
        "status": status,
        "healthy": status == "ready",
        "restart_count": 2,
        "last_exit_code": null,
        "nodelist": "node01",
        "started_at": launched.then_some(1_000),
    }))
    .expect("service row")
}

/// `client` completes the job and waits for `api` to be healthy.
fn client_after_healthy_api_graph() -> crate::insight::service_graph::ServiceGraph {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let mut record: SubmissionRecord = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "job_id": "5",
        "submitted_at": 1,
        "compose_file": tmp.path().join("compose.yaml"),
        "submit_dir": tmp.path(),
        "script_path": tmp.path().join("job.sbatch"),
        "cache_dir": tmp.path().join("cache"),
        "batch_log": tmp.path().join("batch.out"),
        "service_logs": {}
    }))
    .expect("record");
    record.config_snapshot_yaml = Some(
        "x-slurm: { complete_on: [client] }\nservices:\n  client:\n    depends_on: { api: { condition: service_healthy } }\n  api:\n    readiness: { type: http, url: \"http://localhost:8000/health\" }\n".to_string(),
    );
    crate::insight::service_graph::build_service_graph(
        &record,
        &["client".to_string(), "api".to_string()],
    )
}

#[test]
fn service_briefs_follow_dependency_order_with_graph_metadata() {
    let graph = client_after_healthy_api_graph();
    let briefs = service_briefs(
        &[
            service_row("client", "running", true),
            service_row("api", "ready", true),
        ],
        &graph,
        &Default::default(),
        true,
    );
    assert_eq!(briefs[0].name, "api");
    assert_eq!(briefs[0].readiness_label.as_deref(), Some("http:8000"));
    assert_eq!(briefs[0].healthy, Some(true));
    assert_eq!(briefs[1].name, "client");
    assert_eq!(briefs[1].depends_on, vec!["api".to_string()]);
    assert!(briefs[1].completes_job);
    assert_eq!(briefs[1].restarts, 2);
    assert_eq!(briefs[1].node.as_deref(), Some("node01"));
    // Nothing is waiting and nothing was measured: the keys are absent.
    for brief in &briefs {
        let json = serde_json::to_value(brief).expect("json");
        for key in ["waiting_on", "gpu_util_pct", "gpu_count"] {
            assert!(json.get(key).is_none(), "{}: {key}", brief.name);
        }
    }
}

#[test]
fn service_brief_names_the_dependency_an_unlaunched_service_waits_for() {
    let graph = client_after_healthy_api_graph();
    let waiting_on = |rows: &[crate::job::observations::PsServiceRow], job_running: bool| {
        let briefs = service_briefs(rows, &graph, &Default::default(), job_running);
        assert_eq!(briefs[1].name, "client");
        assert!(briefs[0].waiting_on.is_empty(), "api waits for nothing");
        briefs[1].waiting_on.clone()
    };

    // `api` was launched but its readiness probe has not passed yet.
    let blocked = [
        service_row("client", "unknown", false),
        service_row("api", "starting", true),
    ];
    assert_eq!(waiting_on(&blocked, true), ["api"]);
    let briefs = service_briefs(&blocked, &graph, &Default::default(), true);
    assert_eq!(
        serde_json::to_value(&briefs[1]).expect("json")["waiting_on"],
        serde_json::json!(["api"])
    );
    // The static dependency list is unchanged by it.
    assert_eq!(briefs[1].depends_on, ["api"]);

    // The dependency is healthy: the launch is imminent, nothing is unmet.
    let healthy = [
        service_row("client", "unknown", false),
        service_row("api", "ready", true),
    ];
    assert!(waiting_on(&healthy, true).is_empty());

    // A launched service is not waiting, whatever its dependency does now.
    let launched = [
        service_row("client", "running", true),
        service_row("api", "starting", true),
    ];
    assert!(waiting_on(&launched, true).is_empty());

    // A job that is queued or finished has no service waiting for another.
    assert!(waiting_on(&blocked, false).is_empty());
}

#[test]
fn service_brief_carries_gpu_fields_only_for_measured_attribution() {
    use crate::job::measurements::ServiceGpuAttribution;

    let graph = client_after_healthy_api_graph();
    let rows = [
        service_row("client", "running", true),
        service_row("api", "ready", true),
    ];
    let attribution = std::collections::BTreeMap::from([(
        "api".to_string(),
        ServiceGpuAttribution {
            gpu_count: 2,
            gpu_util_pct: Some(87.5),
        },
    )]);
    let briefs = service_briefs(&rows, &graph, &attribution, true);
    assert_eq!(briefs[0].name, "api");
    assert_eq!(briefs[0].gpu_count, Some(2));
    assert_eq!(briefs[0].gpu_util_pct, Some(87.5));
    // `client` has no measured attribution: absent, not zero.
    assert_eq!(briefs[1].gpu_count, None);
    assert_eq!(briefs[1].gpu_util_pct, None);
    let client = serde_json::to_value(&briefs[1]).expect("json");
    assert!(client.get("gpu_count").is_none());
    assert!(client.get("gpu_util_pct").is_none());

    // Devices attributed without a utilization reading (MIG slices), a
    // reading out of range, and a count of zero.
    let odd = std::collections::BTreeMap::from([
        (
            "api".to_string(),
            ServiceGpuAttribution {
                gpu_count: 1,
                gpu_util_pct: None,
            },
        ),
        (
            "client".to_string(),
            ServiceGpuAttribution {
                gpu_count: 0,
                gpu_util_pct: Some(104.0),
            },
        ),
    ]);
    let briefs = service_briefs(&rows, &graph, &odd, true);
    assert_eq!(
        (briefs[0].gpu_count, briefs[0].gpu_util_pct),
        (Some(1), None)
    );
    assert_eq!(
        (briefs[1].gpu_count, briefs[1].gpu_util_pct),
        (None, Some(100.0))
    );
}

/// The service brief as it was before `gpu_util_pct`, `gpu_count` and
/// `waiting_on` existed, as an earlier CLI release reads it.
#[derive(Debug, serde::Deserialize, serde::Serialize, PartialEq)]
struct ServiceBriefBeforeInsightFields {
    name: String,
    status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    healthy: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    readiness_label: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    depends_on: Vec<String>,
    #[serde(default)]
    restarts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    exit_code: Option<i32>,
    #[serde(default)]
    completes_job: bool,
}

/// The telemetry brief as it was before the history metadata, the CPU
/// history, the GPU count and the pattern findings existed.
#[derive(Debug, serde::Deserialize, serde::Serialize, PartialEq)]
struct TelemetryBriefBeforeInsightFields {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gpu_util_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    vram_used_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    vram_total_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    power_w: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    power_limit_w: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cpu_util_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    gpu_util_history: Vec<Option<u8>>,
    #[serde(default)]
    observed_nodes: usize,
    #[serde(default)]
    expected_nodes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    telemetry_uptime_pct: Option<f64>,
}

/// `jobs list --with-status --format json` of one running two-node GPU
/// job, recorded from the release before the insight fields existed.
const PAYLOAD_WITHOUT_INSIGHT_FIELDS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/jobs_list_with_status/without_insight_fields.json"
));
/// Recordings with the insight fields: the same job as
/// [`PAYLOAD_WITHOUT_INSIGHT_FIELDS`] a few minutes later, and the jobs of
/// the `cli_runtime` end-to-end test (measured per-service GPU use, a
/// waiting service, a CPU-only job, a sampling gap).
const PAYLOADS_WITH_INSIGHT_FIELDS: [&str; 2] = [
    include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jobs_list_with_status/with_insight_fields.json"
    )),
    include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/jobs_list_with_status/with_service_insight_fields.json"
    )),
];
const SERVICE_INSIGHT_KEYS: [&str; 3] = ["gpu_util_pct", "gpu_count", "waiting_on"];
const TELEMETRY_INSIGHT_KEYS: [&str; 6] = [
    "gpu_count",
    "history_interval_seconds",
    "history_end_unix",
    "cpu_util_history",
    "pattern_findings",
    "pattern_window_seconds",
];
/// Per-collector measurement times, added after the insight fields; the
/// recordings above predate them.
const TELEMETRY_SAMPLE_TIME_KEYS: [&str; 2] = ["gpu_sampled_at_unix", "cpu_sampled_at_unix"];

fn recorded_jobs(payload: &str) -> Vec<serde_json::Value> {
    serde_json::from_str::<serde_json::Value>(payload).expect("payload")["jobs"]
        .as_array()
        .expect("jobs")
        .clone()
}

#[test]
fn a_payload_recorded_before_the_insight_fields_reads_and_writes_as_before() {
    let recorded = recorded_jobs(PAYLOAD_WITHOUT_INSIGHT_FIELDS);
    let envelope: RemoteJobsListEnvelope =
        serde_json::from_str(PAYLOAD_WITHOUT_INSIGHT_FIELDS).expect("envelope");
    assert_eq!(envelope.jobs.len(), recorded.len());
    assert!(!recorded.is_empty());
    let mut briefs = 0;
    for (entry, recorded) in envelope.jobs.iter().zip(&recorded) {
        // Nothing the earlier release wrote is lost or reinterpreted, and
        // no key it did not write appears.
        assert_eq!(&serde_json::to_value(entry).expect("json"), recorded);
        if let Some(telemetry) = &entry.telemetry {
            briefs += 1;
            assert_eq!(telemetry.gpu_count, None);
            assert_eq!(telemetry.history_interval_seconds, None);
            assert_eq!(telemetry.history_end_unix, None);
            assert!(telemetry.cpu_util_history.is_empty());
            assert!(telemetry.pattern_findings.is_empty());
            assert_eq!(telemetry.pattern_window_seconds, None);
            assert!(!telemetry.gpu_util_history.is_empty());
        }
        for service in &entry.services {
            briefs += 1;
            assert_eq!(service.gpu_util_pct, None);
            assert_eq!(service.gpu_count, None);
            assert!(service.waiting_on.is_empty());
        }
    }
    assert!(
        briefs >= 4,
        "the recording holds a telemetry and service briefs"
    );
}

#[test]
fn a_payload_with_the_insight_fields_reads_unchanged_through_the_earlier_field_set() {
    let (mut telemetry_keys, mut service_keys) = (
        std::collections::BTreeSet::new(),
        std::collections::BTreeSet::new(),
    );
    let mut recorded = Vec::new();
    let mut entries = Vec::new();
    for payload in PAYLOADS_WITH_INSIGHT_FIELDS {
        recorded.extend(recorded_jobs(payload));
        let envelope: RemoteJobsListEnvelope = serde_json::from_str(payload).expect("envelope");
        entries.extend(envelope.jobs);
    }
    assert_eq!(entries.len(), recorded.len());
    for (entry, recorded) in entries.iter().zip(&recorded) {
        // The current reader round-trips it.
        assert_eq!(&serde_json::to_value(entry).expect("json"), recorded);

        // A reader that knows only the earlier fields gets every one of
        // them with the value it had, and loses nothing but the new keys.
        if let Some(telemetry) = recorded.get("telemetry") {
            let earlier: TelemetryBriefBeforeInsightFields =
                serde_json::from_value(telemetry.clone()).expect("earlier telemetry brief");
            let mut expected = telemetry.clone();
            let object = expected.as_object_mut().expect("telemetry object");
            for key in TELEMETRY_INSIGHT_KEYS {
                if object.remove(key).is_some() {
                    telemetry_keys.insert(key);
                }
            }
            assert_eq!(serde_json::to_value(&earlier).expect("json"), expected);
        }
        for service in recorded
            .get("services")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
        {
            let earlier: ServiceBriefBeforeInsightFields =
                serde_json::from_value(service.clone()).expect("earlier service brief");
            let mut expected = service.clone();
            let object = expected.as_object_mut().expect("service object");
            for key in SERVICE_INSIGHT_KEYS {
                if object.remove(key).is_some() {
                    service_keys.insert(key);
                }
            }
            assert_eq!(serde_json::to_value(&earlier).expect("json"), expected);
        }
    }
    // The recording exercises every new key.
    assert_eq!(telemetry_keys.into_iter().collect::<Vec<_>>(), {
        let mut keys = TELEMETRY_INSIGHT_KEYS.to_vec();
        keys.sort_unstable();
        keys
    });
    assert_eq!(service_keys.into_iter().collect::<Vec<_>>(), {
        let mut keys = SERVICE_INSIGHT_KEYS.to_vec();
        keys.sort_unstable();
        keys
    });
}

#[test]
fn the_earlier_field_sets_match_the_briefs_minus_the_insight_fields() {
    // Guards the two frozen structs above: serialising a fully filled
    // current brief and dropping the new keys leaves exactly their fields.
    let service = crate::job::repository::InventoryServiceBrief {
        name: "api".into(),
        status: "ready".into(),
        healthy: Some(true),
        node: Some("node01".into()),
        readiness_label: Some("http:8000".into()),
        depends_on: vec!["db".into()],
        restarts: 1,
        exit_code: Some(0),
        completes_job: true,
        gpu_util_pct: Some(50.0),
        gpu_count: Some(1),
        waiting_on: vec!["db".into()],
    };
    let mut json = serde_json::to_value(&service).expect("json");
    for key in SERVICE_INSIGHT_KEYS {
        assert!(json.as_object_mut().expect("object").remove(key).is_some());
    }
    let earlier: ServiceBriefBeforeInsightFields =
        serde_json::from_value(json.clone()).expect("earlier");
    assert_eq!(serde_json::to_value(&earlier).expect("json"), json);

    let telemetry = crate::job::repository::InventoryTelemetryBrief {
        gpu_util_pct: Some(90.0),
        vram_used_mib: Some(1),
        vram_total_mib: Some(2),
        power_w: Some(3.0),
        power_limit_w: Some(4.0),
        cpu_util_pct: Some(5.0),
        gpu_util_history: vec![Some(90), None],
        observed_nodes: 1,
        expected_nodes: 2,
        telemetry_uptime_pct: Some(99.0),
        gpu_count: Some(8),
        history_interval_seconds: Some(30),
        history_end_unix: Some(1_800_000_000),
        cpu_util_history: vec![None, Some(5)],
        pattern_findings: vec![crate::job::repository::InventoryPatternFindingBrief {
            id: "periodic_dips".into(),
            severity: "warn".into(),
            title: "Periodic GPU utilization dips".into(),
            short_summary: "dips to 45% about every 1m".into(),
            summary: "GPU utilization swings.".into(),
        }],
        pattern_window_seconds: Some(900),
        gpu_sampled_at_unix: Some(1_799_992_800),
        cpu_sampled_at_unix: Some(1_800_000_000),
    };
    let mut json = serde_json::to_value(&telemetry).expect("json");
    for key in TELEMETRY_INSIGHT_KEYS
        .into_iter()
        .chain(TELEMETRY_SAMPLE_TIME_KEYS)
    {
        assert!(json.as_object_mut().expect("object").remove(key).is_some());
    }
    let earlier: TelemetryBriefBeforeInsightFields =
        serde_json::from_value(json.clone()).expect("earlier");
    assert_eq!(serde_json::to_value(&earlier).expect("json"), json);
}
