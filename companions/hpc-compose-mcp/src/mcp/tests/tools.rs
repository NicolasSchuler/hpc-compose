use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use serde_json::{Value as JsonValue, json};

#[cfg(unix)]
use super::write_test_script;
use super::{assert_matches_json_schema, test_config};
use crate::mcp::descriptors::tool_descriptors;
use crate::mcp::fs_scope::encode_service_log_filename;
use crate::mcp::protocol::McpTool;
use crate::mcp::sanitize::{project_fleet_job, summarize_tool_call_text};
use crate::mcp::tools::{McpServerConfig, McpSession};
use crate::policy::{ALLOWED_TOOLS, MAX_EVENTS, MAX_SESSION_RECEIPTS};
use crate::process::DEFAULT_CLI_TIMEOUT;

#[test]
fn mcp_session_exposes_eight_tools_with_schemas_and_gates_log_and_extract() {
    let tmp = tempfile::tempdir().unwrap();
    let logs_dir = tmp.path().join(".hpc-compose/9001/logs");
    fs::create_dir_all(&logs_dir).unwrap();
    fs::write(
        logs_dir.join(encode_service_log_filename("api-worker")),
        "step=1 loss=2.1 HF_TOKEN=hf_123456789012345678901234\nstep=2 loss=1.5 tokens_per_s=4100\n",
    )
    .unwrap();

    let mut ro_sess = McpSession::new(test_config(
        "hpc-compose",
        tmp.path().to_path_buf(),
        Some(tmp.path().to_path_buf()),
        false,
    ));
    let list_resp = ro_sess
        .handle_rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
        .unwrap();
    let tools = list_resp["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 6);
    assert!(
        !tools
            .iter()
            .any(|t| matches!(t["name"].as_str(), Some("log_window" | "extract")))
    );
    for tool in tools {
        let schema = &tool["inputSchema"];
        assert_eq!(schema["type"], "object", "tool missing inputSchema: {tool}");
        assert!(schema["properties"].is_object());
        assert!(schema["required"].is_array());
        assert_eq!(schema["additionalProperties"], false);
        assert_eq!(
            tool["outputSchema"]["type"], "object",
            "tool missing outputSchema: {tool}"
        );
        assert!(
            tool["title"].as_str().is_some_and(|s| !s.is_empty()),
            "tool missing title: {tool}"
        );
    }

    // Unknown / mutating tools rejected with -32602 via JSON-RPC and Err via call_tool.
    assert!(ro_sess.call_tool("cancel", &json!({})).is_err());
    let cancel_rpc = ro_sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "cancel", "arguments": {} }
        }))
        .unwrap();
    assert_eq!(cancel_rpc["error"]["code"], -32602);

    // Both `log_window` and `extract` are consent-gated in telemetry-only mode and return
    // MCP `isError: true` over JSON-RPC.
    let lw_rpc = ro_sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "log_window",
                "arguments": { "job_id": "9001", "service": "api-worker" }
            }
        }))
        .unwrap();
    assert_eq!(lw_rpc["result"]["isError"], true);
    assert!(
        ro_sess
            .call_tool(
                "extract",
                &json!({
                    "job_id": "9001",
                    "service": "api-worker",
                    "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                    "value_group": 2
                })
            )
            .is_err()
    );

    // With explicit consent, both `log_window` and `extract` resolve encoded service log
    // filenames (`api_x2d_worker.log`), scrub secrets, and enforce monotone/bounds.
    let mut sess = McpSession::new(test_config(
        "hpc-compose",
        tmp.path().to_path_buf(),
        Some(tmp.path().to_path_buf()),
        true,
    ));
    let lw = sess
        .call_tool(
            "log_window",
            &json!({"job_id": "9001", "service": "api-worker", "max_lines": 1}),
        )
        .unwrap();
    let line0 = lw["data"]["lines"][0].as_str().unwrap();
    assert!(line0.contains("HF_TOKEN=<redacted>"), "{line0}");
    assert!(!line0.contains("hf_1234567890"), "{line0}");

    let next_offset = lw["data"]["bytes_read"].as_u64().unwrap();
    let lw2 = sess
        .call_tool(
            "log_window",
            &json!({
                "job_id": "9001",
                "service": "api-worker",
                "log_offset": next_offset,
                "max_lines": 1
            }),
        )
        .unwrap();
    let line1 = lw2["data"]["lines"][0].as_str().unwrap();
    assert!(
        line1.contains("step=2 loss=1.5 tokens_per_s=4100"),
        "{line1}"
    );

    let ext = sess
        .call_tool(
            "extract",
            &json!({
                "job_id": "9001",
                "service": "api-worker",
                "name": "loss",
                "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                "x_group": 1,
                "value_group": 2,
                "unit": "nats",
                "monotone": true
            }),
        )
        .unwrap();
    assert_eq!(ext["call_id"], "c3");
    assert_eq!(ext["data"]["matched_count"], 2);
    assert_eq!(ext["data"]["value_last"], 1.5);

    let secret_probe = sess
        .call_tool(
            "extract",
            &json!({
                "job_id": "9001",
                "service": "api-worker",
                "pattern": r"hf_([0-9]+)",
                "value_group": 1
            }),
        )
        .unwrap();
    assert_eq!(secret_probe["data"]["matched_count"], 0);

    // Non-monotone log fails when `monotone: true`.
    fs::write(
        logs_dir.join("trainer.log"),
        "step=5 loss=2.1\nstep=2 loss=1.5\n",
    )
    .unwrap();
    assert!(
        sess.call_tool(
            "extract",
            &json!({
                "job_id": "9001",
                "service": "trainer",
                "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                "x_group": 1,
                "value_group": 2,
                "monotone": true
            })
        )
        .is_err()
    );
}

#[test]
fn fleet_offline_archive_rejects_remote_and_project_fleet_job_strips_error_log_lines() {
    let tmp = tempfile::tempdir().unwrap();
    let archive = tmp.path().join("archive");
    fs::create_dir_all(&archive).unwrap();

    let mut sess = McpSession::new(test_config(
        "/nonexistent/must-not-run",
        tmp.path().to_path_buf(),
        Some(archive),
        false,
    ));
    assert!(
        sess.call_tool("fleet", &json!({"remote": "login01"}))
            .is_err()
    );

    let raw_job = json!({
        "job_id": "777",
        "failure": {
            "scheduler_state": "FAILED",
            "error_log_line": "FATAL secret=hunter2"
        }
    });
    let (projected, used_log) = project_fleet_job(&raw_job, false);
    assert!(!used_log);
    assert!(projected["failure"].get("error_log_line").is_none());
    assert_eq!(projected["failure"]["scheduler_state"], "FAILED");

    let (consented, used_log_consented) = project_fleet_job(&raw_job, true);
    assert!(used_log_consented);
    assert_eq!(
        consented["failure"]["error_log_line"],
        "FATAL secret=<redacted>"
    );
}

#[cfg(unix)]
#[test]
fn fleet_archive_root_routes_through_cli_json_and_preserves_external_archive_paths() {
    let tmp = tempfile::tempdir().unwrap();
    let project = tmp.path().join("local-project");
    let archive = tmp.path().join("exported-archive");
    fs::create_dir_all(&project).unwrap();
    fs::create_dir_all(&archive).unwrap();

    let argv_log = tmp.path().join("fleet-archive-argv.txt");
    let fake_cli = tmp.path().join("fake-archive-fleet.sh");
    let payload = json!({
        "schema_version": 1,
        "scan_root": archive,
        "jobs": [
            {
                "job_id": "5001",
                "display_name": "train-run",
                "kind": "main",
                "is_latest": true,
                "submitted_at": 1_700_000_000u64,
                "compose_file": "/remote/cluster/exp/compose.yaml",
                "submit_dir": "/remote/cluster/exp",
                "scheduler_state": "COMPLETED",
                "wall_elapsed_seconds": 60u64,
                "wall_limit_seconds": 3600u64,
                "services": [{"name": "trainer", "blob": "stripped"}]
            },
            {
                "job_id": "local-1730000000-26501",
                "kind": "main",
                "is_latest": false,
                "submitted_at": 1_699_000_000u64,
                "compose_file": "/remote/cluster/demo-proj/compose.yaml",
                "submit_dir": "/remote/cluster/demo-proj"
            }
        ]
    });
    write_test_script(
        &fake_cli,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\ncat <<'EOF'\n{}\nEOF\n",
            argv_log.display(),
            payload
        ),
    );

    let mut sess = McpSession::new(test_config(
        fake_cli.to_str().unwrap(),
        project,
        Some(archive.clone()),
        false,
    ));

    let fleet = sess.call_tool("fleet", &json!({})).unwrap();
    let recorded = fs::read_to_string(&argv_log).unwrap();
    let recorded_args: Vec<&str> = recorded.lines().collect();
    assert_eq!(
        recorded_args,
        vec![
            "jobs",
            "list",
            "--archive-root",
            &archive.display().to_string(),
            "--format",
            "json",
        ]
    );
    assert_eq!(fleet["data"]["mode"], "archive_offline");
    assert_eq!(fleet["data"]["scan_root"], json!(archive));
    assert_eq!(fleet["data"]["total"], 2);
    assert_eq!(fleet["data"]["returned"], 2);
    let jobs = fleet["data"]["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[0]["job_id"], "5001");
    assert_eq!(jobs[0]["display_name"], "train-run");
    assert_eq!(jobs[0]["scheduler_state"], "COMPLETED");
    assert_eq!(jobs[0]["wall_elapsed_seconds"], 60);
    assert_eq!(jobs[0]["wall_limit_seconds"], 3600);
    assert!(jobs[0].get("services").is_none());
    assert_eq!(jobs[1]["job_id"], "local-1730000000-26501");
    assert_eq!(jobs[1]["display_name"], "demo-proj");
}

#[cfg(unix)]
#[test]
fn observation_tools_keep_legacy_execution_material_out_of_rpc_and_receipts() {
    let tmp = tempfile::tempdir().unwrap();
    let fake_cli = tmp.path().join("old-cli");
    write_test_script(
        &fake_cli,
        r#"#!/bin/sh
cat <<'EOF'
{
    "schema_version": 1,
    "job_id": "42",
    "record": {
        "job_id": "42",
        "kind": "notebook",
        "command_override": ["jupyter","lab","--ServerApp.token","legacy-canary"],
        "config_snapshot_yaml": "command: jupyter --ServerApp.token=legacy-canary",
        "private_launch_field": "legacy-canary"
    },
    "scheduler": {"state": "RUNNING"}
}
EOF
"#,
    );
    for allow_log_windows in [false, true] {
        let mut session = McpSession::new(test_config(
            fake_cli.to_str().unwrap(),
            tmp.path().to_path_buf(),
            None,
            allow_log_windows,
        ));
        for name in ["status", "stats"] {
            let response = session
                .handle_rpc(&json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": name, "arguments": {"job_id": "42"}}
                }))
                .unwrap();
            assert!(!response.to_string().contains("legacy-canary"));
            let result = &response["result"]["structuredContent"];
            assert_eq!(result["data"]["record"]["job_id"], "42");
            assert_eq!(result["data"]["scheduler"]["state"], "RUNNING");
            let text = response["result"]["content"][0]["text"].as_str().unwrap();
            assert!(
                !text.contains("legacy-canary"),
                "text summary must not leak legacy material: {text}"
            );
            assert!(
                text.contains(name) && text.contains("42"),
                "text summary should concisely name the tool and job: {text}"
            );
            assert!(
                serde_json::from_str::<JsonValue>(text).is_err(),
                "content[0].text should be a concise human summary, not duplicated JSON: {text}"
            );
            let id = result["call_id"].as_str().unwrap();
            assert_eq!(session.get_recorded_result(id).unwrap(), &result["data"]);
            assert_eq!(
                result["receipt"]["payload_bytes"],
                result["data"].to_string().len()
            );
        }
    }
}

#[test]
fn receipt_ledger_is_bounded_and_reports_expired_references() {
    let tmp = tempfile::tempdir().unwrap();
    let mut sess = McpSession::new(test_config(
        "hpc-compose",
        tmp.path().to_path_buf(),
        Some(tmp.path().to_path_buf()),
        false,
    ));
    for i in 0..(MAX_SESSION_RECEIPTS + 5) {
        sess.record_call(McpTool::Status, format!("n={i}"), false, json!({"n": i}));
    }
    assert_eq!(sess.receipts.len(), MAX_SESSION_RECEIPTS);
    assert_eq!(sess.results_by_call_id.len(), MAX_SESSION_RECEIPTS);

    let err = sess.get_recorded_result("c1").unwrap_err().to_string();
    assert!(err.contains("expired reference"), "{err}");
    assert!(sess.get_recorded_result("c6").is_ok());
    let unknown = sess.get_recorded_result("c9999").unwrap_err().to_string();
    assert!(unknown.contains("unknown call_id"), "{unknown}");
}

#[cfg(unix)]
#[test]
fn fleet_receipt_tracks_included_log_text_when_error_log_line_is_retained() {
    let tmp = tempfile::tempdir().unwrap();
    let fake_cli = tmp.path().join("fake-fleet.sh");
    write_test_script(
        &fake_cli,
        r#"#!/bin/sh
echo '{"schema_version":1,"jobs":[{"job_id":"77","failure":{"scheduler_state":"FAILED","error_log_line":"FATAL password: hunter2"}}]}'
"#,
    );

    let mut ro = McpSession::new(test_config(
        fake_cli.to_str().unwrap(),
        tmp.path().to_path_buf(),
        None,
        false,
    ));
    let ro_res = ro.call_tool("fleet", &json!({})).unwrap();
    assert_eq!(ro_res["receipt"]["included_log_text"], false);
    assert!(
        ro_res["data"]["jobs"][0]["failure"]
            .get("error_log_line")
            .is_none()
    );

    let mut consented = McpSession::new(test_config(
        fake_cli.to_str().unwrap(),
        tmp.path().to_path_buf(),
        None,
        true,
    ));
    let yes_res = consented.call_tool("fleet", &json!({})).unwrap();
    assert_eq!(yes_res["receipt"]["included_log_text"], true);
    let scrubbed = yes_res["data"]["jobs"][0]["failure"]["error_log_line"]
        .as_str()
        .unwrap();
    assert_eq!(scrubbed, "FATAL password: <redacted>");

    write_test_script(
        &fake_cli,
        r#"#!/bin/sh
echo '{"schema_version":1,"jobs":[{"job_id":"78","failure":{"scheduler_state":"FAILED"}}]}'
"#,
    );
    let no_line_res = consented.call_tool("fleet", &json!({})).unwrap();
    assert_eq!(no_line_res["receipt"]["included_log_text"], false);
}

#[cfg(unix)]
#[test]
fn tool_descriptors_mark_all_tools_read_only_and_drift_forwards_compose_files() {
    let ro_tools = tool_descriptors(false);
    assert_eq!(ro_tools.len(), 6);
    let full_tools = tool_descriptors(true);
    assert_eq!(full_tools.len(), ALLOWED_TOOLS.len());
    for tool in &full_tools {
        assert_eq!(tool["annotations"]["readOnlyHint"], true);
        assert_eq!(tool["annotations"]["destructiveHint"], false);
        assert_eq!(tool["annotations"]["idempotentHint"], true);
        let is_local_only = matches!(tool["name"].as_str(), Some("log_window" | "extract"));
        assert_eq!(
            tool["annotations"]["openWorldHint"], !is_local_only,
            "openWorldHint mismatch on {}",
            tool["name"]
        );
        assert_eq!(tool["outputSchema"]["type"], "object");
        assert!(tool["title"].as_str().is_some_and(|t| !t.is_empty()));
    }

    let tmp = tempfile::tempdir().unwrap();
    let fake_cli = tmp.path().join("fake-hpc-compose");
    let argv_out = tmp.path().join("argv.txt");
    write_test_script(
        &fake_cli,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\necho '{{\"schema_version\":1,\"job_id\":\"42\",\"config_changes\":[],\"resource_changes\":[]}}'\n",
            argv_out.display()
        ),
    );

    let mut sess = McpSession::new(McpServerConfig {
        hpc_compose_bin: fake_cli.to_str().unwrap().to_string(),
        project_root: tmp.path().to_path_buf(),
        archive_root: None,
        compose_files: vec![PathBuf::from("train.yaml"), PathBuf::from("site.yaml")],
        allow_log_windows: false,
        cli_timeout: DEFAULT_CLI_TIMEOUT,
    });
    let resp = sess.call_tool("drift", &json!({"job_id": "42"})).unwrap();
    assert_eq!(resp["data"]["job_id"], "42");
    let recorded = fs::read_to_string(&argv_out).unwrap();
    let args: Vec<&str> = recorded.lines().collect();
    assert_eq!(
        args,
        vec![
            "diff",
            "--against-spec",
            "-f",
            "train.yaml",
            "-f",
            "site.yaml",
            "--job-id",
            "42",
            "--format",
            "json"
        ]
    );
}

#[cfg(unix)]
#[test]
fn fleet_scopes_to_project_root_projects_compact_entries_paginates_and_summarizes_content() {
    let tmp = tempfile::tempdir().unwrap();
    let project = tmp.path().join("my-project");
    let sibling = tmp.path().join("other-project");
    fs::create_dir_all(&project).unwrap();
    fs::create_dir_all(&sibling).unwrap();

    let fake_cli = tmp.path().join("fake-fleet-rich.sh");
    let payload = json!({
        "schema_version": 1,
        "scan_root": tmp.path(),
        "jobs": [
            {
                "job_id": "101",
                "display_name": "train-a",
                "kind": "main",
                "backend": "slurm",
                "submitted_at": 1700000300u64,
                "age_seconds": 30u64,
                "submit_dir": project.join("sub"),
                "compose_file": project.join("sub/compose.yaml"),
                "scheduler_state": "RUNNING",
                "wall_elapsed_seconds": 30u64,
                "wall_limit_seconds": 3600u64,
                "is_latest": true,
                "attention": {"headline": "GPU util healthy"},
                "services": [{"name": "trainer", "huge_blob": "x".repeat(4000)}],
                "telemetry": {"samples": vec![1; 500]},
                "event_chain": [{"msg": "verbose event"}]
            },
            {
                "job_id": "102",
                "display_name": "train-b",
                "kind": "main",
                "backend": "slurm",
                "submitted_at": 1700000200u64,
                "age_seconds": 130u64,
                "submit_dir": project,
                "compose_file": project.join("compose.yaml"),
                "scheduler_state": "COMPLETED",
                "is_latest": false
            },
            {
                "job_id": "103",
                "display_name": "eval-c",
                "kind": "run",
                "backend": "slurm",
                "submitted_at": 1700000100u64,
                "age_seconds": 230u64,
                "submit_dir": project,
                "compose_file": project.join("compose.yaml"),
                "scheduler_state": "FAILED",
                "failure": {"scheduler_state": "FAILED", "error_log_line": "SECRET=leaked"}
            },
            {
                "job_id": "999",
                "display_name": "unrelated-job",
                "kind": "main",
                "backend": "slurm",
                "submitted_at": 1700000400u64,
                "submit_dir": sibling,
                "compose_file": sibling.join("compose.yaml"),
                "scheduler_state": "RUNNING"
            }
        ]
    });
    write_test_script(
        &fake_cli,
        &format!("#!/bin/sh\ncat <<'EOF'\n{}\nEOF\n", payload),
    );

    let mut sess = McpSession::new(test_config(
        fake_cli.to_str().unwrap(),
        project.clone(),
        None,
        false,
    ));

    let rpc1 = sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "fleet", "arguments": {"limit": 2}}
        }))
        .unwrap();
    let sc1 = &rpc1["result"]["structuredContent"];
    let data1 = &sc1["data"];
    assert_eq!(data1["total"], 3);
    assert_eq!(data1["returned"], 2);
    assert_eq!(data1["limit"], 2);
    assert_eq!(data1["truncated"], true);
    assert_eq!(data1["next_cursor"], "2");
    let jobs1 = data1["jobs"].as_array().unwrap();
    assert_eq!(jobs1.len(), 2);
    assert_eq!(jobs1[0]["job_id"], "101");
    assert_eq!(jobs1[0]["display_name"], "train-a");
    assert_eq!(jobs1[0]["attention_headline"], "GPU util healthy");
    assert!(jobs1[0].get("services").is_none());
    assert!(jobs1[0].get("telemetry").is_none());
    assert!(jobs1[0].get("event_chain").is_none());
    assert_eq!(jobs1[1]["job_id"], "102");
    assert!(!sc1.to_string().contains("unrelated-job"));

    let text1 = rpc1["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        text1.contains("fleet (c1):")
            && text1.contains("returned 2 of 3 job(s)")
            && text1.contains("next_cursor=2"),
        "unexpected fleet summary text: {text1}"
    );
    assert!(text1.len() < sc1.to_string().len());
    assert!(serde_json::from_str::<JsonValue>(text1).is_err());

    let page2 = sess
        .call_tool("fleet", &json!({"limit": 2, "cursor": "2"}))
        .unwrap();
    assert_eq!(page2["data"]["total"], 3);
    assert_eq!(page2["data"]["returned"], 1);
    assert_eq!(page2["data"]["truncated"], false);
    assert!(page2["data"].get("next_cursor").is_none());
    assert_eq!(page2["data"]["jobs"][0]["job_id"], "103");
    assert!(
        page2["data"]["jobs"][0]["failure"]
            .get("error_log_line")
            .is_none()
    );

    // Archive mode pagination also routes via CLI JSON and respects limit and cursor.
    let archive_pages_dir = tmp.path().join("archive-pages");
    fs::create_dir_all(&archive_pages_dir).unwrap();
    let fake_archive_cli = tmp.path().join("fake-fleet-archive-pages.sh");
    let archive_payload = json!({
        "schema_version": 1,
        "scan_root": archive_pages_dir,
        "jobs": [
            {"job_id": "5003", "kind": "main", "submitted_at": 30u64, "is_latest": true},
            {"job_id": "5002", "kind": "main", "submitted_at": 20u64, "is_latest": false},
            {"job_id": "5001", "kind": "main", "submitted_at": 10u64, "is_latest": false}
        ]
    });
    write_test_script(
        &fake_archive_cli,
        &format!("#!/bin/sh\ncat <<'EOF'\n{}\nEOF\n", archive_payload),
    );
    let mut arch_sess = McpSession::new(test_config(
        fake_archive_cli.to_str().unwrap(),
        tmp.path().to_path_buf(),
        Some(archive_pages_dir),
        false,
    ));
    let a1 = arch_sess.call_tool("fleet", &json!({"limit": 2})).unwrap();
    assert_eq!(a1["data"]["mode"], "archive_offline");
    assert_eq!(a1["data"]["total"], 3);
    assert_eq!(a1["data"]["returned"], 2);
    assert_eq!(a1["data"]["truncated"], true);
    assert_eq!(a1["data"]["next_cursor"], "2");
    assert_eq!(a1["data"]["jobs"][0]["job_id"], "5003");
    assert_eq!(a1["data"]["jobs"][1]["job_id"], "5002");

    let a2 = arch_sess
        .call_tool("fleet", &json!({"limit": 2, "cursor": "2"}))
        .unwrap();
    assert_eq!(a2["data"]["mode"], "archive_offline");
    assert_eq!(a2["data"]["total"], 3);
    assert_eq!(a2["data"]["returned"], 1);
    assert_eq!(a2["data"]["truncated"], false);
    assert_eq!(a2["data"]["jobs"][0]["job_id"], "5001");
}

#[cfg(unix)]
#[test]
fn all_tools_structured_content_satisfies_advertised_output_schema() {
    let tmp = tempfile::tempdir().unwrap();
    let logs_dir = tmp.path().join(".hpc-compose/42/logs");
    fs::create_dir_all(&logs_dir).unwrap();
    fs::write(
        logs_dir.join("trainer.log"),
        "step=1 loss=2.5\nstep=2 loss=1.5\n",
    )
    .unwrap();

    let fake_cli = tmp.path().join("fake-schema-cli");
    write_test_script(
        &fake_cli,
        r#"#!/bin/sh
case "$1" in
  jobs)
    echo '{"schema_version":1,"scan_root":".","jobs":[{"job_id":"42","display_name":"train","kind":"main","backend":"slurm","scheduler_state":"COMPLETED"}]}'
    ;;
  status)
    echo '{"schema_version":1,"record":{"job_id":"42","kind":"main","backend":"slurm"},"scheduler":{"state":"COMPLETED"},"attention":{"level":"completed","headline":"done"},"freshness":{"state":"live","observed_at_unix":100},"services":[]}'
    ;;
  stats)
    echo '{"schema_version":1,"job_id":"42","scheduler":{"state":"COMPLETED"},"summary":{"wall_seconds":120.0,"gpu_energy_wh":5.0,"coverage_ratio":1.0},"phases":{"phases":[{"name":"train","wall_seconds":120.0}],"unattributed_seconds":0.0}}'
    ;;
  diff)
    case "$2" in
      --jobs)
        echo '{"schema_version":1,"runs":[{"job_id":"42"},{"job_id":"43"}],"rows":[{"section":"host","path":"host.gpu_model","values":["A100","H100"]}]}'
        ;;
      --against-spec)
        echo '{"schema_version":1,"job_id":"42","config_changes":[],"resource_changes":[]}'
        ;;
    esac
    ;;
  events)
    echo '{"schema_version":1,"job_id":"42","events":[{"seq":1,"kind":"job.started"}],"truncated":false}'
    ;;
  *)
    exit 1
    ;;
esac
"#,
    );

    let mut sess = McpSession::new(test_config(
        fake_cli.to_str().unwrap(),
        tmp.path().to_path_buf(),
        None,
        true,
    ));

    let list = sess
        .handle_rpc(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
        .unwrap();
    let schemas: BTreeMap<String, JsonValue> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            (
                t["name"].as_str().unwrap().to_string(),
                t["outputSchema"].clone(),
            )
        })
        .collect();
    assert_eq!(schemas.len(), ALLOWED_TOOLS.len());

    let calls: [(&str, JsonValue); 8] = [
        ("fleet", json!({})),
        ("status", json!({"job_id": "42"})),
        ("stats", json!({"job_id": "42"})),
        ("compare", json!({"job_ids": ["42", "43"]})),
        ("drift", json!({"job_id": "42"})),
        ("events", json!({"job_id": "42"})),
        ("log_window", json!({"job_id": "42", "service": "trainer"})),
        (
            "extract",
            json!({
                "job_id": "42",
                "service": "trainer",
                "name": "train_loss",
                "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                "x_group": 1,
                "value_group": 2
            }),
        ),
    ];

    for (idx, (tool, arguments)) in calls.into_iter().enumerate() {
        let resp = sess
            .handle_rpc(&json!({
                "jsonrpc": "2.0",
                "id": idx + 10,
                "method": "tools/call",
                "params": { "name": tool, "arguments": arguments }
            }))
            .unwrap();
        assert_ne!(resp["result"]["isError"], true, "{tool}: {resp}");
        let structured = &resp["result"]["structuredContent"];
        assert_matches_json_schema(structured, &schemas[tool], tool);
    }
}

#[test]
fn summarize_tool_call_text_covers_all_tools_and_truncation_fallbacks() {
    let fleet_sum = summarize_tool_call_text(
        McpTool::Fleet,
        &json!({
            "call_id": "c1",
            "data": {
                "total": 3,
                "truncated": true,
                "jobs": [
                    {"job_id": "101", "scheduler_state": "RUNNING", "display_name": "train"}
                ]
            }
        }),
    );
    assert!(fleet_sum.contains("(truncated)"), "{fleet_sum}");
    assert!(fleet_sum.contains("101"), "{fleet_sum}");

    let ev_trunc = summarize_tool_call_text(
        McpTool::Events,
        &json!({
            "call_id": "c2",
            "data": {"job_id": "101", "events": [{"seq": 1}], "truncated": true}
        }),
    );
    assert!(ev_trunc.contains("(truncated)"), "{ev_trunc}");

    let ext_sum = summarize_tool_call_text(
        McpTool::Extract,
        &json!({
            "call_id": "c3",
            "data": {"name": "gpu_util", "matched_count": 4}
        }),
    );
    assert!(ext_sum.contains("gpu_util"), "{ext_sum}");
    assert!(ext_sum.contains("4 matched point(s)"), "{ext_sum}");

    let bare_status = summarize_tool_call_text(
        McpTool::Status,
        &json!({
            "call_id": "c4",
            "data": {"record": {"job_id": "101"}, "scheduler": {"state": "PENDING"}}
        }),
    );
    assert_eq!(bare_status, "status (c4): job 101 PENDING");

    let bare_stats = summarize_tool_call_text(
        McpTool::Stats,
        &json!({
            "call_id": "c5",
            "data": {"job_id": "101", "scheduler": {"state": "PENDING"}}
        }),
    );
    assert_eq!(bare_stats, "stats (c5): job 101 PENDING");
}

#[cfg(unix)]
#[test]
fn tool_param_validation_and_events_truncation_enforce_bounds() {
    let tmp = tempfile::tempdir().unwrap();
    let archive = tmp.path().join("archive");
    fs::create_dir_all(&archive).unwrap();

    let fake_cli = tmp.path().join("fake-hpc.sh");
    write_test_script(
        &fake_cli,
        r#"#!/bin/sh
cmd="$1"
case "$cmd" in
  status)
    echo '{"schema_version":1,"job_id":"42","scheduler":{"state":"RUNNING"},"record":{"job_id":"42","kind":"main"}}'
    ;;
  stats)
    echo '{"schema_version":1,"job_id":"42","scheduler":{"state":"RUNNING"},"summary":{"gpu_energy_wh":1.0}}'
    ;;
  diff)
    echo '{"schema_version":1,"job_id":"42","config_changes":[],"resource_changes":[]}'
    ;;
  events)
    i=0
    printf '{"schema_version":1,"job_id":"42","events":['
    while [ "$i" -lt 210 ]; do
      if [ "$i" -gt 0 ]; then printf ','; fi
      printf '{"seq":%d,"kind":"tick"}' "$i"
      i=$((i + 1))
    done
    printf ']}\n'
    ;;
  *)
    echo '{"schema_version":1,"jobs":[]}'
    ;;
esac
"#,
    );

    let mut offline = McpSession::new(test_config(
        fake_cli.to_str().unwrap(),
        tmp.path().to_path_buf(),
        Some(archive),
        true,
    ));

    // `remote` rejected in offline `--archive-root` mode.
    assert!(
        offline
            .call_tool("status", &json!({"job_id": "42", "remote": "cluster"}))
            .is_err()
    );
    assert!(
        offline
            .call_tool("status", &json!({"job_id": "42", "verify": true}))
            .is_ok()
    );
    assert!(
        offline
            .call_tool("status", &json!({"job_id": "42", "verify": "yes"}))
            .is_err()
    );
    assert!(
        offline
            .call_tool("stats", &json!({"job_id": "42", "window": "100..200"}))
            .is_ok()
    );
    assert!(
        offline
            .call_tool("stats", &json!({"job_id": "42", "bogus": 1}))
            .is_err()
    );
    assert!(offline.call_tool("drift", &json!({"job_id": "42"})).is_ok());

    assert!(offline.call_tool("fleet", &json!({"limit": 0})).is_err());
    assert!(
        offline
            .call_tool("fleet", &json!({"cursor": "not_int"}))
            .is_err()
    );
    assert!(offline.call_tool("fleet", &json!({"cursor": 123})).is_err());
    assert!(
        offline
            .call_tool("fleet", &json!({"limit": "ten"}))
            .is_err()
    );

    assert!(offline.call_tool("compare", &json!({})).is_err());
    assert!(
        offline
            .call_tool("compare", &json!({"job_ids": ["1"]}))
            .is_err()
    );
    assert!(
        offline
            .call_tool("compare", &json!({"job_ids": ["1", "2", "3", "4", "5"]}))
            .is_err()
    );
    assert!(
        offline
            .call_tool("compare", &json!({"job_ids": ["1", 2]}))
            .is_err()
    );

    let ev_tail = offline
        .call_tool("events", &json!({"job_id": "42"}))
        .unwrap();
    assert_eq!(ev_tail["data"]["truncated"], true);
    assert_eq!(
        ev_tail["data"]["events"].as_array().unwrap().len(),
        MAX_EVENTS
    );
    assert_eq!(ev_tail["data"]["events"][0]["seq"], 10);

    let ev_since = offline
        .call_tool("events", &json!({"job_id": "42", "since": 5}))
        .unwrap();
    assert_eq!(ev_since["data"]["truncated"], true);
    assert_eq!(
        ev_since["data"]["events"].as_array().unwrap().len(),
        MAX_EVENTS
    );
    assert_eq!(ev_since["data"]["events"][0]["seq"], 0);

    assert!(
        offline
            .call_tool("log_window", &json!({"job_id": "42"}))
            .is_err()
    );
    assert!(
        offline
            .call_tool(
                "log_window",
                &json!({"job_id": "42", "service": "svc", "max_lines": 0})
            )
            .is_err()
    );
    assert!(
        offline
            .call_tool(
                "extract",
                &json!({"job_id": "42", "service": "svc", "pattern": "x=(1)", "value_group": 0})
            )
            .is_err()
    );
    assert!(
        offline
            .call_tool(
                "extract",
                &json!({"job_id": "42", "service": "svc", "pattern": "x=(1)", "x_group": 0})
            )
            .is_err()
    );
    assert!(
        offline
            .call_tool(
                "extract",
                &json!({"job_id": "42", "service": "missing", "pattern": "x=([0-9]+)"})
            )
            .is_err()
    );
}
