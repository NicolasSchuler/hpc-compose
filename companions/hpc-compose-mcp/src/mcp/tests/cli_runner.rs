use std::path::PathBuf;
#[cfg(unix)]
use std::time::{Duration, Instant};

use serde_json::json;

#[cfg(unix)]
use super::test_config;
#[cfg(unix)]
use super::write_test_script;
use crate::mcp::cli_runner::{CliCommand, CliScope, parse_cli_error_envelope};
use crate::mcp::sanitize::retain_observation_metadata;
#[cfg(unix)]
use crate::mcp::tools::{McpServerConfig, McpSession};
use crate::policy::verify_compiled_argv;

#[test]
fn cli_command_renders_policy_valid_argv_and_pins_target_ids() {
    let commands = [
        CliCommand::Fleet {
            scope: CliScope::Local,
        },
        CliCommand::Fleet {
            scope: CliScope::Archive(PathBuf::from("/archive")),
        },
        CliCommand::Fleet {
            scope: CliScope::Remote("alice@login01".into()),
        },
        CliCommand::Status {
            job_id: Some("42".into()),
            verify: true,
            scope: CliScope::Remote("login01".into()),
        },
        CliCommand::Stats {
            job_id: Some("42".into()),
            window: Some("100..200".into()),
            scope: CliScope::Archive(PathBuf::from("/archive")),
        },
        CliCommand::Compare {
            job_ids: vec!["1".into(), "2".into()],
            scope: CliScope::Local,
        },
        CliCommand::Drift {
            compose_files: vec![PathBuf::from("train.yaml")],
            job_id: Some("42".into()),
            scope: CliScope::Local,
        },
        CliCommand::Events {
            job_id: Some("42".into()),
            since: Some(5),
            limit: 200,
            scope: CliScope::Local,
        },
    ];

    for cmd in &commands {
        let argv = cmd.to_argv();
        assert!(verify_compiled_argv(&argv).is_ok(), "argv={argv:?}");
        assert_eq!(
            argv.first().map(String::as_str),
            Some(cmd.subcommand_label())
        );
    }
    assert!(commands[2].is_remote());
    assert!(!commands[0].is_remote());

    // Typed job-ID pinning catches mismatched IDs without string-scanning argv.
    let status_42 = CliCommand::Status {
        job_id: Some("42".into()),
        verify: false,
        scope: CliScope::Local,
    };
    let mut wrong_id = json!({
        "schema_version": 1,
        "record": {"job_id": "43"},
        "scheduler": {}
    });
    assert!(status_42.check_response(&mut wrong_id).is_err());

    let mut non_obj_rec = json!({"record": "not-an-object"});
    retain_observation_metadata(&mut non_obj_rec);
    assert!(non_obj_rec["record"].is_null());
}

#[test]
fn comparison_checks_ids_and_columns_and_omits_private_cells() {
    let compare = CliCommand::Compare {
        job_ids: vec!["1".into(), "2".into()],
        scope: CliScope::Local,
    };
    let mut matrix = json!({
        "schema_version": 1, "runs": [{"job_id":"1"}, {"job_id":"2"}],
        "rows":[
            {"section":"config","path":"services.app.environment.LABEL","values":["private-canary",null]},
            {"section":"resources","path":"services.app.command","values":["private-canary","run"]},
            {"section":"provenance","path":"provenance.staged_inputs.private-canary","values":[null, "abc"]},
            {"section":"host","path":"host.gpu_model","values":["A100","H100"]}
        ]
    });
    compare.check_response(&mut matrix).unwrap();
    assert!(!matrix.to_string().contains("private-canary"));
    assert_eq!(matrix["rows"][2]["values"], json!(["A100", "H100"]));
    matrix["rows"][0]["values"] = json!(["short"]);
    assert!(compare.check_response(&mut matrix).is_err());
    matrix["rows"] = json!([]);
    matrix["runs"][1]["job_id"] = json!("3");
    assert!(compare.check_response(&mut matrix).is_err());

    let drift = CliCommand::Drift {
        compose_files: Vec::new(),
        job_id: Some("1".into()),
        scope: CliScope::Local,
    };
    let mut changes = json!({
        "schema_version": 1, "job_id":"1",
        "config_changes":[{"path":"services.app.environment.LABEL","left":"private-canary"}],
        "resource_changes":[
            {"path":"services.app.command","right":"private-canary"},
            {"path":"services.app.image","old":"a","new":"b"}
        ]
    });
    drift.check_response(&mut changes).unwrap();
    assert!(!changes.to_string().contains("private-canary"));
    assert_eq!(
        changes["config_changes"][0]["path"],
        "services.app.environment.LABEL"
    );
    assert_eq!(
        changes["resource_changes"][0],
        json!({"path": "services.app.command"})
    );
    assert_eq!(
        changes["resource_changes"][1],
        json!({"path": "services.app.image"})
    );
}

#[test]
fn cli_error_envelope_parsing_and_failure_formatting_cover_all_hints() {
    let stderr = concat!(
        "plain text line\n",
        "{\"level\":\"info\",\"code\":\"E_OK\",\"message\":\"ignore\"}\n",
        "{\"level\":\"error\",\"code\":\"bad code!\",\"message\":\"ignore\"}\n",
        "{\"level\":\"error\",\"code\":\"E_EMPTY\",\"message\":\"   \"}\n",
        "{\"level\":\"error\",\"code\":\"E_NO_MUX\",\"exit_code\":7,\"message\":\"ControlMaster socket missing\",\"remediation\":\"Run login\"}\n"
    );
    let env = parse_cli_error_envelope(stderr.as_bytes()).unwrap();
    assert_eq!(env.code, "E_NO_MUX");
    assert_eq!(env.exit_code, Some(7));
    assert_eq!(env.remediation.as_deref(), Some("Run login"));

    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        let status = std::process::ExitStatus::from_raw(2 << 8);

        let drift_cmd = CliCommand::Drift {
            compose_files: Vec::new(),
            job_id: Some("42".into()),
            scope: CliScope::Local,
        };
        let drift_msg = drift_cmd.format_failure(
            status,
            b"{\"level\":\"error\",\"code\":\"E_SPEC\",\"message\":\"compose spec not found\",\"remediation\":\"Pass -f\"}\n",
        );
        assert!(drift_msg.contains("E_SPEC"), "{drift_msg}");
        assert!(drift_msg.contains("--compose-file"), "{drift_msg}");

        let status_cmd = CliCommand::Status {
            job_id: None,
            verify: false,
            scope: CliScope::Local,
        };
        let mux_msg = status_cmd.format_failure(
            status,
            b"{\"level\":\"error\",\"code\":\"E_MUX\",\"message\":\"ControlMaster mux-only\\u0007\\trefused\"}\n",
        );
        assert!(mux_msg.contains("hpc-compose remote login"), "{mux_msg}");

        let long_json = json!({
            "level": "error",
            "code": "E_LONG",
            "message": format!("{} failure", "a".repeat(300)),
        })
        .to_string();
        let plain_msg = status_cmd.format_failure(status, long_json.as_bytes());
        assert!(plain_msg.contains("E_LONG"), "{plain_msg}");
        assert!(plain_msg.len() < 300, "{plain_msg}");
    }
}

#[cfg(unix)]
#[test]
fn malformed_cli_responses_and_errors_never_reach_the_ledger() {
    let tmp = tempfile::tempdir().unwrap();
    let fake = tmp.path().join("bad-cli");
    let mut session = McpSession::new(test_config(
        fake.to_string_lossy(),
        tmp.path().to_path_buf(),
        None,
        false,
    ));
    for body in [
        "echo private-canary >&2; exit 1",
        "echo 'not-json-private-canary'",
        r#"echo '{"schema_version":2,"record":{"job_id":"42"},"scheduler":{}}'"#,
        r#"echo '{"schema_version":1,"private":"private-canary"}'"#,
        r#"echo '{"schema_version":1,"record":{"job_id":"43"},"scheduler":{}}'"#,
    ] {
        write_test_script(&fake, &format!("#!/bin/sh\n{body}\n"));
        let reply = session
            .handle_rpc(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "status", "arguments": {"job_id": "42"}}
            }))
            .unwrap();
        assert_eq!(reply["result"]["isError"], true, "{reply}");
        assert!(!reply.to_string().contains("private-canary"));
        assert!(session.receipts.is_empty());
    }
}

#[cfg(unix)]
#[test]
fn initialize_negotiates_protocol_version_and_cli_errors_return_sanitized_actionable_guidance() {
    let tmp = tempfile::tempdir().unwrap();
    let fake_cli = tmp.path().join("fake-err-cli");
    let spawn_marker = tmp.path().join("was-spawned");
    write_test_script(
        &fake_cli,
        &format!(
            r#"#!/bin/sh
touch '{}'
case "$1" in
  status)
    echo '{{"schema_version":1,"level":"error","code":"hpc_compose::error","message":"no tracked job found for 999 in /Users/alice/private-canary/proj HF_TOKEN=hf_123456789012345678901234","remediation":"Check /Users/alice/private-canary/.hpc-compose","exit_code":1}}' >&2
    exit 1
    ;;
  diff)
    echo '{{"schema_version":1,"level":"error","code":"hpc_compose::spec::load_failed","message":"failed to load compose spec from /Users/alice/private-canary/compose.yaml","remediation":"Pass -f compose.yaml","exit_code":2}}' >&2
    exit 2
    ;;
  *)
    exit 1
    ;;
esac
"#,
            spawn_marker.display()
        ),
    );

    let mut sess = McpSession::new(test_config(
        fake_cli.to_str().unwrap(),
        tmp.path().to_path_buf(),
        None,
        false,
    ));

    let init_new = sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-06-18" }
        }))
        .unwrap();
    assert_eq!(init_new["result"]["protocolVersion"], "2025-06-18");

    let init_old = sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "initialize",
            "params": { "protocolVersion": "2024-11-05" }
        }))
        .unwrap();
    assert_eq!(init_old["result"]["protocolVersion"], "2024-11-05");

    let init_default = sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "initialize"
        }))
        .unwrap();
    assert_eq!(init_default["result"]["protocolVersion"], "2025-06-18");

    let bad_win = sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "stats", "arguments": { "window": "5..1" } }
        }))
        .unwrap();
    assert_eq!(bad_win["error"]["code"], -32602);
    assert!(
        bad_win["error"]["message"]
            .as_str()
            .unwrap()
            .contains("strictly less than")
    );
    assert!(!spawn_marker.exists());

    let status_err = sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "status", "arguments": { "job_id": "999" } }
        }))
        .unwrap();
    assert_eq!(status_err["result"]["isError"], true);
    let status_text = status_err["result"]["content"][0]["text"].as_str().unwrap();
    assert!(status_text.contains("hpc_compose::error"), "{status_text}");
    assert!(status_text.contains("fleet"), "{status_text}");
    assert!(status_text.contains("<path>"), "{status_text}");
    assert!(status_text.contains("HF_TOKEN=<redacted>"), "{status_text}");
    assert!(!status_text.contains("private-canary") && !status_text.contains("hf_1234567890"));

    let drift_err = sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": { "name": "drift", "arguments": { "job_id": "205" } }
        }))
        .unwrap();
    assert_eq!(drift_err["result"]["isError"], true);
    let drift_text = drift_err["result"]["content"][0]["text"].as_str().unwrap();
    assert!(drift_text.contains("hpc_compose::spec::load_failed"));
    assert!(drift_text.contains("--compose-file"));
    assert!(!drift_text.contains("private-canary"));
}

#[cfg(unix)]
#[test]
fn run_cli_json_enforces_subprocess_timeout_and_kills_process_group_grandchild() {
    let tmp = tempfile::tempdir().unwrap();
    let hung_cli = tmp.path().join("hung-cli");
    write_test_script(&hung_cli, "#!/bin/sh\nsleep 30\n");

    let mut sess = McpSession::new(McpServerConfig {
        hpc_compose_bin: hung_cli.to_str().unwrap().to_string(),
        project_root: tmp.path().to_path_buf(),
        archive_root: None,
        compose_files: Vec::new(),
        allow_log_windows: false,
        cli_timeout: Duration::from_millis(150),
    });

    let t0 = Instant::now();
    let err = sess
        .call_tool("status", &json!({"job_id": "42"}))
        .unwrap_err()
        .to_string();
    assert!(t0.elapsed() < Duration::from_secs(5), "hung cli not killed");
    assert!(err.contains("timed out"), "{err}");

    let leaky_cli = tmp.path().join("leaky-cli");
    write_test_script(&leaky_cli, "#!/bin/sh\n(sleep 30) &\nexit 0\n");

    let mut leaky_sess = McpSession::new(McpServerConfig {
        hpc_compose_bin: leaky_cli.to_str().unwrap().to_string(),
        project_root: tmp.path().to_path_buf(),
        archive_root: None,
        compose_files: Vec::new(),
        allow_log_windows: false,
        cli_timeout: Duration::from_millis(150),
    });

    let t1 = Instant::now();
    let err2 = leaky_sess
        .call_tool("status", &json!({"job_id": "42"}))
        .unwrap_err()
        .to_string();
    assert!(
        t1.elapsed() < Duration::from_secs(5),
        "grandchild holding stdout open must not hang run_cli_json"
    );
    assert!(err2.contains("timed out"), "{err2}");
}
