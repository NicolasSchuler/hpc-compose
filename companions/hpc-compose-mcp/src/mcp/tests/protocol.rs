use std::fs;
use std::io::Cursor;

use serde_json::{Value as JsonValue, json};

use super::{ChunkedReader, test_config};
use crate::mcp::descriptors::tool_descriptors;
use crate::mcp::protocol::{
    CallId, McpProtocolVersion, McpTool, StdioLine, read_bounded_stdio_line,
};
use crate::mcp::tools::{McpSession, run_stdio_loop};
use crate::policy::{
    ALLOWED_TOOLS, IDENT_PATTERN, JOB_ID_PATTERN, MAX_COMPARE_JOBS, MAX_FLEET_JOBS,
    MAX_LOG_WINDOW_LINES, MAX_STDIO_LINE_BYTES, WINDOW_PATTERN, validate_job_id,
};

#[test]
fn typed_mcp_tool_protocol_version_and_call_id_round_trip() {
    let tool_names: Vec<&str> = McpTool::ALL.iter().map(|t| t.as_str()).collect();
    assert_eq!(tool_names, ALLOWED_TOOLS);
    for tool in McpTool::ALL {
        assert_eq!(McpTool::from_name(tool.as_str()), Some(tool));
    }
    assert_eq!(McpTool::from_name("cancel"), None);
    assert_eq!(McpTool::from_name(""), None);

    assert_eq!(
        McpProtocolVersion::negotiate(&json!({"protocolVersion": "2025-06-18"})),
        McpProtocolVersion::V2025_06_18
    );
    assert_eq!(
        McpProtocolVersion::negotiate(&json!({"protocolVersion": "2024-11-05"})),
        McpProtocolVersion::V2024_11_05
    );
    assert_eq!(
        McpProtocolVersion::negotiate(&json!({"protocolVersion": "1999-01-01"})),
        McpProtocolVersion::LATEST
    );
    assert_eq!(
        McpProtocolVersion::negotiate(&json!({})),
        McpProtocolVersion::LATEST
    );
    assert!(!McpProtocolVersion::V2025_06_18.includes_json_text_fallback());
    assert!(McpProtocolVersion::V2024_11_05.includes_json_text_fallback());
    assert_eq!(McpProtocolVersion::V2025_06_18.as_str(), "2025-06-18");
    assert_eq!(McpProtocolVersion::V2024_11_05.as_str(), "2024-11-05");

    let c1 = CallId::new(1);
    let c42 = CallId::new(42);
    assert_eq!(c1.to_string(), "c1");
    assert_eq!(c42.to_string(), "c42");
    assert_eq!(CallId::parse("c1"), Some(c1));
    assert_eq!(CallId::parse("c42"), Some(c42));
    assert_eq!(c42.seq(), 42);
    for bad in ["", "c", "c0", "c-1", "x1", "1", "c1a"] {
        assert_eq!(CallId::parse(bad), None, "expected {bad:?} rejected");
    }
}

#[test]
fn typed_tool_dtos_reject_unknown_fields_missing_required_wrong_types_and_bad_windows() {
    let tmp = tempfile::tempdir().unwrap();
    let mut sess = McpSession::new(test_config(
        "/nonexistent/must-not-run",
        tmp.path().to_path_buf(),
        Some(tmp.path().to_path_buf()),
        true,
    ));

    let call = |sess: &mut McpSession, name: &str, args: JsonValue| {
        sess.handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": name, "arguments": args }
        }))
        .unwrap()
    };

    // Unknown fields rejected with JSON-RPC -32602 across all 8 tools.
    for (name, args) in [
        ("fleet", json!({"extra": true})),
        ("status", json!({"extra": 1})),
        ("stats", json!({"extra": "x"})),
        ("compare", json!({"job_ids": ["1", "2"], "extra": 1})),
        ("drift", json!({"extra": 1})),
        ("events", json!({"extra": 1})),
        (
            "log_window",
            json!({"job_id": "1", "service": "app", "extra": 1}),
        ),
        (
            "extract",
            json!({"job_id": "1", "service": "app", "pattern": "([0-9]+)", "extra": 1}),
        ),
    ] {
        let resp = call(&mut sess, name, args);
        assert_eq!(resp["error"]["code"], -32602, "{name}: {resp}");
        assert!(
            resp["error"]["message"]
                .as_str()
                .unwrap()
                .contains("unknown field"),
            "{name}: {resp}"
        );
    }

    // Missing required fields -> -32602.
    for (name, args) in [
        ("compare", json!({})),
        ("log_window", json!({"job_id": "1"})),
        ("log_window", json!({"service": "app"})),
        ("extract", json!({"job_id": "1", "service": "app"})),
        (
            "extract",
            json!({"job_id": "1", "service": "app", "pattern": ""}),
        ),
    ] {
        let resp = call(&mut sess, name, args);
        assert_eq!(resp["error"]["code"], -32602, "{name}: {resp}");
    }

    // Wrong field types -> -32602.
    for (name, args) in [
        ("fleet", json!({"limit": "ten"})),
        ("fleet", json!({"limit": -5})),
        ("fleet", json!({"cursor": 123})),
        ("status", json!({"verify": "yes"})),
        ("stats", json!({"window": 100})),
        ("compare", json!({"job_ids": ["1", 2]})),
        ("events", json!({"since": "5"})),
        (
            "log_window",
            json!({"job_id": "1", "service": "app", "log_offset": -1}),
        ),
        (
            "extract",
            json!({"job_id": "1", "service": "app", "pattern": "([0-9]+)", "monotone": "true"}),
        ),
    ] {
        let resp = call(&mut sess, name, args);
        assert_eq!(resp["error"]["code"], -32602, "{name}: {resp}");
    }

    // Invalid stats windows preserve exact `"strictly less than"` message and -32602 code.
    let reversed = call(&mut sess, "stats", json!({"window": "5..1"}));
    assert_eq!(reversed["error"]["code"], -32602);
    assert!(
        reversed["error"]["message"]
            .as_str()
            .unwrap()
            .contains("strictly less than"),
        "{reversed}"
    );
    let malformed = call(&mut sess, "stats", json!({"window": "abc..def"}));
    assert_eq!(malformed["error"]["code"], -32602);
}

#[test]
fn jsonrpc_envelope_validation_notifications_and_bounded_stdio() {
    let tmp = tempfile::tempdir().unwrap();
    let mut sess = McpSession::new(test_config(
        "hpc-compose",
        tmp.path().to_path_buf(),
        Some(tmp.path().to_path_buf()),
        false,
    ));

    // Non-object, missing jsonrpc, invalid id -> -32600.
    assert_eq!(
        sess.handle_rpc(&json!([1, 2, 3])).unwrap()["error"]["code"],
        -32600
    );
    assert_eq!(
        sess.handle_rpc(&json!({"jsonrpc":"1.0","id":1,"method":"ping"}))
            .unwrap()["error"]["code"],
        -32600
    );
    assert_eq!(
        sess.handle_rpc(&json!({"jsonrpc":"2.0","id":{"bad":true},"method":"ping"}))
            .unwrap()["error"]["code"],
        -32600
    );
    // Null id is valid per JSON-RPC 2.0 and receives a response.
    let null_id = sess
        .handle_rpc(&json!({"jsonrpc":"2.0","id":null,"method":"ping"}))
        .unwrap();
    assert!(null_id["id"].is_null());
    assert!(null_id["result"].is_object());

    // Any message without `id` is a notification and gets ZERO reply.
    assert!(
        sess.handle_rpc(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
            .is_none()
    );
    assert!(
        sess.handle_rpc(&json!({"jsonrpc":"2.0","method":"notifications/cancelled"}))
            .is_none()
    );
    assert!(
        sess.handle_rpc(
            &json!({"jsonrpc":"2.0","method":"custom/no_id_notification","params":[1]})
        )
        .is_none()
    );

    // Unknown method with `id` -> -32601; non-object params -> -32602.
    assert_eq!(
        sess.handle_rpc(&json!({"jsonrpc":"2.0","id":"req1","method":"unknown/op"}))
            .unwrap()["error"]["code"],
        -32601
    );
    assert_eq!(
        sess.handle_rpc(&json!({"jsonrpc":"2.0","id":7,"method":"ping","params":[1]}))
            .unwrap()["error"]["code"],
        -32602
    );

    // Oversized stdio line returns -32600 and keeps loop synchronized for next line.
    let mut input = vec![b'a'; MAX_STDIO_LINE_BYTES + 128];
    input.push(b'\n');
    input.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"ping\"}\n");
    let mut reader = Cursor::new(input);
    let mut out = Vec::new();
    run_stdio_loop(&mut reader, &mut out, &mut sess).unwrap();
    let lines: Vec<JsonValue> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["error"]["code"], -32600);
    assert_eq!(lines[1]["id"], 9);
    assert_eq!(lines[1]["result"], json!({}));
}

#[test]
fn descriptors_single_source_policy_patterns_and_caps() {
    for id in ["501", "501_2", "local-1730000000-26501"] {
        assert_eq!(validate_job_id(id).unwrap(), id);
    }
    for id in ["local-501", "local-1-2_3", "local-1-2/..", "-1", "501_"] {
        assert!(validate_job_id(id).is_err(), "{id}");
    }

    let descriptors = tool_descriptors(true);
    let mut job_id_schemas = 0;
    let mut service_schemas = 0;
    let mut window_schemas = 0;
    for descriptor in &descriptors {
        let properties = &descriptor["inputSchema"]["properties"];
        if let Some(schema) = properties
            .get("job_id")
            .or_else(|| properties.get("job_ids").map(|ids| &ids["items"]))
        {
            assert_eq!(schema["pattern"], JOB_ID_PATTERN, "{descriptor}");
            job_id_schemas += 1;
        }
        if let Some(schema) = properties.get("service") {
            assert_eq!(schema["pattern"], IDENT_PATTERN, "{descriptor}");
            service_schemas += 1;
        }
        if let Some(schema) = properties.get("window") {
            assert_eq!(schema["pattern"], WINDOW_PATTERN, "{descriptor}");
            window_schemas += 1;
        }
    }
    assert_eq!(job_id_schemas, 7);
    assert_eq!(service_schemas, 2);
    assert_eq!(window_schemas, 1);

    let by_name = |name: &str| {
        descriptors
            .iter()
            .find(|d| d["name"].as_str() == Some(name))
            .unwrap()
    };
    assert_eq!(
        by_name("fleet")["inputSchema"]["properties"]["limit"]["maximum"],
        MAX_FLEET_JOBS
    );
    assert_eq!(
        by_name("compare")["inputSchema"]["properties"]["job_ids"]["maxItems"],
        MAX_COMPARE_JOBS
    );
    assert_eq!(
        by_name("log_window")["inputSchema"]["properties"]["max_lines"]["maximum"],
        MAX_LOG_WINDOW_LINES
    );
}

#[test]
fn handle_rpc_covers_all_jsonrpc_error_codes_and_tool_execution_is_error() {
    let tmp = tempfile::tempdir().unwrap();
    let mut sess = McpSession::new(test_config(
        "/nonexistent/hpc-compose-missing",
        tmp.path().to_path_buf(),
        None,
        false,
    ));

    // Missing or empty method -> -32600 Invalid Request.
    let missing_method = sess
        .handle_rpc(&json!({"jsonrpc": "2.0", "id": 1}))
        .unwrap();
    assert_eq!(missing_method["error"]["code"], -32600);
    let empty_method = sess
        .handle_rpc(&json!({"jsonrpc": "2.0", "id": 2, "method": ""}))
        .unwrap();
    assert_eq!(empty_method["error"]["code"], -32600);

    // Unknown method -> -32601 Method Not Found.
    let unknown = sess
        .handle_rpc(&json!({"jsonrpc": "2.0", "id": 3, "method": "resources/list"}))
        .unwrap();
    assert_eq!(unknown["error"]["code"], -32601);

    // tools/call missing name, empty name, or non-object arguments -> -32602.
    let no_name = sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "arguments": {} }
        }))
        .unwrap();
    assert_eq!(no_name["error"]["code"], -32602);

    let bad_args = sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "fleet", "arguments": [1, 2] }
        }))
        .unwrap();
    assert_eq!(bad_args["error"]["code"], -32602);

    // tools/call with omitted arguments defaults to `{}` and surfaces CLI spawn failure as isError.
    let exec_err = sess
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": { "name": "fleet" }
        }))
        .unwrap();
    assert_eq!(exec_err["result"]["isError"], true);
    assert!(
        exec_err["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("failed to run")
    );

    // Direct call_tool rejects non-object arguments.
    assert!(sess.call_tool("fleet", &json!("not-an-object")).is_err());
}

#[test]
fn run_stdio_loop_and_read_bounded_line_handle_utf8_oversized_blank_malformed_and_ping() {
    let tmp = tempfile::tempdir().unwrap();
    let mut sess = McpSession::new(test_config(
        "hpc-compose",
        tmp.path().to_path_buf(),
        None,
        false,
    ));

    let mut input = Vec::new();
    input.extend_from_slice(b"\n   \r\n"); // blank lines skipped
    input.extend_from_slice(&[0xff, 0xfe, b'\n']); // invalid UTF-8 -> -32700
    input.extend_from_slice(b"{not-json}\n"); // malformed JSON -> -32700
    input.extend_from_slice(&vec![b'x'; MAX_STDIO_LINE_BYTES + 16]); // oversized -> -32600
    input.push(b'\n');
    input.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"ping\"}\r\n");

    let mut reader = Cursor::new(input);
    let mut out = Vec::new();
    run_stdio_loop(&mut reader, &mut out, &mut sess).unwrap();

    let lines: Vec<JsonValue> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 4);
    assert_eq!(lines[0]["error"]["code"], -32700);
    assert!(
        lines[0]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("invalid UTF-8")
    );
    assert_eq!(lines[1]["error"]["code"], -32700);
    assert_eq!(lines[2]["error"]["code"], -32600);
    assert_eq!(lines[3]["id"], 7);
    assert!(lines[3]["result"].is_object());

    let mut r1 = ChunkedReader {
        data: b"hello_no_newline",
        pos: 0,
        chunk: 5,
        eintr_once: false,
        fail_eof: false,
    };
    assert!(matches!(
        read_bounded_stdio_line(&mut r1, 64).unwrap(),
        Some(StdioLine::Line(ref s)) if s == "hello_no_newline"
    ));
    assert!(read_bounded_stdio_line(&mut r1, 64).unwrap().is_none());

    let mut r2 = ChunkedReader {
        data: b"0123456789abcdef\nshort\n",
        pos: 0,
        chunk: 4,
        eintr_once: false,
        fail_eof: false,
    };
    assert!(matches!(
        read_bounded_stdio_line(&mut r2, 8).unwrap(),
        Some(StdioLine::TooLong)
    ));
    assert!(matches!(
        read_bounded_stdio_line(&mut r2, 8).unwrap(),
        Some(StdioLine::Line(ref s)) if s == "short"
    ));

    let mut r3 = ChunkedReader {
        data: b"",
        pos: 0,
        chunk: 4,
        eintr_once: true,
        fail_eof: true,
    };
    let mut sink = Vec::new();
    assert!(run_stdio_loop(&mut r3, &mut sink, &mut sess).is_err());
}

#[cfg(unix)]
#[test]
fn protocol_2024_11_05_includes_serialized_json_in_content_while_2025_06_18_stays_summary_only() {
    let tmp = tempfile::tempdir().unwrap();
    let logs_dir = tmp.path().join(".hpc-compose/9020/logs");
    fs::create_dir_all(&logs_dir).unwrap();
    fs::write(
        logs_dir.join("trainer.log"),
        "step=1 loss=2.1\nstep=2 loss=1.4\n",
    )
    .unwrap();

    let make_session = || {
        McpSession::new(test_config(
            "/nonexistent/must-not-run",
            tmp.path().to_path_buf(),
            Some(tmp.path().to_path_buf()),
            true,
        ))
    };

    // 2025-06-18 client receives concise summary only in content + structuredContent.
    let mut sess_new = make_session();
    let init_new = sess_new
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-06-18" }
        }))
        .unwrap();
    assert_eq!(init_new["result"]["protocolVersion"], "2025-06-18");
    let resp_new = sess_new
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "extract",
                "arguments": {
                    "job_id": "9020",
                    "service": "trainer",
                    "name": "train_loss",
                    "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                    "x_group": 1,
                    "value_group": 2
                }
            }
        }))
        .unwrap();
    let content_new = resp_new["result"]["content"].as_array().unwrap();
    assert_eq!(content_new.len(), 1);
    let summary_new = content_new[0]["text"].as_str().unwrap();
    assert!(
        summary_new.contains("rule 'train_loss'"),
        "custom rule_name must appear in summary: {summary_new}"
    );

    // 2024-11-05 client receives full serialized JSON payload in content.
    let mut sess_old = make_session();
    let init_old = sess_old
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2024-11-05" }
        }))
        .unwrap();
    assert_eq!(init_old["result"]["protocolVersion"], "2024-11-05");
    let resp_old = sess_old
        .handle_rpc(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "extract",
                "arguments": {
                    "job_id": "9020",
                    "service": "trainer",
                    "name": "train_loss",
                    "pattern": r"step=([0-9]+) loss=([0-9.]+)",
                    "x_group": 1,
                    "value_group": 2
                }
            }
        }))
        .unwrap();
    let content_old = resp_old["result"]["content"].as_array().unwrap();
    assert_eq!(content_old.len(), 2, "{content_old:?}");
    assert!(
        content_old[0]["text"]
            .as_str()
            .unwrap()
            .contains("rule 'train_loss'")
    );
    let parsed_json: JsonValue =
        serde_json::from_str(content_old[1]["text"].as_str().unwrap()).unwrap();
    assert_eq!(parsed_json, resp_old["result"]["structuredContent"]);
    assert_eq!(parsed_json["data"]["rule_name"], "train_loss");
    assert_eq!(parsed_json["data"]["value_last"], 1.4);
}
