//! End-to-end binary smoke tests for `hpc-compose-mcp` CLI subcommands.

use std::io::Write;
use std::process::{Command, Stdio};

use serde_json::Value;

fn mcp_bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_hpc-compose-mcp"))
}

#[test]
fn verify_policy_subcommand_succeeds_and_reports_zero_actuators() {
    let out = mcp_bin().arg("verify-policy").output().unwrap();
    assert!(
        out.status.success(),
        "verify-policy failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        stdout.contains("policy-compiled read-only allowlist verified (8 tools, 0 actuators)"),
        "unexpected stdout: {stdout}"
    );
}

#[test]
fn benchmark_subcommand_supports_human_and_json_output() {
    let human = mcp_bin().arg("benchmark").output().unwrap();
    assert!(
        human.status.success(),
        "benchmark failed: {}",
        String::from_utf8_lossy(&human.stderr)
    );
    let human_out = String::from_utf8(human.stdout).unwrap();
    assert!(
        human_out.contains("hpc-compose-mcp offline benchmark: all_passed=true"),
        "unexpected benchmark output: {human_out}"
    );

    let json_out = mcp_bin().args(["benchmark", "--json"]).output().unwrap();
    assert!(
        json_out.status.success(),
        "benchmark --json failed: {}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(parsed["all_passed"], true);
    assert_eq!(parsed["actuator_exposure_count"], 0);
}

#[test]
fn serve_subcommand_answers_ping_over_stdio_and_exits_on_eof() {
    let tmp = tempfile::tempdir().unwrap();
    let mut child = mcp_bin()
        .args(["serve", "--project-root"])
        .arg(tmp.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    {
        let mut stdin = child.stdin.take().unwrap();
        stdin
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n")
            .unwrap();
    }

    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "serve failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    let resp: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(resp["jsonrpc"], "2.0");
    assert_eq!(resp["id"], 1);
    assert!(resp["result"].is_object());
}
