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

#[test]
fn serve_subcommand_accepts_cli_timeout_secs_and_rejects_zero() {
    let tmp = tempfile::tempdir().unwrap();
    let bad = mcp_bin()
        .args(["serve", "--project-root"])
        .arg(tmp.path())
        .args(["--cli-timeout-secs", "0"])
        .output()
        .unwrap();
    assert!(!bad.status.success());

    let mut child = mcp_bin()
        .args(["serve", "--project-root"])
        .arg(tmp.path())
        .args(["--cli-timeout-secs", "5"])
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
        "serve --cli-timeout-secs 5 failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let resp: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(resp["id"], 1);
    assert!(resp["result"].is_object());
}

#[cfg(unix)]
#[test]
fn serve_archive_root_fleet_routes_through_hpc_compose_cli_json() {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let project = tmp.path().join("project");
    let archive = tmp.path().join("exported-archive");
    fs::create_dir_all(&project).unwrap();
    fs::create_dir_all(&archive).unwrap();

    let argv_log = tmp.path().join("cli-argv.txt");
    let fake_cli = tmp.path().join("fake-hpc-compose.sh");
    let payload = serde_json::json!({
        "schema_version": 1,
        "scan_root": archive,
        "jobs": [{
            "job_id": "5001",
            "display_name": "train-run",
            "kind": "main",
            "is_latest": true,
            "submitted_at": 1_700_000_000u64,
            "compose_file": "/cluster/exp/compose.yaml",
            "submit_dir": "/cluster/exp",
            "scheduler_state": "COMPLETED"
        }]
    });
    fs::write(
        &fake_cli,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\ncat <<'EOF'\n{}\nEOF\n",
            argv_log.display(),
            payload
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_cli, fs::Permissions::from_mode(0o755)).unwrap();

    let mut child = mcp_bin()
        .args(["serve", "--hpc-compose-bin"])
        .arg(&fake_cli)
        .args(["--project-root"])
        .arg(&project)
        .args(["--archive-root"])
        .arg(&archive)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    {
        let mut stdin = child.stdin.take().unwrap();
        stdin
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"fleet\",\"arguments\":{}}}\n",
            )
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
    assert_eq!(resp["id"], 2);
    assert_ne!(resp["result"]["isError"], true, "{resp}");
    let data = &resp["result"]["structuredContent"]["data"];
    assert_eq!(data["mode"], "archive_offline");
    assert_eq!(data["total"], 1);
    assert_eq!(data["jobs"][0]["job_id"], "5001");
    assert_eq!(data["jobs"][0]["display_name"], "train-run");
    assert_eq!(data["jobs"][0]["scheduler_state"], "COMPLETED");

    let recorded = fs::read_to_string(&argv_log).unwrap();
    let args: Vec<&str> = recorded.lines().collect();
    assert_eq!(
        args,
        vec![
            "jobs",
            "list",
            "--archive-root",
            &archive.display().to_string(),
            "--format",
            "json",
        ]
    );
}
