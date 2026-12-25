use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::support::*;
use serde_json::Value;

fn write_compose(dir: &std::path::Path, body: &str) -> std::path::PathBuf {
    let path = dir.join("compose.yaml");
    fs::write(&path, body).expect("write compose");
    path
}

#[test]
fn doctor_progress_reports_failure_when_checks_find_blockers() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let output = run_cli(
        tmpdir.path(),
        &["doctor", "--sbatch-bin", "/nonexistent/sbatch"],
    );

    assert_eq!(output.status.code(), Some(3), "{}", stderr_text(&output));
    let stderr = stderr_text(&output);
    let completion = stderr
        .lines()
        .find(|line| line.contains("Checking environment") && line.contains('('))
        .unwrap_or_else(|| panic!("missing progress completion line:\n{stderr}"));
    assert!(
        completion.starts_with("[fail]"),
        "a run with blockers must not finish its progress as done: {completion}"
    );
}

#[test]
fn doctor_uses_resolved_plan_cache_dir_when_file_is_provided() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("project-cache");
    let compose = write_compose(
        tmpdir.path(),
        &format!(
            r#"
slurm:
  cache_dir: {}
services:
  app:
    image: python:3.12-slim
    command: python -V
"#,
            cache_dir.display()
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "-f",
            compose.to_str().expect("path"),
            "--sbatch-bin",
            "/nonexistent/sbatch",
            "--format",
            "json",
        ],
    );

    // An sbatch that cannot exist (independent of the developer's PATH, which
    // may hold a real Slurm client) makes doctor report a blocker and exit 3
    // while still printing the full JSON report on stdout.
    assert_eq!(output.status.code(), Some(3), "{}", stderr_text(&output));
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("doctor json");
    assert!(
        payload["blockers"]
            .as_array()
            .expect("blockers")
            .iter()
            .any(|item| item["message"] == "sbatch not found"),
        "{}",
        stdout_text(&output)
    );
    let error: Value = serde_json::from_str(stderr_text(&output).trim()).expect("NDJSON error");
    assert_eq!(error["level"], "error");
    assert_eq!(error["code"], "hpc_compose::environment");
    assert_eq!(error["exit_code"], 3);
    let messages = payload["passed_checks"]
        .as_array()
        .expect("passed checks")
        .iter()
        .filter_map(|item| item["message"].as_str())
        .collect::<Vec<_>>();
    assert!(
        messages
            .iter()
            .any(|message| message.contains(&cache_dir.display().to_string())),
        "expected doctor cache check to use resolved plan cache dir {}\nstdout:\n{}",
        cache_dir.display(),
        stdout_text(&output)
    );
}

#[test]
fn doctor_cluster_report_ignores_file_argument() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = tmpdir.path().join("missing-compose.yaml");

    let output = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "cluster-report",
            "-f",
            missing.to_str().expect("path"),
            "--out",
            "-",
            "--format",
            "json",
        ],
    );

    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("doctor json");
    assert_eq!(payload["schema_version"], Value::from(1));
    assert_eq!(payload["wrote"], Value::from(false));
    assert_eq!(payload["path"], Value::Null);
}

#[test]
fn doctor_readiness_explains_probe_variants_and_infers_single_service() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        r#"
name: readiness-demo
services:
  api:
    image: python:3.12-slim
    command: python -m http.server 8000
    readiness:
      type: http
      url: http://127.0.0.1:8000/health
      status_code: 204
      timeout: 7
"#,
    );

    let text = run_cli(
        tmpdir.path(),
        &["doctor", "readiness", "-f", compose.to_str().expect("path")],
    );
    assert_success(&text);
    let stdout = stdout_text(&text);
    assert!(stdout.contains("readiness service: api"));
    assert!(stdout.contains("type: http"));
    assert!(stdout.contains("generated behavior: wait_for_http"));

    let json = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "readiness",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&json);
    let payload: Value = serde_json::from_str(&stdout_text(&json)).expect("json");
    assert_eq!(payload["ok"], Value::from(true));
    assert_eq!(payload["service"], Value::from("api"));
    assert_eq!(payload["type"], Value::from("http"));
    assert_eq!(payload["mode"], Value::from("explain"));
    assert_eq!(payload["ran"], Value::from(false));
    assert_eq!(payload["timeout_seconds"], Value::from(7));
}

#[test]
fn doctor_readiness_requires_service_when_multiple_services_have_readiness() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        r#"
name: readiness-demo
services:
  api:
    image: python:3.12-slim
    command: python -m http.server 8000
    readiness:
      type: tcp
      port: 8000
  worker:
    image: python:3.12-slim
    command: python worker.py
    readiness:
      type: sleep
      duration: 1
"#,
    );

    let output = run_cli(
        tmpdir.path(),
        &["doctor", "readiness", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("multiple readiness services"));
}

#[test]
fn doctor_readiness_runs_tcp_probe() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("tcp listener");
    listener
        .set_nonblocking(true)
        .expect("nonblocking tcp listener");
    let port = listener.local_addr().expect("addr").port();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    let handle = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !stop_flag.load(Ordering::Acquire) && Instant::now() < deadline {
            match listener.accept() {
                Ok(_) => break,
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        &format!(
            r#"
name: readiness-demo
services:
  api:
    image: python:3.12-slim
    command: python -m http.server {port}
    readiness:
      type: tcp
      port: {port}
      timeout: 2
"#
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "readiness",
            "-f",
            compose.to_str().expect("path"),
            "--run",
            "--format",
            "json",
        ],
    );
    stop.store(true, Ordering::Release);
    handle.join().expect("join listener");
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("json");
    assert_eq!(payload["ran"], Value::from(true));
    assert_eq!(payload["passed"], Value::from(true));
}

#[test]
fn doctor_readiness_runs_http_probe_and_reports_failure() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("http listener");
    listener
        .set_nonblocking(true)
        .expect("nonblocking http listener");
    let port = listener.local_addr().expect("addr").port();
    let stop = Arc::new(AtomicBool::new(false));
    let served = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    let served_flag = Arc::clone(&served);
    let handle = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !stop_flag.load(Ordering::Acquire) && Instant::now() < deadline {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
                    let mut buffer = [0_u8; 512];
                    let _ = stream.read(&mut buffer);
                    let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
                    let _ = stream.flush();
                    served_flag.store(true, Ordering::Release);
                }
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        &format!(
            r#"
name: readiness-demo
services:
  api:
    image: python:3.12-slim
    command: python -m http.server {port}
    readiness:
      type: http
      url: http://127.0.0.1:{port}/health
      status_code: 204
      timeout: 1
"#
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "readiness",
            "-f",
            compose.to_str().expect("path"),
            "--run",
            "--format",
            "json",
        ],
    );
    stop.store(true, Ordering::Release);
    handle.join().expect("join listener");
    assert_failure(&output);
    // A failed readiness probe is an environment failure: code 3.
    assert_eq!(
        output.status.code(),
        Some(3),
        "a failed readiness probe should exit 3\nstderr:\n{}",
        stderr_text(&output),
    );
    assert!(
        served.load(Ordering::Acquire),
        "expected HTTP readiness probe to reach the local test server\nstderr:\n{}",
        stderr_text(&output)
    );
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("json");
    assert_eq!(payload["ran"], Value::from(true));
    assert_eq!(payload["passed"], Value::from(false));
    assert!(stderr_text(&output).contains("readiness probe failed"));
}

#[test]
fn doctor_readiness_runs_log_probe_with_explicit_log_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log_file = tmpdir.path().join("api.log");
    fs::write(&log_file, "booted\nready\n").expect("write log");
    let compose = write_compose(
        tmpdir.path(),
        r#"
name: readiness-demo
services:
  api:
    image: python:3.12-slim
    command: python api.py
    readiness:
      type: log
      pattern: ready
      timeout: 1
"#,
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "readiness",
            "-f",
            compose.to_str().expect("path"),
            "--run",
            "--log-file",
            log_file.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    assert!(stdout_text(&output).contains("result: passed"));
}

fn write_fake_remote_cluster_report_ssh(
    dir: &std::path::Path,
    mode: &str,
    payload_file: Option<&std::path::Path>,
) -> std::path::PathBuf {
    let bin_dir = dir.join("fake-bin");
    fs::create_dir_all(&bin_dir).expect("mkdir fake-bin");
    let ssh_path = bin_dir.join("ssh");
    let version = env!("CARGO_PKG_VERSION");
    let body = match mode {
        "ok" => {
            let payload = payload_file.expect("payload file").display();
            format!(
                r#"#!/bin/sh
cmd="$*"
case "$cmd" in
  *"--version"*)
    printf '/usr/local/bin/hpc-compose\thpc-compose {version}\n'
    exit 0
    ;;
  *"cluster-report"*)
    cat '{payload}'
    exit 0
    ;;
  *)
    exit 0
    ;;
esac
"#
            )
        }
        "version_skew" => {
            "#!/bin/sh\nprintf '/usr/local/bin/hpc-compose\\thpc-compose 0.1.0\\n'\n".to_string()
        }
        "fail" => "#!/bin/sh\necho 'ssh: connect to host login.example failed' >&2\nexit 255\n"
            .to_string(),
        other => panic!("unsupported fake ssh mode: {other}"),
    };
    write_script(&ssh_path, &body);
    bin_dir
}

fn path_with_prefix(prefix: &std::path::Path) -> String {
    let existing = std::env::var("PATH").unwrap_or_default();
    format!("{}:{existing}", prefix.display())
}

#[test]
fn doctor_cluster_report_remote_writes_summary_preserves_or_replaces_policy_and_prints_toml() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let payload_file = tmpdir.path().join("remote-payload.json");
    let payload = serde_json::json!({
        "schema_version": 1,
        "path": null,
        "wrote": false,
        "profile": {
            "schema_version": 1,
            "slurm_version": "23.11.4",
            "mpi_types": ["pmix", "pmi2"],
            "mpi_installations": [{
                "name": "openmpi-5",
                "implementation": "openmpi",
                "version": "5.0.2"
            }],
            "partitions": [{
                "name": "gpu",
                "state": "up"
            }],
            "qos": ["normal"],
            "gpu_models": ["H100"],
            "runtimes": {
                "pyxis": true,
                "apptainer": false,
                "singularity": false,
                "host": true
            }
        },
        "diagnostics": {
            "blockers": [],
            "actionable_warnings": [{"message": "minor probe warning"}],
            "contextual_warnings": [],
            "passed_checks": [{"message": "sinfo ok"}]
        }
    });
    fs::write(&payload_file, payload.to_string()).expect("write payload");
    let bin_dir = write_fake_remote_cluster_report_ssh(tmpdir.path(), "ok", Some(&payload_file));
    let env_path = path_with_prefix(&bin_dir);
    let out_path = tmpdir.path().join("cluster.toml");

    // 1. Seed existing profile with human-maintained [site] policy.
    fs::write(
        &out_path,
        "schema_version = 1\n[site]\nname = \"kept-site\"\n",
    )
    .expect("seed cluster profile");

    // 2. Refresh via --remote without --replace-policy -> preserves [site].name and prints MPI summary.
    let preserved = run_cli_with_env(
        tmpdir.path(),
        &[
            "doctor",
            "cluster-report",
            "--remote=login.example",
            "--out",
            out_path.to_str().expect("out"),
        ],
        &[("PATH", env_path.as_str())],
    );
    assert_success(&preserved);
    let stdout = stdout_text(&preserved);
    assert!(stdout.contains("partitions: 1"), "{stdout}");
    assert!(stdout.contains("mpi: pmix, pmi2"), "{stdout}");
    assert!(stdout.contains("mpi installations: 1"), "{stdout}");
    assert!(
        stderr_text(&preserved).contains("minor probe warning"),
        "{}",
        stderr_text(&preserved)
    );
    let written = fs::read_to_string(&out_path).expect("read cluster.toml");
    assert!(written.contains("kept-site"), "{written}");

    // 3. Refresh with --replace-policy -> drops human-maintained [site].name.
    let replaced = run_cli_with_env(
        tmpdir.path(),
        &[
            "doctor",
            "cluster-report",
            "--remote=login.example",
            "--replace-policy",
            "--out",
            out_path.to_str().expect("out"),
        ],
        &[("PATH", env_path.as_str())],
    );
    assert_success(&replaced);
    let written_replaced = fs::read_to_string(&out_path).expect("read replaced");
    assert!(
        !written_replaced.contains("kept-site"),
        "{written_replaced}"
    );

    // 4. --out - in text mode prints TOML directly to stdout without writing a file.
    let toml_out = run_cli_with_env(
        tmpdir.path(),
        &[
            "doctor",
            "cluster-report",
            "--remote=login.example",
            "--out",
            "-",
        ],
        &[("PATH", env_path.as_str())],
    );
    assert_success(&toml_out);
    let toml_text = stdout_text(&toml_out);
    assert!(
        toml_text.contains("slurm_version = \"23.11.4\""),
        "{toml_text}"
    );
    assert!(toml_text.contains("name = \"gpu\""), "{toml_text}");

    // 5. Bad JSON from remote fails clearly.
    fs::write(&payload_file, "{not-valid-json").expect("write bad json");
    let bad_json = run_cli_with_env(
        tmpdir.path(),
        &[
            "doctor",
            "cluster-report",
            "--remote=login.example",
            "--out",
            "-",
        ],
        &[("PATH", env_path.as_str())],
    );
    assert_failure(&bad_json);
    assert!(
        stderr_text(&bad_json)
            .contains("failed to parse remote `doctor cluster-report --format json` output"),
        "{}",
        stderr_text(&bad_json)
    );

    // 6. Remote SSH / version-skew error fails cleanly.
    let skew_bin = write_fake_remote_cluster_report_ssh(tmpdir.path(), "version_skew", None);
    let skew_path = path_with_prefix(&skew_bin);
    let skew = run_cli_with_env(
        tmpdir.path(),
        &[
            "doctor",
            "cluster-report",
            "--remote=login.example",
            "--out",
            "-",
        ],
        &[("PATH", skew_path.as_str())],
    );
    assert_failure(&skew);
    assert!(
        stderr_text(&skew).contains("remote cluster-report probe on login.example failed"),
        "{}",
        stderr_text(&skew)
    );
}

#[test]
fn doctor_cluster_report_diff_and_check_cover_missing_baseline_incomplete_probes_and_drift() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let payload_file = tmpdir.path().join("probed.json");
    let baseline_path = tmpdir.path().join("baseline.toml");
    let bin_dir = write_fake_remote_cluster_report_ssh(tmpdir.path(), "ok", Some(&payload_file));
    let env_path = path_with_prefix(&bin_dir);

    // 1. Missing baseline errors clearly.
    fs::write(
        &payload_file,
        serde_json::json!({"profile": {"schema_version": 1}, "diagnostics": {}}).to_string(),
    )
    .expect("write empty probed");
    let missing = run_cli_with_env(
        tmpdir.path(),
        &[
            "doctor",
            "cluster-report",
            "--remote=login.example",
            "--diff",
            "--against",
            baseline_path.to_str().expect("baseline"),
        ],
        &[("PATH", env_path.as_str())],
    );
    assert_failure(&missing);
    assert!(
        stderr_text(&missing).contains("does not exist"),
        "{}",
        stderr_text(&missing)
    );

    // Write baseline with slurm_version, partition, and mpi_types.
    fs::write(
        &baseline_path,
        r#"
schema_version = 1
slurm_version = "23.02.1"
mpi_types = ["pmix"]
qos = ["normal"]
gpu_models = ["A100"]

[[partitions]]
name = "legacy-part"
state = "up"
"#,
    )
    .expect("write baseline");

    // 2. Incomplete probes (sinfo, --version, --mpi=list all failed) refuse to report reliable drift.
    fs::write(
        &payload_file,
        serde_json::json!({
            "profile": {
                "schema_version": 1,
                "slurm_version": null,
                "mpi_types": [],
                "partitions": []
            },
            "diagnostics": {
                "actionable_warnings": [
                    {"message": "sinfo exited with status 1"},
                    {"message": "sbatch --version failed to run"},
                    {"message": "srun --mpi=list timed out"}
                ]
            }
        })
        .to_string(),
    )
    .expect("write incomplete probe");
    let incomplete = run_cli_with_env(
        tmpdir.path(),
        &[
            "doctor",
            "cluster-report",
            "--remote=login.example",
            "--diff",
            "--against",
            baseline_path.to_str().expect("baseline"),
        ],
        &[("PATH", env_path.as_str())],
    );
    assert_failure(&incomplete);
    let incomplete_err = stderr_text(&incomplete);
    assert!(
        incomplete_err.contains("cluster capability probe was incomplete"),
        "{incomplete_err}"
    );
    assert!(
        incomplete_err.contains("partition/qos/gpu_models probe failed"),
        "{incomplete_err}"
    );
    assert!(
        incomplete_err.contains("slurm_version probe failed"),
        "{incomplete_err}"
    );
    assert!(
        incomplete_err.contains("mpi_types probe failed"),
        "{incomplete_err}"
    );

    // 3. Drift with Added (+), Removed (-), and Changed (~) in text and JSON, and --check failing.
    fs::write(
        &payload_file,
        serde_json::json!({
            "profile": {
                "schema_version": 1,
                "slurm_version": "23.11.4",
                "mpi_types": ["pmix", "pmi2"],
                "qos": ["normal"],
                "gpu_models": ["A100"],
                "partitions": [{"name": "gpu-new", "state": "up"}]
            },
            "diagnostics": {}
        })
        .to_string(),
    )
    .expect("write drifted probe");
    let diff_text = run_cli_with_env(
        tmpdir.path(),
        &[
            "doctor",
            "cluster-report",
            "--remote=login.example",
            "--diff",
            "--against",
            baseline_path.to_str().expect("baseline"),
        ],
        &[("PATH", env_path.as_str())],
    );
    assert_success(&diff_text);
    let diff_stdout = stdout_text(&diff_text);
    assert!(
        diff_stdout.contains("  + "),
        "expected Added (+) tag:\n{diff_stdout}"
    );
    assert!(
        diff_stdout.contains("  - "),
        "expected Removed (-) tag:\n{diff_stdout}"
    );
    assert!(
        diff_stdout.contains("  ~ "),
        "expected Changed (~) tag:\n{diff_stdout}"
    );

    let check_json = run_cli_with_env(
        tmpdir.path(),
        &[
            "doctor",
            "cluster-report",
            "--remote=login.example",
            "--check",
            "--format",
            "json",
            "--against",
            baseline_path.to_str().expect("baseline"),
        ],
        &[("PATH", env_path.as_str())],
    );
    assert_failure(&check_json);
    let check_payload: Value = serde_json::from_str(&stdout_text(&check_json)).expect("drift json");
    assert_eq!(check_payload["drift"]["has_drift"], Value::Bool(true));
    assert!(
        stderr_text(&check_json).contains("cluster profile drift detected"),
        "{}",
        stderr_text(&check_json)
    );

    // 4. Matching probe reports no drift and --check succeeds.
    fs::write(
        &payload_file,
        serde_json::json!({
            "profile": {
                "schema_version": 1,
                "slurm_version": "23.02.1",
                "mpi_types": ["pmix"],
                "qos": ["normal"],
                "gpu_models": ["A100"],
                "partitions": [{"name": "legacy-part", "state": "up"}]
            },
            "diagnostics": {}
        })
        .to_string(),
    )
    .expect("write matching probe");
    let no_drift = run_cli_with_env(
        tmpdir.path(),
        &[
            "doctor",
            "cluster-report",
            "--remote=login.example",
            "--check",
            "--against",
            baseline_path.to_str().expect("baseline"),
        ],
        &[("PATH", env_path.as_str())],
    );
    assert_success(&no_drift);
    assert!(
        stdout_text(&no_drift).contains("drift: none"),
        "{}",
        stdout_text(&no_drift)
    );
}
