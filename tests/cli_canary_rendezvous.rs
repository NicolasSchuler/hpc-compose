use std::fs;

use crate::support::*;
use serde_json::Value;

#[test]
fn rendezvous_cli_register_resolve_list_and_prune_round_trip() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();

    let register = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "register",
            "model-server",
            "--host",
            "node01",
            "--port",
            "8000",
            "--path",
            "/v1",
            "--job-id",
            "4242",
            "--service",
            "server",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&register);
    let registered: Value = serde_json::from_str(&stdout_text(&register)).expect("register json");
    assert_eq!(
        registered["record"]["url"],
        Value::from("http://node01:8000/v1")
    );

    let resolve = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "resolve",
            "model-server",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&resolve);
    let resolved: Value = serde_json::from_str(&stdout_text(&resolve)).expect("resolve json");
    assert_eq!(resolved["job_id"], Value::from("4242"));

    let list = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "list",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&list);
    let listed: Value = serde_json::from_str(&stdout_text(&list)).expect("list json");
    assert_eq!(listed.as_array().expect("array").len(), 1);

    let prune = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "prune",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&prune);
    let pruned: Value = serde_json::from_str(&stdout_text(&prune)).expect("prune json");
    assert_eq!(pruned["removed"].as_array().expect("removed").len(), 0);
}

#[test]
fn rendezvous_explicit_cache_skips_broken_settings_and_profile() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let missing_settings = tmpdir.path().join("missing-settings.toml");

    let output = run_cli(
        tmpdir.path(),
        &[
            "--settings-file",
            missing_settings.to_str().expect("path"),
            "--profile",
            "missing",
            "rendezvous",
            "list",
            "--cache-dir",
            cache_root.path().to_str().expect("path"),
            "--format",
            "json",
        ],
    );

    assert_success(&output);
    assert_eq!(stdout_text(&output), "[]\n");
    assert_eq!(stderr_text(&output), "");
}

#[test]
fn rendezvous_omitted_cache_uses_profile_fallback() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let settings = tmpdir.path().join("settings.toml");
    fs::write(
        &settings,
        format!(
            r#"version = 1
default_profile = "dev"

[profiles.dev.cache]
dir = "{}"
"#,
            cache_root.path().display()
        ),
    )
    .expect("settings");

    let output = run_cli(
        tmpdir.path(),
        &[
            "--settings-file",
            settings.to_str().expect("path"),
            "--profile",
            "dev",
            "rendezvous",
            "list",
        ],
    );

    assert_success(&output);
    assert_eq!(
        stdout_text(&output),
        format!(
            "no live rendezvous records found under {}\n",
            hpc_compose::rendezvous::root_dir(cache_root.path()).display()
        )
    );
    assert_eq!(stderr_text(&output), "");
}

#[test]
fn rendezvous_broken_context_precedes_missing_register_job_id() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing_settings = "missing-settings.toml";

    let output = run_cli(
        tmpdir.path(),
        &[
            "--settings-file",
            missing_settings,
            "--profile",
            "missing",
            "rendezvous",
            "register",
            "model-server",
            "--host",
            "node01",
            "--port",
            "8000",
        ],
    );

    assert_failure(&output);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(stdout_text(&output), "");
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains(&format!("settings file does not exist: {missing_settings}")),
        "unexpected stderr:\n{stderr}"
    );
    assert!(!stderr.contains("requires --job-id outside a Slurm job"));
}

#[test]
fn rendezvous_register_uses_slurm_job_id_env_when_job_id_omitted() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();

    let register = run_cli_with_env(
        tmpdir.path(),
        &[
            "rendezvous",
            "register",
            "env-model",
            "--host",
            "node02",
            "--port",
            "9000",
            "--service",
            "server",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
        &[("SLURM_JOB_ID", "777")],
    );
    assert_success(&register);
    let registered: Value = serde_json::from_str(&stdout_text(&register)).expect("register json");
    assert_eq!(registered["record"]["job_id"], Value::from("777"));

    let missing = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "register",
            "env-model",
            "--host",
            "node02",
            "--port",
            "9000",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
        ],
    );
    assert_failure(&missing);
    assert!(stderr_text(&missing).contains("requires --job-id outside a Slurm job"));
}

#[test]
fn rendezvous_register_rejects_invalid_inputs_without_writing_records() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();

    for (args, expected) in [
        (
            vec![
                "..", "--host", "node01", "--port", "8000", "--job-id", "4242",
            ],
            "rendezvous name must not be '.' or '..'",
        ),
        (
            vec![
                "bad/name", "--host", "node01", "--port", "8000", "--job-id", "4242",
            ],
            "rendezvous name must contain only ASCII letters",
        ),
        (
            vec![
                "model", "--host", "node01", "--port", "8000", "--job-id", "4242", "--path",
                "relative",
            ],
            "rendezvous path must be empty or start with '/'",
        ),
        (
            vec![
                "model",
                "--host",
                "node01",
                "--port",
                "8000",
                "--job-id",
                "4242",
                "--ttl-seconds",
                "0",
            ],
            "rendezvous ttl must be at least 1 second",
        ),
    ] {
        let mut command = vec!["rendezvous", "register"];
        command.extend(args);
        command.extend([
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ]);

        let output = run_cli(tmpdir.path(), &command);
        assert_failure(&output);
        assert!(
            stderr_text(&output).contains(expected),
            "stderr did not contain {expected:?}:\n{}",
            stderr_text(&output)
        );
    }

    assert!(!hpc_compose::rendezvous::root_dir(&cache_dir).exists());
    assert!(!cache_dir.join("latest.json").exists());
    assert!(!cache_dir.join("4242-manual.json").exists());
}

#[test]
fn rendezvous_prune_removes_expired_records_through_cli() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();

    let register = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "register",
            "model",
            "--host",
            "node01",
            "--port",
            "8000",
            "--job-id",
            "4242",
            "--service",
            "server",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&register);
    let registered: Value = serde_json::from_str(&stdout_text(&register)).expect("register json");
    let record_path = registered["record_path"].as_str().expect("record path");
    let latest_path = hpc_compose::rendezvous::latest_path(&cache_dir, "model").expect("latest");

    for path in [std::path::Path::new(record_path), latest_path.as_path()] {
        let mut record: Value =
            serde_json::from_str(&fs::read_to_string(path).expect("record json")).expect("json");
        record["registered_at"] = Value::from(1_u64);
        record["ttl_seconds"] = Value::from(1_u64);
        fs::write(path, serde_json::to_vec_pretty(&record).expect("serialize"))
            .expect("rewrite expired record");
    }

    let prune = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "prune",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&prune);
    let pruned: Value = serde_json::from_str(&stdout_text(&prune)).expect("prune json");
    assert_eq!(pruned["removed"].as_array().expect("removed").len(), 2);

    let list = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "list",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&list);
    let listed: Value = serde_json::from_str(&stdout_text(&list)).expect("list json");
    assert_eq!(listed.as_array().expect("records").len(), 0);
}

#[test]
fn rendezvous_expired_latest_is_invisible_and_pruned() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();

    let register = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "register",
            "expired-model",
            "--host",
            "node01",
            "--port",
            "8000",
            "--job-id",
            "4242",
            "--ttl-seconds",
            "1",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&register);
    let registered: Value = serde_json::from_str(&stdout_text(&register)).expect("register json");
    let record_path = registered["record_path"].as_str().expect("record path");
    let latest_path =
        hpc_compose::rendezvous::latest_path(&cache_dir, "expired-model").expect("latest");

    for path in [std::path::Path::new(record_path), latest_path.as_path()] {
        let mut record: Value =
            serde_json::from_str(&fs::read_to_string(path).expect("record json")).expect("json");
        record["registered_at"] = Value::from(1_u64);
        record["ttl_seconds"] = Value::from(1_u64);
        fs::write(path, serde_json::to_vec_pretty(&record).expect("serialize"))
            .expect("rewrite expired record");
    }

    let resolve = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "resolve",
            "expired-model",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
        ],
    );
    assert_failure(&resolve);
    assert!(stderr_text(&resolve).contains("no live rendezvous record"));

    let list = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "list",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&list);
    let listed: Value = serde_json::from_str(&stdout_text(&list)).expect("list json");
    assert_eq!(listed.as_array().expect("records").len(), 0);

    let prune = run_cli(
        tmpdir.path(),
        &[
            "rendezvous",
            "prune",
            "--cache-dir",
            cache_dir.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&prune);
    let pruned: Value = serde_json::from_str(&stdout_text(&prune)).expect("prune json");
    assert_eq!(pruned["removed"].as_array().expect("removed").len(), 2);
}

#[test]
fn rendezvous_render_injects_client_env_and_provider_registration() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "rendezvous.yaml",
        &format!(
            r#"
name: rdzv-demo
x-slurm:
  cache_dir: {}
  rendezvous: model-server
services:
  server:
    image: python:3.12-slim
    command: python -m http.server 8000
    readiness:
      type: sleep
      seconds: 1
    x-slurm:
      rendezvous:
        register:
          name: model-server
          port: 8000
          protocol: http
          path: /v1
  client:
    image: curlimages/curl:8.10.1
    command: curl "$HPC_COMPOSE_RDZV_MODEL_SERVER_URL/models"
"#,
            cache_root.path().display()
        ),
    );
    let output = run_cli(
        tmpdir.path(),
        &[
            "render",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let value: Value = serde_json::from_str(&stdout_text(&output)).expect("render json");
    let script = value["script"].as_str().expect("script");
    assert!(script.contains("resolve_rendezvous_dependencies"));
    assert!(script.contains("HPC_COMPOSE_RDZV_MODEL_SERVER_URL"));
    assert!(script.contains("SERVICE_RDZV_NAMES[rdzv_index]='model-server'"));
    assert!(script.contains("if wait_until_server_ready \"$pid\" \"$service_name\"; then"));
    assert!(script.contains("register_service_rendezvous_by_index \"$rdzv_index\""));
}
