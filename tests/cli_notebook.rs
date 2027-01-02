use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::support::*;
use hpc_compose::job::{
    SubmissionBackend, SubmissionRecordBuildOptions, artifact_manifest_path_for_record,
    artifact_payload_dir_for_record, build_submission_record_with_backend_and_options,
    write_submission_record,
};
use hpc_compose::render::log_file_name_for_service;
use serde_json::Value;

fn write_latest_notebook_record(root: &Path, config_snapshot_yaml: Option<&str>) {
    let metadata = root.join(".hpc-compose");
    fs::create_dir_all(&metadata).expect("metadata dir");
    let mut record = serde_json::json!({
        "schema_version": 1,
        "backend": "slurm",
        "kind": "notebook",
        "job_id": "12345",
        "submitted_at": 42,
        "compose_file": root.join("hpc-compose-notebook-jupyter.yaml"),
        "submit_dir": root,
        "script_path": root.join("hpc-compose-notebook.sbatch"),
        "cache_dir": root.join("cache"),
        "batch_log": root.join("hpc-compose-12345.out"),
        "service_logs": {},
        "service_name": "notebook",
        "requested_walltime": {
            "original": "01:00:00",
            "seconds": 3600
        },
        "provenance": {
            "tool_version": "test",
            "image_refs": {
                "notebook": "jupyter/scipy-notebook:latest"
            }
        }
    });
    if let Some(snapshot) = config_snapshot_yaml {
        record["config_snapshot_yaml"] = Value::from(snapshot);
    }
    fs::write(
        metadata.join("latest-notebook.json"),
        serde_json::to_string_pretty(&record).expect("record json"),
    )
    .expect("latest notebook record");
}
#[test]
fn notebook_promote_skips_offline_context_and_preserves_quiet_output_bytes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let notebook = tmpdir.path().join("analysis.ipynb");
    fs::write(&notebook, r#"{"cells":[]}"#).expect("notebook");
    let snapshot = r#"name: interactive
services:
  notebook:
    image: jupyter/scipy-notebook:latest
    command:
      - jupyter
      - lab
"#;
    write_latest_notebook_record(tmpdir.path(), Some(snapshot));

    let missing_settings = tmpdir.path().join("missing-settings.toml");
    let output_path = tmpdir.path().join("batch.yaml");
    let record_path = fs::canonicalize(tmpdir.path().join(".hpc-compose/latest-notebook.json"))
        .expect("canonical record path");
    let output = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "--settings-file",
            missing_settings.to_str().expect("path"),
            "--profile",
            "missing",
            "notebook",
            "promote",
            notebook.to_str().expect("path"),
            "--output",
            output_path.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    assert_eq!(
        stdout_text(&output),
        format!(
            "promoted notebook batch spec: {}\nrecord: {}\nnext: hpc-compose plan -f {}\n",
            output_path.display(),
            record_path.display(),
            output_path.display()
        )
    );
    assert_eq!(stderr_text(&output), "");

    let quiet_output_path = tmpdir.path().join("quiet-batch.yaml");
    let quiet = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "--quiet",
            "--settings-file",
            missing_settings.to_str().expect("path"),
            "--profile",
            "missing",
            "notebook",
            "promote",
            notebook.to_str().expect("path"),
            "--output",
            quiet_output_path.to_str().expect("path"),
        ],
    );
    assert_success(&quiet);
    assert_eq!(stdout_text(&quiet), "");
    assert_eq!(stderr_text(&quiet), "");
}
#[test]
fn notebook_dry_run_renders_jupyter_launcher_without_submitting() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script_out = tmpdir.path().join("notebook.sbatch");
    let output = run_cli(
        tmpdir.path(),
        &[
            "notebook",
            "--kind",
            "jupyter",
            "--gpus",
            "1",
            "--volume",
            "./project:/workspace",
            "--dry-run",
            "--no-preflight",
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    assert!(
        script_out.exists(),
        "dry-run should write the launcher script"
    );
    let script = fs::read_to_string(&script_out).expect("read script");
    assert!(
        script.contains("jupyter") && script.contains("lab"),
        "rendered script should launch jupyter lab:\n{script}"
    );
    assert!(
        script.contains("--ServerApp.token"),
        "rendered script should pass the generated token:\n{script}"
    );
    // Dry-run must not create any tracking metadata.
    assert!(
        !tmpdir
            .path()
            .join(".hpc-compose/latest-notebook.json")
            .exists()
    );
}
#[test]
fn notebook_dry_run_format_json_emits_json_preview() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script_out = tmpdir.path().join("notebook.sbatch");
    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "notebook",
            "--kind",
            "jupyter",
            "--dry-run",
            "--format",
            "json",
            "--no-preflight",
            "--script-out",
            script_out.to_str().expect("path"),
        ],
        &[("SBATCH_GPUS", "9")],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("dry-run json");
    assert_eq!(payload["dry_run"], true);
    assert_eq!(payload["submitted"], false);
    assert_eq!(payload["kind"], "jupyter");
    assert_eq!(payload["script_path"], script_out.display().to_string());
    assert!(payload["cache_dir"].as_str().is_some());
    assert_eq!(static_notice_counts(&output).get("HPC014"), Some(&1));
    assert!(
        script_out.exists(),
        "dry-run json should still write the launcher script"
    );
    assert!(
        !tmpdir
            .path()
            .join(".hpc-compose/latest-notebook.json")
            .exists()
    );
}
#[test]
fn notebook_json_preflight_preserves_specific_host_blockers() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let settings = tmpdir.path().join("settings.toml");
    fs::write(
        &settings,
        format!(
            "version = 1\n[defaults.cache]\ndir = {:?}\n",
            cache.path().display().to_string()
        ),
    )
    .expect("settings");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let missing_sbatch = tmpdir.path().join("missing-sbatch");
    let output = run_cli(
        tmpdir.path(),
        &[
            "--settings-file",
            settings.to_str().expect("path"),
            "notebook",
            "--kind",
            "jupyter",
            "--format",
            "json",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            missing_sbatch.to_str().expect("path"),
        ],
    );
    assert_eq!(output.status.code(), Some(3));
    assert!(stdout_text(&output).is_empty());
    let stderr = stderr_text(&output);
    let notices: Vec<Value> = stderr
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert!(
        notices.iter().any(|notice| notice["level"] == "error"
            && notice["message"].as_str().is_some_and(|message| message
                .contains(missing_sbatch.to_str().expect("path"))
                && message.contains("was not found"))
            && notice["remediation"]
                .as_str()
                .is_some_and(|remediation| remediation.contains("--sbatch-bin"))),
        "specific host blocker should be emitted as a JSON notice: {stderr}"
    );
    assert!(!stderr.contains("Summary:"));
    assert!(!stderr.contains("Blockers:"));
    assert!(!tmpdir.path().join("hpc-compose-notebook.sbatch").exists());
    assert!(
        !tmpdir
            .path()
            .join(".hpc-compose/latest-notebook.json")
            .exists()
    );
}
#[test]
fn notebook_dry_run_renders_vscode_command_when_image_supplied() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script_out = tmpdir.path().join("notebook.sbatch");
    let output = run_cli(
        tmpdir.path(),
        &[
            "notebook",
            "--kind",
            "vscode",
            "--image",
            "ghcr.io/example/code:1",
            "--tunnel-name",
            "my-tunnel",
            "--dry-run",
            "--no-preflight",
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let script = fs::read_to_string(&script_out).expect("read script");
    assert!(
        script.contains("code") && script.contains("tunnel"),
        "vscode script should run `code tunnel`:\n{script}"
    );
    assert!(
        script.contains("my-tunnel"),
        "vscode script should embed the tunnel name:\n{script}"
    );
}
#[test]
fn notebook_promote_writes_batch_spec_from_latest_record() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let notebook = tmpdir.path().join("analysis.ipynb");
    fs::write(
        &notebook,
        r#"{"cells":[{"cell_type":"code","source":["%pip install numpy\n"]}]}"#,
    )
    .expect("notebook");
    let requirements = tmpdir.path().join("requirements.txt");
    fs::write(&requirements, "numpy\n").expect("requirements");
    write_latest_notebook_record(tmpdir.path(), None);

    let output = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "notebook",
            "promote",
            notebook.to_str().expect("path"),
            "--requirements",
            requirements.to_str().expect("path"),
            "--prepare-command",
            "pip install --no-cache-dir pandas",
            "--param",
            "SEED=1",
        ],
    );
    assert_success(&output);
    let promoted = tmpdir.path().join("analysis.promoted.yaml");
    assert!(promoted.exists(), "promote should write default output");
    let yaml = fs::read_to_string(&promoted).expect("promoted yaml");
    assert!(yaml.contains("python"));
    assert!(yaml.contains("papermill"));
    assert!(yaml.contains("/hpc-compose/notebook-promote/analysis.ipynb"));
    assert!(yaml.contains("/hpc-compose/notebook-promote/analysis.promoted.ipynb"));
    assert!(yaml.contains("${SEED:-1}"));
    assert!(yaml.contains("prepare:"));
    assert!(yaml.contains("pip install --no-cache-dir -r /hpc-compose/prepare/requirements.txt"));
    assert!(yaml.contains("pip install --no-cache-dir pandas"));
    assert!(yaml.contains("pip install --no-cache-dir papermill"));
    assert!(yaml.contains("jupyter/scipy-notebook:latest"));
    let validate = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "validate",
            "-f",
            promoted.to_str().expect("path"),
        ],
    );
    assert_success(&validate);
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("ad-hoc install") && stderr.contains("config_snapshot_yaml"),
        "promote should warn about install cells and legacy records:\n{stderr}"
    );
    assert!(stdout_text(&output).contains("hpc-compose plan -f"));
}
#[test]
fn notebook_promote_uses_record_snapshot_when_present() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let notebook = tmpdir.path().join("analysis.ipynb");
    fs::write(&notebook, r#"{"cells":[]}"#).expect("notebook");
    let output_path = tmpdir.path().join("batch.yaml");
    fs::write(&output_path, "old: true\n").expect("old output");
    let snapshot = r#"name: interactive
services:
  notebook:
    image: custom/notebook:1
    working_dir: /workspace
    volumes:
      - ./project:/workspace
    command:
      - jupyter
      - lab
    readiness:
      type: log
      pattern: ready
"#;
    write_latest_notebook_record(tmpdir.path(), Some(snapshot));

    let output = run_cli(
        tmpdir.path(),
        &[
            "notebook",
            "promote",
            notebook.to_str().expect("path"),
            "--output",
            output_path.to_str().expect("path"),
            "--force",
        ],
    );
    assert_success(&output);
    let yaml = fs::read_to_string(&output_path).expect("promoted yaml");
    assert!(yaml.contains("custom/notebook:1"));
    assert!(yaml.contains("./project:/workspace"));
    assert!(yaml.contains("python"));
    assert!(yaml.contains("papermill"));
    assert!(!yaml.contains("readiness"));
    let validate = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "validate",
            "-f",
            output_path.to_str().expect("path"),
        ],
    );
    assert_success(&validate);
    assert!(
        !stderr_text(&output).contains("config_snapshot_yaml"),
        "snapshot-backed promote should not emit the legacy-record warning"
    );
}
#[test]
fn notebook_trailing_server_args_still_parse_after_promote_subcommand_added() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script_out = tmpdir.path().join("notebook.sbatch");
    let output = run_cli(
        tmpdir.path(),
        &[
            "notebook",
            "--kind",
            "jupyter",
            "--dry-run",
            "--no-preflight",
            "--script-out",
            script_out.to_str().expect("path"),
            "--",
            "--NotebookApp.foo=bar",
        ],
    );
    assert_success(&output);
    let script = fs::read_to_string(&script_out).expect("script");
    assert!(
        script.contains("--NotebookApp.foo=bar"),
        "trailing server arg should still be forwarded:\n{script}"
    );
}
#[test]
fn notebook_vscode_requires_explicit_image() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let output = run_cli(
        tmpdir.path(),
        &[
            "notebook",
            "--kind",
            "vscode",
            "--dry-run",
            "--no-preflight",
        ],
    );
    assert_failure(&output);
    let combined = format!("{}\n{}", stdout_text(&output), stderr_text(&output));
    assert!(
        combined.contains("requires --image"),
        "vscode without --image should fail clearly:\n{combined}"
    );
}
#[test]
fn notebook_rejects_file_flag() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "name: demo\nservices:\n  app:\n    image: redis:7\n    command: /bin/true\n",
    );
    let output = run_cli(
        tmpdir.path(),
        &[
            "notebook",
            "-f",
            compose.to_str().expect("path"),
            "--dry-run",
            "--no-preflight",
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("does not accept -f/--file"));
}
#[test]
fn notebook_rejects_invalid_timeout() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let output = run_cli(
        tmpdir.path(),
        &[
            "notebook",
            "--timeout",
            "not-a-duration",
            "--dry-run",
            "--no-preflight",
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("--timeout"));
}
#[test]
fn notebook_local_submits_and_tracks_then_bails_on_readiness_timeout() {
    // Notebook reuses the local supervisor path; with a fake enroot that does
    // not print a Jupyter URL, the readiness gate must time out cleanly while
    // still having written a tracked notebook record.
    if std::env::consts::OS != "linux" {
        return;
    }
    for token in [None, Some("local-private-token")] {
        assert_local_notebook_timeout_is_private(token);
    }
}
fn assert_local_notebook_timeout_is_private(token: Option<&str>) {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let enroot = write_fake_enroot(tmpdir.path());

    let mut args = vec![
        "notebook",
        "--kind",
        "jupyter",
        "--image",
        local_image.to_str().expect("path"),
        "--local",
        "--skip-prepare",
        "--no-preflight",
        "--timeout",
        "1s",
        "--enroot-bin",
        enroot.to_str().expect("path"),
    ];
    if let Some(token) = token {
        args.extend(["--token", token]);
    }
    let output = run_cli(tmpdir.path(), &args);
    // Readiness cannot be reached, so the command fails.
    assert_failure(&output);
    let combined = format!("{}\n{}", stdout_text(&output), stderr_text(&output));
    assert!(
        combined.contains("did not become ready"),
        "expected a readiness-timeout message:\n{combined}"
    );
    // The notebook record must still have been tracked.
    let latest = tmpdir.path().join(".hpc-compose/latest-notebook.json");
    assert!(latest.exists(), "notebook record should be tracked");
    let record: Value =
        serde_json::from_str(&fs::read_to_string(&latest).expect("latest notebook"))
            .expect("latest notebook json");
    assert_eq!(record["kind"], Value::from("notebook"));
    assert_eq!(record["backend"], Value::from("local"));
    assert_eq!(record["service_name"], Value::from("notebook"));
    assert!(record["command_override"].is_null());
    let launcher = fs::read_to_string(record["archived_script_path"].as_str().unwrap()).unwrap();
    let generated = regex::Regex::new("[a-f0-9]{48}").unwrap();
    let token = token.unwrap_or_else(|| {
        let (_, arguments) = launcher
            .split_once("--ServerApp.token")
            .expect("token flag");
        generated
            .find(arguments)
            .expect("generated notebook token")
            .as_str()
    });
    assert!(launcher.contains(token));
    assert!(!combined.contains(token));
    assert!(!record.to_string().contains(token));
    let job_id = record["job_id"].as_str().unwrap();
    let saved = fs::read_to_string(
        tmpdir
            .path()
            .join(format!(".hpc-compose/jobs/{job_id}.json")),
    )
    .unwrap();
    assert!(!saved.contains(token));

    // `cancel` must stop the orphaned local supervisor and clean up.
    let cancel = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            record["compose_file"]
                .as_str()
                .expect("compose_file")
                .parse::<std::path::PathBuf>()
                .expect("path")
                .to_str()
                .expect("path"),
            "--yes",
        ],
    );
    assert_success(&cancel);
}
#[test]
fn reach_prints_multiplexed_tunnel_for_tcp_readiness_service() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().to_path_buf();
    let compose = project.join("reach.yaml");
    fs::write(
        &compose,
        format!(
            r#"name: reach-test
slurm:
  cache_dir: {}
  time: "00:10:00"
services:
  api:
    image: docker://python:3.12
    command: ["true"]
    readiness:
      type: tcp
      port: 8000
"#,
            cache_dir.display()
        ),
    )
    .expect("compose");
    let plan = runtime_plan(&compose);
    let script = project.join("reach.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    let record = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "55555",
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    // --open + --format json is rejected up front (before any scheduler contact).
    let bad = run_cli(
        &project,
        &[
            "reach",
            "api",
            "-f",
            compose.to_str().expect("path"),
            "--open",
            "--format",
            "json",
        ],
    );
    assert!(!bad.status.success());
    assert!(stderr_text(&bad).contains("--open cannot be combined with --format json"));

    // Happy path: JSON with the readiness-derived port and a multiplexed ssh line.
    // No fake scheduler bins are needed — build_status_snapshot degrades and the
    // compute node falls back to a placeholder.
    let out = run_cli(
        &project,
        &[
            "reach",
            "api",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--format",
            "json",
        ],
    );
    assert_success(&out);
    let value: Value = serde_json::from_str(&stdout_text(&out)).expect("reach json");
    assert_eq!(value["service"], Value::from("api"));
    assert_eq!(value["remote_port"], Value::from(8000));
    assert_eq!(value["local_port"], Value::from(8000));
    assert!(
        value["url"]
            .as_str()
            .expect("url")
            .contains("127.0.0.1:8000")
    );
    let ssh = value["ssh_command"].as_str().expect("ssh_command");
    assert!(ssh.contains("-L 8000:"), "forward present: {ssh}");
    assert!(
        ssh.contains("ControlMaster=auto"),
        "multiplexing present: {ssh}"
    );

    // --local-port binds a different laptop-side port; the compute-side port
    // and readiness stay the same, and the printed URL follows the local end.
    let out = run_cli(
        &project,
        &[
            "reach",
            "api",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--local-port",
            "18000",
            "--format",
            "json",
        ],
    );
    assert_success(&out);
    let value: Value = serde_json::from_str(&stdout_text(&out)).expect("reach json");
    assert_eq!(value["remote_port"], Value::from(8000));
    assert_eq!(value["local_port"], Value::from(18000));
    assert!(
        value["url"]
            .as_str()
            .expect("url")
            .contains("127.0.0.1:18000"),
        "{value}"
    );
    let ssh = value["ssh_command"].as_str().expect("ssh_command");
    assert!(ssh.contains("-L 18000:"), "local end rebound: {ssh}");
    assert!(ssh.contains(":8000 "), "remote port kept: {ssh}");
}
#[test]
fn reach_http_readiness_url_points_the_browser_at_the_loopback_tunnel_end() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let project = tmpdir.path().to_path_buf();
    let compose = project.join("reach-http.yaml");
    fs::write(
        &compose,
        format!(
            r#"name: reach-http
slurm:
  cache_dir: {}
  time: "00:10:00"
services:
  api:
    image: docker://python:3.12
    command: ["true"]
    readiness:
      type: http
      url: http://worker:18000?ready=1
"#,
            cache_root.path().display()
        ),
    )
    .expect("compose");
    let plan = runtime_plan(&compose);
    let script = project.join("reach-http.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    let record = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "55556",
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    for (local_port, expected_local) in [(None, 18000), (Some("19000"), 19000)] {
        let mut args = vec![
            "reach",
            "api",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55556",
            "--format",
            "json",
        ];
        if let Some(port) = local_port {
            args.extend(["--local-port", port]);
        }
        let out = run_cli(&project, &args);
        assert_success(&out);
        let value: Value = serde_json::from_str(&stdout_text(&out)).expect("reach json");
        // The remote port comes from the URL authority even though the query
        // follows it directly; the browser URL names only the laptop end.
        assert_eq!(value["remote_port"], Value::from(18000), "{value}");
        assert_eq!(value["local_port"], Value::from(expected_local), "{value}");
        assert_eq!(
            value["url"],
            Value::from(format!("http://127.0.0.1:{expected_local}?ready=1")),
            "{value}"
        );
        let ssh = value["ssh_command"].as_str().expect("ssh_command");
        assert!(
            ssh.contains(&format!("-L {expected_local}:<compute-node>:18000 ")),
            "{ssh}"
        );
    }
}
#[test]
fn pull_prints_multiplexed_rsync_line_and_copies_nothing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().to_path_buf();
    let compose = project.join("pull.yaml");
    fs::write(
        &compose,
        format!(
            r#"name: pull-test
slurm:
  cache_dir: {}
  time: "00:10:00"
  artifacts:
    export_dir: ./results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/out/**
services:
  app:
    image: docker://python:3.12
    command: ["true"]
"#,
            cache_dir.display()
        ),
    )
    .expect("compose");
    let plan = runtime_plan(&compose);
    let script = project.join("pull.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    let record = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "77777",
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    // No manifest yet -> pull fails with the actionable collection error.
    let missing = run_cli(
        &project,
        &[
            "pull",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "77777",
            "--format",
            "json",
        ],
    );
    assert!(!missing.status.success());
    assert!(stderr_text(&missing).contains("artifact manifest does not exist"));

    // Write a manifest (default paths + one bundle) plus the payload files.
    let manifest_path = artifact_manifest_path_for_record(&record);
    fs::create_dir_all(manifest_path.parent().expect("manifest parent")).expect("manifest dir");
    fs::write(
        &manifest_path,
        r#"{
  "schema_version": 1,
  "job_id": "77777",
  "collect_policy": "always",
  "collected_at": "2026-01-01T00:00:00Z",
  "job_outcome": "completed",
  "copied_relative_paths": ["a.txt", "b.txt"],
  "bundles": { "ckpt": { "copied_relative_paths": ["c.bin"] } }
}"#,
    )
    .expect("manifest");
    let payload = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(&payload).expect("payload dir");
    fs::write(payload.join("a.txt"), "12345").expect("a"); // 5 bytes
    fs::write(payload.join("b.txt"), "67890").expect("b"); // 5 bytes
    fs::write(payload.join("c.bin"), "0123456789").expect("c"); // 10 bytes

    let out = run_cli(
        &project,
        &[
            "pull",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "77777",
            "--into",
            "./results",
            "--format",
            "json",
        ],
    );
    assert_success(&out);
    let value: Value = serde_json::from_str(&stdout_text(&out)).expect("pull json");
    assert_eq!(value["files"].as_u64(), Some(3));
    assert_eq!(value["bytes"].as_u64(), Some(20));
    assert_eq!(value["bundles"], serde_json::json!(["ckpt"]));
    let cmd = value["suggested_command"]
        .as_str()
        .expect("suggested_command");
    assert!(cmd.starts_with("rsync -avz -e 'ssh "), "rsync line: {cmd}");
    assert!(cmd.contains("ControlMaster=auto"), "multiplexing: {cmd}");
    assert!(
        cmd.contains("<login-node>:"),
        "host placeholder when login_host unset: {cmd}"
    );
    assert!(cmd.contains("./results/"), "destination: {cmd}");
    // Read-only: pull copies nothing, so the local destination is never created.
    assert!(!project.join("results").exists());
}
fn write_notebook_fake_sbatch(root: &Path, write_ready_log: bool) -> PathBuf {
    let log_dir = root.join(".hpc-compose/12345/logs");
    let log_path = log_dir.join(log_file_name_for_service("notebook"));
    let sbatch = root.join("sbatch-notebook");
    let ready = if write_ready_log {
        format!(
            "printf '[I] Jupyter Server is running at http://127.0.0.1:8888/lab?token=testtoken\\n' > '{}'\n",
            log_path.display()
        )
    } else {
        String::new()
    };
    write_script(
        &sbatch,
        &format!(
            "#!/bin/bash\nset -euo pipefail\nmkdir -p '{}'\n{ready}echo 'Submitted batch job 12345'\n",
            log_dir.display()
        ),
    );
    sbatch
}
fn notebook_submit_args<'a>(
    local_image: &'a str,
    sbatch: &'a str,
    squeue: &'a str,
    sacct: &'a str,
) -> Vec<&'a str> {
    vec![
        "notebook",
        "--kind",
        "jupyter",
        "--image",
        local_image,
        "--token",
        "testtoken",
        "--skip-prepare",
        "--no-preflight",
        "--timeout",
        "60s",
        "--sbatch-bin",
        sbatch,
        "--squeue-bin",
        squeue,
        "--sacct-bin",
        sacct,
    ]
}
#[test]
fn notebook_format_json_keeps_stdout_a_single_json_document() {
    for generated in [false, true] {
        assert_notebook_connection_is_private(generated);
    }
}
fn assert_notebook_connection_is_private(generated: bool) {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let local_image = root.join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "RUNNING\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);
    let sbatch = write_notebook_fake_sbatch(root, true);

    let mut args = notebook_submit_args(
        local_image.to_str().expect("path"),
        sbatch.to_str().expect("path"),
        squeue.to_str().expect("path"),
        sacct.to_str().expect("path"),
    );
    if generated {
        let token_flag = args.iter().position(|v| *v == "--token").unwrap();
        args.drain(token_flag..=token_flag + 1);
    }
    args.extend(["--format", "json"]);
    let output = run_cli(root, &args);
    assert_success(&output);
    let stdout = stdout_text(&output);
    let payload: Value = serde_json::from_str(&stdout).unwrap_or_else(|err| {
        panic!("stdout must be exactly one JSON document ({err}):\n{stdout}")
    });
    assert_eq!(payload["job_id"], Value::from("12345"));
    let token = payload["url"]
        .as_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:8888/lab?token=")
        .unwrap();
    if generated {
        assert_eq!(token.len(), 48);
        assert!(token.bytes().all(|c| c.is_ascii_hexdigit()));
    } else {
        assert_eq!(token, "testtoken");
    }
    assert!(!stderr_text(&output).contains(token));
    for path in [
        ".hpc-compose/jobs/12345.json",
        ".hpc-compose/latest-notebook.json",
    ] {
        let saved = fs::read_to_string(root.join(path)).expect("notebook record");
        assert!(!saved.contains(token), "token persisted in {path}");
        let record: Value = serde_json::from_str(&saved).expect("record JSON");
        assert!(record["command_override"].is_null());
        let script = fs::read_to_string(record["archived_script_path"].as_str().expect("script"))
            .expect("private launcher");
        assert!(script.contains(token));
    }
    // Follow-ups target this notebook's job, not whatever becomes latest.
    let next_commands = payload["next_commands"].as_array().expect("next_commands");
    assert_eq!(next_commands.len(), 2, "{payload}");
    for (command, verb) in next_commands.iter().zip(["status", "cancel"]) {
        let command = command.as_str().expect("command");
        assert!(
            command.starts_with(&format!("hpc-compose {verb} -f ")),
            "{command}"
        );
        assert!(command.ends_with(" --job-id 12345"), "{command}");
    }
    let stderr = stderr_text(&output);
    assert!(
        !stderr.contains("waiting for job") && !stderr.contains("queue state:"),
        "--format json must not emit human queue progress: {stderr}"
    );
}
#[test]
fn notebook_legacy_argv_is_private_during_status_and_stats_replay() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    write_latest_notebook_record(
        root,
        Some("command: jupyter --ServerApp.token=legacy-canary"),
    );
    let mut record: Value = serde_json::from_slice(
        &fs::read(root.join(".hpc-compose/latest-notebook.json")).expect("read fixture"),
    )
    .expect("parse fixture");
    record["command_override"] =
        serde_json::json!(["jupyter", "lab", "--ServerApp.token", "legacy-canary"]);
    record["provenance"] = serde_json::json!({
        "tool_version": "fixture",
        "image_refs": {"app":"old-legacy-canary"},
        "staged_inputs": {"legacy-canary": "digest"}
    });
    let path = root.join("record.json");
    for kind in ["notebook", "run", "main"] {
        record["kind"] = serde_json::json!(kind);
        let original = serde_json::to_vec(&record).unwrap();
        fs::write(&path, &original).unwrap();
        for command in ["status", "stats", "ps"] {
            let output = run_cli(
                root,
                &[
                    command,
                    "--archive-root",
                    root.to_str().unwrap(),
                    "--job-id",
                    "12345",
                    "--format",
                    "json",
                ],
            );
            assert_success(&output);
            assert!(!stdout_text(&output).contains("legacy-canary"), "{command}");
            assert!(!stderr_text(&output).contains("legacy-canary"), "{command}");
            let payload: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(payload["record"]["job_id"], "12345");
            assert!(payload["record"].get("command_override").is_none());
            assert!(payload["record"].get("config_snapshot_yaml").is_none());
            assert_eq!(payload["record"]["provenance"]["tool_version"], "fixture");
        }
        assert_eq!(fs::read(&path).unwrap(), original);
    }
}
#[test]
fn notebook_text_output_pins_status_and_stop_to_the_job_id() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let local_image = root.join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "RUNNING\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);
    let sbatch = write_notebook_fake_sbatch(root, true);

    let output = run_cli_with_env(
        root,
        &notebook_submit_args(
            local_image.to_str().expect("path"),
            sbatch.to_str().expect("path"),
            squeue.to_str().expect("path"),
            sacct.to_str().expect("path"),
        ),
        &[("TERM", "dumb"), ("NO_COLOR", "1")],
    );
    assert_success(&output);
    let stdout = stdout_text(&output);
    let line = |label: &str| {
        stdout
            .lines()
            .find(|line| line.trim_start().starts_with(label))
            .unwrap_or_else(|| panic!("missing {label} line:\n{stdout}"))
            .to_string()
    };
    let status = line("Status:");
    let stop = line("Stop:");
    assert!(status.contains("hpc-compose status -f "), "{status}");
    assert!(status.ends_with(" --job-id 12345"), "{status}");
    assert!(stop.contains("hpc-compose cancel -f "), "{stop}");
    assert!(stop.ends_with(" --job-id 12345"), "{stop}");
}
#[test]
fn notebook_failure_report_redacts_the_token_from_log_tails() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let local_image = root.join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "FAILED\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);
    // The server printed its tokenized URL before the job failed.
    let sbatch = write_notebook_fake_sbatch(root, true);

    let output = run_cli(
        root,
        &notebook_submit_args(
            local_image.to_str().expect("path"),
            sbatch.to_str().expect("path"),
            squeue.to_str().expect("path"),
            sacct.to_str().expect("path"),
        ),
    );
    assert_failure(&output);
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("ended with scheduler state FAILED"),
        "{stderr}"
    );
    assert!(stderr.contains("lab?token=<redacted>"), "{stderr}");
    assert!(!stderr.contains("testtoken"), "{stderr}");
}
#[test]
fn notebook_format_json_ctrl_c_in_queue_keeps_stderr_ndjson() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let local_image = root.join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "STATE=PENDING\nREASON=Priority\n").expect("squeue state");
    let real_squeue = write_fake_squeue(root, &squeue_state);
    let polled = root.join("queue-polled");
    let squeue = root.join("squeue-marker");
    write_script(
        &squeue,
        &format!(
            "#!/bin/bash\n: > '{}'\nexec '{}' \"$@\"\n",
            polled.display(),
            real_squeue.display()
        ),
    );
    let sacct = write_fake_sacct(root, &sacct_state);
    let sbatch = write_notebook_fake_sbatch(root, false);

    let mut args = notebook_submit_args(
        local_image.to_str().expect("path"),
        sbatch.to_str().expect("path"),
        squeue.to_str().expect("path"),
        sacct.to_str().expect("path"),
    );
    args.extend(["--format", "json"]);
    let run = run_cli_and_interrupt_when(
        root,
        &args,
        &[("HPC_COMPOSE_INTERNAL_POLL_MS", "40")],
        |_, _| polled.exists(),
        Duration::from_secs(20),
    );
    assert_eq!(run.code, Some(130), "stderr:\n{}", run.stderr);
    assert!(run.stdout.is_empty(), "{}", run.stdout);
    // Strictly NDJSON: no blank lines and no human detach summary.
    let objects = run
        .stderr
        .lines()
        .map(|line| {
            serde_json::from_str::<Value>(line)
                .unwrap_or_else(|err| panic!("stderr line is not JSON ({err}): {line:?}"))
        })
        .collect::<Vec<_>>();
    let error = objects.last().expect("final error object");
    assert_eq!(error["code"], Value::from("hpc_compose::interrupted"));
    assert_eq!(error["exit_code"], Value::from(130));
    let message = error["message"].as_str().expect("message");
    assert!(
        message.contains("interrupted during queue wait"),
        "{message}"
    );
    assert!(message.contains("hpc-compose cancel -f "), "{message}");
    assert!(message.contains("--job-id 12345"), "{message}");
}
#[test]
fn notebook_fails_fast_when_the_job_already_failed() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let local_image = root.join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "FAILED\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);
    let sbatch = write_notebook_fake_sbatch(root, false);

    let started = std::time::Instant::now();
    let output = run_cli(
        root,
        &notebook_submit_args(
            local_image.to_str().expect("path"),
            sbatch.to_str().expect("path"),
            squeue.to_str().expect("path"),
            sacct.to_str().expect("path"),
        ),
    );
    assert_failure(&output);
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "a FAILED job must not wait for the 60s readiness timeout"
    );
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("ended with scheduler state FAILED"),
        "{stderr}"
    );
}
#[test]
fn notebook_readiness_wait_aborts_when_the_running_job_crashes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let local_image = root.join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "FAILED\n").expect("sacct state");
    let real_squeue = write_fake_squeue(root, &squeue_state);
    // RUNNING for the queue-start wait, then gone from the queue so sacct
    // reports the crash while the readiness gate is polling the log.
    let counter = root.join("squeue.count");
    let squeue = root.join("squeue-crash");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{counter}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{counter}'
if (( count > 1 )); then
  printf 'NONE\n' > '{state}'
fi
exec '{real}' "$@"
"#,
            counter = counter.display(),
            state = squeue_state.display(),
            real = real_squeue.display(),
        ),
    );
    let sacct = write_fake_sacct(root, &sacct_state);
    let sbatch = write_notebook_fake_sbatch(root, false);

    let started = std::time::Instant::now();
    let output = run_cli(
        root,
        &notebook_submit_args(
            local_image.to_str().expect("path"),
            sbatch.to_str().expect("path"),
            squeue.to_str().expect("path"),
            sacct.to_str().expect("path"),
        ),
    );
    assert_failure(&output);
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "a crashed job must not wait for the 60s readiness timeout"
    );
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("ended with scheduler state FAILED"),
        "{stderr}"
    );
    assert!(stderr.contains("hpc-compose logs"), "{stderr}");
}
#[test]
fn notebook_marimo_and_rstudio_presets_and_reach_ssh_config_work_via_cli() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();

    // 1. `notebook --kind marimo` on container backend requires `--image` and mentions `--backend host`.
    let marimo_missing_image = run_cli(
        root,
        &["--offline", "notebook", "--kind", "marimo", "--dry-run"],
    );
    assert_failure(&marimo_missing_image);
    let err = stderr_text(&marimo_missing_image);
    assert!(
        err.contains("requires --image") && err.contains("--backend host"),
        "expected marimo image/host hint:\n{err}"
    );

    // 2. `notebook --kind marimo --backend host --dry-run` succeeds with default port 2718 and no container image.
    let marimo_script = root.join("marimo.sbatch");
    let marimo_host = run_cli(
        root,
        &[
            "--offline",
            "notebook",
            "--kind",
            "marimo",
            "--backend",
            "host",
            "--dry-run",
            "--script-out",
            marimo_script.to_str().expect("script"),
        ],
    );
    assert_success(&marimo_host);
    let marimo_body = fs::read_to_string(&marimo_script).expect("read marimo script");
    assert!(
        marimo_body.contains("marimo") && marimo_body.contains("--headless"),
        "{marimo_body}"
    );
    assert!(marimo_body.contains("2718"), "{marimo_body}");
    assert!(!marimo_body.contains("--container-image="), "{marimo_body}");

    // 3. `notebook --kind rstudio --dry-run` defaults to rocker/rstudio:latest, port 8787, auth-none=0, and TCP readiness.
    let rstudio_script = root.join("rstudio.sbatch");
    let rstudio = run_cli(
        root,
        &[
            "--offline",
            "notebook",
            "--kind",
            "rstudio",
            "--dry-run",
            "--script-out",
            rstudio_script.to_str().expect("script"),
        ],
    );
    assert_success(&rstudio);
    let rstudio_body = fs::read_to_string(&rstudio_script).expect("read rstudio script");
    assert!(rstudio_body.contains("rserver"), "{rstudio_body}");
    assert!(rstudio_body.contains("8787"), "{rstudio_body}");
    assert!(rstudio_body.contains("--auth-none=0"), "{rstudio_body}");
    assert!(rstudio_body.contains("wait_for_tcp"), "{rstudio_body}");
    assert!(rstudio_body.contains("PASSWORD="), "{rstudio_body}");

    // 4. `reach --ssh-config` emits a valid OpenSSH Host block with ProxyJump and LocalForward.
    let cache = safe_cache_dir();
    let compose = root.join("reach-ssh.yaml");
    fs::write(
        &compose,
        format!(
            concat!(
                "version: \"2\"\n",
                "name: reach-ssh-config\n",
                "slurm:\n",
                "  cache_dir: {}\n",
                "  time: \"00:10:00\"\n",
                "services:\n",
                "  api:\n",
                "    image: python:3.12\n",
                "    command: [\"true\"]\n",
                "    readiness:\n",
                "      type: tcp\n",
                "      port: 8000\n",
            ),
            cache.path().display()
        ),
    )
    .expect("compose");
    fs::create_dir_all(root.join(".hpc-compose")).expect("settings dir");
    fs::write(
        root.join(".hpc-compose/settings.toml"),
        "version = 1\n[defaults]\nlogin_host = \"alice@login.cluster\"\n",
    )
    .expect("settings");
    let plan = runtime_plan(&compose);
    let script = root.join("reach-ssh.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    let record = build_submission_record_with_backend_and_options(
        &compose,
        root,
        &script,
        &plan,
        "55556",
        SubmissionBackend::Slurm,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    let state_dir = root.join(".hpc-compose/55556");
    fs::create_dir_all(&state_dir).expect("state dir");
    fs::write(
        state_dir.join("state.json"),
        r#"{
  "state_schema_version": 1,
  "backend": "slurm",
  "job_status": "running",
  "services": [
    {
      "service_name": "api",
      "healthy": true,
      "nodelist": "gpu07"
    }
  ]
}"#,
    )
    .expect("state json");
    let fake_squeue = root.join("fake-squeue-reach");
    write_script(&fake_squeue, "#!/bin/sh\necho RUNNING\n");
    let fake_sacct = root.join("fake-sacct-reach");
    write_script(&fake_sacct, "#!/bin/sh\nexit 0\n");
    let ssh_cfg = run_cli(
        root,
        &[
            "reach",
            "api",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "55556",
            "--ssh-config",
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
        ],
    );
    assert_success(&ssh_cfg);
    let ssh_stdout = stdout_text(&ssh_cfg);
    assert!(ssh_stdout.contains("Host hpc-api-55556"), "{ssh_stdout}");
    assert!(ssh_stdout.contains("HostName gpu07"), "{ssh_stdout}");
    assert!(
        ssh_stdout.contains("ProxyJump alice@login.cluster"),
        "{ssh_stdout}"
    );
    assert!(
        ssh_stdout.contains("LocalForward 127.0.0.1:8000 127.0.0.1:8000"),
        "{ssh_stdout}"
    );
}
