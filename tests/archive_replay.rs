use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::support::{
    FakeSlurmCluster, assert_failure, assert_success, run_cli, run_cli_with_env, snapshot_tree,
    stdout_text, write_compose, write_script,
};

fn write_replay_record(root: &Path, snapshot: Option<String>) -> PathBuf {
    let records = root.join(".hpc-compose/jobs");
    let job_root = root.join(".hpc-compose/6001");
    fs::create_dir_all(&records).expect("records");
    fs::create_dir_all(&job_root).expect("runtime");
    let record = serde_json::json!({
        "schema_version": 3, "job_id": "6001", "submitted_at": 1_765_100_000,
        "compose_file": "/old/compose.yaml", "submit_dir": "/old",
        "script_path": "/old/job.sh", "cache_dir": "/old/cache",
        "batch_log": "/old/job.out", "service_logs": {"app": "/old/app.log"},
        "config_snapshot_yaml": snapshot
    });
    fs::write(records.join("6001.json"), record.to_string()).expect("record");
    job_root
}

fn replay_snapshot(cwd: &Path, root: &Path, command: &str) -> Value {
    let mut args = vec![
        command,
        "--archive-root",
        root.to_str().unwrap(),
        "--job-id",
        "6001",
        "--format",
        "json",
    ];
    if command == "status" {
        args.push("--verify");
    }
    let output = run_cli(cwd, &args);
    assert_success(&output);
    serde_json::from_slice(&output.stdout).expect("snapshot")
}

fn verification_status<'a>(snapshot: &'a Value, id: &str) -> &'a str {
    snapshot["verification"]["checks"]
        .as_array()
        .expect("checks")
        .iter()
        .find(|check| check["id"] == id)
        .expect("check")["status"]
        .as_str()
        .expect("status")
}

#[test]
fn archive_verification_rejects_external_state_attempts_and_artifact_manifest() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let cwd = tmp.path();
    let external = cwd.join("outside/attempts/0");
    fs::create_dir_all(&external).unwrap();
    let state = r#"{"job_status":"COMPLETED","attempt":0,"services":[]}"#;
    fs::write(external.join("state.json"), state).unwrap();
    for layout in ["state", "attempt-state", "attempts", "manifest"] {
        let root = cwd.join(layout);
        let job = write_replay_record(&root, None);
        match layout {
            "state" => symlink(external.join("state.json"), job.join("state.json")).unwrap(),
            "attempt-state" => {
                fs::create_dir_all(job.join("attempts/0")).unwrap();
                symlink(
                    external.join("state.json"),
                    job.join("attempts/0/state.json"),
                )
                .unwrap();
            }
            "attempts" => symlink(external.parent().unwrap(), job.join("attempts")).unwrap(),
            "manifest" => {
                fs::write(job.join("state.json"), state).unwrap();
                fs::create_dir_all(job.join("artifacts/payload")).unwrap();
                symlink(
                    external.join("state.json"),
                    job.join("artifacts/manifest.json"),
                )
                .unwrap();
            }
            _ => unreachable!(),
        }
        let before = snapshot_tree(&root);
        let snapshot = replay_snapshot(cwd, &root, "status");
        if layout == "manifest" {
            assert_eq!(
                verification_status(&snapshot, "artifacts-manifest"),
                "warning"
            );
        } else {
            assert_eq!(snapshot["scheduler"]["state"], "unknown", "{layout}");
            for id in ["state-json-health", "checkpoint-history"] {
                assert_ne!(
                    verification_status(&snapshot, id),
                    "passed",
                    "{layout} {id}"
                );
            }
        }
        assert_eq!(snapshot_tree(&root), before);
    }
}

#[test]
fn archive_observation_freezes_restart_windows_and_watchdog_at_latest_evidence() {
    const START: u64 = 1_765_100_000;
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path();
    let compose = cwd.join("input.yaml");
    fs::write(
        &compose,
        concat!(
            "services:\n  app:\n    image: alpine:3.20\n    command: ['true']\n",
            "slurm:\n  watchdog:\n    enabled: true\n    grace_period: 60s\n"
        ),
    )
    .unwrap();
    let spec = hpc_compose::spec::ComposeSpec::load(&compose).unwrap();
    let config = spec
        .effective_config(&cwd.join("cache"), &BTreeMap::new())
        .unwrap();
    let root = cwd.join("relocated");
    let job = write_replay_record(&root, Some(serde_norway::to_string(&config).unwrap()));
    let state = serde_json::json!({
        "job_status": "RUNNING", "job_started_at": START, "updated_at_unix": START + 40,
        "services": [
            {"service_name": "prep", "finished_at": START + 10},
            {"service_name": "app", "started_at": START, "window_seconds": 30,
             "restart_failure_timestamps": [START + 5, START + 35]}
        ]
    });
    fs::write(job.join("state.json"), state.to_string()).unwrap();
    fs::create_dir(job.join("logs")).unwrap();
    let log = fs::File::create(job.join("logs/app.log")).unwrap();
    std::io::Write::write_all(&mut &log, b"archived message\n").unwrap();
    log.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(START + 30))
        .unwrap();
    let before = snapshot_tree(&root);
    let status = replay_snapshot(cwd, &root, "status");
    let stats = replay_snapshot(cwd, &root, "stats");
    assert_eq!(status["freshness"]["observed_at_unix"], START + 40);
    assert_eq!(status["services"][0]["restart_failures_in_window"], 1);
    assert_eq!(status["services"][0]["updated_age_seconds"], 10);
    assert_eq!(status["services"][0]["duration_seconds"], 40);
    assert_eq!(
        status["watchdog"]["message"],
        "watchdog grace period active (40/60s)"
    );
    assert_eq!(status["watchdog"], stats["watchdog"]);
    for (since, included) in [("11s", true), ("9s", false)] {
        let output = run_cli(
            cwd,
            &[
                "logs",
                "--archive-root",
                root.to_str().unwrap(),
                "--since",
                since,
            ],
        );
        assert_success(&output);
        assert_eq!(stdout_text(&output).contains("archived message"), included);
    }
    assert_eq!(status, replay_snapshot(cwd, &root, "status"));
    assert_eq!(snapshot_tree(&root), before);
}

#[test]
fn archive_observation_uses_contained_sampler_tail_until_job_finishes() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path();
    let root = cwd.join("relocated");
    let job = write_replay_record(&root, None);
    let metrics = job.join("metrics");
    fs::create_dir(&metrics).unwrap();
    fs::write(
        metrics.join("coverage.jsonl"),
        "{\"ts\":1765100045}\n{\"ts\":",
    )
    .unwrap();
    fs::write(
        cwd.join("later.jsonl"),
        "{\"sampled_at\":\"2026-01-01T00:00:00Z\"}\n",
    )
    .unwrap();
    symlink(cwd.join("later.jsonl"), metrics.join("gpu.jsonl")).unwrap();
    let observed =
        || replay_snapshot(cwd, &root, "status")["freshness"]["observed_at_unix"].clone();
    assert_eq!(observed(), 1_765_100_045);
    fs::write(
        job.join("events.jsonl"),
        "{\"seq\":1,\"ts_unix\":1765100040,\"attempt\":0,\"kind\":\"job.finished\"}\n",
    )
    .unwrap();
    assert_eq!(observed(), 1_765_100_040);
}

#[test]
fn archive_observation_tracks_past_restarts_without_advancing_to_the_backoff_deadline() {
    const START: u64 = 1_765_100_000;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("archive");
    let job = write_replay_record(&root, None);
    let mut state = serde_json::json!({
        "job_status": "RUNNING", "updated_at_unix": START + 5,
        "services": [{"service_name": "app", "started_at": START, "backoff_until_unix": START + 400}]
    });
    for (field, value, expected) in [
        (
            "first_failure_at",
            serde_json::json!(START + 10),
            START + 10,
        ),
        (
            "last_restarted_at",
            serde_json::json!(START + 20),
            START + 20,
        ),
        ("last_started_at", serde_json::json!(START + 30), START + 30),
        (
            "restart_failure_timestamps",
            serde_json::json!([START + 10, START + 40]),
            START + 40,
        ),
    ] {
        state["services"][0][field] = value;
        fs::write(job.join("state.json"), state.to_string()).unwrap();
        let status = replay_snapshot(tmp.path(), &root, "status");
        assert_eq!(status["freshness"]["observed_at_unix"], expected, "{field}");
    }
}

#[test]
fn diagnosis_preserves_first_failure_through_successful_retry_across_commands() {
    use hpc_compose::job::{
        SchedulerOptions, build_job_diff_report_with_archive_mode,
        build_job_matrix_report_with_archive_mode, load_submission_record_from_archive_root,
    };

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("archive");
    let job = write_replay_record(&root, None);
    let path = root.join(".hpc-compose/jobs/6001.json");
    let mut record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    record["service_logs"] = serde_json::json!({"alpha":"/old/alpha.log","zeta":"/old/zeta.log"});
    fs::write(&path, record.to_string()).unwrap();
    let state = serde_json::json!({
        "job_status": "COMPLETED", "job_exit_code": 0, "job_finished_at": 200,
        "services": [
            {"service_name":"alpha", "first_failure_exit_code":13, "first_failure_at":150, "last_exit_code":0, "completed_successfully":true},
            {"service_name":"zeta", "first_failure_exit_code":17, "first_failure_at":125, "first_failure_node":"n7", "first_failure_rank":"2", "last_exit_code":0, "completed_successfully":true, "restart_count":1}
        ]
    });
    fs::write(job.join("state.json"), state.to_string()).unwrap();
    let status = replay_snapshot(tmp.path(), &root, "status");
    let stats = replay_snapshot(tmp.path(), &root, "stats");
    let expected =
        serde_json::json!({"service":"zeta","exit_code":17,"at_unix":125,"node":"n7","rank":"2"});
    assert_eq!(status["attention"]["level"], "completed");
    assert_eq!(status["attention"]["first_failure"], expected);
    assert_eq!(stats["first_failure"], expected);
    let left = load_submission_record_from_archive_root(&root, Some("6001")).unwrap();
    let mut right = left.clone();
    right.job_id = "6002".into();
    let options = SchedulerOptions::default();
    let diff = build_job_diff_report_with_archive_mode(&left, &right, &options, true);
    assert_eq!(
        serde_json::to_value(diff.left.first_failure).unwrap(),
        expected
    );
    assert!(diff.right.first_failure.is_none());
    let matrix = build_job_matrix_report_with_archive_mode(&[left, right], &options, true);
    for (field, value) in [
        ("first_failure.service", "zeta"),
        ("first_failure.exit_code", "17"),
    ] {
        let row = matrix
            .rows
            .iter()
            .find(|row| row.path == field)
            .expect("outcome row");
        assert_eq!(row.values, [Some(value.to_owned()), None]);
    }
}

#[test]
fn diagnosis_recommends_the_earliest_still_failed_service() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("archive");
    let job = write_replay_record(&root, None);
    let path = root.join(".hpc-compose/jobs/6001.json");
    let mut record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    record["service_logs"] = serde_json::json!({
        "alpha":"/old/alpha.log", "recovered":"/old/recovered.log", "zeta":"/old/zeta.log"
    });
    fs::write(&path, record.to_string()).unwrap();
    for (retry_failed_at, zeta_finished, first) in [(180, 155, "zeta"), (80, 120, "recovered")] {
        let state = serde_json::json!({
            "job_status": "FAILED", "job_exit_code": 127, "job_finished_at": 200,
            "services": [
                {"service_name":"alpha", "first_failure_exit_code":137, "first_failure_at":140, "last_exit_code":137, "finished_at":140},
                {"service_name":"recovered", "first_failure_exit_code":139, "first_failure_at":retry_failed_at, "last_exit_code":0, "completed_successfully":true, "finished_at":190},
                {"service_name":"zeta", "first_failure_exit_code":127, "first_failure_at":100, "last_exit_code":127, "finished_at":zeta_finished}
            ]
        });
        fs::write(job.join("state.json"), state.to_string()).unwrap();
        let debug = replay_snapshot(tmp.path(), &root, "debug");
        assert_eq!(
            debug["status"]["attention"]["first_failure"]["service"],
            first
        );
        assert_eq!(
            debug["status"]["attention"]["headline"],
            "service 'zeta' failed"
        );
        assert_eq!(debug["summary"]["failed_service"], "zeta");
        assert_eq!(debug["summary"]["exit_code"], 127);
        let next = debug["summary"]["next_command"].as_str().unwrap();
        assert!(
            next.starts_with("hpc-compose logs --archive-root "),
            "{next}"
        );
        assert!(next.contains("--job-id 6001 --service zeta"), "{next}");
        let text = run_cli(
            tmp.path(),
            &[
                "status",
                "--archive-root",
                root.to_str().unwrap(),
                "--job-id",
                "6001",
                "--format",
                "text",
            ],
        );
        assert_success(&text);
        let message = stdout_text(&text);
        assert!(
            message.contains("service command was not found (exit 127)"),
            "{message}"
        );
        assert!(message.contains("--service zeta"), "{message}");
    }
}

#[test]
fn debug_archive_guidance_stays_offline_when_a_live_job_would_be_resubmitted_or_missing() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("my archive");
    let job = write_replay_record(&root, None);
    fs::write(
        job.join("state.json"),
        r#"{"job_status":"NODE_FAIL","services":[]}"#,
    )
    .unwrap();
    let snapshot = replay_snapshot(tmp.path(), &root, "debug");
    let next = snapshot["summary"]["next_command"].as_str().unwrap();
    assert!(
        next.starts_with("hpc-compose events --archive-root '"),
        "{next}"
    );
    assert!(next.ends_with("my archive' --job-id 6001"), "{next}");
    assert!(
        !snapshot["summary"]["fix"]
            .as_str()
            .unwrap()
            .contains("hpc-compose up")
    );
    let absent = replay_snapshot(tmp.path(), &tmp.path().join("absent"), "debug");
    let next = absent["summary"]["next_command"].as_str().unwrap();
    assert!(
        next.starts_with("hpc-compose status --archive-root "),
        "{next}"
    );
    assert!(
        !absent["recommendation"]
            .as_str()
            .unwrap()
            .contains("hpc-compose up")
    );
}

struct MovedArchiveFixture {
    _tmpdir: tempfile::TempDir,
    archive_root: PathBuf,
    unrelated_cwd: PathBuf,
    shim_log: PathBuf,
    squeue_shim: PathBuf,
    sacct_shim: PathBuf,
    sstat_shim: PathBuf,
}

impl MovedArchiveFixture {
    fn build() -> Self {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let moved_archive = tmpdir.path().join("moved-icpe-archive");
        let dot_dir = moved_archive.join(".hpc-compose");
        let jobs_dir = dot_dir.join("jobs");
        fs::create_dir_all(&jobs_dir).expect("create jobs dir");

        // Nonexistent original cluster paths baked into submission records to prove
        // --archive-root rebases everything strictly under `moved_archive`.
        let orig_cluster_root = "/cluster/scratch/anon-researcher/icpe27-study";

        // Sentinel scheduler shims: --archive-root must NEVER invoke live scheduler
        // tools or probe host PIDs.
        let shim_log = tmpdir.path().join("scheduler-shim.invoked");
        let bin_dir = tmpdir.path().join("shims");
        fs::create_dir_all(&bin_dir).expect("bin dir");
        let shim_body = format!(
            "#!/usr/bin/env bash\necho \"$0 $*\" >> '{}'\nexit 99\n",
            shim_log.display()
        );
        let squeue_shim = bin_dir.join("squeue");
        let sacct_shim = bin_dir.join("sacct");
        let sstat_shim = bin_dir.join("sstat");
        write_script(&squeue_shim, &shim_body);
        write_script(&sacct_shim, &shim_body);
        write_script(&sstat_shim, &shim_body);

        // --- Run 5001: healthy single-attempt run with full coverage --------------
        let job1_root = dot_dir.join("5001");
        fs::create_dir_all(job1_root.join("logs")).expect("job1 logs");
        fs::create_dir_all(job1_root.join("metrics")).expect("job1 metrics");
        fs::write(
            jobs_dir.join("5001.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 3,
                "backend": "slurm",
                "kind": "main",
                "job_id": "5001",
                "submitted_at": 1_796_637_600u64,
                "compose_file": format!("{orig_cluster_root}/compose.yaml"),
                "submit_dir": orig_cluster_root,
                "script_path": format!("{orig_cluster_root}/hpc-compose.sbatch"),
                "cache_dir": "/cluster/shared/cache",
                "batch_log": format!("{orig_cluster_root}/slurm-5001.out"),
                "batch_log_managed": false,
                "service_logs": {
                    "vllm": format!("{orig_cluster_root}/.hpc-compose/5001/logs/vllm.log"),
                    "eval": format!("{orig_cluster_root}/.hpc-compose/5001/logs/eval.log")
                },
                "config_snapshot_yaml": "name: icpe-llm\nslurm:\n  mem: 64G\n  gpus: 1\n  metrics:\n    interval_seconds: 5\nservices:\n  vllm:\n    image: vllm/vllm-openai:v0.6.3\n  eval:\n    image: python:3.11-slim\n"
            }))
            .expect("serialize 5001 record"),
        )
        .expect("write 5001.json");
        fs::write(
            job1_root.join("logs/vllm.log"),
            "vllm 5001 ready on port 8000\n",
        )
        .expect("write 5001 vllm log");
        fs::write(job1_root.join("logs/eval.log"), "eval 5001 score=0.81\n")
            .expect("write 5001 eval log");
        fs::write(
            job1_root.join("host.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 1,
                "captured_at_unix": 1_796_637_610u64,
                "kernel": "6.8.0-49-generic",
                "arch": "x86_64",
                "slurm_version": "slurm 23.11.4",
                "runtime_backend": "pyxis",
                "runtime_version": "enroot 3.5.0",
                "node_count": 2,
                "nodelist": "node-01,node-02",
                "primary_node": "node-01",
                "gpus": [
                    {
                        "index": 0,
                        "name": "NVIDIA H100 80GB HBM3",
                        "memory_total_mib": 81559,
                        "driver_version": "550.90.07"
                    }
                ]
            }))
            .expect("serialize 5001 host.json"),
        )
        .expect("write 5001 host.json");
        fs::write(
            job1_root.join("state.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 3,
                "job_id": "5001",
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "attempt": 0,
                "is_resume": false,
                "updated_at": 1_796_637_640u64,
                "services": [
                    {
                        "service_name": "vllm",
                        "pid": null,
                        "step_name": "vllm",
                        "log_path": format!("{orig_cluster_root}/.hpc-compose/5001/logs/vllm.log"),
                        "healthy": true,
                        "completed_successfully": true,
                        "started_at": 1_796_637_610u64,
                        "ready_at": 1_796_637_618u64,
                        "finished_at": 1_796_637_640u64,
                        "stop_reason": "completed_trigger",
                        "last_exit_code": 0,
                        "nodelist": "node-01"
                    },
                    {
                        "service_name": "eval",
                        "pid": null,
                        "step_name": "eval",
                        "log_path": format!("{orig_cluster_root}/.hpc-compose/5001/logs/eval.log"),
                        "healthy": true,
                        "completed_successfully": true,
                        "started_at": 1_796_637_618u64,
                        "ready_at": 1_796_637_618u64,
                        "finished_at": 1_796_637_639u64,
                        "stop_reason": null,
                        "last_exit_code": 0,
                        "nodelist": "node-01"
                    }
                ]
            }))
            .expect("serialize 5001 state.json"),
        )
        .expect("write 5001 state.json");
        fs::write(
            job1_root.join("metrics/meta.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 1,
                "job_id": "5001",
                "interval_seconds": 5,
                "started_at": 1_796_637_610u64,
                "stopped_at": 1_796_637_640u64,
                "collectors": [
                    {
                        "name": "gpu",
                        "enabled": true,
                        "available": true,
                        "coverage": {
                            "scope": "allocation",
                            "expected_nodes": 2,
                            "observed_nodes": 2,
                            "degraded": false,
                            "degraded_ticks": 0
                        }
                    },
                    {
                        "name": "cpu",
                        "enabled": true,
                        "available": true,
                        "coverage": {
                            "scope": "allocation",
                            "expected_nodes": 2,
                            "observed_nodes": 2,
                            "degraded": false,
                            "degraded_ticks": 0
                        }
                    }
                ]
            }))
            .expect("serialize 5001 meta.json"),
        )
        .expect("write 5001 meta.json");
        fs::write(
            job1_root.join("metrics/gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-12-07T10:00:15Z\",\"node\":\"node-01\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"name\":\"NVIDIA H100 80GB HBM3\",\"utilization_gpu\":\"80\",\"utilization_memory\":\"50\",\"memory_used_mib\":\"42000\",\"memory_total_mib\":\"81559\"}\n",
                "{\"sampled_at\":\"2026-12-07T10:00:25Z\",\"node\":\"node-01\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"name\":\"NVIDIA H100 80GB HBM3\",\"utilization_gpu\":\"80\",\"utilization_memory\":\"50\",\"memory_used_mib\":\"44000\",\"memory_total_mib\":\"81559\"}\n",
                "{\"sampled_at\":\"2026-12-07T10:00:35Z\",\"node\":\"node-01\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"name\":\"NVIDIA H100 80GB HBM3\",\"utilization_gpu\":\"80\",\"utilization_memory\":\"50\",\"memory_used_mib\":\"43000\",\"memory_total_mib\":\"81559\"}\n"
            ),
        )
        .expect("write 5001 gpu.jsonl");
        fs::write(
            job1_root.join("metrics/cpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-12-07T10:00:15Z\",\"node\":\"node-01\",\"cpu_util_pct\":45.0,\"core_count\":32,\"loadavg_1m\":4.0}\n",
                "{\"sampled_at\":\"2026-12-07T10:00:25Z\",\"node\":\"node-01\",\"cpu_util_pct\":55.0,\"core_count\":32,\"loadavg_1m\":5.0}\n",
                "{\"sampled_at\":\"2026-12-07T10:00:35Z\",\"node\":\"node-01\",\"cpu_util_pct\":50.0,\"core_count\":32,\"loadavg_1m\":4.5}\n"
            ),
        )
        .expect("write 5001 cpu.jsonl");
        fs::write(
            job1_root.join("metrics/coverage.jsonl"),
            concat!(
                "{\"ts\":1796637615,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
                "{\"ts\":1796637625,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
                "{\"ts\":1796637635,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n"
            ),
        )
        .expect("write 5001 coverage.jsonl");

        // --- Run 5002: resumed 2-attempt run + broken/escaping symlinks + transient degradation --
        let job2_root = dot_dir.join("5002");
        let attempt0 = job2_root.join("attempts/0");
        let attempt1 = job2_root.join("attempts/1");
        fs::create_dir_all(attempt0.join("logs")).expect("attempt0 logs");
        fs::create_dir_all(attempt1.join("logs")).expect("attempt1 logs");
        fs::create_dir_all(attempt1.join("metrics")).expect("attempt1 metrics");
        symlink(
            format!("{orig_cluster_root}/.hpc-compose/5002/attempts/1/state.json"),
            job2_root.join("state.json"),
        )
        .expect("broken state symlink");
        let outside_host = tmpdir.path().join("outside-secret-host.json");
        fs::write(
            &outside_host,
            r#"{"schema_version":1,"kernel":"LEAKED-OUTSIDE-KERNEL","slurm_version":"LEAKED"}"#,
        )
        .expect("write outside host.json");
        symlink(&outside_host, job2_root.join("host.json")).expect("escaping host symlink");
        symlink(
            format!("{orig_cluster_root}/.hpc-compose/5002/attempts/1/metrics"),
            job2_root.join("metrics"),
        )
        .expect("broken metrics symlink");
        symlink(
            format!("{orig_cluster_root}/.hpc-compose/5002/attempts/1/logs"),
            job2_root.join("logs"),
        )
        .expect("broken logs symlink");

        fs::write(
            jobs_dir.join("5002.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 3,
                "backend": "slurm",
                "kind": "main",
                "job_id": "5002",
                "submitted_at": 1_796_637_600u64,
                "compose_file": format!("{orig_cluster_root}/compose.yaml"),
                "submit_dir": orig_cluster_root,
                "script_path": format!("{orig_cluster_root}/hpc-compose.sbatch"),
                "cache_dir": "/cluster/shared/cache",
                "batch_log": format!("{orig_cluster_root}/slurm-5002.out"),
                "batch_log_managed": false,
                "service_logs": {
                    "vllm": format!("{orig_cluster_root}/.hpc-compose/5002/logs/vllm.log"),
                    "eval": format!("{orig_cluster_root}/.hpc-compose/5002/logs/eval.log")
                },
                "config_snapshot_yaml": "name: icpe-llm\nslurm:\n  mem: 128G\n  gpus: 2\n  metrics:\n    interval_seconds: 1\nservices:\n  vllm:\n    image: vllm/vllm-openai:v0.6.3\n  eval:\n    image: python:3.11-slim\n"
            }))
            .expect("serialize 5002 record"),
        )
        .expect("write 5002.json");
        fs::write(
            attempt0.join("logs/vllm.log"),
            "vllm 5002 attempt 0 preempted\n",
        )
        .expect("write attempt0 log");
        fs::write(
            attempt1.join("logs/vllm.log"),
            "vllm 5002 attempt 1 resumed and ready\n",
        )
        .expect("write attempt1 vllm log");
        fs::write(
            attempt1.join("logs/eval.log"),
            "eval 5002 attempt 1 score=0.83\n",
        )
        .expect("write attempt1 eval log");
        fs::write(
            attempt1.join("host.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 1,
                "captured_at_unix": 1_796_637_615u64,
                "kernel": "6.8.0-49-generic",
                "arch": "x86_64",
                "slurm_version": "slurm 23.11.4",
                "runtime_backend": "pyxis",
                "runtime_version": "enroot 3.5.0",
                "node_count": 2,
                "nodelist": "node-01,node-02",
                "primary_node": "node-01",
                "gpus": [
                    {
                        "index": 0,
                        "name": "NVIDIA H100 80GB HBM3",
                        "memory_total_mib": 81559,
                        "driver_version": "550.90.07"
                    }
                ]
            }))
            .expect("serialize 5002 host.json"),
        )
        .expect("write attempt1 host.json");
        fs::write(
            attempt1.join("state.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 3,
                "job_id": "5002",
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "attempt": 1,
                "is_resume": true,
                "updated_at": 1_796_637_665u64,
                "services": [
                    {
                        "service_name": "vllm",
                        "pid": null,
                        "step_name": "vllm",
                        "log_path": format!("{orig_cluster_root}/.hpc-compose/5002/logs/vllm.log"),
                        "healthy": true,
                        "completed_successfully": true,
                        "started_at": 1_796_637_615u64,
                        "ready_at": 1_796_637_625u64,
                        "finished_at": 1_796_637_665u64,
                        "stop_reason": "completed_trigger",
                        "last_exit_code": 0,
                        "nodelist": "node-01"
                    }
                ]
            }))
            .expect("serialize 5002 state.json"),
        )
        .expect("write attempt1 state.json");
        fs::write(
            attempt1.join("metrics/meta.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 1,
                "job_id": "5002",
                "interval_seconds": 10,
                "started_at": 1_796_637_615u64,
                "stopped_at": 1_796_637_665u64,
                "collectors": [
                    {
                        "name": "gpu",
                        "enabled": true,
                        "available": true,
                        "coverage": {
                            "scope": "allocation",
                            "expected_nodes": 2,
                            "observed_nodes": 2,
                            "degraded": true,
                            "degraded_ticks": 1,
                            "reason": "transient srun fanout timeout on node-02"
                        }
                    }
                ]
            }))
            .expect("serialize 5002 meta.json"),
        )
        .expect("write attempt1 meta.json");
        fs::write(
            attempt1.join("metrics/gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-12-07T10:00:25Z\",\"node\":\"node-01\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"name\":\"NVIDIA H100 80GB HBM3\",\"utilization_gpu\":\"2\",\"utilization_memory\":\"10\",\"memory_used_mib\":\"50000\",\"memory_total_mib\":\"81559\"}\n",
                "{\"sampled_at\":\"2026-12-07T10:00:35Z\",\"node\":\"node-01\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"name\":\"NVIDIA H100 80GB HBM3\",\"utilization_gpu\":\"50\",\"utilization_memory\":\"40\",\"memory_used_mib\":\"62000\",\"memory_total_mib\":\"81559\"}\n",
                "{\"sampled_at\":\"2026-12-07T10:00:45Z\",\"node\":\"node-01\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"name\":\"NVIDIA H100 80GB HBM3\",\"utilization_gpu\":\"50\",\"utilization_memory\":\"40\",\"memory_used_mib\":\"61000\",\"memory_total_mib\":\"81559\"}\n"
            ),
        )
        .expect("write attempt1 gpu.jsonl");
        fs::write(
            attempt1.join("metrics/coverage.jsonl"),
            concat!(
                "{\"ts\":1796637625,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
                "{\"ts\":1796637635,\"collector\":\"gpu\",\"scope\":\"batch_node\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true,\"reason\":\"transient srun fanout timeout on node-02\"}\n",
                "{\"ts\":1796637645,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n"
            ),
        )
        .expect("write attempt1 coverage.jsonl");

        let unrelated_cwd = tmpdir.path().join("reviewer-cwd");
        fs::create_dir_all(&unrelated_cwd).expect("reviewer cwd");

        Self {
            _tmpdir: tmpdir,
            archive_root: moved_archive,
            unrelated_cwd,
            shim_log,
            squeue_shim,
            sacct_shim,
            sstat_shim,
        }
    }

    fn archive_arg(&self) -> &str {
        self.archive_root.to_str().expect("archive path")
    }

    fn squeue_arg(&self) -> &str {
        self.squeue_shim.to_str().expect("squeue shim")
    }

    fn sacct_arg(&self) -> &str {
        self.sacct_shim.to_str().expect("sacct shim")
    }

    fn sstat_arg(&self) -> &str {
        self.sstat_shim.to_str().expect("sstat shim")
    }

    fn assert_untouched(&self, before_tree: &BTreeMap<PathBuf, Vec<u8>>) {
        assert!(
            !self.shim_log.exists(),
            "--archive-root must never invoke scheduler shims"
        );
        assert_eq!(
            before_tree,
            &snapshot_tree(&self.archive_root),
            "--archive-root must never mutate any file inside the archive"
        );
    }
}

#[test]
fn archive_replay_rebases_resumed_job_and_blocks_escaping_symlinks_for_status_and_logs() {
    let fixture = MovedArchiveFixture::build();
    let before_tree = snapshot_tree(&fixture.archive_root);

    let status_out = run_cli(
        &fixture.unrelated_cwd,
        &[
            "status",
            "--array",
            "--verify",
            "--archive-root",
            fixture.archive_arg(),
            "--job-id",
            "5002",
            "--squeue-bin",
            fixture.squeue_arg(),
            "--sacct-bin",
            fixture.sacct_arg(),
            "--format",
            "json",
        ],
    );
    assert_success(&status_out);
    let status_json: Value = serde_json::from_str(&stdout_text(&status_out)).expect("status json");
    assert_eq!(status_json["scheduler"]["state"], "COMPLETED");
    assert_eq!(status_json["attempt"], 1);
    assert_eq!(status_json["is_resume"], true);
    assert_eq!(
        verification_status(&status_json, "state-json-health"),
        "passed"
    );
    let vllm_status = status_json["services"]
        .as_array()
        .expect("services")
        .iter()
        .find(|s| s["service_name"] == "vllm")
        .expect("vllm service status");
    assert_eq!(vllm_status["ready_at"], 1_796_637_625);
    assert_eq!(vllm_status["stop_reason"], "completed_trigger");

    let logs_5002 = run_cli(
        &fixture.unrelated_cwd,
        &[
            "logs",
            "--archive-root",
            fixture.archive_arg(),
            "--job-id",
            "5002",
            "--service",
            "vllm",
        ],
    );
    assert_success(&logs_5002);
    let logs_text = stdout_text(&logs_5002);
    assert!(
        logs_text.contains("vllm 5002 attempt 1 resumed and ready"),
        "{logs_text}"
    );
    assert!(
        !logs_text.contains("attempt 0 preempted"),
        "logs should resolve latest attempt 1, not attempt 0: {logs_text}"
    );

    fixture.assert_untouched(&before_tree);
}

#[test]
fn archive_replay_reports_transient_coverage_degradation_and_host_facts_in_stats() {
    let fixture = MovedArchiveFixture::build();
    let before_tree = snapshot_tree(&fixture.archive_root);

    let stats_5002 = run_cli(
        &fixture.unrelated_cwd,
        &[
            "stats",
            "--summary",
            "--archive-root",
            fixture.archive_arg(),
            "--job-id",
            "5002",
            "--squeue-bin",
            fixture.squeue_arg(),
            "--sacct-bin",
            fixture.sacct_arg(),
            "--sstat-bin",
            fixture.sstat_arg(),
            "--format",
            "json",
        ],
    );
    assert_success(&stats_5002);
    let stats_json: Value = serde_json::from_str(&stdout_text(&stats_5002)).expect("stats json");
    assert_eq!(stats_json["host_facts"]["kernel"], "6.8.0-49-generic");
    assert_eq!(stats_json["host_facts"]["slurm_version"], "slurm 23.11.4");
    assert_eq!(
        stats_json["host_facts"]["gpus"][0]["name"],
        "NVIDIA H100 80GB HBM3"
    );
    assert_eq!(stats_json["summary"]["queue_wait_seconds"], 15);
    assert_eq!(stats_json["summary"]["time_to_ready_seconds"], 10);
    assert_eq!(stats_json["summary"]["wall_seconds"], 50);
    assert_eq!(stats_json["summary"]["peak_gpu_memory_mib"], 62000);
    assert!(
        stats_json["summary"]["observed_seconds"]
            .as_f64()
            .is_some_and(|v| v > 0.0),
        "expected observed_seconds > 0: {stats_json}"
    );
    assert!(
        stats_json["summary"]["uncovered_seconds"]
            .as_f64()
            .is_some_and(|v| v > 0.0),
        "expected uncovered_seconds > 0 for partial coverage + gaps: {stats_json}"
    );
    assert!(
        stats_json["summary"]["idle_gpu_seconds"]
            .as_f64()
            .is_some_and(|v| v > 0.0),
        "expected idle_gpu_seconds > 0 from 2% utilization tick: {stats_json}"
    );
    let gpu_collector = stats_json["sampler"]["collectors"]
        .as_array()
        .expect("collectors")
        .iter()
        .find(|c| c["name"] == "gpu")
        .expect("gpu collector");
    assert_eq!(gpu_collector["coverage"]["degraded"], true);
    assert_eq!(gpu_collector["coverage"]["degraded_ticks"], 1);
    assert_eq!(
        gpu_collector["coverage"]["reason"],
        "transient srun fanout timeout on node-02"
    );

    fixture.assert_untouched(&before_tree);
}

#[test]
fn archive_replay_computes_pairwise_and_matrix_csv_diffs_read_only() {
    let fixture = MovedArchiveFixture::build();
    let before_tree = snapshot_tree(&fixture.archive_root);

    let diff_pair = run_cli(
        &fixture.unrelated_cwd,
        &[
            "diff",
            "5001",
            "5002",
            "--archive-root",
            fixture.archive_arg(),
            "--squeue-bin",
            fixture.squeue_arg(),
            "--sacct-bin",
            fixture.sacct_arg(),
        ],
    );
    assert_success(&diff_pair);
    let pair_text = stdout_text(&diff_pair);
    assert!(pair_text.contains("5001 -> 5002"), "{pair_text}");
    assert!(
        pair_text.contains("64G") && pair_text.contains("128G"),
        "expected config memory diff in pairwise diff: {pair_text}"
    );

    let diff_csv = run_cli(
        &fixture.unrelated_cwd,
        &[
            "--offline",
            "diff",
            "--jobs",
            "5001,5002",
            "--archive-root",
            fixture.archive_arg(),
            "--squeue-bin",
            fixture.squeue_arg(),
            "--sacct-bin",
            fixture.sacct_arg(),
            "--format",
            "csv",
        ],
    );
    assert_success(&diff_csv);
    let csv = stdout_text(&diff_csv);
    assert!(
        csv.contains("\"metrics\",\"queue_wait_s\",\"10\",\"15\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"time_to_ready_s\",\"8\",\"10\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"wall_s\",\"30\",\"50\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"gpu_mem_peak_mib\",\"44000\",\"62000\""),
        "{csv}"
    );
    assert!(csv.contains("\"metrics\",\"gpu_util_mean_pct\","), "{csv}");
    assert!(csv.contains("\"metrics\",\"idle_gpu_s\","), "{csv}");
    assert!(csv.contains("\"metrics\",\"observed_s\","), "{csv}");
    assert!(csv.contains("\"metrics\",\"uncovered_s\","), "{csv}");

    fixture.assert_untouched(&before_tree);
}

#[test]
fn archive_replay_rejects_mutating_commands_without_touching_archive_or_schedulers() {
    let fixture = MovedArchiveFixture::build();
    let before_tree = snapshot_tree(&fixture.archive_root);

    for subcmd in ["clean", "down", "cancel"] {
        let mutating = run_cli(
            &fixture.unrelated_cwd,
            &[subcmd, "--archive-root", fixture.archive_arg()],
        );
        assert_failure(&mutating);
    }

    fixture.assert_untouched(&before_tree);
}

#[test]
fn jobs_export_produces_publish_safe_replayable_bundle_with_checksums_rocrate_and_zero_leaks() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let project = tmpdir.path().join("project");
    let dot_dir = project.join(".hpc-compose");
    let jobs_dir = dot_dir.join("jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");

    let compose_path = project.join("compose.yaml");
    fs::write(
        &compose_path,
        "services:\n  vllm:\n    image: vllm/vllm-openai:v0.6.3\n",
    )
    .expect("compose");
    // Sensitive .env that must NEVER enter the exported bundle.
    fs::write(
        project.join(".env"),
        "TOP_SECRET_ENV=env-secret-value-999\n",
    )
    .expect(".env");

    // External secret target for an escaping symlink inside artifacts/payload.
    let outside_secret = tmpdir.path().join("outside-secret.txt");
    fs::write(&outside_secret, "OUTSIDE_SYMLINK_SECRET").expect("outside secret");

    for (idx, job_id) in ["8101", "8102"].iter().enumerate() {
        let job_root = dot_dir.join(job_id);
        fs::create_dir_all(job_root.join("metrics/diagnostics/nodes/hkn0101"))
            .expect("diagnostics dir");
        fs::create_dir_all(job_root.join("control")).expect("control dir");
        fs::create_dir_all(job_root.join("logs")).expect("logs dir");
        fs::create_dir_all(job_root.join("artifacts/payload")).expect("artifacts payload");

        let sbatch_path = jobs_dir.join(format!("{job_id}.sbatch"));
        let sbatch_body = format!(
            concat!(
                "#!/bin/bash\n",
                "#SBATCH --account=hk-project-secret\n",
                "#SBATCH --partition=accelerated-h100\n",
                "#SBATCH --qos=super-qos\n",
                "#SBATCH --mail-user=researcher@cluster.edu\n",
                "export HF_TOKEN=hf_1234567890abcdefghij123456\n",
                "WORKDIR=/pfs/work7/workspace/scratch/ab1234-study/run-{job_id}\n",
                "echo running on hkn0101\n"
            ),
            job_id = job_id
        );
        fs::write(&sbatch_path, &sbatch_body).expect("write sbatch");

        fs::write(
            jobs_dir.join(format!("{job_id}.json")),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 3,
                "backend": "slurm",
                "kind": "main",
                "job_id": job_id,
                "submitted_at": 1_796_637_600u64 + (idx as u64) * 100,
                "compose_file": compose_path,
                "submit_dir": project,
                "script_path": sbatch_path,
                "archived_script_path": sbatch_path,
                "cache_dir": "/pfs/work7/workspace/scratch/ab1234-study/cache",
                "batch_log": job_root.join(format!("logs/hpc-compose-{job_id}.out")),
                "batch_log_managed": false,
                "service_logs": {
                    "vllm": job_root.join("logs/vllm.log")
                },
                "artifact_export_dir": "/pfs/work7/workspace/scratch/ab1234-study/exports",
                "config_snapshot_yaml": concat!(
                    "name: llm-bench\n",
                    "slurm:\n",
                    "  account: hk-project-secret\n",
                    "  partition: accelerated-h100\n",
                    "  qos: super-qos\n",
                    "  cache_dir: /pfs/work7/workspace/scratch/ab1234-study/cache\n",
                    "  gpus: 1\n",
                    "services:\n",
                    "  vllm:\n",
                    "    image: vllm/vllm-openai:v0.6.3\n",
                    "    volumes:\n",
                    "      - /pfs/work7/workspace/scratch/ab1234-study/models:/models:ro\n"
                )
            }))
            .expect("serialize record"),
        )
        .expect("write record");

        fs::write(
            job_root.join("host.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 1,
                "captured_at_unix": 1_796_637_610u64,
                "nodelist": "hkn[0101-0102]",
                "node_count": 2,
                "primary_node": "hkn0101",
                "kernel": "Linux 6.8.0",
                "arch": "x86_64",
                "slurm_version": "slurm 24.05.3",
                "runtime_backend": "pyxis",
                "runtime_version": "enroot 3.5.0",
                "gpus": [{"vendor": "nvidia", "name": "NVIDIA H100 80GB HBM3", "driver_version": "550.90.07", "memory_total_mib": 81559}]
            }))
            .expect("host json"),
        )
        .expect("write host.json");

        fs::write(
            job_root.join("state.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "backend": "slurm",
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "supervisor_pid": 98765,
                "services": [{
                    "service_name": "vllm",
                    "log_path": job_root.join("logs/vllm.log"),
                    "started_at": 1_796_637_610u64,
                    "ready_at": 1_796_637_615u64,
                    "finished_at": 1_796_637_640u64,
                    "nodelist": "hkn[0101-0102]",
                    "completed_successfully": true,
                    "last_exit_code": 0
                }]
            }))
            .expect("state json"),
        )
        .expect("write state.json");

        fs::write(
            job_root.join("metrics/meta.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "sampler_pid": 54321,
                "interval_seconds": 5,
                "collectors": [
                    {"name": "gpu", "enabled": true, "available": true, "coverage": {"scope": "allocation", "expected_nodes": 2, "observed_nodes": 2, "degraded": false, "degraded_ticks": 0}}
                ]
            }))
            .expect("meta json"),
        )
        .expect("write meta.json");

        fs::write(
            job_root.join("metrics/coverage.jsonl"),
            concat!(
                "{\"ts\":1796637610,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
                "{\"ts\":1796637620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n"
            ),
        )
        .expect("coverage");

        let power = if idx == 0 { "200.0" } else { "300.0" };
        fs::write(
            job_root.join("metrics/gpu.jsonl"),
            format!(
                concat!(
                    "{{\"sampled_at\":\"2026-12-07T00:00:10Z\",\"node\":\"hkn0101\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-deadbeef-1111\",\"utilization_gpu\":\"80\",\"memory_used_mib\":\"40000\",\"power_draw_w\":\"{power}\"}}\n",
                    "{{\"sampled_at\":\"2026-12-07T00:00:10Z\",\"node\":\"hkn0101\",\"vendor\":\"nvidia\",\"device_kind\":\"mig\",\"parent_uuid\":\"GPU-deadbeef-1111\",\"uuid\":\"MIG-cafe-2222\",\"utilization_gpu\":\"80\",\"memory_used_mib\":\"20000\"}}\n",
                    "{{\"sampled_at\":\"2026-12-07T00:00:20Z\",\"node\":\"hkn0101\",\"vendor\":\"nvidia\",\"device_kind\":\"physical\",\"uuid\":\"GPU-deadbeef-1111\",\"utilization_gpu\":\"90\",\"memory_used_mib\":\"42000\",\"power_draw_w\":\"{power}\"}}\n"
                ),
                power = power
            ),
        )
        .expect("gpu.jsonl");

        // Excluded sensitive files that MUST NOT appear in exported bundle:
        fs::write(
            job_root.join("metrics/diagnostics/nodes/hkn0101/env.txt"),
            "SECRET_DIAG_LEAK=1\n",
        )
        .expect("diag");
        fs::write(
            job_root.join("metrics/gpu_processes.jsonl"),
            "{\"pid\":\"1\",\"cgroup\":\"SECRET_PROC_LEAK\"}\n",
        )
        .expect("gpu_processes");
        fs::write(job_root.join("control/stop.request"), "request_id=1\n").expect("control");
        fs::write(
            job_root.join("logs/vllm.log"),
            "Authorization: Bearer SECRET_LOG_TOKEN_XYZ\n",
        )
        .expect("log");

        // Collected artifacts: one regular file + one escaping symlink that must be skipped.
        fs::write(
            job_root.join("artifacts/payload/result.json"),
            "{\"throughput_tok_s\":142.5}\n",
        )
        .expect("artifact file");
        symlink(
            &outside_secret,
            job_root.join("artifacts/payload/escape.txt"),
        )
        .expect("escape symlink");
        fs::write(
            job_root.join("artifacts/manifest.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 4,
                "job_id": job_id,
                "collect_policy": "always",
                "collected_at": "2026-12-07T00:00:40Z",
                "job_outcome": "COMPLETED",
                "copied_relative_paths": ["result.json"]
            }))
            .expect("manifest"),
        )
        .expect("write manifest");
    }

    let bundle_dir = tmpdir.path().join("icpe-publish-bundle");
    let bundle_arg = bundle_dir.to_string_lossy().to_string();
    let export_out = run_cli(
        &project,
        &[
            "jobs",
            "export",
            "--offline",
            "--jobs",
            "8101,8102",
            "--out",
            &bundle_arg,
            "--tarball",
            "--ro-crate",
            "--include-artifacts",
            "--format",
            "json",
        ],
    );
    assert_success(&export_out);
    let export_json: Value = serde_json::from_str(&stdout_text(&export_out)).expect("export json");
    assert_eq!(export_json["schema_version"], 1);
    assert_eq!(export_json["mode"], "export");
    assert_eq!(export_json["export"]["receipt"]["replay_verified"], true);
    assert_eq!(export_json["export"]["receipt"]["ro_crate_included"], true);
    assert_eq!(
        export_json["export"]["receipt"]["jobs"]
            .as_array()
            .map(Vec::len),
        Some(2)
    );
    assert!(bundle_dir.join("bundle-receipt.json").is_file());
    assert!(bundle_dir.join("redaction-report.json").is_file());
    assert!(bundle_dir.join("ro-crate-metadata.json").is_file());
    assert!(bundle_dir.join("SHA256SUMS").is_file());
    assert!(tmpdir.path().join("icpe-publish-bundle.tar.gz").is_file());
    assert!(
        tmpdir
            .path()
            .join("icpe-publish-bundle.tar.gz.sha256")
            .is_file()
    );

    // 1. Standalone offline verification passes.
    let verify_out = run_cli(
        tmpdir.path(),
        &[
            "jobs",
            "export",
            "--offline",
            "--verify",
            &bundle_arg,
            "--format",
            "json",
        ],
    );
    assert_success(&verify_out);
    let verify_json: Value = serde_json::from_str(&stdout_text(&verify_out)).expect("verify json");
    assert_eq!(verify_json["mode"], "verify");
    assert_eq!(verify_json["verify"]["verified"], true);

    // 2. Native --archive-root replay works across status, stats --summary (with GPU energy), and diff --jobs CSV!
    let status_out = run_cli(
        tmpdir.path(),
        &[
            "status",
            "--offline",
            "--archive-root",
            &bundle_arg,
            "--job-id",
            "8101",
            "--format",
            "json",
        ],
    );
    assert_success(&status_out);

    let stats_out = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "--offline",
            "--archive-root",
            &bundle_arg,
            "--job-id",
            "8101",
            "--summary",
            "--format",
            "json",
        ],
    );
    assert_success(&stats_out);
    let stats_json: Value = serde_json::from_str(&stdout_text(&stats_out)).expect("stats json");
    assert_eq!(stats_json["summary"]["gpu_energy_joules"], 2000.0);

    let diff_out = run_cli(
        tmpdir.path(),
        &[
            "diff",
            "--offline",
            "--archive-root",
            &bundle_arg,
            "--jobs",
            "8101,8102",
            "--format",
            "csv",
        ],
    );
    assert_success(&diff_out);
    let diff_csv = stdout_text(&diff_out);
    assert!(
        diff_csv.contains("\"metrics\",\"gpu_energy_j\",\"2000.00\",\"3000.00\""),
        "expected GPU energy comparison in diff CSV: {diff_csv}"
    );

    // 3. Zero-leak audit over EVERY file in the exported bundle tree.
    let tree = snapshot_tree(&bundle_dir);
    let forbidden_tokens = [
        "hkn0101",
        "hkn0102",
        "GPU-deadbeef-1111",
        "MIG-cafe-2222",
        "hk-project-secret",
        "accelerated-h100",
        "super-qos",
        "researcher@cluster.edu",
        "hf_1234567890abcdefghij123456",
        "ab1234-study",
        "SECRET_DIAG_LEAK",
        "SECRET_PROC_LEAK",
        "SECRET_LOG_TOKEN_XYZ",
        "TOP_SECRET_ENV",
        "OUTSIDE_SYMLINK_SECRET",
    ];
    for (rel, bytes) in &tree {
        let rel_str = rel.to_string_lossy();
        assert!(
            !rel_str.contains("diagnostics")
                && !rel_str.contains("gpu_processes")
                && !rel_str.contains("control")
                && !rel_str.contains("escape.txt")
                && !rel_str.ends_with(".env"),
            "disallowed file entered publish-safe bundle: {rel_str}"
        );
        let text = String::from_utf8_lossy(bytes);
        for token in forbidden_tokens {
            assert!(
                !text.contains(token),
                "bundle file {rel_str} leaked sensitive token '{token}':\n{text}"
            );
        }
    }

    // 4. Tampering detection: modifying one byte causes --verify to fail cleanly.
    let tampered = bundle_dir.join(".hpc-compose/8101/host.json");
    let mut host_bytes = fs::read(&tampered).expect("read host");
    host_bytes.push(b' ');
    fs::write(&tampered, host_bytes).expect("tamper host");
    let tampered_verify = run_cli(
        tmpdir.path(),
        &["jobs", "export", "--offline", "--verify", &bundle_arg],
    );
    assert_failure(&tampered_verify);
}

#[test]
fn jobs_export_after_rotation_never_republishes_legacy_execution_material() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let project = root.join("original");
    fs::create_dir(&project).unwrap();
    let image = project.join("app.sqsh");
    fs::write(&image, "fake image").unwrap();
    let old = "original-material-4819";
    let rotated = "replacement-material-9084";
    let private = project.join("material.txt");
    fs::write(&private, old).unwrap();
    let spec = write_compose(
        &project,
        "compose.yaml",
        &format!(
            "secrets:\n  material:\n    file: material.txt\nslurm:\n  cache_dir: {}\n  nodes: 1\nservices:\n  app:\n    image: {}\n    command: ['echo', '${{material}}']\n    environment:\n      LABEL: ${{material}}\n",
            project.join("cache").display(),
            image.display()
        ),
    );
    let slurm = FakeSlurmCluster::builder(root)
        .sbatch_accept("8250")
        .build();
    assert_success(&run_cli(
        &project,
        &[
            "up",
            "-f",
            spec.to_str().unwrap(),
            "--detach",
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            slurm.sbatch_bin().to_str().unwrap(),
        ],
    ));
    let jobs = project.join(".hpc-compose/jobs");
    let launcher = fs::read_to_string(jobs.join("8250.sbatch")).unwrap();
    assert!(launcher.contains(old));
    let path = jobs.join("8250.json");
    let mut record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert!(!record.to_string().contains(old));
    let digest = record["script_sha256"].clone();
    assert!(digest.is_string());
    fs::write(&private, rotated).unwrap();

    // Older launch records may have neither redaction markers nor a
    // sensitive-looking key. Recreate that shape before moving the archive.
    let snapshot = record["config_snapshot_yaml"]
        .as_str()
        .unwrap()
        .replace("<redacted>", old);
    assert!(snapshot.contains(old));
    record["config_snapshot_yaml"] = snapshot.into();
    record["command_override"] = serde_json::json!(["echo", old]);
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    let raw = root.join("relocated");
    fs::create_dir(&raw).unwrap();
    fs::rename(project.join(".hpc-compose"), raw.join(".hpc-compose")).unwrap();
    let original = snapshot_tree(&raw);
    let mut source = raw.clone();
    for pass in ["exported", "re-exported"] {
        let out = root.join(pass);
        let result = run_cli(
            root,
            &[
                "jobs",
                "export",
                "--offline",
                "--archive-root",
                source.to_str().unwrap(),
                "--job-id",
                "8250",
                "--out",
                out.to_str().unwrap(),
                "--ro-crate",
                "--report",
                "--format",
                "json",
            ],
        );
        assert_success(&result);
        assert!(out.join("report.html").is_file());
        assert!(!out.join(".hpc-compose/jobs/8250.sbatch").exists());
        let report: Value = serde_json::from_slice(&result.stdout).unwrap();
        let receipt = &report["export"]["receipt"];
        assert_eq!(receipt["replay_verified"], true);
        assert_eq!(receipt["jobs"][0]["submitted_script_source_sha256"], digest);
        assert!(
            receipt["omissions"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| {
                    entry["category"] == "submitted_script" && entry["reason"].is_string()
                })
        );
        let exported: Value =
            serde_json::from_slice(&fs::read(out.join(".hpc-compose/jobs/8250.json")).unwrap())
                .unwrap();
        let config: Value =
            serde_norway::from_str(exported["config_snapshot_yaml"].as_str().unwrap()).unwrap();
        assert_eq!(config["slurm"]["nodes"], 1);
        assert!(config["services"]["app"].get("environment").is_none());
        assert!(config["services"]["app"].get("command").is_none());
        for (rel, bytes) in snapshot_tree(&out) {
            for value in [old, rotated] {
                assert!(
                    !String::from_utf8_lossy(&bytes).contains(value),
                    "credential in {pass}/{rel:?}"
                );
                assert!(!rel.to_string_lossy().contains(value));
                assert!(!stdout_text(&result).contains(value));
            }
        }
        source = out;
    }
    assert_eq!(snapshot_tree(&raw), original);
}

#[test]
fn jobs_export_by_job_id_scrubs_secrets_declared_only_in_tracked_overlay() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    let image = root.join("app.sqsh");
    fs::create_dir_all(&cache_dir).expect("cache");
    fs::write(&image, "fake").expect("image");

    let base = write_compose(
        root,
        "base.yaml",
        &format!(
            "slurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: ['echo', 'hi']\n",
            cache_dir.display(),
            image.display()
        ),
    );
    let secret_file = root.join("overlay-secret.txt");
    fs::write(&secret_file, "file-secret-val-999\n").expect("secret file");
    let overlay = write_compose(
        root,
        "overlay.yaml",
        "secrets:\n  overlay_tok:\n    file: ./overlay-secret.txt\nservices:\n  app:\n    environment:\n      CUSTOM_PRIVATE_VAL: ${CUSTOM_OVERLAY_SECRET:?required}\n      OVERLAY_FILE_VAL: ${overlay_tok}\n",
    );
    fs::write(
        root.join(".env"),
        "CUSTOM_OVERLAY_SECRET=opaque-overlay-val-777\n",
    )
    .expect(".env");

    let slurm = FakeSlurmCluster::builder(root)
        .sbatch_accept("8201")
        .build();
    let up = run_cli(
        root,
        &[
            "up",
            "-f",
            base.to_str().expect("base"),
            "-f",
            overlay.to_str().expect("overlay"),
            "--detach",
            "--no-preflight",
            "--skip-prepare",
            "--sbatch-bin",
            slurm.sbatch_bin().to_str().expect("sbatch"),
        ],
    );
    assert_success(&up);

    // Seed a log containing both the overlay-declared `secrets:` value and the
    // sensitive `.env` value without using secret-looking key names in the log line.
    let log_dir = root.join(".hpc-compose/8201/logs");
    fs::create_dir_all(&log_dir).expect("logs");
    fs::write(
        log_dir.join("app.log"),
        "value=opaque-overlay-val-777\nother=file-secret-val-999\n",
    )
    .expect("log");

    let out_dir = root.join("exported");
    let export = run_cli(
        root,
        &[
            "jobs",
            "export",
            "-f",
            base.to_str().expect("base"),
            "--job-id",
            "8201",
            "--include-logs",
            "--out",
            out_dir.to_str().expect("out"),
        ],
    );
    assert_success(&export);
    let exported_log =
        fs::read_to_string(out_dir.join(".hpc-compose/8201/logs/app.log")).expect("exported log");
    assert!(
        !exported_log.contains("opaque-overlay-val-777")
            && !exported_log.contains("file-secret-val-999"),
        "overlay-only secret leaked into exported log:\n{exported_log}"
    );
}

#[test]
fn jobs_export_keeps_everyday_values_that_equal_a_short_session_variable() {
    // A login node exports session variables whose names look like
    // credentials (`XDG_SESSION_ID=1`). Their short values must not blank
    // every equal value of the exported run, while a credential-length value
    // of a credential-named variable is still hidden wherever it appears.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    let image = root.join("app.sqsh");
    fs::create_dir_all(&cache_dir).expect("cache");
    fs::write(&image, "fake").expect("image");
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            "slurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: ['echo', 'hi']\n    environment:\n      TP_SIZE: \"1\"\n",
            cache_dir.display(),
            image.display()
        ),
    );
    let slurm = FakeSlurmCluster::builder(root)
        .sbatch_accept("8202")
        .build();
    let up = run_cli(
        root,
        &[
            "up",
            "-f",
            compose.to_str().expect("compose"),
            "--detach",
            "--no-preflight",
            "--skip-prepare",
            "--sbatch-bin",
            slurm.sbatch_bin().to_str().expect("sbatch"),
        ],
    );
    assert_success(&up);
    let log_dir = root.join(".hpc-compose/8202/logs");
    fs::create_dir_all(&log_dir).expect("logs");
    fs::write(
        log_dir.join("app.log"),
        "tp=1\nlabel=opaque-session-value-1234\n",
    )
    .expect("log");

    let out_dir = root.join("exported");
    let export = run_cli_with_env(
        root,
        &[
            "jobs",
            "export",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "8202",
            "--include-logs",
            "--out",
            out_dir.to_str().expect("out"),
        ],
        &[
            ("XDG_SESSION_ID", "1"),
            ("CLUSTER_SESSION_KEY", "opaque-session-value-1234"),
        ],
    );
    assert_success(&export);

    let files = snapshot_tree(&out_dir);
    let text: Vec<(String, String)> = files
        .iter()
        .map(|(path, bytes)| {
            (
                path.display().to_string(),
                String::from_utf8_lossy(bytes).into_owned(),
            )
        })
        .collect();
    for (path, body) in &text {
        assert!(
            !body.contains("opaque-session-value-1234"),
            "credential-length session value leaked into {path}:\n{body}"
        );
    }
    let tp_size_lines: Vec<&str> = text
        .iter()
        .flat_map(|(_, body)| body.lines())
        .filter(|line| line.contains("TP_SIZE"))
        .collect();
    assert!(
        !tp_size_lines.is_empty(),
        "the exported run states TP_SIZE somewhere"
    );
    assert!(
        tp_size_lines
            .iter()
            .all(|line| !line.contains("<redacted>")),
        "TP_SIZE was redacted because it equals XDG_SESSION_ID: {tp_size_lines:#?}"
    );
    let exported_log =
        fs::read_to_string(out_dir.join(".hpc-compose/8202/logs/app.log")).expect("exported log");
    assert!(exported_log.contains("tp=1"), "{exported_log}");
    assert!(exported_log.contains("label=<redacted>"), "{exported_log}");
}

/// Writes a finished two-node GPU job under `root/.hpc-compose`: two devices
/// per host, a distinct CPU core count and GPU power per host so host identity
/// can be traced through an export, plus `state.json`, `host.json` and events
/// that name both hosts.
fn write_two_node_gpu_job(root: &Path, job_id: &str, hosts: [&str; 2]) {
    let records = root.join(".hpc-compose/jobs");
    let job_root = root.join(".hpc-compose").join(job_id);
    fs::create_dir_all(&records).expect("records");
    fs::create_dir_all(job_root.join("metrics")).expect("metrics");
    let record = serde_json::json!({
        "schema_version": 3, "backend": "slurm", "kind": "main",
        "job_id": job_id, "submitted_at": 1_797_068_900u64,
        "compose_file": "/old/compose.yaml", "submit_dir": "/old",
        "script_path": "/old/job.sbatch", "cache_dir": "/old/cache",
        "batch_log": "/old/job.out", "service_logs": {"app": "/old/app.log"},
        "config_snapshot_yaml": "name: two-node\nslurm:\n  nodes: 2\n  account: account-01\n  partition: partition-02\n  gpus_per_node: 2\n"
    });
    fs::write(records.join(format!("{job_id}.json")), record.to_string()).expect("record");
    let nodelist = hosts.join(",");
    fs::write(
        job_root.join("host.json"),
        serde_json::json!({
            "schema_version": 1, "captured_at_unix": 1_797_068_990u64,
            "nodelist": nodelist, "node_count": 2, "primary_node": hosts[0],
            "kernel": "6.8.0", "arch": "x86_64"
        })
        .to_string(),
    )
    .expect("host.json");
    fs::write(
        job_root.join("state.json"),
        serde_json::json!({
            "backend": "slurm", "job_status": "FAILED", "job_exit_code": 137,
            "services": [{
                "service_name": "app", "started_at": 1_797_069_000u64,
                "finished_at": 1_797_069_020u64, "nodelist": nodelist,
                "completed_successfully": false, "last_exit_code": 137,
                "first_failure_node": hosts[1]
            }]
        })
        .to_string(),
    )
    .expect("state.json");
    let events = [
        (1, "job.started", None),
        (2, "service.started", Some(hosts[0])),
        (3, "service.started", Some(hosts[1])),
        (4, "job.finished", None),
    ]
    .map(|(seq, kind, node)| {
        let mut event = serde_json::json!({
            "seq": seq, "ts_unix": 1_797_069_000u64 + seq, "attempt": 0, "kind": kind
        });
        if let Some(node) = node {
            event["node"] = node.into();
        }
        format!("{event}\n")
    })
    .concat();
    fs::write(job_root.join("events.jsonl"), events).expect("events");
    fs::write(
        job_root.join("metrics/meta.json"),
        r#"{"interval_seconds": 10, "collectors": [{"name": "gpu", "enabled": true, "available": true}]}"#,
    )
    .expect("meta");
    let mut gpu = String::new();
    let mut cpu = String::new();
    for second in [0, 10, 20] {
        let sampled_at = format!("2026-12-12T10:00:{second:02}Z");
        for (host_index, host) in hosts.iter().enumerate() {
            cpu.push_str(&format!(
                "{}\n",
                serde_json::json!({
                    "sampled_at": sampled_at, "node": host,
                    "cpu_util_pct": 50.0, "core_count": 48 + 16 * host_index
                })
            ));
            for device in 0..2 {
                gpu.push_str(&format!(
                    "{}\n",
                    serde_json::json!({
                        "sampled_at": sampled_at, "node": host, "index": device.to_string(),
                        "uuid": format!("GPU-{host_index}-{device}"),
                        "utilization_gpu": "50", "memory_used_mib": "1000",
                        "power_draw_w": format!("{}", 100 * (2 * host_index + device + 1))
                    })
                ));
            }
        }
    }
    fs::write(job_root.join("metrics/gpu.jsonl"), gpu).expect("gpu");
    fs::write(job_root.join("metrics/cpu.jsonl"), cpu).expect("cpu");
}

fn read_jsonl(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap_or_else(|err| panic!("read {}: {err}", path.display()))
        .lines()
        .map(|line| serde_json::from_str(line).expect("jsonl row"))
        .collect()
}

fn gpu_energy_joules(cwd: &Path, archive_root: &Path, job_id: &str) -> f64 {
    let output = run_cli(
        cwd,
        &[
            "stats",
            "--offline",
            "--archive-root",
            archive_root.to_str().expect("archive root"),
            "--job-id",
            job_id,
            "--summary",
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let stats: Value = serde_json::from_slice(&output.stdout).expect("stats json");
    stats["summary"]["gpu_energy_joules"]
        .as_f64()
        .unwrap_or_else(|| panic!("no GPU energy for {}: {stats}", archive_root.display()))
}

/// Host identity of one exported (or raw) archive, traced through every file
/// that names a host: `(host with 48 cores, host with 64 cores)`.
fn assert_two_distinct_hosts_survive(archive_root: &Path, job_id: &str) -> (String, String) {
    let job_root = archive_root.join(".hpc-compose").join(job_id);
    let label = archive_root.display();
    let mut cores_by_host: BTreeMap<String, u64> = BTreeMap::new();
    for row in read_jsonl(&job_root.join("metrics/cpu.jsonl")) {
        let host = row["node"].as_str().expect("cpu node").to_string();
        let cores = row["core_count"].as_u64().expect("core count");
        assert_eq!(
            *cores_by_host.entry(host.clone()).or_insert(cores),
            cores,
            "{label}: CPU rows of two hosts merged into {host}"
        );
    }
    assert_eq!(
        cores_by_host.len(),
        2,
        "{label}: CPU hosts {cores_by_host:?}"
    );
    let host_with = |cores: u64| {
        cores_by_host
            .iter()
            .find(|(_, c)| **c == cores)
            .map(|(host, _)| host.clone())
            .unwrap_or_else(|| panic!("{label}: no host with {cores} cores"))
    };
    let (first, second) = (host_with(48), host_with(64));
    let hosts: std::collections::BTreeSet<String> = [first.clone(), second.clone()].into();

    // GPU rows: two devices per host, each (host, index) one stable UUID, and
    // the per-host power proves rows did not move to the other host.
    let mut devices: BTreeMap<(String, String), std::collections::BTreeSet<String>> =
        BTreeMap::new();
    let mut uuids = std::collections::BTreeSet::new();
    for row in read_jsonl(&job_root.join("metrics/gpu.jsonl")) {
        let host = row["node"].as_str().expect("gpu node").to_string();
        let index = row["index"].as_str().expect("gpu index").to_string();
        let uuid = row["uuid"].as_str().expect("gpu uuid").to_string();
        let power: u64 = row["power_draw_w"]
            .as_str()
            .expect("power")
            .parse()
            .expect("numeric power");
        let expected_host = if power <= 200 { &first } else { &second };
        assert_eq!(&host, expected_host, "{label}: GPU row moved hosts: {row}");
        uuids.insert(uuid.clone());
        devices.entry((host, index)).or_default().insert(uuid);
    }
    assert_eq!(
        uuids.len(),
        4,
        "{label}: distinct GPU identifiers {uuids:?}"
    );
    assert_eq!(devices.len(), 4, "{label}: (host, index) pairs {devices:?}");
    for (device, ids) in &devices {
        assert_eq!(ids.len(), 1, "{label}: {device:?} has identifiers {ids:?}");
    }

    let host_json: Value =
        serde_json::from_str(&fs::read_to_string(job_root.join("host.json")).expect("host.json"))
            .expect("host json");
    let listed = |value: &Value| -> std::collections::BTreeSet<String> {
        value
            .as_str()
            .expect("nodelist")
            .split(',')
            .map(str::to_string)
            .collect()
    };
    assert_eq!(listed(&host_json["nodelist"]), hosts, "{label}: host.json");
    assert_eq!(
        host_json["primary_node"],
        first.as_str(),
        "{label}: host.json"
    );

    let state: Value =
        serde_json::from_str(&fs::read_to_string(job_root.join("state.json")).expect("state"))
            .expect("state json");
    let service = &state["services"][0];
    assert_eq!(listed(&service["nodelist"]), hosts, "{label}: state.json");
    assert_eq!(
        service["first_failure_node"],
        second.as_str(),
        "{label}: state.json"
    );

    let event_hosts: Vec<String> = read_jsonl(&job_root.join("events.jsonl"))
        .iter()
        .filter_map(|event| event["node"].as_str().map(str::to_string))
        .collect();
    assert_eq!(
        event_hosts,
        [first.clone(), second.clone()],
        "{label}: events"
    );
    (first, second)
}

#[test]
fn export_keeps_distinct_hosts_and_devices_when_raw_names_look_like_aliases() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let cwd = tmp.path();
    for (case, hosts) in [
        ("alias-shaped", ["node-01", "node-02"]),
        ("mixed", ["cn0104", "node-01"]),
        ("site-names", ["cn0104", "cn0105"]),
    ] {
        let raw = cwd.join(format!("{case}-raw"));
        let job_id = "76009";
        write_two_node_gpu_job(&raw, job_id, hosts);
        let raw_hosts = assert_two_distinct_hosts_survive(&raw, job_id);
        assert_eq!(raw_hosts, (hosts[0].to_string(), hosts[1].to_string()));
        let raw_energy = gpu_energy_joules(cwd, &raw, job_id);
        assert_eq!(raw_energy, 20_000.0, "{case}: fixture energy");

        // Export the raw run, then export the sealed bundle again.
        let mut source = raw;
        let mut source_hosts = raw_hosts;
        for pass in ["exported", "re-exported"] {
            let out = cwd.join(format!("{case}-{pass}"));
            let export = run_cli(
                cwd,
                &[
                    "jobs",
                    "export",
                    "--offline",
                    "--archive-root",
                    source.to_str().expect("source"),
                    "--job-id",
                    job_id,
                    "--out",
                    out.to_str().expect("out"),
                    "--format",
                    "json",
                ],
            );
            assert_success(&export);
            let (first, second) = assert_two_distinct_hosts_survive(&out, job_id);
            // No alias equals a hostname of this pass's input.
            for alias in [&first, &second] {
                assert!(
                    *alias != source_hosts.0 && *alias != source_hosts.1,
                    "{case} {pass}: input hostname {alias} was published ({source_hosts:?})"
                );
            }
            assert_eq!(
                gpu_energy_joules(cwd, &out, job_id),
                raw_energy,
                "{case} {pass}: GPU energy changed"
            );
            let verify = run_cli(
                cwd,
                &[
                    "jobs",
                    "export",
                    "--offline",
                    "--verify",
                    out.to_str().expect("out"),
                ],
            );
            assert_success(&verify);
            source = out;
            source_hosts = (first, second);
        }
    }
}
