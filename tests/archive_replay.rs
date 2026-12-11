use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::support::{
    assert_failure, assert_success, run_cli, run_cli_with_env, stdout_text, write_compose,
    write_script,
};

fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let mut entries = fs::read_dir(dir)
            .expect("read_dir")
            .map(|e| e.expect("entry").path())
            .collect::<Vec<_>>();
        entries.sort();
        for path in entries {
            let rel = path.strip_prefix(base).expect("strip prefix").to_path_buf();
            let meta = fs::symlink_metadata(&path).expect("symlink_metadata");
            if meta.file_type().is_symlink() {
                let target = fs::read_link(&path).expect("read_link");
                out.insert(rel, format!("symlink:{}", target.display()).into_bytes());
            } else if meta.is_dir() {
                walk(base, &path, out);
            } else {
                out.insert(rel, fs::read(&path).expect("read file"));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

#[test]
fn archive_replay_handles_moved_resumed_transient_coverage_archive_read_only() {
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

    // --- Run 5002: resumed 2-attempt run + broken absolute symlinks + transient
    //     full -> partial -> full coverage.jsonl with sticky degraded meta.json --
    let job2_root = dot_dir.join("5002");
    let attempt0 = job2_root.join("attempts/0");
    let attempt1 = job2_root.join("attempts/1");
    fs::create_dir_all(attempt0.join("logs")).expect("attempt0 logs");
    fs::create_dir_all(attempt1.join("logs")).expect("attempt1 logs");
    fs::create_dir_all(attempt1.join("metrics")).expect("attempt1 metrics");
    // Simulate a pre-v0.3 or moved archive where top-level symlinks point to
    // nonexistent absolute cluster paths, exercising latest_or_attempt_child fallback!
    symlink(
        format!("{orig_cluster_root}/.hpc-compose/5002/attempts/1/state.json"),
        job2_root.join("state.json"),
    )
    .expect("broken state symlink");
    // Also create a real host file OUTSIDE the archive and point job 5002's top-level
    // host.json symlink at it to prove --archive-root refuses escaping symlinks and
    // falls back to the contained attempts/1/host.json copy instead.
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
    // Transient degradation: tick 1 full (2/2) -> tick 2 degraded (1/2) -> tick 3 full (2/2).
    // Sticky `degraded: true` and `degraded_ticks: 1` remain in meta.json!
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
    // 2026-12-07T10:00:25Z = 1796637625, +10s = 1796637635, +10s = 1796637645, +10s = 1796637655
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

    // Snapshot the archive tree before running any commands so we can assert
    // zero mutations at the end.
    let before_tree = snapshot_tree(&moved_archive);

    let unrelated_cwd = tmpdir.path().join("reviewer-cwd");
    fs::create_dir_all(&unrelated_cwd).expect("reviewer cwd");
    let archive_arg = moved_archive.to_str().expect("archive path");
    let squeue_arg = squeue_shim.to_str().expect("squeue shim");
    let sacct_arg = sacct_shim.to_str().expect("sacct shim");
    let sstat_arg = sstat_shim.to_str().expect("sstat shim");

    // 1. status --archive-root --array on resumed job 5002 (broken/escaping top-level symlinks -> attempts/1; --array must NOT invoke live squeue/sacct)
    let status_out = run_cli(
        &unrelated_cwd,
        &[
            "status",
            "--array",
            "--archive-root",
            archive_arg,
            "--job-id",
            "5002",
            "--squeue-bin",
            squeue_arg,
            "--sacct-bin",
            sacct_arg,
            "--format",
            "json",
        ],
    );
    assert_success(&status_out);
    let status_json: Value = serde_json::from_str(&stdout_text(&status_out)).expect("status json");
    assert_eq!(status_json["scheduler"]["state"], "COMPLETED");
    assert_eq!(status_json["attempt"], 1);
    assert_eq!(status_json["is_resume"], true);
    let vllm_status = status_json["services"]
        .as_array()
        .expect("services")
        .iter()
        .find(|s| s["service_name"] == "vllm")
        .expect("vllm service status");
    assert_eq!(vllm_status["ready_at"], 1_796_637_625);
    assert_eq!(vllm_status["stop_reason"], "completed_trigger");

    // 2. stats --summary --archive-root on 5002 (transient full->partial->full coverage)
    let stats_5002 = run_cli(
        &unrelated_cwd,
        &[
            "stats",
            "--summary",
            "--archive-root",
            archive_arg,
            "--job-id",
            "5002",
            "--squeue-bin",
            squeue_arg,
            "--sacct-bin",
            sacct_arg,
            "--sstat-bin",
            sstat_arg,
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
    // Sticky degradation preserved in sampler metadata despite final tick recovering.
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

    // 3. logs --archive-root on resumed job 5002 resolves attempts/1/logs/vllm.log
    let logs_5002 = run_cli(
        &unrelated_cwd,
        &[
            "logs",
            "--archive-root",
            archive_arg,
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

    // 4. Pairwise diff 5001 5002 --archive-root
    let diff_pair = run_cli(
        &unrelated_cwd,
        &[
            "diff",
            "5001",
            "5002",
            "--archive-root",
            archive_arg,
            "--squeue-bin",
            squeue_arg,
            "--sacct-bin",
            sacct_arg,
        ],
    );
    assert_success(&diff_pair);
    let pair_text = stdout_text(&diff_pair);
    assert!(pair_text.contains("5001 -> 5002"), "{pair_text}");
    assert!(
        pair_text.contains("64G") && pair_text.contains("128G"),
        "expected config memory diff in pairwise diff: {pair_text}"
    );

    // 5. N-way diff --jobs 5001,5002 --archive-root --format csv
    let diff_csv = run_cli(
        &unrelated_cwd,
        &[
            "--offline",
            "diff",
            "--jobs",
            "5001,5002",
            "--archive-root",
            archive_arg,
            "--squeue-bin",
            squeue_arg,
            "--sacct-bin",
            sacct_arg,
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

    // 6. Mutating commands reject --archive-root
    for subcmd in ["clean", "down", "cancel"] {
        let mutating = run_cli(&unrelated_cwd, &[subcmd, "--archive-root", archive_arg]);
        assert_failure(&mutating);
    }

    // 7. Strict read-only + zero live scheduler invocation guarantees
    assert!(
        !shim_log.exists(),
        "--archive-root must never invoke scheduler shims"
    );
    let after_tree = snapshot_tree(&moved_archive);
    assert_eq!(
        before_tree, after_tree,
        "--archive-root must never mutate any file inside the archive"
    );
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
            "x-slurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: ['echo', 'hi']\n",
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

    let fake_sbatch = root.join("sbatch");
    write_script(&fake_sbatch, "#!/bin/sh\necho 'Submitted batch job 8201'\n");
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
            fake_sbatch.to_str().expect("sbatch"),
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
            "x-slurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: ['echo', 'hi']\n    environment:\n      TP_SIZE: \"1\"\n",
            cache_dir.display(),
            image.display()
        ),
    );
    let fake_sbatch = root.join("sbatch");
    write_script(&fake_sbatch, "#!/bin/sh\necho 'Submitted batch job 8202'\n");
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
            fake_sbatch.to_str().expect("sbatch"),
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
