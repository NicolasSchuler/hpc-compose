use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::support::{assert_failure, assert_success, run_cli, stdout_text, write_script};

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
