//! Scaling benchmarks (`PERF-14`) covering the four hot workflows beyond
//! single-spec plan/render:
//! 1. Live single-run receipt & offline HTML report on a synthetic multi-hour run
//!    (exercises direct live loading + in-memory redaction + HTML compaction).
//! 2. `lint` on a 100-service dependency chain.
//! 3. `watch --archive-root ... --export-cast` DVR replay on a multi-hour run.
//! 4. Deep-tree / many-job inventory scanning (`scan_job_inventory`).
//!
//! Run with `cargo bench --bench scaling` or tune scale via environment
//! variables: `HPC_COMPOSE_BENCH_TICKS`, `HPC_COMPOSE_BENCH_SERVICES`,
//! `HPC_COMPOSE_BENCH_JOBS`, and `HPC_COMPOSE_BENCH_ITERS`.

use std::env;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use anyhow::Result;
use hpc_compose::cli::parse_cli_from;
use hpc_compose::commands::run_cli;
use hpc_compose::job::scan_job_inventory;
use tempfile::TempDir;

const DEFAULT_TICKS: usize = 720; // 1h at 5s cadence (fast for `cargo test --benches`; scale via env)
const DEFAULT_SERVICES: usize = 100;
const DEFAULT_JOBS: usize = 120;
const DEFAULT_ITERS: usize = 1;

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(default)
}

fn run_in_process(args: &[&str]) -> Result<()> {
    let raw: Vec<OsString> = args.iter().map(OsString::from).collect();
    let cli = parse_cli_from(&raw);
    run_cli(cli)
}

fn utc_iso(unix: u64) -> String {
    let days = (unix / 86_400) as i64;
    let sec = unix % 86_400;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        sec / 3_600,
        (sec % 3_600) / 60,
        sec % 60
    )
}

fn write_synthetic_run(
    root: &Path,
    job_id: &str,
    ticks: usize,
    gpus_per_node: usize,
) -> Result<()> {
    let t0 = 1_765_100_000_u64;
    let duration = (ticks.saturating_sub(1) as u64) * 5;
    let meta_root = root.join(".hpc-compose");
    let jobs_dir = meta_root.join("jobs");
    let job_dir = meta_root.join(job_id);
    let metrics_dir = job_dir.join("metrics");
    let logs_dir = job_dir.join("logs");
    for dir in [&jobs_dir, &metrics_dir, &logs_dir] {
        fs::create_dir_all(dir)?;
    }

    let compose_yaml = concat!(
        "version: \"2\"\n",
        "name: scaling-bench\n",
        "slurm:\n",
        "  partition: gpu-bench\n",
        "  account: bench-acct\n",
        "  time: \"04:00:00\"\n",
        "  nodes: 1\n",
        "  gpus_per_node: 2\n",
        "  cache_dir: /shared/cache\n",
        "  complete_on: [trainer]\n",
        "services:\n",
        "  trainer:\n",
        "    image: docker://nvcr.io/nvidia/pytorch:24.09-py3\n",
        "    command: [\"python3\", \"train.py\"]\n",
    );
    fs::write(root.join("compose.yaml"), compose_yaml)?;

    let record = serde_json::json!({
        "schema_version": 3,
        "backend": "local",
        "kind": "main",
        "job_id": job_id,
        "submitted_at": t0,
        "compose_file": root.join("compose.yaml"),
        "submit_dir": root,
        "script_path": root.join("job.sbatch"),
        "cache_dir": root.join("cache"),
        "batch_log": logs_dir.join("batch.out"),
        "service_logs": {
            "trainer": logs_dir.join("trainer.log")
        },
        "config_snapshot_yaml": compose_yaml
    });
    let record_text = serde_json::to_string_pretty(&record)?;
    fs::write(jobs_dir.join(format!("{job_id}.json")), &record_text)?;
    fs::write(meta_root.join("latest.json"), &record_text)?;

    let mut trainer_log = String::with_capacity(64 * 1024);
    for line_idx in 0..1_000 {
        let _ = writeln!(
            trainer_log,
            "INFO step={line_idx} host=hkn0101 loss={:.4}",
            1.0 / (line_idx as f64 + 1.0)
        );
    }
    fs::write(logs_dir.join("trainer.log"), trainer_log)?;
    fs::write(logs_dir.join("batch.out"), "INFO batch completed cleanly\n")?;

    let host = serde_json::json!({
        "schema_version": 1,
        "captured_at_unix": t0,
        "nodelist": "hkn0101",
        "node_count": 1,
        "primary_node": "hkn0101",
        "slurm_version": "25.11.2",
        "gpus": (0..gpus_per_node).map(|idx| serde_json::json!({
            "index": idx.to_string(),
            "name": "NVIDIA H100 80GB HBM3",
            "memory_total_mib": 81920_u64
        })).collect::<Vec<_>>()
    });
    fs::write(job_dir.join("host.json"), host.to_string())?;

    let state = serde_json::json!({
        "state_schema_version": 1,
        "revision": 3,
        "updated_at_unix": t0 + duration,
        "backend": "local",
        "job_status": "completed",
        "lifecycle_stage": "finished",
        "job_started_at": t0,
        "job_finished_at": t0 + duration,
        "services": [{
            "service_name": "trainer",
            "started_at": t0,
            "ready_at": t0 + 10,
            "finished_at": t0 + duration,
            "healthy": true,
            "completed_successfully": true,
            "last_exit_code": 0
        }]
    });
    fs::write(job_dir.join("state.json"), state.to_string())?;

    let events = format!(
        "{}\n{}\n",
        serde_json::json!({"seq": 1, "ts_unix": t0, "attempt": 0, "kind": "job.started", "node": "hkn0101"}),
        serde_json::json!({"seq": 2, "ts_unix": t0 + duration, "attempt": 0, "kind": "job.finished", "job_status": "completed"}),
    );
    fs::write(job_dir.join("events.jsonl"), events)?;

    let mut gpu_buf = String::with_capacity(ticks * gpus_per_node * 220);
    let mut cpu_buf = String::with_capacity(ticks * 90);
    let mut cov_buf = String::with_capacity(ticks * 120);
    for tick in 0..ticks {
        let ts = t0 + (tick as u64) * 5;
        let iso = utc_iso(ts);
        let util = 65 + (tick % 30);
        let power = 240.0 + (tick % 60) as f64;
        for gpu in 0..gpus_per_node {
            let _ = writeln!(
                gpu_buf,
                r#"{{"sampled_at":"{iso}","node":"hkn0101","index":"{gpu}","uuid":"GPU-bench-000{gpu}","name":"NVIDIA H100 80GB HBM3","utilization_gpu":"{util}","utilization_memory":"45","memory_used_mib":"40960","memory_total_mib":"81920","temperature_c":"62","power_draw_w":"{power:.1}","power_limit_w":"700.0"}}"#
            );
        }
        let _ = writeln!(
            cpu_buf,
            r#"{{"sampled_at":"{iso}","node":"hkn0101","cpu_util_pct":42.5,"core_count":64,"loadavg_1m":12.0}}"#
        );
        let _ = writeln!(
            cov_buf,
            r#"{{"sampled_at":"{iso}","ts":{ts},"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}}"#
        );
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_buf)?;
    fs::write(metrics_dir.join("cpu.jsonl"), cpu_buf)?;
    fs::write(metrics_dir.join("coverage.jsonl"), cov_buf)?;
    let meta = serde_json::json!({
        "sampler_protocol": 1,
        "interval_seconds": 5,
        "coverage_summary_complete": true,
        "collectors": [
            {"name": "gpu", "enabled": true, "available": true, "coverage": {"scope": "allocation", "expected_nodes": 1, "observed_nodes": 1, "degraded": false, "currently_degraded": false, "degraded_ticks": 0}},
            {"name": "cpu", "enabled": true, "available": true, "coverage": {"scope": "allocation", "expected_nodes": 1, "observed_nodes": 1, "degraded": false, "currently_degraded": false, "degraded_ticks": 0}}
        ]
    });
    fs::write(metrics_dir.join("meta.json"), meta.to_string())?;
    Ok(())
}

fn write_service_chain_spec(path: &Path, count: usize) -> Result<()> {
    let mut yaml = String::with_capacity(count * 240);
    yaml.push_str(
        "version: \"2\"\n\
         name: lint-chain-bench\n\
         slurm:\n\
         \x20\x20partition: gpu\n\
         \x20\x20time: \"01:00:00\"\n\
         \x20\x20nodes: 1\n\
         \x20\x20cpus_per_task: 4\n\
         \x20\x20mem: 16G\n\
         \x20\x20cache_dir: /shared/cache\n\
         services:\n",
    );
    for idx in 0..count {
        let _ = writeln!(yaml, "  svc_{idx:03}:");
        yaml.push_str("    image: docker://python:3.12-slim\n");
        let _ = writeln!(
            yaml,
            "    command: [\"python3\", \"-c\", \"print('svc {idx}')\"]"
        );
        let _ = writeln!(yaml, "    environment:");
        let _ = writeln!(yaml, "      SERVICE_INDEX: \"{idx}\"");
        if idx > 0 {
            yaml.push_str("    depends_on:\n");
            let _ = writeln!(yaml, "      svc_{:03}:", idx - 1);
            yaml.push_str("        condition: service_started\n");
        }
    }
    fs::write(path, yaml)?;
    Ok(())
}

fn bench_live_receipt_and_html(run_dir: &Path, job_id: &str, iterations: usize) -> Result<()> {
    let compose = run_dir.join("compose.yaml");
    let out = TempDir::new()?;
    let html_out = out.path().join("live.html");
    let receipt_svg = out.path().join("receipt.svg");
    let compose_s = compose.to_string_lossy().into_owned();
    let html_s = html_out.to_string_lossy().into_owned();
    let receipt_s = receipt_svg.to_string_lossy().into_owned();

    let start = Instant::now();
    for _ in 0..iterations {
        run_in_process(&[
            "hpc-compose",
            "--quiet",
            "-f",
            &compose_s,
            "stats",
            "--job-id",
            job_id,
            "--summary",
            "--html",
            &html_s,
            "--receipt-svg",
            &receipt_s,
        ])?;
    }
    let elapsed = start.elapsed();
    let html_bytes = fs::metadata(&html_out)?.len();
    black_box(html_bytes);
    println!(
        "scaling/live_receipt_and_html: iters={iterations}, elapsed={elapsed:?}, html_bytes={html_bytes}"
    );
    Ok(())
}

fn bench_lint_service_chain(service_count: usize, iterations: usize) -> Result<()> {
    let dir = TempDir::new()?;
    let spec = dir.path().join("chain.yaml");
    write_service_chain_spec(&spec, service_count)?;
    let spec_s = spec.to_string_lossy().into_owned();

    let start = Instant::now();
    for _ in 0..iterations {
        let _ = black_box(run_in_process(&[
            "hpc-compose",
            "--quiet",
            "-f",
            &spec_s,
            "lint",
            "--format",
            "json",
        ]));
    }
    let elapsed = start.elapsed();
    println!(
        "scaling/lint_service_chain: services={service_count}, iters={iterations}, elapsed={elapsed:?}"
    );
    Ok(())
}

fn bench_export_cast_replay(run_dir: &Path, job_id: &str, iterations: usize) -> Result<()> {
    let out = TempDir::new()?;
    let cast_path = out.path().join("replay.cast");
    let root_s = run_dir.to_string_lossy().into_owned();
    let cast_s = cast_path.to_string_lossy().into_owned();

    let start = Instant::now();
    for _ in 0..iterations {
        run_in_process(&[
            "hpc-compose",
            "--quiet",
            "watch",
            "--archive-root",
            &root_s,
            "--job-id",
            job_id,
            "--export-cast",
            &cast_s,
            "--cast-speed",
            "60",
        ])?;
    }
    let elapsed = start.elapsed();
    let cast_bytes = fs::metadata(&cast_path)?.len();
    black_box(cast_bytes);
    println!(
        "scaling/export_cast_replay: iters={iterations}, elapsed={elapsed:?}, cast_bytes={cast_bytes}"
    );
    Ok(())
}

fn bench_many_job_inventory(job_count: usize, iterations: usize) -> Result<()> {
    let dir = TempDir::new()?;
    let meta = dir.path().join(".hpc-compose");
    let jobs_dir = meta.join("jobs");
    fs::create_dir_all(&jobs_dir)?;
    let compose = dir.path().join("compose.yaml");
    fs::write(
        &compose,
        "version: \"2\"\nservices:\n  app:\n    image: alpine:3.20\n",
    )?;

    for idx in 0..job_count {
        let job_id = format!("{}", 900_000 + idx);
        let jdir = meta.join(&job_id);
        let mdir = jdir.join("metrics");
        let ldir = jdir.join("logs");
        let adir = jdir.join("artifacts/bundle-0/nested/level2");
        for d in [&mdir, &ldir, &adir] {
            fs::create_dir_all(d)?;
        }
        let rec = serde_json::json!({
            "schema_version": 3,
            "backend": "local",
            "kind": "main",
            "job_id": job_id,
            "submitted_at": 1_765_100_000_u64 + idx as u64 * 60,
            "compose_file": &compose,
            "submit_dir": dir.path(),
            "script_path": dir.path().join("job.sbatch"),
            "cache_dir": dir.path().join("cache"),
            "batch_log": ldir.join("batch.out"),
            "service_logs": {"app": ldir.join("app.log")}
        });
        fs::write(
            jobs_dir.join(format!("{job_id}.json")),
            serde_json::to_string(&rec)?,
        )?;
        fs::write(ldir.join("app.log"), "INFO ok\n")?;
        fs::write(adir.join("payload.bin"), [0_u8; 256])?;
    }

    let start = Instant::now();
    let mut found = 0usize;
    for _ in 0..iterations {
        let inv = scan_job_inventory(dir.path(), true)?;
        found = black_box(inv.jobs.len());
    }
    let elapsed = start.elapsed();
    println!(
        "scaling/many_job_inventory: jobs={job_count}, found={found}, iters={iterations}, elapsed={elapsed:?}"
    );
    Ok(())
}

fn main() -> Result<()> {
    let ticks = env_usize("HPC_COMPOSE_BENCH_TICKS", DEFAULT_TICKS);
    let services = env_usize("HPC_COMPOSE_BENCH_SERVICES", DEFAULT_SERVICES);
    let jobs = env_usize("HPC_COMPOSE_BENCH_JOBS", DEFAULT_JOBS);
    let iterations = env_usize("HPC_COMPOSE_BENCH_ITERS", DEFAULT_ITERS);

    let run_dir = TempDir::new()?;
    write_synthetic_run(run_dir.path(), "990001", ticks, 2)?;

    bench_live_receipt_and_html(run_dir.path(), "990001", iterations)?;
    bench_lint_service_chain(services, iterations)?;
    bench_export_cast_replay(run_dir.path(), "990001", iterations)?;
    bench_many_job_inventory(jobs, iterations)?;
    Ok(())
}
