use std::fs;
use std::path::{Path, PathBuf};

use hpc_compose::job::{SubmissionRecord, remove_submission_record, write_submission_record};
use hpc_compose::planner::build_plan;
use hpc_compose::runtime_plan::{RuntimePlan, build_runtime_plan};
use hpc_compose::spec::ComposeSpec;

use super::repo_root;

/// The files of one finished tracked job with a single service `app`, as
/// `hpc-compose` keeps them under `.hpc-compose/` of the project: the
/// submission record, `state.json`, the sampler output and, when given, the
/// host facts. [`write_tracked_job_files`] writes them.
pub(crate) struct TrackedJobFiles<'a> {
    pub(crate) job_id: &'a str,
    /// Submission and start of the job and of its service, in Unix seconds.
    pub(crate) started_at: u64,
    /// End of the job and of its service, in Unix seconds.
    pub(crate) finished_at: u64,
    /// Whether the job and its service completed; otherwise both failed.
    pub(crate) completed: bool,
    /// The effective configuration the record keeps.
    pub(crate) config_snapshot_yaml: &'a str,
    /// Contents of `metrics/gpu.jsonl`.
    pub(crate) gpu_jsonl: &'a str,
    /// Contents of `metrics/coverage.jsonl`.
    pub(crate) coverage_jsonl: &'a str,
    /// Contents of `metrics/meta.json`; none when the sampler recorded no
    /// metadata.
    pub(crate) sampler_meta: Option<serde_json::Value>,
    /// Contents of `host.json`; none when no host facts were recorded.
    pub(crate) host: Option<serde_json::Value>,
}

/// Writes `job` as a tracked job of the project at `proj` whose spec is
/// `compose`; the job becomes the project's latest job.
pub(crate) fn write_tracked_job_files(proj: &Path, compose: &Path, job: &TrackedJobFiles<'_>) {
    let job_id = job.job_id;
    let meta = proj.join(".hpc-compose");
    let job_dir = meta.join(job_id);
    let metrics_dir = job_dir.join("metrics");
    fs::create_dir_all(meta.join("jobs")).expect("jobs dir");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let record = serde_json::json!({
        "schema_version": 1,
        "backend": "slurm",
        "kind": "main",
        "job_id": job_id,
        "submitted_at": job.started_at,
        "compose_file": compose,
        "submit_dir": proj,
        "script_path": proj.join("job.sbatch"),
        "cache_dir": proj.join("cache"),
        "batch_log": meta.join("logs").join(format!("hpc-compose-{job_id}.out")),
        "service_logs": { "app": job_dir.join("logs/app.log") },
        "config_snapshot_yaml": job.config_snapshot_yaml
    });
    let record_text = serde_json::to_string_pretty(&record).unwrap();
    fs::write(
        meta.join("jobs").join(format!("{job_id}.json")),
        &record_text,
    )
    .expect("record");
    fs::write(meta.join("latest.json"), &record_text).expect("latest record");
    let state = serde_json::json!({
        "state_schema_version": 1,
        "revision": 2,
        "updated_at_unix": job.finished_at,
        "backend": "slurm",
        "job_status": if job.completed { "completed" } else { "failed" },
        "lifecycle_stage": "finished",
        "job_started_at": job.started_at,
        "job_finished_at": job.finished_at,
        "services": [{
            "service_name": "app", "started_at": job.started_at, "finished_at": job.finished_at,
            "readiness_configured": false, "completed_successfully": job.completed,
            "last_exit_code": if job.completed { 0 } else { 1 }
        }]
    });
    fs::write(job_dir.join("state.json"), state.to_string()).expect("state.json");
    if let Some(sampler) = &job.sampler_meta {
        fs::write(metrics_dir.join("meta.json"), sampler.to_string()).expect("meta.json");
    }
    if let Some(host) = &job.host {
        fs::write(job_dir.join("host.json"), host.to_string()).expect("host.json");
    }
    fs::write(metrics_dir.join("gpu.jsonl"), job.gpu_jsonl).expect("gpu.jsonl");
    fs::write(metrics_dir.join("coverage.jsonl"), job.coverage_jsonl).expect("coverage.jsonl");
}

pub(crate) fn replace_submission_record_for_test(
    mut record: SubmissionRecord,
    update: impl FnOnce(&mut SubmissionRecord),
) -> SubmissionRecord {
    remove_submission_record(&record).expect("remove original test record");
    update(&mut record);
    write_submission_record(&record).expect("write replacement test record");
    record
}

/// Options for seeding a tracked benchmark run with host facts, phase events,
/// and GPU/CPU/coverage telemetry for HTML/SVG report and annotation tests.
pub(crate) struct ReportJobFixtureSpec<'a> {
    pub(crate) job_id: &'a str,
    pub(crate) gpu_model: &'a str,
    pub(crate) tp_size: &'a str,
    pub(crate) failed: bool,
    pub(crate) with_outage: bool,
    pub(crate) power_w: f64,
    pub(crate) hostname: &'a str,
}

/// Seeds a tracked job under `proj/.hpc-compose/<job_id>` with host facts,
/// phase events, and GPU/CPU/coverage telemetry matching [`ReportJobFixtureSpec`].
pub(crate) fn write_report_tracked_job(
    proj: &Path,
    compose: &Path,
    spec: &ReportJobFixtureSpec<'_>,
) {
    let job_id = spec.job_id;
    let meta = proj.join(".hpc-compose");
    let jobs_dir = meta.join("jobs");
    let job_dir = meta.join(job_id);
    let metrics_dir = job_dir.join("metrics");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");

    let config_yaml = format!(
        "name: report-bench\nservices:\n  app:\n    image: busybox\n    environment:\n      TP_SIZE: \"{}\"\n      NOTE: \"</script><script>alert(1)</script>\"\n",
        spec.tp_size
    );
    let record = serde_json::json!({
        "schema_version": 1,
        "backend": "slurm",
        "kind": "main",
        "job_id": job_id,
        "submitted_at": 1765100000_u64,
        "compose_file": compose,
        "submit_dir": proj,
        "script_path": proj.join("job.sbatch"),
        "cache_dir": proj.join("cache"),
        "batch_log": meta.join("logs").join(format!("hpc-compose-{job_id}.out")),
        "service_logs": { "app": job_dir.join("logs/app.log") },
        "config_snapshot_yaml": config_yaml
    });
    fs::write(
        jobs_dir.join(format!("{job_id}.json")),
        serde_json::to_string_pretty(&record).unwrap(),
    )
    .expect("write job record");
    fs::write(
        meta.join("latest.json"),
        serde_json::to_string_pretty(&record).unwrap(),
    )
    .expect("write latest");

    let host_json = serde_json::json!({
        "schema_version": 1,
        "captured_at": "2025-12-07T09:33:20Z",
        "hostname": spec.hostname,
        "kernel_release": "6.8.0",
        "slurm_version": "25.11.2",
        "gpu_driver_version": "560.35.03",
        "gpus": [{
            "index": "0",
            "uuid": "GPU-SECRET-UUID-0001",
            "name": spec.gpu_model,
            "memory_total_mib": 81920_u64
        }]
    });
    fs::write(
        job_dir.join("host.json"),
        serde_json::to_string_pretty(&host_json).unwrap(),
    )
    .expect("write host.json");

    let state_json = serde_json::json!({
        "state_schema_version": 1,
        "revision": 2,
        "updated_at_unix": 1765100060_u64,
        "backend": "slurm",
        "job_status": if spec.failed { "failed" } else { "completed" },
        "lifecycle_stage": "finished",
        "job_started_at": 1765100000_u64,
        "job_finished_at": 1765100060_u64,
        "services": [{
            "service_name": "app",
            "started_at": 1765100000_u64,
            "ready_at": 1765100005_u64,
            "finished_at": 1765100060_u64,
            "healthy": !spec.failed,
            "completed_successfully": !spec.failed,
            "last_exit_code": if spec.failed { 1 } else { 0 }
        }]
    });
    fs::write(
        job_dir.join("state.json"),
        serde_json::to_string_pretty(&state_json).unwrap(),
    )
    .expect("write state.json");

    let events = concat!(
        "{\"seq\":1,\"ts_unix\":1765100000,\"attempt\":0,\"kind\":\"job.started\"}\n",
        "{\"seq\":2,\"ts_unix\":1765100000,\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"model_load\",\"track\":\"main\",\"phase_iteration\":1}\n",
        "{\"seq\":3,\"ts_unix\":1765100015,\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"model_load\",\"track\":\"main\",\"phase_iteration\":1}\n",
        "{\"seq\":4,\"ts_unix\":1765100015,\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"eval\",\"track\":\"main\",\"phase_iteration\":1}\n",
        "{\"seq\":5,\"ts_unix\":1765100060,\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"eval\",\"track\":\"main\",\"phase_iteration\":1}\n",
    );
    fs::write(job_dir.join("events.jsonl"), events).expect("write events.jsonl");

    let meta_json = serde_json::json!({
        "interval_seconds": 5,
        "collectors": [
            {
                "name": "gpu",
                "enabled": true,
                "available": true,
                "coverage": {
                    "scope": "allocation",
                    "expected_nodes": 1,
                    "observed_nodes": 1,
                    "degraded": spec.with_outage,
                    "notes": []
                }
            },
            {
                "name": "cpu",
                "enabled": true,
                "available": true,
                "coverage": {
                    "scope": "allocation",
                    "expected_nodes": 1,
                    "observed_nodes": 1,
                    "degraded": false,
                    "notes": []
                }
            }
        ]
    });
    fs::write(
        metrics_dir.join("meta.json"),
        serde_json::to_string_pretty(&meta_json).unwrap(),
    )
    .expect("write meta.json");

    let ts_iso = |off: u64| -> String {
        let total_s = 20 + off;
        let min = 33 + total_s / 60;
        let sec = total_s % 60;
        format!("2025-12-07T09:{min:02}:{sec:02}Z")
    };
    let mut gpu_lines = String::new();
    let mut cpu_lines = String::new();
    let mut cov_lines = String::new();
    for step in (0..=60_u64).step_by(5) {
        let in_outage = spec.with_outage && (25..=40).contains(&step);
        let ts = 1765100000 + step;
        let iso = ts_iso(step);
        if in_outage {
            cov_lines.push_str(&format!(
                "{{\"sampled_at\":\"{iso}\",\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"unknown\",\"expected_nodes\":1,\"observed_nodes\":0,\"degraded\":true,\"reason\":\"sampler_timeout\"}}\n"
            ));
        } else {
            cov_lines.push_str(&format!(
                "{{\"sampled_at\":\"{iso}\",\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n"
            ));
            let util = if step < 15 { 2 } else { 85 };
            let pwr = if step < 15 { 40.0 } else { spec.power_w };
            gpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{iso}\",\"node\":\"{}\",\"index\":\"0\",\"uuid\":\"GPU-SECRET-UUID-0001\",\"name\":\"{}\",\"utilization_gpu\":\"{util}\",\"utilization_memory\":\"40\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"81920\",\"temperature_c\":\"55\",\"power_draw_w\":\"{pwr:.1}\",\"power_limit_w\":\"400.0\"}}\n",
                spec.hostname, spec.gpu_model
            ));
        }
        cpu_lines.push_str(&format!(
            "{{\"sampled_at\":\"{iso}\",\"node\":\"{}\",\"cpu_util_pct\":45.0}}\n",
            spec.hostname
        ));
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).expect("write gpu.jsonl");
    fs::write(metrics_dir.join("cpu.jsonl"), cpu_lines).expect("write cpu.jsonl");
    fs::write(metrics_dir.join("coverage.jsonl"), cov_lines).expect("write coverage.jsonl");
}

pub(crate) fn write_compose(tmpdir: &Path, name: &str, body: &str) -> PathBuf {
    let path = tmpdir.join(name);
    fs::write(&path, body).expect("write compose");
    path
}

pub(crate) fn runtime_plan(path: &Path) -> RuntimePlan {
    let spec = ComposeSpec::load(path).expect("load spec");
    let plan = build_plan(path, spec).expect("build plan");
    build_runtime_plan(&plan)
}

pub(crate) fn safe_cache_dir() -> tempfile::TempDir {
    let root = repo_root().join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&root).expect("cache root");
    tempfile::Builder::new()
        .prefix("case-")
        .tempdir_in(root)
        .expect("cache tempdir")
}

pub(crate) fn write_prepare_compose(tmpdir: &Path, cache_dir: &Path) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app dir");
    fs::write(tmpdir.join("app/main.py"), "print('hello')\n").expect("main.py");
    write_compose(
        tmpdir,
        "compose.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - -m
      - main
    prepare:
      commands:
        - pip install --no-cache-dir click
"#,
            cache_dir.display()
        ),
    )
}

pub(crate) fn write_example_compose(
    tmpdir: &Path,
    example_name: &str,
    cache_dir: &Path,
) -> PathBuf {
    let source = repo_root().join("examples").join(example_name);
    let body = fs::read_to_string(&source).expect("read example");
    if body.contains("${CACHE_DIR") {
        fs::write(
            tmpdir.join(".env"),
            format!("CACHE_DIR={}\n", cache_dir.display()),
        )
        .expect("write example .env");
    }
    let rewritten = body
        .replace(
            "/shared/$USER/hpc-compose-cache",
            &cache_dir.display().to_string(),
        )
        .replace(
            "/cluster/shared/hpc-compose-cache",
            &cache_dir.display().to_string(),
        );
    write_compose(tmpdir, example_name, &rewritten)
}

pub(crate) fn write_metrics_compose(tmpdir: &Path, cache_dir: &Path) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app dir");
    fs::write(tmpdir.join("app/main.py"), "print('hello')\n").expect("main.py");
    write_compose(
        tmpdir,
        "compose-metrics.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
  metrics:
    interval: 60s
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - main.py
"#,
            cache_dir.display()
        ),
    )
}

fn write_artifacts_compose_with_paths(
    tmpdir: &Path,
    cache_dir: &Path,
    collect_policy: &str,
    paths: &[&str],
) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app dir");
    fs::write(tmpdir.join("app/main.py"), "print('hello')\n").expect("main.py");
    let paths_yaml = paths
        .iter()
        .map(|path| format!("      - {path}"))
        .collect::<Vec<_>>()
        .join("\n");
    write_compose(
        tmpdir,
        &format!("compose-artifacts-{collect_policy}.yaml"),
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
  metrics:
    interval: 1s
  artifacts:
    collect: {}
    export_dir: ./results/${{SLURM_JOB_ID}}
    paths:
{}
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - main.py
"#,
            cache_dir.display(),
            collect_policy,
            paths_yaml
        ),
    )
}

pub(crate) fn write_artifacts_compose(
    tmpdir: &Path,
    cache_dir: &Path,
    collect_policy: &str,
) -> PathBuf {
    write_artifacts_compose_with_paths(
        tmpdir,
        cache_dir,
        collect_policy,
        &[
            "/hpc-compose/job/metrics/**",
            "/hpc-compose/job/missing/*.txt",
        ],
    )
}

pub(crate) fn write_mount_prepare_compose(tmpdir: &Path, cache_dir: &Path) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app dir");
    fs::create_dir_all(tmpdir.join("deps")).expect("deps dir");
    fs::write(tmpdir.join("app/main.py"), "print('hello')\n").expect("main.py");
    write_compose(
        tmpdir,
        "compose-mount.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - -m
      - main
    prepare:
      commands:
        - pip install --no-cache-dir click
      mounts:
        - ./deps:/deps
"#,
            cache_dir.display()
        ),
    )
}

pub(crate) fn write_env_compose(tmpdir: &Path, cache_dir: &Path) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app dir");
    fs::write(
        tmpdir.join(".env"),
        "SECRET_TOKEN=super-secret\nMESSAGE=hi-from-dotenv\n",
    )
    .expect("dotenv");
    write_compose(
        tmpdir,
        "compose-env.yaml",
        &format!(
            r#"
name: env-demo
slurm:
  job_name: env-demo
  time: "00:10:00"
  cache_dir: {}
services:
  app:
    image: python:3.11-slim
    volumes:
      - ./app:/workspace
    environment:
      SECRET_TOKEN: $SECRET_TOKEN
    command:
      - python
      - -c
      - print("${{MESSAGE}}")
"#,
            cache_dir.display()
        ),
    )
}
