use std::fs;
use std::path::{Path, PathBuf};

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
