//! Shared test fixtures and sharded unit test suite for `crate::output`.

mod common_and_boundaries;
mod hints_and_submit;
mod inspect;
mod jobs_and_remote;
mod stats;
mod status;
mod writers_and_entrypoints;

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use crate::job::{ServiceLogStatus, StepStats, SubmissionRecord};
use crate::planner::{ExecutionSpec, ImageSource, PreparedImageSpec, ServicePlacement};
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{RuntimeBackend, ServiceFailurePolicy, ServiceSlurmConfig};

fn runtime_service(
    source: ImageSource,
    runtime_image: PathBuf,
    prepare: Option<PreparedImageSpec>,
) -> crate::runtime_plan::RuntimeService {
    crate::runtime_plan::RuntimeService {
        read_only: false,
        name: "svc/name".into(),
        runtime_image,
        execution: ExecutionSpec::Shell("echo hi".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare,
        source,
    }
}

fn write_script(path: &Path, body: &str) {
    fs::write(path, body).expect("write script");
    let mut perms = fs::metadata(path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms).expect("chmod");
}

fn strip_ansi(text: &str) -> String {
    super::layout::strip_ansi_escapes(text).into_owned()
}

fn write_fake_enroot(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("fake-enroot.sh");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
cmd="${1:-}"
shift || true
case "$cmd" in
  import)
    output=""
    while (($#)); do
      case "$1" in
        -o|--output) output="$2"; shift 2 ;;
        *) shift ;;
      esac
    done
    mkdir -p "$(dirname "$output")"
    touch "$output"
    ;;
  create)
    name=""
    while (($#)); do
      case "$1" in
        -n|--name) name="$2"; shift 2 ;;
        -f|--force) shift ;;
        *) shift ;;
      esac
    done
    mkdir -p "$ENROOT_DATA_PATH/$name"
    ;;
  start) exit 0 ;;
  export)
    output=""
    while (($#)); do
      case "$1" in
        -o|--output) output="$2"; shift 2 ;;
        -f|--force) shift ;;
        *) shift ;;
      esac
    done
    mkdir -p "$(dirname "$output")"
    touch "$output"
    ;;
  remove) exit 0 ;;
esac
"#,
    );
    path
}

fn write_fake_sbatch(tmpdir: &Path, success: bool) -> PathBuf {
    let path = tmpdir.join(if success { "sbatch-ok" } else { "sbatch-fail" });
    let body = if success {
        "#!/bin/bash\nset -euo pipefail\necho 'Submitted batch job 54321'\n"
    } else {
        "#!/bin/bash\nset -euo pipefail\necho 'boom' >&2\nexit 2\n"
    };
    write_script(&path, body);
    path
}

fn write_fake_srun(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("srun");
    write_script(
        &path,
        "#!/bin/bash\nset -euo pipefail\nif [[ \"${1:-}\" == \"--help\" ]]; then echo 'usage --container-image'; fi\n",
    );
    path
}

fn write_compose(tmpdir: &Path, body: &str) -> PathBuf {
    let path = tmpdir.join("compose.yaml");
    fs::write(&path, body).expect("compose");
    path
}

fn safe_cache_dir() -> tempfile::TempDir {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&root).expect("cache root");
    tempfile::Builder::new()
        .prefix("case-")
        .tempdir_in(root)
        .expect("cache tempdir")
}

fn write_valid_compose(tmpdir: &Path, cache_dir: &Path) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app");
    fs::write(tmpdir.join("app/main.py"), "print('hi')\n").expect("main.py");
    write_compose(
        tmpdir,
        &format!(
            r#"
name: demo
slurm:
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
        - pip install click
"#,
            cache_dir.display()
        ),
    )
}

fn submission_record(tmpdir: &Path, plan: &RuntimePlan, job_id: &str) -> SubmissionRecord {
    crate::job::build_submission_record(
        &tmpdir.join("compose.yaml"),
        tmpdir,
        &tmpdir.join("job.sbatch"),
        plan,
        job_id,
    )
    .expect("record")
}

fn sample_step() -> StepStats {
    let mut alloc_tres_map = BTreeMap::new();
    alloc_tres_map.insert("gres/gpu".into(), "1".into());
    let mut usage_tres_map = BTreeMap::new();
    usage_tres_map.insert("gres/gpuutil".into(), "87".into());
    usage_tres_map.insert("gres/gpumem".into(), "4096M".into());
    StepStats {
        step_id: "12345.0".into(),
        ntasks: "1".into(),
        ave_cpu: "00:00:03".into(),
        ave_rss: "128M".into(),
        max_rss: "256M".into(),
        alloc_tres: "cpu=1,gres/gpu=1".into(),
        tres_usage_in_ave: "cpu=00:00:03,gres/gpuutil=87,gres/gpumem=4096M".into(),
        alloc_tres_map,
        usage_tres_in_ave_map: usage_tres_map,
        gpu_count: Some("1".into()),
        gpu_util: Some("87".into()),
        gpu_mem: Some("4096M".into()),
    }
}

fn sample_service_status(path: PathBuf) -> ServiceLogStatus {
    ServiceLogStatus {
        service_name: "svc/name".into(),
        path,
        present: false,
        updated_at: None,
        updated_age_seconds: None,
        log_path: None,
        step_name: None,
        launch_index: None,
        launcher_pid: None,
        healthy: None,
        completed_successfully: None,
        readiness_configured: None,
        status: None,
        failure_policy_mode: None,
        restart_count: None,
        max_restarts: None,
        window_seconds: None,
        max_restarts_in_window: None,
        restart_failures_in_window: None,
        last_exit_code: None,
        started_at: None,
        ready_at: None,
        finished_at: None,
        stop_reason: None,
        duration_seconds: None,
        assertions: None,
        placement_mode: None,
        nodes: None,
        ntasks: None,
        ntasks_per_node: None,
        nodelist: None,
    }
}

fn commit_prepared_image(service: &RuntimeService) {
    let prepare = service.prepare.as_ref().expect("prepare");
    crate::cache::upsert_prepared_manifest(
        &service.runtime_image,
        &service.name,
        &service.source,
        &crate::runtime_plan::prepared_image_cache_key(service, prepare, RuntimeBackend::Pyxis),
        prepare,
    )
    .expect("prepared manifest");
}

/// Lines with runs of whitespace collapsed, so table assertions do not depend
/// on column widths.
fn normalized_lines(text: &str) -> Vec<String> {
    text.lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect()
}

/// Value of the first aligned `key:  value` line, with surrounding padding
/// removed, so assertions do not depend on the key column width.
fn kv_value(text: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}:");
    text.lines().find_map(|line| {
        line.trim_start()
            .strip_prefix(&prefix)
            .map(|value| value.trim().to_string())
    })
}
