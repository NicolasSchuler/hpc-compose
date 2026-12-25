use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use crate::support::*;
use hpc_compose::job::{
    GitProvenance, JobProvenance, SubmissionBackend, SubmissionKind, SubmissionRecord,
    SubmissionRecordBuildOptions, artifact_manifest_path_for_record,
    artifact_payload_dir_for_record, build_submission_record,
    build_submission_record_with_backend_and_options, build_submission_record_with_options,
    latest_record_path_for, load_submission_record, remove_submission_record,
    state_path_for_record, write_submission_record,
};
use hpc_compose::render::log_file_name_for_service;
use serde_json::Value;

fn replace_submission_record_for_test(
    mut record: SubmissionRecord,
    update: impl FnOnce(&mut SubmissionRecord),
) -> SubmissionRecord {
    remove_submission_record(&record).expect("remove original test record");
    update(&mut record);
    write_submission_record(&record).expect("write replacement test record");
    record
}

fn write_failing_tool(tmpdir: &Path, name: &str, log_path: &Path) -> PathBuf {
    let path = tmpdir.join(name);
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
printf '%s\n' "$0 $*" >> '{}'
exit 42
"#,
            log_path.display()
        ),
    );
    path
}

fn write_static_advisory_compose(tmpdir: &Path, cache_dir: &Path) -> PathBuf {
    write_compose(
        tmpdir,
        "static-advisories.yaml",
        &format!(
            r#"name: static-advisories
slurm:
  time: '00:10:00'
  cache_dir: {}
  nodes: 1
  ntasks: 1
  cpus_per_task: 4
  gpus: 1
services:
  bootstrap:
    image: python:3.11-slim
    command: /bin/true
    environment:
      OMP_NUM_THREADS: '4'
      OMP_PROC_BIND: close
    readiness:
      type: sleep
      duration: 1
    slurm:
      ntasks: 1
      cpus_per_task: 3
      gpus: 1
    prepare:
      commands:
        - echo prepared
  worker:
    image: python:3.11-slim
    command: /bin/true
    depends_on:
      bootstrap:
        condition: service_healthy
    slurm:
      ntasks: 1
      cpus_per_task: 3
      gpus: 1
"#,
            cache_dir.display()
        ),
    )
}

fn static_notice_counts(output: &std::process::Output) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for line in stderr_text(output).lines().filter(|line| !line.is_empty()) {
        let notice: Value = serde_json::from_str(line)
            .unwrap_or_else(|error| panic!("stderr must contain JSON notices: {error}: {line}"));
        if let Some(code) = notice["code"].as_str()
            && matches!(code, "HPC010" | "HPC011" | "HPC012" | "HPC013" | "HPC014")
        {
            assert_eq!(notice["level"], "warning");
            *counts.entry(code.to_string()).or_default() += 1;
        }
    }
    counts
}

#[cfg(target_os = "linux")]
fn wait_for_service_assertion_status(
    cwd: &Path,
    compose: &Path,
    job_id: &str,
    service_name: &str,
    expected: &str,
) -> Value {
    let mut last = Value::Null;
    for _ in 0..80 {
        let status = run_cli(
            cwd,
            &[
                "status",
                "-f",
                compose.to_str().expect("path"),
                "--job-id",
                job_id,
                "--format",
                "json",
            ],
        );
        assert_success(&status);
        last = serde_json::from_str(&stdout_text(&status)).expect("status json");
        let observed = last["services"]
            .as_array()
            .and_then(|services| {
                services
                    .iter()
                    .find(|service| service["service_name"].as_str() == Some(service_name))
            })
            .and_then(|service| service["assertions"]["status"].as_str());
        if observed == Some(expected) {
            return last;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("assertion status did not become {expected}: {last:#}");
}

#[test]
fn up_command_runs_end_to_end_with_fake_tools() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch_log = tmpdir.path().join("sbatch.log");
    let sbatch = write_fake_sbatch_with_log(tmpdir.path(), &sbatch_log);
    let script_out = tmpdir.path().join("submit.sbatch");

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let submit_stdout = stdout_text(&submit);
    let submit_stderr = stderr_text(&submit);
    assert!(submit_stderr.contains("[run] Running preflight checks"));
    assert!(submit_stderr.contains("[done] Preparing runtime artifacts"));
    assert!(submit_stderr.contains("[done] Rendering submission script"));
    assert!(submit_stderr.contains("[done] Submitting job to Slurm"));
    assert_submitted(&submit, "12345");
    assert_eq!(
        kv_value(&submit_stdout, "script").as_deref(),
        Some(script_out.to_str().expect("path"))
    );
    assert!(
        kv_value(&submit_stdout, "logs").is_some_and(|logs| logs.ends_with("/12345/logs/")),
        "{submit_stdout}"
    );
    assert!(script_out.exists());
    assert!(plan.ordered_services[0].runtime_image.exists());
}

#[test]
fn batch_signal_is_forwarded_to_the_running_service_step() {
    use std::os::unix::process::CommandExt;
    use std::time::Instant;

    fn wait_until(timeout: Duration, mut done: impl FnMut() -> bool) -> bool {
        let started = Instant::now();
        while started.elapsed() < timeout {
            if done() {
                return true;
            }
            thread::sleep(Duration::from_millis(10));
        }
        done()
    }

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  cache_dir: {}
  time: "00:10:00"
  signal:
    name: USR1
    at: 60
    shell: batch
services:
  app:
    image: {}
    command: /bin/true
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let started = tmpdir.path().join("srun.started");
    let signals = tmpdir.path().join("srun.signals");
    let stop = tmpdir.path().join("srun.stop");
    // The service step stands in for srun: it records the signals it receives
    // and runs until the test lets it finish. Other srun calls return at once.
    let srun = tmpdir.path().join("srun");
    write_script(
        &srun,
        &format!(
            r#"#!/bin/bash
if [[ "${{1:-}}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
if [[ " $* " != *"--job-name=hpc-compose:app"* ]]; then
  exit 0
fi
trap 'echo USR1 >> {signals}' USR1
touch {started}
while [[ ! -e {stop} ]]; do sleep 0.02; done
exit 0
"#,
            signals = shell_quote(&signals.display().to_string()),
            started = shell_quote(&started.display().to_string()),
            stop = shell_quote(&stop.display().to_string()),
        ),
    );
    write_fake_scontrol(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let script = tmpdir.path().join("job.sbatch");
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let mut path_entries = vec![tmpdir.path().to_path_buf()];
    if let Some(existing_path) = std::env::var_os("PATH") {
        path_entries.extend(std::env::split_paths(&existing_path));
    }
    let path = std::env::join_paths(path_entries).expect("test PATH");
    // Run the rendered script as Slurm would and deliver the B: signal to the
    // batch shell only; the forwarding trap must relay it to the step.
    let mut child = Command::new(test_bash_path())
        .arg(&script)
        .current_dir(tmpdir.path())
        .env("PATH", &path)
        .env("SLURM_JOB_ID", "12345")
        .env("SLURM_JOB_NODELIST", "node01")
        .env("SLURM_SUBMIT_DIR", tmpdir.path())
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .expect("spawn batch script");
    let kill_job = |pid: u32| unsafe {
        libc::kill(-(pid as i32), libc::SIGKILL);
    };
    if !wait_until(Duration::from_secs(30), || started.exists()) {
        kill_job(child.id());
        panic!("service step never started");
    }
    unsafe {
        libc::kill(child.id() as i32, libc::SIGUSR1);
    }
    let delivered = wait_until(Duration::from_secs(10), || {
        fs::read_to_string(&signals).is_ok_and(|text| text.contains("USR1"))
    });
    let still_running = child.try_wait().expect("poll batch script").is_none();
    fs::write(&stop, "").expect("release step");
    let finished = wait_until(Duration::from_secs(30), || {
        child.try_wait().expect("poll batch script").is_some()
    });
    if !finished {
        kill_job(child.id());
    }
    let status = child.wait().expect("wait batch script");
    assert!(
        delivered,
        "USR1 sent to the batch shell must reach the srun step"
    );
    assert!(still_running, "forwarding the signal must not end the job");
    assert!(
        status.success(),
        "job must complete after the step exits: {status:?}"
    );
}

#[test]
fn up_print_endpoints_surfaces_readiness_endpoints_in_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().display();
    let compose = tmpdir.path().join("endpoints.yaml");
    fs::write(
        &compose,
        format!(
            r#"name: endpoints-test
slurm:
  cache_dir: {cache_dir}
  time: "00:10:00"
services:
  api:
    image: docker://python:3.12
    command: ["true"]
    readiness:
      type: tcp
      port: 8000
  dash:
    image: docker://python:3.12
    command: ["true"]
    readiness:
      type: http
      url: "http://127.0.0.1:6006"
  worker:
    image: docker://python:3.12
    command: ["true"]
    readiness:
      type: sleep
      duration: 1
"#
        ),
    )
    .expect("write compose");

    // With --print-endpoints: TCP/HTTP endpoints + next_commands are populated;
    // Sleep readiness is excluded. Dry-run keeps it static (no scheduler).
    let out = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--dry-run",
            "--format",
            "json",
            "--print-endpoints",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&out);
    let json: Value = serde_json::from_str(&stdout_text(&out)).expect("up json");
    let endpoints = json["endpoints"].as_array().expect("endpoints array");
    let names: Vec<&str> = endpoints
        .iter()
        .filter_map(|e| e["service"].as_str())
        .collect();
    assert!(names.contains(&"api"), "tcp endpoint present: {json:#}");
    assert!(names.contains(&"dash"), "http endpoint present: {json:#}");
    assert!(
        !names.contains(&"worker"),
        "sleep readiness excluded: {json:#}"
    );
    let api = endpoints
        .iter()
        .find(|e| e["service"] == "api")
        .expect("api endpoint");
    assert_eq!(api["port"], 8000);
    let dash = endpoints
        .iter()
        .find(|e| e["service"] == "dash")
        .expect("dash endpoint");
    assert_eq!(dash["port"], 6006);
    assert_eq!(dash["host"], "127.0.0.1");
    assert_eq!(dash["url"], "http://127.0.0.1:6006");
    assert!(
        json["next_commands"]
            .as_array()
            .is_some_and(|c| !c.is_empty()),
        "next_commands non-empty: {json:#}"
    );
    assert_eq!(json["submitted"], false);
    assert!(json["job_id"].is_null());

    // Without --print-endpoints: keys are omitted (default JSON shape unchanged).
    let plain = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--dry-run",
            "--format",
            "json",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&plain);
    let plain_json: Value = serde_json::from_str(&stdout_text(&plain)).expect("plain json");
    assert!(
        plain_json.get("endpoints").is_none(),
        "endpoints omitted by default: {plain_json:#}"
    );
    assert!(
        plain_json.get("next_commands").is_none(),
        "next_commands omitted by default: {plain_json:#}"
    );

    // Text dry-run ends with the resources the job would request.
    let text = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--dry-run",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&text);
    let stdout = stdout_text(&text);
    assert!(stdout.contains("Allocation"), "{stdout}");
    assert!(stdout.contains("services"), "{stdout}");
    assert!(
        !stderr_text(&text).contains("Allocation"),
        "{}",
        stderr_text(&text)
    );
}

#[test]
fn alloc_exports_hpc_compose_environment_inside_salloc() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: alloc-demo
slurm:
  cache_dir: {}
  job_name: alloc-demo
  nodes: 2
  cpus_per_task: 2
  time: "00:10:00"
  reservation: dev
services:
  app:
    image: {}
    command: ["echo", "ok"]
    environment:
      OMP_NUM_THREADS: '4'
    slurm:
      cpus_per_task: 2
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let salloc_log = tmpdir.path().join("salloc.args");
    let salloc = tmpdir.path().join("salloc");
    write_script(
        &salloc,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" > '{}'
while [[ $# -gt 0 && "$1" == --* ]]; do
  shift
done
export SLURM_JOB_ID=777
export SLURM_JOB_NODELIST='node01,node02'
export SLURM_JOB_NUM_NODES=2
export SLURM_SUBMIT_DIR="$PWD"
PATH="{}:$PATH"
exec "$@"
"#,
            salloc_log.display(),
            tmpdir.path().display()
        ),
    );
    let scontrol = write_fake_scontrol(tmpdir.path());
    let env_log = tmpdir.path().join("alloc.env");
    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "alloc",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--salloc-bin",
            salloc.to_str().expect("path"),
            "--scontrol-bin",
            scontrol.to_str().expect("path"),
            "--",
            "bash",
            "-lc",
            &format!(
                "printf '%s|%s|%s|%s|%s\\n' \"$HPC_COMPOSE_ALLOCATION\" \"$HPC_COMPOSE_COMPOSE_FILE\" \"$HPC_COMPOSE_CACHE_DIR\" \"$HPC_COMPOSE_NODE_COUNT\" \"$HPC_COMPOSE_PRIMARY_NODE\" > '{}'",
                env_log.display()
            ),
        ],
        &[("SBATCH_GPUS", "9")],
    );
    assert_success(&output);
    let args = fs::read_to_string(salloc_log).expect("salloc args");
    assert!(args.contains("--job-name=alloc-demo"));
    assert!(args.contains("--nodes=2"));
    assert!(args.contains("--time=00:10:00"));
    assert!(args.contains("--reservation=dev"));
    let env = fs::read_to_string(env_log).expect("alloc env");
    assert!(env.contains("1|"));
    assert!(env.contains(compose.to_str().expect("compose")));
    assert!(env.contains(cache_dir.to_str().expect("cache")));
    assert!(env.contains("|2|node01"));
    assert_eq!(stderr_text(&output).matches("HPC012").count(), 1);
    assert!(!stderr_text(&output).contains("HPC014"));
}

#[test]
fn alloc_rejects_array_and_scheduler_dependency_before_salloc() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let salloc_called = tmpdir.path().join("salloc.called");
    let salloc = tmpdir.path().join("salloc");
    write_script(
        &salloc,
        &format!(
            "#!/bin/bash\nset -euo pipefail\ntouch '{}'\nexit 0\n",
            salloc_called.display()
        ),
    );

    let array_compose = write_compose(
        tmpdir.path(),
        "array.yaml",
        &format!(
            r#"
slurm:
  array: 0-3
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let array = run_cli(
        tmpdir.path(),
        &[
            "alloc",
            "-f",
            array_compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--salloc-bin",
            salloc.to_str().expect("path"),
            "--",
            "/bin/true",
        ],
    );
    assert_failure(&array);
    assert!(stderr_text(&array).contains("alloc does not support slurm.array"));
    assert!(!salloc_called.exists());

    let dependency_compose = write_compose(
        tmpdir.path(),
        "dependency.yaml",
        &format!(
            r#"
slurm:
  dependency: "12345"
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let dependency = run_cli(
        tmpdir.path(),
        &[
            "alloc",
            "-f",
            dependency_compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--salloc-bin",
            salloc.to_str().expect("path"),
            "--",
            "/bin/true",
        ],
    );
    assert_failure(&dependency);
    assert!(stderr_text(&dependency).contains("alloc does not support Slurm job dependencies"));
    assert!(!salloc_called.exists());
}

#[test]
fn alloc_rejects_singleton_dependency_before_salloc() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let salloc_called = tmpdir.path().join("salloc.called");
    let salloc = tmpdir.path().join("salloc-singleton");
    write_script(
        &salloc,
        &format!(
            "#!/bin/bash\nset -euo pipefail\ntouch '{}'\nexit 0\n",
            salloc_called.display()
        ),
    );
    let compose = write_compose(
        tmpdir.path(),
        "singleton.yaml",
        &format!(
            r#"
slurm:
  dependency: singleton
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "alloc",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--salloc-bin",
            salloc.to_str().expect("path"),
            "--",
            "/bin/true",
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("alloc does not support Slurm job dependencies"));
    assert!(!salloc_called.exists());
}

#[test]
fn run_service_inside_allocation_uses_srun_without_sbatch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: run-alloc
slurm:
  cache_dir: {}
  cpus_per_task: 2
services:
  app:
    image: {}
    command: ["echo", "base"]
    environment:
      OMP_NUM_THREADS: '4'
    slurm:
      cpus_per_task: 2
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let srun_log = tmpdir.path().join("srun.log");
    let srun = write_fake_srun_capture(tmpdir.path(), &srun_log);
    let sbatch_called = tmpdir.path().join("sbatch.called");
    let sbatch = tmpdir.path().join("sbatch");
    write_script(
        &sbatch,
        &format!(
            "#!/bin/bash\nset -euo pipefail\ntouch '{}'\necho 'Submitted batch job 999'\n",
            sbatch_called.display()
        ),
    );
    let mut path_entries = vec![tmpdir.path().to_path_buf()];
    let bash_path = test_bash_path();
    if let Some(bash_dir) = bash_path.parent() {
        path_entries.push(bash_dir.to_path_buf());
    }
    if let Some(existing_path) = std::env::var_os("PATH") {
        path_entries.extend(std::env::split_paths(&existing_path));
    }
    let path = std::env::join_paths(path_entries)
        .expect("test PATH")
        .to_string_lossy()
        .into_owned();
    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "run",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "app",
            "--",
            "echo",
            "hello",
        ],
        &[
            ("HPC_COMPOSE_ALLOCATION", "1"),
            ("SBATCH_GPUS", "9"),
            ("SLURM_JOB_ID", "777"),
            ("SLURM_JOB_NODELIST", "node01"),
            ("SLURM_SUBMIT_DIR", tmpdir.path().to_str().expect("tmp")),
            ("PATH", &path),
        ],
    );
    assert_success(&output);
    assert!(
        stdout_text(&output).contains(" Job 777 started in the active allocation  ("),
        "{}",
        stdout_text(&output)
    );
    assert_eq!(stderr_text(&output).matches("HPC012").count(), 1);
    assert!(!stderr_text(&output).contains("HPC014"));
    assert!(
        !sbatch_called.exists(),
        "sbatch should not be called inside alloc"
    );
    assert!(
        fs::read_to_string(srun_log)
            .expect("srun log")
            .contains("hpc-compose:app")
    );
    let record = load_submission_record(&compose, Some("777")).expect("run record");
    assert_eq!(record.kind, SubmissionKind::Run);
    assert_eq!(record.job_id, "777");
}

#[test]
fn status_array_merges_squeue_and_sacct_rows() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: array-demo
slurm:
  cache_dir: {}
  array: "7-8"
services:
  app:
    image: {}
    command: ["echo", "task"]
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let plan = runtime_plan(&compose);
    let record = build_submission_record_with_options(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("array.sbatch"),
        &plan,
        "12345",
        &SubmissionRecordBuildOptions {
            slurm_array: Some("7-8".into()),
            ..SubmissionRecordBuildOptions::default()
        },
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    let squeue = tmpdir.path().join("squeue-array");
    write_script(
        &squeue,
        r#"#!/bin/bash
set -euo pipefail
if [[ "$*" == *"--array"* ]]; then
  printf '12345_7|RUNNING|00:01:00|node01\n12345_8|PENDING|00:00:00|(Priority)\n'
else
  printf 'RUNNING|None|2026-04-06T10:05:00\n'
fi
"#,
    );
    let sacct = tmpdir.path().join("sacct-array");
    write_script(
        &sacct,
        r#"#!/bin/bash
set -euo pipefail
if [[ "$*" == *"--array"* ]]; then
  printf '12345_7|COMPLETED|0:0|60\n12345_8|FAILED|1:0|30\n'
else
  printf 'RUNNING|2026-04-06T10:00:00|2026-04-06T10:05:00|None\n'
fi
"#,
    );
    let output = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--array",
            "--job-id",
            "12345_7",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let json: Value = serde_json::from_str(&stdout_text(&output)).expect("status json");
    assert_eq!(json["array"]["parent_job_id"], Value::from("12345"));
    assert_eq!(json["array"]["filtered_task_id"], Value::from(7));
    assert_eq!(json["array"]["tasks"].as_array().expect("tasks").len(), 1);
    assert_eq!(json["array"]["tasks"][0]["state"], Value::from("RUNNING"));
    assert_eq!(json["array"]["tasks"][0]["source"], Value::from("squeue"));
}

#[test]
fn status_and_stats_degrade_when_scheduler_commands_are_missing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: missing-tools
slurm:
  cache_dir: {}
services:
  app:
    image: {}
    command: ["echo", "task"]
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    let missing_squeue = tmpdir.path().join("missing-squeue");
    let missing_sacct = tmpdir.path().join("missing-sacct");
    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            missing_squeue.to_str().expect("path"),
            "--sacct-bin",
            missing_sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    assert!(stdout_text(&status).contains("not available"));

    let running_squeue = tmpdir.path().join("squeue-running");
    write_script(
        &running_squeue,
        "#!/bin/bash\nset -euo pipefail\nprintf 'RUNNING|None|2026-04-06T10:05:00\\n'\n",
    );
    let missing_sstat = tmpdir.path().join("missing-sstat");
    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            running_squeue.to_str().expect("path"),
            "--sacct-bin",
            missing_sacct.to_str().expect("path"),
            "--sstat-bin",
            missing_sstat.to_str().expect("path"),
        ],
    );
    assert_success(&stats);
    assert!(stdout_text(&stats).contains("sstat not available"));
}

#[test]
fn status_reads_scheduler_times_in_utc_when_the_caller_runs_in_another_time_zone() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: scheduler-time-zone
slurm:
  cache_dir: {}
  time: "01:00:00"
services:
  app:
    image: {}
    command: ["echo", "task"]
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    // Like the real tools, the fake scheduler prints times in the zone and
    // format its environment asks for: UTC with a trailing `Z` only when both
    // `TZ=UTC` and the ISO `SLURM_TIME_FORMAT` are set, otherwise the same
    // instants as zone-less local time at UTC+14.
    let zone_aware_times = r#"if [[ "${TZ:-}" == "UTC" && "${SLURM_TIME_FORMAT:-}" == "%Y-%m-%dT%H:%M:%SZ" ]]; then
  eligible='2026-04-10T11:00:00Z'
  start='2026-04-10T12:00:00Z'
else
  eligible='2026-04-11T01:00:00'
  start='2026-04-11T02:00:00'
fi
"#;
    let squeue_running = tmpdir.path().join("squeue-running");
    write_script(
        &squeue_running,
        &format!(
            "#!/bin/bash\nset -euo pipefail\n{zone_aware_times}printf 'RUNNING|None|%s\\n' \"$start\"\n"
        ),
    );
    let squeue_empty = tmpdir.path().join("squeue-empty");
    write_script(&squeue_empty, "#!/bin/bash\nexit 0\n");
    let sacct_running = tmpdir.path().join("sacct-running");
    write_script(
        &sacct_running,
        &format!(
            "#!/bin/bash\nset -euo pipefail\n{zone_aware_times}printf 'RUNNING|%s|%s|None\\n' \"$eligible\" \"$start\"\n"
        ),
    );

    // The start is read from squeue first, and from sacct when the job is not
    // in the queue listing; both go through the same pinned environment.
    for (squeue, expected_source) in [(&squeue_running, "squeue"), (&squeue_empty, "sacct")] {
        let status = run_cli_with_env(
            tmpdir.path(),
            &[
                "status",
                "-f",
                compose.to_str().expect("path"),
                "--format",
                "json",
                "--squeue-bin",
                squeue.to_str().expect("path"),
                "--sacct-bin",
                sacct_running.to_str().expect("path"),
            ],
            &[
                ("TZ", "Pacific/Kiritimati"),
                ("SLURM_TIME_FORMAT", "relative"),
            ],
        );
        assert_success(&status);
        let value: Value = serde_json::from_str(&stdout_text(&status)).expect("status json");
        assert_eq!(value["scheduler"]["state"], Value::from("RUNNING"));
        assert_eq!(value["scheduler"]["source"], Value::from(expected_source));
        assert_eq!(
            value["queue_diagnostics"]["start_time"],
            Value::from("2026-04-10T12:00:00Z"),
            "{expected_source} start time"
        );
        // 2026-04-10T12:00:00Z, not fourteen hours later.
        assert_eq!(
            value["job_started_at_unix"],
            Value::from(1_775_822_400_u64),
            "{expected_source} job start"
        );
    }
}

#[test]
fn status_and_stats_surface_idle_resource_watchdog_warning() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: watchdog-demo
slurm:
  cache_dir: {}
  metrics:
    interval: 60
  watchdog:
    grace_period: 1
    gpu:
      window: 120
      compute_below_pct: 2
      memory_resident_above_pct: 20
    cpu:
      window: 120
      compute_below_pct: 5
      memory_resident_above_pct: 20
services:
  app:
    image: {}
    command: ["python", "train.py"]
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--no-preflight",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let record = load_submission_record(&compose, Some("12345")).expect("record");
    replace_submission_record_for_test(record, |record| record.submitted_at = 1);

    let now_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock")
        .as_secs();
    let format_utc = |unix_secs: u64, with_z: bool| -> String {
        let days = (unix_secs / 86_400) as i64;
        let rem = unix_secs % 86_400;
        let hour = rem / 3_600;
        let minute = (rem % 3_600) / 60;
        let second = rem % 60;
        let z = days + 719_468;
        let era = z.div_euclid(146_097);
        let doe = (z - era * 146_097) as u64;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let y = (yoe as i64) + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = doy - (153 * mp + 2) / 5 + 1;
        let month = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = y + i64::from(month <= 2);
        let suffix = if with_z { "Z" } else { "" };
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}{suffix}")
    };
    let start_slurm = format_utc(now_unix.saturating_sub(120), false);
    let t0_rfc3339 = format_utc(now_unix.saturating_sub(60), true);
    let t1_rfc3339 = format_utc(now_unix, true);

    let metrics_dir = tmpdir.path().join(".hpc-compose/12345/metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        metrics_dir.join("meta.json"),
        format!(
            r#"{{
  "interval_seconds": 60,
  "collectors": [
    {{"name":"gpu","enabled":true,"available":true,"note":null,"last_sampled_at":"{t1_rfc3339}"}},
    {{"name":"cpu","enabled":true,"available":true,"note":null,"last_sampled_at":"{t1_rfc3339}"}},
    {{"name":"slurm","enabled":true,"available":true,"note":null,"last_sampled_at":"{t1_rfc3339}"}}
  ]
}}"#
        ),
    )
    .expect("meta");
    fs::write(
        metrics_dir.join("gpu.jsonl"),
        format!(
            "\
{{\"sampled_at\":\"{t0_rfc3339}\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"99\",\"memory_used_mib\":\"30000\",\"memory_total_mib\":\"40000\"}}\n\
{{\"sampled_at\":\"{t1_rfc3339}\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"99\",\"memory_used_mib\":\"30000\",\"memory_total_mib\":\"40000\"}}\n"
        ),
    )
    .expect("gpu metrics");
    fs::write(
        metrics_dir.join("cpu.jsonl"),
        format!(
            "\
{{\"sampled_at\":\"{t0_rfc3339}\",\"node\":\"node01\",\"cpu_util_pct\":50.0,\"core_count\":8,\"loadavg_1m\":4.0}}\n\
{{\"sampled_at\":\"{t1_rfc3339}\",\"node\":\"node01\",\"cpu_util_pct\":50.0,\"core_count\":8,\"loadavg_1m\":4.0}}\n"
        ),
    )
    .expect("cpu metrics");
    fs::write(
        metrics_dir.join("slurm.jsonl"),
        format!(
            "\
{{\"sampled_at\":\"{t0_rfc3339}\",\"step_id\":\"12345.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:30\",\"ave_rss\":\"4000M\",\"max_rss\":\"4000M\",\"alloc_tres\":\"cpu=8,mem=64G,gres/gpu=1\",\"tres_usage_in_ave\":\"cpu=00:00:30\"}}\n\
{{\"sampled_at\":\"{t1_rfc3339}\",\"step_id\":\"12345.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:30\",\"ave_rss\":\"4000M\",\"max_rss\":\"4000M\",\"alloc_tres\":\"cpu=8,mem=64G,gres/gpu=1\",\"tres_usage_in_ave\":\"cpu=00:00:30\"}}\n"
        ),
    )
    .expect("slurm metrics");

    let squeue_state = tmpdir.path().join("watchdog-squeue.state");
    fs::write(
        &squeue_state,
        format!("STATE=RUNNING\nREASON=None\nSTART={start_slurm}\n"),
    )
    .expect("squeue state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct_state = tmpdir.path().join("watchdog-sacct.state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("watchdog-sstat.output");
    fs::write(&sstat_output, "").expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    let status_json: Value = serde_json::from_str(&stdout_text(&status)).expect("status json");
    assert_eq!(
        status_json["telemetry_coverage"][0]["coverage"]["scope"],
        Value::from("unknown")
    );
    assert_eq!(status_json["watchdog"]["status"], Value::from("warning"));
    assert!(
        status_json["watchdog"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("resident VRAM"))
    );
    let gpu = status_json["watchdog"]["observations"]
        .as_array()
        .expect("observations")
        .iter()
        .find(|item| item["resource"] == "gpu")
        .expect("gpu observation");
    assert_eq!(gpu["classification"], Value::from("resident_idle"));
    assert_eq!(gpu["memory_signal"], Value::from("gpu_memory_used_total"));

    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
            "--sstat-bin",
            sstat.to_str().expect("path"),
        ],
    );
    assert_success(&stats);
    let stats_stdout = stdout_text(&stats);
    assert!(stats_stdout.contains("Watchdog:"));
    assert!(stats_stdout.contains("gpu: resident_idle"));
    assert!(stats_stdout.contains("resident VRAM"));
    // The watchdog reads its thresholds from the submit-time config snapshot;
    // a snapshot that does not load back silently switches to the current spec.
    let stats_stderr = stderr_text(&stats);
    assert!(
        !stats_stdout.contains("snapshot unavailable")
            && !stats_stderr.contains("snapshot unavailable"),
        "watchdog fell back to the current spec:\nstdout:\n{stats_stdout}\nstderr:\n{stats_stderr}"
    );
}

#[test]
fn concurrent_up_invocations_for_same_spec_fail_fast_on_lock() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: lock-demo
slurm:
  cache_dir: {}
services:
  app:
    image: {}
    command: ["echo", "ok"]
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let sbatch = tmpdir.path().join("sbatch-slow");
    let sbatch_started = tmpdir.path().join("sbatch.started");
    let sbatch_release = tmpdir.path().join("sbatch.release");
    // Hold the first `up` inside sbatch via a sentinel handshake until the
    // second `up` observes the submission lock and fails fast.
    write_script(
        &sbatch,
        &format!(
            "#!/bin/bash\nset -euo pipefail\n: > '{}'\nn=0\nwhile [[ ! -e '{}' ]] && (( n < 250 )); do sleep 0.02; n=$((n + 1)); done\necho 'Submitted batch job 12345'\n",
            sbatch_started.display(),
            sbatch_release.display(),
        ),
    );
    let first = Command::new(bin_path())
        .current_dir(tmpdir.path())
        .args([
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn first up");
    for _ in 0..200 {
        if sbatch_started.exists() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert!(sbatch_started.exists(), "first up never reached sbatch");
    let second = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    fs::write(&sbatch_release, "").expect("release first sbatch");
    assert_failure(&second);
    assert!(stderr_text(&second).contains("another hpc-compose up appears to be running"));
    let first_output = first.wait_with_output().expect("first output");
    assert_success(&first_output);
}

#[test]
fn submit_passes_burst_buffer_directives_to_sbatch_script() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r##"
slurm:
  cache_dir: {}
  burst_buffer:
    directives:
      - "#BB create_persistent name=data capacity=100G"
      - "#DW jobdw capacity=10GB access_mode=striped type=scratch"
services:
  app:
    image: {}
    command: /bin/true
"##,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = tmpdir.path().join("sbatch-burst-buffer");
    write_script(
        &sbatch,
        r#"#!/bin/bash
set -euo pipefail
script_path="${!#}"
grep -F '#BB create_persistent name=data capacity=100G' "$script_path" >/dev/null
grep -F '#DW jobdw capacity=10GB access_mode=striped type=scratch' "$script_path" >/dev/null
echo "Submitted batch job 12345"
"#,
    );

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let out = stdout_text(&submit);
    assert_submitted(&submit, "12345");
    // Default cwd compose file + latest job omit redundant `-f` and `--job-id`
    // flags (`CLI-07`). This fixture has no artifact export directory, so a
    // pull hint would be a dead end.
    let hints = out.split("Next:\n").nth(1).expect("next-step hints");
    assert!(hints.contains("hpc-compose status"), "{hints}");
    assert!(hints.contains("hpc-compose logs --follow"), "{hints}");
    assert!(hints.contains("hpc-compose stats"), "{hints}");
    assert!(hints.contains("hpc-compose cancel"), "{hints}");
    assert!(!hints.contains("hpc-compose pull"));
    assert!(!hints.contains("hpc-compose down"));
}

#[test]
fn submit_runtime_stages_through_shared_scratch_and_cleans_up_on_success() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let input = tmpdir.path().join("input.txt");
    fs::write(&input, "payload-from-stage-in\n").expect("input");
    let scratch_base = tmpdir.path().join("scratch");
    let stage_out = tmpdir.path().join("outputs/result.txt");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  cache_dir: {}
  scratch:
    scope: shared
    base: {}
    mount: /scratch
    cleanup: on_success
  stage_in:
    - from: {}
      to: /scratch/output/result.txt
      mode: copy
  stage_out:
    - from: /scratch/output/result.txt
      to: {}
      when: always
      mode: copy
services:
  app:
    image: {}
    command: /bin/true
"#,
            cache_dir.display(),
            scratch_base.display(),
            input.display(),
            stage_out.display(),
            local_image.display()
        ),
    );
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    assert_eq!(
        fs::read_to_string(&stage_out).expect("stage out"),
        "payload-from-stage-in\n"
    );
    assert!(!scratch_base.join("12345").exists());
}

#[test]
fn up_renders_cluster_side_huggingface_stage_in_step() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  cache_dir: {}
  stage_in:
    - to: /models/llama
      hf:
        repo: meta-llama/Llama-3.1-8B
        revision: 0e9e39f249a16976918f6564b8830bc894c89659
        kind: model
services:
  app:
    image: {}
    command: /bin/true
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let script_out = tmpdir.path().join("submit.sbatch");

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--huggingface-cli-bin",
            "/opt/hf/huggingface-cli",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let script = fs::read_to_string(&script_out).expect("rendered script");
    // The download runs inside the allocation with the overridden CLI, pinned
    // revision, into a temp dir that is atomically renamed into the CAS path.
    assert!(
        script.contains(
            "'/opt/hf/huggingface-cli' download 'meta-llama/Llama-3.1-8B' --revision '0e9e39f249a16976918f6564b8830bc894c89659' --local-dir \"$hf_tmp\""
        ),
        "expected guarded cluster-side huggingface-cli download; got:\n{script}"
    );
    assert!(
        script.contains("mv \"$hf_tmp\" \"$HF_STAGE_TARGET\""),
        "atomic rename into the CAS dir; got:\n{script}"
    );
    assert!(
        script.contains(&format!("{}/models/", cache_dir.display())),
        "downloads into the content-addressed cache path"
    );
    assert!(script.contains("stage_in_huggingface_artifacts"));
    assert!(script.contains(".hpc-compose-hf-complete"));
    // Never mounts the hf:// URI and never inlines the token.
    assert!(!script.contains("hf://"), "no literal hf:// in the script");
    assert!(
        !script.contains("HF_TOKEN"),
        "HF_TOKEN must never be inlined"
    );
}

#[test]
fn status_reports_malformed_submission_record_without_panicking() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let latest = latest_record_path_for(&compose);
    fs::create_dir_all(latest.parent().expect("metadata dir")).expect("metadata dir");
    fs::write(&latest, "{ definitely not valid json\n").expect("malformed record");

    let status = run_cli(
        tmpdir.path(),
        &["status", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&status);
    let stderr = stderr_text(&status);
    assert!(stderr.contains("failed to parse"));
    assert!(!stderr.to_lowercase().contains("panicked"));
}

#[test]
fn submit_runtime_loads_top_level_and_service_modules() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  cache_dir: {}
modules:
  purge: true
  load:
    - gcc/13
services:
  app:
    image: {}
    command: /bin/true
    modules:
      load:
        - cuda/12.4
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let module_log = tmpdir.path().join("module.log");
    let _module = write_fake_module(tmpdir.path(), &module_log);
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let calls = fs::read_to_string(module_log).expect("module log");
    assert!(calls.contains("purge"));
    assert!(calls.contains("load gcc/13"));
    assert!(calls.contains("load cuda/12.4"));
}

#[test]
fn up_command_submits_watches_and_propagates_terminal_state() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let sbatch = write_fake_watch_sbatch(
        tmpdir.path(),
        "12345",
        &squeue_state,
        &sacct_state,
        "COMPLETED",
        "ready",
        false,
    );
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let up = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&up);
    let stdout = stdout_text(&up);
    assert_submitted(&up, "12345");
    assert!(stdout.contains("watching job 12345"));
    assert!(stdout.contains("[app] ready"));
    assert!(stdout.contains("COMPLETED"));
    assert!(tmpdir.path().join(".hpc-compose/latest.json").exists());

    fs::write(&squeue_state, "NONE\n").expect("reset squeue state");
    fs::write(&sacct_state, "NONE\n").expect("reset sacct state");
    let failed_sbatch = write_fake_watch_sbatch(
        tmpdir.path(),
        "12346",
        &squeue_state,
        &sacct_state,
        "FAILED",
        "boom",
        false,
    );
    let failed = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            failed_sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&failed);
    let failed_text = format!("{}{}", stdout_text(&failed), stderr_text(&failed));
    assert!(failed_text.contains("watching job 12346"));
    assert!(failed_text.contains("[app] boom"));
    assert!(failed_text.contains("FAILED"));
}

#[test]
fn submit_skip_prepare_reuses_existing_artifact() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch_log = tmpdir.path().join("sbatch.log");
    let sbatch = write_fake_sbatch_with_log(tmpdir.path(), &sbatch_log);

    let prepare = run_cli(
        tmpdir.path(),
        &[
            "prepare",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
        ],
    );
    assert_success(&prepare);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    assert!(
        !stdout_text(&submit).contains("BUILD") || !stdout_text(&submit).contains("service 'app'")
    );
    assert_submitted(&submit, "12345");
}

#[test]
fn up_quiet_detach_prints_only_the_job_id_on_stdout() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let sbatch = write_fake_sbatch(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "--quiet",
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    // `job=$(hpc-compose --quiet up --detach)` must capture exactly the id.
    assert_eq!(stdout_text(&submit), "12345\n");
    assert!(
        !stderr_text(&submit).contains("Submitted batch job"),
        "--quiet also suppresses the raw sbatch echo:\n{}",
        stderr_text(&submit)
    );
    assert!(tmpdir.path().join(".hpc-compose/latest.json").exists());
}

fn submit_sif_backend_runs_prepare_render_submit_with_fake_runtime(backend: &str) {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
runtime:
  backend: {backend}
slurm:
  cache_dir: {}
services:
  app:
    image: docker://alpine:3.19
    command: /bin/true
    prepare:
      commands:
        - echo prepared
"#,
            cache_dir.display()
        ),
    );
    let runtime_log = tmpdir.path().join(format!("{backend}.log"));
    let runtime = write_fake_sif_runtime(tmpdir.path(), backend, &runtime_log);
    let sbatch_log = tmpdir.path().join("sbatch.log");
    let sbatch = write_fake_sbatch_with_log(tmpdir.path(), &sbatch_log);
    let script_out = tmpdir.path().join(format!("{backend}.sbatch"));

    let mut args = vec![
        "up",
        "--detach",
        "-f",
        compose.to_str().expect("path"),
        "--no-preflight",
        "--sbatch-bin",
        sbatch.to_str().expect("path"),
        "--script-out",
        script_out.to_str().expect("path"),
    ];
    match backend {
        "apptainer" => {
            args.push("--apptainer-bin");
            args.push(runtime.to_str().expect("path"));
        }
        "singularity" => {
            args.push("--singularity-bin");
            args.push(runtime.to_str().expect("path"));
        }
        _ => unreachable!("unexpected backend"),
    }

    let submit = run_cli(tmpdir.path(), &args);
    assert_success(&submit);
    assert_submitted(&submit, "12345");
    let runtime_calls = fs::read_to_string(&runtime_log).expect("runtime log");
    assert!(runtime_calls.contains("build --force"));
    assert!(runtime_calls.contains("exec --writable"));
    assert!(script_out.exists());
    let rendered = fs::read_to_string(&script_out).expect("rendered script");
    assert!(rendered.contains(runtime.to_str().expect("path")));
    assert!(rendered.contains(&format!(
        "local -a runtime_cmd=('{}' 'exec')",
        runtime.display()
    )));
    assert!(tmpdir.path().join(".hpc-compose/latest.json").exists());
}

#[test]
fn submit_apptainer_backend_runs_prepare_render_submit_with_fake_runtime() {
    submit_sif_backend_runs_prepare_render_submit_with_fake_runtime("apptainer");
}

#[test]
fn submit_singularity_backend_runs_prepare_render_submit_with_fake_runtime() {
    submit_sif_backend_runs_prepare_render_submit_with_fake_runtime("singularity");
}

#[test]
fn submit_restart_on_failure_restarts_once_and_status_reports_state() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
    slurm:
      failure_policy:
        mode: restart_on_failure
        max_restarts: 3
        backoff: 1
"#,
            local_image.display()
        ),
    );
    let srun = write_fake_srun_failure_policy(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    assert_submitted(&submit, "12345");

    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    let payload: Value = serde_json::from_str(&stdout_text(&status)).expect("status json");
    let app = payload["services"]
        .as_array()
        .expect("services")
        .iter()
        .find(|service| service["service_name"] == "app")
        .expect("app service");
    assert_eq!(app["failure_policy_mode"], "restart_on_failure");
    assert_eq!(app["restart_count"], 1);
    assert_eq!(app["max_restarts"], 3);
    assert_eq!(app["window_seconds"], 60);
    assert_eq!(app["max_restarts_in_window"], 3);
    assert_eq!(app["restart_failures_in_window"], 1);
    assert_eq!(app["last_exit_code"], 0);
}

#[test]
fn submit_ignore_policy_allows_job_success_with_failed_sidecar() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  main:
    image: {}
    command: /bin/true
  sidecar:
    image: {}
    command: /bin/false
    slurm:
      failure_policy:
        mode: ignore
"#,
            local_image.display(),
            local_image.display()
        ),
    );
    let srun = write_fake_srun_failure_policy(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    assert_submitted(&submit, "12345");

    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    let payload: Value = serde_json::from_str(&stdout_text(&status)).expect("status json");
    let sidecar = payload["services"]
        .as_array()
        .expect("services")
        .iter()
        .find(|service| service["service_name"] == "sidecar")
        .expect("sidecar service");
    assert_eq!(sidecar["failure_policy_mode"], "ignore");
    assert_eq!(sidecar["last_exit_code"], 42);
}

#[test]
fn submit_restart_on_failure_exhausted_retries_fails_job() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  flaky:
    image: {}
    command: /bin/false
    slurm:
      failure_policy:
        mode: restart_on_failure
        max_restarts: 1
        backoff: 1
"#,
            local_image.display()
        ),
    );
    let srun = write_fake_srun_failure_policy(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script_with_job_output(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_failure(&submit);
    let combined = format!("{}\n{}", stdout_text(&submit), stderr_text(&submit));
    assert!(combined.contains("after 1/1 restarts"));
}

#[test]
fn submit_restart_on_failure_window_limit_blocks_crash_loop() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  metrics:
    enabled: false
services:
  loopy:
    image: {}
    command: /bin/false
    slurm:
      failure_policy:
        mode: restart_on_failure
        max_restarts: 5
        backoff: 1
        window: 60
        max_restarts_in_window: 2
"#,
            local_image.display()
        ),
    );
    // This test verifies the 2/2 rolling-window crash-loop limit (window: 60s),
    // not wall-clock backoff duration; record and accelerate `sleep 1` backoff calls.
    let backoff_log = tmpdir.path().join("backoff-sleep.log");
    write_script(
        &tmpdir.path().join("sleep"),
        &format!(
            "#!/bin/sh\nif [ \"${{1:-}}\" = \"1\" ]; then\n  printf '%s\\n' \"$1\" >> '{}'\n  command -p sleep 0.02\nelse\n  command -p sleep \"$@\"\nfi\n",
            backoff_log.display(),
        ),
    );
    let srun = write_fake_srun_failure_policy_plan(
        tmpdir.path(),
        "hpc-compose:loopy",
        &[(41, 0), (41, 0), (41, 0)],
    );
    let sbatch = write_fake_sbatch_runs_script_with_job_output(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_failure(&submit);
    let combined = format!("{}\n{}", stdout_text(&submit), stderr_text(&submit));
    assert!(
        combined.contains("2/2 restart-triggering exits"),
        "combined:\n{combined}"
    );
    let sleeps = fs::read_to_string(&backoff_log).expect("backoff sleep log");
    assert_eq!(sleeps.lines().collect::<Vec<_>>(), vec!["1", "1"]);
}

#[test]
fn submit_restart_on_failure_window_ages_out_failures() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  metrics:
    enabled: false
services:
  spaced:
    image: {}
    command: /bin/false
    slurm:
      failure_policy:
        mode: restart_on_failure
        max_restarts: 5
        backoff: 1
        window: 1
        max_restarts_in_window: 1
"#,
            local_image.display()
        ),
    );
    let srun = write_fake_srun_failure_policy_plan(
        tmpdir.path(),
        "hpc-compose:spaced",
        &[(51, 0), (52, 0), (0, 0)],
    );
    let sbatch = write_fake_sbatch_runs_script_with_job_output(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    assert_submitted(&submit, "12345");

    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    let payload: Value = serde_json::from_str(&stdout_text(&status)).expect("status json");
    let spaced = payload["services"]
        .as_array()
        .expect("services")
        .iter()
        .find(|service| service["service_name"] == "spaced")
        .expect("spaced service");
    assert_eq!(spaced["restart_count"], 2);
    assert_eq!(spaced["max_restarts"], 5);
    assert_eq!(spaced["window_seconds"], 1);
    assert_eq!(spaced["max_restarts_in_window"], 1);
    assert_eq!(spaced["restart_failures_in_window"], 0);
    assert_eq!(spaced["last_exit_code"], 0);
}

#[test]
fn submit_succeeds_when_tracking_metadata_cannot_be_written() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_root = tmpdir.path().join("readonly-compose");
    fs::create_dir_all(&compose_root).expect("compose root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(&compose_root, &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let script_out = tmpdir.path().join("submit.sbatch");

    let mut perms = fs::metadata(&compose_root).expect("meta").permissions();
    perms.set_mode(0o555);
    fs::set_permissions(&compose_root, perms).expect("chmod readonly");

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );

    let mut restore = fs::metadata(&compose_root).expect("meta").permissions();
    restore.set_mode(0o755);
    fs::set_permissions(&compose_root, restore).expect("chmod restore");

    assert_success(&submit);
    assert_submitted(&submit, "12345");
    // Untracked submissions get a stderr notice and no `track:` path or
    // follow-up hints that could not auto-discover the job.
    assert!(stderr_text(&submit).contains("tracking metadata could not be written"));
    assert!(kv_value(&stdout_text(&submit), "track").is_none());
    assert!(!stdout_text(&submit).contains("Next:"));
    assert!(
        stderr_text(&submit)
            .contains("warning: job submitted, but failed to write tracking metadata")
    );
    assert!(!compose_root.join(".hpc-compose/latest.json").exists());
}

#[test]
fn status_and_logs_commands_use_submission_metadata() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let metadata = tmpdir.path().join(".hpc-compose/latest.json");
    assert!(metadata.exists());

    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    let log_path = log_dir.join(log_file_name_for_service("app"));
    fs::write(&log_path, "alpha\nbeta\n").expect("log");
    let batch_log = tmpdir
        .path()
        .join(".hpc-compose/logs/hpc-compose-12345.out");
    fs::create_dir_all(batch_log.parent().expect("batch log dir")).expect("batch log dir");
    fs::write(&batch_log, "batch-line\n").expect("batch log");
    let record = load_submission_record(&compose, Some("12345")).expect("record");
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state parent")).expect("state dir");
    fs::write(&state_path, r#"{"job_status":"COMPLETED","services":[]}"#).expect("state json");

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    let status_stdout = stdout_text(&status);
    let verdict = status_stdout.lines().next().unwrap_or_default();
    assert!(
        verdict.starts_with("Job 12345  ") && verdict.ends_with("COMPLETED  (sacct)"),
        "{status_stdout}"
    );
    assert!(status_stdout.contains("\nServices:\n"));
    assert!(status_stdout.contains("\nLogs:\n"));
    let lines = normalized_lines(&status_stdout);
    let log_row = |name: &str, path: &str| {
        lines
            .iter()
            .any(|line| line.starts_with(&format!("{name} {path} ")))
    };
    assert!(
        log_row("batch", ".hpc-compose/logs/hpc-compose-12345.out"),
        "{status_stdout}"
    );
    let app_log = format!(
        ".hpc-compose/12345/logs/{}",
        log_file_name_for_service("app")
    );
    assert!(log_row("app", &app_log), "{status_stdout}");
    // The first follow-up of a successful run is its receipt.
    assert!(
        status_stdout.contains("\nNext:\n  hpc-compose stats --receipt\n")
            || status_stdout.contains(" --receipt\n  hpc-compose logs"),
        "{status_stdout}"
    );
    // Paths and the script hash wait for `-v`.
    assert!(!status_stdout.contains("\nRuntime:\n"), "{status_stdout}");
    let detailed = run_cli(
        tmpdir.path(),
        &[
            "-v",
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&detailed);
    let detailed = stdout_text(&detailed);
    assert_eq!(
        kv_value(&detailed, "compose file").as_deref(),
        Some(compose.to_str().expect("path"))
    );
    assert!(
        detailed.contains(&log_path.display().to_string()),
        "{detailed}"
    );
    // A finished job shows no queue diagnostics.
    assert!(!status_stdout.contains("pending reason:"));
    assert!(!status_stdout.contains("eligible time:"));
    assert!(!status_stdout.contains("start time:"));
    assert!(status_stdout.contains("\nNext:\n"));

    // --quiet keeps the snapshot but drops the follow-up hints.
    let quiet_status = run_cli(
        tmpdir.path(),
        &[
            "--quiet",
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&quiet_status);
    let quiet_stdout = stdout_text(&quiet_status);
    assert!(quiet_stdout.starts_with("Job 12345  "), "{quiet_stdout}");
    assert!(!quiet_stdout.contains("Next:"), "{quiet_stdout}");

    let status_json = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status_json);
    let value: Value = serde_json::from_str(&stdout_text(&status_json)).expect("status json");
    assert_eq!(value["record"]["job_id"], Value::from("12345"));
    assert_eq!(value["scheduler"]["state"], Value::from("COMPLETED"));
    assert!(value.get("verification").is_none());
    assert!(value.get("queue_diagnostics").is_none());
    let batch_log_value = value["record"]["batch_log"].as_str().unwrap_or_default();
    assert!(batch_log_value.contains("/.hpc-compose/logs/"));
    assert!(batch_log_value.ends_with("hpc-compose-12345.out"));

    let status_verify_json = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--verify",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status_verify_json);
    let value: Value =
        serde_json::from_str(&stdout_text(&status_verify_json)).expect("status verify json");
    assert_eq!(value["verification"]["ok"], Value::from(true));
    assert_eq!(value["verification"]["errors"], Value::from(0));
    assert_eq!(value["verification"]["warnings"], Value::from(0));
    assert!(
        value["verification"]["checks"]
            .as_array()
            .expect("checks")
            .iter()
            .any(|check| check["id"] == "state-json-health" && check["status"] == "passed")
    );

    let logs = run_cli(
        tmpdir.path(),
        &[
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--lines",
            "1",
        ],
    );
    assert_success(&logs);
    assert!(stdout_text(&logs).contains("[app] beta"));
}

#[test]
fn logs_command_filters_by_grep_and_coarse_since() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
services:
  api:
    image: python:3.11-slim
    command: python -c 'print("api")'
  worker:
    image: python:3.11-slim
    command: python -c 'print("worker")'
"#,
            cache_dir.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    let api_log = log_dir.join(log_file_name_for_service("api"));
    fs::write(&api_log, "api ok\napi error\n").expect("api log");
    // `--since 1s` filters on file mtime; backdate `api` deterministically so
    // the test never sleeps on wall-clock resolution.
    fs::File::open(&api_log)
        .expect("open api log")
        .set_modified(std::time::SystemTime::now() - Duration::from_secs(5))
        .expect("backdate api log mtime");
    fs::write(
        log_dir.join(log_file_name_for_service("worker")),
        "worker error\nworker ok\n",
    )
    .expect("worker log");

    let grep = run_cli(
        tmpdir.path(),
        &[
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--grep",
            "error",
            "--lines",
            "10",
        ],
    );
    assert_success(&grep);
    let grep_stdout = stdout_text(&grep);
    assert!(grep_stdout.contains("api (1 line)"), "{grep_stdout}");
    assert!(grep_stdout.contains("api error"), "{grep_stdout}");
    assert!(grep_stdout.contains("worker (1 line)"), "{grep_stdout}");
    assert!(grep_stdout.contains("worker error"), "{grep_stdout}");
    assert!(!grep_stdout.contains("api ok"));
    assert!(!grep_stdout.contains("worker ok"));

    let since = run_cli(
        tmpdir.path(),
        &[
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--since",
            "1s",
            "--lines",
            "10",
        ],
    );
    assert_success(&since);
    let since_stdout = stdout_text(&since);
    assert!(!since_stdout.contains("api error"));
    assert!(since_stdout.contains("worker error"));

    let invalid = run_cli(
        tmpdir.path(),
        &["logs", "-f", compose.to_str().expect("path"), "--grep", "["],
    );
    assert_failure(&invalid);
    assert!(stderr_text(&invalid).contains("invalid --grep pattern"));
}

#[test]
fn status_uses_expected_scheduler_query_arguments() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue_log = tmpdir.path().join("squeue.argv");
    let sacct_log = tmpdir.path().join("sacct.argv");
    let squeue = write_fake_squeue_with_argv_log(tmpdir.path(), &squeue_state, &squeue_log);
    let sacct = write_fake_sacct_with_argv_log(tmpdir.path(), &sacct_state, &sacct_log);

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);

    let squeue_argv = fs::read_to_string(squeue_log).expect("squeue argv");
    assert!(squeue_argv.contains("12345"));
    assert!(squeue_argv.contains("--format") || squeue_argv.contains("-o"));
    assert!(squeue_argv.contains("%T|%r|%S") || squeue_argv.contains("%T"));
    let sacct_argv = fs::read_to_string(sacct_log).expect("sacct argv");
    assert!(sacct_argv.contains("12345"));
    assert!(sacct_argv.contains("--format"));
    assert!(sacct_argv.contains("State"));
}

#[test]
fn status_reports_pending_queue_diagnostics_in_text_and_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("pending-squeue.state");
    let sacct_state = tmpdir.path().join("pending-sacct.state");
    fs::write(
        &squeue_state,
        "STATE=PENDING\nREASON=Priority\nSTART=2026-04-07T12:34:56\n",
    )
    .expect("squeue state");
    fs::write(
        &sacct_state,
        "STATE=PENDING\nELIGIBLE=2026-04-07T10:00:00\nSTART=Unknown\nREASON=Priority\n",
    )
    .expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    let status_stdout = stdout_text(&status);
    let verdict = status_stdout.lines().next().unwrap_or_default();
    assert!(
        verdict.starts_with("Job 12345  ") && verdict.ends_with("PENDING  (squeue)"),
        "{status_stdout}"
    );
    assert!(status_stdout.contains("\nScheduler:\n"));
    assert_eq!(
        kv_value(&status_stdout, "pending reason").as_deref(),
        Some("Priority")
    );
    assert_eq!(
        kv_value(&status_stdout, "eligible time").as_deref(),
        Some("2026-04-07T10:00:00")
    );
    assert_eq!(
        kv_value(&status_stdout, "start time").as_deref(),
        Some("2026-04-07T12:34:56")
    );
    assert!(
        status_stdout.contains("\nLogs:  none yet\n"),
        "{status_stdout}"
    );

    let status_json = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status_json);
    let value: Value = serde_json::from_str(&stdout_text(&status_json)).expect("status json");
    assert_eq!(value["scheduler"]["state"], Value::from("PENDING"));
    assert_eq!(
        value["queue_diagnostics"]["pending_reason"],
        Value::from("Priority")
    );
    assert_eq!(
        value["queue_diagnostics"]["eligible_time"],
        Value::from("2026-04-07T10:00:00")
    );
    assert_eq!(
        value["queue_diagnostics"]["start_time"],
        Value::from("2026-04-07T12:34:56")
    );
    assert!(
        value.get("job_started_at_unix").is_none(),
        "a pending job has not started; squeue's start time is only an estimate"
    );
    assert_eq!(value["record"]["job_id"], "12345");

    let status_verify_json = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--verify",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status_verify_json);
    let value: Value =
        serde_json::from_str(&stdout_text(&status_verify_json)).expect("status verify json");
    assert_eq!(value["verification"]["ok"], Value::from(true));
    assert_eq!(value["verification"]["warnings"], Value::from(0));
    let checks = value["verification"]["checks"].as_array().expect("checks");
    for check_id in ["state-json-health", "checkpoint-history", "log-presence"] {
        assert!(
            checks
                .iter()
                .any(|check| check["id"] == check_id && check["status"] == "skipped"),
            "expected {check_id} to be skipped: {checks:#?}"
        );
    }
}

#[test]
fn submit_cancel_and_watch_conflict_support_json_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let submit_json: Value = serde_json::from_str(&stdout_text(&submit)).expect("submit json");
    assert_eq!(submit_json["backend"], Value::from("slurm"));
    assert_eq!(submit_json["launched"], Value::from(false));
    assert_eq!(submit_json["submitted"], Value::from(true));
    assert_eq!(submit_json["job_id"], Value::from("12345"));
    assert_eq!(submit_json["tracking_persisted"], Value::from(true));
    assert!(
        submit_json["tracked_metadata_path"]
            .as_str()
            .unwrap_or_default()
            .ends_with(".hpc-compose/latest.json")
    );

    let conflict = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_failure(&conflict);
    assert!(stderr_text(&conflict).contains("<--detach|--dry-run>"));

    let cancel = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--format",
            "json",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel);
    let cancel_json: Value = serde_json::from_str(&stdout_text(&cancel)).expect("cancel json");
    assert_eq!(cancel_json["job_id"], Value::from("12345"));
    assert_eq!(cancel_json["cancelled"], Value::from(true));
    assert_eq!(
        fs::read_to_string(&scancel_log)
            .expect("scancel log")
            .trim(),
        "12345"
    );
}

#[test]
fn ps_command_reports_service_runtime_state_in_text_and_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("ps-squeue.state");
    let sacct_state = tmpdir.path().join("ps-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    let log_path = log_dir.join(log_file_name_for_service("app"));
    fs::write(&log_path, "booting\nready\n").expect("log");
    fs::write(
        tmpdir.path().join(".hpc-compose/12345/state.json"),
        format!(
            r#"{{
  "services": [
    {{
      "service_name": "app",
      "step_name": "hpc-compose:app",
      "log_path": "{}",
      "launch_index": 0,
      "launcher_pid": 4242,
      "healthy": true,
      "readiness_configured": true,
      "failure_policy_mode": "restart_on_failure",
      "restart_count": 1,
      "max_restarts": 3
    }}
  ]
}}"#,
            log_path.display()
        ),
    )
    .expect("state");

    let ps = run_cli(
        tmpdir.path(),
        &[
            "ps",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&ps);
    let ps_stdout = stdout_text(&ps);
    assert!(ps_stdout.starts_with("Job 12345  "), "{ps_stdout}");
    assert!(
        has_normalized_line(&ps_stdout, "SERVICE STEP PID READY STATUS RESTARTS EXIT"),
        "{ps_stdout}"
    );
    assert!(
        has_normalized_line(&ps_stdout, "app hpc-compose:app 4242 passed ready 1/3 -"),
        "{ps_stdout}"
    );
    // Per-service log paths are verbose-only; the log directory is always shown.
    assert!(!ps_stdout.contains(&log_path.display().to_string()));
    assert!(
        kv_value(&ps_stdout, "logs").is_some_and(|logs| logs.ends_with(".hpc-compose/12345/logs")),
        "{ps_stdout}"
    );

    let verbose_ps = run_cli(
        tmpdir.path(),
        &[
            "--verbose",
            "ps",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&verbose_ps);
    let verbose_stdout = stdout_text(&verbose_ps);
    assert!(
        has_normalized_line(
            &verbose_stdout,
            "SERVICE STEP PID READY STATUS RESTARTS EXIT LOG"
        ),
        "{verbose_stdout}"
    );
    assert!(verbose_stdout.contains(&log_path.display().to_string()));

    let ps_json = run_cli(
        tmpdir.path(),
        &[
            "ps",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&ps_json);
    let value: Value = serde_json::from_str(&stdout_text(&ps_json)).expect("ps json");
    let app = value["services"].as_array().expect("services")[0].clone();
    assert_eq!(app["step_name"], Value::from("hpc-compose:app"));
    assert_eq!(app["launcher_pid"], Value::from(4242));
    assert_eq!(app["healthy"], Value::from(true));
    assert_eq!(app["restart_count"], Value::from(1));
    assert_eq!(app["status"], Value::from("ready"));
}

#[test]
fn watch_command_falls_back_to_line_mode_on_non_tty() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let squeue_state = tmpdir.path().join("watch-command-squeue.state");
    let sacct_state = tmpdir.path().join("watch-command-sacct.state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sbatch = write_fake_watch_sbatch(
        tmpdir.path(),
        "12345",
        &squeue_state,
        &sacct_state,
        "COMPLETED",
        "ready",
        true,
    );

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let watch = run_cli(
        tmpdir.path(),
        &[
            "watch",
            "-f",
            compose.to_str().expect("path"),
            "--service",
            "app",
            "--lines",
            "1",
            "--watch-mode",
            "line",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&watch);
    let stdout = stdout_text(&watch);
    assert!(stdout.contains("watching job 12345"));
    assert!(stdout.contains("[app] ready"));
    assert!(stdout.contains("scheduler state: COMPLETED (sacct)"));
}

fn write_watch_fixture(tmpdir: &tempfile::TempDir) -> (std::path::PathBuf, SubmissionRecord) {
    write_watch_fixture_with_options(tmpdir, &SubmissionRecordBuildOptions::default())
}

fn write_watch_fixture_with_options(
    tmpdir: &tempfile::TempDir,
    options: &SubmissionRecordBuildOptions,
) -> (std::path::PathBuf, SubmissionRecord) {
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let mut record = build_submission_record_with_options(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("watch.sbatch"),
        &plan,
        "12345",
        options,
    )
    .expect("record");
    record.submitted_at = 100;
    let job_root = tmpdir.path().join(".hpc-compose/12345");
    write_submission_record(&record).expect("write record");
    fs::create_dir_all(job_root.join("logs")).expect("logs");
    fs::write(job_root.join("logs/app.log"), "booting\nboom\n").expect("log");
    (compose, record)
}

#[test]
fn watch_line_mode_reports_changed_queue_reasons_without_repeating_them() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (compose, _record) = write_watch_fixture(&tmpdir);
    let count = tmpdir.path().join("queue-polls");
    let squeue = tmpdir.path().join("squeue");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{count}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{count}'
case "$count" in
  1|2) printf 'PENDING|Priority|N/A\n' ;;
  3) printf 'PENDING|Resources|N/A\n' ;;
esac
"#,
            count = count.display(),
        ),
    );
    let sacct = tmpdir.path().join("sacct");
    write_script(
        &sacct,
        "#!/bin/bash\nprintf 'COMPLETED|Unknown|Unknown|None\\n'\n",
    );

    let watch = run_cli_with_env(
        tmpdir.path(),
        &[
            "watch",
            "-f",
            compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--lines",
            "0",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        &[("TERM", "dumb"), ("NO_COLOR", "1")],
    );
    assert_success(&watch);
    let stdout = stdout_text(&watch);
    assert_eq!(stdout.matches("pending reason: Priority").count(), 1);
    assert_eq!(stdout.matches("pending reason: Resources").count(), 1);
    assert_eq!(stdout.matches("scheduler state: PENDING").count(), 1);
    assert!(stdout.contains("scheduler state: COMPLETED"));
    assert!(!stdout.contains('\x1b'));
    assert!(!stderr_text(&watch).contains('\x1b'));
}

#[test]
fn watch_line_mode_counts_walltime_from_the_supervisor_start_when_squeue_reports_none() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // The job requests ten minutes and was submitted long ago (`submitted_at`
    // 100); the supervisor recorded the start two minutes ago.
    let (compose, record) = write_watch_fixture_with_options(
        &tmpdir,
        &SubmissionRecordBuildOptions {
            requested_walltime: Some(hpc_compose::job::RequestedWalltime {
                original: "00:10:00".to_string(),
                seconds: 600,
            }),
            ..SubmissionRecordBuildOptions::default()
        },
    );
    let started_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_secs()
        - 120;
    fs::write(
        state_path_for_record(&record),
        format!(r#"{{"job_started_at": {started_at}, "services": []}}"#),
    )
    .expect("state");
    let count = tmpdir.path().join("queue-polls");
    let squeue = tmpdir.path().join("squeue");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{count}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{count}'
case "$count" in
  1|2) printf 'RUNNING|None|N/A\n' ;;
esac
"#,
            count = count.display(),
        ),
    );
    let sacct = tmpdir.path().join("sacct");
    write_script(
        &sacct,
        "#!/bin/bash\nprintf 'COMPLETED|Unknown|Unknown|None\\n'\n",
    );

    let watch = run_cli_with_env(
        tmpdir.path(),
        &[
            "watch",
            "-f",
            compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--lines",
            "0",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        &[("TERM", "dumb"), ("NO_COLOR", "1")],
    );
    assert_success(&watch);
    let stdout = stdout_text(&watch);
    assert!(stdout.contains("scheduler state: RUNNING"), "{stdout}");
    let walltime = stdout
        .lines()
        .find(|line| line.starts_with("walltime: "))
        .unwrap_or_else(|| panic!("no walltime line in:\n{stdout}"));
    // Two minutes of ten; counting from the submission time would show 100%.
    assert!(
        walltime.starts_with("walltime: 2")
            && walltime.contains("% 00:02:")
            && walltime.contains(" / 00:10:00 remaining 00:0"),
        "{walltime}"
    );
}

/// Output of a CLI run stopped with one Ctrl-C (SIGINT to the CLI only).
struct InterruptedRun {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

/// Spawns the CLI in its own process group, waits until `ready` holds (it is
/// polled with the stdout and stderr written so far), delivers one SIGINT to
/// the CLI process only, and collects the result. Panics when the CLI exits
/// before `ready`, or does not stop within `exit_within` after the SIGINT.
fn run_cli_and_interrupt_when(
    cwd: &Path,
    args: &[&str],
    envs: &[(&str, &str)],
    ready: impl Fn(&str, &str) -> bool,
    exit_within: Duration,
) -> InterruptedRun {
    use std::os::unix::process::CommandExt;
    use std::time::Instant;

    let stdout_file = tempfile::NamedTempFile::new().expect("stdout file");
    let stderr_file = tempfile::NamedTempFile::new().expect("stderr file");
    let mut command = Command::new(bin_path());
    command
        .current_dir(cwd)
        .args(args)
        .envs(envs.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file.reopen().expect("reopen stdout")))
        .stderr(Stdio::from(stderr_file.reopen().expect("reopen stderr")))
        .process_group(0);
    let mut child = command.spawn().expect("spawn cli");
    let read = |file: &tempfile::NamedTempFile| fs::read_to_string(file.path()).unwrap_or_default();

    let started = Instant::now();
    while !ready(&read(&stdout_file), &read(&stderr_file)) {
        if let Some(status) = child.try_wait().expect("poll cli") {
            panic!(
                "cli exited with {status} before it was ready:\n{}\n{}",
                read(&stdout_file),
                read(&stderr_file)
            );
        }
        if started.elapsed() > Duration::from_secs(60) {
            let _ = child.kill();
            panic!("cli never became ready:\n{}", read(&stderr_file));
        }
        thread::sleep(Duration::from_millis(20));
    }
    let rc = unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGINT) };
    assert_eq!(rc, 0, "failed to send SIGINT");

    let interrupted_at = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll cli") {
            break status;
        }
        if interrupted_at.elapsed() > exit_within {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "cli did not stop within {exit_within:?} after Ctrl-C:\n{}",
                read(&stderr_file)
            );
        }
        thread::sleep(Duration::from_millis(20));
    };
    InterruptedRun {
        code: status.code(),
        stdout: read(&stdout_file),
        stderr: read(&stderr_file),
    }
}

#[test]
fn watch_line_mode_ctrl_c_detaches_without_another_scheduler_poll() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (compose, _record) = write_watch_fixture(&tmpdir);
    let polls = tmpdir.path().join("squeue-polls");
    // The first poll answers at once; any later one stalls like an overloaded
    // slurmctld, so Ctrl-C must not wait for another scheduler RPC.
    let squeue = tmpdir.path().join("squeue-slow");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{polls}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{polls}'
if (( count > 1 )); then
  sleep 30
fi
printf 'RUNNING|None|N/A\n'
"#,
            polls = polls.display(),
        ),
    );
    let sacct = tmpdir.path().join("sacct");
    write_script(&sacct, "#!/bin/bash\nexit 0\n");

    let run = run_cli_and_interrupt_when(
        tmpdir.path(),
        &[
            "watch",
            "-f",
            compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--lines",
            "0",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        // A wide gap between polls puts the Ctrl-C between them.
        &[
            ("HPC_COMPOSE_INTERNAL_POLL_MS", "3000"),
            ("TERM", "dumb"),
            ("NO_COLOR", "1"),
        ],
        |stdout, _| stdout.contains("scheduler state: RUNNING"),
        Duration::from_secs(10),
    );
    assert_eq!(run.code, Some(130), "stderr:\n{}", run.stderr);
    assert_eq!(
        fs::read_to_string(&polls).expect("poll count").trim(),
        "1",
        "Ctrl-C between polls must not probe the scheduler again"
    );
    assert!(
        run.stderr.contains("job 12345 is still RUNNING"),
        "{}",
        run.stderr
    );
    assert!(
        run.stderr.contains("interrupted during watch"),
        "{}",
        run.stderr
    );
    assert!(!run.stdout.contains("detached"), "{}", run.stdout);
}

/// A `watch` TUI running on a pseudo-terminal whose master side the test
/// holds. A reader thread drains the TUI's output (a full pseudo-terminal
/// buffer would block its writes) and closes the master side on request.
/// Dropping it stops the process with SIGKILL if it is still running.
struct PtyWatch {
    child: std::process::Child,
    output: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    close_master: std::sync::Arc<std::sync::atomic::AtomicBool>,
    drain_and_finish: std::sync::Arc<std::sync::atomic::AtomicBool>,
    reader: Option<thread::JoinHandle<()>>,
}

impl PtyWatch {
    /// Starts `watch` for the tracked job of `compose` on a new 120×36
    /// pseudo-terminal. With `controlling_terminal` the process leads its own
    /// session with the pseudo-terminal as its controlling terminal, as under
    /// a terminal emulator or SSH, so closing the master side also sends it
    /// SIGHUP; without, closing the master side sends no signal at all.
    fn start(cwd: &Path, compose: &Path, controlling_terminal: bool) -> Self {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        use std::os::unix::process::CommandExt;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex};

        let squeue = cwd.join("squeue-running");
        write_script(&squeue, "#!/bin/bash\nprintf 'RUNNING|None|N/A\\n'\n");
        let sacct = cwd.join("sacct-empty");
        write_script(&sacct, "#!/bin/bash\nexit 0\n");

        let mut master: libc::c_int = -1;
        let mut slave: libc::c_int = -1;
        let mut size = libc::winsize {
            ws_row: 36,
            ws_col: 120,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        let rc = unsafe {
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                // libc takes a mutable pointer on macOS and a const one on Linux.
                &raw mut size,
            )
        };
        assert_eq!(rc, 0, "openpty: {}", std::io::Error::last_os_error());
        // `openpty` does not set close-on-exec. A master side inherited by
        // any child would keep the terminal open after the test closes it.
        for fd in [master, slave] {
            unsafe {
                libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
            }
        }
        let master = std::fs::File::from(unsafe { OwnedFd::from_raw_fd(master) });
        let slave = unsafe { OwnedFd::from_raw_fd(slave) };

        let mut command = Command::new(bin_path());
        command
            .current_dir(cwd)
            .args([
                "watch",
                "-f",
                compose.to_str().expect("path"),
                "--watch-mode",
                "tui",
                "--squeue-bin",
                squeue.to_str().expect("path"),
                "--sacct-bin",
                sacct.to_str().expect("path"),
            ])
            .env("TERM", "xterm-256color")
            .env_remove("HPC_COMPOSE_DISABLE_WATCH_UI")
            .env_remove("HPC_COMPOSE_FORCE_WATCH_UI")
            .stdin(slave.try_clone().expect("slave for stdin"))
            .stdout(slave.try_clone().expect("slave for stdout"))
            .stderr(slave.try_clone().expect("slave for stderr"));
        clear_global_option_env(&mut command);
        if controlling_terminal {
            unsafe {
                command.pre_exec(|| {
                    if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        } else {
            command.process_group(0);
        }
        let child = command.spawn().expect("spawn watch");
        drop(slave);

        let output = Arc::new(Mutex::new(Vec::new()));
        let close_master = Arc::new(AtomicBool::new(false));
        let drain_and_finish = Arc::new(AtomicBool::new(false));
        let reader = {
            let output = Arc::clone(&output);
            let close_master = Arc::clone(&close_master);
            let drain_and_finish = Arc::clone(&drain_and_finish);
            thread::spawn(move || {
                use std::io::Read;
                let mut master = master;
                let mut buffer = [0u8; 8192];
                while !close_master.load(Ordering::SeqCst) {
                    let finishing = drain_and_finish.load(Ordering::SeqCst);
                    let mut pollfd = libc::pollfd {
                        fd: master.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    let ready = unsafe { libc::poll(&mut pollfd, 1, 50) };
                    if ready <= 0 {
                        if finishing {
                            break;
                        }
                        continue;
                    }
                    if (pollfd.revents & libc::POLLIN) != 0 {
                        match master.read(&mut buffer) {
                            Ok(read) if read > 0 => {
                                output
                                    .lock()
                                    .expect("output lock")
                                    .extend_from_slice(&buffer[..read]);
                                continue;
                            }
                            _ if finishing => break,
                            // End-of-file or EIO once the process has exited.
                            _ => thread::sleep(Duration::from_millis(50)),
                        }
                    } else if finishing {
                        break;
                    } else {
                        thread::sleep(Duration::from_millis(20));
                    }
                }
                drop(master);
            })
        };
        Self {
            child,
            output,
            close_master,
            drain_and_finish,
            reader: Some(reader),
        }
    }

    /// Drains any remaining buffered PTY output after the child has exited and
    /// joins the reader thread before inspecting `output_text()`.
    fn drain_output(&mut self) {
        self.drain_and_finish
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(reader) = self.reader.take() {
            reader.join().expect("pty reader");
        }
    }

    fn output_text(&self) -> String {
        String::from_utf8_lossy(&self.output.lock().expect("output lock")).into_owned()
    }

    /// Waits until the TUI has entered the alternate screen and drawn the
    /// tracked job.
    fn wait_until_drawn(&mut self, job_id: &str) {
        let started = std::time::Instant::now();
        loop {
            let text = self.output_text();
            if let Some(screen) = text.split("\x1b[?1049h").nth(1)
                && screen.contains(job_id)
            {
                return;
            }
            if let Some(status) = self.child.try_wait().expect("poll watch") {
                panic!("watch exited with {status} before it drew the TUI:\n{text}");
            }
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "watch never drew the TUI:\n{text}"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Closes the master side, as a terminal emulator or SSH server does when
    /// its window or connection goes away.
    fn close_master(&mut self) {
        self.close_master
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(reader) = self.reader.take() {
            reader.join().expect("pty reader");
        }
    }

    /// The exit status once the process has ended, or a panic (after SIGKILL)
    /// when it is still running after `within`.
    fn wait_for_exit(&mut self, within: Duration, what: &str) -> std::process::ExitStatus {
        let started = std::time::Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().expect("poll watch") {
                return status;
            }
            if started.elapsed() > within {
                let _ = self.child.kill();
                let _ = self.child.wait();
                panic!("watch was still running {within:?} after {what}");
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for PtyWatch {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        self.close_master();
    }
}

#[test]
fn watch_ui_exits_promptly_when_its_controlling_terminal_closes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (compose, _record) = write_watch_fixture(&tmpdir);
    let mut watch = PtyWatch::start(tmpdir.path(), &compose, true);
    watch.wait_until_drawn("12345");
    watch.close_master();
    let status = watch.wait_for_exit(Duration::from_secs(3), "its terminal closed");
    assert_eq!(status.code(), Some(129), "{status}");
}

#[test]
fn watch_ui_exits_promptly_when_a_terminal_without_hangup_signal_closes() {
    // Outside the terminal's session no SIGHUP arrives: only the terminal
    // itself (end-of-file, POLLHUP) says that it is gone.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (compose, _record) = write_watch_fixture(&tmpdir);
    let mut watch = PtyWatch::start(tmpdir.path(), &compose, false);
    watch.wait_until_drawn("12345");
    watch.close_master();
    let status = watch.wait_for_exit(Duration::from_secs(3), "its terminal closed");
    assert_eq!(status.code(), Some(129), "{status}");
}

#[test]
fn watch_ui_exits_with_status_143_on_sigterm_while_idle() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (compose, _record) = write_watch_fixture(&tmpdir);
    let mut watch = PtyWatch::start(tmpdir.path(), &compose, true);
    watch.wait_until_drawn("12345");
    let rc = unsafe { libc::kill(watch.child.id() as libc::pid_t, libc::SIGTERM) };
    assert_eq!(rc, 0, "failed to send SIGTERM");
    let status = watch.wait_for_exit(Duration::from_secs(3), "SIGTERM");
    assert_eq!(status.code(), Some(143), "{status}");
    watch.drain_output();
    let output = watch.output_text();
    let after_screen = output.rsplit("\x1b[?1049h").next().unwrap_or_default();
    assert!(
        after_screen.contains("\x1b[?1049l"),
        "the terminal was not restored before the exit"
    );
}

#[test]
fn submit_watch_falls_back_when_ui_initialization_fails() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let squeue_state = tmpdir.path().join("submit-watch-squeue.state");
    let sacct_state = tmpdir.path().join("submit-watch-sacct.state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sbatch = write_fake_watch_sbatch(
        tmpdir.path(),
        "12345",
        &squeue_state,
        &sacct_state,
        "COMPLETED",
        "ready",
        true,
    );

    let submit = run_cli_with_env(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        &[
            ("HPC_COMPOSE_FORCE_WATCH_UI", "1"),
            ("HPC_COMPOSE_DISABLE_WATCH_UI", "1"),
        ],
    );
    assert_success(&submit);
    let stdout = stdout_text(&submit);
    assert!(stdout.contains("watching job 12345"));
    assert!(stdout.contains("[app] ready"));
    assert!(stdout.contains("scheduler state: COMPLETED (sacct)"));
    assert!(stderr_text(&submit).contains("falling back to line mode"));
}

#[test]
fn stats_command_reports_live_step_metrics_and_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("stats-squeue.state");
    let sacct_state = tmpdir.path().join("stats-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("sstat.output");
    fs::write(
        &sstat_output,
        "\
JobID|NTasks|AveCPU|AveRSS|MaxRSS|TRESUsageInAve
12345.batch|1|00:00:01|1M|1M|cpu=00:00:01
12345.0|1|00:00:10|512M|1G|cpu=00:00:10,gres/gpuutil=65,gres/gpumem=1024M
12345.extern|1|00:00:01|1M|1M|cpu=00:00:01
12345.1|2|00:00:20|256M|512M|cpu=00:00:20
",
    )
    .expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats);
    let stdout = stdout_text(&stats);
    assert!(stdout.starts_with("Job 12345  "), "{stdout}");
    assert_eq!(kv_value(&stdout, "stats source").as_deref(), Some("sstat"));
    assert!(stdout.contains("\nSteps:\n"), "{stdout}");
    let step_rows: Vec<String> = normalized_lines(&stdout)
        .into_iter()
        .filter(|line| line.starts_with("12345."))
        .collect();
    assert!(
        step_rows.iter().any(|row| row.starts_with("12345.0 ")),
        "{stdout}"
    );
    assert!(
        step_rows.iter().any(|row| row.starts_with("12345.1 ")),
        "{stdout}"
    );
    assert!(
        step_rows
            .iter()
            .any(|row| row.split(' ').any(|cell| cell == "65")),
        "GPU utilization must reach the steps table:\n{stdout}"
    );
    assert!(!stdout.contains("12345.batch"));
    assert!(!stdout.contains("12345.extern"));

    let stats_json = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats_json);
    let value: Value = serde_json::from_str(&stdout_text(&stats_json)).expect("stats json");
    assert_eq!(value["job_id"], Value::from("12345"));
    assert_eq!(value["available"], Value::from(true));
    assert_eq!(value["source"], Value::from("sstat"));
    assert_eq!(value["record"]["job_id"], Value::from("12345"));
    let steps = value["steps"].as_array().expect("steps");
    assert_eq!(steps.len(), 2);
    assert_eq!(steps[0]["gpu_util"], Value::from("65"));
    assert_eq!(steps[0]["gpu_mem"], Value::from("1024M"));
    // gpu_count is an allocation figure (sacct AllocTRES), not an sstat usage
    // field, so a sstat-sourced step leaves it unset.
    assert_eq!(steps[0]["gpu_count"], Value::Null);
}

#[test]
fn metrics_probe_command_reports_json_without_requiring_native_capabilities() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let output = run_cli(
        tmpdir.path(),
        &[
            "metrics-probe",
            "--duration-seconds",
            "0",
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let value: Value = serde_json::from_str(&stdout_text(&output)).expect("metrics probe json");

    assert_eq!(value["schema_version"], Value::from(1));
    assert!(value["capabilities"]["perf_event_open"]["available"].is_boolean());
    assert!(value["capabilities"]["nvml"]["available"].is_boolean());
    assert!(value["capabilities"]["tracepoints"]["selected_tracepoints"].is_array());
    assert!(value["measurements"].is_object());
    assert!(value["recommendation"].is_string());
}

#[test]
fn stats_command_reports_sacct_accounting_outputs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("accounting-squeue.state");
    let sacct_state = tmpdir.path().join("accounting-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let accounting_output = tmpdir.path().join("accounting.output");
    fs::write(
        &accounting_output,
        "\
12345|demo|COMPLETED|0:0|120|4|480|00:01:00|cpu=4,mem=8G,gres/gpu=2|cpu=4,mem=8G|512M|cpu=00:01:00,mem=512M|1|acct|normal|gpu|2026-01-01T00:00:00|2026-01-01T00:02:00
12345.0|app|COMPLETED|0:0|100|4|400|00:01:00|cpu=4,mem=8G,gres/gpu=2|cpu=4,mem=8G|1G|cpu=00:01:00,mem=1G|1|acct|normal|gpu|2026-01-01T00:00:10|2026-01-01T00:01:50
",
    )
    .expect("accounting output");
    let sacct = write_fake_sacct_accounting(tmpdir.path(), &sacct_state, &accounting_output);
    let sstat_output = tmpdir.path().join("accounting-sstat.output");
    fs::write(&sstat_output, "").expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let text = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--accounting",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&text);
    let text_stdout = stdout_text(&text);
    assert!(text_stdout.contains("\nAccounting:\n"), "{text_stdout}");
    // Human text rounds to two decimals and binary units; JSON/CSV keep the
    // full precision checked below.
    for (key, value) in [
        ("source", "sacct"),
        ("allocated cpu hours", "0.13"),
        ("total cpu hours", "0.02"),
        ("allocated gpu hours", "0.07"),
        ("max rss", "1.0 GiB"),
    ] {
        assert_eq!(
            kv_value(&text_stdout, key).as_deref(),
            Some(value),
            "{key}:\n{text_stdout}"
        );
    }

    let json = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--accounting",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&json);
    let value: Value = serde_json::from_str(&stdout_text(&json)).expect("stats json");
    assert_eq!(value["accounting"]["available"], Value::from(true));
    assert_eq!(value["accounting"]["rows"].as_array().unwrap().len(), 2);
    assert_eq!(
        value["accounting"]["summary"]["memory_basis"],
        Value::from("allocation_tres")
    );
    let cpu_hours = value["accounting"]["summary"]["allocated_cpu_hours"]
        .as_f64()
        .expect("allocated cpu hours");
    let consumed = value["accounting"]["summary"]["total_cpu_hours"]
        .as_f64()
        .expect("consumed cpu hours");
    assert!((consumed - 60.0 / 3600.0).abs() < 1e-10);
    assert!((cpu_hours - 0.133_333).abs() < 1e-6, "{cpu_hours}");
    assert_eq!(
        value["accounting"]["summary"]["max_rss_bytes"],
        Value::from(1_073_741_824_u64)
    );

    let csv = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--accounting",
            "--format",
            "csv",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&csv);
    let csv_stdout = stdout_text(&csv);
    assert!(csv_stdout.contains("job_id,accounting_available,accounting_reason"));
    assert!(csv_stdout.contains("\"12345\",\"true\""));

    let jsonl = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--accounting",
            "--format",
            "jsonl",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&jsonl);
    let jsonl_stdout = stdout_text(&jsonl);
    assert!(jsonl_stdout.contains("\"record_type\":\"accounting_summary\""));
    assert!(jsonl_stdout.contains("\"record_type\":\"accounting_row\""));
}

#[test]
fn stats_accounting_handles_empty_and_failed_sacct() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let squeue_state = tmpdir.path().join("accounting-empty-squeue.state");
    let sacct_state = tmpdir.path().join("accounting-empty-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let empty_accounting = tmpdir.path().join("accounting-empty.output");
    fs::write(&empty_accounting, "").expect("empty accounting");
    let sacct = write_fake_sacct_accounting(tmpdir.path(), &sacct_state, &empty_accounting);
    let sstat_output = tmpdir.path().join("accounting-empty-sstat.output");
    fs::write(&sstat_output, "").expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let empty = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--accounting",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&empty);
    let empty_json: Value = serde_json::from_str(&stdout_text(&empty)).expect("empty json");
    assert_eq!(empty_json["accounting"]["available"], Value::from(false));
    assert!(
        empty_json["accounting"]["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("no accounting rows")
    );

    let failed_sacct = write_fake_sacct_failure(tmpdir.path());
    let failed = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--accounting",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            failed_sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&failed);
    assert!(stderr_text(&failed).contains("sacct accounting query failed"));
}

#[test]
fn stats_accounting_empty_rows_keep_json_shape_stable() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let squeue_state = tmpdir.path().join("accounting-empty-shape-squeue.state");
    let sacct_state = tmpdir.path().join("accounting-empty-shape-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let accounting_output = tmpdir.path().join("accounting-empty-shape.output");
    fs::write(&accounting_output, "").expect("empty accounting");
    let sstat_output = tmpdir.path().join("accounting-empty-shape-sstat.output");
    fs::write(&sstat_output, "").expect("empty sstat");

    let output = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--accounting",
            "--format",
            "json",
            "--sstat-bin",
            write_fake_sstat(tmpdir.path(), &sstat_output)
                .to_str()
                .expect("path"),
            "--squeue-bin",
            write_fake_squeue(tmpdir.path(), &squeue_state)
                .to_str()
                .expect("path"),
            "--sacct-bin",
            write_fake_sacct_accounting(tmpdir.path(), &sacct_state, &accounting_output)
                .to_str()
                .expect("path"),
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("stats json");
    assert_eq!(payload["accounting"]["available"], Value::from(false));
    assert_eq!(payload["accounting"]["source"], Value::from("sacct"));
    assert_eq!(payload["accounting"]["summary"], Value::Null);
    assert_eq!(
        payload["accounting"]["rows"].as_array().map(Vec::len),
        Some(0)
    );
    assert!(
        payload["accounting"]["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("no accounting rows")
    );
}

#[test]
fn stats_malformed_sacct_accounting_reports_line_number() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let squeue_state = tmpdir.path().join("stats-bad-accounting-squeue.state");
    let sacct_state = tmpdir.path().join("stats-bad-accounting-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let accounting_output = tmpdir.path().join("stats-bad-accounting.output");
    fs::write(
        &accounting_output,
        "\
JobIDRaw|JobName|State|ExitCode|ElapsedRaw|AllocCPUS|CPUTimeRAW|TotalCPU|AllocTRES|ReqTRES|MaxRSS|TRESUsageInTot|NNodes|Account|QOS|Partition|Start|End
12345|too|short
",
    )
    .expect("accounting output");
    let sacct = write_fake_sacct_accounting(tmpdir.path(), &sacct_state, &accounting_output);
    let sstat_output = tmpdir.path().join("stats-bad-accounting-sstat.output");
    fs::write(&sstat_output, "").expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--accounting",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&stats);
    let stderr = stderr_text(&stats);
    assert!(stderr.contains("malformed sacct accounting output on line 2"));
    assert!(stderr.contains("expected 18 fields"));
}

#[test]
fn stats_command_supports_jsonl_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("stats-jsonl-squeue.state");
    let sacct_state = tmpdir.path().join("stats-jsonl-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("stats-jsonl.output");
    fs::write(
        &sstat_output,
        "\
JobID|NTasks|AveCPU|AveRSS|MaxRSS|TRESUsageInAve
12345.0|1|00:00:10|512M|1G|cpu=00:00:10,gres/gpuutil=65,gres/gpumem=1024M
12345.1|2|00:00:20|256M|512M|cpu=00:00:20
",
    )
    .expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let stats_jsonl = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "jsonl",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats_jsonl);

    let stdout = stdout_text(&stats_jsonl);
    let records = stdout
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("jsonl record"))
        .collect::<Vec<_>>();
    let summary = records
        .iter()
        .find(|record| record["record_type"] == "summary")
        .expect("summary record");
    assert_eq!(summary["job_id"], Value::from("12345"));
    assert_eq!(summary["stats_source"], Value::from("sstat"));
    let steps = records
        .iter()
        .filter(|record| record["record_type"] == "step")
        .collect::<Vec<_>>();
    assert_eq!(steps.len(), 2, "{stdout}");
    assert_eq!(steps[0]["step"]["step_id"], Value::from("12345.0"));
    assert_eq!(steps[1]["step"]["step_id"], Value::from("12345.1"));
    assert!(
        records.iter().all(|record| matches!(
            record["record_type"].as_str(),
            Some("summary" | "note" | "step")
        )),
        "{stdout}"
    );
}

#[test]
fn stats_command_supports_csv_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("stats-csv-squeue.state");
    let sacct_state = tmpdir.path().join("stats-csv-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("stats-csv.output");
    fs::write(
        &sstat_output,
        "\
JobID|NTasks|AveCPU|AveRSS|MaxRSS|TRESUsageInAve
12345.0|1|00:00:10|512M|1G|cpu=00:00:10,gres/gpuutil=65,gres/gpumem=1024M
",
    )
    .expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let stats_csv = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "csv",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats_csv);
    let stdout = stdout_text(&stats_csv);
    assert!(stdout.contains("job_id,scheduler_state,scheduler_source,stats_source"));
    assert!(stdout.contains("\"12345\",\"RUNNING\",\"squeue\",\"sstat\""));
}

#[test]
fn stats_command_prefers_sampler_metrics_when_present() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_metrics_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());
    let squeue_state = tmpdir.path().join("sampler-squeue.state");
    let sacct_state = tmpdir.path().join("sampler-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("sampler-sstat.output");
    fs::write(
        &sstat_output,
        "\
JobID|NTasks|AveCPU|AveRSS|MaxRSS|TRESUsageInAve
12345.0|1|00:00:11|512M|1G|cpu=00:00:11
",
    )
    .expect("sstat output");
    let _runtime_sstat = write_fake_sstat(tmpdir.path(), &sstat_output);
    let stats_sstat_fail = write_fake_sstat_failure(tmpdir.path());
    let gpu_output = tmpdir.path().join("nvidia-smi-gpu.output");
    fs::write(
        &gpu_output,
        "0, GPU-aaaa, NVIDIA H100, 91, 77, 4096, 8192, 55, 220, 300\n",
    )
    .expect("gpu output");
    let gpu_processes = tmpdir.path().join("nvidia-smi-proc.output");
    fs::write(&gpu_processes, "GPU-aaaa, 4242, python, 2048\n").expect("gpu proc output");
    let _nvidia_smi = write_fake_nvidia_smi(tmpdir.path(), &gpu_output, &gpu_processes);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--sstat-bin",
            stats_sstat_fail.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats);
    let value: Value = serde_json::from_str(&stdout_text(&stats)).expect("stats json");
    assert_eq!(value["source"], Value::from("sampler"));
    assert_eq!(
        value["sampler"]["gpu"]["gpus"][0]["utilization_gpu"],
        Value::from("91")
    );
    assert_eq!(
        value["sampler"]["gpu"]["processes"][0]["pid"],
        Value::from("4242")
    );
    assert_eq!(value["steps"][0]["step_id"], Value::from("12345.0"));
    assert_eq!(value["steps"][0]["gpu_count"], Value::Null);
    assert_eq!(value["steps"][0]["ave_cpu"], Value::from("00:00:11"));
    assert!(
        value["metrics_dir"]
            .as_str()
            .unwrap_or_default()
            .ends_with("/.hpc-compose/12345/metrics")
    );

    let stats_explicit = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--format",
            "json",
            "--sstat-bin",
            stats_sstat_fail.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats_explicit);
    let explicit_value: Value =
        serde_json::from_str(&stdout_text(&stats_explicit)).expect("explicit stats json");
    assert_eq!(explicit_value["source"], Value::from("sampler"));
    assert_eq!(explicit_value["record"]["job_id"], Value::from("12345"));
    assert_eq!(
        explicit_value["sampler"]["gpu"]["processes"][0]["pid"],
        Value::from("4242")
    );
}

#[test]
fn stats_command_supports_explicit_job_id_without_metadata() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let squeue_state = tmpdir.path().join("stats-explicit-squeue.state");
    let sacct_state = tmpdir.path().join("stats-explicit-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("sstat-explicit.output");
    fs::write(&sstat_output, "67890.0|1|00:00:02|64M|128M|cpu=00:00:02\n").expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let stats_text = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "67890",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats_text);
    assert_eq!(
        stdout_text(&stats_text)
            .matches("GPU accounting metrics are unavailable")
            .count(),
        1
    );

    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "67890",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats);
    let value: Value = serde_json::from_str(&stdout_text(&stats)).expect("stats json");
    assert_eq!(value["job_id"], Value::from("67890"));
    assert_eq!(value["available"], Value::from(true));
    assert!(value["record"].is_null());
}

#[test]
fn stats_command_reports_unavailable_for_pending_and_completed_jobs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let sstat_output = tmpdir.path().join("sstat-empty.output");
    fs::write(&sstat_output, "").expect("empty sstat");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let pending_squeue_state = tmpdir.path().join("pending-squeue.state");
    let pending_sacct_state = tmpdir.path().join("pending-sacct.state");
    fs::write(&pending_squeue_state, "PENDING\n").expect("pending squeue");
    fs::write(&pending_sacct_state, "NONE\n").expect("pending sacct");
    let pending_squeue = write_fake_squeue(tmpdir.path(), &pending_squeue_state);
    let pending_sacct = write_fake_sacct(tmpdir.path(), &pending_sacct_state);
    let pending = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            pending_squeue.to_str().expect("path"),
            "--sacct-bin",
            pending_sacct.to_str().expect("path"),
        ],
    );
    assert_success(&pending);
    let pending_value: Value = serde_json::from_str(&stdout_text(&pending)).expect("pending json");
    assert_eq!(pending_value["available"], Value::from(false));
    assert!(
        pending_value["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("not running yet")
    );

    let completed_squeue_state = tmpdir.path().join("completed-squeue.state");
    let completed_sacct_state = tmpdir.path().join("completed-sacct.state");
    fs::write(&completed_squeue_state, "NONE\n").expect("completed squeue");
    fs::write(&completed_sacct_state, "COMPLETED\n").expect("completed sacct");
    let completed_squeue = write_fake_squeue(tmpdir.path(), &completed_squeue_state);
    let completed_sacct = write_fake_sacct(tmpdir.path(), &completed_sacct_state);
    let completed = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            completed_squeue.to_str().expect("path"),
            "--sacct-bin",
            completed_sacct.to_str().expect("path"),
        ],
    );
    assert_success(&completed);
    let completed_value: Value =
        serde_json::from_str(&stdout_text(&completed)).expect("completed json");
    assert_eq!(completed_value["available"], Value::from(false));
    assert!(
        completed_value["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("no longer running")
    );
}

#[test]
fn stats_command_surfaces_sstat_failures_and_malformed_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let squeue_state = tmpdir.path().join("stats-fail-squeue.state");
    let sacct_state = tmpdir.path().join("stats-fail-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let sstat_fail = write_fake_sstat_failure(tmpdir.path());
    let failed = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "42",
            "--sstat-bin",
            sstat_fail.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&failed);
    assert!(stderr_text(&failed).contains("sstat failed for job 42"));
    assert!(stderr_text(&failed).contains("job accounting unavailable"));

    let malformed_output = tmpdir.path().join("sstat-malformed.output");
    fs::write(&malformed_output, "12345.0|1|00:00:01\n").expect("malformed output");
    let sstat_bad = write_fake_sstat(tmpdir.path(), &malformed_output);
    let malformed = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--sstat-bin",
            sstat_bad.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&malformed);
    assert!(stderr_text(&malformed).contains("malformed sstat output"));
}

#[test]
fn cancel_uses_tracked_or_explicit_job_id() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let cancel_latest = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel_latest);
    assert!(stdout_text(&cancel_latest).contains("cancelled job: 12345"));

    let cancel_explicit = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "67890",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel_explicit);
    assert!(stdout_text(&cancel_explicit).contains("cancelled job: 67890"));

    let log = fs::read_to_string(scancel_log).expect("scancel log");
    assert!(log.contains("12345"));
    assert!(log.contains("67890"));
}

#[test]
fn cancel_preserves_scancel_stdout_order_json_field_and_error_precedence() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let scancel = tmpdir.path().join("scancel-with-stdout");
    write_script(
        &scancel,
        r#"#!/bin/bash
set -euo pipefail
printf 'scheduler accepted %s\n' "$1"
"#,
    );

    let text = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "701",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&text);
    assert_eq!(
        stdout_text(&text),
        "scheduler accepted 701\ncancelled job: 701\nnote: no tracked metadata was found for job 701\n"
    );

    let json = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "702",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&json);
    assert_eq!(
        stdout_text(&json),
        r#"{
  "schema_version": 1,
  "job_id": "702",
  "cancelled": true,
  "command_stdout": "scheduler accepted 702",
  "tracking_removed": false
}
"#
    );

    let failing_scancel = tmpdir.path().join("scancel-with-both-error-streams");
    write_script(
        &failing_scancel,
        r#"#!/bin/bash
set -euo pipefail
printf 'stdout fallback for %s\n' "$1"
printf 'stderr preferred for %s\n' "$1" >&2
exit 17
"#,
    );
    for (job_id, format_args) in [("703", &[][..]), ("704", &["--format", "json"][..])] {
        let mut args = vec![
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            job_id,
            "--yes",
            "--scancel-bin",
            failing_scancel.to_str().expect("path"),
        ];
        args.extend_from_slice(format_args);
        let failed = run_cli(tmpdir.path(), &args);
        assert_failure(&failed);
        assert!(stdout_text(&failed).is_empty());
        let stderr = stderr_text(&failed);
        assert!(
            stderr.contains(&format!(
                "scancel failed for job {job_id}: stderr preferred for {job_id}"
            )),
            "stderr must win when scancel writes both streams: {stderr}"
        );
        assert!(
            !stderr.contains(&format!("stdout fallback for {job_id}")),
            "stdout must be ignored when stderr is non-empty: {stderr}"
        );
    }
}

#[test]
fn cancel_reports_missing_record_and_scancel_failure() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let missing = run_cli(
        tmpdir.path(),
        &["cancel", "-f", compose.to_str().expect("path"), "--yes"],
    );
    assert_failure(&missing);
    assert!(stderr_text(&missing).contains("no tracked job for "));

    let scancel_log = tmpdir.path().join("scancel-fail.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, false);
    let failed = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "42",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_failure(&failed);
    assert!(stderr_text(&failed).contains("scancel failed for job 42"));
    assert!(stderr_text(&failed).contains("permission denied"));
}

#[test]
fn down_command_cancels_and_removes_tracking() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    assert!(tmpdir.path().join(".hpc-compose/latest.json").exists());
    assert!(tmpdir.path().join(".hpc-compose/jobs/12345.json").exists());

    let down = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&down);
    let payload: Value = serde_json::from_str(&stdout_text(&down)).expect("down json");
    assert_eq!(payload["job_id"], Value::from("12345"));
    assert_eq!(payload["cancelled"], Value::from(true));
    assert_eq!(payload["tracking_removed"], Value::from(true));
    assert!(
        fs::read_to_string(scancel_log)
            .expect("scancel log")
            .contains("12345")
    );
    assert!(!tmpdir.path().join(".hpc-compose/latest.json").exists());
    assert!(!tmpdir.path().join(".hpc-compose/jobs/12345.json").exists());
}

#[test]
fn down_removes_tracking_when_slurm_no_longer_knows_the_job_but_keeps_it_on_real_errors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let record = tmpdir.path().join(".hpc-compose/jobs/12345.json");
    assert!(record.exists());
    let down_with = |scancel: &Path| {
        run_cli(
            tmpdir.path(),
            &[
                "down",
                "-f",
                compose.to_str().expect("path"),
                "--yes",
                "--scancel-bin",
                scancel.to_str().expect("path"),
            ],
        )
    };

    // A permission/auth failure is a real error: down fails and the record
    // stays so the user can retry.
    let denied = tmpdir.path().join("scancel-denied");
    write_script(
        &denied,
        "#!/bin/bash\necho 'scancel: error: Kill job error on job id 12345: Access/permission denied' >&2\nexit 1\n",
    );
    let failed = down_with(&denied);
    assert_failure(&failed);
    assert!(
        stderr_text(&failed).contains("permission denied"),
        "{}",
        stderr_text(&failed)
    );
    assert!(
        record.exists(),
        "a failed teardown must keep the tracking record"
    );

    // Slurm already forgot the job (it finished or was purged): down says
    // so and still removes the tracked metadata.
    let gone = tmpdir.path().join("scancel-gone");
    write_script(
        &gone,
        "#!/bin/bash\necho 'scancel: error: Kill job error on job id 12345: Invalid job id specified' >&2\nexit 1\n",
    );
    let removed = down_with(&gone);
    assert_success(&removed);
    let stderr = stderr_text(&removed);
    assert!(
        stderr.contains("Slurm no longer tracks job 12345"),
        "{stderr}"
    );
    assert!(!record.exists(), "teardown must remove the stale record");
    assert!(!tmpdir.path().join(".hpc-compose/latest.json").exists());
}

#[test]
fn run_command_sanitizes_default_script_path_for_service_names() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: demo
slurm:
  cache_dir: {}
services:
  "svc.name":
    image: {}
"#,
            tmpdir.path().join("cache").display(),
            local_image.display()
        ),
    );
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let run = run_cli(
        tmpdir.path(),
        &[
            "run",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
            "svc.name",
            "--",
            "/bin/true",
        ],
    );
    assert_success(&run);
    assert!(
        tmpdir
            .path()
            .join("hpc-compose-run-svc_x2e_name.sbatch")
            .exists()
    );
    assert!(tmpdir.path().join(".hpc-compose/latest-run.json").exists());
}

#[test]
fn run_command_executes_one_off_service_and_tracks_latest_run() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: demo
services:
  db:
    image: {}
    command: /bin/true
  app:
    image: {}
    depends_on:
      - db
    command: /bin/false
"#,
            local_image.display(),
            local_image.display()
        ),
    );
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let script_out = tmpdir.path().join("run.sbatch");

    let run = run_cli(
        tmpdir.path(),
        &[
            "run",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
            "app",
            "--",
            "/bin/echo",
            "--",
            "one-off",
            "opaque-positional-credential",
        ],
    );
    assert_success(&run);
    let stdout = stdout_text(&run);
    assert_submitted(&run, "12345");
    assert!(stdout.contains("watching job 12345"));

    let latest_run = tmpdir.path().join(".hpc-compose/latest-run.json");
    assert!(latest_run.exists());
    let record: Value = serde_json::from_str(&fs::read_to_string(&latest_run).expect("latest run"))
        .expect("latest run json");
    assert_eq!(record["kind"], Value::from("run"));
    assert_eq!(record["service_name"], Value::from("app"));
    assert!(record["command_override"].is_null());
    for name in ["latest-run.json", "jobs/12345.json"] {
        let saved = fs::read_to_string(tmpdir.path().join(".hpc-compose").join(name)).unwrap();
        assert!(!saved.contains("opaque-positional-credential"));
    }

    let rendered = fs::read_to_string(&script_out).expect("rendered run script");
    assert!(rendered.contains("opaque-positional-credential"));
    assert!(rendered.contains("hpc-compose:app"));
    assert!(!rendered.contains("hpc-compose:db"));
    assert_eq!(rendered.matches("  register_service ").count(), 1);
}

#[test]
fn up_command_passes_job_dependencies_on_sbatch_cli() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  dependency:
    id: "12345"
    condition: afterok
    singleton: true
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let sbatch_log = tmpdir.path().join("sbatch.log");
    let sbatch = write_fake_sbatch_with_log(tmpdir.path(), &sbatch_log);
    let script_out = tmpdir.path().join("dependency.sbatch");

    let up = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&up);
    let sbatch_args = fs::read_to_string(&sbatch_log).expect("sbatch log");
    assert!(sbatch_args.contains("--dependency=afterok:12345,singleton"));
    let script = fs::read_to_string(&script_out).expect("script");
    assert!(!script.contains("#SBATCH --dependency"));
}

#[test]
fn run_command_passes_scheduler_dependency_to_sbatch_cli_and_tracks_latest_run() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  dependency:
    id: "12345"
    condition: afterok
    singleton: true
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let sbatch_log = tmpdir.path().join("sbatch.log");
    let sbatch = write_fake_sbatch_with_log(tmpdir.path(), &sbatch_log);
    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let script_out = tmpdir.path().join("run-dependency.sbatch");

    let run = run_cli(
        tmpdir.path(),
        &[
            "run",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
            "app",
            "--",
            "/bin/true",
        ],
    );
    assert_success(&run);
    let sbatch_args = fs::read_to_string(&sbatch_log).expect("sbatch log");
    assert!(sbatch_args.contains("--dependency=afterok:12345,singleton"));
    assert!(tmpdir.path().join(".hpc-compose/latest-run.json").exists());
    assert!(!tmpdir.path().join(".hpc-compose/latest.json").exists());
    let script = fs::read_to_string(script_out).expect("script");
    assert!(!script.contains("#SBATCH --dependency"));
}

#[test]
fn run_command_rejects_arrays_before_sbatch_and_script_write() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "array-run.yaml",
        &format!(
            r#"
slurm:
  array: 0-3
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let sbatch_log = tmpdir.path().join("sbatch.log");
    let sbatch = write_fake_sbatch_with_log(tmpdir.path(), &sbatch_log);
    let script_out = tmpdir.path().join("run-array.sbatch");

    let output = run_cli(
        tmpdir.path(),
        &[
            "run",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
            "app",
            "--",
            "/bin/true",
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("slurm.array requires --detach"));
    assert!(!script_out.exists());
    assert!(!sbatch_log.exists());
}

#[test]
fn up_host_backend_detach_renders_direct_host_runtime() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        "host.yaml",
        &format!(
            r#"
name: host-demo
runtime:
  backend: host
slurm:
  job_name: host-demo
  time: "00:02:00"
  cache_dir: {}
services:
  app:
    command:
      - bash
      - -lc
      - echo host-runtime
"#,
            tmpdir.path().join("cache").display()
        ),
    );
    let sbatch_log = tmpdir.path().join("sbatch.log");
    let sbatch = write_fake_sbatch_with_log(tmpdir.path(), &sbatch_log);
    let script_out = tmpdir.path().join("host.sbatch");

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let script = fs::read_to_string(&script_out).expect("script");
    assert!(script.contains("hpc-compose:app"));
    assert!(script.contains("'echo host-runtime'"));
    assert!(!script.contains("--container-image"));
    assert!(!script.contains("--container-env"));
    assert!(!script.contains("apptainer exec"));
    assert!(!script.contains("singularity exec"));
    assert!(
        fs::read_to_string(sbatch_log)
            .expect("sbatch log")
            .contains("host.sbatch")
    );
}

#[test]
fn up_gres_overrides_gpu_aliases_in_allocation_and_service_steps() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("trainer.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "gres.yaml",
        &format!(
            r#"
name: gres-demo
slurm:
  job_name: gres-demo
  time: "00:02:00"
  cache_dir: {}
  gres: gpu:h100:4
services:
  trainer:
    image: {}
    command:
      - python
      - train.py
    slurm:
      gres: gpu:h100:1
"#,
            tmpdir.path().join("cache").display(),
            local_image.display()
        ),
    );
    let sbatch = write_fake_sbatch(tmpdir.path());
    let script_out = tmpdir.path().join("gres.sbatch");

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let script = fs::read_to_string(script_out).expect("script");
    assert!(script.contains("#SBATCH --gres=gpu:h100:4"));
    assert!(!script.contains("#SBATCH --gpus=8"));
    assert!(script.contains("--gres=gpu:h100:1"));
    assert!(!script.contains("--gpus=2"));
}

#[test]
fn local_submit_rejects_scheduler_arrays_and_dependencies() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let array_compose = write_compose(
        tmpdir.path(),
        "array.yaml",
        &format!(
            r#"
slurm:
  array: 0-3
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let array = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            array_compose.to_str().expect("path"),
        ],
    );
    assert_failure(&array);
    assert!(stderr_text(&array).contains("--local does not support slurm.array"));

    let dependency_compose = write_compose(
        tmpdir.path(),
        "dependency.yaml",
        &format!(
            r#"
slurm:
  dependency: "12345"
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let dependency = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            dependency_compose.to_str().expect("path"),
        ],
    );
    assert_failure(&dependency);
    assert!(stderr_text(&dependency).contains("--local does not support Slurm job dependencies"));
}

#[test]
fn array_submit_requires_detached_mode() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  array: 0-3
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let sbatch = write_fake_sbatch(tmpdir.path());

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("slurm.array requires --detach"));
}

#[test]
fn run_image_mode_submits_ephemeral_one_service_plan() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let script_out = tmpdir.path().join("ephemeral.sbatch");

    let run = run_cli(
        tmpdir.path(),
        &[
            "run",
            "--image",
            local_image.to_str().expect("path"),
            "--mem",
            "2G",
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
            "--",
            "/bin/echo",
            "--",
            "hello",
        ],
    );
    assert_success(&run);
    assert_submitted(&run, "12345");
    assert!(tmpdir.path().join(".hpc-compose/latest-run.json").exists());
    let script = fs::read_to_string(&script_out).expect("script");
    assert!(script.contains("#SBATCH --mem=2G"));
    assert!(script.contains("hpc-compose:run"));
    assert!(script.contains("'/bin/echo'"));
    assert!(script.contains("'--'"));
}

#[test]
fn run_image_mode_rejects_service_like_mixed_form() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");

    let output = run_cli(
        tmpdir.path(),
        &[
            "run",
            "--image",
            local_image.to_str().expect("path"),
            "app",
            "--",
            "/bin/true",
        ],
    );
    assert_failure(&output);
    let stderr = stderr_text(&output);
    assert!(stderr.contains("cannot include a"));
    assert!(stderr.contains("service name"));
}

#[test]
fn run_image_rejects_invalid_env_entries_before_launch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let sbatch_log = tmpdir.path().join("sbatch.log");
    let sbatch = write_fake_sbatch_with_log(tmpdir.path(), &sbatch_log);
    let script_out = tmpdir.path().join("ephemeral.sbatch");

    let output = run_cli(
        tmpdir.path(),
        &[
            "run",
            "--image",
            local_image.to_str().expect("path"),
            "--env",
            "BROKEN",
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
            "--",
            "/bin/true",
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("--env entries must use KEY=VALUE syntax"));
    assert!(!script_out.exists());
    assert!(!sbatch_log.exists());
}

#[test]
fn run_image_dataset_and_output_bind_dataset_ro_and_export_artifacts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let dataset = tmpdir.path().join("dataset");
    fs::create_dir_all(&dataset).expect("dataset dir");
    let results = tmpdir.path().join("results");

    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let script_out = tmpdir.path().join("ephemeral.sbatch");

    let run = run_cli(
        tmpdir.path(),
        &[
            "run",
            "--image",
            local_image.to_str().expect("path"),
            "--dataset",
            dataset.to_str().expect("path"),
            "--output",
            results.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
            "--",
            "python",
            "infer.py",
        ],
    );
    assert_success(&run);

    // The dataset is bound read-only at the dataset container destination.
    let script = fs::read_to_string(&script_out).expect("script");
    assert!(
        script.contains(&format!("{}:/hpc-compose/dataset:ro", dataset.display())),
        "dataset must be bound read-only:\n{script}"
    );
    // Both in-job env vars point the command at the container destinations.
    assert!(script.contains("HPC_COMPOSE_DATASET_DIR=/hpc-compose/dataset"));
    assert!(script.contains("HPC_COMPOSE_OUTPUT_DIR=/hpc-compose/job/output"));
    // --output flips the artifacts pipeline on; the output path is collected.
    assert!(script.contains("ARTIFACTS_DIR="));

    // The submission record exports artifacts into the host --output directory.
    let record: Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/latest-run.json"))
            .expect("latest run"),
    )
    .expect("latest run json");
    assert_eq!(
        record["artifact_export_dir"],
        Value::from(results.display().to_string())
    );
}

#[test]
fn run_image_dataset_missing_path_bails_before_submission() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let missing = tmpdir.path().join("does-not-exist");
    let sbatch_log = tmpdir.path().join("sbatch.log");
    let sbatch = write_fake_sbatch_with_log(tmpdir.path(), &sbatch_log);
    let script_out = tmpdir.path().join("ephemeral.sbatch");

    let output = run_cli(
        tmpdir.path(),
        &[
            "run",
            "--image",
            local_image.to_str().expect("path"),
            "--dataset",
            missing.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
            "--",
            "/bin/true",
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("--dataset path does not exist"));
    // No rendering and no submission happen when the dataset is missing.
    assert!(!script_out.exists());
    assert!(!sbatch_log.exists());
}

#[test]
fn run_dataset_and_output_require_image_mode() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let dataset = tmpdir.path().join("dataset");
    fs::create_dir_all(&dataset).expect("dataset dir");

    let output = run_cli(
        tmpdir.path(),
        &[
            "run",
            "--dataset",
            dataset.to_str().expect("path"),
            "--output",
            tmpdir.path().join("results").to_str().expect("path"),
            "app",
            "--",
            "/bin/true",
        ],
    );
    assert_failure(&output);
    // The diagnostic is line-wrapped by the error renderer, so assert on tokens
    // rather than a contiguous phrase.
    let stderr = stderr_text(&output);
    assert!(stderr.contains("--dataset"));
    assert!(stderr.contains("--output"));
    assert!(stderr.contains("require"));
    assert!(stderr.contains("--image"));
}

#[test]
fn run_image_local_tracks_latest_run_backend_without_main_latest() {
    if std::env::consts::OS != "linux" {
        return;
    }

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let script_out = tmpdir.path().join("ephemeral.local.sh");
    let enroot = write_fake_enroot(tmpdir.path());

    let output = run_cli(
        tmpdir.path(),
        &[
            "run",
            "--image",
            local_image.to_str().expect("path"),
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
            "--",
            "/bin/true",
        ],
    );
    assert_success(&output);
    assert!(script_out.exists());
    assert!(tmpdir.path().join(".hpc-compose/latest-run.json").exists());
    assert!(!tmpdir.path().join(".hpc-compose/latest.json").exists());
    let record: Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/latest-run.json"))
            .expect("latest run"),
    )
    .expect("latest run json");
    assert_eq!(record["kind"], Value::from("run"));
    assert_eq!(record["backend"], Value::from("local"));
}

#[test]
fn run_image_local_invalid_env_does_not_render_or_track() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let script_out = tmpdir.path().join("ephemeral.local.sh");

    let output = run_cli(
        tmpdir.path(),
        &[
            "run",
            "--image",
            local_image.to_str().expect("path"),
            "--local",
            "--env",
            "BROKEN",
            "--skip-prepare",
            "--no-preflight",
            "--script-out",
            script_out.to_str().expect("path"),
            "--",
            "/bin/true",
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("--env entries must use KEY=VALUE syntax"));
    assert!(!script_out.exists());
    assert!(!tmpdir.path().join(".hpc-compose/latest-run.json").exists());
}

#[test]
fn shell_command_invokes_srun_pty_with_image_resources_and_env() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let srun_log = tmpdir.path().join("srun.log");
    let srun = tmpdir.path().join("srun-shell");
    write_script(
        &srun,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf 'args:%s\n' "$*" >> '{}'
printf 'env:%s\n' "${{FOO:-}}" >> '{}'
exit 0
"#,
            srun_log.display(),
            srun_log.display()
        ),
    );

    let shell = run_cli(
        tmpdir.path(),
        &[
            "shell",
            "--image",
            local_image.to_str().expect("path"),
            "--gpus",
            "1",
            "--env",
            "FOO=bar",
            "--srun-bin",
            srun.to_str().expect("path"),
        ],
    );
    assert_success(&shell);
    let log = fs::read_to_string(&srun_log).expect("srun log");
    assert!(log.contains("--pty"));
    assert!(log.contains(&format!("--container-image={}", local_image.display())));
    assert!(log.contains("--gpus=1"));
    assert!(log.contains("--container-env=FOO"));
    assert!(log.contains("bash -l"));
    assert!(log.contains("env:bar"));
}

#[test]
fn shell_rejects_invalid_env_before_srun() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let srun_log = tmpdir.path().join("srun.log");
    let srun = tmpdir.path().join("srun-shell-invalid-env");
    write_script(
        &srun,
        &format!(
            "#!/bin/bash\nset -euo pipefail\nprintf '%s\\n' \"$*\" >> '{}'\nexit 0\n",
            srun_log.display()
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "shell",
            "--image",
            local_image.to_str().expect("path"),
            "--env",
            "BROKEN",
            "--srun-bin",
            srun.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("--env entries must use KEY=VALUE syntax"));
    assert!(!srun_log.exists());
}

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
fn cancel_without_job_id_targets_newest_run_record() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let mut main_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("main.sbatch"),
        &plan,
        "11111",
    )
    .expect("main record");
    main_record.submitted_at = 10;
    write_submission_record(&main_record).expect("write main");

    let mut run_record = build_submission_record_with_options(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("run.sbatch"),
        &plan,
        "22222",
        &SubmissionRecordBuildOptions {
            kind: SubmissionKind::Run,
            service_name: Some("app".into()),
            command_override: Some(vec!["/bin/true".into()]),
            ..SubmissionRecordBuildOptions::default()
        },
    )
    .expect("run record");
    run_record.submitted_at = 11;
    write_submission_record(&run_record).expect("write run");

    let cancel = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel);
    assert_eq!(
        fs::read_to_string(&scancel_log)
            .expect("scancel log")
            .trim(),
        "22222"
    );
}

#[test]
fn cancel_explicit_untracked_job_json_reports_no_tracking_removed() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let output = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "99999",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("cancel json");
    assert_eq!(payload["job_id"], Value::from("99999"));
    assert_eq!(payload["cancelled"], Value::from(true));
    assert_eq!(payload["tracking_removed"], Value::from(false));
    assert_eq!(
        fs::read_to_string(scancel_log).expect("scancel log").trim(),
        "99999"
    );
}

#[test]
fn down_local_record_without_state_reports_not_running_and_removes_tracking() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let mut record = build_submission_record_with_backend_and_options(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("local.sh"),
        &plan,
        "local-missing-state",
        SubmissionBackend::Local,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record");
    record.submitted_at = 1;
    write_submission_record(&record).expect("write record");
    assert!(
        tmpdir
            .path()
            .join(".hpc-compose/jobs/local-missing-state.json")
            .exists()
    );
    assert!(!state_path_for_record(&record).exists());

    let output = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "local-missing-state",
            "--yes",
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("down json");
    assert_eq!(payload["job_id"], Value::from("local-missing-state"));
    assert_eq!(payload["cancelled"], Value::from(false));
    assert_eq!(payload["tracking_removed"], Value::from(true));
    assert!(
        !tmpdir
            .path()
            .join(".hpc-compose/jobs/local-missing-state.json")
            .exists()
    );
}

#[test]
fn down_local_record_with_stale_pid_reports_not_running_and_removes_tracking() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let mut record = build_submission_record_with_backend_and_options(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("local.sh"),
        &plan,
        "local-stale-pid",
        SubmissionBackend::Local,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record");
    record.submitted_at = 1;
    write_submission_record(&record).expect("write record");
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state parent")).expect("state dir");
    fs::write(&state_path, r#"{"supervisor_pid":999999999}"#).expect("state");

    let output = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "local-stale-pid",
            "--yes",
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("down json");
    assert_eq!(payload["job_id"], Value::from("local-stale-pid"));
    assert_eq!(payload["cancelled"], Value::from(false));
    assert_eq!(payload["tracking_removed"], Value::from(true));
    assert!(
        !tmpdir
            .path()
            .join(".hpc-compose/jobs/local-stale-pid.json")
            .exists()
    );
}

#[test]
fn tracked_job_resolution_rejects_duplicate_job_ids_without_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for project in ["alpha", "beta"] {
        let project_dir = tmpdir.path().join(project);
        fs::create_dir_all(&project_dir).expect("project dir");
        let cache_dir = project_dir.join("cache");
        let compose = write_prepare_compose(&project_dir, &cache_dir);
        let plan = runtime_plan(&compose);
        let mut record = build_submission_record(
            &compose,
            &project_dir,
            &project_dir.join("job.sbatch"),
            &plan,
            "424242",
        )
        .expect("record");
        record.submitted_at = if project == "alpha" { 1 } else { 2 };
        write_submission_record(&record).expect("write record");
    }

    let status = run_cli(
        tmpdir.path(),
        &["status", "--job-id", "424242", "--format", "json"],
    );
    assert_failure(&status);
    let stderr = stderr_text(&status);
    assert!(stderr.contains("multiple tracked submissions with job id '424242'"));
    assert!(stderr.contains("disambiguate"), "stderr:\n{stderr}");
}

#[test]
fn status_explicit_job_id_prefers_current_compose_record_over_repo_duplicate() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut current_compose = None;
    for project in ["alpha", "beta"] {
        let project_dir = tmpdir.path().join(project);
        fs::create_dir_all(&project_dir).expect("project dir");
        let cache_dir = project_dir.join("cache");
        let compose = write_prepare_compose(&project_dir, &cache_dir);
        let plan = runtime_plan(&compose);
        let mut record = build_submission_record(
            &compose,
            &project_dir,
            &project_dir.join("job.sbatch"),
            &plan,
            "424242",
        )
        .expect("record");
        record.submitted_at = if project == "alpha" { 1 } else { 2 };
        write_submission_record(&record).expect("write record");
        if project == "alpha" {
            current_compose = Some(compose);
        }
    }
    let compose = current_compose.expect("current compose");
    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "424242",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    let payload: Value = serde_json::from_str(&stdout_text(&status)).expect("status json");
    assert_eq!(payload["record"]["job_id"], Value::from("424242"));
    assert_eq!(
        payload["record"]["compose_file"],
        Value::from(compose.display().to_string())
    );
    assert_eq!(payload["scheduler"]["state"], Value::from("COMPLETED"));
}

#[test]
fn status_duplicate_job_id_without_file_reports_disambiguation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for project in ["alpha", "beta"] {
        let project_dir = tmpdir.path().join(project);
        fs::create_dir_all(&project_dir).expect("project dir");
        let cache_dir = project_dir.join("cache");
        let compose = write_prepare_compose(&project_dir, &cache_dir);
        let plan = runtime_plan(&compose);
        let mut record = build_submission_record(
            &compose,
            &project_dir,
            &project_dir.join("job.sbatch"),
            &plan,
            "525252",
        )
        .expect("record");
        record.submitted_at = if project == "alpha" { 1 } else { 2 };
        write_submission_record(&record).expect("write record");
    }

    let status = run_cli(
        tmpdir.path(),
        &["status", "--job-id", "525252", "--format", "json"],
    );
    assert_failure(&status);
    let stderr = stderr_text(&status);
    assert!(stderr.contains("multiple tracked submissions with job id '525252'"));
    assert!(stderr.contains("disambiguate"), "stderr:\n{stderr}");
}

#[test]
fn down_with_purge_cache_requires_tracked_artifact_snapshot() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    if let Some(parent) = plan.ordered_services[0].runtime_image.parent() {
        fs::create_dir_all(parent).expect("runtime image dir");
    }
    fs::write(&plan.ordered_services[0].runtime_image, "runtime").expect("runtime image");

    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);
    let cancel = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--purge-cache",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_failure(&cancel);
    assert!(
        stderr_text(&cancel).contains("refusing --purge-cache"),
        "stderr:\n{}",
        stderr_text(&cancel)
    );
    assert!(plan.ordered_services[0].runtime_image.exists());
    assert!(
        !scancel_log.exists()
            || fs::read_to_string(&scancel_log)
                .expect("scancel log")
                .trim()
                .is_empty()
    );
}

#[test]
fn submit_json_keeps_stdout_parseable_when_resume_diff_blocks_submission() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let resume_dir = tmpdir.path().join("resume");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: demo
slurm:
  cache_dir: {}
  resume:
    path: {}
services:
  app:
    image: {}
    command: /bin/true
"#,
            tmpdir.path().join("cache").display(),
            resume_dir.display(),
            local_image.display()
        ),
    );
    let sbatch = write_fake_sbatch(tmpdir.path());

    let first_submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&first_submit);

    fs::write(
        &compose,
        format!(
            r#"
name: demo
slurm:
  cache_dir: {}
  resume:
    path: {}
services:
  app:
    image: {}
    command:
      - /bin/echo
      - changed
"#,
            tmpdir.path().join("cache").display(),
            resume_dir.display(),
            local_image.display()
        ),
    )
    .expect("rewrite compose");

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_failure(&submit);
    assert!(stdout_text(&submit).trim().is_empty());
    assert!(stderr_text(&submit).contains("resume config drift detected"));

    let diff_only = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--resume-diff-only",
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_failure(&diff_only);
    assert!(stdout_text(&diff_only).trim().is_empty());
    assert!(stderr_text(&diff_only).contains("--resume-diff-only does not support --format json"));
}

#[test]
fn status_reports_missing_record_cleanly() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let status = run_cli(
        tmpdir.path(),
        &["status", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&status);
    assert!(stderr_text(&status).contains("no tracked job for "));
}

#[test]
fn debug_reports_missing_and_failed_tracked_runs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let missing = run_cli(
        tmpdir.path(),
        &[
            "debug",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&missing);
    let missing_payload: Value =
        serde_json::from_str(&stdout_text(&missing)).expect("debug missing json");
    assert_eq!(missing_payload["tracked"], Value::from(false));
    assert!(
        missing_payload["recommendation"]
            .as_str()
            .unwrap_or_default()
            .contains("hpc-compose plan")
    );

    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    fs::write(
        log_dir.join(log_file_name_for_service("app")),
        "service start\nservice boom\n",
    )
    .expect("service log");
    let batch_log = tmpdir
        .path()
        .join(".hpc-compose/logs/hpc-compose-12345.out");
    fs::create_dir_all(batch_log.parent().expect("batch log dir")).expect("batch log dir");
    fs::write(&batch_log, "batch fail\n").expect("batch log");

    let squeue_state = tmpdir.path().join("debug-squeue.state");
    let sacct_state = tmpdir.path().join("debug-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "FAILED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let debug = run_cli(
        tmpdir.path(),
        &[
            "debug",
            "-f",
            compose.to_str().expect("path"),
            "--lines",
            "1",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&debug);
    let debug_stdout = stdout_text(&debug);
    assert!(debug_stdout.starts_with("Verdict: "), "{debug_stdout}");
    assert!(debug_stdout.contains("FAILED"), "{debug_stdout}");
    assert!(debug_stdout.contains("batch log: "), "{debug_stdout}");
    assert!(debug_stdout.contains("batch fail"));
    assert!(debug_stdout.contains("app log: "), "{debug_stdout}");

    // Once the state names the failed service, its error leads, each fact is
    // stated once, and the advice points at that service.
    fs::write(
        log_dir.join(log_file_name_for_service("app")),
        "step 12\nTraceback (most recent call last):\n  File \"train.py\", line 88\ntorch.OutOfMemoryError: CUDA out of memory.\n",
    )
    .expect("service log");
    fs::write(
        log_dir.parent().expect("job dir").join("state.json"),
        r#"{"job_status":"FAILED","job_exit_code":1,"services":[{"service_name":"app","step_name":"hpc-compose:app","log_path":"/unused","status":"failed","last_exit_code":1}]}"#,
    )
    .expect("state");
    let scheduler = [
        "--squeue-bin",
        squeue.to_str().expect("path"),
        "--sacct-bin",
        sacct.to_str().expect("path"),
    ];
    let run = |command: &[&str]| {
        let output = run_cli(tmpdir.path(), &[command, &scheduler].concat());
        assert_success(&output);
        stdout_text(&output)
    };
    let text = run(&["debug"]);
    assert_eq!(
        text.lines().next(),
        Some(
            "Verdict: service 'app' failed (exit 1); log: torch.OutOfMemoryError: CUDA out of memory."
        ),
        "{text}"
    );
    for once in [
        "likely cause: the GPU ran out of memory",
        "  fix: ",
        "  next command: ",
    ] {
        assert_eq!(text.matches(once).count(), 1, "{once}\n{text}");
    }
    assert!(text.contains(" --service app"), "{text}");
    assert!(!text.contains("--preflight"), "{text}");
    let status = run(&["status"]);
    assert!(
        status.contains("\nNext:\n  hpc-compose debug\n"),
        "{status}"
    );
    assert!(debug_stdout.contains("service boom"));
    assert!(debug_stdout.contains("hpc-compose debug"));
    assert!(debug_stdout.contains("--preflight"));
}

#[test]
fn debug_preflight_includes_findings_and_fails_on_preflight_error() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing_image = tmpdir.path().join("missing.sqsh");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
"#,
            missing_image.display()
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "debug",
            "--preflight",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_failure(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("debug json");
    assert_eq!(payload["tracked"], Value::from(false));
    assert!(payload["preflight"].is_object());
    assert!(stderr_text(&output).contains("preflight failed"));
}

#[test]
fn debug_job_id_uses_resolved_record_compose_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let nested = tmpdir.path().join("nested");
    fs::create_dir_all(&nested).expect("nested dir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(&nested, &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let squeue_state = tmpdir.path().join("debug-resolved-squeue.state");
    let sacct_state = tmpdir.path().join("debug-resolved-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let debug = run_cli(
        tmpdir.path(),
        &[
            "debug",
            "--job-id",
            "12345",
            "--preflight",
            "--format",
            "json",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&debug);
    let payload: Value = serde_json::from_str(&stdout_text(&debug)).expect("debug json");
    assert_eq!(payload["tracked"], Value::from(true));
    assert_eq!(
        payload["compose_file"],
        Value::from(compose.display().to_string())
    );
    assert_eq!(payload["job_id"], Value::from("12345"));
    assert!(payload["preflight"].is_object());
}

#[test]
fn submit_watch_covers_completed_and_failed_states() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());

    let success_squeue_state = tmpdir.path().join("watch-success-squeue.state");
    let success_sacct_state = tmpdir.path().join("watch-success-sacct.state");
    let success_squeue = write_fake_squeue(tmpdir.path(), &success_squeue_state);
    let success_sacct = write_fake_sacct(tmpdir.path(), &success_sacct_state);
    let success_sbatch = write_fake_watch_sbatch(
        tmpdir.path(),
        "12345",
        &success_squeue_state,
        &success_sacct_state,
        "COMPLETED",
        "ready",
        true,
    );

    let success = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            success_sbatch.to_str().expect("path"),
            "--squeue-bin",
            success_squeue.to_str().expect("path"),
            "--sacct-bin",
            success_sacct.to_str().expect("path"),
        ],
    );
    assert_success(&success);
    let success_stdout = stdout_text(&success);
    assert!(success_stdout.contains("watching job 12345"));
    assert!(!success_stdout.contains("scheduler state: unknown (local-only)"));
    assert!(success_stdout.contains("scheduler state: COMPLETED (sacct)"));
    assert!(success_stdout.contains("[app] ready"));

    let failure_squeue_state = tmpdir.path().join("watch-failure-squeue.state");
    let failure_sacct_state = tmpdir.path().join("watch-failure-sacct.state");
    let failure_squeue = write_fake_squeue(tmpdir.path(), &failure_squeue_state);
    let failure_sacct = write_fake_sacct(tmpdir.path(), &failure_sacct_state);
    let failure_sbatch = write_fake_watch_sbatch(
        tmpdir.path(),
        "12346",
        &failure_squeue_state,
        &failure_sacct_state,
        "FAILED",
        "boom",
        false,
    );

    let failure = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            failure_sbatch.to_str().expect("path"),
            "--squeue-bin",
            failure_squeue.to_str().expect("path"),
            "--sacct-bin",
            failure_sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&failure);
    assert!(stdout_text(&failure).contains("[app] boom"));
    assert!(stderr_text(&failure).contains("finished in scheduler state FAILED"));
}

/// What a finished job left in its tracked directory before the scheduler
/// reported it terminal.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TrackedEvidence {
    /// Nothing: the batch script never recorded how the job ended.
    None,
    /// The runtime state only, as for a job without `slurm.metrics`.
    StateOnly,
    /// The runtime state, host facts, and GPU samples for the whole run.
    StateAndGpuMetrics,
}

/// Writes the evidence a real batch script would have left for `job_id` into
/// a staging directory and returns it.
fn write_tracked_evidence(
    tmpdir: &Path,
    job_id: &str,
    evidence: TrackedEvidence,
    succeeded: bool,
) -> PathBuf {
    const STARTED_AT: u64 = 1_700_000_010;
    const FINISHED_AT: u64 = STARTED_AT + 120;
    let dir = tmpdir.join(format!("evidence-{job_id}"));
    fs::create_dir_all(&dir).expect("evidence dir");
    if evidence == TrackedEvidence::None {
        return dir;
    }
    let exit_code = if succeeded { 0 } else { 1 };
    fs::write(
        dir.join("state.json"),
        serde_json::json!({
            "job_status": if succeeded { "completed" } else { "failed" },
            "lifecycle": "terminal",
            "job_started_at": STARTED_AT,
            "job_finished_at": FINISHED_AT,
            "job_exit_code": exit_code,
            "services": [{
                "service_name": "app",
                "started_at": STARTED_AT,
                "finished_at": FINISHED_AT,
                "last_exit_code": exit_code,
                "completed_successfully": succeeded,
                "readiness_configured": false
            }]
        })
        .to_string(),
    )
    .expect("state.json");
    if evidence == TrackedEvidence::StateAndGpuMetrics {
        fs::write(
            dir.join("host.json"),
            serde_json::json!({
                "schema_version": 1,
                "node_count": 1,
                "gpus": [{"vendor": "nvidia", "name": "NVIDIA RTX 4090", "memory_total_mib": 24564}]
            })
            .to_string(),
        )
        .expect("host.json");
        // The GPU idles for the first 30 seconds, then works at 82 %.
        write_gpu_sampler_output(&dir, STARTED_AT, 30, 82);
    }
    dir
}

/// The receipt follows the terminal's glyph support, so each run states the
/// locale and terminal it is checked under.
const UTF8_TERMINAL: &[(&str, &str)] = &[("LC_ALL", "en_US.UTF-8"), ("TERM", "xterm-256color")];
const ASCII_TERMINAL: &[(&str, &str)] = &[("LC_ALL", "C"), ("TERM", "dumb")];

/// A project whose watched runs end against a fake scheduler, with the
/// evidence a real batch script would have left in the tracked directory.
struct WatchedRuns {
    tmpdir: tempfile::TempDir,
    _cache_root: tempfile::TempDir,
    compose: PathBuf,
    enroot: PathBuf,
    srun: PathBuf,
}

impl WatchedRuns {
    fn new() -> Self {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let cache_root = safe_cache_dir();
        let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
        let enroot = write_fake_enroot(tmpdir.path());
        let srun = write_fake_srun(tmpdir.path());
        Self {
            tmpdir,
            _cache_root: cache_root,
            compose,
            enroot,
            srun,
        }
    }

    fn root(&self) -> &Path {
        self.tmpdir.path()
    }

    /// The fake `squeue` and `sacct` of one job: both read the state files the
    /// fake `sbatch` advances.
    fn scheduler_for(&self, job_id: &str) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
        let squeue_state = self.root().join(format!("receipt-{job_id}-squeue.state"));
        let sacct_state = self.root().join(format!("receipt-{job_id}-sacct.state"));
        let squeue = write_fake_squeue(self.root(), &squeue_state);
        let sacct = write_fake_sacct(self.root(), &sacct_state);
        (squeue_state, sacct_state, squeue, sacct)
    }

    /// A watched `up` whose scheduler ends in `scheduler_state` while the
    /// tracked evidence records `tracked_succeeded`.
    fn up_ending_in(
        &self,
        job_id: &str,
        evidence: TrackedEvidence,
        tracked_succeeded: bool,
        scheduler_state: &str,
        extra: &[&str],
    ) -> std::process::Output {
        let (squeue_state, sacct_state, real_squeue, sacct) = self.scheduler_for(job_id);
        let counter_file = self.root().join(format!("receipt-{job_id}-squeue.count"));
        let squeue_up = self.root().join(format!("squeue-receipt-{job_id}"));
        write_script(
            &squeue_up,
            &format!(
                r#"#!/bin/sh
set -eu
count="$(cat '{counter}' 2>/dev/null || echo 0)"
if [ "$count" = "0" ]; then
  printf '1\n' > '{counter}'
  printf 'NONE\n' > '{squeue_state}'
  printf 'RUNNING\n'
  exit 0
fi
exec '{real_squeue}' "$@"
"#,
                counter = counter_file.display(),
                squeue_state = squeue_state.display(),
                real_squeue = real_squeue.display(),
            ),
        );
        let evidence_dir = write_tracked_evidence(self.root(), job_id, evidence, tracked_succeeded);
        let job_dir = self.root().join(".hpc-compose").join(job_id);
        let log_dir = job_dir.join("logs");
        let service_log = log_dir.join(log_file_name_for_service("app"));
        let sbatch = self.root().join(format!("sbatch-with-evidence-{job_id}"));
        write_script(
            &sbatch,
            &format!(
                r#"#!/bin/sh
set -eu
mkdir -p '{job_dir}' '{log_dir}'
cp -R '{evidence}/.' '{job_dir}/'
printf 'booting\nready\n' > '{service_log}'
printf '0\n' > '{counter}'
printf 'RUNNING\n' > '{squeue_state}'
printf '%s\n' '{scheduler_state}' > '{sacct_state}'
echo "Submitted batch job {job_id}"
"#,
                job_dir = job_dir.display(),
                log_dir = log_dir.display(),
                evidence = evidence_dir.display(),
                service_log = service_log.display(),
                counter = counter_file.display(),
                squeue_state = squeue_state.display(),
                sacct_state = sacct_state.display(),
                scheduler_state = scheduler_state,
                job_id = job_id,
            ),
        );
        let mut args = vec![
            "up",
            "-f",
            self.compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--watch-mode",
            "line",
            "--enroot-bin",
            self.enroot.to_str().expect("path"),
            "--srun-bin",
            self.srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue_up.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ];
        args.extend_from_slice(extra);
        let mut envs = UTF8_TERMINAL.to_vec();
        envs.push(("HPC_COMPOSE_INTERNAL_POLL_MS", "10"));
        run_cli_with_env(self.root(), &args, &envs)
    }

    /// A watched `up` whose scheduler and tracked evidence agree.
    fn up(
        &self,
        job_id: &str,
        evidence: TrackedEvidence,
        succeeds: bool,
        extra: &[&str],
    ) -> std::process::Output {
        self.up_ending_in(
            job_id,
            evidence,
            succeeds,
            if succeeds { "COMPLETED" } else { "FAILED" },
            extra,
        )
    }

    /// `watch` on a job an earlier `up` already ran to its end.
    fn watch_finished(
        &self,
        job_id: &str,
        envs: &[(&str, &str)],
        extra: &[&str],
    ) -> std::process::Output {
        let (_, _, squeue, sacct) = self.scheduler_for(job_id);
        let mut args = vec![
            "watch",
            "-f",
            self.compose.to_str().expect("path"),
            "--job-id",
            job_id,
            "--watch-mode",
            "line",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ];
        args.extend_from_slice(extra);
        run_cli_with_env(self.root(), &args, envs)
    }

    fn receipt_command(&self, job_id: &str) -> String {
        format!("hpc-compose stats --job-id {job_id} --receipt")
    }
}

#[test]
fn watched_up_ends_with_summary_receipt_unless_quiet_or_no_receipt() {
    let runs = WatchedRuns::new();
    let full_receipt_hint =
        |job_id: &str| format!("Full receipt: {}", runs.receipt_command(job_id));

    let completed = runs.up("12351", TrackedEvidence::StateAndGpuMetrics, true, &[]);
    assert_success(&completed);
    let stdout = stdout_text(&completed);
    let summary_at = stdout.find("Watch summary:").expect("watch summary");
    let receipt_at = stdout
        .find("HPC-COMPOSE · RUN RECEIPT")
        .unwrap_or_else(|| panic!("receipt missing:\n{stdout}"));
    assert!(
        summary_at < receipt_at,
        "the receipt follows the watch summary:\n{stdout}"
    );
    for expected in [
        "✓ COMPLETED",
        "job #12351",
        "WHAT RAN",
        "✓ app",
        "WHAT IT COST",
        "WALL TIME",
        "GPU ENERGY",
        "GPU IDLE",
        "HOW MUCH WAS MEASURED",
        "TELEMETRY UPTIME",
        "EVIDENCE HASH",
    ] {
        assert!(stdout.contains(expected), "missing {expected}:\n{stdout}");
    }
    assert!(
        !stdout.contains("DETAILS") && !stdout.contains("GPU UTIL"),
        "the automatic receipt is the summary layout:\n{stdout}"
    );
    assert!(
        stdout.trim_end().ends_with(&full_receipt_hint("12351")),
        "the last line names the full receipt command:\n{stdout}"
    );

    // The hinted command prints the same run with its details.
    let full = run_cli(
        runs.root(),
        &[
            "stats",
            "-f",
            runs.compose.to_str().expect("path"),
            "--job-id",
            "12351",
            "--receipt",
        ],
    );
    assert_success(&full);
    let full_stdout = stdout_text(&full);
    assert!(full_stdout.contains("job #12351"), "{full_stdout}");
    assert!(full_stdout.contains("DETAILS"), "{full_stdout}");
    assert!(full_stdout.contains("GPU UTIL"), "{full_stdout}");

    let no_receipt = runs.up(
        "12352",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        &["--no-receipt"],
    );
    assert_success(&no_receipt);
    let stdout = stdout_text(&no_receipt);
    assert!(stdout.contains("Watch summary:"), "{stdout}");
    assert!(!stdout.contains("RUN RECEIPT"), "{stdout}");
    assert!(!stdout.contains("Full receipt:"), "{stdout}");

    let quiet = runs.up(
        "12353",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        &["--quiet"],
    );
    assert_success(&quiet);
    let stdout = stdout_text(&quiet);
    assert!(!stdout.contains("RUN RECEIPT"), "{stdout}");
    assert!(!stdout.contains("Full receipt:"), "{stdout}");

    // A failed run still leaves its receipt, and still exits non-zero.
    let failed = runs.up("12354", TrackedEvidence::StateAndGpuMetrics, false, &[]);
    assert_failure(&failed);
    let stdout = stdout_text(&failed);
    assert!(stdout.contains("✗ FAILED"), "{stdout}");
    assert!(stdout.contains("job #12354"), "{stdout}");
    assert!(stdout.contains("✗ app"), "{stdout}");
    assert!(
        stdout.trim_end().ends_with(&full_receipt_hint("12354")),
        "{stdout}"
    );
    assert!(stderr_text(&failed).contains("finished in scheduler state FAILED"));

    // A job without metrics states what is known and that nothing was measured.
    let unmeasured = runs.up("12355", TrackedEvidence::StateOnly, true, &[]);
    assert_success(&unmeasured);
    let stdout = stdout_text(&unmeasured);
    for expected in [
        "▲ COMPLETED · not measured",
        "job #12355",
        "✓ app",
        "WALL TIME",
        "metrics were off for this run",
    ] {
        assert!(stdout.contains(expected), "missing {expected}:\n{stdout}");
    }
    assert!(
        !stdout.contains("GPU ENERGY") && !stdout.contains("GPU IDLE"),
        "an unmeasured run states no totals:\n{stdout}"
    );

    // A job whose tracked state never recorded how it ended gets no receipt:
    // it would contradict the final state the scheduler just reported.
    let unrecorded = runs.up("12356", TrackedEvidence::None, true, &[]);
    assert_success(&unrecorded);
    let stdout = stdout_text(&unrecorded);
    assert!(stdout.contains("final state:  COMPLETED"), "{stdout}");
    assert!(!stdout.contains("RUN RECEIPT"), "{stdout}");
    assert!(!stdout.contains("Full receipt:"), "{stdout}");

    // `watch` on the finished job ends the same way as the `up` that ran it.
    let watched = runs.watch_finished("12351", UTF8_TERMINAL, &[]);
    assert_success(&watched);
    let stdout = stdout_text(&watched);
    assert!(stdout.contains("HPC-COMPOSE · RUN RECEIPT"), "{stdout}");
    assert!(
        stdout.trim_end().ends_with(&full_receipt_hint("12351")),
        "{stdout}"
    );
    let watched_without = runs.watch_finished("12351", UTF8_TERMINAL, &["--no-receipt"]);
    assert_success(&watched_without);
    let stdout = stdout_text(&watched_without);
    assert!(stdout.contains("Watch summary:"), "{stdout}");
    assert!(!stdout.contains("RUN RECEIPT"), "{stdout}");
}

#[test]
fn watched_up_leaves_the_receipt_out_when_scheduler_and_tracked_state_disagree() {
    // The scheduler reports a failure the tracked state did not record. A
    // receipt would say `COMPLETED` under a watch summary that says otherwise.
    let runs = WatchedRuns::new();
    let disagreeing = runs.up_ending_in(
        "12361",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        "OUT_OF_MEMORY",
        &[],
    );
    assert_failure(&disagreeing);
    let stdout = stdout_text(&disagreeing);
    assert!(stdout.contains("OUT_OF_MEMORY (failed)"), "{stdout}");
    assert!(
        !stdout.contains("RUN RECEIPT") && !stdout.contains("✓ COMPLETED"),
        "a receipt must not contradict the final state:\n{stdout}"
    );
    assert!(
        stdout.contains(
            "Run receipt left out: the tracked state (COMPLETED) and the scheduler's final state (OUT_OF_MEMORY) differ."
        ),
        "{stdout}"
    );
    assert!(
        stdout
            .trim_end()
            .ends_with(&format!("Run receipt: {}", runs.receipt_command("12361"))),
        "the explicit command is still named:\n{stdout}"
    );
    assert!(
        stderr_text(&disagreeing).contains("finished in scheduler state OUT_OF_MEMORY"),
        "the exit status still follows the scheduler"
    );
}

#[test]
fn watch_prints_the_receipt_in_ascii_when_the_terminal_cannot_show_glyphs() {
    let runs = WatchedRuns::new();
    assert_success(&runs.up(
        "12362",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        &["--no-receipt"],
    ));

    let ascii = runs.watch_finished("12362", ASCII_TERMINAL, &[]);
    assert_success(&ascii);
    let stdout = stdout_text(&ascii);
    let receipt = &stdout[stdout
        .find("+----")
        .unwrap_or_else(|| panic!("ASCII receipt missing:\n{stdout}"))..];
    assert!(receipt.is_ascii(), "{receipt}");
    for expected in [
        "| HPC-COMPOSE, RUN RECEIPT",
        "+ COMPLETED |",
        "| + app",
        "| WHAT IT COST",
        "| TELEMETRY UPTIME",
    ] {
        assert!(receipt.contains(expected), "missing {expected}:\n{receipt}");
    }
    let box_widths: std::collections::BTreeSet<usize> = receipt
        .lines()
        .filter(|line| line.starts_with('|') || line.starts_with('+'))
        .map(str::len)
        .collect();
    assert_eq!(
        box_widths.len(),
        1,
        "every box line keeps one width:\n{receipt}"
    );
    assert!(
        stdout
            .trim_end()
            .ends_with(&format!("Full receipt: {}", runs.receipt_command("12362"))),
        "{stdout}"
    );

    // Explicit `--glyphs ascii` overrides a UTF-8 terminal for the receipt too.
    let forced_ascii = runs.watch_finished("12362", UTF8_TERMINAL, &["--glyphs", "ascii"]);
    assert_success(&forced_ascii);
    let forced_stdout = stdout_text(&forced_ascii);
    let forced_receipt = &forced_stdout[forced_stdout
        .find("+----")
        .unwrap_or_else(|| panic!("ASCII receipt missing for --glyphs ascii:\n{forced_stdout}"))..];
    assert!(forced_receipt.is_ascii(), "{forced_receipt}");

    // `stats --receipt` follows the same terminal glyph support as `watch`.
    let stats_ascii = run_cli_with_env(
        runs.root(),
        &[
            "stats",
            "-f",
            runs.compose.to_str().expect("path"),
            "--job-id",
            "12362",
            "--receipt",
        ],
        ASCII_TERMINAL,
    );
    assert_success(&stats_ascii);
    let stats_stdout = stdout_text(&stats_ascii);
    assert!(
        stats_stdout.starts_with("+----") && stats_stdout.is_ascii(),
        "stats --receipt should render in ASCII on an ASCII terminal:\n{stats_stdout}"
    );
}

#[test]
fn delegated_watch_and_up_name_the_laptop_ready_remote_receipt_command() {
    let runs = WatchedRuns::new();
    assert_success(&runs.up(
        "12363",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        &["--no-receipt"],
    ));

    // A watch delegated with `--remote` receives `--hint-remote` / `--hint-file`
    // / `--hint-profile` and formats the laptop-ready `stats --remote=... --receipt`
    // command instead of exposing the login node's staging path.
    let delegated = runs.watch_finished(
        "12363",
        UTF8_TERMINAL,
        &[
            "--hint-remote",
            "user@login",
            "--hint-file",
            "compose.yaml",
            "--hint-profile",
            "gpu",
        ],
    );
    assert_success(&delegated);
    let stdout = stdout_text(&delegated);
    assert!(stdout.contains("HPC-COMPOSE · RUN RECEIPT"), "{stdout}");
    assert!(stdout.contains("job #12363"), "{stdout}");
    assert!(
        stdout.trim_end().ends_with(
            "Full receipt: hpc-compose stats --remote=user@login -f compose.yaml --profile gpu --job-id 12363 --receipt"
        ),
        "delegated watch should print laptop-ready Full receipt hint:\n{stdout}"
    );

    // `up --remote` forwards the same laptop context via HPC_COMPOSE_HINT_*
    // env vars so the login node's watched `up` prints the laptop-ready command.
    let (squeue_state, sacct_state, squeue, sacct) = runs.scheduler_for("12365");
    let scheduler_sbatch = write_fake_watch_sbatch(
        runs.root(),
        "12365",
        &squeue_state,
        &sacct_state,
        "COMPLETED",
        "ready",
        true,
    );
    let evidence_dir = write_tracked_evidence(
        runs.root(),
        "12365",
        TrackedEvidence::StateAndGpuMetrics,
        true,
    );
    let sbatch = runs.root().join("sbatch-with-evidence-12365");
    write_script(
        &sbatch,
        &format!(
            "#!/bin/sh\nset -eu\nmkdir -p '{job_dir}'\ncp -R '{evidence}/.' '{job_dir}/'\nexec '{scheduler_sbatch}' \"$@\"\n",
            job_dir = runs.root().join(".hpc-compose/12365").display(),
            evidence = evidence_dir.display(),
            scheduler_sbatch = scheduler_sbatch.display(),
        ),
    );
    let delegated_up = run_cli_with_env(
        runs.root(),
        &[
            "up",
            "-f",
            runs.compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--enroot-bin",
            runs.enroot.to_str().expect("path"),
            "--srun-bin",
            runs.srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        &[
            ("LC_ALL", "en_US.UTF-8"),
            ("TERM", "xterm-256color"),
            ("HPC_COMPOSE_HINT_REMOTE", "user@login"),
            ("HPC_COMPOSE_HINT_FILES", "[\"local/compose.yaml\"]"),
            ("HPC_COMPOSE_HINT_PROFILE", "gpu"),
        ],
    );
    assert_success(&delegated_up);
    let up_stdout = stdout_text(&delegated_up);
    assert!(
        up_stdout.trim_end().ends_with(
            "Full receipt: hpc-compose stats --remote=user@login -f local/compose.yaml --profile gpu --job-id 12365 --receipt"
        ),
        "delegated up should print laptop-ready Full receipt hint:\n{up_stdout}"
    );

    // Local file artifacts (`--receipt-svg`, `--receipt-backdrop`) still cannot
    // be combined with `--remote`.
    let rejected_svg = run_cli(
        runs.root(),
        &[
            "stats",
            "-f",
            runs.compose.to_str().expect("path"),
            "--job-id",
            "12363",
            "--remote=user@login",
            "--receipt-svg",
            "receipt.svg",
        ],
    );
    assert_eq!(rejected_svg.status.code(), Some(2));
    assert!(
        stderr_text(&rejected_svg).contains("cannot be used with"),
        "{}",
        stderr_text(&rejected_svg)
    );
}

#[test]
fn watch_names_the_receipt_command_instead_of_reading_oversized_logs_or_metrics() {
    let runs = WatchedRuns::new();
    assert_success(&runs.up(
        "12364",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        &["--no-receipt"],
    ));
    let named_command = format!("Run receipt: {}", runs.receipt_command("12364"));
    let assert_left_to_the_command = |what: &str| {
        let oversized = runs.watch_finished("12364", UTF8_TERMINAL, &[]);
        assert_success(&oversized);
        let stdout = stdout_text(&oversized);
        assert!(!stdout.contains("RUN RECEIPT"), "{what}:\n{stdout}");
        assert!(
            stdout.trim_end().ends_with(&named_command),
            "{what}:\n{stdout}"
        );
    };

    // Metric samples are read in full like logs, so they count like logs.
    let oversized_samples = runs
        .root()
        .join(".hpc-compose/12364/metrics/oversized.jsonl");
    fs::File::create(&oversized_samples)
        .and_then(|file| file.set_len(17 * 1024 * 1024))
        .expect("sparse metric samples");
    assert_left_to_the_command("oversized metric samples");
    fs::remove_file(&oversized_samples).expect("remove oversized samples");

    let within_limit = runs.watch_finished("12364", UTF8_TERMINAL, &[]);
    assert_success(&within_limit);
    assert!(
        stdout_text(&within_limit).contains("HPC-COMPOSE · RUN RECEIPT"),
        "{}",
        stdout_text(&within_limit)
    );

    let record: Value = serde_json::from_str(
        &fs::read_to_string(runs.root().join(".hpc-compose/jobs/12364.json")).expect("record"),
    )
    .expect("record json");
    let batch_log = PathBuf::from(record["batch_log"].as_str().expect("batch_log"));
    fs::create_dir_all(batch_log.parent().expect("batch log dir")).expect("batch log dir");
    fs::File::create(&batch_log)
        .and_then(|file| file.set_len(17 * 1024 * 1024))
        .expect("sparse batch log");
    assert_left_to_the_command("oversized batch log");
}

#[test]
fn submit_watch_queue_waits_for_running_before_watch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let squeue_state = tmpdir.path().join("watch-queue-squeue.state");
    let sacct_state = tmpdir.path().join("watch-queue-sacct.state");
    // The real fake squeue/sacct just render whatever these state files hold;
    // the counter wrapper below owns all transitions so nothing depends on
    // wall-clock timing.
    let real_squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    let service_log = log_dir.join(log_file_name_for_service("app"));

    // Invocation-counted squeue: the PENDING -> RUNNING -> gone transition is
    // driven by how many times squeue is polled, not by a background subshell
    // racing the CLI's 1s poll cadence. This makes the ordering deterministic
    // regardless of full-suite load, which is what made the old wall-clock
    // fixture flaky (the 1s RUNNING window was not reliably observed).
    //
    // With PENDING for the first two polls the wait loop always prints at least
    // one "queue state: PENDING" line before the RUNNING poll opens the watch
    // view. The RUNNING poll (exactly once) publishes the service logs and arms
    // the terminal state, then the latch makes squeue report the job as gone so
    // sacct drives the watch to COMPLETED.
    let counter_file = tmpdir.path().join("watch-queue-squeue.count");
    let latch_file = tmpdir.path().join("watch-queue-squeue.latch");
    let squeue = tmpdir.path().join("squeue-counter");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{counter}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{counter}'
if [[ -e '{latch}' ]]; then
  printf 'NONE\n' > '{squeue_state}'
elif (( count <= 2 )); then
  printf 'PENDING\n' > '{squeue_state}'
else
  printf 'RUNNING\n' > '{squeue_state}'
  mkdir -p '{log_dir}'
  printf 'booting\nready\n' > '{service_log}'
  printf 'COMPLETED\n' > '{sacct_state}'
  : > '{latch}'
fi
exec '{real_squeue}' "$@"
"#,
            counter = counter_file.display(),
            latch = latch_file.display(),
            squeue_state = squeue_state.display(),
            log_dir = log_dir.display(),
            service_log = service_log.display(),
            sacct_state = sacct_state.display(),
            real_squeue = real_squeue.display(),
        ),
    );

    // sbatch just seeds the initial PENDING state and clears any stale sacct
    // record; every subsequent transition is owned by the counter squeue.
    let sbatch = tmpdir.path().join("sbatch-watch-queue");
    write_script(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
mkdir -p '{}'
printf 'PENDING\n' > '{}'
rm -f '{}'
echo "Submitted batch job 12345"
"#,
            log_dir.display(),
            squeue_state.display(),
            sacct_state.display(),
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-queue",
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let stdout = stdout_text(&output);
    let stderr = stderr_text(&output);
    // Queue-wait progress is human diagnostics: it goes to stderr so stdout
    // only carries the watch stream (and stays parseable for --format json).
    assert!(
        stderr.contains("waiting for job 12345 to start"),
        "{stderr}"
    );
    assert!(stderr.contains("queue state: PENDING (squeue)"), "{stderr}");
    assert!(!stdout.contains("queue state:"), "{stdout}");
    assert!(stdout.contains("watching job 12345"));
    // Deterministic: the wait loop observes PENDING, then RUNNING, strictly in
    // that order, before the watch view opens.
    let pending_at = stderr
        .find("queue state: PENDING")
        .expect("pending queue state");
    let running_at = stderr
        .find("queue state: RUNNING")
        .expect("running queue state");
    assert!(
        pending_at < running_at,
        "expected PENDING < RUNNING, got {pending_at} / {running_at}\n{stderr}"
    );
    assert!(stdout.contains("[app] ready"));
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

#[test]
fn submit_watch_queue_warns_once_when_pending_past_threshold() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let squeue_state = tmpdir.path().join("watch-queue-pending-squeue.state");
    let sacct_state = tmpdir.path().join("watch-queue-pending-sacct.state");
    let real_squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    let service_log = log_dir.join(log_file_name_for_service("app"));

    // Invocation-counted squeue: poll 1 returns PENDING immediately; poll 2
    // sleeps just past the 1s `--queue-warn-after` threshold so the warning
    // fires once deterministically, then poll 3 transitions to RUNNING and
    // poll 4 finishes cleanly at the fast internal poll interval (20ms).
    let counter_file = tmpdir.path().join("watch-queue-pending-squeue.count");
    let latch_file = tmpdir.path().join("watch-queue-pending-squeue.latch");
    let squeue = tmpdir.path().join("squeue-counter-pending");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{counter}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{counter}'
if [[ -e '{latch}' ]]; then
  printf 'NONE\n' > '{squeue_state}'
elif (( count <= 2 )); then
  if (( count == 2 )); then
    sleep 1.05 2>/dev/null || sleep 1
  fi
  cat > '{squeue_state}' <<'PENDING_STATE'
STATE=PENDING
REASON=Priority
START=2026-04-07T12:34:56
PENDING_STATE
else
  printf 'RUNNING\n' > '{squeue_state}'
  mkdir -p '{log_dir}'
  printf 'booting\nready\n' > '{service_log}'
  printf 'COMPLETED\n' > '{sacct_state}'
  : > '{latch}'
fi
exec '{real_squeue}' "$@"
"#,
            counter = counter_file.display(),
            latch = latch_file.display(),
            squeue_state = squeue_state.display(),
            log_dir = log_dir.display(),
            service_log = service_log.display(),
            sacct_state = sacct_state.display(),
            real_squeue = real_squeue.display(),
        ),
    );

    let sbatch = tmpdir.path().join("sbatch-watch-queue-pending");
    write_script(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
mkdir -p '{}'
cat > '{}' <<'PENDING_STATE'
STATE=PENDING
REASON=Priority
START=2026-04-07T12:34:56
PENDING_STATE
rm -f '{}'
echo "Submitted batch job 12345"
"#,
            log_dir.display(),
            squeue_state.display(),
            sacct_state.display(),
        ),
    );

    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-queue",
            "--queue-warn-after",
            "1s",
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        &[("HPC_COMPOSE_INTERNAL_POLL_MS", "20")],
    );
    assert_success(&output);
    // Queue-wait progress (state, pending reason, start estimate) is written to
    // stderr so stdout carries only the watch output.
    let stdout = stdout_text(&output);
    assert!(stdout.contains("watching job 12345"));
    assert!(!stdout.contains("pending reason"), "{stdout}");
    let stderr = stderr_text(&output);
    assert!(stderr.contains("  pending reason: Priority"), "{stderr}");
    assert!(
        stderr.contains("start time: 2026-04-07T12:34:56"),
        "{stderr}"
    );
    assert!(stderr.contains("warning: job 12345 still PENDING after 00:00:01"));
    assert!(stderr.contains("pending reason: Priority"));
    assert_eq!(stderr.matches("still PENDING").count(), 1);
}

#[test]
fn submit_watch_queue_explains_pending_reason_with_stderr_heartbeats() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let squeue_state = tmpdir.path().join("heartbeat-squeue.state");
    let sacct_state = tmpdir.path().join("heartbeat-sacct.state");
    let real_squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    let service_log = log_dir.join(log_file_name_for_service("app"));

    // PENDING (Priority) for several polls, then RUNNING -> COMPLETED; the
    // invocation counter keeps the transition deterministic.
    let counter_file = tmpdir.path().join("heartbeat-squeue.count");
    let latch_file = tmpdir.path().join("heartbeat-squeue.latch");
    let squeue = tmpdir.path().join("squeue-heartbeat");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{counter}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{counter}'
if [[ -e '{latch}' ]]; then
  printf 'NONE\n' > '{squeue_state}'
elif (( count <= 5 )); then
  cat > '{squeue_state}' <<'PENDING_STATE'
STATE=PENDING
REASON=Priority
PENDING_STATE
else
  printf 'RUNNING\n' > '{squeue_state}'
  mkdir -p '{log_dir}'
  printf 'booting\nready\n' > '{service_log}'
  printf 'COMPLETED\n' > '{sacct_state}'
  : > '{latch}'
fi
exec '{real_squeue}' "$@"
"#,
            counter = counter_file.display(),
            latch = latch_file.display(),
            squeue_state = squeue_state.display(),
            log_dir = log_dir.display(),
            service_log = service_log.display(),
            sacct_state = sacct_state.display(),
            real_squeue = real_squeue.display(),
        ),
    );
    let sbatch = tmpdir.path().join("sbatch-heartbeat");
    write_script(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
mkdir -p '{}'
rm -f '{}'
echo "Submitted batch job 12345"
"#,
            log_dir.display(),
            sacct_state.display(),
        ),
    );

    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-queue",
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        &[
            ("HPC_COMPOSE_INTERNAL_POLL_MS", "100"),
            ("HPC_COMPOSE_INTERNAL_HEARTBEAT_MS", "50"),
        ],
    );
    assert_success(&output);
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("waiting for job 12345 to start..."),
        "{stderr}"
    );
    // The raw Slurm code is kept and explained in plain English.
    assert!(
        stderr.contains("  pending reason: Priority (queued behind higher-priority jobs)"),
        "{stderr}"
    );
    // A long PENDING phase keeps emitting heartbeats instead of going silent.
    assert!(
        stderr.contains("  still queued (PENDING, Priority) after "),
        "{stderr}"
    );
    // Heartbeats never reuse the one-time --queue-warn-after wording.
    assert!(!stderr.contains("still PENDING"), "{stderr}");
    // Queue-wait progress stays off stdout, which carries only watch output.
    let stdout = stdout_text(&output);
    assert!(stdout.contains("watching job 12345"), "{stdout}");
    assert!(!stdout.contains("pending reason"), "{stdout}");
    assert!(!stdout.contains("still queued"), "{stdout}");
}

#[test]
fn ctrl_c_during_queue_wait_detaches_with_guidance_and_exit_130() {
    use std::os::unix::process::CommandExt;
    use std::time::Instant;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let squeue_state = tmpdir.path().join("sigint-squeue.state");
    let sacct_state = tmpdir.path().join("sigint-sacct.state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sbatch = tmpdir.path().join("sbatch-sigint");
    write_script(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
cat > '{}' <<'PENDING_STATE'
STATE=PENDING
REASON=Priority
PENDING_STATE
rm -f '{}'
echo "Submitted batch job 12345"
"#,
            squeue_state.display(),
            sacct_state.display(),
        ),
    );

    let stdout_file = tempfile::NamedTempFile::new().expect("stdout file");
    let stderr_file = tempfile::NamedTempFile::new().expect("stderr file");
    let mut command = Command::new(bin_path());
    command
        .current_dir(tmpdir.path())
        .args([
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-queue",
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ])
        .env("HPC_COMPOSE_INTERNAL_POLL_MS", "40")
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file.reopen().expect("reopen stdout")))
        .stderr(Stdio::from(stderr_file.reopen().expect("reopen stderr")))
        .process_group(0);
    let mut child = command.spawn().expect("spawn cli");

    // Wait until the CLI is in the queue wait (the job is submitted), then
    // deliver one Ctrl-C to the CLI process only.
    let started = Instant::now();
    loop {
        let stderr = fs::read_to_string(stderr_file.path()).unwrap_or_default();
        if stderr.contains("waiting for job 12345 to start") {
            break;
        }
        if let Some(status) = child.try_wait().expect("poll cli") {
            panic!("cli exited early with {status}:\n{stderr}");
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "cli never reached the queue wait:\n{stderr}"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let rc = unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGINT) };
    assert_eq!(rc, 0, "failed to send SIGINT");

    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll cli") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!(
                "cli did not stop after Ctrl-C:\n{}",
                fs::read_to_string(stderr_file.path()).unwrap_or_default()
            );
        }
        thread::sleep(Duration::from_millis(20));
    };
    let stderr = fs::read_to_string(stderr_file.path()).expect("stderr");
    let stdout = fs::read_to_string(stdout_file.path()).expect("stdout");
    assert_eq!(status.code(), Some(130), "stderr:\n{stderr}");
    // The job keeps its place in the queue, and the user is told how to
    // reattach to or cancel it.
    assert!(stderr.contains("detached"), "{stderr}");
    assert!(
        stderr.contains("job 12345 is still PENDING on the cluster"),
        "{stderr}"
    );
    assert!(
        stderr.contains("hpc-compose watch --job-id 12345"),
        "{stderr}"
    );
    assert!(
        stderr.contains("hpc-compose cancel --job-id 12345"),
        "{stderr}"
    );
    assert!(stderr.contains("interrupted during queue wait"), "{stderr}");
    // A Ctrl-C is not a failure report: no diagnostic dump.
    assert!(!stderr.contains("hpc_compose::error"), "{stderr}");
    assert!(!stdout.contains("detached"), "{stdout}");
}

#[test]
fn ctrl_c_after_sbatch_acknowledged_the_job_keeps_tracking_and_exits_130() {
    let cache_root = safe_cache_dir();
    // sbatch prints its acknowledgement, then the terminal's Ctrl-C reaches
    // the CLI; sbatch either finishes normally or is killed by the same
    // SIGINT (its own process group member).
    for (case, sbatch_tail) in [
        ("sbatch exits 0", "sleep 0.3\nexit 0"),
        ("sbatch killed", "sleep 0.3\nkill -INT $$\nsleep 5"),
    ] {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
        let enroot = write_fake_enroot(tmpdir.path());
        let srun = write_fake_srun(tmpdir.path());
        let sbatch = tmpdir.path().join("sbatch-ack-then-sigint");
        write_script(
            &sbatch,
            &format!(
                "#!/bin/bash\necho \"Submitted batch job 23456\"\nkill -INT $PPID\n{sbatch_tail}\n"
            ),
        );
        let output = run_cli(
            tmpdir.path(),
            &[
                "up",
                "-f",
                compose.to_str().expect("path"),
                "--detach",
                "--enroot-bin",
                enroot.to_str().expect("path"),
                "--srun-bin",
                srun.to_str().expect("path"),
                "--sbatch-bin",
                sbatch.to_str().expect("path"),
            ],
        );
        let stderr = stderr_text(&output);
        assert_eq!(output.status.code(), Some(130), "{case}:\n{stderr}");
        assert!(
            stderr.contains("interrupted during submit; sbatch already accepted job 23456"),
            "{case}:\n{stderr}"
        );
        assert!(
            stderr.contains("hpc-compose watch --job-id 23456"),
            "{case}:\n{stderr}"
        );
        assert!(
            stderr.contains("hpc-compose cancel --job-id 23456"),
            "{case}:\n{stderr}"
        );
        let latest = fs::read_to_string(tmpdir.path().join(".hpc-compose/latest.json"))
            .unwrap_or_else(|err| panic!("{case}: tracking record must persist: {err}"));
        assert!(latest.contains("\"23456\""), "{case}: {latest}");
    }
}

#[test]
fn submit_watch_queue_rejects_incompatible_flags() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            vec!["up", "--watch-queue", "--detach"],
            "the argument '--watch-queue' cannot be used with '--detach'",
        ),
        (
            vec!["up", "--watch-queue", "--dry-run"],
            "the argument '--watch-queue' cannot be used with '--dry-run'",
        ),
        (
            vec!["up", "--watch-queue", "--local"],
            "the argument '--watch-queue' cannot be used with '--local'",
        ),
        (vec!["up", "--queue-warn-after", "1s"], "--watch-queue"),
    ];
    for (args, expected) in cases {
        let output = run_cli(tmpdir.path(), &args);
        assert_failure(&output);
        assert!(
            stderr_text(&output).contains(expected),
            "stderr should contain {expected:?}; got {}",
            stderr_text(&output)
        );
    }
}

#[test]
fn submit_watch_skips_when_job_id_is_not_trackable() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let sbatch = tmpdir.path().join("sbatch-no-job-id");
    write_script(
        &sbatch,
        "#!/bin/bash\nset -euo pipefail\necho 'submitted without parsable id'\n",
    );

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--watch-mode",
            "line",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let stdout = stdout_text(&submit);
    let stderr = stderr_text(&submit);
    // Diagnostics go to stderr; stdout keeps an id-less result block.
    assert!(stderr.contains("submitted without parsable id"), "{stderr}");
    assert!(
        stderr.contains("warning: sbatch output did not include a numeric Slurm job id"),
        "{stderr}"
    );
    assert!(
        stderr.contains("notice: skipping watch because the submission is not trackable"),
        "{stderr}"
    );
    assert!(stdout.contains(" Job submitted  ("), "{stdout}");
    assert!(!stdout.contains("Next:"), "{stdout}");
}

#[test]
fn logs_follow_streams_appended_lines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    let log_path = log_dir.join(log_file_name_for_service("app"));
    fs::write(&log_path, "start\n").expect("log");

    let mut child = Command::new(bin_path())
        .current_dir(tmpdir.path())
        .args([
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--service",
            "app",
            "--follow",
            "--grep",
            "follow",
            "--lines",
            "1",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn logs");

    let child_stdout = child.stdout.take().expect("logs stdout");
    let (tx, rx) = std::sync::mpsc::channel();
    let reader = thread::spawn(move || {
        use std::io::BufRead;
        let mut collected = String::new();
        for line in std::io::BufReader::new(child_stdout).lines() {
            let Ok(line) = line else {
                break;
            };
            collected.push_str(&line);
            collected.push('\n');
            if line.contains("[app] follow-line") {
                let _ = tx.send(());
                break;
            }
        }
        collected
    });

    thread::sleep(Duration::from_millis(80));
    let mut file = OpenOptions::new()
        .append(true)
        .open(&log_path)
        .expect("open log");
    writeln!(file, "ignored-line").expect("append ignored");
    writeln!(file, "follow-line").expect("append");
    file.flush().expect("flush");
    rx.recv_timeout(Duration::from_secs(5))
        .expect("logs --follow should emit follow-line within 5s");
    let _ = child.kill();
    let _ = child.wait();
    let stdout = reader.join().expect("join logs reader");
    assert!(stdout.contains("[app] follow-line"));
    assert!(!stdout.contains("ignored-line"));
}

#[test]
fn diff_command_reports_compact_resource_and_outcome_changes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");

    let first_snapshot = r#"
name: demo
runtime:
  backend: pyxis
slurm:
  time: "00:10:00"
  cpus_per_task: 2
  mem: 4G
services:
  app:
    image: python:3.10
    command:
      - python
      - train.py
"#;
    let second_snapshot = r#"
name: demo
runtime:
  backend: pyxis
slurm:
  time: "00:20:00"
  cpus_per_task: 4
  mem: 8G
services:
  app:
    image: python:3.11
    command:
      - python
      - train.py
"#;
    let first_options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some(first_snapshot.to_string()),
        ..SubmissionRecordBuildOptions::default()
    };
    let second_options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some(second_snapshot.to_string()),
        ..SubmissionRecordBuildOptions::default()
    };
    let mut first = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "11111",
        SubmissionBackend::Local,
        &first_options,
    )
    .expect("first record");
    first.submitted_at = 10;
    let mut second = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "22222",
        SubmissionBackend::Local,
        &second_options,
    )
    .expect("second record");
    second.submitted_at = 20;
    first.provenance = Some(JobProvenance {
        tool_version: "0.0.1".to_string(),
        git: Some(GitProvenance {
            sha: "aaaaaaa".to_string(),
            dirty: false,
            branch: Some("main".to_string()),
        }),
        image_refs: std::collections::BTreeMap::new(),
        image_digests: std::collections::BTreeMap::new(),
        staged_inputs: std::collections::BTreeMap::new(),
        source_content_hash: None,
        service_wraps: std::collections::BTreeMap::new(),
    });
    second.provenance = Some(JobProvenance {
        tool_version: "0.0.2".to_string(),
        git: Some(GitProvenance {
            sha: "bbbbbbb".to_string(),
            dirty: true,
            branch: Some("main".to_string()),
        }),
        image_refs: std::collections::BTreeMap::new(),
        image_digests: std::collections::BTreeMap::new(),
        staged_inputs: std::collections::BTreeMap::new(),
        source_content_hash: None,
        service_wraps: std::collections::BTreeMap::new(),
    });
    write_submission_record(&first).expect("write first");
    write_submission_record(&second).expect("write second");
    let first_state_path = state_path_for_record(&first);
    let second_state_path = state_path_for_record(&second);
    fs::create_dir_all(first_state_path.parent().unwrap()).expect("first state dir");
    fs::create_dir_all(second_state_path.parent().unwrap()).expect("second state dir");
    fs::write(
        &first_state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": "local",
            "job_status": "FAILED",
            "job_exit_code": 1,
            "supervisor_pid": null,
            "services": [{"service_name": "app", "last_exit_code": 1}]
        }))
        .expect("first state json"),
    )
    .expect("first state");
    fs::write(
        &second_state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": "local",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "supervisor_pid": null,
            "services": [{"service_name": "app", "last_exit_code": 0, "completed_successfully": true}]
        }))
        .expect("second state json"),
    )
    .expect("second state");

    let text = run_cli(tmpdir.path(), &["diff", "11111", "22222"]);
    assert_success(&text);
    let text_stdout = stdout_text(&text);
    assert!(text_stdout.contains("11111"));
    assert!(text_stdout.contains("22222"));
    assert!(text_stdout.contains("scheduler.state"));
    assert!(text_stdout.contains("slurm.time"));
    assert!(text_stdout.contains("services.app.image"));

    let json = run_cli(
        tmpdir.path(),
        &["diff", "11111", "22222", "--format", "json"],
    );
    assert_success(&json);
    let value: Value = serde_json::from_str(&stdout_text(&json)).expect("diff json");
    assert_eq!(value["left"]["job_id"], Value::from("11111"));
    assert_eq!(value["right"]["job_id"], Value::from("22222"));
    assert!(
        value["resource_changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|change| change["path"] == "slurm.time")
    );
    // Provenance pinned on each record (#9) is surfaced as provenance_changes.
    let provenance_changes = value["provenance_changes"]
        .as_array()
        .expect("provenance_changes array");
    assert!(
        provenance_changes
            .iter()
            .any(|change| change["path"] == "provenance.tool_version")
    );
    assert!(
        provenance_changes
            .iter()
            .any(|change| change["path"] == "provenance.git.sha")
    );
    assert!(text_stdout.contains("provenance.tool_version"));

    let third = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "33333",
        SubmissionBackend::Local,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("third record");
    write_submission_record(&third).expect("write third");
    let missing_snapshot = run_cli(tmpdir.path(), &["diff", "11111", "33333"]);
    assert_success(&missing_snapshot);
    assert!(stdout_text(&missing_snapshot).contains("config snapshot unavailable"));
}

#[test]
fn diff_malformed_config_snapshot_reports_note_and_keeps_outcome_changes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");

    let left_options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some("slurm: [not valid".to_string()),
        ..SubmissionRecordBuildOptions::default()
    };
    let right_options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some(
            "slurm:\n  time: \"00:20:00\"\nservices:\n  app:\n    image: python:3.11\n".to_string(),
        ),
        ..SubmissionRecordBuildOptions::default()
    };
    let mut left = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "44444",
        SubmissionBackend::Local,
        &left_options,
    )
    .expect("left record");
    left.submitted_at = 10;
    let mut right = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "55555",
        SubmissionBackend::Local,
        &right_options,
    )
    .expect("right record");
    right.submitted_at = 20;
    write_submission_record(&left).expect("write left");
    write_submission_record(&right).expect("write right");

    let left_state_path = state_path_for_record(&left);
    let right_state_path = state_path_for_record(&right);
    fs::create_dir_all(left_state_path.parent().unwrap()).expect("left state dir");
    fs::create_dir_all(right_state_path.parent().unwrap()).expect("right state dir");
    fs::write(
        &left_state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": "local",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "services": [{"service_name": "app", "last_exit_code": 0, "completed_successfully": true}]
        }))
        .expect("left state json"),
    )
    .expect("left state");
    fs::write(
        &right_state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": "local",
            "job_status": "FAILED",
            "job_exit_code": 7,
            "services": [{"service_name": "app", "last_exit_code": 7}]
        }))
        .expect("right state json"),
    )
    .expect("right state");

    let diff = run_cli(
        tmpdir.path(),
        &["diff", "44444", "55555", "--format", "json"],
    );
    assert_success(&diff);
    let value: Value = serde_json::from_str(&stdout_text(&diff)).expect("diff json");
    assert!(
        value["notes"]
            .as_array()
            .expect("notes")
            .iter()
            .any(|note| note.as_str().is_some_and(
                |note| note.contains("config snapshot for job 44444 could not be parsed")
            ))
    );
    assert!(
        value["outcome_changes"]
            .as_array()
            .expect("outcome changes")
            .iter()
            .any(|change| change["path"] == "scheduler.state")
    );
    assert!(
        value["outcome_changes"]
            .as_array()
            .expect("outcome changes")
            .iter()
            .any(|change| change["path"] == "services.app.last_exit_code")
    );
}

/// Builds and persists a completed local record with the given config snapshot
/// and a written state file, returning the record so callers can reference it.
fn write_matrix_record(
    compose: &std::path::Path,
    project: &std::path::Path,
    script: &std::path::Path,
    plan: &hpc_compose::runtime_plan::RuntimePlan,
    job_id: &str,
    config_snapshot_yaml: &str,
) -> SubmissionRecord {
    let options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some(config_snapshot_yaml.to_string()),
        ..SubmissionRecordBuildOptions::default()
    };
    let record = build_submission_record_with_backend_and_options(
        compose,
        project,
        script,
        plan,
        job_id,
        SubmissionBackend::Local,
        &options,
    )
    .expect("matrix record");
    write_submission_record(&record).expect("write matrix record");
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().unwrap()).expect("state dir");
    fs::write(
        &state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": "local",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "services": [{"service_name": "app", "last_exit_code": 0, "completed_successfully": true}]
        }))
        .expect("state json"),
    )
    .expect("write state");
    record
}

#[test]
fn diff_jobs_builds_nway_matrix_text_and_csv() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");

    // Same partition across all three; differing time + per-service image.
    let snapshot = |time: &str, image: &str| {
        format!(
            "name: demo\nslurm:\n  partition: gpu\n  time: \"{time}\"\nservices:\n  app:\n    image: {image}\n",
        )
    };
    write_matrix_record(
        &compose,
        &project,
        &script,
        &plan,
        "11111",
        &snapshot("00:10:00", "python:3.10"),
    );
    write_matrix_record(
        &compose,
        &project,
        &script,
        &plan,
        "22222",
        &snapshot("00:20:00", "python:3.11"),
    );
    write_matrix_record(
        &compose,
        &project,
        &script,
        &plan,
        "33333",
        &snapshot("00:30:00", "python:3.12"),
    );

    // JSON: assert the run columns and a differing row's positionally-aligned cells.
    let json = run_cli(
        tmpdir.path(),
        &[
            "diff",
            "--jobs",
            "11111,22222,33333",
            "--matrix-format",
            "json",
        ],
    );
    assert_success(&json);
    let value: Value = serde_json::from_str(&stdout_text(&json)).expect("matrix json");
    let runs = value["runs"].as_array().expect("runs array");
    assert_eq!(
        runs.iter()
            .map(|run| run["job_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["11111", "22222", "33333"]
    );
    let rows = value["rows"].as_array().expect("rows array");
    let time_row = rows
        .iter()
        .find(|row| row["path"] == "slurm.time")
        .expect("time row present");
    assert_eq!(time_row["section"], "resources");
    assert_eq!(
        time_row["values"]
            .as_array()
            .unwrap()
            .iter()
            .map(|cell| cell.as_str().unwrap())
            .collect::<Vec<_>>(),
        ["00:10:00", "00:20:00", "00:30:00"]
    );
    // The identical partition field is collapsed (no row).
    assert!(!rows.iter().any(|row| row["path"] == "slurm.partition"));

    // Text: legend lists every run, and differing rows are shown.
    let text = run_cli(tmpdir.path(), &["diff", "--jobs", "11111,22222,33333"]);
    assert_success(&text);
    let text_stdout = stdout_text(&text);
    assert!(text_stdout.contains("11111"));
    assert!(text_stdout.contains("22222"));
    assert!(text_stdout.contains("33333"));
    assert!(text_stdout.contains("slurm.time"));
    assert!(text_stdout.contains("services.app.image"));

    // CSV: header is section,field,<job_id>... with quoted cells. The unified
    // `--format` spelling selects it (the JSON call above keeps covering the
    // hidden `--matrix-format` alias).
    let csv = run_cli(
        tmpdir.path(),
        &["diff", "--jobs", "11111,22222,33333", "--format", "csv"],
    );
    assert_success(&csv);
    let csv_stdout = stdout_text(&csv);
    let header = csv_stdout.lines().next().expect("csv header");
    assert_eq!(
        header,
        "\"section\",\"field\",\"11111\",\"22222\",\"33333\""
    );
    assert!(csv_stdout.lines().any(|line| {
        line.starts_with("\"resources\",\"slurm.time\",")
            && line.contains("\"00:10:00\"")
            && line.contains("\"00:30:00\"")
    }));

    // CSV is matrix-only: a pairwise comparison rejects it as a usage error.
    let pairwise_csv = run_cli(
        tmpdir.path(),
        &["diff", "11111", "22222", "--format", "csv"],
    );
    assert_eq!(pairwise_csv.status.code(), Some(2));
    assert!(
        stderr_text(&pairwise_csv).contains("pairwise diff does not support --format csv"),
        "{}",
        stderr_text(&pairwise_csv)
    );
}

#[test]
fn diff_single_job_bails_without_second_id() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    write_matrix_record(
        &compose,
        &project,
        &script,
        &plan,
        "90001",
        "name: demo\nservices:\n  app:\n    image: python:3.10\n",
    );

    // A single positional id (pairwise mode missing its second id) bails clearly.
    let output = run_cli(tmpdir.path(), &["diff", "90001"]);
    assert!(!output.status.success());
    assert!(stderr_text(&output).contains("pairwise diff requires two tracked job ids"));
}

/// Writes the `diff --against-spec` compose fixture: a swappable image tag and
/// an env value interpolated from `$SPEC_DIFF_LR` (default 0.001), so both a
/// file edit and an env-only change can be exercised.
fn write_spec_diff_compose(
    project: &std::path::Path,
    cache_dir: &std::path::Path,
    image: &str,
) -> PathBuf {
    write_compose(
        project,
        "compose.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {cache}
services:
  app:
    image: {image}
    command:
      - python
      - train.py
    environment:
      LEARNING_RATE: "${{SPEC_DIFF_LR:-0.001}}"
"#,
            cache = cache_dir.display(),
        ),
    )
}

/// Mints an effective-config snapshot through the same pipeline `up` uses (the
/// `config` command serializes the identical redacted effective config) and
/// persists it on a tracked record, so `diff --against-spec` compares
/// effective-vs-effective exactly like a real submission.
fn write_spec_diff_record(
    cwd: &std::path::Path,
    compose: &std::path::Path,
    project: &std::path::Path,
    script: &std::path::Path,
    plan: &hpc_compose::runtime_plan::RuntimePlan,
    job_id: &str,
    lr: &str,
) -> SubmissionRecord {
    let config = run_cli_with_env(
        cwd,
        &["config", "-f", compose.to_str().expect("path")],
        &[("SPEC_DIFF_LR", lr)],
    );
    assert_success(&config);
    let snapshot_yaml = stdout_text(&config);
    assert!(
        snapshot_yaml.contains("LEARNING_RATE"),
        "snapshot must carry the interpolated env value:\n{snapshot_yaml}"
    );
    let options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some(snapshot_yaml),
        ..SubmissionRecordBuildOptions::default()
    };
    let record = build_submission_record_with_backend_and_options(
        compose,
        project,
        script,
        plan,
        job_id,
        SubmissionBackend::Local,
        &options,
    )
    .expect("spec diff record");
    write_submission_record(&record).expect("write spec diff record");
    record
}

#[test]
fn diff_against_spec_reports_file_and_env_changes_since_snapshot() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_spec_diff_compose(&project, &cache_dir, "python:3.11-slim");
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    write_spec_diff_record(
        tmpdir.path(),
        &compose,
        &project,
        &script,
        &plan,
        "31111",
        "0.001",
    );

    // Untouched file + same env -> explicitly no changes (latest record is
    // resolved without --job-id).
    let clean = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("SPEC_DIFF_LR", "0.001")],
    );
    assert_success(&clean);
    assert!(
        stdout_text(&clean).contains("no changes since job 31111"),
        "expected the clean banner, got:\n{}",
        stdout_text(&clean)
    );

    // Edit the compose file (image tag) AND change the env var: both surface,
    // the env change at its resolved path even though the file text for it is
    // untouched.
    write_spec_diff_compose(&project, &cache_dir, "python:3.12-slim");
    let drifted = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "--job-id",
            "31111",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("SPEC_DIFF_LR", "0.002")],
    );
    assert_success(&drifted);
    let text = stdout_text(&drifted);
    assert!(text.contains("changes since job 31111"), "got:\n{text}");
    assert!(text.contains("services.app.image"), "got:\n{text}");
    assert!(
        text.contains("python:3.11-slim -> python:3.12-slim"),
        "got:\n{text}"
    );
    assert!(
        text.contains("services.app.environment.LEARNING_RATE"),
        "got:\n{text}"
    );

    // JSON carries the same rows under the versioned diff-spec envelope; left
    // is the past run's snapshot, right is the current spec.
    let json = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
        &[("SPEC_DIFF_LR", "0.002")],
    );
    assert_success(&json);
    let value: Value = serde_json::from_str(&stdout_text(&json)).expect("diff-spec json");
    assert_eq!(value["schema_version"], Value::from(1));
    assert_eq!(value["job_id"], Value::from("31111"));
    assert!(
        value["resource_changes"]
            .as_array()
            .expect("resource changes")
            .iter()
            .any(|change| change["path"] == "services.app.image")
    );
    assert!(
        value["config_changes"]
            .as_array()
            .expect("config changes")
            .iter()
            .any(
                |change| change["path"] == "services.app.environment.LEARNING_RATE"
                    && change["left"] == "0.001"
                    && change["right"] == "0.002"
            )
    );
}

#[test]
fn diff_against_spec_fail_on_change_gates_exit_code() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_spec_diff_compose(&project, &cache_dir, "python:3.11-slim");
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    write_spec_diff_record(
        tmpdir.path(),
        &compose,
        &project,
        &script,
        &plan,
        "31112",
        "0.001",
    );

    // No drift -> exit 0 with or without the gate.
    let clean = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "--fail-on-change",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("SPEC_DIFF_LR", "0.001")],
    );
    assert_success(&clean);
    assert!(stdout_text(&clean).contains("no changes since job 31112"));

    // Drift (env-only change) -> the report still prints on stdout, and the
    // gate fails the command with the generic first-party code 1.
    let gated = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "--fail-on-change",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("SPEC_DIFF_LR", "0.002")],
    );
    assert_failure(&gated);
    assert_eq!(gated.status.code(), Some(1));
    assert!(stdout_text(&gated).contains("services.app.environment.LEARNING_RATE"));
    assert!(stderr_text(&gated).contains("config changed since job 31112"));

    // JSON mode: the full diff-spec envelope is still flushed to stdout before
    // the gate fails the command.
    let gated_json = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "--fail-on-change",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
        &[("SPEC_DIFF_LR", "0.002")],
    );
    assert_failure(&gated_json);
    assert_eq!(gated_json.status.code(), Some(1));
    let value: Value = serde_json::from_str(&stdout_text(&gated_json)).expect("diff-spec json");
    assert_eq!(value["schema_version"], Value::from(1));
    assert!(
        value["config_changes"]
            .as_array()
            .expect("config changes")
            .iter()
            .any(|change| change["path"] == "services.app.environment.LEARNING_RATE")
    );
}

#[test]
fn diff_against_spec_without_snapshot_bails_cleanly() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_spec_diff_compose(&project, &cache_dir, "python:3.11-slim");
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    // A record built without a config snapshot (like `run`-style submissions
    // and pre-snapshot records).
    let record = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "32222",
        SubmissionBackend::Local,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record without snapshot");
    write_submission_record(&record).expect("write record");

    let output = run_cli(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "--job-id",
            "32222",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    assert!(
        stderr_text(&output).contains("has no config snapshot to compare against"),
        "expected the clean no-snapshot bail, got:\n{}",
        stderr_text(&output)
    );
}

#[test]
fn submit_dry_run_skips_sbatch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let script_out = tmpdir.path().join("dry-run.sbatch");

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--dry-run",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let out = stdout_text(&output);
    assert!(out.contains("Dry run: script rendered, sbatch submission skipped"));
    assert_eq!(
        kv_value(&out, "script").as_deref(),
        Some(script_out.to_str().expect("path"))
    );
    assert!(!out.contains("Submitted batch job"));
    assert!(!stderr_text(&output).contains("Submitted batch job"));
    assert!(script_out.exists());

    // Under --quiet the rendered script path is the only stdout.
    let quiet = run_cli(
        tmpdir.path(),
        &[
            "--quiet",
            "up",
            "--dry-run",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&quiet);
    assert_eq!(stdout_text(&quiet), format!("{}\n", script_out.display()));
}

#[test]
fn up_dry_run_skips_preflight_prepare_scheduler_tools_and_locks() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let git_init = Command::new("git")
        .args(["init", "--quiet"])
        .current_dir(tmpdir.path())
        .output()
        .expect("run git init");
    assert!(git_init.status.success(), "git init failed: {git_init:?}");
    let git_add = Command::new("git")
        .args(["add", "."])
        .current_dir(tmpdir.path())
        .output()
        .expect("run git add");
    assert!(git_add.status.success(), "git add failed: {git_add:?}");
    let git_commit = Command::new("git")
        .args([
            "-c",
            "user.name=hpc-compose test",
            "-c",
            "user.email=hpc-compose@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "tag.gpgsign=false",
            "commit",
            "--quiet",
            "-m",
            "fixture",
        ])
        .current_dir(tmpdir.path())
        .output()
        .expect("run git commit");
    assert!(
        git_commit.status.success(),
        "git commit failed: {git_commit:?}"
    );
    let tool_log = tmpdir.path().join("tool-invocations.log");
    let enroot = write_failing_tool(tmpdir.path(), "enroot-fail", &tool_log);
    let srun = write_failing_tool(tmpdir.path(), "srun-fail", &tool_log);
    let sbatch = write_failing_tool(tmpdir.path(), "sbatch-fail", &tool_log);
    let apptainer = write_failing_tool(tmpdir.path(), "apptainer-fail", &tool_log);
    let singularity = write_failing_tool(tmpdir.path(), "singularity-fail", &tool_log);
    let script_out = tmpdir.path().join("static-preview.sbatch");

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--dry-run",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--apptainer-bin",
            apptainer.to_str().expect("path"),
            "--singularity-bin",
            singularity.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    assert!(stdout_text(&output).contains("Dry run: script rendered, sbatch submission skipped"));
    assert!(
        script_out.exists(),
        "explicit --script-out is still honored"
    );
    assert!(
        !tool_log.exists(),
        "dry-run must not invoke preflight, prepare, or scheduler tools:\n{}",
        fs::read_to_string(&tool_log).unwrap_or_default()
    );
    assert!(
        !tmpdir.path().join(".hpc-compose/locks").exists(),
        "dry-run should not create an up invocation lock directory"
    );
    let plan = runtime_plan(&compose);
    assert!(
        !plan.ordered_services[0].runtime_image.exists(),
        "dry-run must not prepare runtime artifacts"
    );
    assert!(
        !cache_root.path().join("source").exists(),
        "dry-run must not stage a source-provenance snapshot"
    );
}

#[test]
fn lint_and_up_dry_run_emit_static_advisories_without_tool_or_state_writes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_static_advisory_compose(tmpdir.path(), cache_root.path());
    let original = fs::read_to_string(&compose).expect("compose");
    let tool_log = tmpdir.path().join("tool-invocations.log");
    let enroot = write_failing_tool(tmpdir.path(), "enroot", &tool_log);
    let srun = write_failing_tool(tmpdir.path(), "srun", &tool_log);
    let sbatch = write_failing_tool(tmpdir.path(), "sbatch", &tool_log);
    let apptainer = write_failing_tool(tmpdir.path(), "apptainer", &tool_log);
    let singularity = write_failing_tool(tmpdir.path(), "singularity", &tool_log);
    let path = format!(
        "{}:{}",
        tmpdir.path().display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let environment = [("PATH", path.as_str()), ("SBATCH_GPUS", "2")];

    let lint = run_cli_with_env(
        tmpdir.path(),
        &[
            "lint",
            "-f",
            compose.to_str().expect("path"),
            "--allow-warnings",
            "--format",
            "json",
        ],
        &environment,
    );
    assert_success(&lint);
    let payload: Value = serde_json::from_str(&stdout_text(&lint)).expect("lint JSON");
    let mut expected_counts = BTreeMap::new();
    for finding in payload["findings"].as_array().expect("lint findings") {
        *expected_counts
            .entry(finding["code"].as_str().expect("code").to_string())
            .or_default() += 1;
    }
    assert_eq!(expected_counts.len(), 4, "{payload}");
    expected_counts.insert("HPC014".to_string(), 1);

    for no_preflight in [false, true] {
        let script_out = tmpdir.path().join(format!("preview-{no_preflight}.sbatch"));
        let mut args = vec![
            "up",
            "--dry-run",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--apptainer-bin",
            apptainer.to_str().expect("path"),
            "--singularity-bin",
            singularity.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ];
        if no_preflight {
            args.push("--no-preflight");
        }
        let output = run_cli_with_env(tmpdir.path(), &args, &environment);
        assert_success(&output);
        serde_json::from_str::<Value>(&stdout_text(&output)).expect("up JSON stdout");
        assert_eq!(static_notice_counts(&output), expected_counts);
        assert!(
            script_out.exists(),
            "explicit script output should be honored"
        );
    }

    assert!(
        !tool_log.exists(),
        "{}",
        fs::read_to_string(&tool_log).unwrap_or_default()
    );
    assert_eq!(
        fs::read_to_string(&compose).expect("compose after diagnostics"),
        original
    );
    assert!(
        !tmpdir.path().join(".hpc-compose").exists(),
        "diagnostic-only paths must not create project settings, locks, or tracking state"
    );
    assert_eq!(
        fs::read_dir(cache_root.path())
            .expect("cache contents")
            .count(),
        0,
        "diagnostic-only paths must not prepare images or create snapshots"
    );
}

#[test]
fn up_static_advisories_preserve_launch_requests_and_are_not_duplicated_by_preflight() {
    // Compute expected static advisory counts once from `lint`, then run both
    // `--no-preflight` and full-preflight `up` cases in parallel.
    let lint_tmpdir = tempfile::tempdir().expect("lint tmpdir");
    let lint_cache_root = safe_cache_dir();
    let lint_compose = write_static_advisory_compose(lint_tmpdir.path(), lint_cache_root.path());
    let lint = run_cli(
        lint_tmpdir.path(),
        &[
            "lint",
            "-f",
            lint_compose.to_str().expect("path"),
            "--allow-warnings",
            "--format",
            "json",
        ],
    );
    assert_success(&lint);
    let lint: Value = serde_json::from_str(&stdout_text(&lint)).expect("lint JSON");
    let mut expected_counts = BTreeMap::new();
    for finding in lint["findings"].as_array().expect("lint findings") {
        *expected_counts
            .entry(finding["code"].as_str().expect("code").to_string())
            .or_default() += 1;
    }
    expected_counts.insert("HPC014".to_string(), 1);

    let run_case = |no_preflight: bool| {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let cache_root = safe_cache_dir();
        let compose = write_static_advisory_compose(tmpdir.path(), cache_root.path());
        let enroot = write_fake_enroot(tmpdir.path());
        let srun_log = tmpdir.path().join("srun.log");
        let worker_started = tmpdir.path().join("worker.started");
        let srun = tmpdir.path().join("srun");
        write_script(
            &srun,
            &format!(
                r#"#!/bin/bash
set -euo pipefail
if [[ "${{1:-}}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
printf 'args:%s\n' "$*" >> '{srun_log}'
if [[ "$*" == *"--job-name=hpc-compose:worker"* ]]; then
  : > '{worker_started}'
elif [[ "$*" == *"--job-name=hpc-compose:bootstrap"* ]]; then
  n=0
  while [[ ! -e '{worker_started}' ]] && (( n < 250 )); do
    sleep 0.02
    n=$((n + 1))
  done
fi
exit 0
"#,
                srun_log = srun_log.display(),
                worker_started = worker_started.display(),
            ),
        );
        write_fake_scontrol(tmpdir.path());
        let sbatch = write_fake_sbatch_runs_script(tmpdir.path());
        let script_out = tmpdir.path().join("submitted.sbatch");
        let mut args = vec![
            "up",
            "--detach",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ];
        if no_preflight {
            args.push("--no-preflight");
        }
        let output = run_cli_with_env(tmpdir.path(), &args, &[("SBATCH_GPUS", "2")]);
        assert_success(&output);
        let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("up JSON");
        assert_eq!(payload["job_id"], "12345");
        assert_eq!(static_notice_counts(&output), expected_counts);

        let script = fs::read_to_string(&script_out).expect("rendered script");
        assert!(script.contains("#SBATCH --ntasks=1"));
        assert!(script.contains("#SBATCH --cpus-per-task=4"));
        assert!(script.contains("#SBATCH --gpus=1"));
        let calls = fs::read_to_string(&srun_log).expect("captured srun arguments");
        let launches: Vec<_> = calls
            .lines()
            .filter(|line| line.starts_with("args:"))
            .collect();
        assert_eq!(launches.len(), 2, "{calls}");
        for launch in launches {
            assert!(launch.contains("--ntasks=1"), "{launch}");
            assert!(launch.contains("--cpus-per-task=3"), "{launch}");
            assert!(launch.contains("--gpus=1"), "{launch}");
        }
    };

    std::thread::scope(|scope| {
        let with_preflight = scope.spawn(|| run_case(false));
        run_case(true);
        with_preflight.join().expect("preflight case thread");
    });
}

#[test]
fn offline_rejects_real_up_remote_before_side_effects() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());

    let output = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "up",
            "--remote=fakehost",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("--offline forbids real up submission"));
}

#[test]
fn offline_rejects_doctor_but_allows_static_validate() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let doctor = run_cli(tmpdir.path(), &["--offline", "doctor"]);
    assert_failure(&doctor);
    assert!(stderr_text(&doctor).contains("--offline forbids doctor runtime and cluster probes"));

    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        "services:\n  app:\n    image: python:3.12\n    command: /bin/true\n",
    );
    let validate = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "validate",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&validate);
}

#[test]
fn submit_preflight_error_does_not_call_sbatch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing_image = tmpdir.path().join("missing.sqsh");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
"#,
            missing_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch_log = tmpdir.path().join("sbatch.log");
    let sbatch = write_fake_sbatch_with_log(tmpdir.path(), &sbatch_log);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_failure(&submit);
    let stderr = stderr_text(&submit);
    assert!(stderr.contains("preflight failed"));
    assert!(stderr.contains("local image for service 'app' does not exist"));
    assert!(
        !sbatch_log.exists()
            || fs::read_to_string(&sbatch_log)
                .expect("sbatch log")
                .is_empty()
    );
}

#[cfg(not(target_os = "linux"))]
#[test]
fn submit_local_rejects_non_linux_hosts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            "services:\n  app:\n    image: {}\n    command: /bin/true\n",
            local_image.display()
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("--local is only supported on Linux hosts"));
}

#[cfg(target_os = "linux")]
#[test]
fn submit_local_dry_run_renders_local_launcher() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            "services:\n  app:\n    image: {}\n    command: /bin/true\n",
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let script_out = tmpdir.path().join("local-launch.sh");

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--dry-run",
            "--skip-prepare",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("submit json");
    assert_eq!(payload["backend"], Value::from("local"));
    assert_eq!(payload["launched"], Value::from(false));
    assert_eq!(payload["submitted"], Value::from(false));
    assert!(script_out.exists());
    let script = fs::read_to_string(&script_out).expect("script");
    assert!(!script.contains("#SBATCH"));
    assert!(script.contains("HPC_COMPOSE_LOCAL_ENROOT_BIN"));
    assert!(script.contains("local srun shim requires --container-image"));
}

#[cfg(target_os = "linux")]
#[test]
fn submit_local_apptainer_dry_run_renders_apptainer_launcher() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sif");
    fs::write(&local_image, "sif").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
runtime:
  backend: apptainer
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let script_out = tmpdir.path().join("local-apptainer.sh");
    let apptainer = tmpdir.path().join("site-apptainer");
    write_script(
        &apptainer,
        "#!/bin/bash\nprintf 'fake apptainer\\n' >/dev/null\n",
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--dry-run",
            "--skip-prepare",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
            "--apptainer-bin",
            apptainer.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("submit json");
    assert_eq!(payload["backend"], Value::from("local"));
    let script = fs::read_to_string(&script_out).expect("script");
    assert!(script.contains(&format!(
        "local -a runtime_cmd=({} 'exec')",
        shell_quote(apptainer.to_str().expect("path"))
    )));
    assert!(script.contains("runtime_cmd+=(--bind \"$runtime_mounts\")"));
    assert!(!script.contains("srun_cmd+=(--container-image="));
}

#[cfg(target_os = "linux")]
#[test]
fn test_local_apptainer_runs_through_local_supervisor() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sif");
    fs::write(&local_image, "sif").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: local-apptainer-smoke
runtime:
  backend: apptainer
services:
  app:
    image: {}
    command: /bin/sh -lc "echo apptainer-local-ok"
"#,
            local_image.display()
        ),
    );
    let runtime_log = tmpdir.path().join("apptainer.log");
    let apptainer = tmpdir.path().join("apptainer");
    write_script(
        &apptainer,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
cmd="${{1:-}}"
shift || true
case "$cmd" in
  exec|run)
    while (($#)); do
      case "$1" in
        --bind)
          shift 2
          ;;
        --nv)
          shift
          ;;
        --*)
          shift
          ;;
        *)
          shift
          break
          ;;
      esac
    done
    if [[ "$cmd" == "run" && $# == 0 ]]; then
      exit 0
    fi
    exec "$@"
    ;;
  *)
    exit 0
    ;;
esac
"#,
            runtime_log.display()
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "test",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "--timeout",
            "20s",
            "-f",
            compose.to_str().expect("path"),
            "--apptainer-bin",
            apptainer.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    assert!(stdout_text(&output).contains("smoke test passed"));
    let log = fs::read_to_string(runtime_log).expect("runtime log");
    assert!(log.contains("exec"));
    assert!(log.contains(local_image.to_str().expect("image path")));
}

#[cfg(target_os = "linux")]
#[test]
fn submit_local_still_rejects_singularity_backend() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sif");
    fs::write(&local_image, "sif").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
runtime:
  backend: singularity
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--dry-run",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("--local currently supports only runtime.backend=pyxis or")
            && stderr.contains("runtime.backend=apptainer; got runtime.backend=singularity"),
        "unexpected stderr:\n{stderr}"
    );
}

fn write_fake_devcluster_checkout(tmpdir: &Path, exec_status: i32) -> PathBuf {
    fs::create_dir_all(tmpdir.join("scripts")).expect("scripts dir");
    fs::create_dir_all(tmpdir.join("dev-cluster")).expect("dev-cluster dir");
    fs::write(
        tmpdir.join("dev-cluster/compose.yaml"),
        "name: fake-devcluster\n",
    )
    .expect("compose");
    let log = tmpdir.join("devcluster.log");
    let script = tmpdir.join("scripts/devcluster.sh");
    write_script(
        &script,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
cmd="${{1:-}}"
printf '%s' "$cmd" >> '{}'
shift || true
for arg in "$@"; do
  printf ' <%s>' "$arg" >> '{}'
done
printf '\n' >> '{}'
case "$cmd" in
  up)
    exit 0
    ;;
  exec)
    echo "smoke test passed: 123"
    exit {exec_status}
    ;;
  *)
    exit 2
    ;;
esac
"#,
            log.display(),
            log.display(),
            log.display()
        ),
    );
    log
}

#[test]
fn test_submit_dev_cluster_delegates_to_checked_in_wrapper() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = write_fake_devcluster_checkout(tmpdir.path(), 0);
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
runtime:
  backend: host
services:
  app:
    command: /bin/true
"#,
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "test",
            "--submit",
            "--dev-cluster",
            "--time",
            "00:02:00",
            "--timeout",
            "42s",
            "--skip-prepare",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    assert!(stdout_text(&output).contains("smoke test passed: 123"));
    let log = fs::read_to_string(log).expect("devcluster log");
    let project_dir = fs::canonicalize(tmpdir.path()).expect("canonical tmpdir");
    assert!(log.contains(&format!("up <--project> <{}>", project_dir.display())));
    assert!(log.contains(
        "exec <hpc-compose> <test> <--submit> <--time> <00:02:00> <--timeout> <42s> <-f> </workspace/compose.yaml>"
    ));
    assert!(log.contains("<--skip-prepare>"));
    assert!(log.contains("<--no-preflight>"));
    assert!(log.contains("<--format> <json>"));
    assert!(!log.contains("--dev-cluster"));
}

#[test]
fn test_submit_dev_cluster_propagates_child_exit_status() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let _log = write_fake_devcluster_checkout(tmpdir.path(), 7);
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        r#"
runtime:
  backend: host
services:
  app:
    command: /bin/true
"#,
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "test",
            "--submit",
            "--dev-cluster",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    assert_eq!(output.status.code(), Some(7));
}

#[cfg(target_os = "linux")]
#[test]
fn submit_local_lifecycle_covers_status_ps_watch_artifacts_and_stats() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  artifacts:
    export_dir: ./exports/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/result.txt
services:
  server:
    image: {}
    command: /bin/sh -lc "printf 'ready\n'; sleep 2"
    readiness:
      type: log
      pattern: ready
      timeout: 5
  client:
    image: {}
    command: /bin/sh -lc "cat \"$HPC_COMPOSE_NODELIST_FILE\" > /hpc-compose/job/result.txt"
    depends_on:
      server:
        condition: service_healthy
"#,
            local_image.display(),
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let submit_json: Value = serde_json::from_str(&stdout_text(&submit)).expect("submit json");
    let job_id = submit_json["job_id"].as_str().expect("job id").to_string();
    assert_eq!(submit_json["backend"], Value::from("local"));
    assert_eq!(submit_json["launched"], Value::from(true));
    assert_eq!(submit_json["submitted"], Value::from(false));

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            &job_id,
            "--format",
            "json",
        ],
    );
    assert_success(&status);
    let status_json: Value = serde_json::from_str(&stdout_text(&status)).expect("status json");
    assert_eq!(status_json["record"]["backend"], Value::from("local"));
    assert_eq!(
        status_json["scheduler"]["source"],
        Value::from("local_only")
    );

    let ps = run_cli(
        tmpdir.path(),
        &[
            "ps",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            &job_id,
            "--format",
            "json",
        ],
    );
    assert_success(&ps);
    let ps_json: Value = serde_json::from_str(&stdout_text(&ps)).expect("ps json");
    assert_eq!(ps_json["record"]["backend"], Value::from("local"));
    assert_eq!(ps_json["services"].as_array().map(Vec::len), Some(2));

    let watch = run_cli(
        tmpdir.path(),
        &[
            "watch",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            &job_id,
            "--lines",
            "20",
        ],
    );
    assert_success(&watch);
    assert!(stdout_text(&watch).contains("watching job"));

    let artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            &job_id,
        ],
    );
    assert_success(&artifacts);
    assert!(
        tmpdir
            .path()
            .join("exports")
            .join(&job_id)
            .join("result.txt")
            .exists()
    );

    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            &job_id,
            "--format",
            "json",
        ],
    );
    assert_success(&stats);
    let stats_json: Value = serde_json::from_str(&stdout_text(&stats)).expect("stats json");
    assert_eq!(stats_json["record"]["backend"], Value::from("local"));
    assert_eq!(stats_json["source"], Value::from("sampler"));
    assert!(
        stats_json["notes"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|note| note == "Slurm step statistics are unavailable for locally launched jobs")
    );

    let failing_sacct = write_fake_sacct_failure(tmpdir.path());
    let accounting = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            &job_id,
            "--accounting",
            "--format",
            "json",
            "--sacct-bin",
            failing_sacct.to_str().expect("path"),
        ],
    );
    assert_success(&accounting);
    let accounting_json: Value =
        serde_json::from_str(&stdout_text(&accounting)).expect("accounting json");
    assert_eq!(
        accounting_json["accounting"]["available"],
        Value::from(false)
    );
    assert!(
        accounting_json["accounting"]["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("locally launched jobs")
    );
}

#[cfg(target_os = "linux")]
#[test]
fn submit_local_service_assertions_pass_and_surface_in_status() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose-assert-pass.yaml",
        &format!(
            r#"
services:
  train:
    image: {}
    command: /bin/sh -lc "mkdir -p /hpc-compose/job/model && printf checkpoint > /hpc-compose/job/model/checkpoint.pt"
    assert:
      exit_code: 0
      artifacts_contain: "model/*.pt"
      max_duration: 30
"#,
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let submit_json: Value = serde_json::from_str(&stdout_text(&submit)).expect("submit json");
    let job_id = submit_json["job_id"].as_str().expect("job id");

    let status_json =
        wait_for_service_assertion_status(tmpdir.path(), &compose, job_id, "train", "passed");
    assert_eq!(status_json["scheduler"]["state"], Value::from("COMPLETED"));
    let service = &status_json["services"][0];
    assert_eq!(service["assertions"]["configured"], Value::from(true));
    assert_eq!(
        service["assertions"]["artifacts_contain"],
        Value::from("/hpc-compose/job/model/*.pt")
    );
    assert_eq!(
        service["assertions"]["failures"].as_array().map(Vec::len),
        Some(0)
    );

    let status_text = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            job_id,
        ],
    );
    assert_success(&status_text);
    // `status` renders one aligned block per service; the assertion verdict is
    // that block's `assertions` row.
    let status_stdout = stdout_text(&status_text);
    let assertions = kv_value(&status_stdout, "assertions").unwrap_or_default();
    assert!(
        assertions.starts_with("passed") && assertions.contains("exit_code=0"),
        "expected a passed assertions row for 'train', got:\n{status_stdout}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn submit_local_service_assertion_failures_mark_job_failed() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let enroot = write_fake_enroot(tmpdir.path());

    let missing_artifact = write_compose(
        tmpdir.path(),
        "compose-assert-missing-artifact.yaml",
        &format!(
            r#"
services:
  train:
    image: {}
    command: /bin/true
    assert:
      exit_code: 0
      artifacts_contain: "model/*.pt"
"#,
            local_image.display()
        ),
    );
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            missing_artifact.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let submit_json: Value = serde_json::from_str(&stdout_text(&submit)).expect("submit json");
    let job_id = submit_json["job_id"].as_str().expect("job id");
    let status_json = wait_for_service_assertion_status(
        tmpdir.path(),
        &missing_artifact,
        job_id,
        "train",
        "failed",
    );
    assert_eq!(status_json["scheduler"]["state"], Value::from("FAILED"));
    assert!(
        status_json["services"][0]["assertions"]["failures"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|failure| failure
                .as_str()
                .unwrap_or_default()
                .contains("artifacts_contain"))
    );

    let wrong_exit = write_compose(
        tmpdir.path(),
        "compose-assert-wrong-exit.yaml",
        &format!(
            r#"
services:
  train:
    image: {}
    command: /bin/sh -lc "exit 7"
    assert:
      exit_code: 0
    slurm:
      failure_policy:
        mode: ignore
"#,
            local_image.display()
        ),
    );
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            wrong_exit.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let submit_json: Value = serde_json::from_str(&stdout_text(&submit)).expect("submit json");
    let job_id = submit_json["job_id"].as_str().expect("job id");
    let status_json =
        wait_for_service_assertion_status(tmpdir.path(), &wrong_exit, job_id, "train", "failed");
    assert_eq!(status_json["scheduler"]["state"], Value::from("FAILED"));
    assert!(
        status_json["services"][0]["assertions"]["failures"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|failure| failure
                .as_str()
                .unwrap_or_default()
                .contains("expected exit_code 0, got 7"))
    );

    let slow = write_compose(
        tmpdir.path(),
        "compose-assert-duration.yaml",
        &format!(
            r#"
services:
  train:
    image: {}
    command: /bin/sh -lc "sleep 2"
    assert:
      max_duration: 1
"#,
            local_image.display()
        ),
    );
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            slow.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let submit_json: Value = serde_json::from_str(&stdout_text(&submit)).expect("submit json");
    let job_id = submit_json["job_id"].as_str().expect("job id");
    let status_json =
        wait_for_service_assertion_status(tmpdir.path(), &slow, job_id, "train", "failed");
    assert_eq!(status_json["scheduler"]["state"], Value::from("FAILED"));
    assert!(
        status_json["services"][0]["assertions"]["duration_seconds"]
            .as_u64()
            .unwrap_or_default()
            > 1
    );
}

#[cfg(target_os = "linux")]
#[test]
fn submit_local_completed_dependency_runs_pipeline_in_order() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose-dag.yaml",
        &format!(
            r#"
services:
  preprocess:
    image: {}
    command: /bin/sh -lc "printf 'preprocess\n' >> /hpc-compose/job/order.txt"
  train:
    image: {}
    command: /bin/sh -lc "printf 'train\n' >> /hpc-compose/job/order.txt"
    depends_on:
      preprocess:
        condition: service_completed_successfully
  postprocess:
    image: {}
    command: /bin/sh -lc "printf 'postprocess\n' >> /hpc-compose/job/order.txt"
    depends_on:
      train:
        condition: service_completed_successfully
"#,
            local_image.display(),
            local_image.display(),
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let submit_json: Value = serde_json::from_str(&stdout_text(&submit)).expect("submit json");
    let job_id = submit_json["job_id"].as_str().expect("job id").to_string();
    let order_path = tmpdir
        .path()
        .join(".hpc-compose")
        .join(&job_id)
        .join("order.txt");
    let mut order = String::new();
    for _ in 0..40 {
        order = fs::read_to_string(&order_path).unwrap_or_default();
        if order.contains("postprocess") {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(order, "preprocess\ntrain\npostprocess\n");

    let mut status_json = Value::Null;
    for _ in 0..40 {
        let status = run_cli(
            tmpdir.path(),
            &[
                "status",
                "-f",
                compose.to_str().expect("path"),
                "--job-id",
                &job_id,
                "--format",
                "json",
            ],
        );
        assert_success(&status);
        status_json = serde_json::from_str(&stdout_text(&status)).expect("status json");
        let all_services_completed = status_json["services"]
            .as_array()
            .expect("services")
            .iter()
            .all(|service| service["completed_successfully"].as_bool() == Some(true));
        if all_services_completed {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    let services = status_json["services"].as_array().expect("services");
    assert!(
        services
            .iter()
            .all(|service| service["completed_successfully"].as_bool() == Some(true))
    );
}

#[cfg(target_os = "linux")]
#[test]
fn submit_local_completed_dependency_blocks_downstream_after_failure() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose-dag-failure.yaml",
        &format!(
            r#"
services:
  preprocess:
    image: {}
    command: /bin/sh -lc "printf 'preprocess\n' >> /hpc-compose/job/order.txt; exit 23"
  train:
    image: {}
    command: /bin/sh -lc "printf 'train\n' >> /hpc-compose/job/order.txt"
    depends_on:
      preprocess:
        condition: service_completed_successfully
"#,
            local_image.display(),
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let submit_json: Value = serde_json::from_str(&stdout_text(&submit)).expect("submit json");
    let job_id = submit_json["job_id"].as_str().expect("job id").to_string();

    let mut status_json = Value::Null;
    for _ in 0..40 {
        let status = run_cli(
            tmpdir.path(),
            &[
                "status",
                "-f",
                compose.to_str().expect("path"),
                "--job-id",
                &job_id,
                "--format",
                "json",
            ],
        );
        assert_success(&status);
        status_json = serde_json::from_str(&stdout_text(&status)).expect("status json");
        if status_json["scheduler"]["terminal"].as_bool() == Some(true) {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(status_json["scheduler"]["failed"], Value::from(true));
    let order_path = tmpdir
        .path()
        .join(".hpc-compose")
        .join(&job_id)
        .join("order.txt");
    let order = fs::read_to_string(order_path).unwrap_or_default();
    assert_eq!(order, "preprocess\n");
}

#[cfg(target_os = "linux")]
#[test]
fn submit_local_cancel_terminates_supervisor() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/sh -lc "trap 'exit 0' TERM; while true; do sleep 1; done"
"#,
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let submit_json: Value = serde_json::from_str(&stdout_text(&submit)).expect("submit json");
    let job_id = submit_json["job_id"].as_str().expect("job id").to_string();

    let cancel = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            &job_id,
            "--format",
            "json",
        ],
    );
    assert_success(&cancel);
    let cancel_json: Value = serde_json::from_str(&stdout_text(&cancel)).expect("cancel json");
    assert_eq!(cancel_json["cancelled"], Value::from(true));
    let tracking_removed = cancel_json["tracking_removed"].as_bool() == Some(true);
    assert!(
        !tracking_removed,
        "cancel stops the job but keeps tracked metadata; `down` removes it"
    );

    let mut terminal = None;
    let mut missing_tracking = false;
    for _ in 0..40 {
        let status = run_cli(
            tmpdir.path(),
            &[
                "status",
                "-f",
                compose.to_str().expect("path"),
                "--job-id",
                &job_id,
                "--format",
                "json",
            ],
        );
        if status.status.success() {
            let payload: Value = serde_json::from_str(&stdout_text(&status)).expect("status json");
            if payload["scheduler"]["state"].as_str() == Some("CANCELLED") {
                terminal = Some(payload);
                break;
            }
            let transient_supervisor_race = payload["scheduler"]["state"].as_str()
                == Some("FAILED")
                && payload["scheduler"]["detail"]
                    .as_str()
                    .unwrap_or("")
                    .contains("exited before recording a terminal outcome");
            if !transient_supervisor_race
                && payload["scheduler"]["terminal"].as_bool() == Some(true)
            {
                terminal = Some(payload);
                break;
            }
        } else if stderr_text(&status).contains("tracked job")
            && stderr_text(&status).contains("was not found")
        {
            missing_tracking = true;
            break;
        } else {
            panic!(
                "unexpected status failure\nstdout:\n{}\nstderr:\n{}",
                stdout_text(&status),
                stderr_text(&status)
            );
        }
        thread::sleep(Duration::from_millis(250));
    }
    if tracking_removed {
        assert!(
            missing_tracking,
            "expected tracked metadata to be removed after local cancel"
        );
        assert!(
            !tmpdir
                .path()
                .join(".hpc-compose/jobs")
                .join(format!("{job_id}.json"))
                .exists()
        );
    } else {
        let status_json = terminal.expect("terminal local status");
        assert_eq!(status_json["record"]["backend"], Value::from("local"));
        assert_eq!(status_json["scheduler"]["state"], Value::from("CANCELLED"));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn submit_local_failure_rolls_back_tracked_latest_record() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let batch_log_dir = tmpdir.path().join("batch-log-dir");
    fs::create_dir_all(&batch_log_dir).expect("batch log dir");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
slurm:
  output: {}
services:
  app:
    image: {}
    command: /bin/true
"#,
            batch_log_dir.display(),
            local_image.display()
        ),
    );
    let previous_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("previous.sbatch"),
        &runtime_plan(&compose),
        "12345",
    )
    .expect("previous record");
    write_submission_record(&previous_record).expect("write previous");

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            write_fake_enroot(tmpdir.path()).to_str().expect("path"),
        ],
    );
    assert_failure(&submit);
    assert!(stderr_text(&submit).contains("failed to open"));

    let latest = load_submission_record(&compose, None).expect("latest record after rollback");
    assert_eq!(latest.job_id, "12345");

    let jobs_dir = tmpdir.path().join(".hpc-compose/jobs");
    let records = fs::read_dir(&jobs_dir)
        .expect("jobs dir")
        .filter_map(Result::ok)
        .filter(|entry| entry.path().extension().and_then(|ext| ext.to_str()) == Some("json"))
        .count();
    assert_eq!(records, 1);
}

#[cfg(target_os = "linux")]
#[test]
fn submit_local_rejects_multi_node_distributed_and_extra_srun_args() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");

    let multi_node = write_compose(
        tmpdir.path(),
        "multi-node.yaml",
        &format!(
            "slurm:\n  nodes: 2\nservices:\n  app:\n    image: {}\n    command: /bin/true\n  helper:\n    image: {}\n    command: /bin/true\n",
            local_image.display(),
            local_image.display()
        ),
    );
    let multi_node_output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            multi_node.to_str().expect("path"),
        ],
    );
    assert_failure(&multi_node_output);
    assert!(stderr_text(&multi_node_output).contains("single-host specs"));

    let distributed = write_compose(
        tmpdir.path(),
        "distributed.yaml",
        &format!(
            r#"
slurm:
  nodes: 2
services:
  app:
    image: {}
    command: /bin/true
    slurm:
      nodes: 2
"#,
            local_image.display()
        ),
    );
    let distributed_output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            distributed.to_str().expect("path"),
        ],
    );
    assert_failure(&distributed_output);
    assert!(stderr_text(&distributed_output).contains("distributed placement"));

    let partitioned = write_compose(
        tmpdir.path(),
        "partitioned.yaml",
        &format!(
            r#"
slurm:
  nodes: 3
services:
  app:
    image: {}
    command: /bin/true
    slurm:
      placement:
        node_range: "0-1"
"#,
            local_image.display()
        ),
    );
    let partitioned_output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            partitioned.to_str().expect("path"),
        ],
    );
    assert_failure(&partitioned_output);
    assert!(stderr_text(&partitioned_output).contains("partitioned placement"));

    let extra_srun = write_compose(
        tmpdir.path(),
        "extra-srun.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
    slurm:
      extra_srun_args:
        - --mpi=none
"#,
            local_image.display()
        ),
    );
    let extra_srun_output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            extra_srun.to_str().expect("path"),
        ],
    );
    assert_failure(&extra_srun_output);
    assert!(stderr_text(&extra_srun_output).contains("slurm.extra_srun_args"));

    let mpi = write_compose(
        tmpdir.path(),
        "mpi.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
    slurm:
      mpi:
        type: pmix
"#,
            local_image.display()
        ),
    );
    let mpi_output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--local",
            "--skip-prepare",
            "--no-preflight",
            "-f",
            mpi.to_str().expect("path"),
        ],
    );
    assert_failure(&mpi_output);
    assert!(stderr_text(&mpi_output).contains("slurm.mpi"));
}

#[test]
fn submit_reports_script_write_errors_before_submission() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let script_out = tmpdir.path().join("missing/script/out.sbatch");

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            write_fake_sbatch(tmpdir.path()).to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    assert!(stderr_text(&output).contains("failed to write rendered script"));
}

#[test]
fn down_auto_exports_tracked_artifacts_before_teardown() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "always");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let manifest = tmpdir
        .path()
        .join(".hpc-compose/12345/artifacts/manifest.json");
    assert!(
        manifest.exists(),
        "artifact manifest should exist after submit"
    );
    let export_dir = tmpdir.path().join("results/12345");
    assert!(
        !export_dir.exists(),
        "artifacts must not be exported until teardown"
    );

    let down = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&down);
    // The runtime root (and its collected payload) is reaped, but auto-export ran
    // first, so results survive in the configured export_dir.
    assert!(
        export_dir.exists()
            && fs::read_dir(&export_dir)
                .map(|mut entries| entries.next().is_some())
                .unwrap_or(false),
        "down should auto-export tracked artifacts before teardown"
    );
    assert!(
        !tmpdir.path().join(".hpc-compose/12345").exists(),
        "down should reap the runtime root after exporting"
    );
}

#[test]
fn down_no_export_skips_artifact_export() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "always");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let export_dir = tmpdir.path().join("results/12345");

    let down = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--no-export",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&down);
    assert!(
        !export_dir.exists(),
        "down --no-export must not export artifacts"
    );
    assert!(
        !tmpdir.path().join(".hpc-compose/12345").exists(),
        "down --no-export should still reap the runtime root"
    );
}

#[test]
fn artifacts_command_exports_collected_metrics_and_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "always");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let tracked_manifest = tmpdir
        .path()
        .join(".hpc-compose/12345/artifacts/manifest.json");
    assert!(tracked_manifest.exists(), "artifact manifest should exist");
    let tracked_manifest_value: Value =
        serde_json::from_str(&fs::read_to_string(&tracked_manifest).expect("manifest"))
            .expect("manifest json");
    assert_eq!(
        tracked_manifest_value["job_outcome"],
        Value::from("success")
    );
    assert!(
        tracked_manifest_value["copied_relative_paths"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|item| item.as_str() == Some("metrics/meta.json"))
    );
    assert!(
        tracked_manifest_value["warnings"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|item| item
                .as_str()
                .unwrap_or_default()
                .contains("did not match any paths"))
    );

    let artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--job-id",
            "12345",
        ],
    );
    assert_success(&artifacts);
    let value: Value = serde_json::from_str(&stdout_text(&artifacts)).expect("artifacts json");
    assert!(
        value["export_dir"]
            .as_str()
            .unwrap_or_default()
            .ends_with("/results/12345")
    );
    assert!(
        value["exported_paths"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|item| item
                .as_str()
                .unwrap_or_default()
                .ends_with("/results/12345/metrics/meta.json"))
    );
    assert_eq!(
        fs::read_to_string(tmpdir.path().join("results/12345/metrics/meta.json"))
            .expect("exported"),
        fs::read_to_string(
            tmpdir
                .path()
                .join(".hpc-compose/12345/artifacts/payload/metrics/meta.json")
        )
        .expect("payload")
    );

    fs::remove_file(
        tmpdir
            .path()
            .join(".hpc-compose/12345/artifacts/payload/metrics/meta.json"),
    )
    .expect("remove payload");
    let warning_artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--job-id",
            "12345",
        ],
    );
    assert_success(&warning_artifacts);
    let warning_value: Value =
        serde_json::from_str(&stdout_text(&warning_artifacts)).expect("warning artifacts json");
    assert!(
        warning_value["warnings"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|item| item
                .as_str()
                .unwrap_or_default()
                .contains("collected payload path"))
    );
}

#[test]
fn artifact_collection_handles_overlapping_paths_without_nested_directories() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    fs::create_dir_all(tmpdir.path().join("app")).expect("app dir");
    fs::write(tmpdir.path().join("app/main.py"), "print('hello')\n").expect("main.py");
    let compose = write_compose(
        tmpdir.path(),
        "compose-artifacts-overlap.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
  artifacts:
    collect: always
    export_dir: ./results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/logs/app.log
      - /hpc-compose/job/logs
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
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let payload_root = tmpdir
        .path()
        .join(".hpc-compose/12345/artifacts/payload/logs");
    assert!(payload_root.join("app.log").exists());
    assert!(!payload_root.join("logs/app.log").exists());

    let artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
        ],
    );
    assert_success(&artifacts);
    assert!(tmpdir.path().join("results/12345/logs/app.log").exists());
    assert!(
        !tmpdir
            .path()
            .join("results/12345/logs/logs/app.log")
            .exists()
    );
}

#[test]
fn artifacts_command_exports_named_bundle_tarball_and_skips_default_bundle() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    fs::create_dir_all(tmpdir.path().join("app")).expect("app dir");
    fs::write(tmpdir.path().join("app/main.py"), "print('hello')\n").expect("main.py");
    let compose = write_compose(
        tmpdir.path(),
        "compose-artifacts-bundles.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
  metrics:
    interval: 1
  artifacts:
    collect: always
    export_dir: ./results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/metrics/**
    bundles:
      logs:
        paths:
          - /hpc-compose/job/logs/**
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
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--job-id",
            "12345",
            "--bundle",
            "logs",
            "--bundle",
            "logs",
            "--tarball",
        ],
    );
    assert_success(&artifacts);
    let value: Value = serde_json::from_str(&stdout_text(&artifacts)).expect("artifacts json");
    assert_eq!(value["selected_bundles"], serde_json::json!(["logs"]));
    assert!(
        value["tarball_paths"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|path| path.as_str().unwrap_or_default().ends_with("/logs.tar.gz"))
    );
    assert!(
        tmpdir
            .path()
            .join("results/12345/bundles/logs/logs/app.log")
            .exists()
    );
    assert!(tmpdir.path().join("results/12345/logs.tar.gz").exists());
    assert!(
        tmpdir
            .path()
            .join("results/12345/_hpc-compose/bundles/logs.json")
            .exists()
    );
    assert!(
        !tmpdir
            .path()
            .join("results/12345/metrics/meta.json")
            .exists()
    );
}

#[test]
fn artifacts_unknown_job_id_fails_without_export_side_effects() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "always");

    let artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "99999",
            "--bundle",
            "logs",
            "--tarball",
        ],
    );
    assert_failure(&artifacts);
    assert!(!stderr_text(&artifacts).trim().is_empty());
    assert!(!tmpdir.path().join("results/99999").exists());
    assert!(!tmpdir.path().join("logs.tar.gz").exists());
}

#[test]
fn artifacts_unknown_bundle_fails_without_export_side_effects() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "always");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--bundle",
            "unknown",
            "--tarball",
        ],
    );
    assert_failure(&artifacts);
    assert!(stderr_text(&artifacts).contains("artifact bundle 'unknown' not found"));
    assert!(!tmpdir.path().join("results/12345/bundles/unknown").exists());
    assert!(!tmpdir.path().join("results/12345/unknown.tar.gz").exists());
    assert!(
        !tmpdir
            .path()
            .join("results/12345/metrics/meta.json")
            .exists()
    );
}

#[test]
fn artifact_collection_policy_skips_when_job_outcome_does_not_match() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "on_success");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun_failure(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script_ignoring_job_exit(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let tracked_manifest = tmpdir
        .path()
        .join(".hpc-compose/12345/artifacts/manifest.json");
    let tracked_manifest_value: Value =
        serde_json::from_str(&fs::read_to_string(&tracked_manifest).expect("manifest"))
            .expect("manifest json");
    assert_eq!(
        tracked_manifest_value["job_outcome"],
        Value::from("failure")
    );
    assert!(
        tracked_manifest_value["warnings"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|item| item
                .as_str()
                .unwrap_or_default()
                .contains("does not match policy 'on_success'"))
    );

    let artifacts = run_cli(
        tmpdir.path(),
        &["artifacts", "-f", compose.to_str().expect("path")],
    );
    assert_success(&artifacts);
    let out = stdout_text(&artifacts);
    assert!(out.contains("exported paths: 0"));
}

#[test]
fn submit_multi_node_mpi_example_pins_helper_and_tracks_allocation_metadata() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_example_compose(tmpdir.path(), "multi-node-mpi.yaml", &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun_log = tmpdir.path().join("srun.log");
    let srun = write_fake_srun_capture(tmpdir.path(), &srun_log);
    let sbatch = write_fake_sbatch_runs_script_with_nodelist(
        tmpdir.path(),
        "sbatch-multi-node-mpi",
        "node01,node02",
    );

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--no-preflight",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let srun_text = fs::read_to_string(&srun_log).expect("srun log");
    assert!(srun_text.contains("--job-name=hpc-compose:bootstrap"));
    assert!(srun_text.contains("--nodes=1"));
    assert!(srun_text.contains("--ntasks=1"));
    assert!(srun_text.contains("--nodelist=node01"));
    assert!(srun_text.contains("--job-name=hpc-compose:mpi"));
    assert!(srun_text.contains("--nodes=2"));
    assert!(srun_text.contains("--ntasks-per-node=2"));
    assert!(srun_text.contains("--mpi=pmix"));
    assert!(srun_text.contains("env:node01|2|node01 node02|/hpc-compose/job/allocation/nodes.txt"));
    assert!(
        srun_text.contains("mpi_env:/hpc-compose/job/allocation/mpi-hostfiles/mpi.hostfile|pmix")
    );
    let hostfile = fs::read_to_string(
        tmpdir
            .path()
            .join(".hpc-compose/12345/allocation/mpi-hostfiles/mpi.hostfile"),
    )
    .expect("mpi hostfile");
    assert_eq!(hostfile, "node01 slots=2\nnode02 slots=2\n");

    let state: Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/12345/state.json")).expect("state"),
    )
    .expect("state json");
    let services = state["services"].as_array().expect("services");
    let bootstrap = services
        .iter()
        .find(|service| service["service_name"] == "bootstrap")
        .expect("bootstrap state");
    let mpi = services
        .iter()
        .find(|service| service["service_name"] == "mpi")
        .expect("mpi state");
    assert_eq!(bootstrap["placement_mode"], "primary_node");
    assert_eq!(bootstrap["nodes"], 1);
    assert_eq!(bootstrap["nodelist"], "node01");
    assert_eq!(mpi["placement_mode"], "distributed");
    assert_eq!(mpi["nodes"], 2);
    assert_eq!(mpi["ntasks_per_node"], 2);
    assert_eq!(mpi["nodelist"], "node01 node02");
}

#[test]
fn submit_partitioned_multi_node_services_emit_subset_nodelists_and_service_metadata() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "partitioned.yaml",
        &format!(
            r#"
name: partitioned-demo
slurm:
  job_name: partitioned-demo
  nodes: 8
  cache_dir: {}
services:
  a:
    image: {}
    command: /bin/true
    slurm:
      placement:
        node_range: "0-3"
  ps:
    image: {}
    command: /bin/true
    slurm:
      placement:
        share_with: a
  b:
    image: {}
    command: /bin/true
    slurm:
      ntasks_per_node: 2
      mpi:
        type: pmix
      placement:
        node_range: "4-7"
  excluded:
    image: {}
    command: /bin/true
    slurm:
      placement:
        node_count: 2
        exclude: "1,7"
        allow_overlap: true
"#,
            cache_dir.display(),
            local_image.display(),
            local_image.display(),
            local_image.display(),
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun_log = tmpdir.path().join("partitioned-srun.log");
    let srun = write_fake_srun_capture(tmpdir.path(), &srun_log);
    let sbatch = write_fake_sbatch_runs_script_with_nodelist(
        tmpdir.path(),
        "sbatch-partitioned",
        "node01,node02,node03,node04,node05,node06,node07,node08",
    );

    let inspect = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--verbose",
        ],
    );
    assert_success(&inspect);
    let inspect_text = stdout_text(&inspect);
    assert!(
        has_normalized_line_prefix(&inspect_text, "step geometry: mode=partitioned nodes=4"),
        "{inspect_text}"
    );
    assert!(inspect_text.contains("node_indices=0,1,2,3"));
    assert!(inspect_text.contains("exclude_indices=1,7"));

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--no-preflight",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let srun_text = fs::read_to_string(&srun_log).expect("srun log");
    assert!(srun_text.contains("--job-name=hpc-compose:a"));
    assert!(srun_text.contains("--nodes=4"));
    assert!(srun_text.contains("--nodelist=node01,node02,node03,node04"));
    assert!(srun_text.contains("--job-name=hpc-compose:b"));
    assert!(srun_text.contains("--nodelist=node05,node06,node07,node08"));
    assert!(srun_text.contains("--mpi=pmix"));
    assert!(srun_text.contains("--exclude=node02,node08"));
    assert!(srun_text.contains(
        "service_env:node01|4|node01 node02 node03 node04|/hpc-compose/job/allocation/service-nodelists/a.nodes.txt"
    ));

    let hostfile = fs::read_to_string(
        tmpdir
            .path()
            .join(".hpc-compose/12345/allocation/mpi-hostfiles/b.hostfile"),
    )
    .expect("mpi hostfile");
    assert_eq!(
        hostfile,
        "node05 slots=2\nnode06 slots=2\nnode07 slots=2\nnode08 slots=2\n"
    );

    let state: Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/12345/state.json")).expect("state"),
    )
    .expect("state json");
    let services = state["services"].as_array().expect("services");
    let a = services
        .iter()
        .find(|service| service["service_name"] == "a")
        .expect("a state");
    let ps = services
        .iter()
        .find(|service| service["service_name"] == "ps")
        .expect("ps state");
    let b = services
        .iter()
        .find(|service| service["service_name"] == "b")
        .expect("b state");
    assert_eq!(a["placement_mode"], "partitioned");
    assert_eq!(a["nodelist"], "node01 node02 node03 node04");
    assert_eq!(ps["nodelist"], a["nodelist"]);
    assert_eq!(b["nodelist"], "node05 node06 node07 node08");
}

#[test]
fn inspect_and_submit_multi_node_torchrun_example_show_distributed_geometry() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_example_compose(tmpdir.path(), "multi-node-torchrun.yaml", &cache_dir);

    let inspect = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--verbose",
        ],
    );
    assert_success(&inspect);
    let inspect_text = stdout_text(&inspect);
    assert!(
        has_normalized_line_prefix(&inspect_text, "allocation: 2 nodes"),
        "{inspect_text}"
    );
    assert!(
        has_normalized_line_prefix(&inspect_text, "allocation geometry: nodes=2"),
        "{inspect_text}"
    );
    assert!(
        has_normalized_line_prefix(&inspect_text, "step geometry: mode=distributed nodes=2"),
        "{inspect_text}"
    );
    assert!(inspect_text.contains("--nodes=2"));
    assert!(inspect_text.contains("--ntasks-per-node=1"));
    assert!(inspect_text.contains("HPC_COMPOSE_DIST_RDZV_ENDPOINT"));

    let enroot = write_fake_enroot(tmpdir.path());
    let srun_log = tmpdir.path().join("torchrun-srun.log");
    let srun = write_fake_srun_capture(tmpdir.path(), &srun_log);
    let sbatch = write_fake_sbatch_runs_script_with_nodelist(
        tmpdir.path(),
        "sbatch-multi-node-torchrun",
        "node01,node02",
    );

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--no-preflight",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let srun_text = fs::read_to_string(&srun_log).expect("srun log");
    assert!(srun_text.contains("--job-name=hpc-compose:trainer"));
    assert!(srun_text.contains("--nodes=2"));
    assert!(srun_text.contains("--ntasks-per-node=1"));
    assert!(!srun_text.contains("--nodelist=node01"));
    assert!(srun_text.contains("env:node01|2|node01 node02|/hpc-compose/job/allocation/nodes.txt"));
    assert!(srun_text.contains("dist_env:node01|"));
    assert!(srun_text.contains("|2|4|8"));
}

#[test]
fn inspect_distributed_ml_templates_show_launcher_geometry() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();

    for template in [
        "multi-node-deepspeed.yaml",
        "multi-node-accelerate.yaml",
        "multi-node-jax.yaml",
    ] {
        let compose = write_example_compose(tmpdir.path(), template, &cache_dir);
        let inspect = run_cli(
            tmpdir.path(),
            &[
                "inspect",
                "-f",
                compose.to_str().expect("path"),
                "--verbose",
            ],
        );
        assert_success(&inspect);
        let inspect_text = stdout_text(&inspect);
        assert!(
            has_normalized_line_prefix(&inspect_text, "step geometry: mode=distributed nodes=2"),
            "{inspect_text}"
        );
        assert!(inspect_text.contains("--ntasks-per-node=1"));
        assert!(inspect_text.contains("HPC_COMPOSE_DIST_RDZV_ENDPOINT"));
    }

    for template in ["multi-node-horovod.yaml", "nccl-tests.yaml"] {
        let compose = write_example_compose(tmpdir.path(), template, &cache_dir);
        let inspect = run_cli(
            tmpdir.path(),
            &[
                "inspect",
                "-f",
                compose.to_str().expect("path"),
                "--verbose",
            ],
        );
        assert_success(&inspect);
        let inspect_text = stdout_text(&inspect);
        assert!(
            has_normalized_line_prefix(&inspect_text, "step geometry: mode=distributed nodes=2"),
            "{inspect_text}"
        );
        assert!(inspect_text.contains("--ntasks-per-node=4"));
        assert!(inspect_text.contains("--mpi=pmix"));
    }
}

#[test]
fn clean_command_removes_old_job_directories() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());

    // Submit a job to create tracking metadata
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let record = load_submission_record(&compose, Some("12345")).expect("record");
    replace_submission_record_for_test(record, |record| record.submitted_at = 1);
    let runtime_dir = tmpdir.path().join(".hpc-compose/12345");
    fs::create_dir_all(runtime_dir.join("logs")).expect("job runtime dir");
    fs::write(runtime_dir.join("logs/app.log"), "hello\n").expect("job log");

    // clean --all should keep the only tracked job.
    let clean_all = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--all",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&clean_all);
    let clean_all_payload: Value =
        serde_json::from_str(&stdout_text(&clean_all)).expect("clean all json");
    assert_eq!(clean_all_payload["removed_job_ids"], serde_json::json!([]));
    assert_eq!(
        clean_all_payload["kept_job_ids"],
        serde_json::json!(["12345"])
    );
    assert_eq!(
        clean_all_payload["latest_job_id_before"],
        Value::from("12345")
    );
    assert_eq!(
        clean_all_payload["latest_pointer_job_id_before"],
        Value::from("12345")
    );
    assert_eq!(
        clean_all_payload["latest_job_id_after"],
        Value::from("12345")
    );
    assert!(runtime_dir.exists());
    assert!(tmpdir.path().join(".hpc-compose/jobs/12345.json").exists());

    // clean --age 0 should remove the job because it is older than "now".
    let clean_age = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "0",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&clean_age);
    let clean_age_payload: Value =
        serde_json::from_str(&stdout_text(&clean_age)).expect("clean age json");
    assert_eq!(clean_age_payload["mode"], Value::from("age"));
    assert_eq!(clean_age_payload["dry_run"], Value::from(false));
    assert_eq!(
        clean_age_payload["removed_job_ids"],
        serde_json::json!(["12345"])
    );
    assert_eq!(clean_age_payload["kept_job_ids"], serde_json::json!([]));
    assert_eq!(
        clean_age_payload["latest_job_id_before"],
        Value::from("12345")
    );
    assert_eq!(
        clean_age_payload["latest_pointer_job_id_before"],
        Value::from("12345")
    );
    assert_eq!(clean_age_payload["latest_job_id_after"], Value::Null);
    assert!(!tmpdir.path().join(".hpc-compose/jobs/12345.json").exists());
    assert!(!runtime_dir.exists());
    assert!(!tmpdir.path().join(".hpc-compose/latest.json").exists());
}

#[test]
fn clean_text_reports_selected_jobs_and_kept_ids() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);

    let mut old_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-old.sbatch"),
        &plan,
        "11111",
    )
    .expect("old record");
    old_record.submitted_at = 1;
    write_submission_record(&old_record).expect("write old");

    let mut latest_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-latest.sbatch"),
        &plan,
        "22222",
    )
    .expect("latest record");
    latest_record.submitted_at = u64::MAX / 2;
    write_submission_record(&latest_record).expect("write latest");

    fs::create_dir_all(tmpdir.path().join(".hpc-compose/11111/logs")).expect("old runtime");
    fs::create_dir_all(tmpdir.path().join(".hpc-compose/22222/logs")).expect("latest runtime");

    let clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "0",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&clean);
    let stdout = stdout_text(&clean);
    assert!(stdout.contains("mode: age"));
    assert!(stdout.contains("effective latest before: 22222"));
    assert!(stdout.contains("pointer before: 22222"));
    assert!(stdout.contains("effective latest after: 22222"));
    assert!(stdout.contains("selected jobs: 1"));
    assert!(stdout.contains("selected ids: 11111"));
    assert!(stdout.contains("kept ids: 22222"));
    assert!(stdout.contains("removed 11111"));
}

#[test]
fn clean_all_preserves_latest_tracked_submission() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let sbatch_first = tmpdir.path().join("sbatch-first");
    write_script(
        &sbatch_first,
        "#!/bin/bash\nset -euo pipefail\necho \"Submitted batch job 11111\"\n",
    );
    let first_submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch_first.to_str().expect("path"),
        ],
    );
    assert_success(&first_submit);
    fs::create_dir_all(tmpdir.path().join(".hpc-compose/11111/logs")).expect("first job dir");

    let sbatch_second = tmpdir.path().join("sbatch-second");
    write_script(
        &sbatch_second,
        "#!/bin/bash\nset -euo pipefail\necho \"Submitted batch job 22222\"\n",
    );
    let second_submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch_second.to_str().expect("path"),
        ],
    );
    assert_success(&second_submit);
    fs::create_dir_all(tmpdir.path().join(".hpc-compose/22222/logs")).expect("second job dir");

    let clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--all",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&clean);
    let payload: Value = serde_json::from_str(&stdout_text(&clean)).expect("clean json");
    assert_eq!(payload["removed_job_ids"], serde_json::json!(["11111"]));
    assert_eq!(payload["kept_job_ids"], serde_json::json!(["22222"]));
    assert_eq!(payload["latest_job_id_before"], Value::from("22222"));
    assert_eq!(
        payload["latest_pointer_job_id_before"],
        Value::from("22222")
    );
    assert_eq!(payload["latest_job_id_after"], Value::from("22222"));
    assert!(!tmpdir.path().join(".hpc-compose/jobs/11111.json").exists());
    assert!(tmpdir.path().join(".hpc-compose/jobs/22222.json").exists());
    assert!(!tmpdir.path().join(".hpc-compose/11111").exists());
    assert!(tmpdir.path().join(".hpc-compose/22222").exists());

    let latest: Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/latest.json")).expect("latest"),
    )
    .expect("latest json");
    assert_eq!(latest["job_id"], Value::from("22222"));
}

#[test]
fn clean_dry_run_does_not_remove_state_and_reports_json_contract() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            write_fake_sbatch(tmpdir.path()).to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let record = load_submission_record(&compose, Some("12345")).expect("record");
    replace_submission_record_for_test(record, |record| record.submitted_at = 1);

    let runtime_dir = tmpdir.path().join(".hpc-compose/12345");
    fs::create_dir_all(runtime_dir.join("logs")).expect("runtime dir");
    fs::write(runtime_dir.join("logs/app.log"), "hello\n").expect("runtime log");
    let record_path = tmpdir.path().join(".hpc-compose/jobs/12345.json");
    let latest_path = tmpdir.path().join(".hpc-compose/latest.json");

    let clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "0",
            "--dry-run",
            "--disk-usage",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&clean);
    let payload: Value = serde_json::from_str(&stdout_text(&clean)).expect("clean json");
    assert_eq!(
        payload["compose_file"],
        Value::from(compose.display().to_string())
    );
    assert_eq!(payload["mode"], Value::from("age"));
    assert_eq!(payload["dry_run"], Value::from(true));
    assert_eq!(payload["removed_job_ids"], serde_json::json!(["12345"]));
    assert_eq!(payload["kept_job_ids"], serde_json::json!([]));
    assert_eq!(payload["latest_job_id_before"], Value::from("12345"));
    assert_eq!(
        payload["latest_pointer_job_id_before"],
        Value::from("12345")
    );
    assert_eq!(payload["latest_job_id_after"], Value::Null);
    assert!(payload["total_bytes_reclaimed"].as_u64().unwrap_or(0) > 0);
    let jobs = payload["jobs"].as_array().expect("jobs array");
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0]["job_id"], Value::from("12345"));
    assert_eq!(jobs[0]["selected"], Value::from(true));
    assert!(jobs[0]["bytes_reclaimed"].as_u64().unwrap_or(0) > 0);
    assert!(record_path.exists());
    assert!(runtime_dir.exists());
    assert!(latest_path.exists());
}

#[test]
fn clean_deep_reports_and_reaps_orphan_runtime_dirs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let orphan_runtime = cache_dir.join("runtime/99999");
    fs::create_dir_all(orphan_runtime.join("cache")).expect("orphan runtime");
    fs::write(orphan_runtime.join("cache/blob"), "payload").expect("orphan payload");

    let dry_run = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--all",
            "--deep",
            "--dry-run",
            "--disk-usage",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&dry_run);
    let payload: Value = serde_json::from_str(&stdout_text(&dry_run)).expect("clean deep json");
    assert_eq!(payload["dry_run"], Value::from(true));
    assert_eq!(payload["removed_job_ids"], serde_json::json!([]));
    assert_eq!(
        payload["deep"]["cache_dir"],
        Value::from(cache_dir.display().to_string())
    );
    assert_eq!(
        payload["deep"]["orphan_runtime_dirs"][0]["job_id"],
        Value::from("99999")
    );
    assert_eq!(
        payload["deep"]["orphan_runtime_dirs"][0]["selected"],
        Value::from(true)
    );
    assert!(
        payload["deep"]["orphan_runtime_dirs"][0]["bytes_reclaimed"]
            .as_u64()
            .unwrap_or(0)
            > 0
    );
    assert!(orphan_runtime.exists());

    let clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--all",
            "--deep",
            "--yes",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&clean);
    let payload: Value = serde_json::from_str(&stdout_text(&clean)).expect("clean deep json");
    assert_eq!(payload["dry_run"], Value::from(false));
    assert_eq!(
        payload["deep"]["orphan_runtime_dirs"][0]["job_id"],
        Value::from("99999")
    );
    assert!(!orphan_runtime.exists());
}

#[test]
fn clean_uses_recorded_submit_dir_for_runtime_cleanup() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_root = tmpdir.path().join("repo");
    let submit_root = tmpdir.path().join("submit-dir");
    fs::create_dir_all(&compose_root).expect("compose root");
    fs::create_dir_all(&submit_root).expect("submit root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(&compose_root, &cache_dir);
    let sbatch = write_fake_sbatch(&submit_root);

    let submit = run_cli(
        &submit_root,
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let record = load_submission_record(&compose, Some("12345")).expect("record");
    replace_submission_record_for_test(record, |record| record.submitted_at = 1);

    let submit_runtime_dir = submit_root.join(".hpc-compose/12345");
    fs::create_dir_all(submit_runtime_dir.join("logs")).expect("runtime dir");
    fs::write(submit_runtime_dir.join("logs/app.log"), "hello\n").expect("runtime log");

    let clean = run_cli(
        &compose_root,
        &[
            "clean",
            "--age",
            "0",
            "--yes",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&clean);
    let payload: Value = serde_json::from_str(&stdout_text(&clean)).expect("clean json");
    assert_eq!(payload["removed_job_ids"], serde_json::json!(["12345"]));
    assert!(!submit_runtime_dir.exists());
    assert!(!compose_root.join(".hpc-compose/jobs/12345.json").exists());
    assert!(!compose_root.join(".hpc-compose/latest.json").exists());
}

#[test]
fn clean_repairs_latest_pointer_and_removes_it_when_no_jobs_remain() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("unix time")
        .as_secs();

    let mut old_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-old.sbatch"),
        &plan,
        "11111",
    )
    .expect("old record");
    old_record.submitted_at = now.saturating_sub(10 * 86_400);
    write_submission_record(&old_record).expect("write old");

    let mut new_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-new.sbatch"),
        &plan,
        "22222",
    )
    .expect("new record");
    new_record.submitted_at = now.saturating_sub(1);
    write_submission_record(&new_record).expect("write new");

    fs::write(
        latest_record_path_for(&compose),
        serde_json::to_vec_pretty(&old_record).expect("stale latest"),
    )
    .expect("overwrite latest");

    let first_clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "7",
            "--yes",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&first_clean);
    let first_payload: Value =
        serde_json::from_str(&stdout_text(&first_clean)).expect("first clean json");
    assert_eq!(
        first_payload["removed_job_ids"],
        serde_json::json!(["11111"])
    );
    assert_eq!(first_payload["latest_job_id_before"], Value::from("22222"));
    assert_eq!(
        first_payload["latest_pointer_job_id_before"],
        Value::from("11111")
    );
    assert_eq!(first_payload["latest_job_id_after"], Value::from("22222"));
    let latest_after_first: Value = serde_json::from_str(
        &fs::read_to_string(latest_record_path_for(&compose)).expect("latest after first"),
    )
    .expect("latest json");
    assert_eq!(latest_after_first["job_id"], Value::from("22222"));

    let second_clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "0",
            "--yes",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&second_clean);
    let second_payload: Value =
        serde_json::from_str(&stdout_text(&second_clean)).expect("second clean json");
    assert_eq!(
        second_payload["removed_job_ids"],
        serde_json::json!(["22222"])
    );
    assert_eq!(second_payload["latest_job_id_after"], Value::Null);
    assert!(!latest_record_path_for(&compose).exists());
}

#[test]
fn clean_reports_missing_latest_pointer_separately_from_effective_latest() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("unix time")
        .as_secs();

    let mut old_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-old.sbatch"),
        &plan,
        "11111",
    )
    .expect("old record");
    old_record.submitted_at = now.saturating_sub(10 * 86_400);
    write_submission_record(&old_record).expect("write old");

    let mut new_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-new.sbatch"),
        &plan,
        "22222",
    )
    .expect("new record");
    new_record.submitted_at = now.saturating_sub(1);
    write_submission_record(&new_record).expect("write new");

    let mut missing_pointer = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-missing.sbatch"),
        &plan,
        "99999",
    )
    .expect("missing pointer record");
    missing_pointer.submitted_at = old_record.submitted_at;
    fs::write(
        latest_record_path_for(&compose),
        serde_json::to_vec_pretty(&missing_pointer).expect("missing latest"),
    )
    .expect("overwrite latest");

    let clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "7",
            "--yes",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&clean);
    let payload: Value = serde_json::from_str(&stdout_text(&clean)).expect("clean json");
    assert_eq!(payload["removed_job_ids"], serde_json::json!(["11111"]));
    assert_eq!(payload["latest_job_id_before"], Value::from("22222"));
    assert_eq!(
        payload["latest_pointer_job_id_before"],
        Value::from("99999")
    );
    assert_eq!(payload["latest_job_id_after"], Value::from("22222"));

    let latest_after: Value = serde_json::from_str(
        &fs::read_to_string(latest_record_path_for(&compose)).expect("latest after"),
    )
    .expect("latest json");
    assert_eq!(latest_after["job_id"], Value::from("22222"));
}

#[test]
fn clean_requires_strategy_flag() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("write");

    let output = run_cli(
        tmpdir.path(),
        &["clean", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&output);
    let err = stderr_text(&output);
    assert!(
        err.contains("--age") || err.contains("--all"),
        "error should mention required flags: {err}"
    );
}

#[test]
fn run_image_mode_rejects_empty_image_before_any_backend() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script_out = tmpdir.path().join("ephemeral.sbatch");
    let missing_bin = tmpdir.path().join("does-not-exist-bin");
    let output = run_cli(
        tmpdir.path(),
        &[
            "run",
            "--image",
            "",
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            missing_bin.to_str().expect("path"),
            "--srun-bin",
            missing_bin.to_str().expect("path"),
            "--script-out",
            script_out.to_str().expect("path"),
            "--",
            "/bin/true",
        ],
    );
    assert_failure(&output);
    assert!(
        stderr_text(&output).contains("run --image requires a non-empty image"),
        "stderr:\n{}",
        stderr_text(&output)
    );
    assert!(!script_out.exists());
}

#[test]
fn run_service_mode_rejects_unknown_service_naming_it() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: run-unknown
slurm:
  cache_dir: {}
services:
  app:
    image: {}
    command: ["echo", "base"]
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let missing_bin = tmpdir.path().join("does-not-exist-bin");
    let output = run_cli(
        tmpdir.path(),
        &[
            "run",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            missing_bin.to_str().expect("path"),
            "--srun-bin",
            missing_bin.to_str().expect("path"),
            "nope",
            "--",
            "/bin/true",
        ],
    );
    assert_failure(&output);
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("service 'nope' not found in") && stderr.contains("(available: app)"),
        "stderr:\n{stderr}"
    );
}

#[test]
fn shell_mode_rejects_empty_image_before_srun() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing_bin = tmpdir.path().join("does-not-exist-srun");
    let output = run_cli(
        tmpdir.path(),
        &[
            "shell",
            "--image",
            "",
            "--srun-bin",
            missing_bin.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    assert!(
        stderr_text(&output).contains("shell --image requires a non-empty image"),
        "stderr:\n{}",
        stderr_text(&output)
    );
}

#[test]
fn recovery_hints_preserve_selected_job_and_quoted_context() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let project = tmpdir.path().join("study's files");
    fs::create_dir(&project).expect("project");
    let cache = safe_cache_dir();
    let compose = write_prepare_compose(&project, cache.path());
    let plan = runtime_plan(&compose);
    for job_id in ["12345", "12346"] {
        let record = build_submission_record(
            &compose,
            &project,
            &project.join("job.sbatch"),
            &plan,
            job_id,
        )
        .expect("record");
        write_submission_record(&record).expect("write record");
        let log = &record.service_logs["app"];
        fs::create_dir_all(log.parent().expect("log parent")).expect("log dir");
        fs::write(log, format!("selected run {job_id}\n")).expect("log");
    }
    let settings = tmpdir.path().join("site's settings.toml");
    fs::write(&settings, "version = 1\n[profiles.research]\n").expect("settings");
    let missing = tmpdir.path().join("missing-scheduler");
    let result = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "12345",
            "--settings-file",
            settings.to_str().expect("settings"),
            "--profile",
            "research",
            "--squeue-bin",
            missing.to_str().expect("missing"),
            "--sacct-bin",
            missing.to_str().expect("missing"),
        ],
    );
    assert_success(&result);
    let stdout = stdout_text(&result);
    let hints = stdout.split("Next:\n").nth(1).expect("next commands");
    let hints = hints.lines().map(str::trim).collect::<Vec<_>>();
    for hint in &hints {
        assert!(hint.contains("--job-id 12345"), "{hint}");
        assert!(hint.contains("--settings-file "), "{hint}");
        assert!(hint.contains("--profile 'research'"), "{hint}");
        assert!(hint.contains("study'\\''s files"), "{hint}");
    }
    assert!(
        hints
            .iter()
            .all(|hint| !hint.starts_with("hpc-compose artifacts")
                && !hint.starts_with("hpc-compose pull"))
    );
    assert!(
        hints
            .iter()
            .any(|hint| hint.starts_with("hpc-compose cancel "))
    );
    assert!(
        hints
            .iter()
            .all(|hint| !hint.starts_with("hpc-compose down "))
    );
    // Execute the supplied read command through a shell, omitting follow so the
    // regression completes. This checks argument boundaries and old-job lookup.
    let log_hint = hints
        .iter()
        .find(|hint| hint.starts_with("hpc-compose logs "))
        .expect("logs hint");
    let args = log_hint
        .strip_prefix("hpc-compose")
        .expect("prefix")
        .strip_suffix(" --follow")
        .expect("follow");
    let binary = bin_path().display().to_string().replace('\'', "'\\''");
    let logs = Command::new("/bin/sh")
        .args(["-c", &format!("exec '{binary}'{args}")])
        .current_dir(tmpdir.path())
        .stdin(Stdio::null())
        .output()
        .expect("run suggested logs");
    assert_success(&logs);
    assert!(stdout_text(&logs).contains("selected run 12345"));
    assert!(!stdout_text(&logs).contains("selected run 12346"));
}

#[test]
fn debug_guidance_distinguishes_unavailable_and_terminal_runs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache.path());
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    let missing = tmpdir.path().join("missing-scheduler");
    let completed = tmpdir.path().join("sacct-completed");
    write_script(
        &completed,
        "#!/bin/sh\nprintf 'COMPLETED|N/A|N/A|None\\n'\n",
    );
    let failed = tmpdir.path().join("sacct-failed");
    write_script(
        &failed,
        "#!/bin/sh\nprintf 'FAILED|N/A|N/A|NonZeroExitCode\\n'\n",
    );
    for (sacct, expected_command, expected_note) in [
        (
            &missing,
            "hpc-compose status ",
            "Scheduler state is unavailable",
        ),
        (
            &completed,
            "hpc-compose logs ",
            "no artifact export directory was configured",
        ),
        (
            &failed,
            "hpc-compose debug ",
            "Likely cause: the job failed before any service reported an exit code.",
        ),
    ] {
        let result = run_cli(
            tmpdir.path(),
            &[
                "debug",
                "-f",
                compose.to_str().expect("compose"),
                "--job-id",
                "12345",
                "--service",
                "app",
                "--squeue-bin",
                missing.to_str().expect("missing"),
                "--sacct-bin",
                sacct.to_str().expect("sacct"),
                "--format",
                "json",
            ],
        );
        assert_success(&result);
        assert!(result.stderr.is_empty(), "{}", stderr_text(&result));
        let report: Value = serde_json::from_slice(&result.stdout).expect("single JSON object");
        assert_eq!(report["schema_version"], 1);
        let next = report["summary"]["next_command"]
            .as_str()
            .expect("next command");
        assert!(next.starts_with(expected_command), "{next}");
        assert!(next.contains("--job-id 12345"), "{next}");
        if sacct != &missing {
            assert!(next.contains("--service app"), "{next}");
        }
        let recommendation = report["recommendation"].as_str().expect("recommendation");
        assert!(recommendation.contains(expected_note), "{recommendation}");
        assert!(!recommendation.contains("still active"), "{recommendation}");
    }
}

#[test]
fn cancel_keeps_tracked_metadata_and_logs_while_down_removes_them() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let record_path = tmpdir.path().join(".hpc-compose/jobs/12345.json");
    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    let service_log = log_dir.join(log_file_name_for_service("app"));
    fs::write(&service_log, "hello from app\n").expect("service log");

    // An explicit, tracked --job-id is clear intent: no prompt, and the job is
    // only stopped — metadata and logs stay for follow-up inspection.
    let cancel = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel);
    let stdout = stdout_text(&cancel);
    assert!(stdout.contains("cancelled job: 12345"), "{stdout}");
    assert!(
        stdout.contains("tracked metadata and logs were kept"),
        "{stdout}"
    );
    assert!(!stdout.contains("removed tracked metadata"), "{stdout}");
    assert_eq!(
        fs::read_to_string(&scancel_log)
            .expect("scancel log")
            .trim(),
        "12345"
    );
    assert!(record_path.exists(), "cancel must keep the tracked record");
    assert!(service_log.exists(), "cancel must keep service logs");

    let logs = run_cli(
        tmpdir.path(),
        &[
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
        ],
    );
    assert_success(&logs);
    assert!(stdout_text(&logs).contains("hello from app"));

    let cancel_json = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--scancel-bin",
            scancel.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&cancel_json);
    let payload: Value = serde_json::from_str(&stdout_text(&cancel_json)).expect("cancel json");
    assert_eq!(payload["tracking_removed"], Value::from(false));
    assert!(record_path.exists());

    // `down` is the destructive teardown: it requires explicit `--yes` in
    // non-interactive shells and removes tracked metadata and logs.
    let down = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&down);
    assert!(stdout_text(&down).contains("removed tracked metadata"));
    assert!(!record_path.exists(), "down must remove the tracked record");
    assert!(
        !tmpdir.path().join(".hpc-compose/12345").exists(),
        "down must remove the runtime root and logs"
    );
    let logs_after = run_cli(
        tmpdir.path(),
        &[
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
        ],
    );
    assert_failure(&logs_after);
}

#[test]
fn cancel_untracked_job_id_requires_yes_without_a_terminal() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);
    for command in ["cancel", "down"] {
        let output = run_cli(
            tmpdir.path(),
            &[
                command,
                "-f",
                compose.to_str().expect("path"),
                "--job-id",
                "424242",
                "--scancel-bin",
                scancel.to_str().expect("path"),
            ],
        );
        assert_eq!(output.status.code(), Some(2), "{command}");
        let stderr = stderr_text(&output);
        // The diagnostic renderer may wrap long lines; compare on words.
        let words = stderr
            .replace('│', " ")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(words.contains("requires --yes"), "{command}: {stderr}");
        assert!(
            words.contains("untracked job 424242"),
            "{command}: {stderr}"
        );
        assert!(
            words.contains("tracked metadata: not found"),
            "{command} preview should explain why it prompts: {stderr}"
        );
        assert!(stdout_text(&output).is_empty(), "{command}");
    }
    assert!(
        !scancel_log.exists(),
        "an unconfirmed untracked job id must never reach scancel"
    );
}

#[test]
fn down_tracked_job_id_requires_yes_without_terminal_and_preserves_logs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    let record_path = tmpdir.path().join(".hpc-compose/jobs/12345.json");
    let log_path = record.service_logs.get("app").expect("app log").clone();
    fs::create_dir_all(log_path.parent().expect("log dir")).expect("create log dir");
    fs::write(&log_path, "important training output\n").expect("write log");

    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let output = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_eq!(
        output.status.code(),
        Some(2),
        "down --job-id without --yes in non-TTY must exit 2:\nstdout:\n{}\nstderr:\n{}",
        stdout_text(&output),
        stderr_text(&output)
    );
    let stderr = stderr_text(&output);
    let words = stderr
        .replace('│', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    assert!(words.contains("requires --yes"), "{stderr}");
    assert!(
        words.contains("12345")
            && words.contains("will delete: runtime root and logs")
            && words.contains("will delete: tracked metadata"),
        "down must print deletion preview before failing:\n{stderr}"
    );
    assert!(
        !scancel_log.exists(),
        "unconfirmed down must not invoke scancel"
    );
    assert!(
        record_path.is_file(),
        "unconfirmed down must preserve tracked record"
    );
    assert!(
        log_path.is_file(),
        "unconfirmed down must preserve runtime logs"
    );
}

#[test]
fn down_already_finished_job_prints_already_finished_and_skips_scancel() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let plan = runtime_plan(&compose);

    // Case 1: local backend state.json already marks the job COMPLETED.
    // (For Slurm jobs, local state.json alone is never trusted to skip scancel
    // because a requeued job may still hold a terminal state.json from an
    // earlier attempt; see Case 3 below.)
    let mut record_local_state = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job-1.sbatch"),
        &plan,
        "12345",
    )
    .expect("record 1");
    record_local_state.backend = SubmissionBackend::Local;
    write_submission_record(&record_local_state).expect("write record 1");
    let state_path = state_path_for_record(&record_local_state);
    fs::create_dir_all(state_path.parent().expect("state parent")).expect("state dir");
    fs::write(&state_path, r#"{"job_status":"COMPLETED"}"#).expect("write state");

    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let down_state = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&down_state);
    let stdout = stdout_text(&down_state);
    assert!(
        stdout.contains("job 12345 already finished; nothing to cancel"),
        "{stdout}"
    );
    assert!(
        !stdout.contains("cancelled job:"),
        "must not say cancelled job for already-finished job:\n{stdout}"
    );
    assert!(
        !scancel_log.exists(),
        "down on an already-finished job must NOT invoke scancel"
    );
    assert!(
        !tmpdir.path().join(".hpc-compose/jobs/12345.json").exists(),
        "down must still remove tracked metadata"
    );

    // Case 2: no state.json, but scheduler accounting (sacct) reports COMPLETED.
    let record_sacct = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job-2.sbatch"),
        &plan,
        "12346",
    )
    .expect("record 2");
    write_submission_record(&record_sacct).expect("write record 2");
    let bin_dir = tmpdir.path().join("fake-slurm-bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    let squeue_state = tmpdir.path().join("squeue.empty");
    let sacct_state = tmpdir.path().join("sacct.completed");
    fs::write(&squeue_state, "").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED").expect("sacct state");
    write_fake_squeue(&bin_dir, &squeue_state);
    write_fake_sacct(&bin_dir, &sacct_state);
    let path_env = format!(
        "{}:{}",
        bin_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );

    let down_sacct = run_cli_with_env(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12346",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
        &[("PATH", path_env.as_str())],
    );
    assert_success(&down_sacct);
    let stdout2 = stdout_text(&down_sacct);
    assert!(
        stdout2.contains("job 12346 already finished; nothing to cancel"),
        "{stdout2}"
    );
    assert!(!stdout2.contains("cancelled job:"), "{stdout2}");
    assert!(
        !scancel_log.exists(),
        "down on a scheduler-terminal job must NOT invoke scancel"
    );

    // Case 3: Slurm job whose local state.json shows COMPLETED from a prior
    // attempt while Slurm (squeue) reports PENDING (requeued) MUST still run scancel.
    let record_requeued = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job-3.sbatch"),
        &plan,
        "12347",
    )
    .expect("record 3");
    write_submission_record(&record_requeued).expect("write record 3");
    let state3_path = state_path_for_record(&record_requeued);
    fs::create_dir_all(state3_path.parent().expect("state3 parent")).expect("state3 dir");
    fs::write(&state3_path, r#"{"job_status":"COMPLETED"}"#).expect("write stale state3");
    let bin_dir3 = tmpdir.path().join("fake-slurm-bin-requeued");
    fs::create_dir_all(&bin_dir3).expect("bin dir 3");
    let squeue3_state = tmpdir.path().join("squeue.pending");
    let sacct3_state = tmpdir.path().join("sacct.empty");
    fs::write(&squeue3_state, "STATE=PENDING\nREASON=Priority\n").expect("squeue3 state");
    fs::write(&sacct3_state, "NONE\n").expect("sacct3 state");
    write_fake_squeue(&bin_dir3, &squeue3_state);
    write_fake_sacct(&bin_dir3, &sacct3_state);
    let path_env3 = format!(
        "{}:{}",
        bin_dir3.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let down_requeued = run_cli_with_env(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12347",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
        &[("PATH", path_env3.as_str())],
    );
    assert_success(&down_requeued);
    assert!(
        scancel_log.exists(),
        "down on a Slurm job with stale terminal state.json but live PENDING status must invoke scancel"
    );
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
fn stats_summary_diff_jobs_csv_and_archive_root_replay() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let archive_root = tmpdir.path().join("moved-archive");
    let meta_dir = archive_root.join(".hpc-compose");
    let jobs_dir = meta_dir.join("jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");

    let write_archived_run = |job_id: &str,
                              submitted_at: u64,
                              started_at: u64,
                              ready_at: u64,
                              finished_at: u64,
                              gpu_util: &str,
                              gpu_mem: &str,
                              resumed_broken_symlink: bool| {
        let orig_root = format!("/old-cluster/scratch/proj/.hpc-compose/{job_id}");
        let record_json = serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": job_id,
            "submitted_at": submitted_at,
            "compose_file": "/old-cluster/scratch/proj/compose.yaml",
            "submit_dir": "/old-cluster/scratch/proj",
            "script_path": "/old-cluster/scratch/proj/hpc-compose.sbatch",
            "cache_dir": "/old-cluster/scratch/cache",
            "runtime_root": null,
            "batch_log": format!("/old-cluster/scratch/proj/.hpc-compose/logs/hpc-compose-{job_id}.out"),
            "batch_log_managed": false,
            "service_logs": {
                "server": format!("{orig_root}/logs/server.log")
            },
            "config_snapshot_yaml": format!("name: bench\nslurm:\n  gpus: 1\nservices:\n  server:\n    image: vllm/vllm-openai@sha256:aaaa\n    environment:\n      TAG: run-{job_id}\n"),
        });
        fs::write(
            jobs_dir.join(format!("{job_id}.json")),
            serde_json::to_string_pretty(&record_json).expect("record json"),
        )
        .expect("write record");

        let job_dir = meta_dir.join(job_id);
        let data_root = if resumed_broken_symlink {
            let attempt_dir = job_dir.join("attempts/2");
            fs::create_dir_all(&attempt_dir).expect("attempt dir");
            #[cfg(unix)]
            {
                use std::os::unix::fs::symlink;
                let _ = symlink(
                    "/old-cluster/nonexistent/attempts/2/state.json",
                    job_dir.join("state.json"),
                );
                let _ = symlink(
                    "/old-cluster/nonexistent/attempts/2/host.json",
                    job_dir.join("host.json"),
                );
                let _ = symlink(
                    "/old-cluster/nonexistent/attempts/2/metrics",
                    job_dir.join("metrics"),
                );
                let _ = symlink(
                    "/old-cluster/nonexistent/attempts/2/logs",
                    job_dir.join("logs"),
                );
            }
            attempt_dir
        } else {
            fs::create_dir_all(&job_dir).expect("job dir");
            job_dir
        };

        let logs_dir = data_root.join("logs");
        let metrics_dir = data_root.join("metrics");
        fs::create_dir_all(&logs_dir).expect("logs dir");
        fs::create_dir_all(&metrics_dir).expect("metrics dir");
        fs::write(
            logs_dir.join("server.log"),
            format!("server ready for {job_id}\n"),
        )
        .expect("write server.log");

        fs::write(
            data_root.join("state.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "job_id": job_id,
                "job_status": "COMPLETED",
                "job_exit_code": 0,
                "attempt": if resumed_broken_symlink { 2 } else { 1 },
                "services": [{
                    "service_name": "server",
                    "step_name": "hpc-compose:server",
                    "healthy": true,
                    "completed_successfully": true,
                    "readiness_configured": true,
                    "last_exit_code": 0,
                    "started_at": started_at,
                    "ready_at": ready_at,
                    "finished_at": finished_at,
                    "stop_reason": "completed_trigger"
                }]
            }))
            .expect("state json"),
        )
        .expect("write state");

        fs::write(
            data_root.join("host.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema_version": 1,
                "captured_at_unix": started_at,
                "nodelist": "gpu-node01",
                "node_count": 1,
                "primary_node": "gpu-node01",
                "kernel": "6.8.0-generic",
                "arch": "x86_64",
                "slurm_version": "slurm 24.05.3",
                "runtime_backend": "pyxis",
                "gpus": [{"name": "NVIDIA H100 80GB HBM3", "driver_version": "550.90.07", "memory_total_mib": 81559}]
            }))
            .expect("host json"),
        )
        .expect("write host.json");

        fs::write(
            metrics_dir.join("meta.json"),
            r#"{"sampler_pid": 1, "interval_seconds": 5, "collectors": [{"name":"gpu","enabled":true,"available":true,"last_sampled_at":"2026-12-07T10:00:25Z","coverage":{"scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false,"degraded_ticks":0}}]}"#,
        )
        .expect("write meta.json");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            format!(
                concat!(
                    "{{\"sampled_at\":\"2026-12-07T10:00:15Z\",\"node\":\"gpu-node01\",\"index\":\"0\",\"utilization_gpu\":\"{u}\",\"memory_used_mib\":\"{m}\",\"memory_total_mib\":\"81559\"}}\n",
                    "{{\"sampled_at\":\"2026-12-07T10:00:20Z\",\"node\":\"gpu-node01\",\"index\":\"0\",\"utilization_gpu\":\"{u}\",\"memory_used_mib\":\"{m}\",\"memory_total_mib\":\"81559\"}}\n",
                    "{{\"sampled_at\":\"2026-12-07T10:00:25Z\",\"node\":\"gpu-node01\",\"index\":\"0\",\"utilization_gpu\":\"{u}\",\"memory_used_mib\":\"{m}\",\"memory_total_mib\":\"81559\"}}\n"
                ),
                u = gpu_util,
                m = gpu_mem
            ),
        )
        .expect("write gpu.jsonl");
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            format!(
                concat!(
                    "{{\"ts\":{t1},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
                    "{{\"ts\":{t2},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
                    "{{\"ts\":{t3},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n"
                ),
                t1 = 1_796_637_615u64,
                t2 = 1_796_637_620u64,
                t3 = 1_796_637_625u64,
            ),
        )
        .expect("write coverage.jsonl");
    };

    // Timestamps aligned with 2026-12-07T10:00:15Z = 1796637615
    write_archived_run(
        "101",
        1_796_637_600,
        1_796_637_610,
        1_796_637_615,
        1_796_637_630,
        "80",
        "40000",
        false,
    );
    write_archived_run(
        "102",
        1_796_637_600,
        1_796_637_612,
        1_796_637_620,
        1_796_637_642,
        "40",
        "60000",
        true,
    );

    // Run from a totally unrelated empty CWD with --offline and nonexistent Slurm binaries.
    let unrelated_cwd = tmpdir.path().join("unrelated-cwd");
    fs::create_dir_all(&unrelated_cwd).expect("cwd");
    let archive_arg = archive_root.to_str().expect("archive path");
    let missing_bin = tmpdir.path().join("definitely-missing-slurm-bin");
    let missing_arg = missing_bin.to_str().expect("missing bin");

    // 1. status --archive-root --offline
    let status_out = run_cli(
        &unrelated_cwd,
        &[
            "--offline",
            "status",
            "--archive-root",
            archive_arg,
            "--job-id",
            "102",
            "--squeue-bin",
            missing_arg,
            "--sacct-bin",
            missing_arg,
            "--format",
            "json",
        ],
    );
    assert_success(&status_out);
    let status_json: Value = serde_json::from_str(&stdout_text(&status_out)).expect("status json");
    assert_eq!(status_json["scheduler"]["state"], "COMPLETED");
    assert_eq!(status_json["attempt"], 2);
    assert_eq!(status_json["services"][0]["ready_at"], 1_796_637_620);

    // 2. ps --archive-root --offline
    let ps_out = run_cli(
        &unrelated_cwd,
        &[
            "--offline",
            "ps",
            "--archive-root",
            archive_arg,
            "--job-id",
            "102",
            "--squeue-bin",
            missing_arg,
            "--sacct-bin",
            missing_arg,
            "--format",
            "json",
        ],
    );
    assert_success(&ps_out);
    let ps_json: Value = serde_json::from_str(&stdout_text(&ps_out)).expect("ps json");
    assert_eq!(ps_json["services"][0]["stop_reason"], "completed_trigger");

    // 3. stats --summary --archive-root --offline (both JSON and text)
    let stats_out = run_cli(
        &unrelated_cwd,
        &[
            "--offline",
            "stats",
            "--summary",
            "--archive-root",
            archive_arg,
            "--job-id",
            "101",
            "--squeue-bin",
            missing_arg,
            "--sacct-bin",
            missing_arg,
            "--sstat-bin",
            missing_arg,
            "--format",
            "json",
        ],
    );
    assert_success(&stats_out);
    let stats_json: Value = serde_json::from_str(&stdout_text(&stats_out)).expect("stats json");
    assert_eq!(
        stats_json["host_facts"]["gpus"][0]["name"],
        "NVIDIA H100 80GB HBM3"
    );
    assert_eq!(stats_json["summary"]["queue_wait_seconds"], 10);
    assert_eq!(stats_json["summary"]["time_to_ready_seconds"], 5);
    assert_eq!(stats_json["summary"]["wall_seconds"], 20);
    assert_eq!(stats_json["summary"]["peak_gpu_memory_mib"], 40000);
    assert_eq!(stats_json["summary"]["gpu_util_pct"]["mean"], 80.0);

    let stats_text = run_cli(
        &unrelated_cwd,
        &[
            "--offline",
            "-v",
            "stats",
            "--summary",
            "--archive-root",
            archive_arg,
            "--job-id",
            "101",
            "--squeue-bin",
            missing_arg,
            "--sacct-bin",
            missing_arg,
            "--sstat-bin",
            missing_arg,
        ],
    );
    assert_success(&stats_text);
    let text = stdout_text(&stats_text);
    assert!(text.contains("Host facts:"), "{text}");
    assert!(text.contains("Summary:"), "{text}");
    assert!(text.contains("NVIDIA H100 80GB HBM3"), "{text}");

    // 4. logs --archive-root (including broken-symlink attempt fallback on job 102)
    let logs_out = run_cli(
        &unrelated_cwd,
        &[
            "--offline",
            "logs",
            "--archive-root",
            archive_arg,
            "--job-id",
            "102",
        ],
    );
    assert_success(&logs_out);
    assert!(stdout_text(&logs_out).contains("server ready for 102"));

    // 5. diff --jobs 101,102 --archive-root --format csv emits measured metrics rows
    let diff_csv = run_cli(
        &unrelated_cwd,
        &[
            "--offline",
            "diff",
            "--jobs",
            "101,102",
            "--archive-root",
            archive_arg,
            "--squeue-bin",
            missing_arg,
            "--sacct-bin",
            missing_arg,
            "--format",
            "csv",
        ],
    );
    assert_success(&diff_csv);
    let csv = stdout_text(&diff_csv);
    assert!(
        csv.contains("\"metrics\",\"queue_wait_s\",\"10\",\"12\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"time_to_ready_s\",\"5\",\"8\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"wall_s\",\"20\",\"30\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"gpu_util_mean_pct\",\"80.00\",\"40.00\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"gpu_mem_peak_mib\",\"40000\",\"60000\""),
        "{csv}"
    );

    // 6. Path traversal rejection on --job-id with --archive-root
    let traversal = run_cli(
        &unrelated_cwd,
        &[
            "status",
            "--archive-root",
            archive_arg,
            "--job-id",
            "../outside",
        ],
    );
    assert_failure(&traversal);

    // 7. Mutating commands MUST reject --archive-root
    for subcmd in ["clean", "down", "cancel"] {
        let mutating = run_cli(&unrelated_cwd, &[subcmd, "--archive-root", archive_arg]);
        assert_failure(&mutating);
    }
}

#[test]
fn down_graceful_and_cancel_graceful_collect_artifacts_without_scancel() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let bin_dir = root.join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    write_script(
        &bin_dir.join("srun"),
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    );

    let ready_marker = root.join("service.ready");
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            r#"
name: graceful-demo
runtime:
  backend: host
slurm:
  cache_dir: {cache}
  teardown_grace: 2
  artifacts:
    collect: on_success
    export_dir: results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/result.txt
services:
  worker:
    command: ["bash", "-lc", "echo graceful-payload > \"$$HPC_COMPOSE_JOB_DIR/result.txt\"; touch '{ready}'; trap 'exit 0' TERM; while true; do sleep 0.05; done"]
"#,
            cache = cache_dir.display(),
            ready = ready_marker.display(),
        ),
    );

    // Render script and spawn it as a simulated live Slurm job 66101.
    let script_path = root.join("graceful.sbatch");
    let render = run_cli(
        root,
        &[
            "render",
            "-f",
            compose.to_str().expect("path"),
            "-o",
            script_path.to_str().expect("path"),
        ],
    );
    assert_success(&render);

    let jobs_dir = root.join(".hpc-compose/jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    let record_json = serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "66101",
        "submitted_at": 1_765_000_000u64,
        "compose_file": compose.display().to_string(),
        "submit_dir": root.display().to_string(),
        "script_path": script_path.display().to_string(),
        "cache_dir": cache_dir.display().to_string(),
        "batch_log": root.join("slurm-66101.out").display().to_string(),
        "batch_log_managed": false,
        "service_logs": {
            "worker": root.join(".hpc-compose/66101/logs/worker.log").display().to_string()
        },
        "artifact_export_dir": "results/${SLURM_JOB_ID}",
    });
    let record_str = serde_json::to_string_pretty(&record_json).expect("record");
    fs::write(jobs_dir.join("66101.json"), &record_str).expect("write job record");
    fs::write(root.join(".hpc-compose/latest.json"), &record_str).expect("write latest");

    let mut child = std::process::Command::new("/usr/bin/env")
        .arg("bash")
        .arg(&script_path)
        .current_dir(root)
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin_dir.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .env("SLURM_JOB_ID", "66101")
        .env("SLURM_JOB_NODELIST", "node01")
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .spawn()
        .expect("spawn job script");

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !ready_marker.exists() {
        assert!(std::time::Instant::now() < deadline, "worker never started");
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    // Fake scancel that MUST NOT be invoked during graceful down.
    let scancel_log = root.join("scancel.log");
    let scancel = write_fake_scancel(root, &scancel_log, false);

    let down = run_cli_with_env(
        root,
        &[
            "down",
            "--graceful",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "66101",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
        &[("HPC_COMPOSE_GRACEFUL_TIMEOUT_SECONDS", "10")],
    );
    assert_success(&down);

    let child_status = child.wait().expect("wait child");
    assert!(
        child_status.success(),
        "child should exit 0 via graceful stop"
    );
    assert!(
        !scancel_log.exists(),
        "down --graceful must NOT call scancel when supervisor stops cleanly"
    );
    let exported = root.join("results/66101/result.txt");
    assert_eq!(
        fs::read_to_string(&exported)
            .expect("exported artifact")
            .trim(),
        "graceful-payload",
        "down --graceful must wait for collect_artifacts and auto-export before reaping"
    );
    assert!(
        !root.join(".hpc-compose/66101").exists(),
        "down --graceful should reap runtime root after auto-export"
    );

    // Also verify `cancel --graceful` triggers graceful stop without calling scancel
    // and keeps the runtime root intact for post-run inspection.
    let ready_marker_2 = root.join("service2.ready");
    let compose_2 = write_compose(
        root,
        "compose2.yaml",
        &format!(
            r#"
name: graceful-cancel-demo
runtime:
  backend: host
slurm:
  cache_dir: {cache}
  teardown_grace: 2
  artifacts:
    collect: on_success
    export_dir: results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/cancel-result.txt
services:
  worker:
    command: ["bash", "-lc", "echo cancel-payload > \"$$HPC_COMPOSE_JOB_DIR/cancel-result.txt\"; touch '{ready}'; trap 'exit 0' TERM; while true; do sleep 0.05; done"]
"#,
            cache = cache_dir.display(),
            ready = ready_marker_2.display(),
        ),
    );
    let script_path_2 = root.join("graceful-cancel.sbatch");
    let render_2 = run_cli(
        root,
        &[
            "render",
            "-f",
            compose_2.to_str().expect("path"),
            "-o",
            script_path_2.to_str().expect("path"),
        ],
    );
    assert_success(&render_2);
    let record_json_2 = serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "66102",
        "submitted_at": 1_765_000_010u64,
        "compose_file": compose_2.display().to_string(),
        "submit_dir": root.display().to_string(),
        "script_path": script_path_2.display().to_string(),
        "cache_dir": cache_dir.display().to_string(),
        "batch_log": root.join("slurm-66102.out").display().to_string(),
        "batch_log_managed": false,
        "service_logs": {
            "worker": root.join(".hpc-compose/66102/logs/worker.log").display().to_string()
        },
    });
    fs::write(
        jobs_dir.join("66102.json"),
        serde_json::to_string_pretty(&record_json_2).expect("record 2"),
    )
    .expect("write job record 2");
    let mut child_2 = std::process::Command::new("/usr/bin/env")
        .arg("bash")
        .arg(&script_path_2)
        .current_dir(root)
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin_dir.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .env("SLURM_JOB_ID", "66102")
        .env("SLURM_JOB_NODELIST", "node01")
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .spawn()
        .expect("spawn job script 2");
    let deadline_2 = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !ready_marker_2.exists() {
        assert!(
            std::time::Instant::now() < deadline_2,
            "worker 2 never started"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    let cancel = run_cli(
        root,
        &[
            "cancel",
            "--graceful",
            "-f",
            compose_2.to_str().expect("path"),
            "--job-id",
            "66102",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel);
    let child_2_status = child_2.wait().expect("wait child 2");
    assert!(
        child_2_status.success(),
        "cancel --graceful should let supervisor exit 0"
    );
    assert!(
        !scancel_log.exists(),
        "cancel --graceful must NOT call scancel"
    );
    assert!(
        root.join(".hpc-compose/66102/control/stopped").is_file(),
        "cancel --graceful must write control/stopped"
    );
    assert!(
        root.join(".hpc-compose/66102/artifacts/manifest.json")
            .is_file(),
        "cancel --graceful must collect artifacts before exiting"
    );
}

#[test]
fn up_submits_private_staged_script_immune_to_public_script_out_mutation_and_keeps_duplicate_hf_pins()
 {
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
            "slurm:\n  cache_dir: {}\n  stage_in:\n    - hf:\n        repo: org/model\n        kind: model\n        revision: v1.0.0\n      to: /models/a\n    - hf:\n        repo: org/model\n        kind: model\n        revision: v2.0.0\n      to: /models/b\nservices:\n  app:\n    image: {}\n    command: ['echo', 'ok']\n",
            cache_dir.display(),
            image.display()
        ),
    );
    let public_script = root.join("public.sbatch");
    let captured_submitted = root.join("submitted-script-copy.sbatch");

    // Fake sbatch intentionally overwrites the public `--script-out` path BEFORE
    // reading its script argument, proving `sbatch` received an isolated private copy
    // and that the archived `.sbatch` and `script_sha256` remain intact.
    let racing_sbatch = root.join("sbatch-race");
    write_script(
        &racing_sbatch,
        &format!(
            "#!/bin/sh\n\
             set -eu\n\
             echo 'TAMPERED_PUBLIC_SCRIPT' > \"{public}\"\n\
             for last; do :; done\n\
             cp \"$last\" \"{captured}\"\n\
             echo 'Submitted batch job 66301'\n",
            public = public_script.display(),
            captured = captured_submitted.display(),
        ),
    );

    let up = run_cli(
        root,
        &[
            "up",
            "-f",
            compose.to_str().expect("compose"),
            "--script-out",
            public_script.to_str().expect("script_out"),
            "--detach",
            "--no-preflight",
            "--skip-prepare",
            "--sbatch-bin",
            racing_sbatch.to_str().expect("sbatch"),
        ],
    );
    assert_success(&up);

    let submitted_bytes = fs::read(&captured_submitted).expect("captured submitted script");
    assert!(
        !String::from_utf8_lossy(&submitted_bytes).contains("TAMPERED_PUBLIC_SCRIPT"),
        "sbatch must receive an isolated private staged script, not mutable --script-out"
    );
    let archived_bytes =
        fs::read(root.join(".hpc-compose/jobs/66301.sbatch")).expect("archived sbatch");
    assert_eq!(
        archived_bytes, submitted_bytes,
        "archived .sbatch must exactly match the bytes submitted to sbatch"
    );

    let record_json: Value = serde_json::from_str(
        &fs::read_to_string(root.join(".hpc-compose/jobs/66301.json")).expect("record"),
    )
    .expect("parse record");
    let staged = record_json["provenance"]["staged_inputs"]
        .as_object()
        .expect("staged_inputs");
    assert_eq!(
        staged.len(),
        2,
        "duplicate hf.repo entries with distinct revisions/targets must both be preserved: {staged:?}"
    );
}

#[test]
fn smoke_test_submit_evaluates_leaf_service_readiness_after_exit() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let fake_bin = root.join("bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");

    let fake_srun = fake_bin.join("srun");
    write_script(
        &fake_srun,
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    );
    let fake_squeue = fake_bin.join("squeue");
    write_script(&fake_squeue, "#!/usr/bin/env bash\nexit 0\n");
    let fake_sacct = fake_bin.join("sacct");
    write_script(&fake_sacct, "#!/usr/bin/env bash\necho 'COMPLETED|0:0'\n");
    let fake_scontrol = fake_bin.join("scontrol");
    write_script(&fake_scontrol, "#!/usr/bin/env bash\nexit 0\n");
    let fake_scancel = fake_bin.join("scancel");
    write_script(&fake_scancel, "#!/usr/bin/env bash\nexit 0\n");

    let bash_bin = if Path::new("/opt/homebrew/bin/bash").is_file() {
        "/opt/homebrew/bin/bash"
    } else if Path::new("/usr/local/bin/bash").is_file() {
        "/usr/local/bin/bash"
    } else {
        "bash"
    };

    let make_sbatch = |name: &str, job_id: &str| {
        let path = fake_bin.join(name);
        write_script(
            &path,
            &format!(
                "#!/usr/bin/env bash\nset -euo pipefail\nscript=\"${{@: -1}}\"\nSLURM_JOB_ID={job_id} SLURM_SUBMIT_DIR=\"{root}\" HPC_COMPOSE_INTERNAL_POLL_SECONDS=0.1 PATH=\"{bin}:$PATH\" \"{bash}\" \"$script\" >/dev/null 2>&1 || true\necho 'Submitted batch job {job_id}'\n",
                job_id = job_id,
                root = root.display(),
                bin = fake_bin.display(),
                bash = bash_bin,
            ),
        );
        path
    };

    // 1. Leaf service prints READY before exiting 0 -> readiness passes and healthy=true is preserved after exit.
    let pass_compose = write_compose(
        root,
        "pass.yaml",
        r#"
runtime:
  backend: host
services:
  leaf:
    command: ["bash", "-lc", "echo READY; sleep 0.2"]
    readiness:
      type: log
      pattern: READY
      timeout: 5
"#,
    );
    let sbatch_pass = make_sbatch("sbatch-pass", "77101");
    let pass_out = run_cli(
        root,
        &[
            "test",
            "--submit",
            "--skip-prepare",
            "--no-preflight",
            "--timeout",
            "15s",
            "--format",
            "json",
            "-f",
            pass_compose.to_str().expect("pass compose"),
            "--sbatch-bin",
            sbatch_pass.to_str().expect("sbatch pass"),
            "--srun-bin",
            fake_srun.to_str().expect("srun"),
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
            "--scontrol-bin",
            fake_scontrol.to_str().expect("scontrol"),
            "--scancel-bin",
            fake_scancel.to_str().expect("scancel"),
        ],
    );
    assert_success(&pass_out);
    let pass_json: Value = serde_json::from_str(&stdout_text(&pass_out)).expect("pass json");
    assert_eq!(pass_json["ok"], true);
    assert_eq!(pass_json["services"][0]["ready"], true);
    assert_eq!(pass_json["services"][0]["completed_successfully"], true);

    let status_out = run_cli(
        root,
        &[
            "status",
            "--job-id",
            "77101",
            "--format",
            "json",
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
        ],
    );
    assert_success(&status_out);
    let status_json: Value = serde_json::from_str(&stdout_text(&status_out)).expect("status json");
    assert_eq!(status_json["services"][0]["healthy"], true);

    // 2. Leaf service exits 0 without printing READY -> smoke test must still flag unreadiness.
    let fail_compose = write_compose(
        root,
        "fail.yaml",
        r#"
runtime:
  backend: host
services:
  leaf:
    command: ["bash", "-lc", "echo NOT_MATCHING"]
    readiness:
      type: log
      pattern: READY
      timeout: 5
"#,
    );
    let sbatch_fail = make_sbatch("sbatch-fail", "77102");
    let fail_out = run_cli(
        root,
        &[
            "test",
            "--submit",
            "--skip-prepare",
            "--no-preflight",
            "--timeout",
            "15s",
            "--format",
            "json",
            "-f",
            fail_compose.to_str().expect("fail compose"),
            "--sbatch-bin",
            sbatch_fail.to_str().expect("sbatch fail"),
            "--srun-bin",
            fake_srun.to_str().expect("srun"),
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
            "--scontrol-bin",
            fake_scontrol.to_str().expect("scontrol"),
            "--scancel-bin",
            fake_scancel.to_str().expect("scancel"),
        ],
    );
    assert_failure(&fail_out);
    let fail_json: Value = serde_json::from_str(&stdout_text(&fail_out)).expect("fail json");
    assert_eq!(fail_json["ok"], false);
    assert_eq!(fail_json["services"][0]["ready"], false);
    assert!(
        fail_json["failure_reason"]
            .as_str()
            .unwrap_or_default()
            .contains("configured readiness did not pass"),
        "expected readiness failure reason, got: {fail_json}"
    );
}

#[test]
fn watch_archive_root_renders_offline_summary_without_scheduler() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let archive = root.join("bundle");
    let jobs_dir = archive.join(".hpc-compose/jobs");
    let runtime_dir = archive.join(".hpc-compose/88901");
    let logs_dir = runtime_dir.join("logs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::create_dir_all(&logs_dir).expect("logs dir");
    fs::write(logs_dir.join("app.log"), "archived output line\n").expect("app log");
    fs::write(
        runtime_dir.join("state.json"),
        r#"{
  "state_schema_version": 1,
  "backend": "slurm",
  "job_status": "COMPLETED",
  "lifecycle": "terminal",
  "services": [
    {
      "service_name": "app",
      "healthy": true,
      "completed_successfully": true,
      "readiness_configured": true,
      "last_exit_code": 0,
      "started_at": 1700000100,
      "ready_at": 1700000102,
      "finished_at": 1700000120
    }
  ]
}"#,
    )
    .expect("state.json");
    fs::write(
        jobs_dir.join("88901.json"),
        r#"{
  "schema_version": 3,
  "backend": "slurm",
  "kind": "main",
  "job_id": "88901",
  "submitted_at": 1700000090,
  "compose_file": "compose.yaml",
  "submit_dir": ".",
  "script_path": "hpc-compose.sbatch",
  "cache_dir": "cache",
  "batch_log": ".hpc-compose/logs/hpc-compose-88901.out",
  "service_logs": {
    "app": ".hpc-compose/88901/logs/app.log"
  }
}"#,
    )
    .expect("job record");

    let out = run_cli(
        root,
        &[
            "--offline",
            "watch",
            "--archive-root",
            archive.to_str().expect("archive"),
            "--job-id",
            "88901",
            "--watch-mode",
            "line",
            "--squeue-bin",
            "/nonexistent/squeue",
            "--sacct-bin",
            "/nonexistent/sacct",
        ],
    );
    assert_success(&out);
    let stdout = stdout_text(&out);
    assert!(stdout.contains("88901"), "{stdout}");
    assert!(stdout.contains("COMPLETED"), "{stdout}");
    assert!(stdout.contains("app"), "{stdout}");
}

#[test]
fn events_debug_archive_status_attention_and_jobs_list_with_status_work_end_to_end() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let archive = root.join("archive");
    let jobs_dir = archive.join(".hpc-compose/jobs");
    let job_dir = archive.join(".hpc-compose/88902");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::create_dir_all(job_dir.join("logs")).expect("logs dir");
    fs::write(job_dir.join("logs/app.log"), "hello app\n").expect("app log");
    fs::write(
        job_dir.join("state.json"),
        r#"{
  "state_schema_version": 1,
  "revision": 3,
  "updated_at_unix": 1700000120,
  "backend": "slurm",
  "job_status": "COMPLETED",
  "lifecycle": "terminal",
  "job_exit_code": 0,
  "job_started_at": 1700000100,
  "job_finished_at": 1700000120,
  "services": [
    {
      "service_name": "app",
      "log_path": ".hpc-compose/88902/logs/app.log",
      "launcher_pid": 0,
      "healthy": true,
      "completed_successfully": true,
      "readiness_configured": true,
      "last_exit_code": 0,
      "started_at": 1700000100,
      "ready_at": 1700000105,
      "finished_at": 1700000120
    }
  ]
}"#,
    )
    .expect("state.json");
    fs::write(
        job_dir.join("events.jsonl"),
        concat!(
            "{\"seq\":1,\"ts_unix\":1700000100,\"attempt\":0,\"kind\":\"job.started\",\"is_resume\":false}\n",
            "{\"seq\":2,\"ts_unix\":1700000101,\"attempt\":0,\"kind\":\"service.started\",\"service\":\"app\",\"log_offset\":0}\n",
            "{\"seq\":3,\"ts_unix\":1700000105,\"attempt\":0,\"kind\":\"service.ready\",\"service\":\"app\",\"log_offset\":10}\n",
            "{\"seq\":4,\"ts_unix\":1700000120,\"attempt\":0,\"kind\":\"job.finished\",\"job_status\":\"COMPLETED\",\"exit_code\":0}\n",
        ),
    )
    .expect("events.jsonl");
    fs::write(
        jobs_dir.join("88902.json"),
        r#"{
  "schema_version": 3,
  "backend": "slurm",
  "kind": "main",
  "job_id": "88902",
  "submitted_at": 1700000090,
  "compose_file": "compose.yaml",
  "submit_dir": ".",
  "script_path": "hpc-compose.sbatch",
  "cache_dir": "cache",
  "batch_log": ".hpc-compose/logs/hpc-compose-88902.out",
  "service_logs": {
    "app": ".hpc-compose/88902/logs/app.log"
  }
}"#,
    )
    .expect("record");

    // 1. Offline events --archive-root --since 1 --format json
    let events_out = run_cli(
        root,
        &[
            "--offline",
            "events",
            "--archive-root",
            archive.to_str().expect("archive"),
            "--job-id",
            "88902",
            "--since",
            "1",
            "--format",
            "json",
        ],
    );
    assert_success(&events_out);
    let ev_json: Value = serde_json::from_str(&stdout_text(&events_out)).expect("events json");
    assert_eq!(ev_json["schema_version"], 1);
    assert_eq!(ev_json["latest_seq"], 4);
    assert_eq!(ev_json["events"].as_array().map(Vec::len), Some(3));
    assert_eq!(ev_json["events"][1]["log_offset"], 10);

    // 2. Offline status --archive-root carries orthogonal attention & freshness + cursor
    let status_out = run_cli(
        root,
        &[
            "--offline",
            "status",
            "--archive-root",
            archive.to_str().expect("archive"),
            "--job-id",
            "88902",
            "--format",
            "json",
        ],
    );
    assert_success(&status_out);
    let st_json: Value = serde_json::from_str(&stdout_text(&status_out)).expect("status json");
    assert_eq!(st_json["attention"]["level"], "completed");
    assert_eq!(st_json["freshness"]["state"], "live");
    assert_eq!(st_json["freshness"]["cursor"]["seq"], 4);

    // 3. Offline debug --archive-root works without touching Slurm
    let debug_out = run_cli(
        root,
        &[
            "--offline",
            "debug",
            "--archive-root",
            archive.to_str().expect("archive"),
            "--job-id",
            "88902",
            "--format",
            "json",
        ],
    );
    assert_success(&debug_out);
    let dbg_json: Value = serde_json::from_str(&stdout_text(&debug_out)).expect("debug json");
    assert_eq!(dbg_json["tracked"], true);
    assert_eq!(dbg_json["job_id"], "88902");
    assert_eq!(dbg_json["status"]["attention"]["level"], "completed");

    // 4. Local jobs list --with-status batches scheduler probing and populates attention/freshness
    let proj = root.join("proj");
    let compose = proj.join("compose.yaml");
    fs::create_dir_all(&proj).expect("proj");
    fs::write(
        &compose,
        "services:\n  app:\n    image: alpine\n    command: echo hi\n",
    )
    .expect("compose");
    let squeue_state = root.join("squeue-list.state");
    let sacct_state = root.join("sacct-list.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);
    let proj_jobs_dir = proj.join(".hpc-compose/jobs");
    fs::create_dir_all(&proj_jobs_dir).expect("proj jobs");
    fs::write(
        proj_jobs_dir.join("77001.json"),
        serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "77001",
            "submitted_at": 1700000100,
            "compose_file": compose,
            "submit_dir": proj,
            "script_path": proj.join("run.sbatch"),
            "cache_dir": root.join("cache"),
            "batch_log": proj.join(".hpc-compose/logs/hpc-compose-77001.out"),
            "batch_log_managed": true,
            "service_logs": {
                "app": proj.join(".hpc-compose/77001/logs/app.log")
            }
        })
        .to_string(),
    )
    .expect("write 77001");
    let list_out = run_cli(
        &proj,
        &[
            "jobs",
            "list",
            "--with-status",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            sacct.to_str().expect("sacct"),
        ],
    );
    assert_success(&list_out);
    let list_json: Value = serde_json::from_str(&stdout_text(&list_out)).expect("list json");
    assert_eq!(list_json["jobs"][0]["job_id"], "77001");
    assert_eq!(list_json["jobs"][0]["scheduler_state"], "RUNNING");
    assert_eq!(list_json["jobs"][0]["attention"]["level"], "running");
    assert_eq!(list_json["jobs"][0]["freshness"]["state"], "live");

    // 5. cancel --graceful --timeout rejects invalid duration cleanly
    let bad_timeout = run_cli(
        &proj,
        &[
            "cancel",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "77001",
            "--graceful",
            "--timeout",
            "notaduration",
            "--yes",
        ],
    );
    assert_failure(&bad_timeout);
}

#[test]
fn jobs_list_with_status_carries_histories_findings_and_service_insight_for_running_jobs() {
    // 2026-12-01T10:00:00Z; sample `tick` is stamped 5 s × tick later.
    const BASE_UNIX: u64 = 1_796_119_200;
    let stamp = |tick: u64| {
        let offset = tick * 5;
        format!("2026-12-01T10:{:02}:{:02}Z", offset / 60, offset % 60)
    };

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let proj = root.join("proj");
    fs::create_dir_all(proj.join(".hpc-compose/jobs")).expect("jobs dir");
    let compose = write_compose(
        &proj,
        "compose.yaml",
        r#"
services:
  api:
    image: alpine
    command: sleep 600
    readiness: { type: tcp, port: 8000 }
  trainer:
    image: alpine
    command: sleep 600
    readiness: { type: log, pattern: "epoch 1" }
    depends_on: { api: { condition: service_healthy } }
  eval:
    image: alpine
    command: sleep 600
    depends_on: { trainer: { condition: service_healthy } }
"#,
    );
    let write_record = |job_id: &str, services: &[&str]| {
        let service_logs: BTreeMap<String, PathBuf> = services
            .iter()
            .map(|name| {
                (
                    name.to_string(),
                    proj.join(format!(".hpc-compose/{job_id}/logs/{name}.log")),
                )
            })
            .collect();
        fs::write(
            proj.join(format!(".hpc-compose/jobs/{job_id}.json")),
            serde_json::json!({
                "schema_version": 3,
                "backend": "slurm",
                "kind": "main",
                "job_id": job_id,
                "submitted_at": BASE_UNIX - 60,
                "compose_file": compose,
                "submit_dir": proj,
                "script_path": proj.join("run.sbatch"),
                "cache_dir": root.join("cache"),
                "batch_log": proj.join(format!(".hpc-compose/logs/hpc-compose-{job_id}.out")),
                "batch_log_managed": true,
                "service_logs": service_logs,
            })
            .to_string(),
        )
        .expect("write record");
    };

    // Job 77002: two GPUs on one node, sampled every 5 s for 200 ticks. Both
    // follow a 30 s sawtooth (four busy ticks, two starved ones). `api` is
    // ready, `trainer` holds both GPUs and has not passed its readiness
    // probe, so `eval` has not been launched.
    write_record("77002", &["api", "trainer", "eval"]);
    let gpu_job = proj.join(".hpc-compose/77002");
    let metrics = gpu_job.join("metrics");
    fs::create_dir_all(&metrics).expect("metrics dir");
    fs::write(
        gpu_job.join("state.json"),
        serde_json::json!({
            "state_schema_version": 1,
            "revision": 9,
            "updated_at_unix": BASE_UNIX + 1_000,
            "backend": "slurm",
            "job_status": "RUNNING",
            "lifecycle": "running",
            "job_started_at": BASE_UNIX,
            "services": [
                {
                    "service_name": "api",
                    "step_name": "hpc-compose:api",
                    "launcher_pid": 4101,
                    "healthy": true,
                    "readiness_configured": true,
                    "started_at": BASE_UNIX + 1,
                    "ready_at": BASE_UNIX + 4,
                    "nodelist": "node01"
                },
                {
                    "service_name": "trainer",
                    "step_name": "hpc-compose:trainer",
                    "launcher_pid": 4102,
                    "healthy": false,
                    "readiness_configured": true,
                    "started_at": BASE_UNIX + 5,
                    "nodelist": "node01"
                }
            ]
        })
        .to_string(),
    )
    .expect("state.json");
    fs::write(metrics.join("meta.json"), r#"{"interval_seconds": 5}"#).expect("meta.json");
    // Rows as the sampler writes them.
    let gpu_row = |tick: u64, index: u32, util: u32| {
        let row = serde_json::json!({
            "sampled_at": stamp(tick),
            "node": "node01",
            "collector": "nvidia-smi",
            "vendor": "nvidia",
            "device_kind": "gpu",
            "index": index.to_string(),
            "uuid": format!("GPU-node01-{index}"),
            "name": "NVIDIA A100-SXM4-80GB",
            "utilization_gpu": util.to_string(),
            "utilization_memory": "40",
            "memory_used_mib": "40000",
            "memory_total_mib": "81920",
            "temperature_c": "60",
            "power_draw_w": "250.0",
            "power_limit_w": "400.0",
        });
        format!("{row}\n")
    };
    let coverage_row = |tick: u64, collector: &str, observed_nodes: u32| {
        let row = serde_json::json!({
            "sampled_at": stamp(tick),
            "ts": BASE_UNIX + tick * 5,
            "collector": collector,
            "scope": "allocation",
            "expected_nodes": 1,
            "observed_nodes": observed_nodes,
            "degraded": observed_nodes < 1,
        });
        format!("{row}\n")
    };
    let (mut gpu_rows, mut cpu_rows, mut coverage_rows) =
        (String::new(), String::new(), String::new());
    for tick in 1..=200_u64 {
        let busy = tick % 6 < 4;
        gpu_rows.push_str(&gpu_row(tick, 0, if busy { 95 } else { 30 }));
        gpu_rows.push_str(&gpu_row(tick, 1, if busy { 85 } else { 20 }));
        let cpu = serde_json::json!({
            "sampled_at": stamp(tick),
            "node": "node01",
            "cpu_util_pct": 40.0,
            "core_count": 76,
            "loadavg_1m": 12.5,
        });
        cpu_rows.push_str(&format!("{cpu}\n"));
        for collector in ["gpu", "cpu"] {
            coverage_rows.push_str(&coverage_row(tick, collector, 1));
        }
    }
    fs::write(metrics.join("gpu.jsonl"), gpu_rows).expect("gpu.jsonl");
    fs::write(metrics.join("cpu.jsonl"), &cpu_rows).expect("cpu.jsonl");
    fs::write(metrics.join("coverage.jsonl"), coverage_rows).expect("coverage.jsonl");
    // The sampler saw one process of the trainer's step on each GPU.
    let mut process_rows = String::new();
    for (index, pid) in [(0, 4201), (1, 4202)] {
        let row = serde_json::json!({
            "sampled_at": stamp(200),
            "node": "node01",
            "gpu_uuid": format!("GPU-node01-{index}"),
            "pid": pid.to_string(),
            "cgroup": "0::/system.slice/slurmstepd.scope/job_77002/step_1/user/task_0",
        });
        process_rows.push_str(&format!("{row}\n"));
    }
    fs::write(metrics.join("gpu_processes.jsonl"), process_rows).expect("gpu_processes.jsonl");
    fs::write(
        metrics.join("steps.jsonl"),
        concat!(
            "{\"step_id\":\"77002.0\",\"step_name\":\"hpc-compose:api\"}\n",
            "{\"step_id\":\"77002.1\",\"step_name\":\"hpc-compose:trainer\"}\n",
        ),
    )
    .expect("steps.jsonl");

    // Job 77003: no GPU, three minutes of CPU samples.
    write_record("77003", &["api"]);
    let cpu_job_metrics = proj.join(".hpc-compose/77003/metrics");
    fs::create_dir_all(&cpu_job_metrics).expect("cpu job metrics dir");
    fs::write(
        cpu_job_metrics.join("meta.json"),
        r#"{"interval_seconds": 5}"#,
    )
    .expect("meta.json");
    let young_cpu_rows: String = cpu_rows
        .lines()
        .take(36)
        .map(|row| format!("{row}\n"))
        .collect();
    fs::write(cpu_job_metrics.join("cpu.jsonl"), young_cpu_rows).expect("cpu.jsonl");

    // Jobs 77004 and 77005: one steady GPU whose samples stop for a minute
    // (ticks 100 to 111). Only the sampler of 77004 recorded the outage in
    // its coverage records, which the attention summary reports.
    let mut gapped_gpu_rows = String::new();
    let mut outage_coverage_rows = String::new();
    for tick in 1..=200_u64 {
        let sampled = !(100..=111).contains(&tick);
        if sampled {
            gapped_gpu_rows.push_str(&gpu_row(tick, 0, 90));
        }
        outage_coverage_rows.push_str(&coverage_row(tick, "gpu", u32::from(sampled)));
    }
    for (job_id, records_coverage) in [("77004", true), ("77005", false)] {
        write_record(job_id, &["api"]);
        let metrics = proj.join(format!(".hpc-compose/{job_id}/metrics"));
        fs::create_dir_all(&metrics).expect("metrics dir");
        fs::write(metrics.join("gpu.jsonl"), &gapped_gpu_rows).expect("gpu.jsonl");
        if records_coverage {
            fs::write(
                metrics.join("meta.json"),
                serde_json::json!({
                    "interval_seconds": 5,
                    "collectors": [{
                        "name": "gpu",
                        "enabled": true,
                        "available": true,
                        "note": null,
                        "last_sampled_at": stamp(200),
                        "coverage": {
                            "scope": "allocation",
                            "expected_nodes": 1,
                            "observed_nodes": 1,
                            "degraded": false
                        }
                    }]
                })
                .to_string(),
            )
            .expect("meta.json");
            fs::write(metrics.join("coverage.jsonl"), &outage_coverage_rows)
                .expect("coverage.jsonl");
        } else {
            fs::write(metrics.join("meta.json"), r#"{"interval_seconds": 5}"#).expect("meta.json");
        }
    }

    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);
    let list_args = [
        "jobs",
        "list",
        "--with-status",
        "--format",
        "json",
        "--squeue-bin",
        squeue.to_str().expect("squeue"),
        "--sacct-bin",
        sacct.to_str().expect("sacct"),
    ];
    let list_out = run_cli(&proj, &list_args);
    assert_success(&list_out);
    let list_json: Value = serde_json::from_str(&stdout_text(&list_out)).expect("list json");
    let job = |job_id: &str| -> &Value {
        list_json["jobs"]
            .as_array()
            .expect("jobs")
            .iter()
            .find(|job| job["job_id"] == job_id)
            .unwrap_or_else(|| panic!("job {job_id} is listed"))
    };
    let sorted_keys = |value: &Value| -> Vec<String> {
        let mut keys: Vec<String> = value.as_object().expect("object").keys().cloned().collect();
        keys.sort_unstable();
        keys
    };
    let assert_history = |history: &Value, slots: usize, expected: u64| {
        let history = history.as_array().expect("history");
        assert_eq!(history.len(), slots);
        assert!(history.iter().all(|slot| slot.as_u64() == Some(expected)));
    };

    let gpu_job = job("77002");
    assert_eq!(gpu_job["scheduler_state"], "RUNNING");
    let telemetry = &gpu_job["telemetry"];
    // Each 30 s slot holds one sawtooth period of the two-GPU mean:
    // (4 × 90 + 2 × 25) / 6.
    assert_history(&telemetry["gpu_util_history"], 30, 68);
    assert_history(&telemetry["cpu_util_history"], 30, 40);
    assert_eq!(telemetry["history_interval_seconds"], 30);
    assert_eq!(telemetry["history_end_unix"], BASE_UNIX + 1_000);
    assert_eq!(telemetry["gpu_count"], 2);
    assert_eq!(telemetry["gpu_util_pct"], 90.0);
    assert_eq!(telemetry["telemetry_uptime_pct"], 100.0);
    assert_eq!(telemetry["pattern_window_seconds"], 900);
    let findings = telemetry["pattern_findings"].as_array().expect("findings");
    assert!((1..=6).contains(&findings.len()));
    for finding in findings {
        assert_eq!(
            sorted_keys(finding),
            ["id", "severity", "short_summary", "summary", "title"]
        );
        for field in ["id", "severity"] {
            let text = finding[field].as_str().expect("identifier");
            assert!(
                (1..=64).contains(&text.len())
                    && text
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
                "{field}: {text}"
            );
        }
        assert!(
            ["info", "warn", "critical"].contains(&finding["severity"].as_str().expect("severity"))
        );
        let short = finding["short_summary"].as_str().expect("short summary");
        assert!((1..=40).contains(&short.chars().count()), "{short}");
        assert!(finding["title"].as_str().expect("title").chars().count() <= 60);
        assert!(
            finding["summary"]
                .as_str()
                .expect("summary")
                .chars()
                .count()
                <= 400
        );
    }
    let dips = findings
        .iter()
        .find(|finding| finding["id"] == "periodic_dips")
        .expect("the sawtooth is reported");
    assert_eq!(dips["severity"], "warn");
    assert_eq!(dips["short_summary"], "dips to 25% about every 30s");
    // The first sample of the run lies before the 15 minute window.
    assert!(
        findings
            .iter()
            .all(|finding| finding["id"] != "startup_idle" && finding["id"] != "vram_growth")
    );

    let services = gpu_job["services"].as_array().expect("services");
    assert_eq!(
        services
            .iter()
            .map(|service| service["name"].as_str().expect("name"))
            .collect::<Vec<_>>(),
        ["api", "trainer", "eval"]
    );
    let (api, trainer, eval) = (&services[0], &services[1], &services[2]);
    assert_eq!(api["status"], "ready");
    assert_eq!(trainer["status"], "starting");
    // Measured attribution: both GPUs run only the trainer's processes.
    assert_eq!(trainer["gpu_count"], 2);
    assert_eq!(trainer["gpu_util_pct"], 90.0);
    assert_eq!(eval["waiting_on"], serde_json::json!(["trainer"]));
    assert_eq!(eval["depends_on"], serde_json::json!(["trainer"]));
    // Absent, not null and not zero, where nothing is known.
    for (service, absent) in [
        (api, ["gpu_count", "gpu_util_pct", "waiting_on"].as_slice()),
        (trainer, ["waiting_on"].as_slice()),
        (eval, ["gpu_count", "gpu_util_pct"].as_slice()),
    ] {
        for key in absent {
            assert!(service.get(key).is_none(), "{}: {key}", service["name"]);
        }
    }

    // The CPU-only job: a CPU history of its three minutes, no GPU field.
    let cpu_job = job("77003");
    let telemetry = &cpu_job["telemetry"];
    assert_history(&telemetry["cpu_util_history"], 6, 40);
    assert_eq!(telemetry["history_interval_seconds"], 30);
    assert_eq!(telemetry["history_end_unix"], BASE_UNIX + 180);
    assert_eq!(telemetry["pattern_window_seconds"], 180);
    assert_eq!(telemetry["cpu_sampled_at_unix"], BASE_UNIX + 180);
    assert_eq!(
        sorted_keys(telemetry),
        [
            "cpu_sampled_at_unix",
            "cpu_util_history",
            "cpu_util_pct",
            "expected_nodes",
            "history_end_unix",
            "history_interval_seconds",
            "observed_nodes",
            "pattern_window_seconds",
        ]
    );
    for service in cpu_job["services"].as_array().expect("services") {
        for key in ["gpu_count", "gpu_util_pct", "waiting_on"] {
            assert!(service.get(key).is_none(), "{key}");
        }
    }

    // The sampling outage. Without coverage records the gap is a finding.
    let finding_ids = |job: &Value| -> Vec<String> {
        job["telemetry"]["pattern_findings"]
            .as_array()
            .map(|findings| {
                findings
                    .iter()
                    .map(|finding| finding["id"].as_str().expect("id").to_string())
                    .collect()
            })
            .unwrap_or_default()
    };
    let attention_kinds = |job: &Value| -> Vec<String> {
        job["attention"]["reasons"]
            .as_array()
            .map(|reasons| {
                reasons
                    .iter()
                    .map(|reason| reason["kind"].as_str().expect("kind").to_string())
                    .collect()
            })
            .unwrap_or_default()
    };
    let unreported = job("77005");
    assert_eq!(finding_ids(unreported), ["telemetry_gaps"]);
    assert_eq!(
        unreported["telemetry"]["pattern_findings"][0]["short_summary"],
        "1 gap, 1m unobserved"
    );
    assert!(
        !attention_kinds(unreported)
            .iter()
            .any(|kind| kind.starts_with("coverage_"))
    );
    // With them the attention summary states the interruption, and the brief
    // does not state it a second time in other numbers.
    let reported = job("77004");
    assert_eq!(attention_kinds(reported), ["coverage_interrupted_earlier"]);
    assert!(finding_ids(reported).is_empty());
    assert_eq!(reported["telemetry"]["pattern_window_seconds"], 900);
    // 12 of the 180 ticks of the window were not covered.
    let uptime = reported["telemetry"]["telemetry_uptime_pct"]
        .as_f64()
        .expect("uptime");
    assert!((uptime - 168.0 * 100.0 / 180.0).abs() < 1e-9, "{uptime}");
    for gapped in [reported, unreported] {
        // The one slot that lies wholly inside the minute without samples
        // is a gap, never 0 %.
        let history = gapped["telemetry"]["gpu_util_history"]
            .as_array()
            .expect("history");
        assert_eq!(history.len(), 30);
        assert_eq!(history.iter().filter(|slot| slot.is_null()).count(), 1);
        assert!(
            history
                .iter()
                .all(|slot| slot.is_null() || slot.as_u64() == Some(90))
        );
    }

    // The scheduler reports the jobs as queued again (a requeue): nothing is
    // said about what they are doing now, so there are no findings and no
    // waiting service. What was measured stays.
    fs::write(&squeue_state, "PENDING\n").expect("squeue state");
    let requeued_out = run_cli(&proj, &list_args);
    assert_success(&requeued_out);
    let requeued: Value = serde_json::from_str(&stdout_text(&requeued_out)).expect("list json");
    let requeued_jobs = requeued["jobs"].as_array().expect("jobs");
    assert_eq!(requeued_jobs.len(), 4);
    for job in requeued_jobs {
        assert_eq!(job["scheduler_state"], "PENDING");
        let telemetry = &job["telemetry"];
        assert!(telemetry.get("pattern_findings").is_none());
        assert!(telemetry.get("pattern_window_seconds").is_none());
        assert_eq!(telemetry["history_interval_seconds"], 30);
        for service in job["services"].as_array().expect("services") {
            assert!(service.get("waiting_on").is_none());
        }
    }
    let requeued_trainer = requeued_jobs
        .iter()
        .find(|job| job["job_id"] == "77002")
        .map(|job| &job["services"][1])
        .expect("trainer");
    assert_eq!(requeued_trainer["gpu_count"], 2);

    // The jobs have finished. Every tracked job is read on every poll, so a
    // finished job gets one bounded read of each file: the latest values, and
    // a history whose older slots are gaps (the job did run then), never left
    // out as if it had not.
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let finished_out = run_cli(&proj, &list_args);
    assert_success(&finished_out);
    let finished: Value = serde_json::from_str(&stdout_text(&finished_out)).expect("list json");
    let finished_gpu_job = finished["jobs"]
        .as_array()
        .expect("jobs")
        .iter()
        .find(|job| job["job_id"] == "77002")
        .expect("job 77002 is listed");
    assert_eq!(finished_gpu_job["scheduler_terminal"], true);
    let telemetry = &finished_gpu_job["telemetry"];
    assert_eq!(telemetry["gpu_util_pct"], 90.0);
    assert_eq!(telemetry["gpu_count"], 2);
    assert!(telemetry.get("pattern_findings").is_none());
    let history = telemetry["gpu_util_history"].as_array().expect("history");
    assert_eq!(history.len(), 30);
    let unread = history.iter().take_while(|slot| slot.is_null()).count();
    assert!((5..25).contains(&unread), "{unread} unread slots");
    // The oldest slot that was read may hold part of a sawtooth period.
    assert!(
        history[unread + 1..]
            .iter()
            .all(|slot| slot.as_u64() == Some(68))
    );
}

#[test]
fn stats_and_diff_by_phase_conserve_canonical_and_declared_phases_across_formats() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let proj = tmpdir.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        r#"
runtime:
  backend: host
slurm:
  cache_dir: /tmp/cache
services:
  server:
    command: ["bash", "-lc", "sleep 1"]
  client:
    command: ["bash", "-lc", "sleep 1"]
"#,
    );

    let jobs_dir = proj.join(".hpc-compose/jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");

    // Job 88001: canonical built-in phases (no slurm.phases declared).
    let j1_root = proj.join(".hpc-compose/88001");
    fs::create_dir_all(j1_root.join("metrics")).expect("j1 metrics");
    fs::write(
        jobs_dir.join("88001.json"),
        serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "88001",
            "submitted_at": 1_765_100_000u64,
            "compose_file": compose,
            "submit_dir": proj,
            "script_path": proj.join("job1.sbatch"),
            "cache_dir": proj.join("cache"),
            "batch_log": proj.join("hpc-compose-88001.out"),
            "batch_log_managed": false,
            "service_logs": {}
        })
        .to_string(),
    )
    .expect("write 88001.json");
    fs::write(
        j1_root.join("state.json"),
        serde_json::json!({
            "state_schema_version": 1,
            "backend": "slurm",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "job_started_at": 1_765_100_010u64,
            "job_finished_at": 1_765_100_055u64,
            "services": [
                {
                    "service_name": "server",
                    "started_at": 1_765_100_010u64,
                    "ready_at": 1_765_100_020u64,
                    "finished_at": 1_765_100_050u64,
                    "stop_reason": "completed_trigger"
                },
                {
                    "service_name": "client",
                    "started_at": 1_765_100_020u64,
                    "finished_at": 1_765_100_045u64,
                    "completed_successfully": true
                }
            ]
        })
        .to_string(),
    )
    .expect("write j1 state");
    fs::write(
        j1_root.join("metrics/meta.json"),
        serde_json::json!({
            "interval_seconds": 5,
            "collectors": [
                { "name": "gpu", "enabled": true, "available": true, "last_sampled_at": "2025-12-07T09:34:10Z" }
            ]
        })
        .to_string(),
    )
    .expect("write j1 meta");
    // Samples at t=10 (idle 2%, 50W), t=20 (busy 80%, 250W), t=50 (busy 80%, 250W).
    fs::write(
        j1_root.join("metrics/gpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2025-12-07T09:33:30Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"2\",\"memory_used_mib\":\"1024\",\"power_draw_w\":\"50.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:33:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"memory_used_mib\":\"12000\",\"power_draw_w\":\"250.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:34:10Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"memory_used_mib\":\"12000\",\"power_draw_w\":\"250.0\"}\n"
        ),
    )
    .expect("write j1 gpu");

    // Job 88002: declared slurm.phases with expect_idle + sub-interval warmup + secondary track: io.
    let j2_root = proj.join(".hpc-compose/88002");
    fs::create_dir_all(j2_root.join("metrics")).expect("j2 metrics");
    let config_snapshot_yaml = r#"
runtime:
  backend: host
slurm:
  cache_dir: /tmp/cache
  phases:
    - name: model_load
      enter: { type: service, service: server, on: started }
      exit: { type: service, service: server, on: healthy }
      expect_idle: [gpu]
    - name: warmup
      enter: { type: marker }
    - name: eval
      enter: { type: marker }
    - name: checkpoint_flush
      track: io
      enter: { type: marker }
      exit: { type: marker }
      expect_idle: [gpu]
services:
  server:
    slurm:
      failure_policy:
        mode: fail_job
"#;
    fs::write(
        jobs_dir.join("88002.json"),
        serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "88002",
            "submitted_at": 1_765_100_000u64,
            "compose_file": compose,
            "submit_dir": proj,
            "script_path": proj.join("job2.sbatch"),
            "cache_dir": proj.join("cache"),
            "batch_log": proj.join("hpc-compose-88002.out"),
            "batch_log_managed": false,
            "service_logs": {},
            "config_snapshot_yaml": config_snapshot_yaml
        })
        .to_string(),
    )
    .expect("write 88002.json");
    fs::write(
        j2_root.join("state.json"),
        serde_json::json!({
            "state_schema_version": 1,
            "backend": "slurm",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "job_started_at": 1_765_100_010u64,
            "job_finished_at": 1_765_100_050u64,
            "services": [
                { "service_name": "server", "started_at": 1_765_100_010u64, "ready_at": 1_765_100_020u64, "finished_at": 1_765_100_050u64 }
            ]
        })
        .to_string(),
    )
    .expect("write j2 state");
    fs::write(
        j2_root.join("events.jsonl"),
        concat!(
            "{\"seq\":1,\"ts_unix\":1765100010,\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"model_load\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"service\"}\n",
            "{\"seq\":2,\"ts_unix\":1765100020,\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"model_load\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"service\",\"elapsed_seconds\":10}\n",
            "{\"seq\":3,\"ts_unix\":1765100020,\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"warmup\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"marker\"}\n",
            "{\"seq\":4,\"ts_unix\":1765100022,\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"warmup\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"implicit\",\"elapsed_seconds\":2}\n",
            "{\"seq\":5,\"ts_unix\":1765100022,\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"eval\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"marker\"}\n",
            "{\"seq\":6,\"ts_unix\":1765100030,\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"checkpoint_flush\",\"track\":\"io\",\"phase_iteration\":1,\"trigger_type\":\"marker\"}\n",
            "{\"seq\":7,\"ts_unix\":1765100040,\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"checkpoint_flush\",\"track\":\"io\",\"phase_iteration\":1,\"trigger_type\":\"marker\",\"elapsed_seconds\":10}\n",
            "{\"seq\":8,\"ts_unix\":1765100050,\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"eval\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"job_end\",\"elapsed_seconds\":28}\n"
        ),
    )
    .expect("write j2 events");
    fs::write(
        j2_root.join("metrics/meta.json"),
        serde_json::json!({
            "interval_seconds": 5,
            "collectors": [
                { "name": "gpu", "enabled": true, "available": true, "last_sampled_at": "2025-12-07T09:34:10Z" }
            ]
        })
        .to_string(),
    )
    .expect("write j2 meta");
    fs::write(
        j2_root.join("metrics/gpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2025-12-07T09:33:30Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1024\",\"power_draw_w\":\"50.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:33:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"85\",\"memory_used_mib\":\"16000\",\"power_draw_w\":\"250.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:33:50Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"2\",\"memory_used_mib\":\"16000\",\"power_draw_w\":\"80.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:34:00Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"90\",\"memory_used_mib\":\"16000\",\"power_draw_w\":\"260.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:34:10Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"90\",\"memory_used_mib\":\"16000\",\"power_draw_w\":\"260.0\"}\n"
        ),
    )
    .expect("write j2 gpu");

    // 1. Canonical built-in stats --by-phase (JSON, Text, CSV, JSONL).
    let s1_json_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--archive-root",
            proj.to_str().expect("proj"),
            "--job-id",
            "88001",
            "--summary",
            "--by-phase",
            "--format",
            "json",
        ],
    );
    assert_success(&s1_json_out);
    let s1: Value = serde_json::from_str(&stdout_text(&s1_json_out)).expect("s1 json");
    assert_eq!(s1["phases"]["source"], "canonical_builtin");
    assert_eq!(
        s1["phases"]["conservation"]["conserved_within_tolerance"],
        true
    );
    let pnames: Vec<&str> = s1["phases"]["phases"]
        .as_array()
        .expect("phases")
        .iter()
        .filter_map(|p| p["name"].as_str())
        .collect();
    assert_eq!(
        pnames,
        vec![
            "queue",
            "boot_to_ready",
            "active_run",
            "teardown",
            "unobserved_tail"
        ]
    );

    let s1_csv_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--archive-root",
            proj.to_str().expect("proj"),
            "--job-id",
            "88001",
            "--by-phase",
            "--format",
            "csv",
        ],
    );
    assert_success(&s1_csv_out);
    let csv = stdout_text(&s1_csv_out);
    assert!(csv.starts_with("job_id,phase,track,kind,iterations,"));
    assert!(csv.contains("boot_to_ready"));
    assert!(csv.contains("unobserved_tail"));

    let s1_jsonl_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--archive-root",
            proj.to_str().expect("proj"),
            "--job-id",
            "88001",
            "--by-phase",
            "--format",
            "jsonl",
        ],
    );
    assert_success(&s1_jsonl_out);
    let jsonl = stdout_text(&s1_jsonl_out);
    assert!(jsonl.contains("\"record_type\":\"phase\""));
    assert!(jsonl.contains("\"record_type\":\"phase_conservation\""));

    // 2. Declared phases stats --by-phase: sub-interval warmup withheld + secondary track declared idle.
    let s2_json_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--archive-root",
            proj.to_str().expect("proj"),
            "--job-id",
            "88002",
            "--summary",
            "--by-phase",
            "--format",
            "json",
        ],
    );
    assert_success(&s2_json_out);
    let s2: Value = serde_json::from_str(&stdout_text(&s2_json_out)).expect("s2 json");
    assert_eq!(s2["phases"]["source"], "declared");
    assert_eq!(
        s2["phases"]["conservation"]["conserved_within_tolerance"],
        true
    );
    let s2_phases = s2["phases"]["phases"].as_array().expect("s2 phases");
    let warmup = s2_phases
        .iter()
        .find(|p| p["name"] == "warmup")
        .expect("warmup");
    assert_eq!(warmup["sub_interval"], true);
    assert!(
        warmup["gpu_energy_wh"].is_null(),
        "sub-interval energy must be null: {warmup}"
    );
    let eval_row = s2_phases
        .iter()
        .find(|p| p["name"] == "eval")
        .expect("eval");
    // During [30, 40], track: io checkpoint_flush has expect_idle: [gpu], so eval's 10s idle is declared!
    assert_eq!(eval_row["declared_idle_gpu_seconds"], 10.0);
    assert_eq!(eval_row["undeclared_idle_gpu_seconds"], 0.0);

    let s2_text_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--archive-root",
            proj.to_str().expect("proj"),
            "--job-id",
            "88002",
            "--by-phase",
        ],
    );
    assert_success(&s2_text_out);
    let s2_text = stdout_text(&s2_text_out);
    assert!(s2_text.contains("Phases (declared; sampled every 5s)"));
    assert!(s2_text.contains("— (<5s)"));

    // 3. diff --jobs 88001,88002 --by-phase in JSON, CSV, and Text.
    let diff_out = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--jobs",
            "88001,88002",
            "--by-phase",
            "--archive-root",
            proj.to_str().expect("proj"),
            "--format",
            "json",
        ],
    );
    assert_success(&diff_out);
    let diff_json: Value = serde_json::from_str(&stdout_text(&diff_out)).expect("diff json");
    assert!(
        diff_json["rows"]
            .as_array()
            .expect("rows")
            .iter()
            .any(|r| r["section"] == "phases" && r["path"] == "phases.model_load.duration_seconds"),
        "expected phases section rows in diff --jobs --by-phase: {diff_json}"
    );
    assert_eq!(
        diff_json["phase_summaries"]
            .as_array()
            .expect("phase_summaries")
            .len(),
        2
    );

    let diff_csv_out = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--jobs",
            "88001,88002",
            "--by-phase",
            "--archive-root",
            proj.to_str().expect("proj"),
            "--format",
            "csv",
        ],
    );
    assert_success(&diff_csv_out);
    assert!(
        stdout_text(&diff_csv_out).contains("\"phases\",\"phases.eval.duration_seconds\""),
        "diff csv:\n{}",
        stdout_text(&diff_csv_out)
    );
}

#[test]
fn phases_runtime_end_to_end_markers_logs_overrun_and_export_replay() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let proj = tmpdir.path();
    let cache = tmpdir.path().join("cache");
    let compose = write_compose(
        proj,
        "compose.yaml",
        &format!(
            r#"
runtime:
  backend: host
slurm:
  cache_dir: {}
  metrics:
    enabled: false
  phases:
    - name: boot
      enter: {{ type: service, service: app, on: started }}
      exit: {{ type: marker, service: app }}
      warn_after: 1
      expect_idle: [gpu]
    - name: compute
      enter: {{ type: log, service: app, pattern: "^compute: start" }}
      exit: {{ type: log, service: app, pattern: "^compute: done" }}
    - name: flush
      track: io
      enter: {{ type: marker, service: app }}
      exit: {{ type: marker, service: app }}
      expect_idle: [gpu]
services:
  app:
    command:
      - /bin/bash
      - -lc
      - |
        set -euo pipefail
        n=0
        while ! grep -q '"phase.overrun"' "$$HPC_COMPOSE_JOB_DIR/events.jsonl" 2>/dev/null && (( n < 100 )); do
          sleep 0.05
          n=$((n + 1))
        done
        printf '{{"phase":"boot","event":"exit"}}\n' >> "$$HPC_COMPOSE_PHASE_FILE"
        printf '0%%|   |\rcompute: start\n'
        printf '{{"phase":"flush","event":"enter"}}\n' >> "$$HPC_COMPOSE_PHASE_FILE"
        sleep 0.1
        printf '{{"phase":"flush","event":"exit"}}\n' >> "$$HPC_COMPOSE_PHASE_FILE"
        printf 'compute: done\n'
"#,
            cache.display()
        ),
    );

    // Run end-to-end using fake sbatch + fake srun so the real rendered Bash
    // supervisor phase engine executes on both macOS and Linux.
    let bin_dir = tmpdir.path().join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    let fake_srun = bin_dir.join("srun");
    write_script(
        &fake_srun,
        r#"#!/bin/bash
set -euo pipefail
while (( $# > 0 )); do
  case "$1" in
    --*) shift ;;
    *) break ;;
  esac
done
exec "$@"
"#,
    );
    let fake_sbatch = bin_dir.join("sbatch");
    write_script(
        &fake_sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script=""
for arg in "$@"; do
  script="$arg"
done
export PATH="{}:$PATH"
export SLURM_JOB_ID="99001"
export SLURM_JOB_NUM_NODES="1"
export SLURM_JOB_NODELIST="node0"
bash "$script" >/dev/null 2>&1
echo "Submitted batch job 99001"
"#,
            bin_dir.display()
        ),
    );
    let fake_squeue = bin_dir.join("squeue");
    write_script(&fake_squeue, "#!/bin/bash\nexit 0\n");
    let fake_sacct = bin_dir.join("sacct");
    write_script(&fake_sacct, "#!/bin/bash\necho '99001|COMPLETED|0:0'\n");

    let up_out = run_cli(
        proj,
        &[
            "up",
            "--detach",
            "--no-preflight",
            "-f",
            compose.to_str().expect("compose"),
            "--sbatch-bin",
            fake_sbatch.to_str().expect("sbatch"),
            "--srun-bin",
            fake_srun.to_str().expect("srun"),
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
            "--format",
            "json",
        ],
    );
    assert_success(&up_out);
    let up_json: Value = serde_json::from_str(&stdout_text(&up_out)).expect("up json");
    let job_id = up_json["job_id"].as_str().expect("job_id").to_string();
    assert_eq!(job_id, "99001");

    // Verify phase events in events.jsonl (zero raw log text leaked).
    let ev_out = run_cli(
        proj,
        &[
            "events",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            &job_id,
            "--kind",
            "phase.",
            "--format",
            "json",
        ],
    );
    assert_success(&ev_out);
    let ev_json: Value = serde_json::from_str(&stdout_text(&ev_out)).expect("events json");
    let events = ev_json["events"].as_array().expect("events");
    let kinds_and_phases: Vec<(&str, &str)> = events
        .iter()
        .map(|e| {
            (
                e["kind"].as_str().unwrap_or(""),
                e["phase"].as_str().unwrap_or(""),
            )
        })
        .collect();
    assert!(
        kinds_and_phases.contains(&("phase.entered", "boot"))
            && kinds_and_phases.contains(&("phase.overrun", "boot"))
            && kinds_and_phases.contains(&("phase.exited", "boot"))
            && kinds_and_phases.contains(&("phase.entered", "compute"))
            && kinds_and_phases.contains(&("phase.entered", "flush"))
            && kinds_and_phases.contains(&("phase.exited", "flush"))
            && kinds_and_phases.contains(&("phase.exited", "compute")),
        "missing expected phase transitions: {kinds_and_phases:?}\nraw={ev_json}"
    );

    // Export bundle and verify raw phases/ marker files are excluded while --archive-root replays phases cleanly.
    let bundle_dir = proj.join("exported-phases-bundle");
    let exp_out = run_cli(
        proj,
        &[
            "jobs",
            "export",
            "--job-id",
            &job_id,
            "--out",
            bundle_dir.to_str().expect("bundle"),
            "--format",
            "json",
        ],
    );
    assert_success(&exp_out);
    let exp_json: Value = serde_json::from_str(&stdout_text(&exp_out)).expect("export json");
    assert!(
        exp_json["export"]["receipt"]["omissions"]
            .as_array()
            .expect("omissions")
            .iter()
            .any(|o| o["category"] == "phases"),
        "expected phases omission in export receipt: {exp_json}"
    );
    assert!(
        !bundle_dir
            .join(format!(".hpc-compose/{job_id}/phases"))
            .exists()
    );

    let ver_out = run_cli(
        proj,
        &[
            "jobs",
            "export",
            "--verify",
            bundle_dir.to_str().expect("bundle"),
            "--format",
            "json",
        ],
    );
    assert_success(&ver_out);

    let replay_stats = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            bundle_dir.to_str().expect("bundle"),
            "--job-id",
            &job_id,
            "--by-phase",
            "--format",
            "json",
        ],
    );
    assert_success(&replay_stats);
    let replay_json: Value =
        serde_json::from_str(&stdout_text(&replay_stats)).expect("replay json");
    assert_eq!(replay_json["phases"]["source"], "declared");
    assert_eq!(
        replay_json["phases"]["conservation"]["conserved_within_tolerance"],
        true
    );
}

/// Replaces every spelling of the directory a bundle sits in with the
/// `<archive-root>` placeholder a report states instead, in all strings of
/// `value`.
fn state_bundle_dir_as_archive_root(value: &mut Value, spellings: &[String]) {
    match value {
        Value::String(text) => {
            for spelling in spellings {
                if text.contains(spelling.as_str()) {
                    *text = text.replace(spelling.as_str(), "<archive-root>");
                }
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| state_bundle_dir_as_archive_root(item, spellings)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|field| state_bundle_dir_as_archive_root(field, spellings)),
        _ => {}
    }
}

fn extract_tag_inner<'a>(html: &'a str, open_prefix: &str, close_tag: &str) -> &'a str {
    let start_idx = html
        .find(open_prefix)
        .unwrap_or_else(|| panic!("missing tag {open_prefix}"));
    let after_open = &html[start_idx + open_prefix.len()..];
    let gt = after_open.find('>').expect("closing '>' of opening tag");
    let body = &after_open[gt + 1..];
    let end = body
        .find(close_tag)
        .unwrap_or_else(|| panic!("missing closing tag {close_tag}"));
    &body[..end]
}

fn sha256_base64_for_test(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let digest = Sha256::digest(bytes);
    let mut out = String::new();
    for chunk in digest.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let t = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((t >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((t >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((t >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(t & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn assert_zero_cdn_and_valid_csp(html: &str) {
    assert!(
        html.contains("default-src 'none'"),
        "HTML must enforce CSP default-src 'none'"
    );
    assert!(html.contains("base-uri 'none'"));
    assert!(html.contains("form-action 'none'"));
    assert!(
        html.contains("Leon Sorokin"),
        "must preserve uPlot MIT attribution"
    );
    assert!(html.contains("The MIT License (MIT)"));

    let uplot_body = extract_tag_inner(html, "<script id=\"hpc-uplot-lib\"", "</script>");
    let app_body = extract_tag_inner(html, "<script id=\"hpc-report-app\"", "</script>");
    let expected_uplot = format!("'sha256-{}'", sha256_base64_for_test(uplot_body.as_bytes()));
    let expected_app = format!("'sha256-{}'", sha256_base64_for_test(app_body.as_bytes()));
    assert!(
        html.contains(&expected_uplot),
        "CSP script-src missing exact uPlot sha256 {expected_uplot}"
    );
    assert!(
        html.contains(&expected_app),
        "CSP script-src missing exact app sha256 {expected_app}"
    );

    // Zero external URLs / CDN loaders / network APIs.
    for forbidden in [
        "<script src=",
        "<link rel=\"stylesheet\"",
        "@import",
        "fetch(",
        "XMLHttpRequest",
        "WebSocket(",
        "EventSource(",
    ] {
        assert!(
            !html.contains(forbidden),
            "offline HTML must not contain network primitive `{forbidden}`"
        );
    }
    // Every `http://` or `https://` occurrence must be strictly the SVG XML namespace
    // or uPlot's MIT banner comment URL.
    for (idx, _) in html.match_indices("http") {
        let slice = &html[idx..];
        if slice.starts_with("http://") || slice.starts_with("https://") {
            assert!(
                slice.starts_with("http://www.w3.org/2000/svg")
                    || slice.starts_with("https://github.com/leeoniya/uPlot"),
                "unexpected external URL in offline HTML: {}",
                &slice[..slice.len().min(60)]
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn write_stage4_tracked_job(
    proj: &Path,
    compose: &Path,
    job_id: &str,
    gpu_model: &str,
    tp_size: &str,
    failed: bool,
    with_outage: bool,
    power_w: f64,
    hostname: &str,
) {
    let meta = proj.join(".hpc-compose");
    let jobs_dir = meta.join("jobs");
    let job_dir = meta.join(job_id);
    let metrics_dir = job_dir.join("metrics");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");

    let config_yaml = format!(
        "name: stage4-bench\nservices:\n  app:\n    image: busybox\n    environment:\n      TP_SIZE: \"{tp_size}\"\n      NOTE: \"</script><script>alert(1)</script>\"\n"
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
        "hostname": hostname,
        "kernel_release": "6.8.0",
        "slurm_version": "25.11.2",
        "gpu_driver_version": "560.35.03",
        "gpus": [{
            "index": "0",
            "uuid": "GPU-SECRET-UUID-0001",
            "name": gpu_model,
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
        "job_status": if failed { "failed" } else { "completed" },
        "lifecycle_stage": "finished",
        "job_started_at": 1765100000_u64,
        "job_finished_at": 1765100060_u64,
        "services": [{
            "service_name": "app",
            "started_at": 1765100000_u64,
            "ready_at": 1765100005_u64,
            "finished_at": 1765100060_u64,
            "healthy": !failed,
            "completed_successfully": !failed,
            "last_exit_code": if failed { 1 } else { 0 }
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
                    "degraded": with_outage,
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

    // Timestamps from 1765100000 (2025-12-07T09:33:20Z) to 1765100060 (2025-12-07T09:34:20Z).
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
        let in_outage = with_outage && (25..=40).contains(&step);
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
            let pwr = if step < 15 { 40.0 } else { power_w };
            gpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{iso}\",\"node\":\"{hostname}\",\"index\":\"0\",\"uuid\":\"GPU-SECRET-UUID-0001\",\"name\":\"{gpu_model}\",\"utilization_gpu\":\"{util}\",\"utilization_memory\":\"40\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"81920\",\"temperature_c\":\"55\",\"power_draw_w\":\"{pwr:.1}\",\"power_limit_w\":\"400.0\"}}\n"
            ));
        }
        cpu_lines.push_str(&format!(
            "{{\"sampled_at\":\"{iso}\",\"node\":\"{hostname}\",\"cpu_util_pct\":45.0}}\n"
        ));
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).expect("write gpu.jsonl");
    fs::write(metrics_dir.join("cpu.jsonl"), cpu_lines).expect("write cpu.jsonl");
    fs::write(metrics_dir.join("coverage.jsonl"), cov_lines).expect("write coverage.jsonl");
}

#[test]
fn stage4_single_run_html_svg_window_csp_node_self_verify_and_bundle_report() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: stage4-bench\nservices:\n  app:\n    image: busybox\n    command: [\"sh\", \"-c\", \"true\"]\n",
    );
    write_stage4_tracked_job(
        proj,
        &compose,
        "77001",
        "NVIDIA A100-80GB",
        "1",
        false,
        true,
        250.0,
        "gpu-secret-node-99",
    );

    // 1. Export bundle with --report --ro-crate and verify SHA256SUMS + tamper rejection.
    let bundle_dir = proj.join("bundle-77001");
    let exp = run_cli(
        proj,
        &[
            "jobs",
            "export",
            "-f",
            compose.to_str().unwrap(),
            "--job-id",
            "77001",
            "--out",
            bundle_dir.to_str().unwrap(),
            "--report",
            "--ro-crate",
            "--format",
            "json",
        ],
    );
    assert_success(&exp);
    let exp_json: Value = serde_json::from_str(&stdout_text(&exp)).expect("export json");
    assert_eq!(exp_json["export"]["receipt"]["report_included"], true);
    let report_in_bundle = bundle_dir.join("report.html");
    assert!(report_in_bundle.is_file());
    let sums = fs::read_to_string(bundle_dir.join("SHA256SUMS")).expect("SHA256SUMS");
    assert!(sums.contains("  report.html\n"));

    let ver = run_cli(
        proj,
        &["jobs", "export", "--verify", bundle_dir.to_str().unwrap()],
    );
    assert_success(&ver);

    // Tamper 1 byte of report.html -> verify MUST fail, then restore.
    let orig_report = fs::read(&report_in_bundle).expect("orig report");
    let mut tampered = orig_report.clone();
    tampered.push(b' ');
    fs::write(&report_in_bundle, &tampered).expect("write tampered");
    let ver_fail = run_cli(
        proj,
        &["jobs", "export", "--verify", bundle_dir.to_str().unwrap()],
    );
    assert_failure(&ver_fail);
    fs::write(&report_in_bundle, &orig_report).expect("restore report");

    // 2. Deterministic offline stats --html & --svg.
    let h1 = proj.join("run1.html");
    let h2 = proj.join("run2.html");
    let s1 = proj.join("run1.svg");
    let s2 = proj.join("run2.svg");
    for (hp, sp) in [(&h1, &s1), (&h2, &s2)] {
        let out = run_cli(
            proj,
            &[
                "--offline",
                "stats",
                "--archive-root",
                bundle_dir.to_str().unwrap(),
                "--job-id",
                "77001",
                "--html",
                hp.to_str().unwrap(),
                "--svg",
                sp.to_str().unwrap(),
            ],
        );
        assert_success(&out);
    }
    let html1 = fs::read_to_string(&h1).expect("html1");
    let html2 = fs::read_to_string(&h2).expect("html2");
    let svg1 = fs::read_to_string(&s1).expect("svg1");
    let svg2 = fs::read_to_string(&s2).expect("svg2");
    assert_eq!(
        html1, html2,
        "offline HTML must be byte-for-byte deterministic"
    );
    assert_eq!(svg1, svg2, "SVG figure must be byte-for-byte deterministic");

    // 3. CSP, zero-CDN, MIT attribution, XSS escaping, and SVG contract assertions.
    assert_zero_cdn_and_valid_csp(&html1);
    assert!(!html1.contains("gpu-secret-node-99"));
    assert!(svg1.contains("id=\"hpc-hatch-unobserved\""));
    assert!(svg1.contains("<metadata>"));
    assert!(svg1.contains("Power W"));
    assert!(svg1.matches("M").count() >= 2);

    // 4. Verbatim CLI JSON equality: embedded model.stats_output == stats --summary --by-phase --format json.
    let data_raw = extract_tag_inner(&html1, "<script id=\"hpc-report-data\"", "</script>");
    assert!(!data_raw.contains("</script>"));
    let embedded: Value = serde_json::from_str(data_raw).expect("embedded payload json");
    let cli_stats = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            bundle_dir.to_str().unwrap(),
            "--job-id",
            "77001",
            "--summary",
            "--by-phase",
            "--format",
            "json",
        ],
    );
    assert_success(&cli_stats);
    let mut cli_stats_json: Value =
        serde_json::from_str(&stdout_text(&cli_stats)).expect("cli stats");
    // The CLI names the directory the bundle sits in; the page states it as
    // `<archive-root>`, so the same bundle renders the same bytes anywhere.
    // Everything else is equal verbatim.
    let bundle_spellings = [
        fs::canonicalize(&bundle_dir)
            .expect("canonical bundle dir")
            .to_string_lossy()
            .into_owned(),
        bundle_dir.to_string_lossy().into_owned(),
    ];
    assert!(stdout_text(&cli_stats).contains(&bundle_spellings[0]));
    assert!(
        bundle_spellings
            .iter()
            .all(|spelling| !html1.contains(spelling))
    );
    state_bundle_dir_as_archive_root(&mut cli_stats_json, &bundle_spellings);
    assert_eq!(
        embedded["model"]["stats_output"], cli_stats_json,
        "embedded stats_output must equal CLI --format json with the bundle directory stated as <archive-root>"
    );

    // 5. Execute the embedded JS self-verification integrator in Node.js.
    // Without Node.js this step fails the test unless skipping the
    // browser-parity tests was asked for (see `run_node_script`); the steps
    // after it do not need Node.js and run either way.
    let app_js = extract_tag_inner(&html1, "<script id=\"hpc-report-app\"", "</script>");
    let runner = proj.join("verify_js.mjs");
    let model_json = serde_json::to_string(&embedded["model"]).unwrap();
    fs::write(
        &runner,
        format!(
            "{app_js}\nconst m = {model_json};\nconst ok = globalThis.__hpcVerifySingleRun(m);\nif (!ok.verified) {{ console.error('expected verified', ok); process.exit(1); }}\nm.stats_output.summary.gpu_energy_wh = (m.stats_output.summary.gpu_energy_wh || 0) + 5.0;\nconst bad = globalThis.__hpcVerifySingleRun(m);\nif (bad.verified) {{ console.error('expected mismatch on tamper', bad); process.exit(2); }}\n"
        ),
    )
    .expect("write runner");
    if let Some(node_out) = run_node_script(
        "cli_runtime::stage4_single_run_html_svg_window_csp_node_self_verify_and_bundle_report",
        &runner,
    ) {
        assert!(
            node_out.status.success(),
            "JS self-verification failed: {}",
            String::from_utf8_lossy(&node_out.stderr)
        );
    }

    // 6. Verify stats --window <start>..<end> works on the archive.
    let win_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            bundle_dir.to_str().unwrap(),
            "--job-id",
            "77001",
            "--window",
            "1765100000..1765100020",
            "--format",
            "json",
        ],
    );
    assert_success(&win_out);
    let win_json: Value = serde_json::from_str(&stdout_text(&win_out)).expect("win json");
    assert!(win_json["notes"].as_array().unwrap().iter().any(|n| {
        n.as_str()
            .unwrap_or("")
            .contains("window clipped to 1765100000..1765100020")
    }));

    // 7. Live unredacted stats --html inherits publish-safe redaction (no raw hostname).
    let live_html_path = proj.join("live.html");
    let live_out = run_cli(
        proj,
        &[
            "stats",
            "-f",
            compose.to_str().unwrap(),
            "--job-id",
            "77001",
            "--html",
            live_html_path.to_str().unwrap(),
        ],
    );
    assert_success(&live_out);
    let live_html = fs::read_to_string(&live_html_path).expect("live html");
    assert!(!live_html.contains("gpu-secret-node-99"));
    assert!(!live_html.contains("GPU-SECRET-UUID-0001"));
}

#[test]
fn stage4_multi_run_comparison_html_svg_confounders_ci_range_and_bundle_report() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: stage4-bench\nservices:\n  app:\n    image: busybox\n    command: [\"sh\", \"-c\", \"true\"]\n",
    );
    write_stage4_tracked_job(
        proj,
        &compose,
        "88001",
        "NVIDIA A100-80GB",
        "1",
        false,
        false,
        200.0,
        "node-a",
    );
    write_stage4_tracked_job(
        proj,
        &compose,
        "88002",
        "NVIDIA A100-80GB",
        "2",
        false,
        false,
        240.0,
        "node-b",
    );
    write_stage4_tracked_job(
        proj,
        &compose,
        "88003",
        "NVIDIA H100-80GB",
        "2",
        false,
        false,
        280.0,
        "node-c",
    );
    write_stage4_tracked_job(
        proj,
        &compose,
        "88004",
        "NVIDIA A100-80GB",
        "2",
        true,
        true,
        210.0,
        "node-d",
    );

    // Multi-job export with --report seals comparison report.html.
    let bundle_dir = proj.join("bundle-multi");
    let exp = run_cli(
        proj,
        &[
            "jobs",
            "export",
            "-f",
            compose.to_str().unwrap(),
            "--jobs",
            "88001,88002,88003,88004",
            "--out",
            bundle_dir.to_str().unwrap(),
            "--report",
        ],
    );
    assert_success(&exp);
    let ver = run_cli(
        proj,
        &["jobs", "export", "--verify", bundle_dir.to_str().unwrap()],
    );
    assert_success(&ver);
    let bundle_html = fs::read_to_string(bundle_dir.join("report.html")).expect("bundle html");
    assert_zero_cdn_and_valid_csp(&bundle_html);

    // 4-run diff --html & --svg: determinism + confounder + n=3 of 4 CI.
    let c1 = proj.join("cmp1.html");
    let c2 = proj.join("cmp2.html");
    let s1 = proj.join("cmp1.svg");
    for (hp, sp) in [(&c1, Some(&s1)), (&c2, None)] {
        let mut args = vec![
            "--offline",
            "diff",
            "--jobs",
            "88001,88002,88003,88004",
            "--archive-root",
            bundle_dir.to_str().unwrap(),
            "--factor",
            "services.app.environment.TP_SIZE",
            "--html",
            hp.to_str().unwrap(),
        ];
        if let Some(sp) = sp {
            args.push("--svg");
            args.push(sp.to_str().unwrap());
        }
        assert_success(&run_cli(proj, &args));
    }
    let cmp1 = fs::read_to_string(&c1).expect("cmp1");
    let cmp2 = fs::read_to_string(&c2).expect("cmp2");
    assert_eq!(
        cmp1, cmp2,
        "comparison HTML must be byte-for-byte deterministic"
    );
    assert_zero_cdn_and_valid_csp(&cmp1);

    let data_raw = extract_tag_inner(&cmp1, "<script id=\"hpc-report-data\"", "</script>");
    let payload: Value = serde_json::from_str(data_raw).expect("comparison json");
    assert_eq!(payload["mode"], "comparison");
    assert!(
        payload["model"]["confounder_count"].as_u64().unwrap_or(0) >= 1,
        "A100 vs H100 host difference must be flagged as an uncontrolled confounder"
    );
    let incs = payload["model"]["run_inclusions"].as_array().unwrap();
    assert_eq!(incs.len(), 4);
    assert_eq!(incs[0]["included_by_default"], true);
    assert_eq!(incs[1]["included_by_default"], true);
    assert_eq!(incs[2]["included_by_default"], true);
    assert_eq!(incs[3]["included_by_default"], false);

    let energy_agg = payload["model"]["aggregates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["metric"] == "gpu_energy_wh" && a["group_label"] == "all included runs")
        .expect("overall energy aggregate");
    assert_eq!(energy_agg["included_count"], 3);
    assert_eq!(energy_agg["total_count"], 4);
    assert_eq!(energy_agg["summary_kind"], "ci95");
    assert!(energy_agg["ci95_half_width"].as_f64().is_some());

    // The figure states n per level and its evidence rule: with fewer than
    // three counted runs per level it draws ranges and claims no CI.
    let svg = fs::read_to_string(&s1).expect("cmp svg");
    assert!(
        svg.contains("n per level: TP_SIZE=1: 1 of 1 run · TP_SIZE=2: 2 of 3 runs."),
        "{svg}"
    );
    assert!(svg.contains("Dotted bars: observed range"), "{svg}");
    assert!(!svg.contains("Student-t CI"), "{svg}");

    // 2-run diff --html must emit range_only and NEVER a 95% CI.
    let c_two = proj.join("cmp_two.html");
    assert_success(&run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--jobs",
            "88001,88002",
            "--archive-root",
            bundle_dir.to_str().unwrap(),
            "--html",
            c_two.to_str().unwrap(),
        ],
    ));
    let cmp_two = fs::read_to_string(&c_two).expect("cmp_two");
    let data_two = extract_tag_inner(&cmp_two, "<script id=\"hpc-report-data\"", "</script>");
    let p_two: Value = serde_json::from_str(data_two).expect("cmp_two json");
    let e2 = p_two["model"]["aggregates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["metric"] == "gpu_energy_wh" && a["group_label"] == "all included runs")
        .expect("n=2 energy aggregate");
    assert_eq!(e2["included_count"], 2);
    assert_eq!(e2["summary_kind"], "range_only");
    assert!(e2.get("ci95_half_width").is_none());
}

#[test]
fn stage5b1_annotations_default_omission_opt_in_export_and_tier3_html_quarantine() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let proj = tmpdir.path();
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(proj, cache_root.path());
    write_stage4_tracked_job(
        proj,
        &compose,
        "89001",
        "NVIDIA A100-SXM4-80GB",
        "1",
        false,
        false,
        200.0,
        "hkn0421",
    );
    let job_root = proj.join(".hpc-compose/89001");
    let stats_out = run_cli(
        proj,
        &[
            "stats",
            "-f",
            compose.to_str().unwrap(),
            "--job-id",
            "89001",
            "--summary",
            "--format",
            "json",
        ],
    );
    assert_success(&stats_out);
    let stats_json: Value = serde_json::from_str(&stdout_text(&stats_out)).expect("stats json");
    let expected_wh = stats_json["summary"]["gpu_energy_wh"]
        .as_f64()
        .expect("gpu_energy_wh");

    let valid_ann = hpc_compose::job::JobAnnotationRecord {
        schema_version: hpc_compose::job::ANNOTATION_SCHEMA_VERSION,
        id: "ann-ok".to_string(),
        created_at_unix: 1_765_100_070,
        author: "hpc-compose-mcp".to_string(),
        kind: hpc_compose::job::AnnotationKind::Triage,
        trigger: Some("phase.overrun".to_string()),
        summary: "Observed GPU energy during steady compute was [ref:energy].".to_string(),
        provenance: hpc_compose::job::ProvenanceClass::Inferred,
        model_id: Some("offline-fixture".to_string()),
        citations: vec![hpc_compose::job::AnnotationCitation {
            token: "energy".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/gpu_energy_wh".to_string(),
            provenance: hpc_compose::job::ProvenanceClass::Measured,
            resolved_value: serde_json::json!(expected_wh),
            formatted: format!("{expected_wh:.2} Wh"),
        }],
        tool_calls: vec![hpc_compose::job::AnnotationToolCallReceipt {
            call_id: "c1".to_string(),
            tool: "stats".to_string(),
            args_summary: "--summary --by-phase --node hkn0421".to_string(),
            payload_bytes: 256,
            included_log_text: false,
            result_sha256: Some("deadbeef".to_string()),
        }],
        draft: Some(hpc_compose::job::AnnotationDraftArtifact {
            kind: hpc_compose::job::DraftArtifactKind::Phases,
            yaml: "slurm:\n  phases: []\n".to_string(),
            verified_locally: true,
            verification_summary: Some("doctor phases matched cleanly".to_string()),
            cache_key: None,
        }),
        snooze_until_unix: None,
    };
    let bad_ann = hpc_compose::job::JobAnnotationRecord {
        id: "ann-bad".to_string(),
        summary: "Hallucinated energy was 999.9 Wh with no citation.".to_string(),
        citations: Vec::new(),
        ..valid_ann.clone()
    };
    let ann_path = job_root.join("annotations.jsonl");
    hpc_compose::job::append_annotation_jsonl(&ann_path, &valid_ann).expect("append valid");
    hpc_compose::job::append_annotation_jsonl(&ann_path, &bad_ann).expect("append bad");

    // 1. Default jobs export --report MUST omit annotations.jsonl.
    let def_bundle = proj.join("bundle-default");
    assert_success(&run_cli(
        proj,
        &[
            "jobs",
            "export",
            "-f",
            compose.to_str().unwrap(),
            "--job-id",
            "89001",
            "--out",
            def_bundle.to_str().unwrap(),
            "--report",
        ],
    ));
    assert!(
        !def_bundle
            .join(".hpc-compose/89001/annotations.jsonl")
            .exists()
    );
    let def_html = fs::read_to_string(def_bundle.join("report.html")).expect("default report");
    let def_data: Value = serde_json::from_str(extract_tag_inner(
        &def_html,
        "<script id=\"hpc-report-data\"",
        "</script>",
    ))
    .expect("default payload");
    assert!(
        def_data["model"].get("annotations").is_none(),
        "default report.html must omit annotations"
    );

    // 2. Opt-in jobs export --report --include-annotations seals & scrubs annotations.jsonl.
    let opt_bundle = proj.join("bundle-optin");
    assert_success(&run_cli(
        proj,
        &[
            "jobs",
            "export",
            "-f",
            compose.to_str().unwrap(),
            "--job-id",
            "89001",
            "--out",
            opt_bundle.to_str().unwrap(),
            "--report",
            "--include-annotations",
        ],
    ));
    assert!(
        opt_bundle
            .join(".hpc-compose/89001/annotations.jsonl")
            .exists()
    );
    assert_success(&run_cli(
        proj,
        &["jobs", "export", "--verify", opt_bundle.to_str().unwrap()],
    ));
    let opt_html = fs::read_to_string(opt_bundle.join("report.html")).expect("opt-in report");
    assert_zero_cdn_and_valid_csp(&opt_html);
    assert!(
        !opt_html.contains("hkn0421"),
        "raw hostname in annotations must be scrubbed before embedding"
    );
    let opt_data: Value = serde_json::from_str(extract_tag_inner(
        &opt_html,
        "<script id=\"hpc-report-data\"",
        "</script>",
    ))
    .expect("opt-in payload");
    let anns = opt_data["model"]["annotations"]
        .as_array()
        .expect("annotations array");
    assert_eq!(anns.len(), 2);
    assert_eq!(anns[0]["verification"]["valid"], true, "anns={anns:?}");
    assert_eq!(anns[1]["verification"]["valid"], false);
    assert_eq!(anns[1]["verification"]["unbound_numbers"][0], "999.9");
}

#[test]
fn test_cli_runs_drop_exactly_the_environment_names_the_cli_treats_as_credentials() {
    // The harness strips inherited credential-named variables (see
    // `clear_global_option_env`); its list must be the CLI's own list.
    let domain = include_str!("../src/domain.rs");
    let start = domain
        .find("const SENSITIVE_NAME_NEEDLES: &[&str] = &[")
        .expect("needle list in src/domain.rs");
    let end = start + domain[start..].find("];").expect("end of needle list");
    let cli_needles: Vec<&str> = domain[start..end].split('"').skip(1).step_by(2).collect();
    assert_eq!(cli_needles, SENSITIVE_ENV_NAME_NEEDLES);
}

#[test]
fn scoped_selection_down_and_clean_never_target_a_sibling_compose_file() {
    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let cache = safe_cache_dir();
    let compose = write_prepare_compose(root, cache.path());
    let sibling = root.join("sibling.yaml");
    fs::copy(&compose, &sibling).expect("sibling spec");
    let plan = runtime_plan(&compose);
    for (spec, id, submitted) in [
        (&compose, "70101", 1),
        (&compose, "70102", 2),
        (&sibling, "70103", 3),
    ] {
        let mut record =
            build_submission_record(spec, root, &root.join("job.sh"), &plan, id).expect("record");
        record.submitted_at = submitted;
        write_submission_record(&record).expect("write record");
    }

    let clean = run_cli(
        root,
        &[
            "clean",
            "--all",
            "--yes",
            "-f",
            "compose.yaml",
            "--format",
            "json",
        ],
    );
    assert_success(&clean);
    let report: Value = serde_json::from_slice(&clean.stdout).expect("clean report");
    assert_eq!(report["kept_job_ids"], serde_json::json!(["70102"]));
    assert_eq!(report["removed_job_ids"], serde_json::json!(["70101"]));

    let log = root.join("scancel.log");
    let scancel = write_fake_scancel(root, &log, true);
    let args = [
        "down",
        "-f",
        "compose.yaml",
        "--yes",
        "--scancel-bin",
        scancel.to_str().unwrap(),
    ];
    assert_success(&run_cli(root, &args));
    assert_eq!(fs::read_to_string(&log).unwrap().trim(), "70102");
    let missing = run_cli(root, &args);
    assert_failure(&missing);
    assert!(stderr_text(&missing).contains("no tracked job "));
    assert_eq!(fs::read_to_string(&log).unwrap().trim(), "70102");
    assert_eq!(
        load_submission_record(&sibling, None).unwrap().job_id,
        "70103"
    );
}

#[test]
fn scoped_selection_main_job_matches_across_status_stats_and_reports() {
    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let cache = safe_cache_dir();
    let compose = write_prepare_compose(root, cache.path());
    let plan = runtime_plan(&compose);
    let sibling = root.join("sibling.yaml");
    fs::copy(&compose, &sibling).expect("sibling spec");
    for (spec, id, submitted, kind) in [
        (&compose, "70201", 1, SubmissionKind::Main),
        (&compose, "70202", 2, SubmissionKind::Run),
        (&compose, "70203", 3, SubmissionKind::Notebook),
        (&sibling, "70204", 4, SubmissionKind::Main),
    ] {
        let mut record = build_submission_record_with_backend_and_options(
            spec,
            root,
            &root.join("job.sh"),
            &plan,
            id,
            SubmissionBackend::Local,
            &SubmissionRecordBuildOptions {
                kind,
                config_snapshot_yaml: Some(
                    "name: sample\nservices:\n  app:\n    image: busybox\n".into(),
                ),
                ..Default::default()
            },
        )
        .expect("record");
        record.submitted_at = submitted;
        write_submission_record(&record).expect("write record");
    }
    for command in ["status", "ps", "stats"] {
        let out = run_cli(root, &[command, "-f", "compose.yaml", "--format", "json"]);
        assert_success(&out);
        let response: Value = serde_json::from_slice(&out.stdout).expect("job output");
        let id = if command == "stats" {
            &response["job_id"]
        } else {
            &response["record"]["job_id"]
        };
        assert_eq!(id, "70201", "{command}");
    }
    let text = run_cli(root, &["stats", "-f", "compose.yaml", "--format", "text"]);
    assert_success(&text);
    assert!(stdout_text(&text).contains("70201"));
    let report = run_cli(
        root,
        &[
            "stats",
            "-f",
            "compose.yaml",
            "--html",
            "run.html",
            "--svg",
            "run.svg",
        ],
    );
    assert_success(&report);
    for path in ["run.html", "run.svg"] {
        let rendered = fs::read_to_string(root.join(path)).expect("rendered report");
        assert!(rendered.contains("Job 70201"), "{path}");
    }
    let explicit = run_cli(
        root,
        &[
            "stats",
            "-f",
            "compose.yaml",
            "--job-id",
            "70203",
            "--format",
            "json",
        ],
    );
    assert_success(&explicit);
    let response: Value = serde_json::from_slice(&explicit.stdout).expect("explicit stats");
    assert_eq!(response["job_id"], "70203");
}

#[test]
fn scoped_selection_offline_reports_do_not_probe_live_slurm() {
    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let cache = safe_cache_dir();
    let compose = write_prepare_compose(root, cache.path());
    let record = build_submission_record(
        &compose,
        root,
        &root.join("job.sh"),
        &runtime_plan(&compose),
        "70301",
    )
    .expect("tracked Slurm job");
    write_submission_record(&record).expect("write Slurm record");
    let calls = root.join("scheduler.calls");
    let tool = write_failing_tool(root, "scheduler", &calls);
    let tool = tool.to_str().unwrap();
    let report = run_cli(
        root,
        &[
            "stats",
            "-f",
            "compose.yaml",
            "--squeue-bin",
            tool,
            "--sacct-bin",
            tool,
            "--sstat-bin",
            tool,
            "--html",
            "run.html",
            "--svg",
            "run.svg",
        ],
    );
    assert!(
        !calls.exists(),
        "unexpected scheduler calls: {:?}",
        fs::read_to_string(calls)
    );
    assert_success(&report);
    for path in ["run.html", "run.svg"] {
        assert!(
            fs::read_to_string(root.join(path))
                .unwrap()
                .contains("Job 70301")
        );
    }
}

#[test]
fn scheduler_handoff_preserves_acknowledgement_and_reports_recovery_for_every_entry_point() {
    for entry in ["up", "service", "image", "notebook"] {
        for case in ["interrupted before", "interrupted after", "cannot persist"] {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path();
            let image = root.join("image.sqsh");
            fs::write(&image, "image").unwrap();
            let file = write_compose(
                root,
                "compose.yaml",
                &format!(
                    "services:\n  app:\n    image: {}\n    command: true-command\n",
                    image.display()
                ),
            );
            let sbatch = root.join("sbatch");
            let action = match case {
                "interrupted before" => "kill -INT $PPID\nexit 1",
                "interrupted after" => "echo 'Submitted batch job 75493'\nkill -INT $PPID\nexit 1",
                _ => "mkdir .hpc-compose/jobs/75493.json\necho 'Submitted batch job 75493'",
            };
            write_script(
                &sbatch,
                &format!(
                    "#!/bin/bash\nset -eu\ntest -r \"${{!#}}\"\nprintf '%s' \"${{!#}}\" > passed-script\n{action}\n"
                ),
            );
            let image = image.to_str().unwrap();
            let mut args = match entry {
                "up" => vec!["up", "--detach", "-f", file.to_str().unwrap()],
                "service" => vec!["run", "-f", file.to_str().unwrap()],
                "image" => vec!["run", "--image", image],
                _ => vec![
                    "notebook", "--image", image, "--kind", "jupyter", "--format", "json",
                ],
            };
            args.extend([
                "--no-preflight",
                "--skip-prepare",
                "--sbatch-bin",
                sbatch.to_str().unwrap(),
            ]);
            match entry {
                "service" => args.extend(["app", "--", "echo", "ok"]),
                "image" => args.extend(["--", "echo", "ok"]),
                _ => {}
            }
            let result = run_cli(root, &args);
            let stderr = stderr_text(&result);
            let label = format!("{entry} {case}: {stderr}");
            let staged = fs::read_to_string(root.join("passed-script"))
                .unwrap_or_else(|_| panic!("{label}"));
            assert!(!Path::new(&staged).exists(), "{label}");
            let record = root.join(".hpc-compose/jobs/75493.json");
            if case.starts_with("interrupted") {
                assert_eq!(result.status.code(), Some(130), "{label}");
                if case == "interrupted before" {
                    assert!(stderr.contains("squeue --me"), "{label}");
                    assert!(!record.exists(), "{label}");
                } else {
                    assert!(record.is_file(), "{label}");
                    assert!(
                        stderr.contains("75493")
                            && stderr.contains("watch")
                            && stderr.contains("cancel"),
                        "{label}"
                    );
                    assert!(
                        root.join(".hpc-compose/jobs/75493.sbatch").is_file(),
                        "{label}"
                    );
                }
            } else {
                assert!(
                    stderr.contains("accepted job 75493") && stderr.contains("scancel 75493"),
                    "{label}"
                );
                assert!(record.is_dir(), "{label}");
                assert_eq!(result.status.success(), entry == "up", "{label}");
            }
        }
    }
}

#[test]
fn explicit_spec_comparison_input_contains_only_the_redacted_snapshot_and_identity() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let file = write_compose(
        root,
        "compose.yaml",
        "runtime:\n  backend: host\nservices:\n  app:\n    environment:\n      LABEL: ${secret}\n    command: date\nsecrets:\n  secret:\n    env: TEST_COMPARE_KEY\n",
    );
    let sbatch = write_fake_sbatch(root);
    let submitted = run_cli_with_env(
        root,
        &[
            "up",
            "--detach",
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().unwrap(),
            "-f",
            file.to_str().unwrap(),
        ],
        &[("TEST_COMPARE_KEY", "private-canary-181")],
    );
    assert_success(&submitted);
    // A prior release could have left a literal under an ordinary label.
    let path = root.join(".hpc-compose/jobs/12345.json");
    let mut stored: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let snapshot = stored["config_snapshot_yaml"].as_str().unwrap();
    stored["config_snapshot_yaml"] = snapshot.replace("date", "historical-canary-555").into();
    assert!(
        stored["config_snapshot_yaml"]
            .as_str()
            .unwrap()
            .contains("historical-canary-555")
    );
    fs::write(&path, serde_json::to_vec(&stored).unwrap()).unwrap();
    let comparison = run_cli_with_env(
        root,
        &[
            "status",
            "-f",
            file.to_str().unwrap(),
            "--for-spec-diff",
            "--job-id",
            "12345",
            "--format",
            "json",
        ],
        &[("TEST_COMPARE_KEY", "changed-canary-666")],
    );
    assert_success(&comparison);
    let json: Value = serde_json::from_slice(&comparison.stdout).unwrap();
    let record = &json["record"];
    assert_eq!(json.as_object().unwrap().len(), 1);
    assert_eq!(record.as_object().unwrap().len(), 3);
    assert_eq!(record["job_id"], "12345");
    assert!(record["submitted_at"].is_number());
    assert!(
        record["comparison_yaml"]
            .as_str()
            .unwrap()
            .contains("<redacted>")
    );
    assert!(!stdout_text(&comparison).contains("canary-"));
}

#[test]
fn cancel_graceful_on_a_queued_job_explains_withdrawal_instead_of_waiting_for_a_supervisor() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            r#"
name: queued-demo
runtime:
  backend: host
slurm:
  cache_dir: {cache}
services:
  worker:
    command: ["sleep", "60"]
"#,
            cache = cache_dir.display(),
        ),
    );

    // Tracked Slurm job 66201 is still waiting in the queue, so no
    // supervisor runs that could act on a graceful stop request.
    let jobs_dir = root.join(".hpc-compose/jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    let record_str = serde_json::to_string_pretty(&serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "66201",
        "submitted_at": 1_765_000_000u64,
        "compose_file": compose.display().to_string(),
        "submit_dir": root.display().to_string(),
        "script_path": root.join("hpc-compose.sbatch").display().to_string(),
        "cache_dir": cache_dir.display().to_string(),
        "batch_log": root.join("slurm-66201.out").display().to_string(),
        "batch_log_managed": false,
        "service_logs": {
            "worker": root.join(".hpc-compose/66201/logs/worker.log").display().to_string()
        },
    }))
    .expect("record");
    fs::write(jobs_dir.join("66201.json"), &record_str).expect("write job record");
    fs::write(root.join(".hpc-compose/latest.json"), &record_str).expect("write latest");

    // `cancel` has no --squeue-bin, so the scheduler fakes come first on PATH.
    let bin_dir = root.join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "STATE=PENDING\nREASON=Priority\n").expect("squeue state");
    fs::write(&sacct_state, "PENDING\n").expect("sacct state");
    write_fake_squeue(&bin_dir, &squeue_state);
    write_fake_sacct(&bin_dir, &sacct_state);
    let path = format!(
        "{}:{}",
        bin_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let scancel_log = root.join("scancel.log");
    let scancel = write_fake_scancel(root, &scancel_log, true);

    for (verb, extra) in [("cancel", None), ("down", Some("--no-export"))] {
        let mut args = vec![
            verb,
            "--graceful",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "66201",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ];
        args.extend(extra);
        let started = std::time::Instant::now();
        let output = run_cli_with_env(root, &args, &[("PATH", path.as_str())]);
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "{verb} --graceful on a queued job must not wait for a supervisor"
        );
        assert_failure(&output);
        let stderr = stderr_text(&output);
        assert!(
            stderr.contains(
                "job 66201 is still queued (PENDING): no supervisor runs yet to stop it gracefully"
            ),
            "{verb}: {stderr}"
        );
        assert!(
            stderr.contains(&format!("hpc-compose {verb}"))
                && stderr.contains("--job-id 66201` (without --graceful)"),
            "{verb} names the withdrawal command: {stderr}"
        );
        assert!(
            !root.join(".hpc-compose/66201/control").exists(),
            "{verb}: no graceful stop request may be written for a queued job"
        );
        assert!(
            !scancel_log.exists(),
            "{verb}: the queued job is not withdrawn without being asked"
        );
        assert!(
            jobs_dir.join("66201.json").is_file(),
            "{verb}: the tracked record is kept"
        );
    }
}

/// Writes a compose file with one local-image service per name, tracks a
/// local job for it, and gives every service a non-empty log.
fn tracked_job_with_service_logs(dir: &Path, job_id: &str, services: &[&str]) -> PathBuf {
    let image = dir.join("local.sqsh");
    fs::write(&image, "sqsh").expect("image");
    let mut compose = format!(
        "slurm:\n  cache_dir: {}\nservices:\n",
        dir.join("cache").display()
    );
    for service in services {
        compose.push_str(&format!(
            "  {service}:\n    image: {}\n    command: /bin/true\n",
            image.display()
        ));
    }
    let compose = write_compose(dir, "compose.yaml", &compose);
    let plan = runtime_plan(&compose);
    let record = hpc_compose::job::build_submission_record_with_backend(
        &compose,
        dir,
        &dir.join("local.sh"),
        &plan,
        job_id,
        SubmissionBackend::Local,
    )
    .expect("record");
    for (service, log_path) in &record.service_logs {
        fs::create_dir_all(log_path.parent().expect("log parent")).expect("log dir");
        fs::write(log_path, format!("{service} ready\n")).expect("log");
    }
    write_submission_record(&record).expect("write record");
    compose
}

/// Environment variable that allows private tmux server tests to be skipped
/// on a machine without tmux; it takes effect when set to `1`.
const SKIP_TMUX_TESTS_ENV: &str = "HPC_COMPOSE_SKIP_TMUX_TESTS";

/// A tmux server on a private socket inside the test directory, reached
/// through a wrapper passed as `--tmux-bin`. The user's own tmux server is
/// never contacted, and the server is stopped when the guard drops.
#[derive(Debug)]
struct PrivateTmuxServer {
    wrapper: PathBuf,
}

impl PrivateTmuxServer {
    fn start(test_name: &str, dir: &Path) -> Option<Self> {
        let skip_allowed = std::env::var(SKIP_TMUX_TESTS_ENV).is_ok_and(|value| value == "1");
        // Write directly to process stderr rather than `eprintln!`: the test
        // harness suppresses macro output for passing tests, and a skipped
        // check must remain visible.
        Self::start_with("tmux", skip_allowed, &mut std::io::stderr(), test_name, dir)
    }

    fn start_with(
        tmux_program: &str,
        skip_allowed: bool,
        skip_notice: &mut dyn Write,
        test_name: &str,
        dir: &Path,
    ) -> Option<Self> {
        match Command::new(tmux_program).arg("-V").output() {
            Ok(output) if output.status.success() => {}
            Ok(output) => panic!(
                "{test_name}: `{tmux_program} -V` failed (status {:?}): {}",
                output.status.code(),
                stderr_text(&output)
            ),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if !skip_allowed {
                    panic!(
                        "tmux is required for the private tmux server tests: {test_name} runs \
                         `{tmux_program}`, which was not found on PATH. Install tmux, or set \
                         {SKIP_TMUX_TESTS_ENV}=1 to skip these tests on a machine without it."
                    );
                }
                let _ = writeln!(
                    skip_notice,
                    "skipped {test_name}: tmux (`{tmux_program}`) is not installed and \
                     {SKIP_TMUX_TESTS_ENV}=1 is set, so this private tmux server check did not run"
                );
                return None;
            }
            Err(err) => panic!("{test_name}: failed to start `{tmux_program}`: {err}"),
        }
        let socket = dir.join("tmux.sock");
        let wrapper = dir.join("tmux-private");
        write_script(
            &wrapper,
            &format!(
                "#!/bin/sh\nunset TMUX\nexec {} -S {} -f /dev/null \"$@\"\n",
                shell_quote(tmux_program),
                shell_quote(socket.to_str().expect("socket path"))
            ),
        );
        Some(Self { wrapper })
    }

    fn bin(&self) -> &str {
        self.wrapper.to_str().expect("wrapper path")
    }

    fn query(&self, args: &[&str]) -> String {
        let output = Command::new(&self.wrapper)
            .args(args)
            .output()
            .expect("run private tmux");
        assert!(
            output.status.success(),
            "private tmux query {:?} failed (status {:?}): {}",
            args,
            output.status.code(),
            stderr_text(&output)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }
}

impl Drop for PrivateTmuxServer {
    fn drop(&mut self) {
        let _ = Command::new(&self.wrapper).arg("kill-server").output();
    }
}

fn logs_tmux(cwd: &Path, compose: &Path, tmux_bin: &str, extra: &[&str]) -> std::process::Output {
    let mut args = vec![
        "logs",
        "--tmux",
        "-f",
        compose.to_str().expect("compose path"),
        "--tmux-bin",
        tmux_bin,
        "--no-attach",
    ];
    args.extend_from_slice(extra);
    run_cli(cwd, &args)
}

#[test]
fn logs_tmux_refuses_to_reuse_or_offer_to_stop_a_session_it_did_not_open() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tracked_job_with_service_logs(tmpdir.path(), "local-tmux-foreign", &["api"]);
    // An unrelated session named `analysis` exists and carries no tag.
    let calls_log = tmpdir.path().join("tmux-calls.log");
    let tmux = tmpdir.path().join("tmux-foreign");
    write_script(
        &tmux,
        &format!(
            r#"#!/bin/bash
printf '%s\n' "$*" >> '{}'
case "${{1:-}}" in
  -V) echo "tmux 3.4" ;;
  has-session) [ "$3" = "=analysis" ] ;;
esac
"#,
            calls_log.display()
        ),
    );
    let output = logs_tmux(
        tmpdir.path(),
        &compose,
        tmux.to_str().expect("tmux"),
        &["--session", "analysis"],
    );
    assert_failure(&output);
    let stderr = stderr_text(&output);
    assert!(stderr.contains("was not opened by hpc-compose"), "{stderr}");
    assert!(stderr.contains("--session analysis-2"), "{stderr}");
    let printed = format!("{}{stderr}", stdout_text(&output));
    assert!(!printed.contains("kill-session"), "{printed}");
    let calls = fs::read_to_string(calls_log).expect("calls");
    for forbidden in ["new-session", "split-window", "set-option", "kill-session"] {
        assert!(!calls.contains(forbidden), "{forbidden} ran:\n{calls}");
    }
}

#[test]
fn logs_tmux_closes_a_partly_built_dashboard_when_a_pane_cannot_open() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tracked_job_with_service_logs(
        tmpdir.path(),
        "local-tmux-partial",
        &["api", "cache", "worker"],
    );
    let calls_log = tmpdir.path().join("tmux-calls.log");
    let tmux = tmpdir.path().join("tmux-no-space");
    write_script(
        &tmux,
        &format!(
            r#"#!/bin/bash
printf '%s\n' "$*" >> '{}'
case "${{1:-}}" in
  -V) echo "tmux 3.4" ;;
  has-session) exit 1 ;;
  split-window) echo "no space for new pane" >&2; exit 1 ;;
esac
"#,
            calls_log.display()
        ),
    );
    let output = logs_tmux(tmpdir.path(), &compose, tmux.to_str().expect("tmux"), &[]);
    assert_failure(&output);
    let stderr = stderr_text(&output);
    assert!(stderr.contains("partial session was closed"), "{stderr}");
    assert!(stderr.contains("no space for new pane"), "{stderr}");
    let calls = fs::read_to_string(calls_log).expect("calls");
    assert!(
        calls.contains("kill-session -t =hpc-compose-local-tmux-partial"),
        "{calls}"
    );
}

#[test]
fn logs_tmux_reuses_only_an_identical_dashboard_on_a_private_server() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let Some(server) = PrivateTmuxServer::start(
        "cli_runtime::logs_tmux_reuses_only_an_identical_dashboard_on_a_private_server",
        tmpdir.path(),
    ) else {
        return;
    };
    let compose =
        tracked_job_with_service_logs(tmpdir.path(), "local-tmux-reuse", &["cache", "inference"]);
    let cwd = tmpdir.path();
    let session = ["--session", "dash"];
    let open = |extra: &[&str]| {
        let mut args = session.to_vec();
        args.extend_from_slice(extra);
        logs_tmux(cwd, &compose, server.bin(), &args)
    };
    let titles = || {
        server.query(&[
            "list-panes",
            "-s",
            "-t",
            "=dash",
            "-F",
            "#{pane_title}|#{pane_start_command}",
        ])
    };

    let first = open(&["--service", "cache", "--lines", "3"]);
    assert_success(&first);
    let stdout = stdout_text(&first);
    assert!(stdout.contains("tmux session: dash"), "{stdout}");
    assert!(stdout.contains("kill-session -t '=dash'"), "{stdout}");
    let shown = titles();
    assert_eq!(shown.lines().count(), 1, "{shown}");
    assert!(
        shown.starts_with("cache (job local-tmux-reuse)|"),
        "{shown}"
    );
    assert!(shown.contains("tail -n 3 -F"), "{shown}");

    // A different service and tail length under the same name is refused and
    // leaves the existing dashboard as it was.
    let other = open(&["--service", "inference", "--lines", "9"]);
    assert_failure(&other);
    let stderr = stderr_text(&other);
    assert!(
        stderr.contains("already shows other logs (job local-tmux-reuse: cache; last 3 lines)"),
        "{stderr}"
    );
    assert!(
        stderr.contains("this request is for job local-tmux-reuse: inference; last 9 lines"),
        "{stderr}"
    );
    assert!(stderr.contains("--session dash-2"), "{stderr}");
    assert_eq!(titles(), shown);

    // The identical request attaches to the same dashboard without new panes.
    assert_success(&open(&["--service", "cache", "--lines", "3"]));
    assert_eq!(titles(), shown);
}

#[test]
fn logs_tmux_keeps_every_pane_usable_for_many_services_on_a_private_server() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let Some(server) = PrivateTmuxServer::start(
        "cli_runtime::logs_tmux_keeps_every_pane_usable_for_many_services_on_a_private_server",
        tmpdir.path(),
    ) else {
        return;
    };
    let services: Vec<String> = (1..=14).map(|n| format!("svc{n:02}")).collect();
    let names: Vec<&str> = services.iter().map(String::as_str).collect();
    let compose = tracked_job_with_service_logs(tmpdir.path(), "local-tmux-many", &names);
    let cwd = tmpdir.path();
    let session = "hpc-compose-local-tmux-many";

    let output = logs_tmux(cwd, &compose, server.bin(), &[]);
    assert_success(&output);
    let panes = server.query(&[
        "list-panes",
        "-s",
        "-t",
        &format!("={session}"),
        "-F",
        "#{window_name}|#{pane_title}|#{pane_width}|#{pane_height}",
    ]);
    let rows: Vec<Vec<&str>> = panes
        .lines()
        .map(|line| line.split('|').collect())
        .collect();
    assert_eq!(rows.len(), 14, "{panes}");
    let mut titled: Vec<&str> = rows.iter().map(|row| row[1]).collect();
    titled.sort_unstable();
    let expected: Vec<String> = services
        .iter()
        .map(|service| format!("{service} (job local-tmux-many)"))
        .collect();
    assert_eq!(titled, expected, "{panes}");
    let mut per_window: BTreeMap<&str, usize> = BTreeMap::new();
    for row in &rows {
        *per_window.entry(row[0]).or_default() += 1;
        let (width, height): (u32, u32) = (row[2].parse().unwrap(), row[3].parse().unwrap());
        assert!(
            width >= 20 && height >= 5,
            "pane too small: {row:?}\n{panes}"
        );
    }
    assert_eq!(
        per_window,
        BTreeMap::from([("logs", 6), ("logs-2", 6), ("logs-3", 2)]),
        "{panes}"
    );

    // An identical request reuses the complete dashboard...
    assert_success(&logs_tmux(cwd, &compose, server.bin(), &[]));
    // ...but once a pane is closed it is reported as incomplete.
    let first_pane = server.query(&[
        "list-panes",
        "-t",
        &format!("={session}:logs"),
        "-F",
        "#{pane_id}",
    ]);
    server.query(&["kill-pane", "-t", first_pane.lines().next().expect("pane")]);
    let incomplete = logs_tmux(cwd, &compose, server.bin(), &[]);
    assert_failure(&incomplete);
    let stderr = stderr_text(&incomplete);
    assert!(stderr.contains("shows 13 of 14 log panes"), "{stderr}");
}

#[test]
fn private_tmux_server_requires_explicit_skip_quotes_socket_and_checks_query_status() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = "hpc-compose-test-tmux-that-is-not-installed";

    let mut notice = Vec::new();
    assert!(
        PrivateTmuxServer::start_with(
            missing,
            true,
            &mut notice,
            "cli_runtime::sample_tmux_test",
            tmpdir.path(),
        )
        .is_none(),
        "a missing tmux program is skipped when skipping was explicitly requested"
    );
    let notice = String::from_utf8(notice).expect("utf8");
    assert_eq!(notice.lines().count(), 1, "{notice}");
    assert!(
        notice.starts_with("skipped cli_runtime::sample_tmux_test: ")
            && notice.contains("HPC_COMPOSE_SKIP_TMUX_TESTS=1")
            && notice.ends_with('\n'),
        "{notice}"
    );

    let mut notice_on_failure = Vec::new();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        PrivateTmuxServer::start_with(
            missing,
            false,
            &mut notice_on_failure,
            "cli_runtime::sample_tmux_test",
            tmpdir.path(),
        )
    }))
    .expect_err("a missing tmux program fails the test when skipping was not requested");
    assert!(notice_on_failure.is_empty());
    let message = panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|text| text.to_string()))
        .unwrap_or_default();
    for expected in [
        "tmux is required for the private tmux server tests",
        "cli_runtime::sample_tmux_test",
        "HPC_COMPOSE_SKIP_TMUX_TESTS=1",
    ] {
        assert!(message.contains(expected), "{expected}: {message}");
    }
    assert_eq!(SKIP_TMUX_TESTS_ENV, "HPC_COMPOSE_SKIP_TMUX_TESTS");

    let quoted_dir = tmpdir.path().join("it's a socket dir");
    fs::create_dir_all(&quoted_dir).expect("quoted dir");
    let fake_tmux = quoted_dir.join("fake-tmux");
    write_script(
        &fake_tmux,
        r#"#!/bin/sh
if [ "${1:-}" = "-V" ]; then
  echo "tmux 3.4"
  exit 0
fi
if [ -n "${TMUX:-}" ]; then
  echo "TMUX must be unset" >&2
  exit 9
fi
if [ "${1:-}" = "-S" ]; then
  sock="$2"
  shift 2
fi
if [ "${1:-}" = "-f" ]; then
  shift 2
fi
case "${1:-}" in
  ok)
    printf 'sock=%s\n' "$sock"
    ;;
  kill-server)
    exit 0
    ;;
  fail)
    echo "simulated tmux failure" >&2
    exit 7
    ;;
esac
"#,
    );
    let mut ignored_notice = Vec::new();
    let server = PrivateTmuxServer::start_with(
        fake_tmux.to_str().expect("fake tmux"),
        false,
        &mut ignored_notice,
        "cli_runtime::fake_tmux_test",
        &quoted_dir,
    )
    .expect("fake tmux server");
    let wrapper_text = read_script_body(&server.wrapper);
    assert!(wrapper_text.contains("unset TMUX"), "{wrapper_text}");
    let out = server.query(&["ok"]);
    assert_eq!(
        out.trim(),
        format!("sock={}", quoted_dir.join("tmux.sock").display())
    );
    let query_panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        server.query(&["fail"]);
    }))
    .expect_err("non-zero tmux query status must fail the test");
    let query_msg = query_panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            query_panic
                .downcast_ref::<&str>()
                .map(|text| text.to_string())
        })
        .unwrap_or_default();
    assert!(
        query_msg.contains("simulated tmux failure"),
        "expected stderr in panic message: {query_msg}"
    );
}

#[test]
fn write_fake_watch_sbatch_uses_distinct_scripts_per_job_id() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    let first = write_fake_watch_sbatch(
        tmpdir.path(),
        "77001",
        &squeue_state,
        &sacct_state,
        "COMPLETED",
        "done 1",
        false,
    );
    let second = write_fake_watch_sbatch(
        tmpdir.path(),
        "77002",
        &squeue_state,
        &sacct_state,
        "COMPLETED",
        "done 2",
        false,
    );
    assert_ne!(first, second);
    let first_body = read_script_body(&first);
    let second_body = read_script_body(&second);
    assert!(
        first_body.contains("Submitted batch job 77001"),
        "{first_body}"
    );
    assert!(
        second_body.contains("Submitted batch job 77002"),
        "{second_body}"
    );
}

/// The default text of these commands fits on a small terminal; the rest is
/// one `-v` away.
#[test]
fn default_reports_of_a_finished_job_stay_within_twenty_lines() {
    let fixture = repo_root().join("tests/fixtures/run-receipts");
    let show = |args: &[&str]| {
        let mut all = vec!["--offline"];
        all.extend(args);
        all.extend(["--archive-root", ".", "--job-id", "205"]);
        let output = run_cli(&fixture, &all);
        assert_success(&output);
        stdout_text(&output)
    };
    for command in ["status", "stats", "debug"] {
        let text = show(&[command]);
        assert!(text.lines().count() <= 20, "{command}:\n{text}");
        assert!(
            show(&["-v", command]).lines().count() > text.lines().count(),
            "-v adds to {command}"
        );
    }
    assert_eq!(show(&["stats"]), show(&["stats", "--summary"]));
    let stats = show(&["stats"]);
    assert!(stats.contains("\nRequested vs used:\n"), "{stats}");
    for hidden in ["Host facts:", "Watchdog:", "Telemetry:", "Steps:"] {
        assert!(!stats.contains(hidden), "{hidden}\n{stats}");
    }
}

#[test]
fn review_remediation_cli_outputs_stats_events_debug_and_trailing_jobs_comma() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
    let fixture_arg = fixture.to_str().expect("fixture path");

    // 1. ANA-09: default `stats` (no `--summary`) on a finished archived job shows Summary
    //    as primary display, relabels post-run GPU snapshot, and renames MEM BANDWIDTH %.
    let default_stats = run_cli(
        &fixture,
        &[
            "--offline",
            "-v",
            "stats",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
        ],
    );
    assert_success(&default_stats);
    let stats_stdout = stdout_text(&default_stats);
    assert!(stats_stdout.contains("\nSummary:\n"), "{stats_stdout}");
    assert!(
        stats_stdout.contains("Last sample (after the work ended)"),
        "{stats_stdout}"
    );
    assert!(stats_stdout.contains("MEM BANDWIDTH %"), "{stats_stdout}");
    assert!(!stats_stdout.contains("MEM UTIL %"), "{stats_stdout}");
    assert!(!stats_stdout.contains("TRES USAGE"), "{stats_stdout}");
    assert!(
        stats_stdout.contains("from saved files; Slurm not asked"),
        "{stats_stdout}"
    );
    assert!(
        stats_stdout.find("\nSummary:\n") < stats_stdout.find("Last sample (after the work ended)"),
        "{stats_stdout}"
    );

    // 2. ANA-27: `stats --summary --format csv` emits metric,value,unit,notes;
    //    `stats --accounting` offline emits explicit sacct note;
    //    `stats --window` prints window length and omits full-run queue wait / time to ready.
    let summary_csv = run_cli(
        &fixture,
        &[
            "--offline",
            "stats",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
            "--summary",
            "--format",
            "csv",
        ],
    );
    assert_success(&summary_csv);
    let csv_stdout = stdout_text(&summary_csv);
    assert!(
        csv_stdout.starts_with("metric,value,unit,notes\n"),
        "{csv_stdout}"
    );
    assert!(csv_stdout.contains("\"gpu_energy_wh\""), "{csv_stdout}");

    let offline_acct = run_cli(
        &fixture,
        &[
            "--offline",
            "stats",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
            "--accounting",
        ],
    );
    assert_success(&offline_acct);
    assert!(
        stdout_text(&offline_acct).contains("accounting needs sacct (not available offline)"),
        "{}",
        stdout_text(&offline_acct)
    );

    let windowed_stats = run_cli(
        &fixture,
        &[
            "--offline",
            "stats",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
            "--window",
            "1797521200..1797521260",
        ],
    );
    assert_success(&windowed_stats);
    let win_stdout = stdout_text(&windowed_stats);
    assert_eq!(
        kv_value(&win_stdout, "window length").as_deref(),
        Some("1m"),
        "{win_stdout}"
    );
    assert!(kv_value(&win_stdout, "wall time").is_none(), "{win_stdout}");
    assert!(
        kv_value(&win_stdout, "queue wait").is_none(),
        "{win_stdout}"
    );
    assert!(
        kv_value(&win_stdout, "time to ready").is_none(),
        "{win_stdout}"
    );

    // 3. ANA-26: `events` text output uses relative elapsed + UTC clock + delta and hides
    //    log_offset unless `-v` is passed.
    let ev_plain = run_cli(
        &fixture,
        &[
            "--offline",
            "events",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
        ],
    );
    assert_success(&ev_plain);
    let ev_plain_out = stdout_text(&ev_plain);
    assert!(ev_plain_out.contains("+0:"), "{ev_plain_out}");
    assert!(ev_plain_out.contains("Z"), "{ev_plain_out}");
    assert!(!ev_plain_out.contains("log_offset="), "{ev_plain_out}");

    let ev_verbose = run_cli(
        &fixture,
        &[
            "--offline",
            "-v",
            "events",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
        ],
    );
    assert_success(&ev_verbose);
    assert!(
        stdout_text(&ev_verbose).contains("log_offset="),
        "{}",
        stdout_text(&ev_verbose)
    );

    // 4. ANA-17: `debug --archive-root` on a completed archived job without logs explains
    //    log omission, suggests `stats ... --receipt`, and does not duplicate job header/tables.
    let dbg = run_cli(
        &fixture,
        &[
            "--offline",
            "-v",
            "debug",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
        ],
    );
    assert_success(&dbg);
    let dbg_stdout = stdout_text(&dbg);
    assert_eq!(
        dbg_stdout.matches("not part of this export").count(),
        1,
        "the missing logs are explained once:\n{dbg_stdout}"
    );
    assert!(!dbg_stdout.contains("not created yet"), "{dbg_stdout}");
    assert!(
        !dbg_stdout.contains("the job may not have started"),
        "{dbg_stdout}"
    );
    assert!(dbg_stdout.contains("--receipt"), "{dbg_stdout}");
    assert_eq!(
        dbg_stdout.matches("Job 205  ").count(),
        1,
        "debug must not print duplicate job headers:\n{dbg_stdout}"
    );
    assert!(
        !dbg_stdout.contains("Per-service state:"),
        "debug must not duplicate the service table:\n{dbg_stdout}"
    );

    // 5. ANA-05: pairwise `diff A B` renders Exit status + Metrics with runtime and energy.
    let pair = run_cli(
        &fixture,
        &[
            "--offline",
            "diff",
            "--archive-root",
            fixture_arg,
            "194",
            "205",
        ],
    );
    assert_success(&pair);
    let pair_stdout = stdout_text(&pair);
    assert!(pair_stdout.contains("\nExit status:\n"), "{pair_stdout}");
    assert!(!pair_stdout.contains("\nOutcome:\n"), "{pair_stdout}");
    assert!(pair_stdout.contains("\nMetrics:\n"), "{pair_stdout}");
    assert!(pair_stdout.contains("wall time"), "{pair_stdout}");

    // 6. VIS-25: `--jobs 194,205,` trims trailing comma cleanly; `--jobs ","` exits 2.
    let trailing = run_cli(
        &fixture,
        &[
            "--offline",
            "diff",
            "--archive-root",
            fixture_arg,
            "--jobs",
            "194,205,",
        ],
    );
    assert_success(&trailing);
    let empty_jobs = run_cli(
        &fixture,
        &[
            "--offline",
            "diff",
            "--archive-root",
            fixture_arg,
            "--jobs",
            ",",
        ],
    );
    assert_eq!(empty_jobs.status.code(), Some(2));
    assert!(
        stderr_text(&empty_jobs).contains("--jobs: empty job id after ','"),
        "{}",
        stderr_text(&empty_jobs)
    );
}

#[test]
fn offline_status_and_debug_verdict_and_duplicate_up_warning_work_end_to_end() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_marker = tmpdir.path().join("squeue-ran.marker");
    let squeue_running = tmpdir.path().join("squeue-running");
    write_script(
        &squeue_running,
        &format!(
            "#!/bin/bash\nset -euo pipefail\ntouch '{}'\necho 'RUNNING|None|N/A'\n",
            squeue_marker.display()
        ),
    );
    let sacct_empty = tmpdir.path().join("sacct-empty");
    write_script(&sacct_empty, "#!/bin/bash\nset -euo pipefail\nexit 0\n");

    // Submit first job (12345).
    let submit1 = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--skip-prepare",
            "--no-preflight",
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--sbatch-bin",
            sbatch.to_str().expect("sbatch"),
        ],
    );
    assert_success(&submit1);

    // CLI-18: `--offline status` must succeed locally without calling squeue.
    let offline_status = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "status",
            "--squeue-bin",
            squeue_running.to_str().expect("squeue"),
            "--sacct-bin",
            sacct_empty.to_str().expect("sacct"),
        ],
    );
    assert_success(&offline_status);
    let status_out = stdout_text(&offline_status);
    assert!(
        status_out.contains("scheduler not queried (--offline)"),
        "{status_out}"
    );
    assert!(
        !squeue_marker.exists(),
        "--offline status must not invoke squeue"
    );

    // CLI-21: submitting a second job while 12345 is still RUNNING warns on
    // non-TTY stderr and mentions `hpc-compose watch`.
    let sbatch2 = tmpdir.path().join("sbatch2");
    write_script(
        &sbatch2,
        "#!/bin/bash\nset -euo pipefail\necho 'Submitted batch job 12346'\n",
    );
    let submit2 = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--skip-prepare",
            "--no-preflight",
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--sbatch-bin",
            sbatch2.to_str().expect("sbatch2"),
            "--squeue-bin",
            squeue_running.to_str().expect("squeue"),
            "--sacct-bin",
            sacct_empty.to_str().expect("sacct"),
        ],
    );
    assert_success(&submit2);
    let submit2_err = stderr_text(&submit2);
    assert!(
        submit2_err.contains("Job 12345 for this spec is still RUNNING"),
        "{submit2_err}"
    );
    assert!(submit2_err.contains("hpc-compose watch"), "{submit2_err}");

    // CLI-20: `debug` leads with a concise Verdict line and prints `compose file:` once.
    let sacct_done = tmpdir.path().join("sacct-done");
    write_script(
        &sacct_done,
        "#!/bin/bash\nset -euo pipefail\necho 'COMPLETED|2026-01-01T00:00:00|2026-01-01T00:00:05|None'\n",
    );
    let squeue_empty = tmpdir.path().join("squeue-empty");
    write_script(&squeue_empty, "#!/bin/bash\nset -euo pipefail\nexit 0\n");
    let debug = run_cli(
        tmpdir.path(),
        &[
            "debug",
            "--job-id",
            "12346",
            "--squeue-bin",
            squeue_empty.to_str().expect("squeue"),
            "--sacct-bin",
            sacct_done.to_str().expect("sacct"),
        ],
    );
    assert_success(&debug);
    let debug_out = stdout_text(&debug);
    assert!(
        debug_out.starts_with("Verdict: job 12346 completed normally"),
        "expected Verdict on line 1:\n{debug_out}"
    );
    // Nothing failed: the verdict and one next step are the whole answer.
    assert_eq!(debug_out.lines().count(), 2, "{debug_out}");
    assert!(
        debug_out.contains("\nNext: hpc-compose stats") && debug_out.contains("--receipt"),
        "{debug_out}"
    );
    let full = run_cli(
        tmpdir.path(),
        &[
            "-v",
            "debug",
            "--job-id",
            "12346",
            "--squeue-bin",
            squeue_empty.to_str().expect("squeue"),
            "--sacct-bin",
            sacct_done.to_str().expect("sacct"),
        ],
    );
    assert_success(&full);
    let full = stdout_text(&full);
    assert_eq!(
        full.matches("compose file:").count(),
        1,
        "compose file should appear only once in debug output:\n{full}"
    );
    let _ = compose;
}

#[test]
fn install_script_prints_export_path_completions_quickstart_and_shadow_warning() {
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let dist = tmpdir.path().join("dist");
    let stage = tmpdir.path().join("stage");
    fs::create_dir_all(&dist).expect("dist");
    fs::create_dir_all(&stage).expect("stage");

    let fake_bin = stage.join("hpc-compose");
    fs::write(&fake_bin, "#!/bin/sh\necho hpc-compose 0.0.0-test\n").expect("fake bin");
    let mut perms = fs::metadata(&fake_bin).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&fake_bin, perms).expect("chmod");

    let target = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => "x86_64-unknown-linux-musl",
        ("linux", "aarch64") => "aarch64-unknown-linux-musl",
        ("macos", "x86_64") => "x86_64-apple-darwin",
        ("macos", "aarch64") => "aarch64-apple-darwin",
        (os, arch) => panic!("unsupported platform: {os} {arch}"),
    };
    let version = "v0.0.0-cli33";
    let asset = format!("hpc-compose-{version}-{target}.tar.gz");
    let archive = dist.join(&asset);
    let tar_status = std::process::Command::new("tar")
        .args([
            "-C",
            stage.to_str().unwrap(),
            "-czf",
            archive.to_str().unwrap(),
            "hpc-compose",
        ])
        .status()
        .expect("tar");
    assert!(tar_status.success());
    let digest = hex::encode(Sha256::digest(fs::read(&archive).expect("read archive")));
    fs::write(
        dist.join(format!("{asset}.sha256")),
        format!("{digest}  {asset}\n"),
    )
    .expect("sha256");

    let install_dir = tmpdir.path().join("install/bin");
    fs::create_dir_all(&install_dir).expect("install_dir");
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("install.sh");

    // Case 1: install_dir not on PATH -> copy-paste export PATH, completions, quickstart.
    let out1 = std::process::Command::new("sh")
        .arg(&script)
        .env("HPC_COMPOSE_BASE_URL", format!("file://{}", dist.display()))
        .env("HPC_COMPOSE_VERSION", version)
        .env("HPC_COMPOSE_INSTALL_DIR", &install_dir)
        .env("SHELL", "/bin/zsh")
        .output()
        .expect("run install.sh");
    assert!(out1.status.success(), "{}", stderr_text(&out1));
    let err1 = stderr_text(&out1);
    assert!(
        err1.contains(&format!("export PATH=\"{}:$PATH\"", install_dir.display())),
        "{err1}"
    );
    assert!(err1.contains("hpc-compose completions zsh"), "{err1}");
    assert!(err1.contains("quickstart.html"), "{err1}");

    // Case 2: an older binary earlier on PATH triggers shadowing warning.
    let shadow_dir = tmpdir.path().join("shadow/bin");
    fs::create_dir_all(&shadow_dir).expect("shadow_dir");
    let shadow_bin = shadow_dir.join("hpc-compose");
    fs::write(&shadow_bin, "#!/bin/sh\nexit 0\n").expect("shadow bin");
    let mut shadow_perms = fs::metadata(&shadow_bin).expect("meta").permissions();
    shadow_perms.set_mode(0o755);
    fs::set_permissions(&shadow_bin, shadow_perms).expect("chmod");
    let path_env = format!(
        "{}:{}:{}",
        shadow_dir.display(),
        install_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let out2 = std::process::Command::new("sh")
        .arg(&script)
        .env("HPC_COMPOSE_BASE_URL", format!("file://{}", dist.display()))
        .env("HPC_COMPOSE_VERSION", version)
        .env("HPC_COMPOSE_INSTALL_DIR", &install_dir)
        .env("PATH", &path_env)
        .output()
        .expect("run install.sh shadowed");
    assert!(out2.status.success(), "{}", stderr_text(&out2));
    let err2 = stderr_text(&out2);
    assert!(
        err2.contains("warning: another hpc-compose earlier on PATH"),
        "{err2}"
    );
    assert!(err2.contains(&shadow_bin.display().to_string()), "{err2}");
}

#[test]
fn up_dry_run_reports_allocation_ceiling_for_timed_resource_request() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        format!(
            concat!(
                "version: \"2\"\n",
                "name: ceiling-preview\n",
                "slurm:\n",
                "  cache_dir: {}\n",
                "  time: \"02:00:00\"\n",
                "  gpus: 2\n",
                "  cpus_per_task: 8\n",
                "services:\n",
                "  train:\n",
                "    image: python:3.12\n",
                "    command: [\"echo\", \"hi\"]\n",
            ),
            cache.path().display()
        ),
    )
    .expect("compose");

    let out = run_cli(
        tmpdir.path(),
        &[
            "--offline",
            "up",
            "--dry-run",
            "-f",
            compose.to_str().expect("compose"),
        ],
    );
    assert_success(&out);
    let combined = format!("{}\n{}", stdout_text(&out), stderr_text(&out));
    assert!(
        combined.contains("ceiling:")
            && combined.contains("at most ")
            && combined.contains("(if it runs to the limit)"),
        "expected allocation ceiling in dry-run preview:\n{combined}"
    );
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

#[test]
fn test_submit_dev_cluster_forwards_all_options_and_enforces_usage_errors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let log = write_fake_devcluster_checkout(root, 0);
    let cache_dir = root.join("cache");
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            concat!(
                "name: dev-cluster-full\n",
                "runtime:\n  backend: host\n",
                "slurm:\n  cache_dir: {}\n",
                "services:\n  app:\n    command: /bin/true\n",
            ),
            cache_dir.display()
        ),
    );
    let overlay = write_compose(
        root,
        "overlay.yaml",
        "services:\n  app:\n    environment:\n      EXTRA: '1'\n",
    );
    let settings = root.join("settings.toml");
    fs::write(
        &settings,
        "[profiles.dev]\n[profiles.dev.binaries]\nsbatch = \"sbatch\"\n",
    )
    .expect("settings");
    let script_out = root.join("out.sbatch");

    let output = run_cli(
        root,
        &[
            "--quiet",
            "--settings-file",
            settings.to_str().expect("settings path"),
            "--profile",
            "dev",
            "test",
            "--submit",
            "--dev-cluster",
            "--time",
            "00:03:00",
            "--timeout",
            "55s",
            "--script-out",
            script_out.to_str().expect("script out"),
            "--wrap",
            "app=echo",
            "--keep-failed-prep",
            "--skip-prepare",
            "--force-rebuild",
            "--no-preflight",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("compose"),
            "-f",
            overlay.to_str().expect("overlay"),
        ],
    );
    assert_success(&output);
    let logged = fs::read_to_string(&log).expect("devcluster log");
    let canonical_root = fs::canonicalize(root).expect("canonical root");
    assert!(
        logged.contains(&format!("up <--project> <{}>", canonical_root.display())),
        "{logged}"
    );
    for expected in [
        "<--quiet>",
        "<--settings-file> </workspace/settings.toml>",
        "<--profile> <dev>",
        "<test> <--submit> <--time> <00:03:00> <--timeout> <55s>",
        "<-f> </workspace/compose.yaml>",
        "<-f> </workspace/overlay.yaml>",
        "<--script-out> </workspace/out.sbatch>",
        "<--wrap> <app=echo>",
        "<--keep-failed-prep>",
        "<--skip-prepare>",
        "<--force-rebuild>",
        "<--no-preflight>",
        "<--format> <json>",
    ] {
        assert!(
            logged.contains(expected),
            "missing '{expected}' in:\n{logged}"
        );
    }
    assert!(!logged.contains("--dev-cluster"), "{logged}");

    // Out-of-tree --script-out must be rejected before invoking devcluster.sh.
    let outside_dir = tempfile::tempdir().expect("outside tempdir");
    let outside_script = outside_dir.path().join("outside.sbatch");
    let oot = run_cli(
        root,
        &[
            "test",
            "--submit",
            "--dev-cluster",
            "--script-out",
            outside_script.to_str().expect("outside script"),
            "-f",
            compose.to_str().expect("compose"),
        ],
    );
    assert_failure(&oot);
    assert!(
        stderr_text(&oot).contains("--script-out"),
        "{}",
        stderr_text(&oot)
    );

    // Usage errors (exit code 2).
    let usage_cases: &[(&[&str], &str)] = &[
        (&["test", "--dev-cluster", "-f", "compose.yaml"], "--submit"),
        (
            &["test", "-f", "compose.yaml"],
            "test requires exactly one execution mode",
        ),
        (
            &["test", "--local", "--submit", "-f", "compose.yaml"],
            "--local",
        ),
        (
            &[
                "test",
                "--submit",
                "--preemption-grace",
                "5s",
                "-f",
                "compose.yaml",
            ],
            "--preemption-grace",
        ),
        (
            &[
                "test",
                "--preemption",
                "--dev-cluster",
                "-f",
                "compose.yaml",
            ],
            "--submit",
        ),
    ];
    for (args, needle) in usage_cases {
        let out = run_cli(root, args);
        assert_eq!(
            out.status.code(),
            Some(2),
            "expected usage exit 2 for {args:?}, stderr: {}",
            stderr_text(&out)
        );
        assert!(
            stderr_text(&out).contains(needle),
            "expected '{needle}' in stderr for {args:?}: {}",
            stderr_text(&out)
        );
    }
}

#[test]
fn test_preemption_runs_end_to_end_with_stateful_fake_slurm_and_handles_timeout_cancellation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let resume_dir = root.join("resume");
    fs::create_dir_all(&resume_dir).expect("resume dir");
    let fake_bin = root.join("bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");

    let compose_body = |cache: &Path, resume: &Path| {
        format!(
            concat!(
                "name: preemption-e2e\n",
                "runtime:\n  backend: host\n",
                "slurm:\n",
                "  cache_dir: {}\n",
                "  requeue: true\n",
                "  signal: B:USR1@30\n",
                "  resume:\n    path: {}\n",
                "services:\n",
                "  worker:\n",
                "    command: [\"bash\", \"-lc\", \"echo READY\"]\n",
                "    readiness:\n",
                "      type: log\n",
                "      pattern: READY\n",
                "      timeout: 5\n",
                "    assert:\n",
                "      exit_code: 0\n",
            ),
            cache.display(),
            resume.display()
        )
    };
    let compose = write_compose(
        root,
        "preemption.yaml",
        &compose_body(&cache_dir, &resume_dir),
    );

    let phase_file = root.join("scheduler.phase");
    let scancel_log = root.join("scancel.log");
    let scontrol_log = root.join("scontrol.log");
    let state_json = root.join(".hpc-compose/88101/state.json");

    let fake_sbatch = fake_bin.join("sbatch");
    write_script(
        &fake_sbatch,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
mkdir -p "{state_dir}"
cat > "{state_json}" <<'JSON'
{{
  "state_schema_version": 1,
  "backend": "slurm",
  "job_status": "RUNNING",
  "attempt": 0,
  "is_resume": false,
  "resume_dir": "{resume_dir}",
  "services": [
    {{
      "service_name": "worker",
      "launcher_pid": 1234,
      "started_at": 1700000000,
      "readiness_configured": true,
      "healthy": true,
      "completed_successfully": false,
      "status": "running"
    }}
  ]
}}
JSON
echo "running" > "{phase_file}"
echo "Submitted batch job 88101"
"#,
            state_dir = state_json.parent().expect("state dir").display(),
            state_json = state_json.display(),
            resume_dir = resume_dir.display(),
            phase_file = phase_file.display(),
        ),
    );

    let fake_squeue = fake_bin.join("squeue");
    write_script(
        &fake_squeue,
        &format!(
            r#"#!/usr/bin/env bash
if [[ -f "{phase_file}" ]] && [[ "$(cat "{phase_file}")" == "completed" ]]; then
  exit 0
fi
echo "RUNNING"
"#,
            phase_file = phase_file.display(),
        ),
    );

    let fake_sacct = fake_bin.join("sacct");
    write_script(
        &fake_sacct,
        &format!(
            r#"#!/usr/bin/env bash
if [[ -f "{phase_file}" ]] && [[ "$(cat "{phase_file}")" == "completed" ]]; then
  echo "COMPLETED|0:0"
fi
exit 0
"#,
            phase_file = phase_file.display(),
        ),
    );

    let fake_scancel = fake_bin.join("scancel");
    write_script(
        &fake_scancel,
        &format!(
            "#!/usr/bin/env bash\necho \"$*\" >> '{}'\nexit 0\n",
            scancel_log.display()
        ),
    );

    let fake_scontrol = fake_bin.join("scontrol");
    write_script(
        &fake_scontrol,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
echo "$*" >> "{scontrol_log}"
cat > "{state_json}" <<'JSON'
{{
  "state_schema_version": 1,
  "backend": "slurm",
  "job_status": "COMPLETED",
  "attempt": 1,
  "is_resume": true,
  "resume_dir": "{resume_dir}",
  "services": [
    {{
      "service_name": "worker",
      "launcher_pid": 2345,
      "started_at": 1700000010,
      "readiness_configured": true,
      "healthy": true,
      "completed_successfully": true,
      "last_exit_code": 0,
      "status": "exited",
      "assertions": {{
        "configured": true,
        "status": "passed",
        "failures": []
      }}
    }}
  ]
}}
JSON
echo "completed" > "{phase_file}"
"#,
            scontrol_log = scontrol_log.display(),
            state_json = state_json.display(),
            resume_dir = resume_dir.display(),
            phase_file = phase_file.display(),
        ),
    );

    // Prepare the timeout cancellation fixture in an isolated tempdir so both
    // 1s wall-clock scenarios (`--preemption-grace 1s` and `--timeout 1s`) run in parallel.
    let timeout_tmpdir = tempfile::tempdir().expect("timeout tmpdir");
    let timeout_root = timeout_tmpdir.path();
    let timeout_resume_dir = timeout_root.join("resume");
    let timeout_bin = timeout_root.join("bin");
    fs::create_dir_all(&timeout_resume_dir).expect("timeout resume dir");
    fs::create_dir_all(&timeout_bin).expect("timeout bin");
    let timeout_compose = write_compose(
        timeout_root,
        "preemption-timeout.yaml",
        &compose_body(&cache_dir, &timeout_resume_dir),
    );
    let timeout_scancel_log = timeout_root.join("timeout-scancel.log");
    let timeout_sbatch = timeout_bin.join("sbatch-timeout");
    write_script(
        &timeout_sbatch,
        "#!/usr/bin/env bash\necho 'Submitted batch job 88102'\n",
    );
    let timeout_squeue = timeout_bin.join("squeue-timeout");
    write_script(&timeout_squeue, "#!/usr/bin/env bash\necho 'RUNNING'\n");
    let timeout_sacct = timeout_bin.join("sacct-timeout");
    write_script(&timeout_sacct, "#!/usr/bin/env bash\nexit 0\n");
    let timeout_scancel = timeout_bin.join("scancel-timeout");
    write_script(
        &timeout_scancel,
        &format!(
            "#!/usr/bin/env bash\necho \"$*\" >> '{}'\nexit 0\n",
            timeout_scancel_log.display()
        ),
    );

    let (out, timeout_out) = std::thread::scope(|scope| {
        let timeout_handle = scope.spawn(|| {
            run_cli_with_env(
                timeout_root,
                &[
                    "test",
                    "--submit",
                    "--timeout",
                    "1s",
                    "--skip-prepare",
                    "--no-preflight",
                    "--format",
                    "json",
                    "-f",
                    timeout_compose.to_str().expect("timeout compose"),
                    "--sbatch-bin",
                    timeout_sbatch.to_str().expect("sbatch timeout"),
                    "--squeue-bin",
                    timeout_squeue.to_str().expect("squeue timeout"),
                    "--sacct-bin",
                    timeout_sacct.to_str().expect("sacct timeout"),
                    "--scancel-bin",
                    timeout_scancel.to_str().expect("scancel timeout"),
                ],
                &[("HPC_COMPOSE_INTERNAL_POLL_MS", "20")],
            )
        });

        let out = run_cli_with_env(
            root,
            &[
                "test",
                "--preemption",
                "--preemption-grace",
                "1s",
                "--timeout",
                "15s",
                "--skip-prepare",
                "--no-preflight",
                "--format",
                "json",
                "-f",
                compose.to_str().expect("compose"),
                "--sbatch-bin",
                fake_sbatch.to_str().expect("sbatch"),
                "--squeue-bin",
                fake_squeue.to_str().expect("squeue"),
                "--sacct-bin",
                fake_sacct.to_str().expect("sacct"),
                "--scancel-bin",
                fake_scancel.to_str().expect("scancel"),
                "--scontrol-bin",
                fake_scontrol.to_str().expect("scontrol"),
            ],
            &[("HPC_COMPOSE_INTERNAL_POLL_MS", "20")],
        );
        (out, timeout_handle.join().expect("timeout test thread"))
    });

    assert_success(&out);
    let report: Value = serde_json::from_str(&stdout_text(&out)).expect("preemption json");
    assert_eq!(report["ok"], true, "{report:#}");
    assert_eq!(report["mode"], "preemption");
    assert_eq!(report["job_id"], "88101");
    assert_eq!(report["preemption"]["signal"], "USR1");
    assert_eq!(report["preemption"]["signal_target"], "batch");
    assert_eq!(report["preemption"]["grace_seconds"], 1);
    assert_eq!(report["preemption"]["observed_attempt"], 1);
    assert_eq!(report["preemption"]["observed_is_resume"], true);
    let phases = report["phases"].as_array().expect("phases array");
    for name in [
        "launch",
        "running",
        "signal",
        "requeue",
        "attempt_2",
        "terminal",
        "evaluate",
    ] {
        assert!(
            phases
                .iter()
                .any(|p| p["name"] == name && p["status"] == "ok"),
            "missing ok phase '{name}' in {phases:#?}"
        );
    }
    assert!(
        fs::read_to_string(&scancel_log)
            .expect("scancel log")
            .contains("--signal=USR1 --batch 88101")
    );
    assert!(
        fs::read_to_string(&scontrol_log)
            .expect("scontrol log")
            .contains("requeue 88101")
    );

    assert_failure(&timeout_out);
    let timeout_json: Value =
        serde_json::from_str(&stdout_text(&timeout_out)).expect("timeout json");
    assert_eq!(timeout_json["ok"], false, "{timeout_json:#}");
    assert!(
        timeout_json["failure_reason"]
            .as_str()
            .is_some_and(|r| r.contains("timed out after 1s")),
        "{timeout_json:#}"
    );
    assert!(
        fs::read_to_string(&timeout_scancel_log)
            .expect("timeout scancel log")
            .contains("88102"),
        "timed-out smoke test must invoke scancel on job 88102"
    );
}
