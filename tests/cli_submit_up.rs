use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use crate::support::*;
use hpc_compose::job::{SubmissionKind, load_submission_record};
use serde_json::Value;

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
    let cluster = FakeSlurmCluster::builder(tmpdir.path())
        .watch_job_lifecycle(WatchLifecycleSpec {
            project_root: tmpdir.path(),
            job_id: "12345",
            terminal_state: "COMPLETED",
            final_log_line: "ready",
            include_sacct_gap: false,
        })
        .watch_job_lifecycle(WatchLifecycleSpec {
            project_root: tmpdir.path(),
            job_id: "12346",
            terminal_state: "FAILED",
            final_log_line: "boom",
            include_sacct_gap: false,
        })
        .build();

    let up = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            cluster.sbatch_bin().to_str().expect("path"),
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("path"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("path"),
        ],
    );
    assert_success(&up);
    let stdout = stdout_text(&up);
    assert_submitted(&up, "12345");
    assert!(stdout.contains("watching job 12345"));
    assert!(stdout.contains("[app] ready"));
    assert!(stdout.contains("COMPLETED"));
    assert!(tmpdir.path().join(".hpc-compose/latest.json").exists());

    let failed = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            cluster.sbatch_bin().to_str().expect("path"),
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("path"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("path"),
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
fn preemption_compose_body(cache: &Path, resume: &Path) -> String {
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
}

#[test]
fn test_preemption_runs_end_to_end_with_stateful_fake_slurm() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let resume_dir = root.join("resume");
    fs::create_dir_all(&resume_dir).expect("resume dir");
    let fake_bin = root.join("bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");

    let compose = write_compose(
        root,
        "preemption.yaml",
        &preemption_compose_body(&cache_dir, &resume_dir),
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
}

#[test]
fn test_submit_timeout_cancels_running_job_via_scancel() {
    let cache_root = safe_cache_dir();
    let timeout_tmpdir = tempfile::tempdir().expect("timeout tmpdir");
    let timeout_root = timeout_tmpdir.path();
    let timeout_resume_dir = timeout_root.join("resume");
    fs::create_dir_all(&timeout_resume_dir).expect("timeout resume dir");
    let timeout_compose = write_compose(
        timeout_root,
        "preemption-timeout.yaml",
        &preemption_compose_body(cache_root.path(), &timeout_resume_dir),
    );
    let slurm = FakeSlurmCluster::builder(timeout_root)
        .sbatch_accept("88102")
        .job_squeue_timeline("88102", vec![FakeSqueueStep::state("RUNNING")])
        .job_sacct_timeline("88102", vec![FakeSacctStep::empty()])
        .build();

    let timeout_out = run_cli_with_env(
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
            slurm.sbatch_bin().to_str().expect("sbatch timeout"),
            "--squeue-bin",
            slurm.squeue_bin().to_str().expect("squeue timeout"),
            "--sacct-bin",
            slurm.sacct_bin().to_str().expect("sacct timeout"),
            "--scancel-bin",
            slurm.scancel_bin().to_str().expect("scancel timeout"),
        ],
        &[("HPC_COMPOSE_INTERNAL_POLL_MS", "20")],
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
        slurm
            .calls("scancel")
            .iter()
            .any(|args| args.iter().any(|arg| arg.contains("88102"))),
        "timed-out smoke test must invoke scancel on job 88102: {:?}",
        slurm.calls("scancel")
    );
}
