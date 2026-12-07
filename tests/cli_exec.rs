//! Integration coverage for the `salloc`-based `alloc` exec flow
//! (`src/commands/runtime/exec.rs::alloc`), exercised with an injected fake
//! `salloc` binary resolved through the standard `--salloc-bin` override.
//!
//! `alloc` is the only subcommand that spawns `salloc`; `shell` (the other
//! interactive exec in that module) is `srun`-based and already covered
//! elsewhere. These tests pin: (1) the salloc argv derived from the compose
//! resource spec plus the forwarded user command, (2) that the inner command
//! actually runs inside the allocation, and (3) that a nonzero salloc status is
//! propagated verbatim as the CLI's own exit code.

use std::fs;

use crate::support::*;

/// Compose file with a rich `x-slurm` resource block so we can assert the full
/// set of derived `salloc` flags. `submit_args` carries an unmodeled
/// passthrough flag while reservation uses its first-class field.
fn write_alloc_compose(dir: &std::path::Path, cache_dir: &std::path::Path) -> std::path::PathBuf {
    let local_image = dir.join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    write_compose(
        dir,
        "compose.yaml",
        &format!(
            r#"
name: exec-demo
x-slurm:
  cache_dir: {cache}
  job_name: exec-job
  nodes: 2
  time: "00:20:00"
  partition: gpu
  account: acct-1
  qos: high
  cpus_per_task: 8
  mem: 16G
  gpus: 2
  reservation: dev
  submit_args:
    - --exclusive
services:
  app:
    image: {image}
    command: ["echo", "ok"]
"#,
            cache = cache_dir.display(),
            image = local_image.display(),
        ),
    )
}

#[test]
fn alloc_invokes_salloc_with_derived_flags_and_runs_inner_command() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let compose = write_alloc_compose(tmpdir.path(), &cache_dir);

    let salloc_log = tmpdir.path().join("salloc.args");
    let salloc = write_fake_salloc(tmpdir.path(), &salloc_log, None);
    let scontrol = write_fake_scontrol(tmpdir.path());

    // The inner command drops a marker so we can prove `exec "$@"` reached it.
    let marker = tmpdir.path().join("inner.ran");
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
            "--scontrol-bin",
            scontrol.to_str().expect("path"),
            "--",
            "bash",
            "-lc",
            &format!("touch '{}'", marker.display()),
        ],
    );
    assert_success(&output);

    let args = fs::read_to_string(&salloc_log).expect("salloc args");
    // Resource-derived flags from the compose x-slurm block.
    assert!(args.contains("--job-name=exec-job"), "argv: {args}");
    assert!(args.contains("--nodes=2"), "argv: {args}");
    assert!(args.contains("--time=00:20:00"), "argv: {args}");
    assert!(args.contains("--partition=gpu"), "argv: {args}");
    assert!(args.contains("--account=acct-1"), "argv: {args}");
    assert!(args.contains("--qos=high"), "argv: {args}");
    assert!(args.contains("--cpus-per-task=8"), "argv: {args}");
    assert!(args.contains("--mem=16G"), "argv: {args}");
    assert!(args.contains("--gpus=2"), "argv: {args}");
    assert!(args.contains("--reservation=dev"), "argv: {args}");
    // User-supplied unmodeled passthrough flag survives to salloc.
    assert!(args.contains("--exclusive"), "argv: {args}");
    // The bootstrap wrapper and the sentinel arg are appended after the options.
    assert!(args.contains("hpc-compose-alloc"), "argv: {args}");

    // The inner command ran inside the (faked) allocation.
    assert!(marker.exists(), "inner command marker was not created");
}

#[test]
fn alloc_propagates_salloc_exit_code() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let compose = write_alloc_compose(tmpdir.path(), &cache_dir);

    let salloc_log = tmpdir.path().join("salloc.args");
    // Fake salloc records its argv, then exits 3 without running any command,
    // simulating salloc itself failing (e.g. allocation rejected).
    let salloc = write_fake_salloc(tmpdir.path(), &salloc_log, Some(3));
    let scontrol = write_fake_scontrol(tmpdir.path());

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
            "--scontrol-bin",
            scontrol.to_str().expect("path"),
            "--",
            "true",
        ],
    );

    assert_failure(&output);
    assert_eq!(
        output.status.code(),
        Some(3),
        "expected the CLI to exit with salloc's status 3; stdout:\n{}\nstderr:\n{}",
        stdout_text(&output),
        stderr_text(&output),
    );
    // salloc was actually invoked (argv recorded) before the failure.
    assert!(salloc_log.exists(), "salloc was never invoked");
}

#[test]
fn alloc_forwards_user_command_after_the_sentinel() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let compose = write_alloc_compose(tmpdir.path(), &cache_dir);

    let salloc_log = tmpdir.path().join("salloc.args");
    let salloc = write_fake_salloc(tmpdir.path(), &salloc_log, None);
    let scontrol = write_fake_scontrol(tmpdir.path());

    // A distinctive multi-token command whose tokens must all reach salloc's
    // argv, in order, after the `hpc-compose-alloc` sentinel.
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
            "--scontrol-bin",
            scontrol.to_str().expect("path"),
            "--",
            "echo",
            "sentinel-marker-xyz",
        ],
    );
    assert_success(&output);

    let args = fs::read_to_string(&salloc_log).expect("salloc args");
    // Order matters: the wrapper runs `bash -lc <bootstrap> hpc-compose-alloc
    // echo sentinel-marker-xyz`, so the user tokens appear after the sentinel.
    let sentinel_at = args.find("hpc-compose-alloc").expect("sentinel present");
    let echo_at = args.find(" echo ").expect("user command present");
    let marker_at = args.find("sentinel-marker-xyz").expect("user arg present");
    assert!(
        sentinel_at < echo_at && echo_at < marker_at,
        "user command not forwarded after sentinel; argv: {args}"
    );
}

#[test]
fn shell_service_launches_honest_sibling_srun_step_with_notice() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = root.join("app.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            r#"
name: shell-demo
x-slurm:
  cache_dir: {cache}
services:
  app:
    image: {image}
    working_dir: /workspace
    volumes:
      - ./data:/data:ro
    environment:
      APP_MODE: bench
    command: ["sleep", "60"]
"#,
            cache = cache_dir.display(),
            image = local_image.display(),
        ),
    );

    // Seed tracked job 55501 running on gpu07.
    let jobs_dir = root.join(".hpc-compose/jobs");
    let job_dir = root.join(".hpc-compose/55501");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::create_dir_all(&job_dir).expect("job dir");
    let record_json = serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "55501",
        "submitted_at": 1_765_000_000u64,
        "compose_file": compose.display().to_string(),
        "submit_dir": root.display().to_string(),
        "script_path": root.join("hpc-compose.sbatch").display().to_string(),
        "cache_dir": cache_dir.display().to_string(),
        "batch_log": root.join("slurm-55501.out").display().to_string(),
        "batch_log_managed": false,
        "service_logs": {
            "app": job_dir.join("logs/app.log").display().to_string()
        },
    });
    let record_str = serde_json::to_string_pretty(&record_json).expect("record");
    fs::write(jobs_dir.join("55501.json"), &record_str).expect("write job record");
    fs::write(root.join(".hpc-compose/latest.json"), &record_str).expect("write latest");
    fs::write(
        job_dir.join("state.json"),
        serde_json::to_string_pretty(&serde_json::json!({
            "job_id": "55501",
            "job_status": "RUNNING",
            "services": [{
                "service_name": "app",
                "nodelist": "gpu07"
            }]
        }))
        .expect("state"),
    )
    .expect("write state");

    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "RUNNING\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);

    let srun_log = root.join("srun.log");
    let srun = root.join("fake-srun");
    write_script(
        &srun,
        &format!(
            "#!/usr/bin/env bash\nprintf 'ARGS:%s\\nENV:%s\\n' \"$*\" \"${{APP_MODE:-}}\" > '{}'\nexit 0\n",
            srun_log.display()
        ),
    );

    let output = run_cli(
        root,
        &[
            "shell",
            "-f",
            compose.to_str().expect("path"),
            "--service",
            "app",
            "--job-id",
            "55501",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
            "--",
            "echo",
            "hello-sibling",
        ],
    );
    assert_success(&output);
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("launching interactive sibling srun step alongside service 'app' on gpu07 (job 55501; does not attach to the live process namespace)"),
        "expected honest sibling-step notice on stderr, got:\n{stderr}"
    );
    let recorded = fs::read_to_string(&srun_log).expect("srun log");
    assert!(recorded.contains("--jobid=55501"), "{recorded}");
    assert!(recorded.contains("--overlap"), "{recorded}");
    assert!(recorded.contains("--pty"), "{recorded}");
    assert!(recorded.contains("--nodelist=gpu07"), "{recorded}");
    assert!(
        recorded.contains(&format!("--container-image={}", local_image.display())),
        "{recorded}"
    );
    assert!(
        recorded.contains("--container-workdir=/workspace"),
        "{recorded}"
    );
    assert!(recorded.contains("echo hello-sibling"), "{recorded}");
    assert!(recorded.contains("ENV:bench"), "{recorded}");

    // Allocation flags are rejected when combining with --service.
    let bad = run_cli(
        root,
        &[
            "shell",
            "-f",
            compose.to_str().expect("path"),
            "--service",
            "app",
            "--gpus",
            "1",
        ],
    );
    assert_failure(&bad);
    assert!(stderr_text(&bad).contains("cannot be combined with allocation resource flags"));
}
