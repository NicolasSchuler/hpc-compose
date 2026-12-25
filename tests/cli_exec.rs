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
slurm:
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
slurm:
  cache_dir: {cache}
  scratch:
    scope: shared
    base: /scratch/run-${{SLURM_JOB_ID}}/job-${{SLURM_JOB_ID}}
    mount: /job-scratch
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
        recorded.contains("/scratch/run-55501/job-55501/55501:/job-scratch"),
        "{recorded}"
    );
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

#[test]
fn shell_service_mounts_active_attempt_dir_and_guards_config_drift() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let local_image = root.join("app.sqsh");
    let other_image = root.join("app-v2.sqsh");
    fs::write(&local_image, b"fake-sqsh").expect("write image");
    fs::write(&other_image, b"fake-sqsh-v2").expect("write image v2");

    let compose = root.join("compose.yaml");
    let spec_v1 = format!(
        "name: demo\nslurm:\n  cache_dir: {}\n  resume:\n    path: {}\nservices:\n  app:\n    image: {}\n    command: [sleep, '60']\n    working_dir: /workspace\n",
        root.join("cache").display(),
        root.join("resume").display(),
        local_image.display(),
    );
    fs::write(&compose, &spec_v1).expect("write compose v1");

    // Capture exact effective config snapshot matching v1.
    let cfg_out = run_cli(root, &["config", "-f", compose.to_str().expect("path")]);
    assert_success(&cfg_out);
    let snapshot_yaml = stdout_text(&cfg_out);

    let jobs_dir = root.join(".hpc-compose/jobs");
    let attempt2_dir = root.join(".hpc-compose/55502/attempts/2");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::create_dir_all(&attempt2_dir).expect("attempt2 dir");
    let record = serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "55502",
        "submitted_at": 1_700_000_000,
        "compose_file": compose,
        "submit_dir": root,
        "script_path": root.join("hpc-compose.sbatch"),
        "cache_dir": root.join("cache"),
        "batch_log": root.join(".hpc-compose/logs/hpc-compose-55502.out"),
        "batch_log_managed": true,
        "service_logs": { "app": attempt2_dir.join("logs/app.log") },
        "resume_dir": root.join("resume"),
        "config_snapshot_yaml": snapshot_yaml
    });
    fs::write(
        jobs_dir.join("55502.json"),
        serde_json::to_string_pretty(&record).expect("record json"),
    )
    .expect("write record");
    fs::write(
        attempt2_dir.join("state.json"),
        serde_json::to_string_pretty(&serde_json::json!({
            "job_id": "55502",
            "job_status": "RUNNING",
            "attempt": 2,
            "is_resume": true,
            "services": [{
                "service_name": "app",
                "nodelist": "gpu09"
            }]
        }))
        .expect("state"),
    )
    .expect("write state");

    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue");
    fs::write(&sacct_state, "RUNNING\n").expect("sacct");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);
    let srun_log = root.join("srun.log");
    let srun = root.join("fake-srun");
    write_script(
        &srun,
        &format!(
            "#!/usr/bin/env bash\nprintf 'ARGS:%s\\nATTEMPT:%s\\n' \"$*\" \"${{HPC_COMPOSE_ATTEMPT:-}}\" > '{}'\nexit 0\n",
            srun_log.display()
        ),
    );

    // 1. Unchanged spec mounts attempts/2:/hpc-compose/job and exports HPC_COMPOSE_ATTEMPT=2.
    let ok = run_cli(
        root,
        &[
            "shell",
            "-f",
            compose.to_str().expect("path"),
            "--service",
            "app",
            "--job-id",
            "55502",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&ok);
    let recorded = fs::read_to_string(&srun_log).expect("srun log");
    assert!(
        recorded.contains(&format!("{}:/hpc-compose/job", attempt2_dir.display())),
        "expected attempt-dir mount parity, got:\n{recorded}"
    );
    assert!(recorded.contains("ATTEMPT:2"), "{recorded}");

    // 2. Structural drift (image changed locally) fails cleanly without --allow-drift.
    let spec_v2 = spec_v1.replace(
        &local_image.display().to_string(),
        &other_image.display().to_string(),
    );
    fs::write(&compose, &spec_v2).expect("write compose v2");
    let drifted = run_cli(
        root,
        &[
            "shell",
            "-f",
            compose.to_str().expect("path"),
            "--service",
            "app",
            "--job-id",
            "55502",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&drifted);
    assert_eq!(drifted.status.code(), Some(2));
    let drifted_err = stderr_text(&drifted);
    assert!(drifted_err.contains("services.app.image"), "{drifted_err}");
    assert!(drifted_err.contains("--allow-drift"), "{drifted_err}");

    // 3. Passing --allow-drift warns and proceeds.
    let allowed = run_cli(
        root,
        &[
            "shell",
            "-f",
            compose.to_str().expect("path"),
            "--service",
            "app",
            "--job-id",
            "55502",
            "--allow-drift",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&allowed);
    assert!(stderr_text(&allowed).contains("--allow-drift"));
}

#[test]
fn multi_file_overlays_persist_on_submission_record_and_reload_in_shell_and_diff() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let local_image = root.join("base.sqsh");
    let site_image = root.join("site.sqsh");
    fs::write(&local_image, b"base").expect("base image");
    fs::write(&site_image, b"site").expect("site image");
    fs::create_dir_all(root.join("overlays")).expect("overlays");

    let base = write_compose(
        root,
        "base.yaml",
        &format!(
            "services:\n  app:\n    image: {}\n    command: sleep 1\n",
            local_image.display()
        ),
    );
    let site = write_compose(
        root,
        "overlays/site.yaml",
        &format!(
            "services:\n  app:\n    image: {}\n    environment:\n      SITE: gpu\n",
            site_image.display()
        ),
    );

    let fake_sbatch = root.join("sbatch");
    write_script(
        &fake_sbatch,
        "#!/usr/bin/env bash\necho 'Submitted batch job 66101'\n",
    );
    let fake_squeue = root.join("squeue");
    write_script(
        &fake_squeue,
        "#!/usr/bin/env bash\necho '66101|RUNNING|None'\n",
    );
    let fake_sacct = root.join("sacct");
    write_script(&fake_sacct, "#!/usr/bin/env bash\nexit 0\n");
    let srun_log = root.join("srun.log");
    let fake_srun = root.join("srun");
    write_script(
        &fake_srun,
        &format!(
            "#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> '{}'\nexit 0\n",
            srun_log.display()
        ),
    );

    let up = run_cli(
        root,
        &[
            "up",
            "-f",
            base.to_str().expect("base"),
            "-f",
            site.to_str().expect("site"),
            "--skip-prepare",
            "--no-preflight",
            "--detach",
            "--sbatch-bin",
            fake_sbatch.to_str().expect("sbatch"),
        ],
    );
    assert_success(&up);

    // Confirm overlay_files persisted in .hpc-compose/jobs/66101.json.
    let record_raw =
        fs::read_to_string(root.join(".hpc-compose/jobs/66101.json")).expect("record json");
    let record_json: serde_json::Value = serde_json::from_str(&record_raw).expect("parse record");
    let overlays = record_json["overlay_files"]
        .as_array()
        .expect("overlay_files array");
    assert_eq!(overlays.len(), 1);
    assert!(
        overlays[0]
            .as_str()
            .unwrap_or_default()
            .ends_with("overlays/site.yaml")
    );

    // `shell --service app` (given only `-f base.yaml` or `--job-id 66101`) reloads
    // `[compose_file] + overlay_files` without falsely reporting drift against `site.sqsh`.
    let shell_out = run_cli(
        root,
        &[
            "shell",
            "-f",
            base.to_str().expect("base"),
            "--service",
            "app",
            "--job-id",
            "66101",
            "--srun-bin",
            fake_srun.to_str().expect("srun"),
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
        ],
    );
    assert_success(&shell_out);
    let srun_args = fs::read_to_string(&srun_log).expect("srun log");
    assert!(
        srun_args.contains(&site_image.display().to_string()),
        "expected shell --service to use overlaid site.sqsh:\n{srun_args}"
    );

    // `diff --against-spec -f base.yaml -f overlays/site.yaml` reports zero drift.
    let diff_ok = run_cli(
        root,
        &[
            "diff",
            "-f",
            base.to_str().expect("base"),
            "-f",
            site.to_str().expect("site"),
            "--against-spec",
            "--job-id",
            "66101",
            "--fail-on-change",
            "--format",
            "json",
        ],
    );
    assert_success(&diff_ok);
}

#[test]
fn shell_service_sets_is_resume_zero_on_attempt_zero_detects_backend_drift_and_resolves_overlay_secret()
 {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    let resume_dir = root.join("resume");
    let image = root.join("app.sqsh");
    fs::create_dir_all(&cache_dir).expect("cache");
    fs::write(&image, "fake sqsh").expect("image");

    let base = write_compose(
        root,
        "base.yaml",
        &format!(
            "slurm:\n  cache_dir: {}\n  resume:\n    path: {}\nservices:\n  app:\n    image: {}\n    command: ['sleep', '60']\n",
            cache_dir.display(),
            resume_dir.display(),
            image.display()
        ),
    );
    let overlay = write_compose(
        root,
        "overlay.yaml",
        "services:\n  app:\n    environment:\n      OVERLAY_SECRET: ${OVERLAY_SECRET_VAL:?required}\n",
    );
    fs::write(
        root.join(".env"),
        "OVERLAY_SECRET_VAL=super-overlay-secret\n",
    )
    .expect(".env");

    let fake_sbatch = root.join("sbatch");
    write_script(
        &fake_sbatch,
        "#!/bin/sh\necho 'Submitted batch job 66201'\n",
    );
    let srun_log = root.join("srun.log");
    let fake_srun = root.join("srun");
    write_script(
        &fake_srun,
        &format!(
            "#!/bin/sh\n\
             {{\n\
               printf '%s\\n' \"$@\"\n\
               printf 'ENV:HPC_COMPOSE_IS_RESUME=%s\\n' \"${{HPC_COMPOSE_IS_RESUME:-}}\"\n\
               printf 'ENV:OVERLAY_SECRET=%s\\n' \"${{OVERLAY_SECRET:-}}\"\n\
             }} > \"{}\"\n",
            srun_log.display()
        ),
    );
    let fake_squeue = root.join("squeue");
    write_script(&fake_squeue, "#!/bin/sh\necho 'RUNNING'\n");
    let fake_sacct = root.join("sacct");
    write_script(&fake_sacct, "#!/bin/sh\necho 'RUNNING'\n");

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

    // 1. `shell --service app --job-id 66201` without repeating `-f overlay.yaml`
    //    must still resolve overlay secret from `.env` and emit `HPC_COMPOSE_IS_RESUME=0`
    //    on attempt 0 (no prior `resume/.hpc-compose/latest.json`).
    let shell_ok = run_cli(
        root,
        &[
            "shell",
            "-f",
            base.to_str().expect("base"),
            "--service",
            "app",
            "--job-id",
            "66201",
            "--srun-bin",
            fake_srun.to_str().expect("srun"),
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
        ],
    );
    assert_success(&shell_ok);
    let args = fs::read_to_string(&srun_log).expect("srun log");
    assert!(
        args.contains("HPC_COMPOSE_IS_RESUME=0"),
        "attempt 0 must export HPC_COMPOSE_IS_RESUME=0:\n{args}"
    );
    assert!(
        args.contains("OVERLAY_SECRET=super-overlay-secret"),
        "overlay secret must resolve from tracked overlay:\n{args}"
    );

    // 2. Changing runtime backend in overlay triggers structural drift refusal
    //    unless `--allow-drift` is supplied.
    fs::write(
        &overlay,
        "runtime:\n  backend: host\nservices:\n  app:\n    environment:\n      OVERLAY_SECRET: ${OVERLAY_SECRET_VAL:?required}\n",
    )
    .expect("mutate backend");
    let shell_drift = run_cli(
        root,
        &[
            "shell",
            "-f",
            base.to_str().expect("base"),
            "--service",
            "app",
            "--job-id",
            "66201",
            "--srun-bin",
            fake_srun.to_str().expect("srun"),
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
        ],
    );
    assert_failure(&shell_drift);
    assert!(
        stderr_text(&shell_drift).contains("--allow-drift"),
        "backend drift should require --allow-drift, got: {}",
        stderr_text(&shell_drift)
    );
}

#[test]
fn shell_on_a_queued_job_is_refused_before_srun() {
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
name: shell-queued
slurm:
  cache_dir: {cache}
services:
  app:
    image: {image}
    command: ["sleep", "60"]
"#,
            cache = cache_dir.display(),
            image = local_image.display(),
        ),
    );

    // Tracked job 55601 is still waiting in the queue: no runtime state yet.
    let jobs_dir = root.join(".hpc-compose/jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    let record_str = serde_json::to_string_pretty(&serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "55601",
        "submitted_at": 1_765_000_000u64,
        "compose_file": compose.display().to_string(),
        "submit_dir": root.display().to_string(),
        "script_path": root.join("hpc-compose.sbatch").display().to_string(),
        "cache_dir": cache_dir.display().to_string(),
        "batch_log": root.join("slurm-55601.out").display().to_string(),
        "batch_log_managed": false,
        "service_logs": {
            "app": root.join(".hpc-compose/55601/logs/app.log").display().to_string()
        },
    }))
    .expect("record");
    fs::write(jobs_dir.join("55601.json"), &record_str).expect("write job record");
    fs::write(root.join(".hpc-compose/latest.json"), &record_str).expect("write latest");

    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "STATE=PENDING\nREASON=Priority\n").expect("squeue state");
    fs::write(&sacct_state, "PENDING\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);
    let srun_log = root.join("srun.log");
    let srun = root.join("fake-srun");
    write_script(
        &srun,
        &format!(
            "#!/usr/bin/env bash\necho \"$*\" >> '{}'\nexit 0\n",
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
            "55601",
            "--srun-bin",
            srun.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains(
            "job 55601 is still queued (PENDING); a shell step needs a running allocation"
        ),
        "expected a queued-job refusal, got:\n{stderr}"
    );
    assert!(
        stderr.contains("hpc-compose status --job-id 55601"),
        "the refusal names how to check the job: {stderr}"
    );
    assert!(
        !srun_log.exists(),
        "srun must not be invoked for a queued job"
    );
}

#[test]
fn notebook_dry_run_text_json_and_follow_conflict() {
    let tmpdir = safe_cache_dir();
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let settings = root.join("settings.toml");
    fs::write(
        &settings,
        format!("[defaults.cache]\ndir = \"{}\"\n", cache_dir.display()),
    )
    .expect("settings");

    // 1. `--format json --follow` is rejected before any submission.
    let conflict = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "notebook",
            "--backend",
            "host",
            "--format",
            "json",
            "--follow",
        ],
    );
    assert_failure(&conflict);
    assert_eq!(conflict.status.code(), Some(2));
    assert!(
        stderr_text(&conflict).contains("--format json is incompatible with --follow"),
        "{}",
        stderr_text(&conflict)
    );

    // 2. `--dry-run` text output writes script and prints rendered launcher path.
    let text_script = root.join("nb-text.sbatch");
    let dry_text = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "notebook",
            "--kind",
            "jupyter",
            "--backend",
            "host",
            "--dry-run",
            "--script-out",
            text_script.to_str().expect("script"),
        ],
    );
    assert_success(&dry_text);
    assert!(text_script.is_file(), "dry-run script should be written");
    assert!(
        stdout_text(&dry_text).contains("rendered notebook launcher:"),
        "{}",
        stdout_text(&dry_text)
    );

    // 3. `--dry-run --format json` emits structured JSON envelope.
    let json_script = root.join("nb-json.sbatch");
    let dry_json = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "notebook",
            "--kind",
            "jupyter",
            "--backend",
            "host",
            "--dry-run",
            "--format",
            "json",
            "--script-out",
            json_script.to_str().expect("script"),
        ],
    );
    assert_success(&dry_json);
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout_text(&dry_json)).expect("valid dry-run json");
    assert_eq!(parsed["schema_version"], 1);
    assert_eq!(parsed["dry_run"], true);
    assert_eq!(parsed["submitted"], false);
    assert_eq!(parsed["kind"], "jupyter");
    assert_eq!(
        parsed["script_path"],
        serde_json::Value::String(json_script.display().to_string())
    );
}

#[test]
fn notebook_happy_path_text_and_json_and_terminal_failure_redacts_token() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let settings = root.join("settings.toml");
    fs::write(
        &settings,
        format!(
            "[defaults]\nlogin_host = \"login.cluster.test\"\n[defaults.cache]\ndir = \"{}\"\n",
            cache_dir.display()
        ),
    )
    .expect("settings");

    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "RUNNING\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);

    let token = "nb-happy-token-123456";
    let sbatch = root.join("fake-sbatch");
    write_script(
        &sbatch,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
mkdir -p "{root}/.hpc-compose/77101/logs"
cat > "{root}/.hpc-compose/77101/logs/notebook.log" <<'EOF'
[I] Jupyter Server is running at:
[I] http://gpu04:8888/lab?token={token}
EOF
cat > "{root}/.hpc-compose/77101/state.json" <<'EOF'
{{"job_id":"77101","job_status":"RUNNING","services":[{{"service_name":"notebook","nodelist":"gpu04","healthy":true}}]}}
EOF
echo "Submitted batch job 77101"
"#,
            root = root.display(),
            token = token,
        ),
    );

    // 1. Text mode happy path prints connection URL and SSH tunnel hint.
    let text_out = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "notebook",
            "--backend",
            "host",
            "--token",
            token,
            "--no-preflight",
            "--skip-prepare",
            "--timeout",
            "10s",
            "--sbatch-bin",
            sbatch.to_str().expect("sbatch"),
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            sacct.to_str().expect("sacct"),
        ],
    );
    assert_success(&text_out);
    let text_stdout = stdout_text(&text_out);
    assert!(text_stdout.contains("77101"), "{text_stdout}");
    assert!(text_stdout.contains("login.cluster.test"), "{text_stdout}");
    assert!(text_stdout.contains("gpu04"), "{text_stdout}");

    // 2. JSON mode happy path emits single JSON document with connection details.
    let sbatch_json = root.join("fake-sbatch-json");
    write_script(
        &sbatch_json,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
mkdir -p "{root}/.hpc-compose/77103/logs"
cat > "{root}/.hpc-compose/77103/logs/notebook.log" <<'EOF'
[I] Jupyter Server is running at:
[I] http://gpu04:8888/lab?token={token}
EOF
cat > "{root}/.hpc-compose/77103/state.json" <<'EOF'
{{"job_id":"77103","job_status":"RUNNING","services":[{{"service_name":"notebook","nodelist":"gpu04","healthy":true}}]}}
EOF
echo "Submitted batch job 77103"
"#,
            root = root.display(),
            token = token,
        ),
    );
    let json_out = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "notebook",
            "--backend",
            "host",
            "--token",
            token,
            "--no-preflight",
            "--skip-prepare",
            "--timeout",
            "10s",
            "--format",
            "json",
            "--sbatch-bin",
            sbatch_json.to_str().expect("sbatch"),
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            sacct.to_str().expect("sacct"),
        ],
    );
    assert_success(&json_out);
    let parsed: serde_json::Value =
        serde_json::from_str(&stdout_text(&json_out)).expect("notebook json");
    assert_eq!(parsed["schema_version"], 1);
    assert_eq!(parsed["job_id"], "77103");
    assert_eq!(parsed["compute_node"], "gpu04");
    assert_eq!(parsed["login_host"], "login.cluster.test");
    assert!(
        parsed["url"].as_str().unwrap_or_default().contains(token),
        "json url should include token: {parsed}"
    );

    // 3. Terminal-before-ready failure reports scheduler state and redacts the notebook token from log tail.
    let secret_token = "nb-secret-crash-token-987654";
    fs::write(&squeue_state, "NONE\n").expect("squeue empty");
    fs::write(&sacct_state, "FAILED\n").expect("sacct failed");
    let fail_sbatch = root.join("fake-sbatch-fail");
    write_script(
        &fail_sbatch,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
mkdir -p "{root}/.hpc-compose/77102/logs"
cat > "{root}/.hpc-compose/77102/logs/notebook.log" <<'EOF'
booting jupyter with token={token}
RuntimeError: port bind failed
EOF
echo "Submitted batch job 77102"
"#,
            root = root.display(),
            token = secret_token,
        ),
    );
    let failed_out = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "notebook",
            "--backend",
            "host",
            "--token",
            secret_token,
            "--no-preflight",
            "--skip-prepare",
            "--timeout",
            "10s",
            "--sbatch-bin",
            fail_sbatch.to_str().expect("sbatch"),
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            sacct.to_str().expect("sacct"),
        ],
    );
    assert_failure(&failed_out);
    let err_text = stderr_text(&failed_out);
    assert!(
        err_text.contains("ended with scheduler state FAILED"),
        "{err_text}"
    );
    assert!(
        err_text.contains("RuntimeError: port bind failed"),
        "{err_text}"
    );
    assert!(
        err_text.contains("token=<redacted>"),
        "expected redacted token in log tail:\n{err_text}"
    );
    assert!(
        !err_text.contains(secret_token),
        "raw notebook token must not leak:\n{err_text}"
    );
}

#[test]
fn run_service_supports_host_and_apptainer_backends_and_suggests_unknown_service() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    // 1. Unknown service suggests closest known service name.
    let host_compose = write_compose(
        root,
        "host.yaml",
        &format!(
            r#"
version: "2"
name: run-host
runtime:
  backend: host
slurm:
  cache_dir: {cache}
services:
  trainer:
    command: ["echo", "default"]
"#,
            cache = cache_dir.display()
        ),
    );
    let unknown = run_cli(
        root,
        &[
            "run",
            "-f",
            host_compose.to_str().expect("compose"),
            "--no-preflight",
            "--skip-prepare",
            "trainr",
            "--",
            "echo",
            "hi",
        ],
    );
    assert_failure(&unknown);
    let unknown_err = stderr_text(&unknown);
    assert!(
        unknown_err.contains("service 'trainr' not found") && unknown_err.contains("trainer"),
        "expected unknown service suggestion, got:\n{unknown_err}"
    );

    // 2. `run` with `backend: host` submits and finishes cleanly via fake sbatch/squeue/sacct.
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);
    let host_sbatch = root.join("fake-sbatch-host");
    write_script(
        &host_sbatch,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
mkdir -p "{root}/.hpc-compose/77201/logs"
echo "host run output" > "{root}/.hpc-compose/77201/logs/trainer.log"
cat > "{root}/.hpc-compose/77201/state.json" <<'EOF'
{{"job_id":"77201","job_status":"COMPLETED","services":[{{"service_name":"trainer","state":"completed","last_exit_code":0}}]}}
EOF
echo "Submitted batch job 77201"
"#,
            root = root.display()
        ),
    );
    let host_script = root.join("run-host.sbatch");
    let host_run = run_cli(
        root,
        &[
            "run",
            "-f",
            host_compose.to_str().expect("compose"),
            "--no-preflight",
            "--skip-prepare",
            "--script-out",
            host_script.to_str().expect("script"),
            "--sbatch-bin",
            host_sbatch.to_str().expect("sbatch"),
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            sacct.to_str().expect("sacct"),
            "trainer",
            "--",
            "echo",
            "override-host",
        ],
    );
    assert_success(&host_run);
    let host_script_body = fs::read_to_string(&host_script).expect("host script");
    assert!(
        host_script_body.contains("override-host"),
        "{host_script_body}"
    );
    assert!(
        !host_script_body.contains("--container-image="),
        "{host_script_body}"
    );

    // 3. `run` with `backend: apptainer` renders apptainer exec command and submits cleanly.
    let sif = root.join("worker.sif");
    fs::write(&sif, b"fake-sif").expect("sif");
    let apptainer_compose = write_compose(
        root,
        "apptainer.yaml",
        &format!(
            r#"
version: "2"
name: run-apptainer
runtime:
  backend: apptainer
slurm:
  cache_dir: {cache}
services:
  worker:
    image: {sif}
    command: ["echo", "default"]
"#,
            cache = cache_dir.display(),
            sif = sif.display()
        ),
    );
    let apptainer_sbatch = root.join("fake-sbatch-apptainer");
    write_script(
        &apptainer_sbatch,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
mkdir -p "{root}/.hpc-compose/77202/logs"
echo "apptainer run output" > "{root}/.hpc-compose/77202/logs/worker.log"
cat > "{root}/.hpc-compose/77202/state.json" <<'EOF'
{{"job_id":"77202","job_status":"COMPLETED","services":[{{"service_name":"worker","state":"completed","last_exit_code":0}}]}}
EOF
echo "Submitted batch job 77202"
"#,
            root = root.display()
        ),
    );
    let apptainer_script = root.join("run-apptainer.sbatch");
    let apptainer_run = run_cli(
        root,
        &[
            "run",
            "-f",
            apptainer_compose.to_str().expect("compose"),
            "--no-preflight",
            "--skip-prepare",
            "--script-out",
            apptainer_script.to_str().expect("script"),
            "--sbatch-bin",
            apptainer_sbatch.to_str().expect("sbatch"),
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            sacct.to_str().expect("sacct"),
            "worker",
            "--",
            "echo",
            "override-apptainer",
        ],
    );
    assert_success(&apptainer_run);
    let apptainer_script_body = fs::read_to_string(&apptainer_script).expect("apptainer script");
    assert!(
        apptainer_script_body.contains("apptainer")
            && apptainer_script_body.contains("override-apptainer"),
        "{apptainer_script_body}"
    );
}

#[test]
fn alloc_preflight_and_prepare_paths_cover_failure_success_quiet_and_missing_salloc() {
    let tmpdir = safe_cache_dir();
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let compose = write_alloc_compose(root, &cache_dir);

    let salloc_log = root.join("salloc.args");
    let salloc = write_fake_salloc(root, &salloc_log, None);
    let enroot = write_fake_enroot(root);
    let srun = write_fake_srun(root);
    let scontrol = write_fake_scontrol(root);
    let scancel_log = root.join("scancel.log");
    let scancel = write_fake_scancel(root, &scancel_log, true);
    let settings = root.join("settings.toml");
    fs::write(
        &settings,
        format!("[defaults.binaries]\nscancel = \"{}\"\n", scancel.display()),
    )
    .expect("settings");

    // 1. Failing preflight (missing salloc) exits 3 before spawning salloc.
    let pf_fail = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "alloc",
            "-f",
            compose.to_str().expect("compose"),
            "--skip-prepare",
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--scontrol-bin",
            scontrol.to_str().expect("scontrol"),
            "--salloc-bin",
            "/definitely/missing-salloc",
            "--",
            "true",
        ],
    );
    assert_failure(&pf_fail);
    assert_eq!(pf_fail.status.code(), Some(3));

    // 2. Passing preflight + prepare (normal output) invokes salloc cleanly.
    let ok_normal = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "alloc",
            "-f",
            compose.to_str().expect("compose"),
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--scontrol-bin",
            scontrol.to_str().expect("scontrol"),
            "--salloc-bin",
            salloc.to_str().expect("salloc"),
            "--",
            "true",
        ],
    );
    assert_success(&ok_normal);

    // 3. Passing preflight + prepare under --quiet emits notices only and succeeds.
    let ok_quiet = run_cli(
        root,
        &[
            "--quiet",
            "--settings-file",
            settings.to_str().expect("settings"),
            "alloc",
            "-f",
            compose.to_str().expect("compose"),
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--scontrol-bin",
            scontrol.to_str().expect("scontrol"),
            "--salloc-bin",
            salloc.to_str().expect("salloc"),
            "--",
            "true",
        ],
    );
    assert_success(&ok_quiet);

    // 4. --no-preflight with missing salloc surfaces spawn failure context.
    let missing_spawn = run_cli(
        root,
        &[
            "alloc",
            "-f",
            compose.to_str().expect("compose"),
            "--no-preflight",
            "--skip-prepare",
            "--salloc-bin",
            "/definitely/missing-salloc",
            "--",
            "true",
        ],
    );
    assert_failure(&missing_spawn);
    assert!(
        stderr_text(&missing_spawn).contains("failed to execute"),
        "{}",
        stderr_text(&missing_spawn)
    );
}

#[test]
fn run_service_preflight_prepare_wrap_and_active_allocation_paths() {
    let tmpdir = safe_cache_dir();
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
name: run-pf-demo
slurm:
  cache_dir: {cache}
services:
  app:
    image: {image}
    command: ["echo", "default"]
"#,
            cache = cache_dir.display(),
            image = local_image.display()
        ),
    );

    let enroot = write_fake_enroot(root);
    let srun = write_fake_srun(root);
    let scontrol = write_fake_scontrol(root);
    let scancel_log = root.join("scancel.log");
    let scancel = write_fake_scancel(root, &scancel_log, true);
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);

    let settings = root.join("settings.toml");
    fs::write(
        &settings,
        format!(
            "[defaults.binaries]\nscontrol = \"{}\"\nscancel = \"{}\"\n",
            scontrol.display(),
            scancel.display()
        ),
    )
    .expect("settings");

    let sbatch_seq = root.join("sbatch.seq");
    let sbatch = root.join("fake-sbatch");
    write_script(
        &sbatch,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
seq=77300
if [ -f "{seq}" ]; then seq=$(cat "{seq}"); fi
seq=$((seq + 1))
echo "$seq" > "{seq}"
mkdir -p "{root}/.hpc-compose/$seq/logs"
echo "ok" > "{root}/.hpc-compose/$seq/logs/app.log"
cat > "{root}/.hpc-compose/$seq/state.json" <<EOF
{{"job_id":"$seq","job_status":"COMPLETED","services":[{{"service_name":"app","state":"completed","last_exit_code":0}}]}}
EOF
echo "Submitted batch job $seq"
"#,
            root = root.display(),
            seq = sbatch_seq.display()
        ),
    );

    // 1. Failing preflight with --wrap exits 3.
    let pf_fail = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "run",
            "-f",
            compose.to_str().expect("compose"),
            "--wrap",
            "env WRAP_FLAG=1",
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--sbatch-bin",
            "/definitely/missing-sbatch",
            "app",
            "--",
            "echo",
            "hi",
        ],
    );
    assert_failure(&pf_fail);
    assert_eq!(pf_fail.status.code(), Some(3));

    // 2. Passing preflight + prepare + --wrap renders wrapped command and submits cleanly.
    let script_out = root.join("wrapped.sbatch");
    let ok_run = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "run",
            "-f",
            compose.to_str().expect("compose"),
            "--wrap",
            "env WRAP_FLAG=1",
            "--script-out",
            script_out.to_str().expect("script"),
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--sbatch-bin",
            sbatch.to_str().expect("sbatch"),
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            sacct.to_str().expect("sacct"),
            "app",
            "--",
            "echo",
            "hi",
        ],
    );
    assert_success(&ok_run);
    let rendered = fs::read_to_string(&script_out).expect("rendered");
    assert!(rendered.contains("WRAP_FLAG=1"), "{rendered}");

    // 3. Passing preflight + prepare under --quiet.
    let quiet_run = run_cli(
        root,
        &[
            "--quiet",
            "--settings-file",
            settings.to_str().expect("settings"),
            "run",
            "-f",
            compose.to_str().expect("compose"),
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--sbatch-bin",
            sbatch.to_str().expect("sbatch"),
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            sacct.to_str().expect("sacct"),
            "app",
            "--",
            "echo",
            "quiet",
        ],
    );
    assert_success(&quiet_run);

    // 4. Inside an active Slurm allocation (SLURM_JOB_ID set), preflight swaps sbatch_bin for srun_bin
    //    and non-zero inner script exit code propagates verbatim.
    let fail_srun = root.join("fail-srun");
    write_script(
        &fail_srun,
        "#!/usr/bin/env bash\nif [ \"${1:-}\" = \"--help\" ]; then echo '--container-image --container-mounts'; exit 0; fi\nexit 9\n",
    );
    let active_fail = run_cli_with_env(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "run",
            "-f",
            compose.to_str().expect("compose"),
            "--skip-prepare",
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            fail_srun.to_str().expect("srun"),
            "app",
            "--",
            "false",
        ],
        &[("SLURM_JOB_ID", "88801")],
    );
    assert_failure(&active_fail);
    assert!(
        active_fail.status.code().is_some_and(|code| code != 0),
        "expected non-zero exit for failing active-allocation step"
    );
}

#[test]
fn run_ephemeral_preflight_and_prepare_paths() {
    let tmpdir = safe_cache_dir();
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = root.join("ephemeral.sqsh");
    fs::write(&local_image, "sqsh").expect("image");

    let enroot = write_fake_enroot(root);
    let srun = write_fake_srun(root);
    let scontrol = write_fake_scontrol(root);
    let scancel_log = root.join("scancel.log");
    let scancel = write_fake_scancel(root, &scancel_log, true);
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "").expect("squeue");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);

    let settings = root.join("settings.toml");
    fs::write(
        &settings,
        format!(
            "[defaults.cache]\ndir = \"{}\"\n[defaults.binaries]\nscontrol = \"{}\"\nscancel = \"{}\"\n",
            cache_dir.display(),
            scontrol.display(),
            scancel.display()
        ),
    )
    .expect("settings");

    let sbatch_seq = root.join("sbatch.seq");
    let sbatch = root.join("fake-sbatch");
    write_script(
        &sbatch,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
seq=77400
if [ -f "{seq}" ]; then seq=$(cat "{seq}"); fi
seq=$((seq + 1))
echo "$seq" > "{seq}"
mkdir -p "{root}/.hpc-compose/$seq/logs"
echo "ephemeral ok" > "{root}/.hpc-compose/$seq/logs/run.log"
cat > "{root}/.hpc-compose/$seq/state.json" <<EOF
{{"job_id":"$seq","job_status":"COMPLETED","services":[{{"service_name":"run","state":"completed","last_exit_code":0}}]}}
EOF
echo "Submitted batch job $seq"
"#,
            root = root.display(),
            seq = sbatch_seq.display()
        ),
    );

    // 1. Failing preflight exits 3.
    let pf_fail = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "run",
            "--image",
            local_image.to_str().expect("img"),
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--sbatch-bin",
            "/definitely/missing-sbatch",
            "--",
            "echo",
            "hi",
        ],
    );
    assert_failure(&pf_fail);
    assert_eq!(pf_fail.status.code(), Some(3));

    // 2. Passing preflight + prepare (normal + quiet).
    for extra in [&[][..], &["--quiet"][..]] {
        let mut args: Vec<&str> = Vec::new();
        args.extend_from_slice(extra);
        args.extend_from_slice(&[
            "--settings-file",
            settings.to_str().expect("settings"),
            "run",
            "--image",
            local_image.to_str().expect("img"),
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--sbatch-bin",
            sbatch.to_str().expect("sbatch"),
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            sacct.to_str().expect("sacct"),
            "--",
            "echo",
            "hi",
        ]);
        let out = run_cli(root, &args);
        assert_success(&out);
    }
}

#[test]
fn notebook_preflight_prepare_tcp_follow_and_local_guard_paths() {
    let tmpdir = safe_cache_dir();
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");

    let srun = write_fake_srun(root);
    let scontrol = write_fake_scontrol(root);
    let scancel_log = root.join("scancel.log");
    let scancel = write_fake_scancel(root, &scancel_log, true);

    let settings = root.join("settings.toml");
    fs::write(
        &settings,
        format!(
            "[defaults.cache]\ndir = \"{}\"\n[defaults.binaries]\nscontrol = \"{}\"\nscancel = \"{}\"\n",
            cache_dir.display(),
            scontrol.display(),
            scancel.display()
        ),
    )
    .expect("settings");

    // 1. Failing preflight exits 3.
    let pf_fail = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "notebook",
            "--backend",
            "host",
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--sbatch-bin",
            "/definitely/missing-sbatch",
        ],
    );
    assert_failure(&pf_fail);
    assert_eq!(pf_fail.status.code(), Some(3));

    // 2. Passing preflight + prepare + TCP readiness (rstudio) + --follow.
    let squeue_counter = root.join("squeue.count");
    let squeue = root.join("fake-squeue-seq");
    write_script(
        &squeue,
        &format!(
            r#"#!/usr/bin/env bash
c=0
if [ -f "{cnt}" ]; then c=$(cat "{cnt}"); fi
c=$((c + 1))
echo "$c" > "{cnt}"
if [ "$c" -le 2 ]; then
    echo "RUNNING"
else
    exit 0
fi
"#,
            cnt = squeue_counter.display()
        ),
    );
    let sacct_state = root.join("sacct.state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct");
    let sacct = write_fake_sacct(root, &sacct_state);

    let sbatch = root.join("fake-sbatch-rstudio");
    write_script(
        &sbatch,
        &format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
mkdir -p "{root}/.hpc-compose/77501/logs"
echo "rstudio ready" > "{root}/.hpc-compose/77501/logs/notebook.log"
cat > "{root}/.hpc-compose/77501/state.json" <<'EOF'
{{"job_id":"77501","job_status":"RUNNING","services":[{{"service_name":"notebook","nodelist":"gpu09","healthy":true}}]}}
EOF
echo "Submitted batch job 77501"
"#,
            root = root.display()
        ),
    );

    let follow_out = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "notebook",
            "--kind",
            "rstudio",
            "--backend",
            "host",
            "--follow",
            "--timeout",
            "10s",
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--sbatch-bin",
            sbatch.to_str().expect("sbatch"),
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            sacct.to_str().expect("sacct"),
        ],
    );
    assert_success(&follow_out);
    assert!(
        stdout_text(&follow_out).contains("notebook:"),
        "{}",
        stdout_text(&follow_out)
    );

    // 3. `--local` on non-Linux fails cleanly with host platform error.
    if cfg!(not(target_os = "linux")) {
        let local_err = run_cli(
            root,
            &[
                "--settings-file",
                settings.to_str().expect("settings"),
                "notebook",
                "--local",
                "--backend",
                "pyxis",
                "--no-preflight",
                "--skip-prepare",
            ],
        );
        assert_failure(&local_err);
        assert!(
            stderr_text(&local_err).contains("only supported on Linux"),
            "{}",
            stderr_text(&local_err)
        );
    }
}
