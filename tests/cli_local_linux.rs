use std::fs;
#[cfg(target_os = "linux")]
use std::path::Path;
#[cfg(target_os = "linux")]
use std::thread;
#[cfg(target_os = "linux")]
use std::time::Duration;

use crate::support::*;
#[cfg(target_os = "linux")]
use hpc_compose::job::{build_submission_record, load_submission_record, write_submission_record};
#[cfg(target_os = "linux")]
use serde_json::Value;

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
