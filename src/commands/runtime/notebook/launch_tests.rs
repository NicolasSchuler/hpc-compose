
use std::collections::BTreeSet;
use std::fs;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::time::Duration;

use crate::job::{
    observations::{SchedulerOptions, SchedulerStatus},
    repository::{SchedulerSource, SubmissionBackend},
};

use super::{
    NOTEBOOK_FAILURE_LOG_TAIL_BYTES, NOTEBOOK_FAILURE_LOG_TAIL_LINES, NotebookDryRunOutput,
    NotebookSchedulerWatch, ServiceRuntimeStateFile, SubmissionRecord,
    default_notebook_script_path, first_nodelist_host, local_notebook_has_ended,
    local_notebook_is_alive, notebook_failure_log_tail, notebook_job_ended_error,
    notebook_queue_wait_interrupted, wait_for_notebook_log, wait_for_notebook_tcp_ready,
};

#[test]
fn notebook_job_ended_error_redacts_sanitizes_and_bounds_log_tails() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let image = root.join("local.sqsh");
    fs::write(&image, "sqsh").expect("image");
    let compose = root.join("nb.yaml");
    fs::write(
            &compose,
            format!(
                "name: nb\nservices:\n  notebook:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
                image.display(),
                root.join("cache").display()
            ),
        )
        .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("nb.sbatch"),
        &plan,
        "4242",
        SubmissionBackend::Slurm,
    )
    .expect("record");

    let token = "0123456789abcdef0123456789abcdef";
    let secret = "hf-secret-value-123";
    let notebook_log = root.join("notebook.log");
    let mut log = (0..2_000)
        .map(|index| format!("filler line {index}\n"))
        .collect::<String>();
    log.push_str(&format!(
        "[I] Jupyter Server is running at http://node07:8888/lab?token={token}\n"
    ));
    log.push_str("\x1b]0;retitled\x07\x1b[2J\x1b[31mcleared screen\x1b[0m\n");
    log.push_str(&format!("HF_TOKEN={secret}\n"));
    log.push_str("Traceback: boom\n");
    fs::write(&notebook_log, log).expect("notebook log");
    // A huge line right before the last one: the byte window cuts it, so
    // it is dropped instead of shown partially.
    fs::create_dir_all(record.batch_log.parent().expect("batch dir")).expect("batch dir");
    fs::write(
        &record.batch_log,
        format!("{}\nlast batch line {token}\n", "z".repeat(100 * 1024)),
    )
    .expect("batch log");

    let status = SchedulerStatus {
        state: "FAILED".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: None,
    };
    let redacted = BTreeSet::from([token.to_string(), secret.to_string()]);
    let message = notebook_job_ended_error(&record, &status, &notebook_log, &redacted).to_string();

    assert!(
        message.starts_with(
            "notebook job 4242 ended with scheduler state FAILED before the server became ready"
        ),
        "{message}"
    );
    assert!(!message.contains(token), "{message}");
    assert!(!message.contains(secret), "{message}");
    assert!(message.contains("lab?token=<redacted>"), "{message}");
    assert!(message.contains("HF_TOKEN=<redacted>"), "{message}");
    assert!(message.contains("last batch line <redacted>"), "{message}");
    assert!(
        !message.chars().any(|ch| ch.is_control() && ch != '\n'),
        "terminal controls must be stripped: {message:?}"
    );
    assert!(message.contains("  cleared screen\n"), "{message}");
    assert!(message.contains("  Traceback: boom\n"), "{message}");
    assert!(!message.contains("zzzz"), "a cut line is never shown");
    let notebook_section = message.split("batch log").next().expect("notebook section");
    assert_eq!(
        notebook_section.matches("\n  ").count(),
        NOTEBOOK_FAILURE_LOG_TAIL_LINES
    );
    assert!(
        message.len() < 2 * NOTEBOOK_FAILURE_LOG_TAIL_BYTES as usize,
        "log excerpts are bounded: {} bytes",
        message.len()
    );
    assert!(message.contains("hpc-compose logs -f "), "{message}");
    assert!(message.contains("--job-id 4242"), "{message}");
}

#[test]
fn notebook_queue_wait_interrupt_names_the_job_and_follow_ups() {
    let err = notebook_queue_wait_interrupted("4242", " -f 'nb.yaml'");
    assert_eq!(err.phase, "queue wait");
    assert_eq!(
        err.to_string(),
        "interrupted during queue wait; notebook job 4242 keeps its place in the queue; reattach with `hpc-compose watch -f 'nb.yaml' --job-id 4242` or stop it with `hpc-compose cancel -f 'nb.yaml' --job-id 4242`"
    );
}

#[test]
fn notebook_dry_run_output_preserves_exact_pretty_json_bytes() {
    let output = NotebookDryRunOutput {
        schema_version: 1,
        dry_run: true,
        submitted: false,
        kind: "jupyter".to_string(),
        script_path: PathBuf::from("scripts/notebook.sbatch"),
        cache_dir: PathBuf::from("cache"),
    };

    let actual =
        crate::output::to_pretty_json(&output).expect("serialize notebook dry-run fixture");
    let expected = r#"{
  "schema_version": 1,
  "dry_run": true,
  "submitted": false,
  "kind": "jupyter",
  "script_path": "scripts/notebook.sbatch",
  "cache_dir": "cache"
}"#;
    assert_eq!(actual, expected);
    assert!(!actual.ends_with('\n'));
}

#[test]
fn first_nodelist_host_splits_commas_and_whitespace() {
    assert_eq!(first_nodelist_host("n1 n2"), Some("n1".to_string()));
    assert_eq!(first_nodelist_host("n1,n2"), Some("n1".to_string()));
    assert_eq!(
        first_nodelist_host("  gpu01\tgpu02 "),
        Some("gpu01".to_string())
    );
    assert_eq!(first_nodelist_host("   "), None);
}

#[cfg(unix)]
#[test]
fn wait_for_notebook_tcp_ready_rejects_log_errors_and_dead_local_supervisors() {
    use std::net::TcpListener;
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let compose = root.join("compose.yaml");
    fs::write(
            &compose,
            format!(
                "name: nb-tcp\nslurm:\n  cache_dir: {}\nservices:\n  notebook:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                root.join("cache").display()
            ),
        )
        .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

    // Case 1 (Slurm): log says `rserver: command not found` and Slurm reports FAILED.
    // Readiness must fail immediately instead of matching the log text.
    let slurm_record = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("nb.sbatch"),
        &plan,
        "91001",
        SubmissionBackend::Slurm,
    )
    .expect("slurm record");
    let slurm_log = root.join("notebook-slurm.log");
    fs::write(&slurm_log, "sh: 1: rserver: command not found\n").expect("write log");
    let squeue_bin = root.join("fake-squeue");
    let sacct_bin = root.join("fake-sacct");
    fs::write(&squeue_bin, "#!/bin/sh\nexit 0\n").expect("squeue");
    fs::write(&sacct_bin, "#!/bin/sh\necho 'FAILED|0|0|None'\n").expect("sacct");
    for bin in [&squeue_bin, &sacct_bin] {
        fs::set_permissions(bin, PermissionsExt::from_mode(0o755)).expect("chmod");
    }
    let sched_opts = SchedulerOptions {
        squeue_bin: squeue_bin.display().to_string(),
        sacct_bin: sacct_bin.display().to_string(),
    };
    let redacted = BTreeSet::new();
    let err = wait_for_notebook_tcp_ready(
        &slurm_record,
        &slurm_log,
        8787,
        Duration::from_secs(5),
        false,
        &redacted,
        Some(NotebookSchedulerWatch {
            record: &slurm_record,
            options: &sched_opts,
            context_args: "",
            redacted_values: &redacted,
        }),
    )
    .expect_err("failed job with rserver error must not report ready");
    assert!(
        err.to_string()
            .contains("ended with scheduler state FAILED"),
        "{err:#}"
    );

    // Case 2 (--local): an unrelated listener occupies 127.0.0.1:<port>,
    // while the tracked local supervisor PID is already dead.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let local_record = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("nb-local.sh"),
        &plan,
        "local-91002",
        SubmissionBackend::Local,
    )
    .expect("local record");
    let state_path = hpc_compose::job::repository::state_path_for_record(&local_record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir");
    fs::write(
        &state_path,
        serde_json::json!({
            "job_status": "RUNNING",
            "supervisor_pid": u32::MAX,
            "services": []
        })
        .to_string(),
    )
    .expect("write local state");
    let local_log = root.join("notebook-local.log");
    fs::write(&local_log, "rserver: command not found\n").expect("write local log");

    let local_err = wait_for_notebook_tcp_ready(
        &local_record,
        &local_log,
        port,
        Duration::from_secs(5),
        true,
        &redacted,
        None,
    )
    .expect_err("dead local supervisor must not accept an unrelated TCP listener");
    assert!(local_err.to_string().contains("ended"), "{local_err:#}");
    drop(listener);
}

#[test]
fn notebook_failure_log_tail_handles_missing_redaction_and_truncation() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let missing = tmp.path().join("does-not-exist.log");
    assert!(notebook_failure_log_tail(&missing, &BTreeSet::new()).is_empty());

    let log_path = tmp.path().join("nb.log");
    let secret = "tok-super-secret-999";
    let mut content = String::new();
    // Exceed the 8 KiB tail window so the first cut line is dropped.
    content.push_str(&"X".repeat(NOTEBOOK_FAILURE_LOG_TAIL_BYTES as usize + 128));
    content.push('\n');
    content.push_str(&format!(
        "\x1b[31murl=http://node:8888/?token={secret}\x1b[0m\n"
    ));
    content.push_str("plain trailing line\n");
    fs::write(&log_path, content).expect("write log");

    let redacted = BTreeSet::from([secret.to_string()]);
    let tail = notebook_failure_log_tail(&log_path, &redacted);
    assert_eq!(
        tail,
        vec![
            "url=http://node:8888/?token=<redacted>".to_string(),
            "plain trailing line".to_string(),
        ]
    );
}

#[cfg(unix)]
#[test]
fn wait_for_notebook_tcp_ready_succeeds_on_loopback_listener_and_times_out_immediately() {
    use std::net::TcpListener;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let compose = root.join("compose.yaml");
    fs::write(
            &compose,
            format!(
                "name: nb-tcp-ok\nslurm:\n  cache_dir: {}\nservices:\n  notebook:\n    image: alpine:3.20\n    command: [echo, ok]\n",
                root.join("cache").display()
            ),
        )
        .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

    // Local success via ephemeral loopback TcpListener while current PID is live supervisor.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let local_record = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("nb-local.sh"),
        &plan,
        "local-91100",
        SubmissionBackend::Local,
    )
    .expect("local record");
    let state_path = hpc_compose::job::repository::state_path_for_record(&local_record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir");
    fs::write(
        &state_path,
        serde_json::json!({
            "job_status": "RUNNING",
            "supervisor_pid": std::process::id(),
            "services": []
        })
        .to_string(),
    )
    .expect("write local state");
    let local_log = root.join("local-nb.log");
    fs::write(&local_log, "rstudio listening\n").expect("write log");
    let redacted = BTreeSet::new();

    let body = wait_for_notebook_tcp_ready(
        &local_record,
        &local_log,
        port,
        Duration::from_secs(2),
        true,
        &redacted,
        None,
    )
    .expect("live supervisor + loopback listener should report ready");
    assert!(body.contains("rstudio listening"), "{body}");
    drop(listener);

    // Local immediate timeout when port is not listening (port = 0 skips TCP connect).
    let timeout_err = wait_for_notebook_tcp_ready(
        &local_record,
        &local_log,
        0,
        Duration::ZERO,
        true,
        &redacted,
        None,
    )
    .expect_err("zero timeout should fail immediately");
    assert!(
        timeout_err
            .to_string()
            .contains("notebook did not become ready within 0s"),
        "{timeout_err:#}"
    );

    // Slurm mode: healthy service in runtime state returns Ok; terminal state fails; zero timeout includes cancel hint.
    let slurm_record = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("nb-slurm.sbatch"),
        &plan,
        "91101",
        SubmissionBackend::Slurm,
    )
    .expect("slurm record");
    let squeue_bin = root.join("fake-squeue");
    let sacct_bin = root.join("fake-sacct");
    crate::platform::write_test_script(&squeue_bin, "#!/bin/sh\necho '91101|RUNNING|None'\n");
    crate::platform::write_test_script(&sacct_bin, "#!/bin/sh\nexit 0\n");
    let sched_opts = SchedulerOptions {
        squeue_bin: squeue_bin.display().to_string(),
        sacct_bin: sacct_bin.display().to_string(),
    };
    let slurm_state_path = hpc_compose::job::repository::state_path_for_record(&slurm_record);
    fs::create_dir_all(slurm_state_path.parent().expect("state dir")).expect("mkdir");
    fs::write(
        &slurm_state_path,
        serde_json::json!({
            "job_status": "RUNNING",
            "services": [{ "service_name": "notebook", "healthy": true }]
        })
        .to_string(),
    )
    .expect("write slurm state");
    let slurm_ready = wait_for_notebook_tcp_ready(
        &slurm_record,
        &local_log,
        8787,
        Duration::from_secs(2),
        false,
        &redacted,
        Some(NotebookSchedulerWatch {
            record: &slurm_record,
            options: &sched_opts,
            context_args: " -f nb.yaml",
            redacted_values: &redacted,
        }),
    )
    .expect("healthy runtime state should report ready");
    assert!(slurm_ready.contains("rstudio listening"), "{slurm_ready}");

    // Slurm terminal runtime state fails cleanly even if squeue hasn't caught up.
    fs::write(
        &slurm_state_path,
        serde_json::json!({
            "job_status": "FAILED",
            "services": []
        })
        .to_string(),
    )
    .expect("write terminal slurm state");
    let slurm_term_err = wait_for_notebook_tcp_ready(
        &slurm_record,
        &local_log,
        8787,
        Duration::from_secs(2),
        false,
        &redacted,
        Some(NotebookSchedulerWatch {
            record: &slurm_record,
            options: &sched_opts,
            context_args: " -f nb.yaml",
            redacted_values: &redacted,
        }),
    )
    .expect_err("terminal runtime state must fail");
    assert!(
        slurm_term_err.to_string().contains("ended (FAILED)"),
        "{slurm_term_err:#}"
    );

    // Slurm zero timeout includes cancel hint.
    let _ = fs::remove_file(&slurm_state_path);
    let slurm_timeout_err = wait_for_notebook_tcp_ready(
        &slurm_record,
        &local_log,
        8787,
        Duration::ZERO,
        false,
        &redacted,
        Some(NotebookSchedulerWatch {
            record: &slurm_record,
            options: &sched_opts,
            context_args: " -f nb.yaml",
            redacted_values: &redacted,
        }),
    )
    .expect_err("zero timeout in slurm mode should fail");
    assert!(
        slurm_timeout_err
            .to_string()
            .contains("hpc-compose cancel -f nb.yaml --job-id 91101"),
        "{slurm_timeout_err:#}"
    );
}

#[test]
fn wait_for_notebook_log_and_local_state_helpers_cover_match_timeout_and_liveness() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let log_path = tmp.path().join("jupyter.log");

    // Invalid regex returns context error.
    let bad_re = wait_for_notebook_log(&log_path, "[unclosed", Duration::ZERO, None)
        .expect_err("invalid regex");
    assert!(
        bad_re.to_string().contains("not a valid regex"),
        "{bad_re:#}"
    );

    // Immediate timeout on missing log.
    let timeout_err = wait_for_notebook_log(&log_path, "http://", Duration::ZERO, None)
        .expect_err("missing log zero timeout");
    assert!(
        timeout_err
            .to_string()
            .contains("notebook did not become ready within 0s"),
        "{timeout_err:#}"
    );

    // Immediate match returns full log content.
    fs::write(
        &log_path,
        "Jupyter Server is running at http://node01:8888/lab\n",
    )
    .expect("write log");
    let matched = wait_for_notebook_log(&log_path, "http://", Duration::from_secs(1), None)
        .expect("pattern match");
    assert!(matched.contains("http://node01:8888/lab"), "{matched}");

    // Default script paths and local liveness helpers.
    assert_eq!(
        default_notebook_script_path(tmp.path(), true),
        tmp.path().join("hpc-compose-notebook.local.sh")
    );
    assert_eq!(
        default_notebook_script_path(tmp.path(), false),
        tmp.path().join("hpc-compose-notebook.sbatch")
    );
    assert!(!local_notebook_is_alive(None));
    assert!(!local_notebook_has_ended(None));

    let exited_service_state: hpc_compose::job::observations::ServiceRuntimeStateFile =
        serde_json::from_value(serde_json::json!({
            "job_status": "RUNNING",
            "services": [{
                "service_name": "notebook",
                "launcher_pid": u32::MAX,
                "last_exit_code": 1
            }]
        }))
        .expect("state json");
    assert!(!local_notebook_is_alive(Some(&exited_service_state)));
    assert!(local_notebook_has_ended(Some(&exited_service_state)));
}

#[test]
fn notebook_wait_and_failure_helpers_cover_error_detail_and_healthy_branches() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();

    // Directory path fails read_to_string (non-NotFound error).
    let dir_as_log = root.join("log-dir");
    fs::create_dir_all(&dir_as_log).unwrap();
    assert!(
        wait_for_notebook_log(&dir_as_log, "ready", Duration::ZERO, None)
            .expect_err("dir log error")
            .to_string()
            .contains("failed to read notebook log")
    );

    // notebook_failure_log_tail: missing file and directory (unreadable bytes) both return empty.
    let redacted = BTreeSet::new();
    assert!(notebook_failure_log_tail(&root.join("missing.log"), &redacted).is_empty());
    assert!(notebook_failure_log_tail(&dir_as_log, &redacted).is_empty());

    // Existing non-matching log + scheduler watch zero timeout includes cancel hint.
    let non_matching_log = root.join("notebook.log");
    fs::write(&non_matching_log, "starting server...\n").unwrap();
    let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "notebook",
        "job_id": "92001",
        "submitted_at": 1,
        "compose_file": root.join("nb.yaml").display().to_string(),
        "submit_dir": root.display().to_string(),
        "script_path": root.join("nb.sbatch").display().to_string(),
        "cache_dir": root.join("cache").display().to_string(),
        "batch_log": root.join("slurm-92001.out").display().to_string(),
        "batch_log_managed": false,
        "service_logs": {
            "notebook": non_matching_log.display().to_string()
        }
    }))
    .unwrap();
    let sched_opts = SchedulerOptions {
        squeue_bin: "/definitely/missing-squeue".to_string(),
        sacct_bin: "/definitely/missing-sacct".to_string(),
    };
    let timeout_err = wait_for_notebook_log(
        &non_matching_log,
        "READY_TOKEN",
        Duration::ZERO,
        Some(NotebookSchedulerWatch {
            record: &record,
            options: &sched_opts,
            context_args: " -f nb.yaml",
            redacted_values: &redacted,
        }),
    )
    .expect_err("non-matching zero timeout");
    assert!(
        timeout_err
            .to_string()
            .contains("hpc-compose cancel -f nb.yaml --job-id 92001"),
        "{timeout_err:#}"
    );

    // notebook_job_ended_error includes optional scheduler detail.
    let status = SchedulerStatus {
        state: "OUT_OF_MEMORY".to_string(),
        source: hpc_compose::job::repository::SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: Some("oom-kill event".to_string()),
    };
    let ended_err = notebook_job_ended_error(&record, &status, &non_matching_log, &redacted);
    assert!(ended_err.to_string().contains("(oom-kill event)"));

    // Terminal runtime state marks local notebook not alive and ended.
    let terminal_state: ServiceRuntimeStateFile = serde_json::from_value(serde_json::json!({
        "job_status": "FAILED",
        "services": []
    }))
    .unwrap();
    assert!(!local_notebook_is_alive(Some(&terminal_state)));
    assert!(local_notebook_has_ended(Some(&terminal_state)));

    // Local TCP wait succeeds immediately when live supervisor + healthy service in state.json.
    let state_dir = root.join(".hpc-compose/92001");
    fs::create_dir_all(&state_dir).unwrap();
    fs::write(
        state_dir.join("state.json"),
        serde_json::json!({
            "job_status": "RUNNING",
            "supervisor_pid": std::process::id(),
            "services": [{
                "service_name": "notebook",
                "healthy": true
            }]
        })
        .to_string(),
    )
    .unwrap();
    let local_ready = wait_for_notebook_tcp_ready(
        &record,
        &non_matching_log,
        8787,
        Duration::from_secs(1),
        true,
        &redacted,
        None,
    )
    .expect("local healthy state");
    assert!(local_ready.contains("starting server"));

    // Slurm TCP wait succeeds when healthy service in state.json.
    let slurm_ready = wait_for_notebook_tcp_ready(
        &record,
        &non_matching_log,
        8787,
        Duration::from_secs(1),
        false,
        &redacted,
        None,
    )
    .expect("slurm healthy state");
    assert!(slurm_ready.contains("starting server"));
}
