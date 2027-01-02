use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use super::super::clean::clean;
use super::super::common::{
    image_refs_from_plan, purge_record, resolve_tracked_record, tracked_cached_artifacts,
    watch_with_fallback,
};
use super::super::dev::{
    DevWatchTarget, canonical_dev_path, collect_dev_snapshot, detect_dev_changes,
    infer_dev_watch_targets, write_dev_restart_request,
};
use super::super::jobs::jobs_list;
#[cfg(not(target_os = "linux"))]
use super::super::local::ensure_local_host_supported;
use super::super::local::{
    active_local_supervisor, ensure_local_plan_supported, generate_local_job_id, kill_pid,
    print_tracked_submission, rollback_local_tracking, spawn_local_supervisor,
    warn_local_ignored_scheduler_settings, write_local_runtime_state_stub,
};
use super::super::smoke_test::{
    evaluate_preemption_snapshot, evaluate_smoke_snapshot, validate_preemption_contract,
};
use super::super::tmux::tmux_tail_command;
use super::super::up::{LaunchOptions, launch_with_options};
use super::super::*;
use super::{
    context_for, resolved_string, write_compose, write_local_compose,
    write_local_compose_with_services,
};
use crate::cli::{HoldOnExit, OutputFormat, StatsOutputFormat, WatchMode};
use crate::commands::load;
use crate::domain::service_step_name;
use crate::job::observations::SchedulerOptions;
use crate::job::repository::{
    SubmissionBackend, SubmissionKind, SubmissionRecord, build_submission_record_with_backend,
    jobs_dir_for, load_submission_record, state_path_for_record, write_submission_record,
};
use crate::planner::{ImageSource, ServicePlacementMode};
use crate::spec::ServiceFailureMode;
use crate::watch_ui;

#[test]
fn detect_dev_changes_reports_modified_targets_once() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().to_path_buf();
    fs::write(root.join("a.txt"), "one").expect("write");
    let snapshot = collect_dev_snapshot(&root).expect("snapshot");
    let mut targets = vec![DevWatchTarget {
        root: root.clone(),
        services: BTreeSet::from(["api".to_string()]),
        snapshot,
    }];

    // No change yet.
    assert!(detect_dev_changes(&mut targets).is_empty());

    // A differently-sized rewrite is detected and the snapshot advances.
    fs::write(root.join("a.txt"), "modified-content").expect("rewrite");
    let affected = detect_dev_changes(&mut targets);
    assert!(affected.contains("api"));

    // The advanced snapshot means a second pass is clean.
    assert!(detect_dev_changes(&mut targets).is_empty());
}

#[test]
fn dev_restart_request_is_published_atomically() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let services = BTreeSet::from(["api".to_string(), "worker".to_string()]);

    let path = write_dev_restart_request(tmpdir.path(), &services).expect("write request");

    let request_dir = tmpdir.path().join("restart");
    assert_eq!(path.parent(), Some(request_dir.as_path()));
    let filename = path
        .file_name()
        .and_then(|name| name.to_str())
        .expect("request filename");
    let timestamp = filename
        .strip_prefix(&format!("restart-{}-", std::process::id()))
        .and_then(|value| value.strip_suffix(".request"))
        .expect("restart request filename format");
    timestamp.parse::<u128>().expect("millisecond timestamp");
    assert_eq!(
        fs::read_to_string(&path).expect("read request"),
        "api\nworker\n"
    );
    assert!(
        fs::read_dir(&request_dir)
            .expect("read request dir")
            .filter_map(Result::ok)
            .all(|entry| !entry.file_name().to_string_lossy().contains(".tmp.")),
        "restart request writes should not leave visible temp files"
    );
}

#[test]
fn dev_watch_inference_uses_directory_mounts_and_explicit_roots() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let source_dir = tmpdir.path().join("src");
    let relative_source_dir = tmpdir.path().join("relative-src");
    let explicit_dir = tmpdir.path().join("extra");
    let cache_dir = tmpdir.path().join("cache");
    let file_mount = tmpdir.path().join("settings.toml");
    fs::create_dir_all(&source_dir).expect("source dir");
    fs::create_dir_all(&relative_source_dir).expect("relative source dir");
    fs::create_dir_all(&explicit_dir).expect("explicit dir");
    fs::create_dir_all(&cache_dir).expect("cache dir");
    fs::write(&file_mount, "x").expect("file mount");
    let compose = tmpdir.path().join("compose-dev.yaml");
    fs::write(
            &compose,
            format!(
                "name: demo\nslurm:\n  cache_dir: {}\nservices:\n  api:\n    image: {}\n    command: /bin/true\n    volumes:\n      - {}:/workspace\n      - ./relative-src:/relative\n      - {}:/config.toml:ro\n      - {}:/cache\n  worker:\n    image: {}\n    command: /bin/true\n    volumes:\n      - {}:/workspace\n",
                cache_dir.display(),
                local_image.display(),
                source_dir.display(),
                file_mount.display(),
                cache_dir.display(),
                local_image.display(),
                source_dir.display(),
            ),
        )
        .expect("compose");
    let plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let targets =
        infer_dev_watch_targets(&plan, tmpdir.path(), std::slice::from_ref(&explicit_dir))
            .expect("watch targets");
    let source_dir = canonical_dev_path(&source_dir);
    let relative_source_dir = canonical_dev_path(&relative_source_dir);
    let explicit_dir = canonical_dev_path(&explicit_dir);
    let cache_dir = canonical_dev_path(&cache_dir);
    let file_mount = canonical_dev_path(&file_mount);
    let source = targets
        .iter()
        .find(|target| target.root == source_dir)
        .expect("source target");
    assert!(source.services.contains("api"));
    assert!(source.services.contains("worker"));
    let relative_source = targets
        .iter()
        .find(|target| target.root == relative_source_dir)
        .unwrap_or_else(|| panic!("relative source target missing from {targets:#?}"));
    assert!(relative_source.services.contains("api"));
    assert!(!targets.iter().any(|target| target.root == cache_dir));
    assert!(!targets.iter().any(|target| target.root == file_mount));
    let explicit = targets
        .iter()
        .find(|target| target.root == explicit_dir)
        .expect("explicit target");
    assert_eq!(
        explicit.services,
        ["api".to_string(), "worker".to_string()]
            .into_iter()
            .collect()
    );

    let before = collect_dev_snapshot(&source_dir).expect("snapshot before");
    fs::write(source_dir.join("main.py"), "print('hi')\n").expect("source change");
    let after = collect_dev_snapshot(&source_dir).expect("snapshot after");
    assert_ne!(before, after);
}

#[test]
fn smoke_evaluation_rejects_missing_readiness_and_completion() {
    let snapshot = hpc_compose::job::observations::StatusSnapshot {
        record: SubmissionRecord {
            schema_version: 2,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "123".into(),
            submitted_at: 1,
            compose_file: PathBuf::from("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: PathBuf::from("/tmp"),
            script_path: PathBuf::from("job.sbatch"),
            cache_dir: PathBuf::from("/tmp/cache"),
            runtime_root: None,
            batch_log: PathBuf::from("slurm-123.out"),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        },
        scheduler: hpc_compose::job::observations::SchedulerStatus {
            state: "COMPLETED".into(),
            source: hpc_compose::job::repository::SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: None,
        },
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: PathBuf::from("/tmp/logs"),
        batch_log: hpc_compose::job::observations::BatchLogStatus {
            path: PathBuf::from("slurm-123.out"),
            present: true,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: vec![hpc_compose::job::observations::PsServiceRow {
            service_name: "api".into(),
            path: PathBuf::from("api.log"),
            present: true,
            updated_at: None,
            updated_age_seconds: None,
            log_path: None,
            step_name: None,
            launch_index: Some(0),
            launcher_pid: None,
            healthy: Some(false),
            completed_successfully: Some(false),
            readiness_configured: Some(true),
            status: Some("exited(1)".into()),
            failure_policy_mode: Some("ignore".into()),
            restart_count: Some(0),
            max_restarts: None,
            window_seconds: None,
            max_restarts_in_window: None,
            restart_failures_in_window: None,
            last_exit_code: Some(1),
            started_at: Some(10),
            ready_at: None,
            finished_at: Some(11),
            stop_reason: None,
            duration_seconds: Some(1),
            assertions: None,
            placement_mode: None,
            nodes: None,
            ntasks: None,
            ntasks_per_node: None,
            nodelist: None,
        }],
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };
    let evaluation = evaluate_smoke_snapshot(&snapshot);
    assert!(!evaluation.ok);
    let reason = evaluation.failure_reason.expect("failure reason");
    assert!(reason.contains("api"));
    assert!(reason.contains("readiness"));
    assert!(reason.contains("complete successfully"));
}

#[test]
fn preemption_contract_requires_resume_requeue_signal_and_assertion() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let incomplete = write_compose(tmpdir.path());
    let incomplete_plan = load::load_runtime_plan_from_path(&incomplete).expect("incomplete plan");
    let err = validate_preemption_contract(&incomplete_plan).expect_err("missing contract");
    let message = err.to_string();
    assert!(message.contains("slurm.resume"));
    assert!(message.contains("slurm.requeue: true"));
    assert!(message.contains("slurm.signal"));
    assert!(message.contains("assert"));

    let complete = tmpdir.path().join("preemption.yaml");
    fs::write(
        &complete,
        r#"
name: preemption-test
slurm:
  requeue: true
  signal:
    name: USR1
    at: 5
  resume:
    path: /shared/preemption-test
services:
  app:
    image: docker://python:3.12
    command: /bin/true
    assert:
      exit_code: 0
"#,
    )
    .expect("write preemption compose");
    let complete_plan = load::load_runtime_plan_from_path(&complete).expect("complete plan");
    validate_preemption_contract(&complete_plan).expect("complete contract");
}

fn completed_preemption_snapshot(
    attempt: Option<u32>,
    is_resume: Option<bool>,
    resume_dir: Option<PathBuf>,
    assertion_failures: Vec<String>,
) -> hpc_compose::job::observations::StatusSnapshot {
    hpc_compose::job::observations::StatusSnapshot {
        record: SubmissionRecord {
            schema_version: 2,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "123".into(),
            submitted_at: 1,
            compose_file: PathBuf::from("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: PathBuf::from("/tmp"),
            script_path: PathBuf::from("job.sbatch"),
            cache_dir: PathBuf::from("/tmp/cache"),
            runtime_root: None,
            batch_log: PathBuf::from("slurm-123.out"),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: resume_dir.clone(),
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        },
        scheduler: hpc_compose::job::observations::SchedulerStatus {
            state: "COMPLETED".into(),
            source: hpc_compose::job::repository::SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: None,
        },
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: PathBuf::from("/tmp/logs"),
        batch_log: hpc_compose::job::observations::BatchLogStatus {
            path: PathBuf::from("slurm-123.out"),
            present: true,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: vec![hpc_compose::job::observations::PsServiceRow {
            service_name: "api".into(),
            path: PathBuf::from("api.log"),
            present: true,
            updated_at: None,
            updated_age_seconds: None,
            log_path: None,
            step_name: None,
            launch_index: Some(0),
            launcher_pid: None,
            healthy: Some(true),
            completed_successfully: Some(true),
            readiness_configured: Some(true),
            status: Some("completed".into()),
            failure_policy_mode: Some("fail".into()),
            restart_count: Some(0),
            max_restarts: None,
            window_seconds: None,
            max_restarts_in_window: None,
            restart_failures_in_window: None,
            last_exit_code: Some(0),
            started_at: Some(10),
            ready_at: None,
            finished_at: Some(20),
            stop_reason: None,
            duration_seconds: Some(10),
            assertions: Some(hpc_compose::job::observations::ServiceAssertionStatus {
                configured: true,
                status: Some(if assertion_failures.is_empty() {
                    "passed".into()
                } else {
                    "failed".into()
                }),
                expected_exit_code: Some(0),
                artifacts_contain: None,
                max_duration_seconds: None,
                duration_seconds: Some(10),
                failures: assertion_failures,
            }),
            placement_mode: None,
            nodes: None,
            ntasks: None,
            ntasks_per_node: None,
            nodelist: None,
        }],
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt,
        is_resume,
        resume_dir,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    }
}

#[test]
fn preemption_evaluation_requires_resumed_attempt_and_assertions() {
    let not_resumed = completed_preemption_snapshot(None, Some(false), None, Vec::new());
    let evaluation = evaluate_preemption_snapshot(&not_resumed);
    assert!(!evaluation.ok);
    let reason = evaluation.failure_reason.expect("failure reason");
    assert!(reason.contains("attempt counter"));
    assert!(reason.contains("is_resume=true"));
    assert!(reason.contains("resume directory"));

    let assertion_failed = completed_preemption_snapshot(
        Some(1),
        Some(true),
        Some(PathBuf::from("/shared/preemption-test")),
        vec!["expected marker".into()],
    );
    let evaluation = evaluate_preemption_snapshot(&assertion_failed);
    assert!(!evaluation.ok);
    assert!(
        evaluation
            .failure_reason
            .expect("assert failure reason")
            .contains("assertion failed: expected marker")
    );

    let resumed = completed_preemption_snapshot(
        Some(1),
        Some(true),
        Some(PathBuf::from("/shared/preemption-test")),
        Vec::new(),
    );
    let evaluation = evaluate_preemption_snapshot(&resumed);
    assert!(evaluation.ok);
}

#[test]
fn tmux_tail_command_quotes_log_paths() {
    let command = tmux_tail_command(Path::new("/tmp/demo run/api's log.txt"), 25);
    assert_eq!(
        command,
        "tail -n 25 -F -- '/tmp/demo run/api'\\''s log.txt'"
    );

    let dashed = tmux_tail_command(Path::new("-leading.log"), 10);
    assert_eq!(dashed, "tail -n 10 -F -- '-leading.log'");
}

#[test]
fn runtime_command_wrappers_cover_success_and_error_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(tmpdir.path());
    let context = context_for(&compose, tmpdir.path());
    let local_compose = write_local_compose(tmpdir.path());

    launch_with_options(
        context_for(&local_compose, tmpdir.path()),
        Some(tmpdir.path().join("job.sbatch")),
        PrepareFlags {
            keep_failed_prep: false,
            skip_prepare: true,
            force_rebuild: false,
            no_preflight: true,
            verbose: false,
        },
        LaunchOptions {
            dry_run: true,
            ..LaunchOptions::default()
        },
        None,
        MetricsOverrides::default(),
    )
    .expect("submit dry run");
    launch_with_options(
        context_for(&local_compose, tmpdir.path()),
        Some(tmpdir.path().join("job.json.sbatch")),
        PrepareFlags {
            keep_failed_prep: false,
            skip_prepare: true,
            force_rebuild: false,
            no_preflight: true,
            verbose: false,
        },
        LaunchOptions {
            dry_run: true,
            ..LaunchOptions::default()
        },
        Some(OutputFormat::Json),
        MetricsOverrides::default(),
    )
    .expect("submit dry run json");

    let status_err = status_with_offline(
        context.clone(),
        StatusOptions {
            job_id: Some("12345".into()),
            format: Some(OutputFormat::Json),
            verify: true,
            ..Default::default()
        },
    )
    .expect_err("status should require tracked metadata");
    assert!(status_err.to_string().contains("tracked job '12345'"));

    stats(
        context.clone(),
        StatsCommandOptions {
            job_id: Some("12345".into()),
            format: Some(StatsOutputFormat::Json),
            ..Default::default()
        },
    )
    .expect("stats should degrade when scheduler commands are unavailable");

    let artifacts_err = artifacts(
        context.clone(),
        ArtifactsOptions {
            format: Some(OutputFormat::Json),
            quiet: true,
            ..Default::default()
        },
    )
    .expect_err("artifacts should require a tracked submission");
    assert!(artifacts_err.to_string().contains("no tracked job for "));

    let logs_err = logs(
        context.clone(),
        LogsOptions {
            lines: 10,
            ..Default::default()
        },
    )
    .expect_err("logs should require a tracked submission");
    assert!(logs_err.to_string().contains("no tracked job for "));

    jobs_list(
        false,
        false,
        false,
        &SchedulerOptions::default(),
        Some(OutputFormat::Json),
    )
    .expect("jobs list");
    clean(
        context,
        CleanOptions {
            mode: hpc_compose::job::lifecycle::CleanupMode::Age { age_days: 7 },
            deep: false,
            disk_usage: true,
            dry_run: true,
        },
        Some(OutputFormat::Json),
    )
    .expect("clean");

    let sbatch_path = tmpdir.path().join("fake-sbatch.sh");
    fs::write(
        &sbatch_path,
        "#!/bin/sh\nprintf 'submit boom\\n' >&2\nexit 1\n",
    )
    .expect("fake sbatch");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = fs::metadata(&sbatch_path).expect("metadata").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&sbatch_path, perms).expect("chmod");
    }
    let mut sbatch_context = context_for(&compose, tmpdir.path());
    sbatch_context.binaries.sbatch.value = sbatch_path.to_string_lossy().to_string();
    let submit_err = launch_with_options(
        sbatch_context,
        Some(tmpdir.path().join("submit-fail.sbatch")),
        PrepareFlags {
            keep_failed_prep: false,
            skip_prepare: true,
            force_rebuild: false,
            no_preflight: true,
            verbose: false,
        },
        LaunchOptions::default(),
        None,
        MetricsOverrides::default(),
    )
    .expect_err("sbatch failure");
    assert!(
        submit_err
            .to_string()
            .contains("sbatch failed: submit boom")
    );
}

#[test]
fn local_helper_functions_cover_labels_ids_and_stub_state_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_local_compose_with_services(tmpdir.path());
    let mut runtime_plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    runtime_plan.ordered_services[0].name = "api.worker-1".into();
    runtime_plan.ordered_services[0].failure_policy.mode = ServiceFailureMode::FailJob;
    runtime_plan.ordered_services[0].placement.mode = ServicePlacementMode::PrimaryNode;
    runtime_plan.ordered_services[1].failure_policy.mode = ServiceFailureMode::Ignore;
    runtime_plan.ordered_services[1].placement.mode = ServicePlacementMode::Distributed;
    let mut retry = runtime_plan.ordered_services[1].clone();
    retry.name = "retry".into();
    retry.failure_policy.mode = ServiceFailureMode::RestartOnFailure;
    retry.placement.mode = ServicePlacementMode::Partitioned;
    runtime_plan.ordered_services.push(retry);
    let script_path = tmpdir.path().join("job.local.sh");
    let record = build_submission_record_with_backend(
        &compose,
        tmpdir.path(),
        &script_path,
        &runtime_plan,
        "local-test-123",
        SubmissionBackend::Local,
    )
    .expect("record");

    let local_job_id = generate_local_job_id();
    let (timestamp, pid) = local_job_id
        .strip_prefix("local-")
        .and_then(|value| value.rsplit_once('-'))
        .expect("local job id format");
    timestamp.parse::<u64>().expect("Unix timestamp");
    assert_eq!(pid, std::process::id().to_string());
    assert_eq!(ServiceFailureMode::FailJob.label(), "fail_job");
    assert_eq!(ServiceFailureMode::Ignore.label(), "ignore");
    assert_eq!(
        ServiceFailureMode::RestartOnFailure.label(),
        "restart_on_failure"
    );
    assert_eq!(ServicePlacementMode::PrimaryNode.label(), "primary_node");
    assert_eq!(ServicePlacementMode::Distributed.label(), "distributed");
    assert_eq!(ServicePlacementMode::Partitioned.label(), "partitioned");
    assert_eq!(service_step_name("api"), "hpc-compose:api");
    assert_eq!(
        service_step_name("api.worker-1"),
        "hpc-compose:api_x2e_worker_x2d_1"
    );

    write_local_runtime_state_stub(&record, &runtime_plan, 777).expect("state stub");
    let state_path = state_path_for_record(&record);
    let state: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&state_path).expect("read state"))
            .expect("parse state");
    assert_eq!(state["backend"], serde_json::Value::from("local"));
    assert_eq!(state["supervisor_pid"], serde_json::Value::from(777));
    assert_eq!(state["services"].as_array().map(Vec::len), Some(3));
    assert_eq!(state["services"][0]["service_name"], "api.worker-1");
    assert_eq!(
        state["services"][0]["step_name"],
        "hpc-compose:api_x2e_worker_x2d_1"
    );
    assert_eq!(state["services"][0]["failure_policy_mode"], "fail_job");
    assert_eq!(state["services"][0]["placement_mode"], "primary_node");
    assert_eq!(state["services"][0]["readiness_configured"], true);
    assert_eq!(state["services"][1]["service_name"], "worker");
    assert_eq!(state["services"][1]["failure_policy_mode"], "ignore");
    assert_eq!(state["services"][1]["placement_mode"], "distributed");
    assert_eq!(state["services"][2]["service_name"], "retry");
    assert_eq!(
        state["services"][2]["failure_policy_mode"],
        "restart_on_failure"
    );
    assert_eq!(state["services"][2]["placement_mode"], "partitioned");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mode = fs::metadata(&state_path)
            .expect("state metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "local runtime state should be owner-only");
    }

    assert_eq!(
        active_local_supervisor(&record)
            .expect("supervisor pid")
            .map(|(pid, _)| pid),
        Some(777)
    );

    fs::write(&state_path, "{\"supervisor_pid\":9}").expect("overwrite state");
    write_local_runtime_state_stub(&record, &runtime_plan, 888).expect("existing state");
    let preserved: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&state_path).expect("read preserved"))
            .expect("parse preserved");
    assert_eq!(preserved["supervisor_pid"], serde_json::Value::from(9));
}

#[test]
fn process_helpers_cover_spawn_kill_and_pid_reader_edges() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_local_compose(tmpdir.path());
    let runtime_plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let script_path = tmpdir.path().join("job.local.sh");
    let record = build_submission_record_with_backend(
        &compose,
        tmpdir.path(),
        &script_path,
        &runtime_plan,
        "local-test-456",
        SubmissionBackend::Local,
    )
    .expect("record");

    assert_eq!(
        active_local_supervisor(&record).expect("missing state pid"),
        None
    );

    let state_path = state_path_for_record(&record);
    if let Some(parent) = state_path.parent() {
        fs::create_dir_all(parent).expect("state dir");
    }
    fs::write(&state_path, "{not-json").expect("bad state");
    let parse_err = active_local_supervisor(&record).expect_err("malformed state");
    assert!(parse_err.to_string().contains("failed to parse"));

    fs::write(&script_path, "#!/bin/bash\ntrap 'exit 0' TERM\nsleep 30\n").expect("script");
    let batch_log = tmpdir.path().join("batch.log");
    let pid = spawn_local_supervisor(tmpdir.path(), &script_path, &batch_log).expect("spawn local");
    assert!(batch_log.exists());

    kill_pid(pid).expect("kill child");
    thread::sleep(Duration::from_millis(200));

    let kill_err = kill_pid(u32::MAX).expect_err("unknown pid");
    assert!(kill_err.to_string().contains("failed to signal pid"));
}

#[test]
fn tracking_resolution_and_cache_purge_helpers_cover_edge_cases() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_local_compose(tmpdir.path());
    let runtime_plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let context = context_for(&compose, tmpdir.path());
    let script_path = tmpdir.path().join("job.local.sh");
    let mut older = build_submission_record_with_backend(
        &compose,
        tmpdir.path(),
        &script_path,
        &runtime_plan,
        "local-old",
        SubmissionBackend::Local,
    )
    .expect("older record");
    older.submitted_at = 100;
    let mut newer = build_submission_record_with_backend(
        &compose,
        tmpdir.path(),
        &script_path,
        &runtime_plan,
        "local-new",
        SubmissionBackend::Local,
    )
    .expect("newer record");
    newer.submitted_at = 200;
    write_submission_record(&newer).expect("write newer");
    write_submission_record(&older).expect("write older");

    assert_eq!(
        resolve_tracked_record(&context, None)
            .expect("resolve latest")
            .expect("latest")
            .job_id,
        "local-new"
    );
    assert_eq!(
        resolve_tracked_record(&context, Some("local-old"))
            .expect("resolve explicit")
            .expect("explicit")
            .job_id,
        "local-old"
    );
    assert!(
        resolve_tracked_record(&context, Some("missing"))
            .expect("resolve missing")
            .is_none()
    );

    let mut local_inside_cache = runtime_plan.clone();
    let local = local_inside_cache.cache_dir.join("my-image.sqsh");
    local_inside_cache.ordered_services[0].source = ImageSource::LocalSqsh(local.clone());
    local_inside_cache.ordered_services[0].runtime_image = local;
    assert!(tracked_cached_artifacts(&local_inside_cache).is_empty());
    let missing = tmpdir.path().join("cache/missing.sqsh");

    assert!(
        purge_record(None)
            .expect_err("missing record")
            .to_string()
            .contains("--purge-cache requires tracked submission metadata")
    );
    assert!(
        purge_record(Some(&older))
            .expect_err("empty cached artifacts")
            .to_string()
            .contains("does not contain cached artifact snapshots")
    );
    newer.cached_artifacts = vec![missing.clone()];
    assert_eq!(
        purge_record(Some(&newer))
            .expect("cached artifacts")
            .cached_artifacts,
        vec![missing]
    );
}

#[test]
fn purge_rechecks_other_submissions_after_confirmation_and_removes_only_the_last_reference() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let compose = write_compose(root);
    let plan = load::load_runtime_plan_from_path(&compose).unwrap();
    let service = &plan.ordered_services[0];
    let image = &service.runtime_image;
    fs::create_dir_all(image.parent().unwrap()).unwrap();
    fs::write(image, "image").unwrap();
    let manifest = crate::cache::manifest_path_for(image);
    crate::cache::upsert_base_manifest(
        image,
        &service.name,
        &service.source,
        &crate::runtime_plan::base_image_cache_key(service),
    )
    .unwrap();
    let user_image = plan.cache_dir.join("mine.sif");
    fs::write(&user_image, "my inputs").unwrap();
    let submit = |id: &str| {
        let mut record = build_submission_record_with_backend(
            &compose,
            root,
            &root.join("job.sh"),
            &plan,
            id,
            SubmissionBackend::Local,
        )
        .unwrap();
        record.provenance = Some(crate::job::repository::collect_provenance(
            root,
            "test",
            image_refs_from_plan(&plan),
        ));
        record.cached_artifacts = tracked_cached_artifacts(&plan);
        // Older versions also stored unprepared local images in the snapshot.
        record.cached_artifacts.push(user_image.clone());
        write_submission_record(&record).unwrap();
    };
    let context = context_for(&compose, root);
    let mode = CancelMode::Teardown;
    let options = TeardownOptions {
        purge_cache: true,
        ..Default::default()
    };
    let preview = |id| {
        let mut target = CancelTarget::resolve(&context, Some(id)).unwrap();
        target.plan_purge().unwrap();
        let details = cancel_confirmation_details(&target, mode, options);
        assert!(
            details
                .iter()
                .any(|line| line.ends_with(&*image.to_string_lossy())),
            "{details:?}"
        );
        assert!(!details.iter().any(|line| line.contains("mine.sif")));
        target
    };
    submit("101");
    let first = preview("101");
    submit("102");
    cancel(
        context.clone(),
        first,
        mode,
        options,
        Some(OutputFormat::Json),
        true,
    )
    .unwrap();
    assert!(image.is_file() && manifest.is_file());
    let last = preview("102");
    // A changed sidecar interrupts purge. The canonical record remains for retry.
    let original = fs::read(&manifest).unwrap();
    fs::write(&manifest, "malformed").unwrap();
    let error = cancel(
        context.clone(),
        last,
        mode,
        options,
        Some(OutputFormat::Json),
        true,
    )
    .unwrap_err();
    assert!(error.to_string().contains("failed to parse"), "{error:#}");
    assert!(load_submission_record(&compose, Some("102")).is_ok());
    fs::write(&manifest, original).unwrap();
    cancel(
        context.clone(),
        preview("102"),
        mode,
        options,
        Some(OutputFormat::Json),
        true,
    )
    .unwrap();
    assert!(!image.exists() && !manifest.exists());
    assert_eq!(fs::read_to_string(user_image).unwrap(), "my inputs");
}

#[test]
fn local_submit_support_and_warning_helpers_cover_non_linux_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_local_compose(tmpdir.path());
    let runtime_plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");

    warn_local_ignored_scheduler_settings(&runtime_plan);

    let distributed = tmpdir.path().join("distributed.yaml");
    let local_image = tmpdir.path().join("distributed.sqsh");
    fs::write(&local_image, "sqsh").expect("distributed image");
    fs::write(
            &distributed,
            format!(
                "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\n    slurm:\n      nodes: 2\nslurm:\n  cache_dir: {}\n  nodes: 2\n",
                local_image.display(),
                tmpdir.path().join("cache-distributed").display()
            ),
        )
        .expect("distributed compose");
    let distributed_plan =
        load::load_runtime_plan_from_path(&distributed).expect("distributed plan");
    let distributed_err =
        ensure_local_plan_supported(&distributed_plan).expect_err("distributed unsupported");
    assert_eq!(
        distributed_err.to_string(),
        "--local does not support distributed or partitioned placement; service 'app' uses distributed placement"
    );

    let extra_args = tmpdir.path().join("extra-args.yaml");
    fs::write(
            &extra_args,
            format!(
                "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\n    slurm:\n      extra_srun_args:\n        - --network=site\nslurm:\n  cache_dir: {}\n",
                local_image.display(),
                tmpdir.path().join("cache-extra").display()
            ),
        )
        .expect("extra args compose");
    let extra_args_plan = load::load_runtime_plan_from_path(&extra_args).expect("extra args plan");
    let extra_args_err =
        ensure_local_plan_supported(&extra_args_plan).expect_err("extra args unsupported");
    assert!(extra_args_err.to_string().contains("extra_srun_args"));

    let mpi = tmpdir.path().join("mpi.yaml");
    fs::write(
            &mpi,
            format!(
                "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\n    slurm:\n      mpi:\n        type: pmix\nslurm:\n  cache_dir: {}\n",
                local_image.display(),
                tmpdir.path().join("cache-mpi").display()
            ),
        )
        .expect("mpi compose");
    let mpi_plan = load::load_runtime_plan_from_path(&mpi).expect("mpi plan");
    let mpi_err = ensure_local_plan_supported(&mpi_plan).expect_err("mpi unsupported");
    assert!(mpi_err.to_string().contains("slurm.mpi"));

    let multi_node = tmpdir.path().join("multi-node.yaml");
    fs::write(
            &multi_node,
            format!(
                "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\n    slurm:\n      nodes: 1\nslurm:\n  cache_dir: {}\n  nodes: 2\n",
                local_image.display(),
                tmpdir.path().join("cache-nodes").display()
            ),
        )
        .expect("multi-node compose");
    let multi_node_plan = load::load_runtime_plan_from_path(&multi_node).expect("multi-node plan");
    let multi_node_err =
        ensure_local_plan_supported(&multi_node_plan).expect_err("multi-node unsupported");
    assert!(
        multi_node_err
            .to_string()
            .contains("only single-host specs")
    );

    if env::consts::OS != "linux" {
        let err = ensure_local_host_supported().expect_err("non-linux");
        assert!(err.to_string().contains("only supported on Linux hosts"));
    }
}

#[test]
fn smoke_job_cancellation_is_confirmed_only_when_the_stop_succeeded() {
    use super::super::smoke_test::cancel_smoke_job;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_local_compose(tmpdir.path());
    let runtime_plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let script_path = tmpdir.path().join("smoke.local.sh");
    let mut context = context_for(&compose, tmpdir.path());

    // Local run without a recorded supervisor: nothing was stopped, so the
    // smoke test must not claim it cancelled the job.
    let local = build_submission_record_with_backend(
        &compose,
        tmpdir.path(),
        &script_path,
        &runtime_plan,
        "local-smoke-1",
        SubmissionBackend::Local,
    )
    .expect("local record");
    assert!(!cancel_smoke_job(&context, &local, "was interrupted"));

    // Slurm: only a successful scancel counts.
    let slurm = build_submission_record_with_backend(
        &compose,
        tmpdir.path(),
        &script_path,
        &runtime_plan,
        "4545",
        SubmissionBackend::Slurm,
    )
    .expect("slurm record");
    assert!(!cancel_smoke_job(&context, &slurm, "timed out"));
    let failing = tmpdir.path().join("scancel-fail");
    fs::write(&failing, "#!/bin/sh\nexit 1\n").expect("failing scancel");
    let succeeding = tmpdir.path().join("scancel-ok");
    fs::write(&succeeding, "#!/bin/sh\nexit 0\n").expect("succeeding scancel");
    for script in [&failing, &succeeding] {
        fs::set_permissions(script, std::os::unix::fs::PermissionsExt::from_mode(0o755))
            .expect("chmod");
    }
    context.binaries.scancel = resolved_string(failing.to_str().expect("path"));
    assert!(!cancel_smoke_job(&context, &slurm, "timed out"));
    context.binaries.scancel = resolved_string(succeeding.to_str().expect("path"));
    assert!(cancel_smoke_job(&context, &slurm, "timed out"));
}

#[test]
fn local_watch_cancel_and_rollback_helpers_cover_terminal_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_local_compose(tmpdir.path());
    let runtime_plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let script_path = tmpdir.path().join("watch.local.sh");
    let record = build_submission_record_with_backend(
        &compose,
        tmpdir.path(),
        &script_path,
        &runtime_plan,
        "local-watch-123",
        SubmissionBackend::Local,
    )
    .expect("record");

    write_submission_record(&record).expect("persist record");
    let state_path = state_path_for_record(&record);
    if let Some(parent) = state_path.parent() {
        fs::create_dir_all(parent).expect("state dir");
    }
    fs::write(
        &state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": SubmissionBackend::Local,
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "supervisor_pid": serde_json::Value::Null,
            "services": [],
        }))
        .expect("state json"),
    )
    .expect("write state");

    print_tracked_submission(
        &context_for(&compose, tmpdir.path()),
        &runtime_plan,
        &script_path,
        &record,
        "launched locally",
        false,
    )
    .expect("print local launch result");

    let watch = watch_with_fallback(
        &record,
        &SchedulerOptions {
            squeue_bin: "/definitely/missing-squeue".into(),
            sacct_bin: "/definitely/missing-sacct".into(),
        },
        None,
        5,
        WatchMode::Auto,
        HoldOnExit::Failure,
        watch_ui::WatchPrefs::default(),
    )
    .expect("watch");
    assert!(matches!(
        watch,
        hpc_compose::job::observations::WatchOutcome::Completed(_)
    ));

    let local_context = context_for(&compose, tmpdir.path());
    cancel(
        local_context.clone(),
        CancelTarget::resolve(&local_context, Some(&record.job_id)).expect("target"),
        CancelMode::Teardown,
        TeardownOptions::default(),
        Some(OutputFormat::Json),
        true,
    )
    .expect("cancel local without pid");

    write_submission_record(&record).expect("rewrite record");
    if let Some(parent) = state_path.parent() {
        fs::create_dir_all(parent).expect("recreate state dir");
    }
    let write_running_state = |pid: u32, job_status: &str| {
        fs::write(
            &state_path,
            serde_json::to_vec_pretty(&serde_json::json!({
                "backend": SubmissionBackend::Local,
                "job_status": job_status,
                "job_exit_code": serde_json::Value::Null,
                "supervisor_pid": pid,
                "services": [],
            }))
            .expect("running state json"),
        )
        .expect("write running state");
    };

    // A recycled PID that now runs an unrelated program is never signaled.
    let mut unrelated = Command::new("sleep")
        .arg("30")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn unrelated sleep");
    write_running_state(unrelated.id(), "RUNNING");
    cancel(
        local_context.clone(),
        CancelTarget::resolve(&local_context, Some(&record.job_id)).expect("target"),
        CancelMode::StopOnly,
        TeardownOptions::default(),
        None,
        true,
    )
    .expect("cancel with recycled pid");
    assert!(
        unrelated.try_wait().expect("poll unrelated").is_none(),
        "an unrelated process reusing the supervisor pid must not be signaled"
    );

    // The real supervisor runs `bash <launcher script>` and is stopped.
    fs::write(&script_path, "while :; do sleep 1; done\n").expect("launcher script");
    let mut supervisor = Command::new("bash")
        .arg(&script_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn supervisor");
    // A terminal runtime state means the supervisor already finished: even a
    // live matching PID is left alone.
    write_running_state(supervisor.id(), "COMPLETED");
    cancel(
        local_context.clone(),
        CancelTarget::resolve(&local_context, Some(&record.job_id)).expect("target"),
        CancelMode::StopOnly,
        TeardownOptions::default(),
        None,
        true,
    )
    .expect("cancel terminal local");
    assert!(
        supervisor.try_wait().expect("poll supervisor").is_none(),
        "a job recorded as terminal must not be signaled"
    );
    write_running_state(supervisor.id(), "RUNNING");
    cancel(
        local_context.clone(),
        CancelTarget::resolve(&local_context, Some(&record.job_id)).expect("target"),
        CancelMode::StopOnly,
        TeardownOptions::default(),
        None,
        true,
    )
    .expect("cancel running local");
    supervisor.wait().expect("wait for cancelled supervisor");
    unrelated.kill().expect("kill unrelated sleep");
    unrelated.wait().expect("reap unrelated sleep");

    let reservation_compose = tmpdir.path().join("compose-reservation.yaml");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(
            &reservation_compose,
            format!(
                "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n  error: local.err\n  submit_args:\n    - --exclusive\n",
                local_image.display(),
                tmpdir.path().join("cache-reservation").display()
            ),
        )
        .expect("reservation compose");
    let reservation_plan =
        load::load_runtime_plan_from_path(&reservation_compose).expect("reservation runtime plan");
    warn_local_ignored_scheduler_settings(&reservation_plan);

    // First-class reservation/licenses exercise their own --local ignore warnings.
    // Kept separate from `reservation_compose` above, which exercises an
    // unmodeled raw scheduler option while this one covers typed fields.
    let first_class_compose = tmpdir.path().join("compose-first-class.yaml");
    fs::write(
            &first_class_compose,
            format!(
                "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n  reservation: maint_2026\n  licenses: ansys:2,comsol:1\n",
                local_image.display(),
                tmpdir.path().join("cache-first-class").display()
            ),
        )
        .expect("first-class compose");
    let first_class_plan =
        load::load_runtime_plan_from_path(&first_class_compose).expect("first-class runtime plan");
    warn_local_ignored_scheduler_settings(&first_class_plan);

    let mut sleeper = Command::new("sleep")
        .arg("30")
        .spawn()
        .expect("spawn sleep");
    rollback_local_tracking(&record, Some(sleeper.id()));
    sleeper.wait().expect("wait for sleep");
    assert!(
        load_submission_record(&compose, Some(&record.job_id)).is_err(),
        "rollback should remove tracked record"
    );
}

#[test]
fn runtime_wrappers_cover_success_paths_with_local_tracking() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_local_compose_with_services(tmpdir.path());
    let context = context_for(&compose, tmpdir.path());
    let runtime_plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let script_path = tmpdir.path().join("local-wrapper.sh");
    let record = build_submission_record_with_backend(
        &compose,
        tmpdir.path(),
        &script_path,
        &runtime_plan,
        "local-success-123",
        SubmissionBackend::Local,
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    for (service_name, log_path) in &record.service_logs {
        if let Some(parent) = log_path.parent() {
            fs::create_dir_all(parent).expect("log dir");
        }
        fs::write(log_path, format!("{service_name} ready\n")).expect("service log");
    }

    let state_path = state_path_for_record(&record);
    if let Some(parent) = state_path.parent() {
        fs::create_dir_all(parent).expect("state dir");
    }
    fs::write(
        &state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": SubmissionBackend::Local,
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "supervisor_pid": serde_json::Value::Null,
            "services": [
                {
                    "service_name": "api",
                    "step_name": "hpc-compose:api",
                    "log_path": record.service_logs["api"],
                    "launch_index": 0,
                    "launcher_pid": serde_json::Value::Null,
                    "healthy": true,
                    "readiness_configured": true,
                    "failure_policy_mode": "fail_job",
                    "restart_count": 0,
                    "last_exit_code": 0
                },
                {
                    "service_name": "worker",
                    "step_name": "hpc-compose:worker",
                    "log_path": record.service_logs["worker"],
                    "launch_index": 1,
                    "launcher_pid": serde_json::Value::Null,
                    "healthy": false,
                    "readiness_configured": false,
                    "failure_policy_mode": "ignore",
                    "restart_count": 0,
                    "last_exit_code": 0
                }
            ]
        }))
        .expect("state json"),
    )
    .expect("write state");

    status_with_offline(
        context.clone(),
        StatusOptions {
            job_id: Some(record.job_id.clone()),
            format: Some(OutputFormat::Json),
            ..Default::default()
        },
    )
    .expect("status");
    stats(
        context.clone(),
        StatsCommandOptions {
            job_id: Some(record.job_id.clone()),
            format: Some(StatsOutputFormat::Json),
            ..Default::default()
        },
    )
    .expect("stats");
    ps(
        context.clone(),
        Some(record.job_id.clone()),
        None,
        Some(OutputFormat::Json),
        false,
    )
    .expect("ps");
    logs(
        context.clone(),
        LogsOptions {
            job_id: Some(record.job_id.clone()),
            service: Some("api".into()),
            lines: 10,
            ..Default::default()
        },
    )
    .expect("logs");
    watch(
        context.clone(),
        Some(record.job_id.clone()),
        Some("api".into()),
        10,
        WatchMode::Line,
        HoldOnExit::Failure,
        WatchCommandOptions::default(),
    )
    .expect("watch");
    cancel(
        context.clone(),
        CancelTarget::resolve(&context, Some(&record.job_id)).expect("target"),
        CancelMode::StopOnly,
        TeardownOptions::default(),
        Some(OutputFormat::Json),
        true,
    )
    .expect("cancel");
    assert!(
        jobs_dir_for(&record.compose_file)
            .join(format!("{}.json", record.job_id))
            .exists(),
        "cancel must keep the tracked record"
    );
    cancel(
        context.clone(),
        CancelTarget::resolve(&context, Some(&record.job_id)).expect("target"),
        CancelMode::Teardown,
        TeardownOptions::default(),
        Some(OutputFormat::Json),
        true,
    )
    .expect("down");
    assert!(
        !jobs_dir_for(&record.compose_file)
            .join(format!("{}.json", record.job_id))
            .exists(),
        "down must remove the tracked record"
    );
    jobs_list(
        true,
        false,
        false,
        &SchedulerOptions::default(),
        Some(OutputFormat::Json),
    )
    .expect("jobs list");
    clean(
        context,
        CleanOptions {
            mode: hpc_compose::job::lifecycle::CleanupMode::Age { age_days: 0 },
            deep: false,
            disk_usage: true,
            dry_run: true,
        },
        Some(OutputFormat::Json),
    )
    .expect("clean");
}
