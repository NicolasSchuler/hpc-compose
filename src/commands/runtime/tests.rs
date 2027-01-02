use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use super::clean::clean;
use super::common::{
    allocation_bootstrap_script, attach_submit_source_snapshot, diff_lines, image_refs_from_plan,
    maybe_check_resume_diff, purge_record, requested_walltime, resolve_tracked_record,
    tracked_cached_artifacts, watch_with_fallback,
};
use super::dev::{
    DevWatchTarget, canonical_dev_path, collect_dev_snapshot, detect_dev_changes,
    infer_dev_watch_targets, write_dev_restart_request,
};
use super::jobs::jobs_list;
#[cfg(not(target_os = "linux"))]
use super::local::ensure_local_host_supported;
use super::local::{
    active_local_supervisor, ensure_local_plan_supported, generate_local_job_id, kill_pid,
    print_tracked_submission, rollback_local_tracking, spawn_local_supervisor,
    warn_local_ignored_scheduler_settings, write_local_runtime_state_stub,
};
use super::smoke_test::{
    evaluate_preemption_snapshot, evaluate_smoke_snapshot, validate_preemption_contract,
};
use super::submission::enrich_sbatch_failure;
use super::tmux::tmux_tail_command;
use super::up::{
    DuplicateGuardOptions, LaunchOptions, guard_against_active_duplicate_submission_with_prompt,
    launch_with_options,
};
use super::*;
use crate::commands::load;
use crate::domain::service_step_name;
use crate::job::lifecycle::{
    CleanupMode, acquire_up_invocation_lock, build_cleanup_report,
    reclaim_stale_up_invocation_lock, up_invocation_lock_is_stale, up_invocation_lock_path,
    up_invocation_reclaim_lock_path,
};
use crate::job::repository::{jobs_dir_for, load_submission_record};
use crate::platform::current_hostname_normalized as current_up_invocation_host;
use crate::watch_ui;
use hpc_compose::cli::{HoldOnExit, OutputFormat, StatsOutputFormat, WatchMode};
use hpc_compose::context::{
    ResolveRequest, ResolvedBinaries, ResolvedContext, ResolvedValue, ValueSource, resolve,
};
use hpc_compose::job::{
    observations::SchedulerOptions,
    repository::{
        SubmissionBackend, SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
        build_submission_record_with_backend, build_submission_record_with_options,
        state_path_for_record, write_submission_record,
    },
};
use hpc_compose::planner::{ImageSource, ServicePlacementMode};
use hpc_compose::spec::ServiceFailureMode;
use std::process::{Command, Stdio};

fn write_compose(root: &Path) -> PathBuf {
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: demo\nservices:\n  app:\n    image: docker://redis:7\nslurm:\n  cache_dir: {}\n",
            root.join("cache").display()
        ),
    )
    .expect("write compose");
    compose
}

fn write_local_compose(root: &Path) -> PathBuf {
    let local_image = root.join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = root.join("compose-local.yaml");
    fs::write(
            &compose,
            format!(
                "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
                local_image.display(),
                root.join("cache-local").display()
            ),
        )
        .expect("write local compose");
    compose
}

fn write_local_compose_with_services(root: &Path) -> PathBuf {
    let local_image = root.join("local-rich.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = root.join("compose-local-rich.yaml");
    fs::write(
            &compose,
            format!(
                "name: demo\nservices:\n  api:\n    image: {}\n    command: /bin/true\n    readiness:\n      type: log\n      pattern: ready\n      timeout: 5\n  worker:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
                local_image.display(),
                local_image.display(),
                root.join("cache-rich").display()
            ),
        )
        .expect("write rich local compose");
    compose
}

fn resolved_string(value: &str) -> ResolvedValue<String> {
    ResolvedValue {
        value: value.to_string(),
        source: ValueSource::Cli,
    }
}

fn context_for(compose: &Path, cwd: &Path) -> ResolvedContext {
    ResolvedContext {
        cwd: cwd.to_path_buf(),
        settings_path: None,
        settings_base_dir: None,
        selected_profile: None,
        compose_file: ResolvedValue {
            value: compose.to_path_buf(),
            source: ValueSource::Cli,
        },
        compose_input: None,
        compose_files: ResolvedValue {
            value: vec![compose.to_path_buf()],
            source: ValueSource::Cli,
        },
        cache_dir: ResolvedValue {
            value: cwd.join(".cache/hpc-compose"),
            source: ValueSource::Builtin,
        },
        login_host: None,
        login_user: None,
        remote_dir: None,
        ssh_opts: Vec::new(),
        cluster_profile: None,
        enroot_temp_dir: None,
        workspace: None,
        resource_profiles: BTreeMap::new(),
        binaries: ResolvedBinaries {
            enroot: resolved_string("/definitely/missing-enroot"),
            apptainer: resolved_string("/definitely/missing-apptainer"),
            singularity: resolved_string("/definitely/missing-singularity"),
            salloc: resolved_string("/definitely/missing-salloc"),
            sbatch: resolved_string("/definitely/missing-sbatch"),
            srun: resolved_string("/definitely/missing-srun"),
            scontrol: resolved_string("/definitely/missing-scontrol"),
            sinfo: resolved_string("/definitely/missing-sinfo"),
            squeue: resolved_string("/definitely/missing-squeue"),
            sacct: resolved_string("/definitely/missing-sacct"),
            sstat: resolved_string("/definitely/missing-sstat"),
            scancel: resolved_string("/definitely/missing-scancel"),
            ssh: resolved_string("/definitely/missing-ssh"),
            rsync: resolved_string("/definitely/missing-rsync"),
            ssh_keygen: resolved_string("/definitely/missing-ssh-keygen"),
            cosign: resolved_string("/definitely/missing-cosign"),
        },
        huggingface_cli_bin: "huggingface-cli".to_string(),
        interpolation_vars: BTreeMap::new(),
        interpolation_var_sources: BTreeMap::new(),
        watch: Default::default(),
        trust: Default::default(),
    }
}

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
    use super::smoke_test::cancel_smoke_job;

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

fn plant_up_lock_with_host(compose: &Path, pid: u32, host: Option<&str>) -> PathBuf {
    let path = up_invocation_lock_path(compose);
    fs::create_dir_all(path.parent().expect("lock parent")).expect("create lock dir");
    let content = serde_json::json!({
        "pid": pid,
        "host": host,
        "command": "hpc-compose up",
        "compose_path": compose,
        "created_at_unix": 0,
    });
    fs::write(
        &path,
        serde_json::to_string_pretty(&content).expect("serialize lock"),
    )
    .expect("write lock");
    path
}

fn plant_up_lock(compose: &Path, pid: u32) -> PathBuf {
    let host = current_up_invocation_host().expect("test host should be discoverable");
    plant_up_lock_with_host(compose, pid, Some(&host))
}

#[test]
fn up_invocation_lock_is_stale_only_for_dead_same_host_pids() {
    let host = current_up_invocation_host().expect("test host should be discoverable");
    let foreign_host = format!("{host}-foreign");
    // Dead pid (u32::MAX is rejected by pid_is_running) on this host -> stale.
    assert!(up_invocation_lock_is_stale(
        &serde_json::json!({ "pid": u32::MAX, "host": host }).to_string()
    ));
    // Dead pid on another host is undecidable from this process and is not reclaimed.
    assert!(!up_invocation_lock_is_stale(
        &serde_json::json!({ "pid": u32::MAX, "host": foreign_host }).to_string()
    ));
    // Our own live pid -> not stale.
    assert!(!up_invocation_lock_is_stale(
        &serde_json::json!({ "pid": std::process::id(), "host": host }).to_string()
    ));
    // Undecidable locks are never reclaimed.
    assert!(!up_invocation_lock_is_stale(
        &serde_json::json!({ "command": "no pid here" }).to_string()
    ));
    assert!(!up_invocation_lock_is_stale(
        &serde_json::json!({ "pid": u32::MAX }).to_string()
    ));
    assert!(!up_invocation_lock_is_stale("not json at all"));
    assert!(!up_invocation_lock_is_stale("<unreadable>"));
}

#[test]
fn acquire_up_invocation_lock_reclaims_stale_pid() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(tmp.path());
    let lock_path = plant_up_lock(&compose, u32::MAX);
    assert!(lock_path.exists(), "precondition: stale lock present");

    let guard = acquire_up_invocation_lock(&compose).expect("stale lock should be reclaimed");

    // The reclaimed lock now records the current process.
    let written: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&lock_path).expect("read reclaimed lock"))
            .expect("parse reclaimed lock");
    assert_eq!(written["pid"], serde_json::Value::from(std::process::id()));
    assert_eq!(
        written["host"],
        serde_json::Value::from(current_up_invocation_host().expect("test host"))
    );
    assert!(
        written["created_at_unix"]
            .as_u64()
            .is_some_and(|timestamp| timestamp > 0),
        "lock timestamp must remain Unix seconds: {written}"
    );
    drop(guard);
    assert!(
        !lock_path.exists(),
        "dropping the guard removes the reclaimed lock"
    );
}

#[test]
fn acquire_up_invocation_lock_refuses_live_holder() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(tmp.path());
    // A live holder (this process) must not be reclaimed.
    let lock_path = plant_up_lock(&compose, std::process::id());

    let err =
        acquire_up_invocation_lock(&compose).expect_err("a live holder must block acquisition");
    assert!(
        err.to_string()
            .contains("another hpc-compose up appears to be running"),
        "unexpected error: {err}"
    );
    // The live holder's lock is left untouched.
    assert!(lock_path.exists(), "live holder's lock must be preserved");
}

#[test]
fn reclaim_stale_up_invocation_lock_preserves_changed_owner() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(tmp.path());
    let lock_path = plant_up_lock(&compose, u32::MAX);
    let stale_owner = fs::read_to_string(&lock_path).expect("read stale owner");

    // Simulate a competitor that acquired the main lock after we inspected the
    // stale owner but before we won the reclaim sidecar. Reclaim must re-read
    // and refuse to remove this new live owner.
    let host = current_up_invocation_host().expect("test host should be discoverable");
    fs::write(
        &lock_path,
        serde_json::to_string_pretty(&serde_json::json!({
            "pid": std::process::id(),
            "host": host,
            "command": "hpc-compose up",
            "compose_path": compose,
            "created_at_unix": 1,
        }))
        .expect("serialize new owner"),
    )
    .expect("replace lock owner");

    assert!(
        !reclaim_stale_up_invocation_lock(&lock_path, &stale_owner)
            .expect("reclaim attempt should not fail"),
        "changed owner must not be reclaimed"
    );
    let current: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&lock_path).expect("read current owner"))
            .expect("parse current owner");
    assert_eq!(current["pid"], serde_json::Value::from(std::process::id()));
    assert!(
        !up_invocation_reclaim_lock_path(&lock_path).exists(),
        "reclaim sidecar is removed after the guarded attempt"
    );
}

#[cfg(unix)]
#[test]
fn allocation_bootstrap_preserves_legacy_nodelist_file_contract() {
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let submit_dir = tmpdir.path().join("submit");
    fs::create_dir_all(&submit_dir).expect("submit dir");
    let compose = write_local_compose(tmpdir.path());
    let runtime_plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let mut context = context_for(&compose, tmpdir.path());

    let scontrol_log = tmpdir.path().join("scontrol.args");
    let scontrol = tmpdir.path().join("scontrol");
    fs::write(
        &scontrol,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" > '{}'\nprintf 'node01\\nnode02\\n'\n",
            scontrol_log.display()
        ),
    )
    .expect("fake scontrol");
    let mut permissions = fs::metadata(&scontrol)
        .expect("scontrol metadata")
        .permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&scontrol, permissions).expect("chmod scontrol");
    context.binaries.scontrol = resolved_string(&scontrol.to_string_lossy());

    let bootstrap = allocation_bootstrap_script(&context, &runtime_plan, &submit_dir);
    let captured_env = tmpdir.path().join("allocation.env");
    let output = std::process::Command::new("bash")
        .arg("-lc")
        .arg(&bootstrap)
        .arg("hpc-compose-alloc")
        .args([
            "/bin/sh",
            "-c",
            "printf '%s\\n%s\\n%s\\n%s\\n' \"$HPC_COMPOSE_NODELIST\" \"$HPC_COMPOSE_NODELIST_FILE\" \"$HPC_COMPOSE_PRIMARY_NODE\" \"$HPC_COMPOSE_NODE_COUNT\" > \"$1\"",
            "capture-allocation-env",
        ])
        .arg(&captured_env)
        .env("SLURM_JOB_ID", "777")
        .env("SLURM_JOB_NODELIST", "node[01-02]")
        .env("SLURM_JOB_NUM_NODES", "2")
        .output()
        .expect("run allocation bootstrap");
    assert!(
        output.status.success(),
        "allocation bootstrap failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let legacy_nodelist_file = submit_dir.join(".hpc-compose/777/allocation/nodelist");
    assert_eq!(
        fs::read_to_string(&legacy_nodelist_file).expect("legacy nodelist file"),
        "node01\nnode02\n"
    );
    let captured = fs::read_to_string(captured_env).expect("captured allocation env");
    let lines = captured.lines().collect::<Vec<_>>();
    assert_eq!(lines[0], "node[01-02]");
    assert_eq!(lines[1], legacy_nodelist_file.to_string_lossy());
    assert_eq!(lines[2], "node01");
    assert_eq!(lines[3], "2");
    assert_eq!(
        fs::read_to_string(scontrol_log).expect("scontrol args"),
        "show hostnames node[01-02]\n"
    );
}

#[test]
fn active_allocation_target_omits_sbatch_directives_while_preserving_body() {
    use hpc_compose::planner::{ExecutionSpec, ImageSource, ServicePlacement};
    use hpc_compose::render::{RenderOptions, RenderTarget, render_script_for_target};
    use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService};
    use hpc_compose::spec::{RuntimeConfig, ServiceSlurmConfig, SlurmConfig};

    let plan = RuntimePlan {
        name: "active-alloc-demo".into(),
        cache_dir: std::path::PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig {
            time: Some("00:05:00".into()),
            mem: Some("4G".into()),
            setup: vec!["echo '#SBATCH literal inside setup'".into()],
            ..SlurmConfig::default()
        },
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "app".into(),
            runtime_image: std::path::PathBuf::from("/shared/cache/app.sqsh"),
            execution: ExecutionSpec::Shell("echo ok".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: Default::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::LocalSqsh(std::path::PathBuf::from("/shared/cache/app.sqsh")),
        }],
    };

    let rendered = render_script_for_target(
        &plan,
        &RenderOptions::default(),
        RenderTarget::ActiveAllocation,
    )
    .expect("active allocation render");
    assert!(rendered.starts_with("#!/bin/bash\n# shellcheck shell=bash\n"));
    assert!(
        !rendered.lines().any(|line| line.starts_with("#SBATCH ")),
        "active-allocation target must omit #SBATCH directives"
    );
    assert!(rendered.contains("echo '#SBATCH literal inside setup'"));
    assert!(rendered.ends_with("monitor_services\n"));
}

#[test]
fn diff_lines_reports_changes_and_none_when_equal() {
    assert_eq!(diff_lines("same\n", "same\n"), None);
    let diff = diff_lines("a\nb\n", "a\nc\nd\n").expect("differing scripts produce a diff");
    assert!(diff.contains("--- previous") && diff.contains("+++ current"));
    assert!(diff.contains("-b"));
    assert!(diff.contains("+c"));
    assert!(diff.contains("+d"));
}

#[test]
fn requested_walltime_parses_time_and_ignores_invalid() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(tmpdir.path());
    let mut plan = load::load_runtime_plan_from_path(&compose).expect("runtime plan");

    plan.slurm.time = None;
    assert!(requested_walltime(&plan).is_none());

    plan.slurm.time = Some("01:00:00".to_string());
    let walltime = requested_walltime(&plan).expect("walltime parsed");
    assert_eq!(walltime.original, "01:00:00");
    assert_eq!(walltime.seconds, 3600);

    plan.slurm.time = Some("not-a-time".to_string());
    assert!(requested_walltime(&plan).is_none());
}

#[test]
fn attach_submit_source_snapshot_pins_hash_only_inside_a_git_tree() {
    let tmp = tempfile::tempdir().expect("tmp");
    let repo_root = tmp.path().join("src");
    let cache_dir = tmp.path().join("cache");
    fs::create_dir_all(&repo_root).expect("repo dir");
    fs::write(repo_root.join("main.rs"), b"fn main() {}").expect("src file");

    let base = hpc_compose::job::repository::JobProvenance {
        tool_version: "9.9.9".to_string(),
        git: None,
        image_refs: BTreeMap::new(),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::new(),
        source_content_hash: None,
        service_wraps: std::collections::BTreeMap::new(),
    };

    // No git provenance => the source is not snapshotted (nothing to pin), and
    // nothing is written to the cache.
    let without_git = attach_submit_source_snapshot(base.clone(), &repo_root, &cache_dir, &[]);
    assert!(without_git.source_content_hash.is_none());
    assert!(
        !cache_dir.join("source").exists(),
        "no snapshot staged for a non-git tree"
    );

    // With git provenance => the working-tree source is staged and its hash pinned.
    let with_git = hpc_compose::job::repository::JobProvenance {
        git: Some(hpc_compose::job::repository::GitProvenance {
            sha: "abc1234".to_string(),
            dirty: true,
            branch: Some("main".to_string()),
        }),
        ..base
    };
    let pinned = attach_submit_source_snapshot(with_git, &repo_root, &cache_dir, &[]);
    let hash = pinned
        .source_content_hash
        .expect("hash pinned inside a git tree");
    assert_eq!(hash.len(), 64, "full sha-256 hex");
    assert!(
        cache_dir.join("source").is_dir(),
        "snapshot staged under the source/ segment"
    );
}

#[test]
fn metrics_overrides_validate_and_apply() {
    // validate(): interval 0 is rejected; absent / positive are accepted.
    let invalid = MetricsOverrides {
        disable: false,
        interval_seconds: Some(0),
    }
    .validate()
    .unwrap_err();
    assert_eq!(crate::exit::exit_code_for(&invalid), 2);
    assert!(MetricsOverrides::default().validate().is_ok());
    assert!(
        MetricsOverrides {
            disable: false,
            interval_seconds: Some(5),
        }
        .validate()
        .is_ok()
    );

    let tmpdir = tempfile::tempdir().expect("tmpdir");

    // --no-metrics disables metrics that the compose enabled.
    let with = tmpdir.path().join("with.yaml");
    fs::write(
        &with,
        format!(
            "name: demo\nslurm:\n  cache_dir: {}\n  metrics:\n    enabled: true\n    interval: 5\nservices:\n  app:\n    image: docker://redis:7\n    command: /bin/true\n",
            tmpdir.path().join("c1").display()
        ),
    )
    .expect("with metrics compose");
    let mut plan_with_metrics =
        load::load_runtime_plan_from_path(&with).expect("plan with metrics");
    MetricsOverrides {
        disable: true,
        interval_seconds: None,
    }
    .apply(&mut plan_with_metrics.slurm);
    assert_eq!(
        plan_with_metrics
            .slurm
            .metrics
            .as_ref()
            .and_then(|m| m.enabled),
        Some(false)
    );

    // --metrics-interval enables + sets the interval even when the compose has
    // no metrics block, defaulting collectors.
    let without = tmpdir.path().join("without.yaml");
    fs::write(
        &without,
        format!(
            "name: demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: docker://redis:7\n    command: /bin/true\n",
            tmpdir.path().join("c2").display()
        ),
    )
    .expect("no metrics compose");
    let mut plan_without_metrics =
        load::load_runtime_plan_from_path(&without).expect("plan without metrics");
    assert!(plan_without_metrics.slurm.metrics.is_none());
    MetricsOverrides {
        disable: false,
        interval_seconds: Some(10),
    }
    .apply(&mut plan_without_metrics.slurm);
    let metrics = plan_without_metrics
        .slurm
        .metrics
        .as_ref()
        .expect("metrics created");
    assert_eq!(metrics.enabled, Some(true));
    assert_eq!(metrics.interval, Some(crate::spec::SpecDuration(10)));
    assert!(!metrics.collectors.is_empty());

    let context = context_for(&without, tmpdir.path());
    let request = load::LoadRequest::from_context(&context);
    let submitted = load::load_submission_with_overrides(request.clone(), |slurm| {
        slurm.time = Some("00:15:00".into());
        MetricsOverrides {
            disable: false,
            interval_seconds: Some(12),
        }
        .apply(slurm);
    })
    .unwrap();
    let effective = submitted.effective_config.slurm;
    let executed = submitted.runtime_plan.slurm;
    assert_eq!(effective.time.as_deref(), Some("00:15:00"));
    assert_eq!(effective.time, executed.time);
    let metrics = effective.metrics.unwrap();
    assert_eq!(metrics.interval, 12);
    assert_eq!(metrics.interval, executed.metrics_interval_seconds());
    assert_eq!(metrics.collectors, executed.metrics_collectors());
    let authored = load::load_effective_config(request).unwrap();
    assert!(authored.slurm.metrics.is_none());
    assert!(authored.slurm.time.is_none());
}

#[test]
fn enrich_sbatch_failure_adds_association_hint_only_for_account_errors() {
    let enriched = enrich_sbatch_failure(
        "sbatch: error: Batch job submission failed: Invalid account or account/partition combination specified",
    );
    assert!(enriched.contains("Invalid account"));
    assert!(enriched.contains("sacctmgr -nP show assoc"));
    assert!(enriched.contains("slurm.account"));

    // Invalid QOS is also an association problem.
    assert!(enrich_sbatch_failure("Invalid qos specification").contains("sacctmgr"));

    // Unrelated failures are passed through unchanged (trimmed).
    let other = enrich_sbatch_failure("  sbatch: error: Unable to open file script.sh  ");
    assert_eq!(other, "sbatch: error: Unable to open file script.sh");
    assert!(!other.contains("sacctmgr"));
}

#[test]
fn maybe_check_resume_diff_ignores_latest_submission_from_other_compose_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_a = tmpdir.path().join("a.yaml");
    let compose_b = tmpdir.path().join("b.yaml");
    fs::write(&compose_a, "services:\n  app:\n    image: alpine:3.20\n").expect("write a");
    fs::write(&compose_b, "services:\n  other:\n    image: alpine:3.20\n").expect("write b");

    let resume_a = tmpdir.path().join("resume-a");
    let record_a = SubmissionRecord {
        schema_version: 2,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: "100".into(),
        submitted_at: 1_700_000_000,
        compose_file: compose_a.clone(),
        submit_dir: tmpdir.path().to_path_buf(),
        script_path: tmpdir.path().join("a.sbatch"),
        cache_dir: tmpdir.path().join("cache"),
        runtime_root: None,
        batch_log: tmpdir.path().join("slurm-100.out"),
        batch_log_managed: false,
        service_logs: BTreeMap::new(),
        artifact_export_dir: None,
        resume_dir: Some(resume_a.clone()),
        service_name: None,
        command_override: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: Some("name: a\n".into()),
        cached_artifacts: Vec::new(),
        provenance: None,
        script_sha256: None,
        archived_script_path: None,
        lineage: None,
        cluster_profile: None,
        overlay_files: Vec::new(),
    };
    let record_b = SubmissionRecord {
        job_id: "101".into(),
        submitted_at: 1_700_000_100,
        compose_file: compose_b.clone(),
        script_path: tmpdir.path().join("b.sbatch"),
        batch_log: tmpdir.path().join("slurm-101.out"),
        resume_dir: None,
        config_snapshot_yaml: Some("name: b\n".into()),
        ..record_a.clone()
    };
    hpc_compose::job::repository::write_submission_record(&record_a).expect("write record a");
    hpc_compose::job::repository::write_submission_record(&record_b).expect("write record b");

    // b.yaml is now latest.json, but resuming a.yaml with unchanged snapshot must
    // compare against record_a (same resume_dir) and pass with no drift.
    let handled = maybe_check_resume_diff(
        &compose_a,
        Some(resume_a.as_path()),
        "name: a\n",
        false,
        false,
        OutputFormat::Text,
    )
    .expect("unchanged resume should not drift against unrelated latest.json");
    assert!(!handled);

    // Resuming a brand-new resume_dir must not compare against b.yaml either.
    let resume_c = tmpdir.path().join("resume-c");
    let handled_new = maybe_check_resume_diff(
        &compose_a,
        Some(resume_c.as_path()),
        "name: brand-new\n",
        false,
        false,
        OutputFormat::Text,
    )
    .expect("new resume_dir should have no prior baseline");
    assert!(!handled_new);

    // A newer ordinary (non-resume) submission of the SAME compose file must not
    // override the exact resume_dir baseline from record_a.
    let record_a_non_resume = SubmissionRecord {
        job_id: "102".into(),
        submitted_at: 1_700_000_200,
        compose_file: compose_a.clone(),
        script_path: tmpdir.path().join("a-plain.sbatch"),
        batch_log: tmpdir.path().join("slurm-102.out"),
        resume_dir: None,
        config_snapshot_yaml: Some("name: a-plain-overlay\n".into()),
        ..record_a.clone()
    };
    hpc_compose::job::repository::write_submission_record(&record_a_non_resume)
        .expect("write non-resume record for compose_a");
    let handled_after_plain = maybe_check_resume_diff(
        &compose_a,
        Some(resume_a.as_path()),
        "name: a\n",
        false,
        false,
        OutputFormat::Text,
    )
    .expect("exact resume_dir baseline should beat newer non-resume run of same compose file");
    assert!(!handled_after_plain);

    // Actual drift against record_a must still be rejected.
    let err = maybe_check_resume_diff(
        &compose_a,
        Some(resume_a.as_path()),
        "name: a-changed\n",
        false,
        false,
        OutputFormat::Text,
    )
    .expect_err("changed resume config must be rejected");
    assert!(err.to_string().contains("resume config drift detected"));
}

#[test]
fn collect_publish_secrets_harvests_context_name_matched_and_tracked_secrets() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let base_compose = write_compose(tmpdir.path());
    let mut ctx = context_for(&base_compose, tmpdir.path());
    ctx.interpolation_vars
        .insert("EXPLICIT_SECRET".to_string(), "pin".to_string());
    ctx.interpolation_var_sources
        .insert("EXPLICIT_SECRET".to_string(), ValueSource::Secret);
    ctx.interpolation_vars.insert(
        "MY_API_TOKEN".to_string(),
        "live_token_value_12345".to_string(),
    );
    ctx.interpolation_var_sources
        .insert("MY_API_TOKEN".to_string(), ValueSource::Compose);
    // Short non-secret name-matched var (e.g. XDG_SESSION_ID=3) is not harvested by value.
    ctx.interpolation_vars
        .insert("XDG_SESSION_ID".to_string(), "3".to_string());
    ctx.interpolation_var_sources
        .insert("XDG_SESSION_ID".to_string(), ValueSource::ProcessEnv);

    let secret_file = tmpdir.path().join("tracked.secret");
    fs::write(&secret_file, "tracked_overlay_secret_xyz\n").expect("secret file");
    let tracked_compose = tmpdir.path().join("tracked-compose.yaml");
    fs::write(
        &tracked_compose,
        format!(
            "name: tracked\nsecrets:\n  overlay_tok:\n    file: {}\nservices:\n  app:\n    image: docker://redis:7\nslurm:\n  cache_dir: {}\n",
            secret_file.display(),
            tmpdir.path().join("cache").display()
        ),
    )
    .expect("tracked compose");
    let record = SubmissionRecord {
        schema_version: 2,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: "9001".into(),
        submitted_at: 1_700_000_000,
        compose_file: tracked_compose,
        submit_dir: tmpdir.path().to_path_buf(),
        script_path: tmpdir.path().join("job.sbatch"),
        cache_dir: tmpdir.path().join("cache"),
        runtime_root: None,
        batch_log: tmpdir.path().join("slurm-9001.out"),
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
        overlay_files: Vec::new(),
    };

    let live_secrets =
        super::secrets::collect_publish_secrets(Some(&ctx), std::slice::from_ref(&record), false);
    assert!(live_secrets.contains("pin"), "{live_secrets:?}");
    assert!(
        live_secrets.contains("live_token_value_12345"),
        "{live_secrets:?}"
    );
    assert!(!live_secrets.contains("3"), "{live_secrets:?}");
    assert!(
        live_secrets.contains("tracked_overlay_secret_xyz"),
        "tracked compose secret must be harvested in live mode: {live_secrets:?}"
    );

    let archive_secrets =
        super::secrets::collect_publish_secrets(Some(&ctx), std::slice::from_ref(&record), true);
    assert!(archive_secrets.contains("pin"));
    assert!(archive_secrets.contains("live_token_value_12345"));
    assert!(
        !archive_secrets.contains("tracked_overlay_secret_xyz"),
        "archive mode must not read host compose files outside the archive"
    );
}

#[test]
fn jobs_export_verify_error_mentions_include_annotations_and_job_list_quoting_is_safe() {
    let err = JobsExportCliOptions {
        job_id: None,
        jobs: Vec::new(),
        out: None,
        tarball: false,
        include_logs: false,
        include_artifacts: false,
        include_annotations: true,
        ro_crate: false,
        report: false,
        badge: false,
        verify: Some(PathBuf::from("/tmp/some-bundle")),
        sign: false,
        sign_key: None,
        verify_key: None,
        allowed_signers: None,
        archive_root: None,
        format: None,
    }
    .into_action(false)
    .err()
    .expect("verify + include-annotations must fail");
    assert!(
        err.to_string().contains("--include-annotations"),
        "conflict error must list --include-annotations: {err}"
    );

    assert_eq!(
        super::common::quote_job_list_for_display("101,102,103"),
        "101,102,103"
    );
    assert_eq!(
        super::common::quote_job_list_for_display("101;rm -rf /,102"),
        "'101;rm -rf /,102'"
    );
}

#[test]
fn scoped_selection_down_keeps_the_job_shown_during_confirmation() {
    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let compose = write_compose(root);
    let plan = load::load_runtime_plan_from_path(&compose).expect("plan");
    let mut context = context_for(&compose, root);
    let fake_scancel = root.join("scancel");
    fs::write(
        &fake_scancel,
        "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$0.log\"\n",
    )
    .expect("fake scancel");
    fs::set_permissions(
        &fake_scancel,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    context.binaries.scancel = resolved_string(fake_scancel.to_str().unwrap());
    let submit = |id, time| {
        let mut record = build_submission_record_with_backend(
            &compose,
            root,
            &root.join("job.sh"),
            &plan,
            id,
            SubmissionBackend::Slurm,
        )
        .expect("submission");
        record.submitted_at = time;
        write_submission_record(&record).expect("track submission");
    };
    submit("4001", 1);
    let target = CancelTarget::resolve(&context, None).expect("target");
    let mode = CancelMode::Teardown;
    let options = TeardownOptions::default();
    let details = cancel_confirmation_details(&target, mode, options);
    assert!(details.iter().any(|line| line.contains("scancel 4001")));
    submit("4002", 2);
    cancel(
        context,
        target,
        mode,
        options,
        Some(OutputFormat::Json),
        true,
    )
    .expect("down");
    assert_eq!(
        fs::read_to_string(root.join("scancel.log")).unwrap().trim(),
        "4001"
    );
    assert!(load_submission_record(&compose, Some("4001")).is_err());
    assert_eq!(
        load_submission_record(&compose, None).unwrap().job_id,
        "4002"
    );
}

#[cfg(unix)]
#[test]
fn duplicate_submission_guard_detects_requeued_pending_job_despite_terminal_state_and_honors_yes() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let compose = write_compose(root);
    let plan = load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = build_submission_record_with_backend(
        &compose,
        root,
        &root.join("hpc-compose.sbatch"),
        &plan,
        "55001",
        SubmissionBackend::Slurm,
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    // Local state.json from an earlier attempt says COMPLETED, while Slurm
    // reports the job PENDING (requeued).
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("mkdir state");
    fs::write(&state_path, r#"{"job_status":"COMPLETED"}"#).expect("write state");

    let squeue_bin = root.join("fake-squeue");
    let sacct_bin = root.join("fake-sacct");
    fs::write(&squeue_bin, "#!/bin/sh\necho 'PENDING'\n").expect("write squeue");
    fs::write(&sacct_bin, "#!/bin/sh\nexit 0\n").expect("write sacct");
    for bin in [&squeue_bin, &sacct_bin] {
        fs::set_permissions(bin, PermissionsExt::from_mode(0o755)).expect("chmod");
    }

    let mut context = context_for(&compose, root);
    context.binaries.squeue = resolved_string(squeue_bin.to_str().unwrap());
    context.binaries.sacct = resolved_string(sacct_bin.to_str().unwrap());

    // Without --yes on an interactive TTY, declining aborts the submission.
    let mut prompted = false;
    let err = guard_against_active_duplicate_submission_with_prompt(
        &context,
        &compose,
        DuplicateGuardOptions {
            output_format: OutputFormat::Text,
            quiet: false,
            yes: false,
            interactive: true,
        },
        |prompt| {
            prompted = true;
            assert!(
                prompt.contains("55001") && prompt.contains("PENDING"),
                "{prompt}"
            );
            Ok(false)
        },
        |_| panic!("interactive decline must not fall through to non-interactive warning"),
    )
    .expect_err("declining interactive duplicate confirmation must abort");
    assert!(prompted, "must prompt on interactive TTY without --yes");
    assert!(
        err.to_string().contains("aborted duplicate submission"),
        "{err}"
    );

    // With --yes on an interactive TTY, skip the prompt and still emit the warning.
    let mut warned = None;
    guard_against_active_duplicate_submission_with_prompt(
        &context,
        &compose,
        DuplicateGuardOptions {
            output_format: OutputFormat::Text,
            quiet: false,
            yes: true,
            interactive: true,
        },
        |_| panic!("--yes must skip the interactive confirmation prompt"),
        |warning| warned = Some(warning),
    )
    .expect("--yes must allow submission");
    let warning = warned.expect("--yes must still emit an informational warning");
    assert!(
        warning.contains("Job 55001 for this spec is still PENDING"),
        "{warning}"
    );
}

#[cfg(unix)]
#[test]
fn duplicate_submission_guard_runs_before_prepare_and_script_write_and_up_releases_lock() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let compose = write_compose(root);
    let plan = load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = build_submission_record_with_backend(
        &compose,
        root,
        &root.join("earlier.sbatch"),
        &plan,
        "55002",
        SubmissionBackend::Slurm,
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    let script_out = root.join("submitted.sbatch");
    let order_marker = root.join("guard-order.txt");
    let lock_marker = root.join("sbatch-lock.txt");
    let lock_path = up_invocation_lock_path(&compose);

    let squeue_bin = root.join("fake-squeue");
    let sacct_bin = root.join("fake-sacct");
    let sbatch_bin = root.join("fake-sbatch");
    fs::write(
        &squeue_bin,
        format!(
            "#!/bin/sh\nif [ -e '{}' ]; then echo SCRIPT_ALREADY_EXISTS > '{}'; else echo BEFORE_SCRIPT > '{}'; fi\necho 'RUNNING'\n",
            script_out.display(),
            order_marker.display(),
            order_marker.display(),
        ),
    )
    .expect("write squeue");
    fs::write(&sacct_bin, "#!/bin/sh\nexit 0\n").expect("write sacct");
    fs::write(
        &sbatch_bin,
        format!(
            "#!/bin/sh\nif [ -e '{}' ]; then echo LOCK_HELD > '{}'; else echo LOCK_MISSING > '{}'; fi\necho 'Submitted batch job 55003'\n",
            lock_path.display(),
            lock_marker.display(),
            lock_marker.display(),
        ),
    )
    .expect("write sbatch");
    for bin in [&squeue_bin, &sacct_bin, &sbatch_bin] {
        fs::set_permissions(bin, PermissionsExt::from_mode(0o755)).expect("chmod");
    }

    let mut context = context_for(&compose, root);
    context.binaries.squeue = resolved_string(squeue_bin.to_str().unwrap());
    context.binaries.sacct = resolved_string(sacct_bin.to_str().unwrap());
    context.binaries.sbatch = resolved_string(sbatch_bin.to_str().unwrap());

    // When up runs with --yes --detach, the duplicate guard probes Slurm BEFORE
    // script rendering/writing, the invocation lock is held across sbatch, and
    // the lock is dropped once submission persistence completes.
    up(
        context,
        Some(script_out.clone()),
        PrepareFlags {
            keep_failed_prep: false,
            skip_prepare: true,
            force_rebuild: false,
            no_preflight: true,
            verbose: false,
        },
        UpOptions {
            detach: true,
            quiet: true,
            yes: true,
            ..UpOptions::default()
        },
        Some(OutputFormat::Json),
        MetricsOverrides::default(),
    )
    .expect("up --yes --detach");
    assert_eq!(
        fs::read_to_string(&order_marker)
            .expect("order marker")
            .trim(),
        "BEFORE_SCRIPT",
        "duplicate submission guard must run before rendering and writing script_out"
    );
    assert_eq!(
        fs::read_to_string(&lock_marker)
            .expect("lock marker")
            .trim(),
        "LOCK_HELD",
        "invocation lock must remain held across sbatch"
    );
    assert!(script_out.is_file(), "submitted script written");
    assert_eq!(
        load_submission_record(&compose, None)
            .expect("latest")
            .job_id,
        "55003"
    );
    assert!(
        !lock_path.exists(),
        "invocation lock must be dropped after submission persistence"
    );
}

#[test]
fn cancel_and_clean_confirmation_details_describe_untracked_stop_teardown_and_deep_clean() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    let img = root.join("app.sqsh");
    fs::write(&img, b"sqsh").expect("img");
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: confirm-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [sleep, '10']\n",
            root.join("cache").display(),
            img.display()
        ),
    )
    .expect("compose");
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");

    // Untracked cancel target.
    assert_eq!(
        cancel_confirmation_action(CancelMode::StopOnly, Some("999"), false, false),
        "cancel untracked job 999"
    );
    assert_eq!(
        cancel_confirmation_action(CancelMode::Teardown, None, true, true),
        "tear down the latest tracked job and purge tracked cache artifacts"
    );
    let untracked = CancelTarget {
        record: None,
        job_id: "999".to_string(),
        purge: None,
    };
    let untracked_details =
        cancel_confirmation_details(&untracked, CancelMode::StopOnly, TeardownOptions::default());
    assert!(
        untracked_details
            .iter()
            .any(|l| l.contains("tracked metadata: not found")),
        "{untracked_details:?}"
    );

    // Tracked Slurm StopOnly + graceful + Teardown (with/without export).
    let mut slurm_rec = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("job.sbatch"),
        &plan,
        "91234",
        SubmissionBackend::Slurm,
    )
    .expect("slurm rec");
    slurm_rec.artifact_export_dir = Some(root.join("exports").display().to_string());
    slurm_rec.batch_log_managed = true;

    let target = CancelTarget {
        record: Some(slurm_rec.clone()),
        job_id: "91234".to_string(),
        purge: None,
    };
    let stop_details = cancel_confirmation_details(
        &target,
        CancelMode::StopOnly,
        TeardownOptions {
            graceful: true,
            ..TeardownOptions::default()
        },
    );
    assert!(
        stop_details
            .iter()
            .any(|l| l.contains("graceful stop via shared control file for job 91234")),
        "{stop_details:?}"
    );
    assert!(
        stop_details
            .iter()
            .any(|l| l.starts_with("kept: tracked metadata")),
        "{stop_details:?}"
    );

    let teardown_auto =
        cancel_confirmation_details(&target, CancelMode::Teardown, TeardownOptions::default());
    assert!(
        teardown_auto
            .iter()
            .any(|l| l.contains("auto-export collected artifacts")),
        "{teardown_auto:?}"
    );
    assert!(
        teardown_auto
            .iter()
            .any(|l| l.starts_with("will delete: batch log")),
        "{teardown_auto:?}"
    );

    let teardown_no_export = cancel_confirmation_details(
        &target,
        CancelMode::Teardown,
        TeardownOptions {
            no_export: true,
            ..TeardownOptions::default()
        },
    );
    assert!(
        teardown_no_export
            .iter()
            .any(|l| l.contains("skipped by --no-export")),
        "{teardown_no_export:?}"
    );

    // Local record already terminal in Teardown mode reports no scheduler action.
    let local_rec = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("local.sh"),
        &plan,
        "local-91235",
        SubmissionBackend::Local,
    )
    .expect("local rec");
    let local_state_path = hpc_compose::job::repository::state_path_for_record(&local_rec);
    fs::create_dir_all(local_state_path.parent().expect("state dir")).expect("mkdir");
    fs::write(&local_state_path, r#"{"job_status":"COMPLETED"}"#).expect("write state");
    let local_target = CancelTarget {
        record: Some(local_rec),
        job_id: "local-91235".to_string(),
        purge: None,
    };
    let local_details = cancel_confirmation_details(
        &local_target,
        CancelMode::Teardown,
        TeardownOptions::default(),
    );
    assert!(
        local_details
            .iter()
            .any(|l| l.contains("none (job local-91235 already finished)")),
        "{local_details:?}"
    );

    // clean_confirmation_details with kept/removed jobs, disk_usage, and deep orphan dirs.
    hpc_compose::job::repository::write_submission_record(&slurm_rec).expect("write slurm rec");
    let mut newer_rec = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("job2.sbatch"),
        &plan,
        "91236",
        SubmissionBackend::Slurm,
    )
    .expect("newer rec");
    newer_rec.submitted_at = slurm_rec.submitted_at + 100;
    hpc_compose::job::repository::write_submission_record(&newer_rec).expect("write newer rec");
    let mut report = build_cleanup_report(&compose, CleanupMode::AllExceptLatest, true, true)
        .expect("cleanup report");
    report.total_bytes_reclaimed = Some(4096);
    report.deep = Some(hpc_compose::job::lifecycle::DeepCleanupDetails {
        cache_dir: root.join("cache"),
        orphan_runtime_dirs: vec![hpc_compose::job::lifecycle::OrphanRuntimeDirReport {
            job_id: "orphan-1".to_string(),
            path: root.join("cache/runtime/orphan-1"),
            selected: true,
            reason: "orphan".to_string(),
            modified_at: Some(1_700_000_000),
            bytes_reclaimed: Some(512),
        }],
    });
    let clean_details = clean_confirmation_details(&report, true, true);
    assert!(
        clean_details.iter().any(|l| l == "selected job ids: 91234"),
        "{clean_details:?}"
    );
    assert!(
        clean_details.iter().any(|l| l == "kept job ids: 91236"),
        "{clean_details:?}"
    );
    assert!(
        clean_details.iter().any(|l| l == "estimated bytes: 4096"),
        "{clean_details:?}"
    );
    assert!(
        clean_details
            .iter()
            .any(|l| l.starts_with("selected tracked paths: ")),
        "{clean_details:?}"
    );
    assert!(
        clean_details.iter().any(|l| l == "orphan runtime dirs: 1"),
        "{clean_details:?}"
    );
}

#[test]
fn inspect_commands_cover_missing_records_diff_matrix_validation_archive_watch_and_artifacts() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).unwrap();
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: inspect-demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
            cache_dir.display()
        ),
    )
    .unwrap();

    let context = resolve(&ResolveRequest {
        cwd: root.to_path_buf(),
        compose_file_override: Some(compose.clone()),
        ..Default::default()
    })
    .unwrap();

    // Missing tracked jobs across diff, diff_matrix, diff_against_spec, ps, watch, events
    assert!(
        diff(
            context.clone(),
            DiffOptions {
                job_id_1: Some("missing1".into()),
                job_id_2: Some("missing2".into()),
                ..Default::default()
            },
        )
        .expect_err("missing diff job")
        .to_string()
        .contains("was not found")
    );
    assert!(
        diff_matrix(
            context.clone(),
            DiffMatrixOptions {
                jobs: vec![" 123 ".into(), "".into()],
                ..Default::default()
            },
        )
        .expect_err("missing job after trimming trailing empty")
        .to_string()
        .contains("was not found")
    );
    assert!(
        diff_matrix(
            context.clone(),
            DiffMatrixOptions {
                jobs: vec!["123".into(), "".into(), "456".into()],
                ..Default::default()
            },
        )
        .expect_err("empty middle job")
        .to_string()
        .contains("empty job id")
    );
    assert!(
        diff_against_spec(context.clone(), Some("999".into()), None, false, None)
            .expect_err("missing job")
            .to_string()
            .contains("no tracked job '999'")
    );
    assert!(
        ps(context.clone(), Some("999".into()), None, None, false)
            .expect_err("missing ps job")
            .to_string()
            .contains("no tracked job '999'")
    );
    assert!(
        watch(
            context.clone(),
            Some("999".into()),
            None,
            20,
            WatchMode::Line,
            HoldOnExit::Never,
            WatchCommandOptions::default()
        )
        .expect_err("missing watch job")
        .to_string()
        .contains("no tracked job '999'")
    );
    assert!(
        events(
            context.clone(),
            EventsOptions {
                job_id: Some("999".into()),
                ..Default::default()
            },
        )
        .expect_err("missing events job")
        .to_string()
        .contains("no tracked job '999'")
    );

    // Non-existent archive_root for watch and events
    let missing_archive = root.join("no-such-archive");
    assert!(
        watch(
            context.clone(),
            None,
            None,
            20,
            WatchMode::Line,
            HoldOnExit::Never,
            WatchCommandOptions {
                archive_root: Some(missing_archive.clone()),
                ..Default::default()
            }
        )
        .expect_err("missing archive watch")
        .to_string()
        .contains("failed to canonicalize archive root")
    );
    assert!(
        events(
            context.clone(),
            EventsOptions {
                archive_root: Some(missing_archive),
                ..Default::default()
            },
        )
        .expect_err("missing archive events")
        .to_string()
        .contains("failed to canonicalize archive root")
    );

    // Seed a tracked record to test single-job diff_matrix error, archive watch TUI/Auto & ps, and offline status
    let loaded = load::load_submission_inputs(load::LoadRequest::from_context(&context)).unwrap();
    let mut record = build_submission_record_with_options(
        &compose,
        root,
        &root.join("job.sbatch"),
        &loaded.runtime_plan,
        "8101",
        &SubmissionRecordBuildOptions::default(),
    )
    .unwrap();
    record.artifact_export_dir = Some(root.join("exports").display().to_string());
    write_submission_record(&record).unwrap();

    // Offline status with artifact_export_dir configured
    status_with_offline(
        context.clone(),
        StatusOptions {
            job_id: Some("8101".into()),
            format: Some(OutputFormat::Text),
            offline: true,
            ..Default::default()
        },
    )
    .expect("offline status");

    // diff_matrix with only 1 resolvable run fails with >= 2 runs error
    assert!(
        diff_matrix(
            context.clone(),
            DiffMatrixOptions {
                jobs: vec!["8101".into()],
                ..Default::default()
            },
        )
        .expect_err("single run matrix")
        .to_string()
        .contains("at least two resolvable runs")
    );

    // diff with first job found and second job missing
    assert!(
        diff(
            context.clone(),
            DiffOptions {
                job_id_1: Some("8101".into()),
                job_id_2: Some("8999".into()),
                ..Default::default()
            },
        )
        .expect_err("second job missing")
        .to_string()
        .contains("tracked job '8999' was not found")
    );

    // Create an unpacked archive directory and exercise archive ps + archive watch (Auto + Tui) + archive artifacts guard
    let archive_dir = root.join("archive");
    let archive_jobs = archive_dir.join(".hpc-compose/jobs");
    fs::create_dir_all(&archive_jobs).unwrap();
    fs::write(archive_dir.join("manifest.json"), "{}").unwrap();
    let mut archive_record = record.clone();
    archive_record.runtime_root = Some(PathBuf::from(".hpc-compose/8101"));
    let archive_rec_json = serde_json::to_string_pretty(&archive_record).unwrap();
    fs::write(archive_jobs.join("8101.json"), &archive_rec_json).unwrap();
    fs::write(
        archive_dir.join(".hpc-compose/latest.json"),
        &archive_rec_json,
    )
    .unwrap();

    ps(
        context.clone(),
        Some("8101".into()),
        Some(archive_dir.clone()),
        Some(OutputFormat::Text),
        false,
    )
    .expect("archive ps text");

    // Archive watch in Auto mode (non-TTY falls through to line summary)
    watch(
        context.clone(),
        Some("8101".into()),
        None,
        10,
        WatchMode::Auto,
        HoldOnExit::Never,
        WatchCommandOptions {
            archive_root: Some(archive_dir.clone()),
            ..Default::default()
        },
    )
    .expect("archive watch auto");

    // Archive watch forced to Tui when the watch UI is disabled returns an error cleanly
    // (under `#[cfg(test)]`, `TerminalGuard::enter` is stubbed, so without disabling the
    // watch UI the event loop reads EOF and exits the process with SIGHUP / 129).
    {
        struct DisableWatchUiGuard(Option<std::ffi::OsString>);
        impl Drop for DisableWatchUiGuard {
            fn drop(&mut self) {
                // SAFETY: caller holds `env_lock()`.
                unsafe {
                    match self.0.take() {
                        Some(val) => std::env::set_var("HPC_COMPOSE_DISABLE_WATCH_UI", val),
                        None => std::env::remove_var("HPC_COMPOSE_DISABLE_WATCH_UI"),
                    }
                }
            }
        }
        let _lock = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = DisableWatchUiGuard(std::env::var_os("HPC_COMPOSE_DISABLE_WATCH_UI"));
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var("HPC_COMPOSE_DISABLE_WATCH_UI", "1");
        }
        let tui_err = watch(
            context.clone(),
            Some("8101".into()),
            None,
            10,
            WatchMode::Tui,
            HoldOnExit::Never,
            WatchCommandOptions {
                archive_root: Some(archive_dir.clone()),
                ..Default::default()
            },
        )
        .expect_err("archive watch Tui when disabled must fail");
        assert!(
            tui_err
                .to_string()
                .contains("watch UI disabled by HPC_COMPOSE_DISABLE_WATCH_UI"),
            "{tui_err:#}"
        );
    }

    // Running `artifacts` inside an unpacked archive directory produces clear archive-specific UsageError
    let archive_ctx = resolve(&ResolveRequest {
        cwd: archive_dir.clone(),
        compose_file_override: Some(archive_dir.join("compose.yaml")),
        ..Default::default()
    })
    .unwrap();
    let art_err = artifacts(
        archive_ctx,
        ArtifactsOptions {
            job_id: Some("8101".into()),
            format: Some(OutputFormat::Text),
            quiet: true,
            ..Default::default()
        },
    )
    .expect_err("artifacts inside unpacked archive");
    assert_eq!(crate::exit::exit_code_for(&art_err), 2);
    assert!(
        art_err.to_string().contains("unpacked read-only archives"),
        "{art_err:#}"
    );
}
