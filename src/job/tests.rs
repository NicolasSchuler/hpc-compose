use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use super::batch_log::{batch_log_path_for, expand_slurm_filename_pattern};
use super::logs::LogCursor;
use super::metadata_io::{read_json, write_json};
use super::runtime_state::{ServiceRuntimeStateFile, load_runtime_state};
use super::sampler_protocol::SlurmSampleRow;
use super::scheduler::{
    build_batch_log_status, build_scheduler_status, is_terminal_state, is_transitional_local_only,
    reconcile_scheduler_status, stats_unavailable_reason,
};
use super::*;
use crate::planner::{ExecutionSpec, ImageSource, ServicePlacement};
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig};
use crate::time_util::unix_timestamp_now;

fn runtime_plan(tmpdir: &Path) -> RuntimePlan {
    RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![
            RuntimeService {
                read_only: false,
                name: "api".into(),
                runtime_image: tmpdir.join("api.sqsh"),
                execution: ExecutionSpec::Shell("echo api".into()),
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
                prepare: None,
                source: ImageSource::Remote("docker://redis:7".into()),
            },
            RuntimeService {
                read_only: false,
                name: "worker".into(),
                runtime_image: tmpdir.join("worker.sqsh"),
                execution: ExecutionSpec::Shell("echo worker".into()),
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
                prepare: None,
                source: ImageSource::Remote("docker://python:3.11-slim".into()),
            },
        ],
    }
}

fn write_script(path: &Path, body: &str) {
    fs::write(path, body).expect("write script");
    let mut perms = fs::metadata(path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms).expect("chmod");
}

#[test]
fn runtime_root_override_is_persisted_and_resolved() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let submit_dir = tmpdir.path();

    // Default layout: no override is persisted, and the runtime job root falls
    // back to `<submit_dir>/.hpc-compose/<job_id>`.
    let default_record = build_submission_record(
        &submit_dir.join("compose.yaml"),
        submit_dir,
        &submit_dir.join("job.sbatch"),
        &runtime_plan(submit_dir),
        "12345",
    )
    .expect("default record");
    assert_eq!(default_record.schema_version, SUBMISSION_SCHEMA_VERSION);
    assert_eq!(default_record.runtime_root, None);
    assert_eq!(
        runtime_job_root_for_record(&default_record),
        submit_dir.join(".hpc-compose/12345")
    );

    // Override: `x-slurm.runtime_root` (relative) resolves against the submit
    // dir, is persisted, and steers both the runtime job root and service logs.
    let mut plan = runtime_plan(submit_dir);
    plan.slurm.runtime_root = Some("shared/runs".into());
    let record = build_submission_record(
        &submit_dir.join("compose.yaml"),
        submit_dir,
        &submit_dir.join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("override record");
    assert_eq!(record.runtime_root, Some(submit_dir.join("shared/runs")));
    assert_eq!(
        runtime_job_root_for_record(&record),
        submit_dir.join("shared/runs/12345")
    );
    assert!(
        record
            .service_logs
            .values()
            .all(|path| path.starts_with(submit_dir.join("shared/runs/12345")))
    );
}

#[test]
fn runtime_root_override_is_honored_by_state_metrics_and_artifact_readers() {
    // Regression: status/stats/artifacts readers used to rebuild the
    // default `.hpc-compose/<job_id>` root, silently dropping all runtime
    // state, metrics, and artifacts for jobs that set x-slurm.runtime_root.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let submit_dir = tmpdir.path();

    let mut plan = runtime_plan(submit_dir);
    plan.slurm.runtime_root = Some("shared/runs".into());
    let record = build_submission_record(
        &submit_dir.join("compose.yaml"),
        submit_dir,
        &submit_dir.join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("override record");

    let override_root = submit_dir.join("shared/runs/12345");
    let default_root = submit_dir.join(".hpc-compose/12345");

    // Metrics + artifact dirs (and the manifest/payload paths derived from them)
    // must resolve under the override root, never the default root.
    assert_eq!(
        metrics_dir_for_record(&record),
        override_root.join("metrics")
    );
    assert_eq!(
        artifacts_dir_for_record(&record),
        override_root.join("artifacts")
    );
    assert!(artifact_manifest_path_for_record(&record).starts_with(&override_root));
    assert!(artifact_payload_dir_for_record(&record).starts_with(&override_root));
    assert!(!metrics_dir_for_record(&record).starts_with(&default_root));
    assert!(!artifacts_dir_for_record(&record).starts_with(&default_root));

    // A runtime-state file written under the override root must be read back by
    // load_runtime_state (every field defaults, so an empty object suffices);
    // the pre-fix reader looked under the default root and returned None.
    let state_path = state_path_for_record(&record);
    assert!(state_path.starts_with(&override_root));
    fs::create_dir_all(state_path.parent().expect("state parent")).expect("mkdir state");
    fs::write(&state_path, "{}").expect("write state");
    assert!(
        load_runtime_state(&record).is_some(),
        "load_runtime_state must read state.json under the runtime_root override"
    );
}

#[test]
fn submission_records_round_trip() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let record = persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &runtime_plan(tmpdir.path()),
        "12345",
    )
    .expect("persist");
    assert_eq!(record.job_id, "12345");
    assert!(jobs_dir_for(&compose).join("12345.json").exists());
    assert!(latest_record_path_for(&compose).exists());
    let loaded = load_submission_record(&compose, None).expect("latest");
    assert_eq!(loaded.job_id, "12345");
    assert_eq!(
        loaded.batch_log,
        tmpdir
            .path()
            .join(".hpc-compose/logs/hpc-compose-12345.out")
    );
    assert!(loaded.batch_log_managed);
    assert_eq!(
        log_dir_for_record(&loaded),
        tmpdir.path().join(".hpc-compose/12345/logs")
    );
}

#[test]
fn defaults_and_path_helpers_cover_remaining_helpers() {
    let scheduler = SchedulerOptions::default();
    assert_eq!(scheduler.squeue_bin, "squeue");
    assert_eq!(scheduler.sacct_bin, "sacct");

    let stats = StatsOptions::default();
    assert_eq!(stats.sstat_bin, "sstat");
    assert_eq!(stats.scheduler.squeue_bin, "squeue");

    let spec_path = Path::new("compose.yaml");
    assert!(metadata_root_for(spec_path).ends_with(".hpc-compose"));
    assert!(jobs_dir_for(spec_path).ends_with(".hpc-compose/jobs"));
    assert!(latest_record_path_for(spec_path).ends_with(".hpc-compose/latest.json"));
    assert_eq!(scheduler_source_label(SchedulerSource::Squeue), "squeue");
    assert_eq!(scheduler_source_label(SchedulerSource::Sacct), "sacct");
    assert_eq!(
        scheduler_source_label(SchedulerSource::LocalOnly),
        "local-only"
    );

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.output = Some("logs/%j.out".into());
    let record = build_submission_record(
        &tmpdir.path().join("compose.yaml"),
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    assert_eq!(
        metrics_dir_for_record(&record),
        tmpdir.path().join(".hpc-compose/12345/metrics")
    );
    assert_eq!(
        artifacts_dir_for_record(&record),
        tmpdir.path().join(".hpc-compose/12345/artifacts")
    );
    assert_eq!(
        artifact_manifest_path_for_record(&record),
        tmpdir
            .path()
            .join(".hpc-compose/12345/artifacts/manifest.json")
    );
    assert_eq!(
        artifact_payload_dir_for_record(&record),
        tmpdir.path().join(".hpc-compose/12345/artifacts/payload")
    );
    assert_eq!(
        resolve_export_dir(&record.compose_file, "./results/${SLURM_JOB_ID}", "12345"),
        tmpdir.path().join("results/12345")
    );
    assert_eq!(
        resolve_export_dir(
            &record.compose_file,
            "/tmp/results/${SLURM_JOB_ID}",
            "12345"
        ),
        PathBuf::from("/tmp/results/12345")
    );

    let missing = build_batch_log_status(&tmpdir.path().join("missing.log"), unix_timestamp_now());
    assert!(!missing.present);
    let batch_log = tmpdir.path().join("slurm-12345.out");
    fs::write(&batch_log, "hello\n").expect("batch log");
    let present = build_batch_log_status(&batch_log, unix_timestamp_now());
    assert!(present.present);

    let fallback_record = SubmissionRecord {
        schema_version: 1,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: "999".into(),
        submitted_at: 0,
        compose_file: tmpdir.path().join("compose.yaml"),
        overlay_files: Vec::new(),
        submit_dir: tmpdir.path().to_path_buf(),
        script_path: tmpdir.path().join("job.sbatch"),
        cache_dir: tmpdir.path().join("cache"),
        runtime_root: None,
        batch_log,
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
    };
    assert_eq!(
        log_dir_for_record(&fallback_record),
        tmpdir.path().join(".hpc-compose/999/logs")
    );
}

#[test]
fn scheduler_status_prefers_squeue_then_sacct() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let squeue = tmpdir.path().join("squeue");
    let sacct = tmpdir.path().join("sacct");
    write_script(&squeue, "#!/bin/bash\necho RUNNING\n");
    write_script(&sacct, "#!/bin/bash\necho FAILED\n");
    let status = probe_scheduler_status(
        "42",
        &SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        },
    );
    assert_eq!(status.state, "RUNNING");
    assert_eq!(status.source, SchedulerSource::Squeue);

    write_script(&squeue, "#!/bin/bash\nexit 0\n");
    let status = probe_scheduler_status(
        "42",
        &SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        },
    );
    assert_eq!(status.state, "FAILED");
    assert_eq!(status.source, SchedulerSource::Sacct);
    assert!(status.failed);
}

#[test]
fn build_status_snapshot_and_log_selection_cover_additional_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        "slurm:\n  nodes: 4\nservices:\n  app:\n    image: redis:7\n",
    )
    .expect("compose");
    let plan = runtime_plan(tmpdir.path());
    let record = persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");

    fs::create_dir_all(log_dir_for_record(&record)).expect("log dir");
    if let Some(parent) = record.batch_log.parent() {
        fs::create_dir_all(parent).expect("batch log dir");
    }
    fs::write(&record.batch_log, "batch\n").expect("batch log");
    for path in record.service_logs.values() {
        fs::write(path, "line one\nline two\n").expect("service log");
    }
    let metrics_dir = metrics_dir_for_record(&record);
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        metrics_dir.join("meta.json"),
        r#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true,"note":"fanout failed","last_sampled_at":"2026-04-05T10:00:10Z","coverage":{"scope":"batch_node","expected_nodes":4,"observed_nodes":1,"degraded":true,"reason":"fanout failed"}}]}"#,
    )
    .expect("metrics meta");
    let now = unix_timestamp_now();
    fs::write(
        tmpdir.path().join(".hpc-compose/12345/state.json"),
        format!(
            r#"{{
  "attempt": 1,
  "is_resume": true,
  "resume_dir": "/shared/runs/demo",
  "services": [
    {{
      "service_name": "api",
      "step_name": "hpc-compose:api",
      "log_path": "{}",
      "launch_index": 0,
      "launcher_pid": 4242,
      "healthy": true,
      "readiness_configured": true,
      "failure_policy_mode": "restart_on_failure",
      "restart_count": 1,
      "max_restarts": 3,
      "window_seconds": 60,
      "max_restarts_in_window": 3,
      "restart_failures_in_window": 2,
      "restart_failure_timestamps": [{}, {}],
      "last_exit_code": 0
    }},
    {{
      "service_name": "worker",
      "step_name": "hpc-compose:worker",
      "log_path": "{}",
      "launch_index": 1,
      "launcher_pid": 5252,
      "healthy": false,
      "readiness_configured": false,
      "last_exit_code": 42
    }}
  ]
}}"#,
            record.service_logs.get("api").expect("api log").display(),
            now.saturating_sub(10),
            now.saturating_sub(90),
            record
                .service_logs
                .get("worker")
                .expect("worker log")
                .display()
        ),
    )
    .expect("state");

    let parsed_state: ServiceRuntimeStateFile =
        read_json(&tmpdir.path().join(".hpc-compose/12345/state.json"))
            .expect("parse runtime state");
    assert_eq!(parsed_state.attempt, Some(1));

    let squeue = tmpdir.path().join("squeue");
    let sacct = tmpdir.path().join("sacct");
    write_script(&squeue, "#!/bin/bash\necho RUNNING\n");
    write_script(&sacct, "#!/bin/bash\nexit 0\n");

    let snapshot = build_status_snapshot(
        &compose,
        None,
        &SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        },
    )
    .expect("status snapshot");
    assert_eq!(snapshot.scheduler.state, "RUNNING");
    assert!(snapshot.queue_diagnostics.is_none());
    assert_eq!(snapshot.attempt, Some(1));
    assert_eq!(snapshot.is_resume, Some(true));
    assert_eq!(
        snapshot.resume_dir,
        Some(PathBuf::from("/shared/runs/demo"))
    );
    assert!(snapshot.batch_log.present);
    assert_eq!(snapshot.telemetry_coverage.len(), 1);
    assert_eq!(snapshot.telemetry_coverage[0].collector, "gpu");
    assert_eq!(
        snapshot.telemetry_coverage[0].coverage.scope,
        CollectorCoverageScope::BatchNode
    );
    assert_eq!(snapshot.telemetry_coverage[0].coverage.observed_nodes, 1);
    assert_eq!(snapshot.services.len(), 2);
    let api = snapshot
        .services
        .iter()
        .find(|service| service.service_name == "api")
        .expect("api");
    assert_eq!(
        api.failure_policy_mode.as_deref(),
        Some("restart_on_failure")
    );
    assert_eq!(api.restart_count, Some(1));
    assert_eq!(api.max_restarts, Some(3));
    assert_eq!(api.window_seconds, Some(60));
    assert_eq!(api.max_restarts_in_window, Some(3));
    assert_eq!(api.restart_failures_in_window, Some(1));
    assert_eq!(api.last_exit_code, Some(0));
    assert_eq!(api.step_name.as_deref(), Some("hpc-compose:api"));
    assert_eq!(api.launch_index, Some(0));
    assert_eq!(api.launcher_pid, Some(4242));
    assert_eq!(api.healthy, Some(true));
    assert_eq!(api.readiness_configured, Some(true));
    assert_eq!(api.status.as_deref(), Some("ready"));
    let worker = snapshot
        .services
        .iter()
        .find(|service| service.service_name == "worker")
        .expect("worker");
    assert!(worker.failure_policy_mode.is_none());
    assert!(worker.restart_count.is_none());
    assert!(worker.max_restarts.is_none());
    assert!(worker.window_seconds.is_none());
    assert!(worker.max_restarts_in_window.is_none());
    assert!(worker.restart_failures_in_window.is_none());
    assert_eq!(worker.last_exit_code, Some(42));
    assert_eq!(worker.step_name.as_deref(), Some("hpc-compose:worker"));
    assert_eq!(worker.launch_index, Some(1));
    assert_eq!(worker.launcher_pid, Some(5252));
    assert_eq!(worker.healthy, Some(false));
    assert_eq!(worker.readiness_configured, Some(false));
    assert_eq!(worker.status.as_deref(), Some("running"));

    let selected = selected_service_logs(&record, Some("api")).expect("selected");
    assert_eq!(selected.len(), 1);
    let err = selected_service_logs(&record, Some("missing")).expect_err("missing service");
    assert!(err.to_string().contains("service 'missing'"));

    let mut log_sink = PlainLogSink::new(Vec::new());
    stream_logs_with_archive_mode(
        &record,
        &LogPrintOptions {
            service: Some("api".into()),
            lines: 1,
            follow: false,
            grep: None,
            since_seconds: None,
        },
        false,
        &mut log_sink,
    )
    .expect("print logs");
}

#[test]
fn status_snapshot_tolerates_missing_or_legacy_state_files() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let plan = runtime_plan(tmpdir.path());
    let record = persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    fs::create_dir_all(log_dir_for_record(&record)).expect("log dir");
    if let Some(parent) = record.batch_log.parent() {
        fs::create_dir_all(parent).expect("batch log dir");
    }
    fs::write(&record.batch_log, "batch\n").expect("batch log");
    for path in record.service_logs.values() {
        fs::write(path, "line one\n").expect("service log");
    }
    let squeue = tmpdir.path().join("squeue");
    let sacct = tmpdir.path().join("sacct");
    write_script(&squeue, "#!/bin/bash\necho RUNNING\n");
    write_script(&sacct, "#!/bin/bash\nexit 0\n");

    let missing_state = build_status_snapshot(
        &compose,
        None,
        &SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        },
    )
    .expect("status missing state");
    assert!(
        missing_state
            .services
            .iter()
            .all(|service| service.failure_policy_mode.is_none()
                && service.restart_count.is_none()
                && service.max_restarts.is_none()
                && service.window_seconds.is_none()
                && service.max_restarts_in_window.is_none()
                && service.restart_failures_in_window.is_none()
                && service.last_exit_code.is_none())
    );

    fs::write(
        tmpdir.path().join(".hpc-compose/12345/state.json"),
        r#"{"services":[{"service_name":"api"}]}"#,
    )
    .expect("legacy state");
    let legacy_state = build_status_snapshot(
        &compose,
        None,
        &SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        },
    )
    .expect("status legacy state");
    let api = legacy_state
        .services
        .iter()
        .find(|service| service.service_name == "api")
        .expect("api");
    assert!(api.failure_policy_mode.is_none());
    assert!(api.restart_count.is_none());
    assert!(api.max_restarts.is_none());
    assert!(api.window_seconds.is_none());
    assert!(api.max_restarts_in_window.is_none());
    assert!(api.restart_failures_in_window.is_none());
    assert!(api.last_exit_code.is_none());
}

#[test]
fn build_status_snapshot_merges_queue_diagnostics_from_squeue_and_sacct() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let plan = runtime_plan(tmpdir.path());
    persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");

    let squeue = tmpdir.path().join("squeue");
    let sacct = tmpdir.path().join("sacct");
    write_script(
        &squeue,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${*: -1}" == "%T|%r|%S" ]]; then
  echo "PENDING|Priority|2026-04-07T12:34:56"
else
  echo "PENDING"
fi
"#,
    );
    write_script(
        &sacct,
        r#"#!/bin/bash
set -euo pipefail
case "$*" in
  *"State,Eligible,Start,Reason"*)
    echo "PENDING|2026-04-07T10:00:00|Unknown|Priority"
    ;;
  *)
    echo "PENDING"
    ;;
esac
"#,
    );

    let snapshot = build_status_snapshot(
        &compose,
        None,
        &SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        },
    )
    .expect("status snapshot");
    assert_eq!(snapshot.scheduler.state, "PENDING");
    assert_eq!(
        snapshot.queue_diagnostics,
        Some(QueueDiagnostics {
            pending_reason: Some("Priority".into()),
            eligible_time: Some("2026-04-07T10:00:00".into()),
            start_time: Some("2026-04-07T12:34:56".into()),
        })
    );
}

#[test]
fn build_status_snapshot_reuses_one_squeue_snapshot_for_state_and_queue_details() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let plan = runtime_plan(tmpdir.path());
    persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");

    let squeue = tmpdir.path().join("squeue");
    let squeue_calls = tmpdir.path().join("squeue.calls");
    let sacct = tmpdir.path().join("sacct");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count=0
if [[ -f "{calls}" ]]; then
  count="$(cat "{calls}")"
fi
count=$((count + 1))
printf '%s' "$count" > "{calls}"
if [[ "${{*: -1}}" == "%T|%r|%S" ]]; then
  if [[ "$count" -eq 1 ]]; then
    echo "PENDING|Priority|N/A"
  else
    echo "RUNNING|None|2026-04-07T12:34:56"
  fi
else
  echo "PENDING"
fi
"#,
            calls = squeue_calls.display()
        ),
    );
    write_script(&sacct, "#!/bin/bash\nexit 0\n");

    let snapshot = build_status_snapshot(
        &compose,
        None,
        &SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        },
    )
    .expect("status snapshot");
    assert_eq!(snapshot.scheduler.state, "PENDING");
    assert_eq!(
        snapshot.queue_diagnostics,
        Some(QueueDiagnostics {
            pending_reason: Some("Priority".into()),
            eligible_time: None,
            start_time: None,
        })
    );
    assert_eq!(
        fs::read_to_string(&squeue_calls).expect("squeue calls"),
        "1"
    );
}

#[test]
fn status_attention_counts_walltime_from_the_scheduler_start_only_once_running() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let plan = runtime_plan(tmpdir.path());
    persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    let mut record = load_submission_record(&compose, Some("12345")).expect("load record");
    record.requested_walltime = Some(RequestedWalltime {
        original: "01:00:00".into(),
        seconds: 3_600,
    });
    let scheduler_start = "2026-04-10T12:00:00Z";
    let queue_diagnostics = QueueDiagnostics {
        pending_reason: None,
        eligible_time: None,
        start_time: Some(scheduler_start.into()),
    };
    let options = SchedulerOptions {
        squeue_bin: tmpdir.path().join("missing-squeue").display().to_string(),
        sacct_bin: tmpdir.path().join("missing-sacct").display().to_string(),
    };
    let snapshot_in_state = |state: &str| {
        build_status_snapshot_from_record(
            record.clone(),
            &options,
            false,
            Some((
                build_scheduler_status(state.into(), SchedulerSource::Squeue),
                Some(queue_diagnostics.clone()),
            )),
            false,
            false,
        )
        .expect("status snapshot")
    };

    // No supervisor state exists, so the running job's walltime clock can
    // only come from the scheduler start, which lies long in the past.
    let running = snapshot_in_state("RUNNING");
    let walltime = running
        .attention
        .reasons
        .iter()
        .find(|reason| reason.kind == "walltime_imminent")
        .expect("walltime reason counted from the scheduler start");
    let started_at = parse_scheduler_timestamp(scheduler_start).expect("start");
    assert_eq!(walltime.actionable_until_unix, Some(started_at + 3_600));
    assert_eq!(running.attention.level, AttentionLevel::ActionRequired);

    let pending = snapshot_in_state("PENDING");
    assert!(
        pending
            .attention
            .reasons
            .iter()
            .all(|reason| reason.kind != "walltime_imminent"),
        "a queued job's estimated start never starts the walltime clock"
    );
}

#[test]
fn status_snapshot_resolves_the_job_start_by_scheduler_state_and_never_from_submission() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let plan = runtime_plan(tmpdir.path());
    persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    let scheduler_start = "2026-04-10T12:00:00Z";
    let scheduler_start_unix = parse_scheduler_timestamp(scheduler_start).expect("start");
    let supervisor_start_unix = scheduler_start_unix + 7;
    let mut record = load_submission_record(&compose, Some("12345")).expect("load record");
    record.requested_walltime = Some(RequestedWalltime {
        original: "01:00:00".into(),
        seconds: 3_600,
    });
    // Submitted ten minutes before the scheduler started the job, and long
    // enough ago that counting from it would exhaust the walltime.
    record.submitted_at = scheduler_start_unix - 600;
    let options = SchedulerOptions {
        squeue_bin: tmpdir.path().join("missing-squeue").display().to_string(),
        sacct_bin: tmpdir.path().join("missing-sacct").display().to_string(),
    };
    let snapshot = |state: &str, source: SchedulerSource, start_time: Option<&str>| {
        build_status_snapshot_from_record(
            record.clone(),
            &options,
            false,
            Some((
                build_scheduler_status(state.into(), source),
                start_time.map(|start_time| QueueDiagnostics {
                    pending_reason: None,
                    eligible_time: None,
                    start_time: Some(start_time.into()),
                }),
            )),
            false,
            false,
        )
        .expect("status snapshot")
    };
    let has_walltime_reason = |snapshot: &StatusSnapshot| {
        snapshot
            .attention
            .reasons
            .iter()
            .any(|reason| reason.kind == "walltime_imminent")
    };

    // Before the supervisor recorded anything, only the scheduler knows.
    let running = snapshot("RUNNING", SchedulerSource::Squeue, Some(scheduler_start));
    assert_eq!(running.job_started_at_unix, Some(scheduler_start_unix));
    assert_eq!(
        ps_snapshot_from_status(&running).job_started_at_unix,
        Some(scheduler_start_unix),
        "`ps` and `watch` read the same start"
    );
    let start_unknown = snapshot("RUNNING", SchedulerSource::Squeue, Some("N/A"));
    assert_eq!(
        start_unknown.job_started_at_unix, None,
        "the submission time never stands in for the start"
    );
    assert!(!has_walltime_reason(&start_unknown));
    let json = serde_json::to_value(&start_unknown).expect("status json");
    assert!(
        json.get("job_started_at_unix").is_none(),
        "an unknown start is omitted from the JSON output"
    );

    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("parent")).expect("state dir");
    fs::write(
        &state_path,
        format!(r#"{{"job_started_at": {supervisor_start_unix}, "services": []}}"#),
    )
    .expect("write state");

    // Running: the scheduler start wins; the supervisor start is the fallback.
    let running = snapshot("RUNNING", SchedulerSource::Squeue, Some(scheduler_start));
    assert_eq!(running.job_started_at_unix, Some(scheduler_start_unix));
    for unparsable in ["N/A", "Unknown"] {
        let running = snapshot("RUNNING", SchedulerSource::Squeue, Some(unparsable));
        assert_eq!(running.job_started_at_unix, Some(supervisor_start_unix));
        assert!(has_walltime_reason(&running));
    }
    let running = snapshot("RUNNING", SchedulerSource::Squeue, None);
    assert_eq!(running.job_started_at_unix, Some(supervisor_start_unix));

    // Queued again after a requeue: squeue's start is an estimate and the
    // supervisor start is left over from the earlier attempt.
    for queued in ["PENDING", "CONFIGURING"] {
        let queued = snapshot(queued, SchedulerSource::Squeue, Some(scheduler_start));
        assert_eq!(queued.job_started_at_unix, None);
        assert!(!has_walltime_reason(&queued));
    }

    // Finished: the supervisor's recorded start.
    let completed = snapshot("COMPLETED", SchedulerSource::Sacct, Some(scheduler_start));
    assert_eq!(completed.job_started_at_unix, Some(supervisor_start_unix));
    let json = serde_json::to_value(&completed).expect("status json");
    assert_eq!(
        json["job_started_at_unix"],
        serde_json::json!(supervisor_start_unix)
    );
}

/// Builds the status of a two-node job in scheduler `state` whose `cpu`
/// collector metadata carries the sampler's sticky run-wide `degraded` flag.
/// `ticks` lists the per-tick coverage events in file order (`true` means
/// both nodes reported); `None` leaves out `coverage.jsonl`, as for a run
/// recorded before per-tick events existed.
fn status_with_cpu_telemetry_history(state: &str, ticks: Option<&[bool]>) -> StatusSnapshot {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let plan = runtime_plan(tmpdir.path());
    let record = persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    let metrics_dir = metrics_dir_for_record(&record);
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        metrics_dir.join("meta.json"),
        r#"{
  "sampler_pid": 123,
  "interval_seconds": 5,
  "collectors": [
    {"name":"cpu","enabled":true,"available":true,"note":null,"last_sampled_at":"2026-04-05T10:00:10Z",
     "coverage":{"scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":true,"degraded_ticks":1,"reason":"sampler_timeout"}}
  ]
}"#,
    )
    .expect("meta");
    if let Some(ticks) = ticks {
        let events = ticks
            .iter()
            .enumerate()
            .map(|(index, complete)| {
                serde_json::json!({
                    "ts": 1_775_822_400_u64 + 5 * index as u64,
                    "collector": "cpu",
                    "scope": "allocation",
                    "expected_nodes": 2,
                    "observed_nodes": if *complete { 2 } else { 1 },
                    "degraded": !*complete,
                    "reason": (!*complete).then_some("sampler_timeout"),
                })
                .to_string()
                    + "\n"
            })
            .collect::<String>();
        fs::write(
            crate::tracked_paths::coverage_metrics_path(&metrics_dir),
            events,
        )
        .expect("coverage events");
    }
    let source = if state == "RUNNING" {
        SchedulerSource::Squeue
    } else {
        SchedulerSource::Sacct
    };
    build_status_snapshot_from_record(
        record,
        &SchedulerOptions {
            squeue_bin: tmpdir.path().join("missing-squeue").display().to_string(),
            sacct_bin: tmpdir.path().join("missing-sacct").display().to_string(),
        },
        false,
        Some((build_scheduler_status(state.into(), source), None)),
        true,
        false,
    )
    .expect("status snapshot")
}

fn attention_reason_kinds(snapshot: &StatusSnapshot) -> Vec<&str> {
    snapshot
        .attention
        .reasons
        .iter()
        .map(|reason| reason.kind.as_str())
        .collect()
}

#[test]
fn status_of_a_finished_job_with_an_earlier_telemetry_gap_is_completed() {
    // The gap is recent enough that a running job would still be degraded;
    // a finished job has no "now" to be degraded in.
    for ticks in [Some(&[true, false, true][..]), None] {
        let finished = status_with_cpu_telemetry_history("COMPLETED", ticks);
        assert_eq!(finished.attention.level, AttentionLevel::Completed);
        assert_eq!(finished.attention.headline, "COMPLETED cleanly");
        assert_eq!(
            attention_reason_kinds(&finished),
            vec!["coverage_interrupted_earlier"]
        );
        assert_eq!(
            finished.attention.reasons[0].summary,
            "cpu telemetry was interrupted earlier (2/2 nodes reporting)"
        );
    }
}

#[test]
fn status_of_a_running_job_is_degraded_until_three_clean_telemetry_ticks() {
    let degraded_now = status_with_cpu_telemetry_history("RUNNING", Some(&[true, true, false]));
    assert_eq!(degraded_now.attention.level, AttentionLevel::Degraded);
    assert_eq!(
        attention_reason_kinds(&degraded_now),
        vec!["coverage_degraded"]
    );

    let two_clean_ticks = status_with_cpu_telemetry_history("RUNNING", Some(&[false, true, true]));
    assert_eq!(two_clean_ticks.attention.level, AttentionLevel::Degraded);
    assert_eq!(
        attention_reason_kinds(&two_clean_ticks),
        vec!["coverage_degraded"]
    );
    assert_eq!(
        two_clean_ticks.telemetry_coverage[0]
            .coverage
            .currently_degraded,
        Some(true)
    );

    let recovered = status_with_cpu_telemetry_history("RUNNING", Some(&[false, true, true, true]));
    assert_ne!(recovered.attention.level, AttentionLevel::Degraded);
    assert!(
        !recovered
            .attention
            .headline
            .to_ascii_lowercase()
            .contains("degraded"),
        "{}",
        recovered.attention.headline
    );
    assert_eq!(
        attention_reason_kinds(&recovered),
        vec!["coverage_interrupted_earlier"]
    );
    let coverage = &recovered.telemetry_coverage[0].coverage;
    assert!(coverage.degraded, "the run-wide flag stays set");
    assert_eq!(coverage.currently_degraded, Some(false));
}

#[test]
fn status_of_a_running_job_without_coverage_events_keeps_the_run_wide_flag() {
    let legacy = status_with_cpu_telemetry_history("RUNNING", None);
    assert_eq!(
        legacy.telemetry_coverage[0].coverage.currently_degraded,
        None
    );
    assert_eq!(legacy.attention.level, AttentionLevel::Degraded);
    assert_eq!(attention_reason_kinds(&legacy), vec!["coverage_degraded"]);
}

#[test]
fn build_status_snapshot_waiting_for_scheduler_omits_queue_diagnostics() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let plan = runtime_plan(tmpdir.path());
    persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");

    let squeue = tmpdir.path().join("squeue");
    let sacct = tmpdir.path().join("sacct");
    write_script(&squeue, "#!/bin/bash\nexit 0\n");
    write_script(&sacct, "#!/bin/bash\nexit 0\n");

    let snapshot = build_status_snapshot(
        &compose,
        None,
        &SchedulerOptions {
            squeue_bin: squeue.display().to_string(),
            sacct_bin: sacct.display().to_string(),
        },
    )
    .expect("status snapshot");
    assert_eq!(snapshot.scheduler.state, "WAITING_FOR_SCHEDULER");
    assert!(snapshot.queue_diagnostics.is_none());
}

#[test]
fn scheduler_status_grace_modes_cover_recent_submit_and_accounting_gap() {
    let unknown = SchedulerStatus {
        state: "unknown".into(),
        source: SchedulerSource::LocalOnly,
        terminal: false,
        failed: false,
        detail: Some("x".into()),
    };
    let recent = reconcile_scheduler_status(unknown.clone(), 100, None, 105);
    assert_eq!(recent.state, "WAITING_FOR_SCHEDULER");
    assert!(is_transitional_local_only(&recent));

    let accounting = reconcile_scheduler_status(unknown.clone(), 0, Some(200), 205);
    assert_eq!(accounting.state, "WAITING_FOR_ACCOUNTING");
    assert!(is_transitional_local_only(&accounting));

    let stale = reconcile_scheduler_status(unknown, 0, Some(0), 100);
    assert_eq!(stale.state, "unknown");
}

#[test]
fn batch_log_path_uses_default_and_slurm_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let default = batch_log_path_for(&runtime_plan(tmpdir.path()), tmpdir.path(), "77");
    assert_eq!(
        default,
        tmpdir.path().join(".hpc-compose/logs/hpc-compose-77.out")
    );

    let mut plan = runtime_plan(tmpdir.path());
    plan.name = "custom-name".into();
    plan.slurm.output = Some("logs/%x-%j.out".into());
    let custom = batch_log_path_for(&plan, tmpdir.path(), "77");
    assert_eq!(custom, tmpdir.path().join("logs/custom-name-77.out"));

    assert_eq!(
        expand_slurm_filename_pattern("logs/%u-%4j-%%-%x.out", "77", "custom-name", Some("alice"),),
        "logs/alice-0077-%-custom-name.out"
    );
    assert_eq!(
        expand_slurm_filename_pattern("logs/%u-%j.out", "77", "custom-name", None),
        "logs/%u-77.out"
    );
    assert_eq!(
        expand_slurm_filename_pattern("logs/%x-%j-%t-%N.out", "77", "demo", None),
        "logs/demo-77-%t-%N.out"
    );
}

#[test]
fn batch_log_pattern_expansion_preserves_slurm_literals_and_width_rules() {
    assert_eq!(
        expand_slurm_filename_pattern("logs/%A-%12j-%q-%2q-%4", "77", "demo", Some("alice")),
        "logs/77-0000000077-%q-%2q-%4"
    );
    assert_eq!(
        expand_slurm_filename_pattern("logs/%t-%N-%n-%s-%a.out", "77", "demo", None),
        "logs/%t-%N-%n-%s-%a.out"
    );

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut plan = runtime_plan(tmpdir.path());
    let absolute_pattern = if cfg!(windows) {
        r"C:\shared\logs\%A.out"
    } else {
        "/shared/logs/%A.out"
    };
    plan.slurm.output = Some(absolute_pattern.into());
    assert_eq!(
        batch_log_path_for(&plan, tmpdir.path(), "77"),
        PathBuf::from(absolute_pattern.replace("%A", "77"))
    );
}

#[test]
fn batch_log_default_honors_runtime_root_override_and_glob() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    // An x-slurm.runtime_root override relocates the default batch log too.
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.runtime_root = Some("/shared/rt".into());
    assert_eq!(
        batch_log_path_for(&plan, tmpdir.path(), "77"),
        PathBuf::from("/shared/rt/logs/hpc-compose-77.out")
    );
}

#[test]
fn terminal_state_classification_keeps_requeue_states_active() {
    for state in [
        "REQUEUED",
        "REQUEUE_FED",
        "REQUEUE_HOLD",
        "RESV_DEL_HOLD",
        "SPECIAL_EXIT",
        "STOPPED",
        "UPDATE_DB",
        "POWER_UP_NODE",
    ] {
        assert!(
            !is_terminal_state(state),
            "{state} should stay non-terminal"
        );
    }

    for state in ["COMPLETED", "FAILED", "PREEMPTED", "TIMEOUT"] {
        assert!(is_terminal_state(state), "{state} should stay terminal");
    }
}

#[test]
fn tail_and_follow_helpers_cover_missing_and_growth() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("service.log");
    fs::write(&log, "one\ntwo\nthree\n").expect("log");
    assert_eq!(tail_lines(&log, 2).expect("tail"), vec!["two", "three"]);
    assert!(
        tail_lines(&tmpdir.path().join("missing.log"), 10)
            .expect("missing")
            .is_empty()
    );

    let mut cursor = LogCursor {
        service_name: "svc".into(),
        path: log.clone(),
        offset: 0,
        pending: Vec::new(),
    };
    let lines = read_new_lines(&mut cursor).expect("initial");
    assert_eq!(lines, vec!["one", "two", "three"]);

    fs::write(&log, "one\ntwo\nthree\nfour").expect("append partial");
    let lines = read_new_lines(&mut cursor).expect("partial");
    assert!(lines.is_empty());
    fs::write(&log, "one\ntwo\nthree\nfour\n").expect("append newline");
    let lines = read_new_lines(&mut cursor).expect("newline");
    assert_eq!(lines, vec!["four"]);
}

#[test]
fn parse_sstat_output_keeps_only_numbered_steps_and_maps_gpu_fields() {
    // sstat reports live step usage only (no AllocTRES); GPU utilization/memory
    // come from TRESUsageInAve, and allocation-derived gpu_count is left unset.
    let steps = parse_sstat_output(
        "12345",
        "\
JobID|NTasks|AveCPU|AveRSS|MaxRSS|TRESUsageInAve
12345.batch|1|00:00:01|10M|10M|cpu=00:00:01
12345.0|1|00:00:03|128M|256M|cpu=00:00:03,gres/gpuutil=77,gres/gpumem=4096M
12345.extern|1|00:00:01|1M|1M|cpu=00:00:01
12345.1|2|00:00:05|64M|128M|cpu=00:00:05
",
    )
    .expect("steps");

    assert_eq!(steps.len(), 2);
    assert_eq!(steps[0].step_id, "12345.0");
    assert_eq!(steps[0].gpu_count, None);
    assert_eq!(steps[0].gpu_util.as_deref(), Some("77"));
    assert_eq!(steps[0].gpu_mem.as_deref(), Some("4096M"));
    assert_eq!(steps[1].step_id, "12345.1");
    assert_eq!(steps[1].gpu_util, None);
}

#[test]
fn parse_sstat_output_rejects_malformed_rows_and_tres_entries() {
    let err = parse_sstat_output("12345", "12345.0|1|00:00:01").expect_err("bad row");
    assert!(err.to_string().contains("malformed sstat output"));

    let err = parse_sstat_output("12345", "12345.0|1|00:00:01|128M|256M|cpu=00:00:01,broken")
        .expect_err("bad tres");
    assert!(err.to_string().contains("failed to parse TRESUsageInAve"));
}

#[test]
fn load_sampler_snapshot_reads_latest_groups() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let metrics_dir = tmpdir.path().join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
            metrics_dir.join("meta.json"),
            r#"{
  "sampler_pid": 123,
  "interval_seconds": 5,
  "collectors": [
    {"name":"gpu","enabled":true,"available":true,"note":null,"last_sampled_at":"2026-04-05T10:00:10Z"},
    {"name":"slurm","enabled":true,"available":true,"note":null,"last_sampled_at":"2026-04-05T10:00:10Z"}
  ]
}"#,
        )
        .expect("meta");
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-05T10:00:00Z\",\"index\":\"0\",\"uuid\":\"GPU-old\",\"name\":\"Old\",\"utilization_gpu\":\"11\",\"utilization_memory\":\"22\",\"memory_used_mib\":\"10\",\"memory_total_mib\":\"20\",\"temperature_c\":\"30\",\"power_draw_w\":\"40\",\"power_limit_w\":\"50\"}\n",
                "{\"sampled_at\":\"2026-04-05T10:00:10Z\",\"index\":\"0\",\"uuid\":\"GPU-new\",\"name\":\"New\",\"utilization_gpu\":\"91\",\"utilization_memory\":\"77\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"8192\",\"temperature_c\":\"55\",\"power_draw_w\":\"220\",\"power_limit_w\":\"300\"}\n"
            ),
        )
        .expect("gpu");
    fs::write(
            metrics_dir.join("gpu_processes.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-05T10:00:00Z\",\"gpu_uuid\":\"GPU-old\",\"pid\":\"1\",\"process_name\":\"old\",\"used_memory_mib\":\"10\"}\n",
                "{\"sampled_at\":\"2026-04-05T10:00:10Z\",\"gpu_uuid\":\"GPU-new\",\"pid\":\"4242\",\"process_name\":\"python\",\"used_memory_mib\":\"2048\"}\n"
            ),
        )
        .expect("gpu proc");
    fs::write(
            metrics_dir.join("slurm.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-05T10:00:00Z\",\"step_id\":\"12345.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:01\",\"ave_rss\":\"10M\",\"max_rss\":\"10M\",\"alloc_tres\":\"cpu=1\",\"tres_usage_in_ave\":\"cpu=00:00:01\"}\n",
                "{\"sampled_at\":\"2026-04-05T10:00:10Z\",\"step_id\":\"12345.1\",\"ntasks\":\"2\",\"ave_cpu\":\"00:00:11\",\"ave_rss\":\"512M\",\"max_rss\":\"1G\",\"alloc_tres\":\"cpu=2,gres/gpu=1\",\"tres_usage_in_ave\":\"cpu=00:00:11,gres/gpuutil=91,gres/gpumem=4096M\"}\n"
            ),
        )
        .expect("slurm");

    let outcome = load_sampler_snapshot(&metrics_dir, None);
    assert!(outcome.notes.is_empty());
    let sampler = outcome.sampler.expect("sampler");
    assert_eq!(sampler.interval_seconds, 5);
    let gpu = sampler.gpu.expect("gpu");
    assert_eq!(gpu.sampled_at, "2026-04-05T10:00:10Z");
    assert_eq!(gpu.gpus.len(), 1);
    assert_eq!(gpu.gpus[0].uuid.as_deref(), Some("GPU-new"));
    assert_eq!(gpu.processes[0].pid.as_deref(), Some("4242"));
    let slurm = sampler.slurm.expect("slurm");
    assert_eq!(slurm.sampled_at, "2026-04-05T10:00:10Z");
    assert_eq!(slurm.steps.len(), 1);
    assert_eq!(slurm.steps[0].step_id, "12345.1");
    assert_eq!(slurm.steps[0].gpu_util.as_deref(), Some("91"));
}

#[test]
fn load_sampler_snapshot_parses_cpu_nodes_and_summary() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let metrics_dir = tmpdir.path().join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        metrics_dir.join("meta.json"),
        r#"{
  "interval_seconds": 5,
  "collectors": [
    {"name":"gpu","enabled":false,"available":false,"note":null,"last_sampled_at":null},
    {"name":"slurm","enabled":false,"available":false,"note":null,"last_sampled_at":null},
    {"name":"cpu","enabled":true,"available":true,"note":null,"last_sampled_at":"2026-04-05T10:00:10Z"}
  ]
}"#,
    )
    .expect("meta");
    // Two sample groups; only the latest (10:00:10) group is surfaced. The
    // latest group spans three nodes: two with a computed util, one with a
    // null util (its first sample) and a partial row missing loadavg_1m.
    fs::write(
        metrics_dir.join("cpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2026-04-05T10:00:00Z\",\"node\":\"nodeA\",\"cpu_util_pct\":null,\"core_count\":64,\"loadavg_1m\":10.0}\n",
            "{\"sampled_at\":\"2026-04-05T10:00:10Z\",\"node\":\"nodeA\",\"cpu_util_pct\":40.0,\"core_count\":64,\"loadavg_1m\":12.5}\n",
            "{\"sampled_at\":\"2026-04-05T10:00:10Z\",\"node\":\"nodeB\",\"cpu_util_pct\":60.0,\"core_count\":32}\n",
            "{\"sampled_at\":\"2026-04-05T10:00:10Z\",\"node\":\"nodeC\",\"cpu_util_pct\":null,\"core_count\":16,\"loadavg_1m\":1.0}\n"
        ),
    )
    .expect("cpu");

    let outcome = load_sampler_snapshot(&metrics_dir, None);
    assert!(outcome.notes.is_empty());
    let sampler = outcome.sampler.expect("sampler");
    let cpu = sampler.cpu.expect("cpu");
    assert_eq!(cpu.sampled_at, "2026-04-05T10:00:10Z");
    assert_eq!(cpu.nodes.len(), 3);
    assert_eq!(cpu.nodes[0].node.as_deref(), Some("nodeA"));
    assert_eq!(cpu.nodes[0].cpu_util_pct, Some(40.0));
    assert_eq!(cpu.nodes[0].loadavg_1m, Some(12.5));
    // Partial row: loadavg_1m absent -> None.
    assert_eq!(cpu.nodes[1].node.as_deref(), Some("nodeB"));
    assert_eq!(cpu.nodes[1].loadavg_1m, None);
    // Null util row is retained but excluded from the util rollup.
    assert_eq!(cpu.nodes[2].cpu_util_pct, None);
    assert_eq!(cpu.summary.node_count, 3);
    assert_eq!(cpu.summary.mean_util_pct, Some(50.0));
    assert_eq!(cpu.summary.max_util_pct, Some(60.0));
    assert_eq!(cpu.summary.total_core_count, Some(112));
}

#[test]
fn load_sampler_snapshot_cpu_missing_file_and_malformed_row() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // Enabled collector but no cpu.jsonl -> cpu is None with no note.
    let no_file_dir = tmpdir.path().join("no-cpu-file");
    fs::create_dir_all(&no_file_dir).expect("dir");
    fs::write(
        no_file_dir.join("meta.json"),
        r#"{
  "interval_seconds": 5,
  "collectors": [
    {"name":"cpu","enabled":true,"available":true,"note":null,"last_sampled_at":null}
  ]
}"#,
    )
    .expect("meta");
    let outcome = load_sampler_snapshot(&no_file_dir, None);
    let sampler = outcome.sampler.expect("sampler");
    assert!(sampler.cpu.is_none());
    assert!(outcome.notes.is_empty());

    // Malformed cpu row -> parse note, cpu None.
    let broken_dir = tmpdir.path().join("broken-cpu");
    fs::create_dir_all(&broken_dir).expect("dir");
    fs::write(
        broken_dir.join("meta.json"),
        r#"{
  "interval_seconds": 5,
  "collectors": [
    {"name":"cpu","enabled":true,"available":true,"note":null,"last_sampled_at":null}
  ]
}"#,
    )
    .expect("meta");
    fs::write(broken_dir.join("cpu.jsonl"), "{not-json}\n").expect("cpu");
    let outcome = load_sampler_snapshot(&broken_dir, None);
    assert!(
        outcome
            .notes
            .iter()
            .any(|note| note.contains("failed to parse CPU sampler data"))
    );
    assert!(outcome.sampler.expect("sampler").cpu.is_none());
}

#[test]
fn sampler_and_parser_error_paths_cover_remaining_functions() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let malformed_meta_dir = tmpdir.path().join("malformed-meta");
    fs::create_dir_all(&malformed_meta_dir).expect("dir");
    fs::write(malformed_meta_dir.join("meta.json"), "{not-json}\n").expect("meta");
    let outcome = load_sampler_snapshot(&malformed_meta_dir, None);
    assert!(outcome.sampler.is_none());
    assert!(
        outcome
            .notes
            .iter()
            .any(|note| note.contains("failed to parse metrics sampler metadata"))
    );

    let disabled_dir = tmpdir.path().join("disabled");
    fs::create_dir_all(&disabled_dir).expect("dir");
    fs::write(
        disabled_dir.join("meta.json"),
        r#"{
  "interval_seconds": 5,
  "collectors": [
    {"name":"gpu","enabled":false,"available":false,"note":"disabled","last_sampled_at":null},
    {"name":"slurm","enabled":false,"available":false,"note":null,"last_sampled_at":null}
  ]
}"#,
    )
    .expect("meta");
    let outcome = load_sampler_snapshot(&disabled_dir, None);
    let sampler = outcome.sampler.expect("sampler");
    assert!(sampler.gpu.is_none());
    assert!(sampler.slurm.is_none());
    assert!(outcome.notes.is_empty());

    let broken_collectors_dir = tmpdir.path().join("broken-collectors");
    fs::create_dir_all(&broken_collectors_dir).expect("dir");
    fs::write(
            broken_collectors_dir.join("meta.json"),
            r#"{
  "interval_seconds": 5,
  "collectors": [
    {"name":"gpu","enabled":true,"available":true,"note":null,"last_sampled_at":"2026-04-05T10:00:00Z"},
    {"name":"slurm","enabled":true,"available":true,"note":null,"last_sampled_at":"2026-04-05T10:00:00Z"}
  ]
}"#,
        )
        .expect("meta");
    fs::write(broken_collectors_dir.join("gpu.jsonl"), "{not-json}\n").expect("gpu");
    fs::write(
            broken_collectors_dir.join("slurm.jsonl"),
            "{\"sampled_at\":\"2026-04-05T10:00:00Z\",\"step_id\":null,\"ntasks\":\"1\",\"ave_cpu\":\"\",\"ave_rss\":\"\",\"max_rss\":\"\",\"alloc_tres\":\"cpu=1,broken\",\"tres_usage_in_ave\":\"cpu=00:00:01\"}\n",
        )
        .expect("slurm");
    let outcome = load_sampler_snapshot(&broken_collectors_dir, None);
    assert!(
        outcome
            .notes
            .iter()
            .any(|note| note.contains("failed to parse GPU sampler data"))
    );
    assert!(
        outcome
            .notes
            .iter()
            .any(|note| note.contains("failed to parse Slurm sampler data"))
    );

    let err = step_from_slurm_sample_row(SlurmSampleRow {
        sampled_at: "2026-04-05T10:00:00Z".into(),
        step_id: None,
        ntasks: Some("1".into()),
        ave_cpu: Some("".into()),
        ave_rss: Some("".into()),
        max_rss: Some("".into()),
        alloc_tres: Some("cpu=1".into()),
        tres_usage_in_ave: Some("cpu=00:00:01".into()),
    })
    .expect_err("missing step id");
    assert!(err.to_string().contains("missing required field 'step_id'"));

    let err = step_from_slurm_sample_row(SlurmSampleRow {
        sampled_at: "2026-04-05T10:00:00Z".into(),
        step_id: Some("12345.0".into()),
        ntasks: Some("1".into()),
        ave_cpu: Some("".into()),
        ave_rss: Some("".into()),
        max_rss: Some("".into()),
        alloc_tres: Some("cpu=1,broken".into()),
        tres_usage_in_ave: Some("cpu=00:00:01".into()),
    })
    .expect_err("bad alloc tres");
    assert!(err.to_string().contains("failed to parse AllocTRES"));

    let sstat = tmpdir.path().join("sstat-fail");
    write_script(
        &sstat,
        "#!/bin/bash\nset -euo pipefail\necho nope >&2\nexit 1\n",
    );
    let err = probe_step_stats("12345", sstat.to_str().expect("path")).expect_err("sstat");
    assert!(err.to_string().contains("sstat failed for job 12345: nope"));
}

#[test]
fn build_stats_snapshot_falls_back_when_sampler_data_is_malformed() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let plan = runtime_plan(tmpdir.path());
    let record = persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    let metrics_dir = metrics_dir_for_record(&record);
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
            metrics_dir.join("meta.json"),
            r#"{
  "sampler_pid": 123,
  "interval_seconds": 5,
  "collectors": [
    {"name":"gpu","enabled":false,"available":false,"note":null,"last_sampled_at":null},
    {"name":"slurm","enabled":true,"available":true,"note":null,"last_sampled_at":"2026-04-05T10:00:10Z"}
  ]
}"#,
        )
        .expect("meta");
    fs::write(metrics_dir.join("slurm.jsonl"), "{not-json}\n").expect("bad slurm");

    let squeue = tmpdir.path().join("squeue");
    let sacct = tmpdir.path().join("sacct");
    let sstat = tmpdir.path().join("sstat");
    write_script(&squeue, "#!/bin/bash\necho RUNNING\n");
    write_script(&sacct, "#!/bin/bash\nexit 0\n");
    write_script(
        &sstat,
        "#!/bin/bash\ncat <<'EOF'\n12345.0|1|00:00:03|128M|256M|cpu=00:00:03\nEOF\n",
    );

    let snapshot = build_stats_snapshot(
        &compose,
        None,
        &StatsOptions {
            scheduler: SchedulerOptions {
                squeue_bin: squeue.display().to_string(),
                sacct_bin: sacct.display().to_string(),
            },
            sstat_bin: sstat.display().to_string(),
            accounting: false,
            summary: false,
            by_phase: false,
            window: None,
        },
    )
    .expect("snapshot");

    assert_eq!(snapshot.source, "sstat");
    assert_eq!(snapshot.steps.len(), 1);
    assert!(
        snapshot
            .notes
            .iter()
            .any(|note| note.contains("failed to parse Slurm sampler data"))
    );
}

#[test]
fn build_stats_snapshot_uses_tracked_sampler_for_explicit_job_id() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let plan = runtime_plan(tmpdir.path());
    let record = persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    let metrics_dir = metrics_dir_for_record(&record);
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
            metrics_dir.join("meta.json"),
            r#"{
  "sampler_pid": 123,
  "interval_seconds": 5,
  "collectors": [
    {"name":"gpu","enabled":true,"available":true,"note":null,"last_sampled_at":"2026-04-05T10:00:10Z"},
    {"name":"slurm","enabled":true,"available":true,"note":null,"last_sampled_at":"2026-04-05T10:00:10Z"}
  ]
}"#,
        )
        .expect("meta");
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            "{\"sampled_at\":\"2026-04-05T10:00:10Z\",\"index\":\"0\",\"uuid\":\"GPU-new\",\"name\":\"New\",\"utilization_gpu\":\"91\",\"utilization_memory\":\"77\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"8192\",\"temperature_c\":\"55\",\"power_draw_w\":\"220\",\"power_limit_w\":\"300\"}\n",
        )
        .expect("gpu");
    fs::write(
            metrics_dir.join("gpu_processes.jsonl"),
            "{\"sampled_at\":\"2026-04-05T10:00:10Z\",\"gpu_uuid\":\"GPU-new\",\"pid\":\"4242\",\"process_name\":\"python\",\"used_memory_mib\":\"2048\"}\n",
        )
        .expect("gpu proc");
    fs::write(
            metrics_dir.join("slurm.jsonl"),
            "{\"sampled_at\":\"2026-04-05T10:00:10Z\",\"step_id\":\"12345.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:11\",\"ave_rss\":\"512M\",\"max_rss\":\"1G\",\"alloc_tres\":\"cpu=1,mem=4G,gres/gpu=1\",\"tres_usage_in_ave\":\"cpu=00:00:11,gres/gpuutil=91,gres/gpumem=4096M\"}\n",
        )
        .expect("slurm");

    let squeue = tmpdir.path().join("squeue");
    let sacct = tmpdir.path().join("sacct");
    let sstat = tmpdir.path().join("sstat");
    write_script(&squeue, "#!/bin/bash\necho RUNNING\n");
    write_script(&sacct, "#!/bin/bash\nexit 0\n");
    write_script(
        &sstat,
        "#!/bin/bash\necho sstat should not run >&2\nexit 1\n",
    );

    let snapshot = build_stats_snapshot(
        &compose,
        Some("12345"),
        &StatsOptions {
            scheduler: SchedulerOptions {
                squeue_bin: squeue.display().to_string(),
                sacct_bin: sacct.display().to_string(),
            },
            sstat_bin: sstat.display().to_string(),
            accounting: false,
            summary: false,
            by_phase: false,
            window: None,
        },
    )
    .expect("snapshot");

    assert_eq!(snapshot.source, "sampler");
    assert_eq!(
        snapshot.record.as_ref().map(|item| item.job_id.as_str()),
        Some("12345")
    );
    assert_eq!(snapshot.metrics_dir.as_ref(), Some(&metrics_dir));
    assert_eq!(
        snapshot
            .sampler
            .as_ref()
            .and_then(|item| item.gpu.as_ref())
            .and_then(|gpu| gpu.processes.first())
            .and_then(|process| process.pid.as_deref()),
        Some("4242")
    );
    assert_eq!(snapshot.steps.len(), 1);
    assert_eq!(snapshot.steps[0].gpu_util.as_deref(), Some("91"));
}

#[test]
fn export_artifacts_copies_payloads_into_resolved_directory() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        r#"
slurm:
  artifacts:
    export_dir: ./results/${SLURM_JOB_ID}
    paths:
      - /hpc-compose/job/metrics/**
services:
  app:
    image: redis:7
"#,
    )
    .expect("compose");
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.artifacts = Some(crate::spec::ArtifactsConfig {
        collect: crate::spec::ArtifactCollectPolicy::Always,
        export_dir: Some("./results/${SLURM_JOB_ID}".into()),
        paths: vec!["/hpc-compose/job/metrics/**".into()],
        bundles: BTreeMap::new(),
        ..Default::default()
    });
    let record = persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(payload_dir.join("metrics")).expect("metrics dir");
    fs::write(payload_dir.join("metrics/meta.json"), "{\"ok\":true}\n").expect("meta");
    fs::write(
        artifact_manifest_path_for_record(&record),
        serde_json::to_vec_pretty(&ArtifactManifest {
            schema_version: 2,
            job_id: "12345".into(),
            collect_policy: "always".into(),
            collected_at: "2026-04-05T10:00:00Z".into(),
            job_outcome: "success".into(),
            attempt: None,
            is_resume: None,
            resume_dir: None,
            declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
            matched_source_paths: vec!["/hpc-compose/job/metrics/meta.json".into()],
            copied_relative_paths: vec!["metrics/meta.json".into()],
            warnings: vec!["pattern '/hpc-compose/job/unused/*' did not match any paths".into()],
            bundles: BTreeMap::from([(
                "default".into(),
                ArtifactBundleManifest {
                    declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
                    matched_source_paths: vec!["/hpc-compose/job/metrics/meta.json".into()],
                    copied_relative_paths: vec!["metrics/meta.json".into()],
                    warnings: vec![
                        "pattern '/hpc-compose/job/unused/*' did not match any paths".into(),
                    ],
                },
            )]),
            file_digests: BTreeMap::new(),
        })
        .expect("manifest"),
    )
    .expect("write manifest");

    let report =
        export_artifacts(&compose, None, &ArtifactExportOptions::default()).expect("export");
    assert_eq!(report.record.job_id, "12345");
    assert_eq!(report.export_dir, tmpdir.path().join("results/12345"));
    assert_eq!(report.exported_paths.len(), 1);
    assert_eq!(
        fs::read_to_string(report.export_dir.join("metrics/meta.json")).expect("exported"),
        "{\"ok\":true}\n"
    );
    assert!(
        report
            .warnings
            .iter()
            .any(|warning| warning.contains("did not match any paths"))
    );
}

#[test]
fn export_artifacts_uses_tracked_export_dir_without_reparsing_compose() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        r#"
slurm:
  artifacts:
    export_dir: ./results/${SLURM_JOB_ID}
    paths:
      - /hpc-compose/job/metrics/**
services:
  app:
    image: redis:7
"#,
    )
    .expect("compose");
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.artifacts = Some(crate::spec::ArtifactsConfig {
        collect: crate::spec::ArtifactCollectPolicy::Always,
        export_dir: Some("./results/${SLURM_JOB_ID}".into()),
        paths: vec!["/hpc-compose/job/metrics/**".into()],
        bundles: BTreeMap::new(),
        ..Default::default()
    });
    let record = persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(payload_dir.join("metrics")).expect("metrics dir");
    fs::write(payload_dir.join("metrics/meta.json"), "{\"ok\":true}\n").expect("meta");
    fs::write(
        artifact_manifest_path_for_record(&record),
        serde_json::to_vec_pretty(&ArtifactManifest {
            schema_version: 2,
            job_id: "12345".into(),
            collect_policy: "always".into(),
            collected_at: "2026-04-05T10:00:00Z".into(),
            job_outcome: "success".into(),
            attempt: None,
            is_resume: None,
            resume_dir: None,
            declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
            matched_source_paths: vec!["/hpc-compose/job/metrics/meta.json".into()],
            copied_relative_paths: vec!["metrics/meta.json".into()],
            warnings: Vec::new(),
            bundles: BTreeMap::from([(
                "default".into(),
                ArtifactBundleManifest {
                    declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
                    matched_source_paths: vec!["/hpc-compose/job/metrics/meta.json".into()],
                    copied_relative_paths: vec!["metrics/meta.json".into()],
                    warnings: Vec::new(),
                },
            )]),
            file_digests: BTreeMap::new(),
        })
        .expect("manifest"),
    )
    .expect("write manifest");

    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("mutate compose");

    let report =
        export_artifacts(&compose, None, &ArtifactExportOptions::default()).expect("export");
    assert_eq!(report.export_dir, tmpdir.path().join("results/12345"));
    assert_eq!(
        fs::read_to_string(report.export_dir.join("metrics/meta.json")).expect("exported"),
        "{\"ok\":true}\n"
    );
}

#[cfg(unix)]
#[test]
fn export_artifacts_preserves_symlinks() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        r#"
slurm:
  artifacts:
    export_dir: ./results/${SLURM_JOB_ID}
    paths:
      - /hpc-compose/job/checkpoints/**
services:
  app:
    image: redis:7
"#,
    )
    .expect("compose");
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.artifacts = Some(crate::spec::ArtifactsConfig {
        collect: crate::spec::ArtifactCollectPolicy::Always,
        export_dir: Some("./results/${SLURM_JOB_ID}".into()),
        paths: vec!["/hpc-compose/job/checkpoints/**".into()],
        bundles: BTreeMap::new(),
        ..Default::default()
    });
    let record = persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(payload_dir.join("checkpoints")).expect("checkpoints dir");
    fs::write(payload_dir.join("checkpoints/step-1.bin"), "weights").expect("weights");
    std::os::unix::fs::symlink("step-1.bin", payload_dir.join("checkpoints/latest"))
        .expect("symlink");
    fs::write(
        artifact_manifest_path_for_record(&record),
        serde_json::to_vec_pretty(&ArtifactManifest {
            schema_version: 2,
            job_id: "12345".into(),
            collect_policy: "always".into(),
            collected_at: "2026-04-05T10:00:00Z".into(),
            job_outcome: "success".into(),
            attempt: None,
            is_resume: None,
            resume_dir: None,
            declared_source_patterns: vec!["/hpc-compose/job/checkpoints/**".into()],
            matched_source_paths: vec![
                "/hpc-compose/job/checkpoints/step-1.bin".into(),
                "/hpc-compose/job/checkpoints/latest".into(),
            ],
            copied_relative_paths: vec!["checkpoints".into()],
            warnings: Vec::new(),
            bundles: BTreeMap::from([(
                "default".into(),
                ArtifactBundleManifest {
                    declared_source_patterns: vec!["/hpc-compose/job/checkpoints/**".into()],
                    matched_source_paths: vec![
                        "/hpc-compose/job/checkpoints/step-1.bin".into(),
                        "/hpc-compose/job/checkpoints/latest".into(),
                    ],
                    copied_relative_paths: vec!["checkpoints".into()],
                    warnings: Vec::new(),
                },
            )]),
            file_digests: BTreeMap::new(),
        })
        .expect("manifest"),
    )
    .expect("write manifest");

    let report =
        export_artifacts(&compose, None, &ArtifactExportOptions::default()).expect("export");
    let latest = report.export_dir.join("checkpoints/latest");
    let metadata = fs::symlink_metadata(&latest).expect("latest metadata");
    assert!(metadata.file_type().is_symlink());
    assert_eq!(
        fs::read_link(&latest).expect("read link"),
        PathBuf::from("step-1.bin")
    );
}

#[test]
fn export_artifacts_requires_manifest_and_configured_block() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
    let plan = runtime_plan(tmpdir.path());
    persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");

    let err = export_artifacts(&compose, None, &ArtifactExportOptions::default())
        .expect_err("missing config");
    assert!(err.to_string().contains("tracked submission metadata"));

    let mut plan_with_artifacts = runtime_plan(tmpdir.path());
    plan_with_artifacts.slurm.artifacts = Some(crate::spec::ArtifactsConfig {
        collect: crate::spec::ArtifactCollectPolicy::Always,
        export_dir: Some("./results".into()),
        paths: vec!["/hpc-compose/job/metrics/**".into()],
        bundles: BTreeMap::new(),
        ..Default::default()
    });
    fs::write(
        &compose,
        r#"
slurm:
  artifacts:
    export_dir: ./results
    paths:
      - /hpc-compose/job/metrics/**
services:
  app:
    image: redis:7
"#,
    )
    .expect("compose with artifacts");
    persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job-with-artifacts.sbatch"),
        &plan_with_artifacts,
        "67890",
    )
    .expect("record with artifacts");

    let err = export_artifacts(&compose, Some("67890"), &ArtifactExportOptions::default())
        .expect_err("missing manifest");
    assert!(
        err.to_string()
            .contains("tracked artifact manifest does not exist")
    );
}

#[test]
fn export_artifacts_reports_manifest_mismatch_and_missing_payloads() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        r#"
slurm:
  artifacts:
    export_dir: ./results/${SLURM_JOB_ID}
    paths:
      - /hpc-compose/job/metrics/**
services:
  app:
    image: redis:7
"#,
    )
    .expect("compose");
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.artifacts = Some(crate::spec::ArtifactsConfig {
        collect: crate::spec::ArtifactCollectPolicy::Always,
        export_dir: Some("./results/${SLURM_JOB_ID}".into()),
        paths: vec!["/hpc-compose/job/metrics/**".into()],
        bundles: BTreeMap::new(),
        ..Default::default()
    });
    let record = persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    fs::create_dir_all(artifacts_dir_for_record(&record)).expect("artifacts dir");

    fs::write(
        artifact_manifest_path_for_record(&record),
        serde_json::to_vec_pretty(&ArtifactManifest {
            schema_version: 2,
            job_id: "99999".into(),
            collect_policy: "always".into(),
            collected_at: "2026-04-05T10:00:00Z".into(),
            job_outcome: "success".into(),
            attempt: None,
            is_resume: None,
            resume_dir: None,
            declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
            matched_source_paths: vec!["/hpc-compose/job/metrics/missing.json".into()],
            copied_relative_paths: vec!["metrics/missing.json".into()],
            warnings: Vec::new(),
            bundles: BTreeMap::from([(
                "default".into(),
                ArtifactBundleManifest {
                    declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
                    matched_source_paths: vec!["/hpc-compose/job/metrics/missing.json".into()],
                    copied_relative_paths: vec!["metrics/missing.json".into()],
                    warnings: Vec::new(),
                },
            )]),
            file_digests: BTreeMap::new(),
        })
        .expect("manifest"),
    )
    .expect("write manifest");
    let err =
        export_artifacts(&compose, None, &ArtifactExportOptions::default()).expect_err("mismatch");
    assert!(
        err.to_string()
            .contains("artifact manifest job id 99999 does not match")
    );

    fs::write(
        artifact_manifest_path_for_record(&record),
        serde_json::to_vec_pretty(&ArtifactManifest {
            schema_version: 2,
            job_id: "12345".into(),
            collect_policy: "always".into(),
            collected_at: "2026-04-05T10:00:00Z".into(),
            job_outcome: "success".into(),
            attempt: None,
            is_resume: None,
            resume_dir: None,
            declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
            matched_source_paths: vec!["/hpc-compose/job/metrics/missing.json".into()],
            copied_relative_paths: vec!["metrics/missing.json".into()],
            warnings: Vec::new(),
            bundles: BTreeMap::from([(
                "default".into(),
                ArtifactBundleManifest {
                    declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
                    matched_source_paths: vec!["/hpc-compose/job/metrics/missing.json".into()],
                    copied_relative_paths: vec!["metrics/missing.json".into()],
                    warnings: Vec::new(),
                },
            )]),
            file_digests: BTreeMap::new(),
        })
        .expect("manifest"),
    )
    .expect("write manifest");
    let report =
        export_artifacts(&compose, None, &ArtifactExportOptions::default()).expect("export");
    assert!(report.exported_paths.is_empty());
    assert!(
        report
            .warnings
            .iter()
            .any(|warning| warning.contains("collected payload path"))
    );
}

#[test]
fn export_artifacts_supports_named_bundles_and_tarballs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        r#"
slurm:
  artifacts:
    export_dir: ./results/${SLURM_JOB_ID}
    paths:
      - /hpc-compose/job/metrics/**
    bundles:
      logs:
        paths:
          - /hpc-compose/job/logs/**
services:
  app:
    image: redis:7
"#,
    )
    .expect("compose");
    let mut plan = runtime_plan(tmpdir.path());
    plan.slurm.artifacts = Some(crate::spec::ArtifactsConfig {
        collect: crate::spec::ArtifactCollectPolicy::Always,
        export_dir: Some("./results/${SLURM_JOB_ID}".into()),
        paths: vec!["/hpc-compose/job/metrics/**".into()],
        bundles: BTreeMap::from([(
            "logs".into(),
            crate::spec::ArtifactBundleSpec {
                paths: vec!["/hpc-compose/job/logs/**".into()],
            },
        )]),
        ..Default::default()
    });
    let record = persist_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(payload_dir.join("metrics")).expect("metrics dir");
    fs::create_dir_all(payload_dir.join("logs")).expect("logs dir");
    fs::write(payload_dir.join("metrics/meta.json"), "{\"ok\":true}\n").expect("meta");
    fs::write(payload_dir.join("logs/app.log"), "ready\n").expect("log");
    fs::write(
        artifact_manifest_path_for_record(&record),
        serde_json::to_vec_pretty(&ArtifactManifest {
            schema_version: 2,
            job_id: "12345".into(),
            collect_policy: "always".into(),
            collected_at: "2026-04-05T10:00:00Z".into(),
            job_outcome: "success".into(),
            attempt: None,
            is_resume: None,
            resume_dir: None,
            declared_source_patterns: vec![
                "/hpc-compose/job/logs/**".into(),
                "/hpc-compose/job/metrics/**".into(),
            ],
            matched_source_paths: vec![
                "/hpc-compose/job/logs/app.log".into(),
                "/hpc-compose/job/metrics/meta.json".into(),
            ],
            copied_relative_paths: vec!["logs/app.log".into(), "metrics/meta.json".into()],
            warnings: Vec::new(),
            bundles: BTreeMap::from([
                (
                    "default".into(),
                    ArtifactBundleManifest {
                        declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
                        matched_source_paths: vec!["/hpc-compose/job/metrics/meta.json".into()],
                        copied_relative_paths: vec!["metrics/meta.json".into()],
                        warnings: Vec::new(),
                    },
                ),
                (
                    "logs".into(),
                    ArtifactBundleManifest {
                        declared_source_patterns: vec!["/hpc-compose/job/logs/**".into()],
                        matched_source_paths: vec!["/hpc-compose/job/logs/app.log".into()],
                        copied_relative_paths: vec!["logs/app.log".into()],
                        warnings: Vec::new(),
                    },
                ),
            ]),
            file_digests: BTreeMap::new(),
        })
        .expect("manifest"),
    )
    .expect("write manifest");

    let report = export_artifacts(
        &compose,
        None,
        &ArtifactExportOptions {
            selected_bundles: vec!["logs".into()],
            tarball: true,
        },
    )
    .expect("export");
    assert_eq!(report.selected_bundles, vec!["logs".to_string()]);
    assert!(report.export_dir.join("bundles/logs/logs/app.log").exists());
    assert!(!report.export_dir.join("metrics/meta.json").exists());
    assert_eq!(report.bundles.len(), 1);
    assert_eq!(report.bundles[0].name, "logs");
    assert!(report.bundles[0].provenance_path.exists());
    assert!(report.tarball_paths[0].exists());
    assert!(
        report.bundles[0]
            .files
            .iter()
            .any(|entry| entry.relative_path == "logs/app.log" && entry.sha256.is_some())
    );
}

#[test]
fn copy_helpers_cover_files_directories_and_symlink_overwrites() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let source_file = tmpdir.path().join("source.txt");
    let dest_file = tmpdir.path().join("dest.txt");
    fs::write(&source_file, "new").expect("source");
    fs::write(&dest_file, "old").expect("dest");
    copy_path_recursive(&source_file, &dest_file).expect("copy file");
    assert_eq!(fs::read_to_string(&dest_file).expect("read"), "new");

    let source_dir = tmpdir.path().join("source-dir");
    let nested = source_dir.join("nested");
    fs::create_dir_all(&nested).expect("dir");
    fs::write(nested.join("data.txt"), "payload").expect("payload");
    let dest_dir = tmpdir.path().join("dest-dir");
    copy_path_recursive(&source_dir, &dest_dir).expect("copy dir");
    assert_eq!(
        fs::read_to_string(dest_dir.join("nested/data.txt")).expect("read"),
        "payload"
    );

    let removable_file = tmpdir.path().join("remove-file");
    fs::write(&removable_file, "x").expect("file");
    remove_existing_destination(&removable_file).expect("remove file");
    assert!(!removable_file.exists());

    let removable_dir = tmpdir.path().join("remove-dir");
    fs::create_dir_all(&removable_dir).expect("dir");
    remove_existing_destination(&removable_dir).expect("remove dir");
    assert!(!removable_dir.exists());

    #[cfg(unix)]
    {
        let symlink_source = tmpdir.path().join("symlink-source");
        fs::write(&symlink_source, "target").expect("target");
        let source_link = tmpdir.path().join("source-link");
        std::os::unix::fs::symlink(&symlink_source, &source_link).expect("source link");

        let dest_link = tmpdir.path().join("dest-link");
        fs::write(&dest_link, "occupied").expect("occupied");
        copy_path_recursive(&source_link, &dest_link).expect("copy symlink");
        assert!(
            fs::symlink_metadata(&dest_link)
                .expect("meta")
                .file_type()
                .is_symlink()
        );
    }
}

#[test]
fn stats_unavailable_reason_covers_pending_running_and_terminal_states() {
    let pending = stats_unavailable_reason(&SchedulerStatus {
        state: "PENDING".into(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    });
    assert!(pending.contains("not running yet"));

    let running = stats_unavailable_reason(&SchedulerStatus {
        state: "RUNNING".into(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    });
    assert!(running.contains("running job"));

    let completed = stats_unavailable_reason(&SchedulerStatus {
        state: "COMPLETED".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: false,
        detail: None,
    });
    assert!(completed.contains("no longer running"));
}

#[test]
fn scan_job_records_returns_all_tracked_jobs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_path = tmpdir.path().join("compose.yaml");
    fs::write(&compose_path, "").expect("write");
    let plan = runtime_plan(tmpdir.path());

    let record1 = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("s1"),
        &plan,
        "111",
    )
    .expect("record");
    write_submission_record(&record1).expect("write");

    let record2 = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("s2"),
        &plan,
        "222",
    )
    .expect("record");
    write_submission_record(&record2).expect("write");

    let records = scan_job_records(&compose_path).expect("scan");
    assert_eq!(records.len(), 2);
    let ids: Vec<&str> = records.iter().map(|r| r.job_id.as_str()).collect();
    assert!(ids.contains(&"111"));
    assert!(ids.contains(&"222"));
}

#[test]
fn write_submission_record_uses_owner_only_permissions() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_path = tmpdir.path().join("compose.yaml");
    fs::write(&compose_path, "").expect("write");
    let plan = runtime_plan(tmpdir.path());

    let record = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "111",
    )
    .expect("record");
    write_submission_record(&record).expect("write");

    let record_path = jobs_dir_for(&compose_path).join("111.json");
    let latest_path = latest_record_path_for(&compose_path);
    for path in [record_path, latest_path] {
        let mode = fs::metadata(&path).expect("metadata").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "{} should be owner-only", path.display());
    }
}

#[test]
fn clean_all_except_latest_preserves_latest() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_path = tmpdir.path().join("compose.yaml");
    fs::write(&compose_path, "").expect("write");
    let plan = runtime_plan(tmpdir.path());

    let record1 = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("s1"),
        &plan,
        "100",
    )
    .expect("record");
    write_submission_record(&record1).expect("write");

    let record2 = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("s2"),
        &plan,
        "200",
    )
    .expect("record");
    write_submission_record(&record2).expect("write");

    // latest.json should point to record2 (the last written)
    let result = build_cleanup_report(&compose_path, CleanupMode::AllExceptLatest, false, false)
        .expect("plan clean");
    run_cleanup_report(&result).expect("run clean");
    assert_eq!(result.removed_job_ids, vec!["100"]);

    let remaining = scan_job_records(&compose_path).expect("scan");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].job_id, "200");
}

#[test]
fn clean_by_age_removes_old_jobs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_path = tmpdir.path().join("compose.yaml");
    fs::write(&compose_path, "").expect("write");
    let plan = runtime_plan(tmpdir.path());

    let mut record = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("s1"),
        &plan,
        "300",
    )
    .expect("record");
    // Set submitted_at to 10 days ago
    record.submitted_at = unix_timestamp_now().saturating_sub(10 * 86400);
    write_submission_record(&record).expect("write");

    let recent = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("s2"),
        &plan,
        "400",
    )
    .expect("record");
    write_submission_record(&recent).expect("write");

    let result = build_cleanup_report(
        &compose_path,
        CleanupMode::Age { age_days: 7 },
        false,
        false,
    )
    .expect("plan clean");
    run_cleanup_report(&result).expect("run clean");
    assert_eq!(result.removed_job_ids, vec!["300"]);

    let remaining = scan_job_records(&compose_path).expect("scan");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].job_id, "400");
}

#[test]
fn clean_removes_job_log_directories() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_path = tmpdir.path().join("compose.yaml");
    fs::write(&compose_path, "").expect("write");
    let plan = runtime_plan(tmpdir.path());

    let record = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("s1"),
        &plan,
        "500",
    )
    .expect("record");
    write_submission_record(&record).expect("write");

    // Create the job log directory
    let job_dir = metadata_root_for(&compose_path).join("500");
    fs::create_dir_all(job_dir.join("logs")).expect("mkdir");
    fs::write(job_dir.join("logs/test.log"), "log content").expect("write log");
    assert!(job_dir.exists());

    let result = build_cleanup_report(&compose_path, CleanupMode::AllExceptLatest, false, false)
        .expect("plan clean");
    run_cleanup_report(&result).expect("run clean");
    // 500 is latest, so it should NOT be removed
    assert!(result.removed_job_ids.is_empty());

    // Add another record to make 500 non-latest
    let record2 = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("s2"),
        &plan,
        "600",
    )
    .expect("record");
    write_submission_record(&record2).expect("write");

    let result = build_cleanup_report(&compose_path, CleanupMode::AllExceptLatest, false, false)
        .expect("plan clean");
    run_cleanup_report(&result).expect("run clean");
    assert_eq!(result.removed_job_ids, vec!["500"]);
    assert!(!job_dir.exists());
}

#[test]
fn scan_job_inventory_recovers_latest_when_pointer_is_missing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let project_dir = tmpdir.path().join("project");
    fs::create_dir_all(&project_dir).expect("project dir");
    let compose_path = project_dir.join("compose.yaml");
    fs::write(&compose_path, "").expect("write");
    let plan = runtime_plan(&project_dir);

    let mut older = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("older.sbatch"),
        &plan,
        "100",
    )
    .expect("older");
    older.submitted_at = 10;
    write_submission_record(&older).expect("write older");

    let mut newer = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("newer.sbatch"),
        &plan,
        "200",
    )
    .expect("newer");
    newer.submitted_at = 20;
    write_submission_record(&newer).expect("write newer");

    fs::remove_file(latest_record_path_for(&compose_path)).expect("remove latest");

    let scan = scan_job_inventory(tmpdir.path(), false).expect("scan inventory");
    assert_eq!(scan.jobs.len(), 2);
    let newer_entry = scan
        .jobs
        .iter()
        .find(|entry| entry.job_id == "200")
        .expect("newer entry");
    let older_entry = scan
        .jobs
        .iter()
        .find(|entry| entry.job_id == "100")
        .expect("older entry");
    assert!(newer_entry.is_latest);
    assert!(!older_entry.is_latest);
}

#[test]
fn scan_job_inventory_descends_into_hidden_work_dirs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let project_dir = tmpdir.path().join(".tmp/devcluster-e2e/specs");
    fs::create_dir_all(&project_dir).expect("project dir");
    let compose_path = project_dir.join("hello.yaml");
    fs::write(&compose_path, "").expect("write compose");
    let plan = runtime_plan(&project_dir);

    let mut record = build_submission_record(
        &compose_path,
        &project_dir,
        &project_dir.join("hello.sbatch"),
        &plan,
        "300",
    )
    .expect("record");
    record.submitted_at = 30;
    write_submission_record(&record).expect("write record");

    let scan = scan_job_inventory(tmpdir.path(), false).expect("scan inventory");
    assert!(
        scan.jobs.iter().any(|entry| entry.job_id == "300"),
        "inventory scan must find metadata under hidden work dirs like .tmp"
    );
}

#[test]
fn scan_job_inventory_ignores_stale_latest_pointer() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let project_dir = tmpdir.path().join("project");
    fs::create_dir_all(&project_dir).expect("project dir");
    let compose_path = project_dir.join("compose.yaml");
    fs::write(&compose_path, "").expect("write");
    let plan = runtime_plan(&project_dir);

    let mut older = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("older.sbatch"),
        &plan,
        "100",
    )
    .expect("older");
    older.submitted_at = 10;
    write_submission_record(&older).expect("write older");

    let mut newer = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("newer.sbatch"),
        &plan,
        "200",
    )
    .expect("newer");
    newer.submitted_at = 20;
    write_submission_record(&newer).expect("write newer");

    write_json(&latest_record_path_for(&compose_path), &older).expect("stale latest");

    let scan = scan_job_inventory(tmpdir.path(), false).expect("scan inventory");
    assert_eq!(scan.jobs.len(), 2);
    let newer_entry = scan
        .jobs
        .iter()
        .find(|entry| entry.job_id == "200")
        .expect("newer entry");
    let older_entry = scan
        .jobs
        .iter()
        .find(|entry| entry.job_id == "100")
        .expect("older entry");
    assert!(newer_entry.is_latest);
    assert!(!older_entry.is_latest);
}

#[test]
fn cleanup_report_dedupes_paths_and_repairs_latest_pointer() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_path = tmpdir.path().join("compose.yaml");
    fs::write(&compose_path, "").expect("write");
    let plan = runtime_plan(tmpdir.path());
    let now = unix_timestamp_now();

    let mut old_record = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("old.sbatch"),
        &plan,
        "500",
    )
    .expect("old");
    old_record.submitted_at = now.saturating_sub(10 * 86_400);
    write_submission_record(&old_record).expect("write old");

    let mut new_record = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("new.sbatch"),
        &plan,
        "600",
    )
    .expect("new");
    new_record.submitted_at = now.saturating_sub(60);
    write_submission_record(&new_record).expect("write new");

    write_json(&latest_record_path_for(&compose_path), &old_record).expect("stale latest");

    let report = build_cleanup_report(
        &compose_path,
        CleanupMode::Age { age_days: 7 },
        false,
        false,
    )
    .expect("cleanup report");
    assert_eq!(report.removed_job_ids, vec!["500"]);
    assert_eq!(report.latest_pointer_job_id_before.as_deref(), Some("500"));
    assert_eq!(report.latest_job_id_before.as_deref(), Some("600"));
    assert_eq!(report.latest_job_id_after.as_deref(), Some("600"));
    let selected = report
        .jobs
        .iter()
        .find(|job| job.inventory.job_id == "500")
        .expect("selected job");
    // record json + per-job runtime root (runtime_job_root == legacy here,
    // deduped) + per-job enroot runtime cache dir + managed default batch log.
    assert_eq!(selected.removable_paths.len(), 4);

    run_cleanup_report(&report).expect("run cleanup");
    let latest = load_submission_record(&compose_path, None).expect("latest after cleanup");
    assert_eq!(latest.job_id, "600");

    let final_report = build_cleanup_report(
        &compose_path,
        CleanupMode::Age { age_days: 0 },
        false,
        false,
    )
    .expect("final cleanup report");
    run_cleanup_report(&final_report).expect("final cleanup");
    assert!(!latest_record_path_for(&compose_path).exists());
}

#[test]
fn cleanup_removes_only_managed_default_batch_logs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_path = tmpdir.path().join("compose.yaml");
    fs::write(&compose_path, "").expect("write");
    let now = unix_timestamp_now();

    let mut managed = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("managed.sbatch"),
        &runtime_plan(tmpdir.path()),
        "501",
    )
    .expect("managed");
    managed.submitted_at = now.saturating_sub(10 * 86_400);
    assert!(managed.batch_log_managed);
    fs::create_dir_all(managed.batch_log.parent().expect("managed parent"))
        .expect("managed parent");
    fs::write(&managed.batch_log, "managed batch\n").expect("managed batch");
    write_submission_record(&managed).expect("write managed");

    let mut pinned_plan = runtime_plan(tmpdir.path());
    pinned_plan.slurm.output = Some("custom-batch.out".into());
    let mut pinned = build_submission_record(
        &compose_path,
        tmpdir.path(),
        &tmpdir.path().join("pinned.sbatch"),
        &pinned_plan,
        "502",
    )
    .expect("pinned");
    pinned.submitted_at = now.saturating_sub(10 * 86_400);
    assert!(!pinned.batch_log_managed);
    fs::write(&pinned.batch_log, "pinned batch\n").expect("pinned batch");
    write_submission_record(&pinned).expect("write pinned");

    let report = build_cleanup_report(&compose_path, CleanupMode::Age { age_days: 7 }, true, false)
        .expect("cleanup report");
    let managed_job = report
        .jobs
        .iter()
        .find(|job| job.inventory.job_id == "501")
        .expect("managed job");
    assert!(
        managed_job
            .removable_paths
            .iter()
            .any(|path| path == &managed.batch_log),
        "managed default batch log should be reclaimed"
    );
    assert!(
        managed_job.bytes_reclaimed.unwrap_or(0) >= "managed batch\n".len() as u64,
        "managed default batch log should be counted in disk usage"
    );

    let pinned_job = report
        .jobs
        .iter()
        .find(|job| job.inventory.job_id == "502")
        .expect("pinned job");
    assert!(
        !pinned_job
            .removable_paths
            .iter()
            .any(|path| path == &pinned.batch_log),
        "user-pinned batch log should not be reclaimed"
    );

    run_cleanup_report(&report).expect("run cleanup");
    assert!(!managed.batch_log.exists());
    assert!(pinned.batch_log.exists());
}

#[test]
fn local_scheduler_status_marks_dead_supervisor_as_failed() {
    let state = ServiceRuntimeStateFile {
        backend: Some(SubmissionBackend::Local),
        job_status: Some("RUNNING".into()),
        supervisor_pid: Some(u32::MAX),
        ..ServiceRuntimeStateFile::default()
    };

    let status = scheduler::build_local_scheduler_status(Some(&state));
    assert_eq!(status.state, "FAILED");
    assert!(status.terminal);
    assert!(status.failed);
    assert!(
        status
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("exited before recording a terminal outcome")
    );
}

fn checkpoint_record(submit_dir: &Path) -> SubmissionRecord {
    build_submission_record(
        &submit_dir.join("compose.yaml"),
        submit_dir,
        &submit_dir.join("job.sbatch"),
        &runtime_plan(submit_dir),
        "12345",
    )
    .expect("record")
}

#[test]
fn checkpoint_history_enumerates_attempt_directories_in_order() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = checkpoint_record(tmpdir.path());
    let job_root = runtime_job_root_for_record(&record);
    for (attempt, started, finished, exit) in [
        (0u32, 100u64, 110u64, 41i32),
        (1, 200, 215, 41),
        (2, 300, 330, 0),
    ] {
        let attempt_root = tracked_paths::attempt_root(&job_root, attempt);
        fs::create_dir_all(&attempt_root).expect("attempt dir");
        fs::write(
            tracked_paths::attempt_state_path(&attempt_root),
            format!(
                r#"{{"attempt":{attempt},"is_resume":{is_resume},"job_exit_code":{exit},"services":[{{"service_name":"app","started_at":{started},"finished_at":{finished},"last_exit_code":{exit},"restart_count":0}}]}}"#,
                is_resume = attempt > 0
            ),
        )
        .expect("attempt state");
    }

    let audit = audit_attempt_history(&record);
    assert_eq!(audit.entry_count, 3);
    assert!(audit.issues.is_empty());
}

#[test]
fn checkpoint_history_falls_back_to_single_state_for_non_resume_job() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = checkpoint_record(tmpdir.path());
    let job_root = runtime_job_root_for_record(&record);
    fs::create_dir_all(&job_root).expect("job root");
    fs::write(
        tracked_paths::latest_state_path(&job_root),
        r#"{"services":[{"service_name":"app","started_at":100,"finished_at":150,"last_exit_code":0}]}"#,
    )
    .expect("state");

    let audit = audit_attempt_history(&record);
    assert_eq!(audit.entry_count, 1);
    assert!(audit.issues.is_empty());
}

#[test]
fn checkpoint_history_skips_unreadable_attempt_state_into_degraded() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = checkpoint_record(tmpdir.path());
    let job_root = runtime_job_root_for_record(&record);
    let good = tracked_paths::attempt_root(&job_root, 0);
    fs::create_dir_all(&good).expect("attempt 0");
    fs::write(
        tracked_paths::attempt_state_path(&good),
        r#"{"attempt":0,"services":[{"service_name":"app","started_at":1,"finished_at":2,"last_exit_code":0}]}"#,
    )
    .expect("attempt 0 state");
    let bad = tracked_paths::attempt_root(&job_root, 1);
    fs::create_dir_all(&bad).expect("attempt 1");
    fs::write(tracked_paths::attempt_state_path(&bad), "{ not json").expect("attempt 1 state");

    let audit = audit_attempt_history(&record);
    assert_eq!(audit.entry_count, 1);
    assert!(
        audit
            .issues
            .iter()
            .any(|issue| issue.message().contains("could not read attempt state"))
    );
    assert!(
        audit
            .issues
            .iter()
            .any(|issue| issue.message().contains("attempt index disagreement"))
    );
}

#[test]
fn checkpoint_history_reports_nothing_for_missing_state() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = checkpoint_record(tmpdir.path());

    let audit = audit_attempt_history(&record);
    assert_eq!(audit.entry_count, 0);
    assert_eq!(audit.issues.len(), 1);
    assert!(audit.issues[0].is_missing_fallback_state());
    assert!(audit.issues[0].message().contains("could not read state"));
}

#[test]
fn explicit_runtime_root_with_precreated_batch_logs_dir_stays_per_job_while_queued() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let shared_runtime = tmpdir.path().join("shared/runs");
    // Mirrors ensure_default_batch_log_dir before sbatch returns while <job_id> does not exist yet.
    fs::create_dir_all(shared_runtime.join("logs")).expect("precreated batch logs dir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
    let mut record = checkpoint_record(tmpdir.path());
    record.compose_file = compose;
    record.runtime_root = Some(shared_runtime.clone());
    record.job_id = "88801".to_string();
    record.batch_log = shared_runtime.join("logs/hpc-compose-88801.out");

    assert_eq!(
        runtime_job_root_for_record(&record),
        shared_runtime.join("88801"),
        "queued live submission with explicit runtime_root must resolve to <runtime_root>/<job_id>"
    );
    write_submission_record(&record)
        .expect("write_submission_record must succeed when <runtime_root>/logs pre-exists");
}

#[test]
fn status_preserves_terminal_healthy_and_reconciles_stale_slurm_pid() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmpdir.path()).expect("canonical tmpdir");
    let compose = root.join("compose.yaml");
    fs::write(&compose, "services:\n  api:\n    image: alpine:3.20\n").expect("compose");
    let mut record = checkpoint_record(&root);
    record.compose_file = compose.clone();
    record.job_id = "88802".to_string();
    record.batch_log = root.join(".hpc-compose/logs/hpc-compose-88802.out");
    record.service_logs = BTreeMap::from([(
        "api".to_string(),
        root.join(".hpc-compose/88802/logs/api.log"),
    )]);
    write_submission_record(&record).expect("write record");
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("parent")).expect("state dir");
    fs::write(
        &state_path,
        r#"{
  "backend": "slurm",
  "job_status": "RUNNING",
  "job_started_at": 1700000100,
  "services": [
    {
      "service_name": "api",
      "launcher_pid": 424242,
      "healthy": true,
      "completed_successfully": false,
      "readiness_configured": true,
      "started_at": 1700000101
    }
  ]
}"#,
    )
    .expect("write state");

    let timeout_scheduler = SchedulerStatus {
        state: "TIMEOUT".to_string(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: None,
    };
    let live_snapshot = build_status_snapshot_from_record(
        record.clone(),
        &SchedulerOptions::default(),
        false,
        Some((timeout_scheduler.clone(), None)),
        false,
        false,
    )
    .expect("live terminal snapshot");
    let live_api = &live_snapshot.services[0];
    assert_eq!(live_api.launcher_pid, None);
    assert_eq!(live_api.healthy, Some(true));
    assert_eq!(live_api.status.as_deref(), Some("failed"));

    // Verify status --verify warns rather than failing on abrupt TIMEOUT kill.
    let verify = build_status_verification_report(&record, &live_snapshot);
    assert!(
        verify.ok,
        "TIMEOUT abrupt kill must not fail verify: {verify:?}"
    );
    assert!(verify.warnings >= 1);

    // Verify --archive-root retains healthy=Some(true) identically.
    let archive_snapshot = build_status_snapshot_from_record(
        record,
        &SchedulerOptions::default(),
        false,
        None,
        false,
        true,
    )
    .expect("archive snapshot");
    assert_eq!(archive_snapshot.services[0].healthy, Some(true));
}

#[test]
fn watchdog_started_at_prefers_job_started_at_for_status_and_stats_parity() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut record = checkpoint_record(tmpdir.path());
    record.submitted_at = 1_000;
    let queue = QueueDiagnostics {
        pending_reason: None,
        eligible_time: None,
        start_time: Some("1970-01-01T00:33:20Z".to_string()), // 2000
    };
    let state = ServiceRuntimeStateFile {
        job_started_at: Some(2_500),
        services: vec![ServiceRuntimeStateEntry {
            service_name: "app".into(),
            started_at: Some(2_505),
            ..ServiceRuntimeStateEntry::default()
        }],
        ..ServiceRuntimeStateFile::default()
    };
    assert_eq!(
        watchdog::resolve_watchdog_started_at(&record, Some(&queue), Some(&state)),
        Some(2_500)
    );
    assert_eq!(
        watchdog::resolve_watchdog_started_at(&record, None, Some(&state)),
        Some(2_500)
    );
    let legacy_state = ServiceRuntimeStateFile {
        services: vec![ServiceRuntimeStateEntry {
            service_name: "app".into(),
            started_at: Some(2_505),
            ..ServiceRuntimeStateEntry::default()
        }],
        ..ServiceRuntimeStateFile::default()
    };
    assert_eq!(
        watchdog::resolve_watchdog_started_at(&record, None, Some(&legacy_state)),
        Some(2_505)
    );
}

#[test]
fn runtime_state_enums_and_loader_cover_all_variants() {
    for raw in [
        "starting",
        "ready",
        "running",
        "restarting",
        "exited",
        "stopped",
        "failed",
        "unknown",
        "custom_status",
    ] {
        let parsed = ServiceStatus::parse(raw);
        assert_eq!(parsed.as_str(), raw);
        assert_eq!(parsed.to_string(), raw);
        let serialized = serde_json::to_string(&parsed).expect("serialize ServiceStatus");
        let roundtrip: ServiceStatus =
            serde_json::from_str(&serialized).expect("deserialize ServiceStatus");
        assert_eq!(roundtrip, parsed);
    }
    assert!(ServiceStatus::Restarting.is_active());
    assert!(!ServiceStatus::Restarting.is_terminal());
    assert!(ServiceStatus::Exited.is_terminal());
    assert!(ServiceStatus::Stopped.is_terminal());
    assert!(ServiceStatus::Failed.is_terminal());
    assert!(!ServiceStatus::Unknown.is_terminal());

    for (raw, canonical, is_terminal) in [
        ("bootstrapping", "bootstrapping", false),
        ("setup", "setup", false),
        ("stage_in", "stage_in", false),
        ("running", "running", false),
        ("stopping", "stopping", false),
        ("draining", "stopping", false),
        ("tearing_down", "stopping", false),
        ("collecting_artifacts", "collecting_artifacts", false),
        ("staging_out", "staging_out", false),
        ("terminal", "terminal", true),
        ("future_stage", "future_stage", false),
    ] {
        let parsed = LifecycleStage::parse(raw);
        assert_eq!(parsed.as_str(), canonical);
        assert_eq!(parsed.to_string(), canonical);
        assert_eq!(parsed.is_terminal(), is_terminal);
        let serialized = serde_json::to_string(&parsed).expect("serialize LifecycleStage");
        let roundtrip: LifecycleStage =
            serde_json::from_str(&serialized).expect("deserialize LifecycleStage");
        assert_eq!(roundtrip, parsed);
    }

    for raw in [
        "cleanup",
        "completed_trigger",
        "graceful_stop",
        "other_stop",
    ] {
        let parsed = StopReason::parse(raw);
        assert_eq!(parsed.as_str(), raw);
        assert_eq!(parsed.to_string(), raw);
        let serialized = serde_json::to_string(&parsed).expect("serialize StopReason");
        let roundtrip: StopReason =
            serde_json::from_str(&serialized).expect("deserialize StopReason");
        assert_eq!(roundtrip, parsed);
    }

    for raw in ["fail_job", "restart_on_failure", "ignore", "custom_policy"] {
        let parsed = FailurePolicyMode::parse(raw);
        assert_eq!(parsed.as_str(), raw);
        assert_eq!(parsed.to_string(), raw);
        let serialized = serde_json::to_string(&parsed).expect("serialize FailurePolicyMode");
        let roundtrip: FailurePolicyMode =
            serde_json::from_str(&serialized).expect("deserialize FailurePolicyMode");
        assert_eq!(roundtrip, parsed);
    }

    for raw in ["none", "passed", "failed", "skipped", "custom_assert"] {
        let parsed = AssertionStatus::parse(raw);
        assert_eq!(parsed.as_str(), raw);
        assert_eq!(parsed.to_string(), raw);
        let serialized = serde_json::to_string(&parsed).expect("serialize AssertionStatus");
        let roundtrip: AssertionStatus =
            serde_json::from_str(&serialized).expect("deserialize AssertionStatus");
        assert_eq!(roundtrip, parsed);
    }

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = checkpoint_record(tmpdir.path());
    assert!(
        try_load_runtime_state(&record)
            .expect("missing ok")
            .is_none()
    );
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("parent")).expect("dir");
    fs::write(&state_path, "{not valid json").expect("write bad json");
    assert!(try_load_runtime_state(&record).is_err());
    fs::write(
        &state_path,
        r#"{"job_status":"COMPLETED","lifecycle":"terminal","services":[]}"#,
    )
    .expect("write good json");
    let loaded = try_load_runtime_state(&record)
        .expect("valid ok")
        .expect("some state");
    assert_eq!(loaded.lifecycle, Some(LifecycleStage::Terminal));
}
