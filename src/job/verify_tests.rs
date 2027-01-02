use super::super::record::state_path_for_record;
use std::collections::BTreeMap;
use std::fs;

use super::super::{
    BatchLogStatus, PsServiceRow, SUBMISSION_SCHEMA_VERSION, SchedulerSource, SchedulerStatus,
    StatusSnapshot, SubmissionBackend, SubmissionKind, SubmissionRecord,
};
use super::*;

fn record_for(root: &Path, job_id: &str) -> SubmissionRecord {
    SubmissionRecord {
        schema_version: SUBMISSION_SCHEMA_VERSION,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: job_id.to_string(),
        submitted_at: 1,
        compose_file: root.join("compose.yaml"),
        overlay_files: Vec::new(),
        submit_dir: root.to_path_buf(),
        script_path: root.join("job.sbatch"),
        cache_dir: root.join("cache"),
        runtime_root: None,
        batch_log: root.join("logs/batch.out"),
        batch_log_managed: true,
        service_logs: BTreeMap::from([("app".to_string(), root.join("logs/app.log"))]),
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
    }
}

fn scheduler(state: &str, source: SchedulerSource) -> SchedulerStatus {
    let parsed = JobState::parse(state);
    SchedulerStatus {
        state: state.to_string(),
        source,
        terminal: parsed.is_terminal(),
        failed: parsed.is_terminal() && !parsed.is_success(),
        detail: None,
    }
}

fn snapshot_for(
    record: &SubmissionRecord,
    scheduler: SchedulerStatus,
    batch_present: bool,
    service_present: bool,
    service_status: Option<&str>,
) -> StatusSnapshot {
    StatusSnapshot {
        record: record.clone(),
        scheduler,
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: record.batch_log.parent().unwrap().to_path_buf(),
        batch_log: BatchLogStatus {
            path: record.batch_log.clone(),
            present: batch_present,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: record
            .service_logs
            .iter()
            .map(|(service_name, path)| PsServiceRow {
                service_name: service_name.clone(),
                path: path.clone(),
                present: service_present,
                updated_at: None,
                updated_age_seconds: None,
                log_path: Some(path.clone()),
                step_name: None,
                launch_index: None,
                launcher_pid: None,
                healthy: None,
                completed_successfully: None,
                readiness_configured: None,
                status: service_status.map(str::to_string),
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
            })
            .collect(),
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    }
}

fn write_state(record: &SubmissionRecord, raw: &str) {
    let path = state_path_for_record(record);
    fs::create_dir_all(path.parent().expect("state parent")).expect("state dir");
    fs::write(path, raw).expect("write state");
}

fn write_logs(record: &SubmissionRecord) {
    fs::create_dir_all(record.batch_log.parent().expect("batch parent")).expect("logs dir");
    fs::write(&record.batch_log, "batch\n").expect("batch log");
    for path in record.service_logs.values() {
        fs::write(path, "service\n").expect("service log");
    }
}

fn check_by_id<'a>(report: &'a StatusVerificationReport, id: &str) -> &'a StatusVerificationCheck {
    report
        .checks
        .iter()
        .find(|check| check.id == id)
        .expect("check")
}

#[test]
fn terminal_scheduler_with_active_runtime_fails() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = record_for(tmpdir.path(), "123");
    write_logs(&record);
    write_state(&record, r#"{"job_status":"RUNNING","services":[]}"#);
    let snapshot = snapshot_for(
        &record,
        scheduler("COMPLETED", SchedulerSource::Sacct),
        true,
        true,
        Some("running"),
    );

    let report = build_status_verification_report(&record, &snapshot);

    assert!(!report.ok);
    assert_eq!(report.errors, 1);
    assert_eq!(
        check_by_id(&report, "scheduler-vs-runtime").status,
        STATUS_FAILED
    );
    assert!(
        check_by_id(&report, "scheduler-vs-runtime")
            .summary
            .contains("runtime still appears active")
    );
}

#[test]
fn live_scheduler_with_terminal_runtime_warns() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = record_for(tmpdir.path(), "124");
    write_logs(&record);
    write_state(&record, r#"{"job_status":"COMPLETED","services":[]}"#);
    let snapshot = snapshot_for(
        &record,
        scheduler("RUNNING", SchedulerSource::Squeue),
        true,
        true,
        Some("unknown"),
    );

    let report = build_status_verification_report(&record, &snapshot);

    assert!(report.ok);
    assert_eq!(report.warnings, 1);
    assert_eq!(
        check_by_id(&report, "scheduler-vs-runtime").status,
        STATUS_WARNING
    );
    assert!(
        check_by_id(&report, "scheduler-vs-runtime")
            .summary
            .contains("terminal job status")
    );
}

#[test]
fn missing_state_json_warns_without_failing_report() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = record_for(tmpdir.path(), "125");
    write_logs(&record);
    let snapshot = snapshot_for(
        &record,
        scheduler("WAITING_FOR_SCHEDULER", SchedulerSource::LocalOnly),
        true,
        true,
        None,
    );

    let report = build_status_verification_report(&record, &snapshot);

    assert!(report.ok);
    assert_eq!(
        check_by_id(&report, "state-json-health").status,
        STATUS_SKIPPED
    );
    assert_eq!(
        check_by_id(&report, "checkpoint-history").status,
        STATUS_SKIPPED
    );
    assert_eq!(check_by_id(&report, "log-presence").status, STATUS_SKIPPED);
}

#[test]
fn pending_slurm_job_skips_pre_runtime_local_checks() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = record_for(tmpdir.path(), "128");
    let snapshot = snapshot_for(
        &record,
        scheduler("PENDING", SchedulerSource::Squeue),
        false,
        false,
        None,
    );

    let report = build_status_verification_report(&record, &snapshot);

    assert!(report.ok);
    assert_eq!(
        check_by_id(&report, "state-json-health").status,
        STATUS_SKIPPED
    );
    assert_eq!(
        check_by_id(&report, "checkpoint-history").status,
        STATUS_SKIPPED
    );
    assert_eq!(check_by_id(&report, "log-presence").status, STATUS_SKIPPED);
}

#[test]
fn degraded_checkpoint_history_is_warning() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = record_for(tmpdir.path(), "126");
    write_logs(&record);
    write_state(&record, "{not json");
    let snapshot = snapshot_for(
        &record,
        scheduler("COMPLETED", SchedulerSource::Sacct),
        true,
        true,
        Some("exited"),
    );

    let report = build_status_verification_report(&record, &snapshot);

    assert!(report.ok);
    assert_eq!(
        check_by_id(&report, "checkpoint-history").status,
        STATUS_WARNING
    );
}

#[test]
fn terminal_export_without_manifest_warns() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut record = record_for(tmpdir.path(), "127");
    record.artifact_export_dir = Some("./results".to_string());
    write_logs(&record);
    write_state(&record, r#"{"job_status":"COMPLETED","services":[]}"#);
    let snapshot = snapshot_for(
        &record,
        scheduler("COMPLETED", SchedulerSource::Sacct),
        true,
        true,
        Some("exited"),
    );

    let report = build_status_verification_report(&record, &snapshot);

    assert!(report.ok);
    assert_eq!(
        check_by_id(&report, "artifacts-manifest").status,
        STATUS_WARNING
    );
}
