//! Local consistency verification checks for tracked job status snapshots (`status --verify`).

use std::path::Path;

use super::artifacts::artifact_manifest_path_for_record;
use super::checkpoints::{AttemptHistoryAudit, audit_attempt_history_bounded};
use super::model::SubmissionRecord;
use super::observation::JobObservation;
use super::record::{is_regular_file_within_boundary, runtime_job_root_for_record};
use super::runtime_state::RuntimeStateRead;
use super::scheduler::{JobState, SchedulerOptions, SchedulerStatus};
use super::status::{
    StatusSnapshot, StatusVerificationCheck, StatusVerificationReport,
    build_status_snapshot_for_record,
};

const STATUS_VERIFICATION_SCHEMA_VERSION: u32 = 1;
const SEVERITY_ERROR: &str = "error";
const SEVERITY_WARNING: &str = "warning";
const SEVERITY_INFO: &str = "info";
const STATUS_PASSED: &str = "passed";
const STATUS_WARNING: &str = "warning";
const STATUS_FAILED: &str = "failed";
const STATUS_SKIPPED: &str = "skipped";

/// Use the same state and archive boundary for status and its optional
/// verification report, even if a requeue changes the latest attempt.
pub(crate) fn build_status_snapshot_with_verification(
    record: SubmissionRecord,
    options: &SchedulerOptions,
    include_array: bool,
    archive_mode: bool,
    verify: bool,
) -> anyhow::Result<StatusSnapshot> {
    let observation = JobObservation::for_status(&record, archive_mode);
    let spec_path = record.compose_file.clone();
    let mut snapshot = build_status_snapshot_for_record(
        &spec_path,
        record,
        options,
        include_array,
        None,
        true,
        &observation,
    )?;
    if verify {
        snapshot.verification = Some(verify_snapshot(
            &snapshot.record,
            &snapshot,
            &observation.state,
            observation.boundary.as_deref(),
        ));
    }
    Ok(snapshot)
}

/// Builds a read-only local verification report for an already-built status snapshot.
///
/// Without the original observation, limit local checks to the tracked job's
/// own runtime directory. The verifier never contacts Slurm or changes records.
pub fn build_status_verification_report(
    record: &SubmissionRecord,
    snapshot: &StatusSnapshot,
) -> StatusVerificationReport {
    let root = runtime_job_root_for_record(record);
    let boundary = Some(root.as_path());
    let state = RuntimeStateRead::load(record, boundary);
    verify_snapshot(record, snapshot, &state, boundary)
}

fn verify_snapshot(
    record: &SubmissionRecord,
    snapshot: &StatusSnapshot,
    runtime_state: &RuntimeStateRead,
    boundary: Option<&Path>,
) -> StatusVerificationReport {
    let attempt_audit = audit_attempt_history_bounded(record, runtime_state, boundary);
    let checks = vec![
        scheduler_vs_runtime_check(snapshot, runtime_state),
        state_json_health_check(snapshot, runtime_state),
        checkpoint_history_check(snapshot, &attempt_audit),
        log_presence_check(snapshot),
        artifacts_manifest_check(record, snapshot, boundary),
    ];
    report_from_checks(checks)
}

fn report_from_checks(checks: Vec<StatusVerificationCheck>) -> StatusVerificationReport {
    let errors = checks
        .iter()
        .filter(|check| check.status == STATUS_FAILED)
        .count();
    let warnings = checks
        .iter()
        .filter(|check| check.status == STATUS_WARNING)
        .count();
    StatusVerificationReport {
        schema_version: STATUS_VERIFICATION_SCHEMA_VERSION,
        ok: errors == 0,
        errors,
        warnings,
        checks,
    }
}

fn scheduler_vs_runtime_check(
    snapshot: &StatusSnapshot,
    runtime_state: &RuntimeStateRead,
) -> StatusVerificationCheck {
    let scheduler_state = JobState::parse(&snapshot.scheduler.state);
    let scheduler_terminal = snapshot.scheduler.terminal || scheduler_state.is_terminal();
    let scheduler_live = scheduler_state.is_live();
    let mut live_state_file_evidence = Vec::new();
    let mut active_service_evidence = Vec::new();
    let mut terminal_evidence = Vec::new();

    if let Some(state) = runtime_state.state()
        && let Some(job_status) = state.job_status.as_deref()
    {
        let parsed = JobState::parse(job_status);
        if parsed.is_live() {
            live_state_file_evidence.push(format!(
                "latest state.json job_status is {}",
                parsed.as_str()
            ));
        } else if parsed.is_terminal() {
            terminal_evidence.push(format!(
                "latest state.json job_status is {}",
                parsed.as_str()
            ));
        }
    }

    for service in &snapshot.services {
        if let Some(status) = service.parsed_status()
            && status.is_active()
        {
            active_service_evidence.push(format!(
                "service '{}' status is {}",
                service.service_name,
                status.as_str()
            ));
        }
    }

    if scheduler_terminal {
        if !active_service_evidence.is_empty()
            || (!live_state_file_evidence.is_empty() && scheduler_state.is_success())
        {
            let mut active_evidence = live_state_file_evidence;
            active_evidence.extend(active_service_evidence);
            return check(
                "scheduler-vs-runtime",
                SEVERITY_ERROR,
                STATUS_FAILED,
                "scheduler is terminal but runtime still appears active",
                Some(active_evidence.join("; ")),
                Some(
                    "Inspect the latest state.json and service logs before treating the job as fully reconciled.",
                ),
            );
        }
        if !live_state_file_evidence.is_empty() {
            return check(
                "scheduler-vs-runtime",
                SEVERITY_WARNING,
                STATUS_WARNING,
                "scheduler terminated before runtime cleanup flushed terminal state.json",
                Some(live_state_file_evidence.join("; ")),
                Some(
                    "Abrupt scheduler termination (such as SIGKILL, TIMEOUT, or OOM) can prevent supervisor cleanup from flushing final state.json.",
                ),
            );
        }
    }

    if scheduler_live && !terminal_evidence.is_empty() {
        return check(
            "scheduler-vs-runtime",
            SEVERITY_WARNING,
            STATUS_WARNING,
            "scheduler is live but runtime recorded a terminal job status",
            Some(terminal_evidence.join("; ")),
            Some(
                "Re-run status after scheduler accounting catches up, then inspect state.json if the mismatch remains.",
            ),
        );
    }

    if runtime_state.state().is_none()
        && snapshot
            .services
            .iter()
            .all(|service| service.status.is_none())
    {
        return check(
            "scheduler-vs-runtime",
            SEVERITY_INFO,
            STATUS_SKIPPED,
            "no readable runtime state or service status was available to compare",
            Some(format!("looked for {}", runtime_state.path().display())),
            None,
        );
    }

    check(
        "scheduler-vs-runtime",
        SEVERITY_INFO,
        STATUS_PASSED,
        "scheduler and runtime liveness agree",
        None,
        None,
    )
}

fn state_json_health_check(
    snapshot: &StatusSnapshot,
    runtime_state: &RuntimeStateRead,
) -> StatusVerificationCheck {
    match runtime_state {
        RuntimeStateRead::Readable { path, .. } => check(
            "state-json-health",
            SEVERITY_INFO,
            STATUS_PASSED,
            "latest state.json is readable",
            Some(path.display().to_string()),
            None,
        ),
        RuntimeStateRead::Missing { path }
            if is_pre_runtime_scheduler_state(&snapshot.scheduler) =>
        {
            check(
                "state-json-health",
                SEVERITY_INFO,
                STATUS_SKIPPED,
                "latest state.json is not expected before runtime starts",
                Some(path.display().to_string()),
                None,
            )
        }
        RuntimeStateRead::Missing { path } => check(
            "state-json-health",
            SEVERITY_WARNING,
            STATUS_WARNING,
            "latest state.json is absent",
            Some(path.display().to_string()),
            Some(
                "Wait for the runtime to initialize, or inspect the job root if the scheduler is already terminal.",
            ),
        ),
        RuntimeStateRead::Unreadable { path, error } => check(
            "state-json-health",
            SEVERITY_WARNING,
            STATUS_WARNING,
            "latest state.json is unreadable",
            Some(format!("{}: {error}", path.display())),
            Some(
                "Inspect or repair the local tracked state file; verification continues with the available snapshot data.",
            ),
        ),
    }
}

fn checkpoint_history_check(
    snapshot: &StatusSnapshot,
    audit: &AttemptHistoryAudit,
) -> StatusVerificationCheck {
    if audit.issues.is_empty() {
        let status = if audit.entry_count == 0 {
            STATUS_SKIPPED
        } else {
            STATUS_PASSED
        };
        let summary = if audit.entry_count == 0 {
            "no checkpoint history entries were available"
        } else {
            "checkpoint history has no degraded entries"
        };
        return check(
            "checkpoint-history",
            SEVERITY_INFO,
            status,
            summary,
            None,
            None,
        );
    }

    let detail = audit
        .issues
        .iter()
        .map(|issue| issue.message())
        .collect::<Vec<_>>()
        .join("; ");

    if is_pre_runtime_scheduler_state(&snapshot.scheduler)
        && audit
            .issues
            .iter()
            .all(|issue| issue.is_missing_fallback_state())
    {
        return check(
            "checkpoint-history",
            SEVERITY_INFO,
            STATUS_SKIPPED,
            "checkpoint history is not expected before runtime starts",
            Some(detail),
            None,
        );
    }

    check(
        "checkpoint-history",
        SEVERITY_WARNING,
        STATUS_WARNING,
        "checkpoint history is degraded",
        Some(detail),
        Some("Inspect the per-attempt state.json files under the tracked job root."),
    )
}

fn log_presence_check(snapshot: &StatusSnapshot) -> StatusVerificationCheck {
    if !should_check_log_presence(&snapshot.scheduler) {
        return check(
            "log-presence",
            SEVERITY_INFO,
            STATUS_SKIPPED,
            "log presence is skipped during transitional local-only state",
            Some(format!(
                "scheduler state is {} from {:?}",
                snapshot.scheduler.state, snapshot.scheduler.source
            )),
            None,
        );
    }

    let mut missing = Vec::new();
    if !snapshot.batch_log.present {
        missing.push(format!("batch log {}", snapshot.batch_log.path.display()));
    }
    for service in &snapshot.services {
        if !service.present {
            missing.push(format!(
                "service '{}' log {}",
                service.service_name,
                service.path.display()
            ));
        }
    }

    if missing.is_empty() {
        return check(
            "log-presence",
            SEVERITY_INFO,
            STATUS_PASSED,
            "expected logs are present",
            None,
            None,
        );
    }

    check(
        "log-presence",
        SEVERITY_WARNING,
        STATUS_WARNING,
        "expected logs are missing",
        Some(missing.join("; ")),
        Some(
            "Inspect the tracked log directory and confirm the runtime wrote logs before cleanup ran.",
        ),
    )
}

fn artifacts_manifest_check(
    record: &SubmissionRecord,
    snapshot: &StatusSnapshot,
    boundary: Option<&Path>,
) -> StatusVerificationCheck {
    if !scheduler_is_terminal(&snapshot.scheduler) {
        return check(
            "artifacts-manifest",
            SEVERITY_INFO,
            STATUS_SKIPPED,
            "artifact manifest check waits for terminal scheduler state",
            None,
            None,
        );
    }

    if record
        .artifact_export_dir
        .as_deref()
        .is_none_or(|value| value.trim().is_empty())
    {
        return check(
            "artifacts-manifest",
            SEVERITY_INFO,
            STATUS_SKIPPED,
            "artifact export is not configured",
            None,
            None,
        );
    }

    let manifest_path = artifact_manifest_path_for_record(record);
    if is_regular_file_within_boundary(&manifest_path, boundary) {
        return check(
            "artifacts-manifest",
            SEVERITY_INFO,
            STATUS_PASSED,
            "artifact manifest is present",
            Some(manifest_path.display().to_string()),
            None,
        );
    }

    check(
        "artifacts-manifest",
        SEVERITY_WARNING,
        STATUS_WARNING,
        "artifact export was configured but no manifest was found",
        Some(manifest_path.display().to_string()),
        Some(
            "Inspect artifact collection logs or run the artifact pull/export workflow after the job finishes.",
        ),
    )
}

fn check(
    id: &str,
    severity: &str,
    status: &str,
    summary: &str,
    detail: Option<String>,
    suggestion: Option<&str>,
) -> StatusVerificationCheck {
    StatusVerificationCheck {
        id: id.to_string(),
        severity: severity.to_string(),
        status: status.to_string(),
        summary: summary.to_string(),
        detail,
        suggestion: suggestion.map(str::to_string),
    }
}

fn scheduler_is_terminal(status: &SchedulerStatus) -> bool {
    status.terminal || JobState::parse(&status.state).is_terminal()
}

fn should_check_log_presence(status: &SchedulerStatus) -> bool {
    scheduler_is_terminal(status)
        || matches!(
            JobState::parse(&status.state),
            JobState::Running | JobState::Completing
        )
}

fn is_pre_runtime_scheduler_state(status: &SchedulerStatus) -> bool {
    matches!(
        JobState::parse(&status.state),
        JobState::WaitingForScheduler
            | JobState::WaitingForAccounting
            | JobState::WaitingForLocalRuntime
            | JobState::Pending
            | JobState::Configuring
            | JobState::Unknown
    )
}

#[cfg(test)]
#[path = "verify_tests.rs"]
mod tests;
