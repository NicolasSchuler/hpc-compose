//! Local tracked-job prompt loader reading `.hpc-compose/latest.json`,
//! `state.json`, and bounded telemetry/event tails.

use std::fs;
use std::path::{Path, PathBuf};

use crate::cli::PromptFormat;
use crate::job::observations::ServiceRuntimeStateFile;
use crate::job::repository::{
    SubmissionRecord, latest_record_path_for, runtime_job_root_for_record,
};
use crate::output::contract::{PromptOutput, PromptStateKind};
use crate::tracked_paths;

use super::render::render_prompt_segment;
use super::tail::{read_active_phase, read_latest_cpu_util_pct, read_latest_gpu_util_pct};
use super::{
    PromptOptions, bounded_meta_child, file_mtime_unix, is_safe_prompt_job_id,
    read_bounded_regular_file, sanitize_optional_token, sanitize_prompt_token,
    scheduler_state_is_terminal, terminal_scheduler_state_is_failure,
};

const MAX_ANCESTOR_SCAN_DEPTH: usize = 12;
const MAX_JSON_READ_BYTES: u64 = 1024 * 1024;

fn find_local_latest_record_path(cwd: &Path, explicit_file: Option<&Path>) -> Option<PathBuf> {
    if let Some(file) = explicit_file {
        let candidate = latest_record_path_for(file);
        let meta = fs::symlink_metadata(&candidate).ok()?;
        return meta.file_type().is_file().then_some(candidate);
    }
    let mut dir = Some(cwd);
    for _ in 0..MAX_ANCESTOR_SCAN_DEPTH {
        let Some(current) = dir else {
            break;
        };
        let candidate = current
            .join(tracked_paths::METADATA_DIR_NAME)
            .join(tracked_paths::LATEST_RECORD_FILE_NAME);
        if fs::symlink_metadata(&candidate)
            .ok()
            .is_some_and(|m| m.file_type().is_file())
        {
            return Some(candidate);
        }
        dir = current.parent();
    }
    None
}

pub(super) fn load_local_prompt(
    cwd: &Path,
    now: u64,
    options: &PromptOptions,
) -> Option<PromptOutput> {
    let record_path = find_local_latest_record_path(cwd, options.compose_file.as_deref())?;
    let raw = read_bounded_regular_file(&record_path, MAX_JSON_READ_BYTES)?;
    let record: SubmissionRecord = serde_json::from_str(&raw).ok()?;
    if !is_safe_prompt_job_id(&record.job_id) {
        return None;
    }
    let canonical_job_root = runtime_job_root_for_record(&record).canonicalize().ok();
    let child = |relative: &str| {
        canonical_job_root
            .as_deref()
            .and_then(|root| bounded_meta_child(root, Path::new(relative)))
    };
    let state_path = child("state.json");
    let state: Option<ServiceRuntimeStateFile> = state_path
        .as_deref()
        .and_then(|p| read_bounded_regular_file(p, MAX_JSON_READ_BYTES))
        .and_then(|s| serde_json::from_str(&s).ok());
    let state_mtime = state_path.as_deref().and_then(file_mtime_unix);

    let gpu_path = child("metrics/gpu.jsonl");
    let cpu_path = child("metrics/cpu.jsonl");
    let events_path = child("events.jsonl");

    let gpu_sample = gpu_path.as_deref().and_then(read_latest_gpu_util_pct);
    let gpu_util_pct = gpu_sample.map(|(_, util)| util);
    let cpu_sample = if gpu_util_pct.is_none() {
        cpu_path.as_deref().and_then(read_latest_cpu_util_pct)
    } else {
        None
    };
    let cpu_util_pct = cpu_sample.map(|(_, util)| util);
    let latest_sample_ts = gpu_sample
        .map(|(ts, _)| ts)
        .or(cpu_sample.map(|(ts, _)| ts));

    let (kind, scheduler_state, elapsed_seconds, failed) = if let Some(state) = state.as_ref() {
        let status_raw = state
            .job_status
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let any_svc_failed = state.services.iter().any(|svc| {
            svc.stop_reason.is_none()
                && (svc.last_exit_code.is_some_and(|c| c != 0) || svc.first_failure_at.is_some())
        });
        let terminal = state.job_finished_at.is_some()
            || state.lifecycle.as_ref().is_some_and(|l| l.is_terminal())
            || status_raw.is_some_and(scheduler_state_is_terminal);
        let failed = state.job_exit_code.is_some_and(|code| code != 0)
            || any_svc_failed
            || (terminal
                && status_raw.is_some_and(|s| {
                    scheduler_state_is_terminal(s) && terminal_scheduler_state_is_failure(s)
                }));
        let start = state.job_started_at.unwrap_or(record.submitted_at);
        if options.max_age_seconds > 0 {
            let last_activity = if terminal {
                state
                    .job_finished_at
                    .or_else(|| state_mtime.filter(|&m| m <= now))
                    .unwrap_or(start)
            } else {
                let mut ts = start.max(latest_sample_ts.unwrap_or(0));
                if let Some(mtime) = state_mtime.filter(|&m| m <= now) {
                    ts = ts.max(mtime);
                }
                ts
            };
            if now.saturating_sub(last_activity) > options.max_age_seconds {
                return None;
            }
        }
        let elapsed = if terminal {
            state.job_finished_at.map(|end| end.saturating_sub(start))
        } else {
            Some(now.saturating_sub(start))
        };
        let (kind, label) = if terminal && failed {
            (
                PromptStateKind::Failed,
                status_raw
                    .map(str::to_ascii_uppercase)
                    .unwrap_or_else(|| "FAILED".to_string()),
            )
        } else if terminal {
            (
                PromptStateKind::Completed,
                status_raw
                    .map(str::to_ascii_uppercase)
                    .unwrap_or_else(|| "COMPLETED".to_string()),
            )
        } else if any_svc_failed {
            (PromptStateKind::Degraded, "DEGRADED".to_string())
        } else {
            (
                PromptStateKind::Running,
                status_raw
                    .map(str::to_ascii_uppercase)
                    .unwrap_or_else(|| "RUNNING".to_string()),
            )
        };
        (kind, label, elapsed, failed)
    } else {
        // No state.json yet: recently submitted and waiting in queue.
        let age = now.saturating_sub(record.submitted_at);
        if options.max_age_seconds > 0 && age > options.max_age_seconds {
            return None;
        }
        (
            PromptStateKind::Queued,
            "PENDING".to_string(),
            Some(age),
            false,
        )
    };

    if kind == PromptStateKind::Completed && !options.show_completed {
        return None;
    }

    let active_phase = if matches!(kind, PromptStateKind::Running | PromptStateKind::Degraded) {
        events_path
            .as_deref()
            .and_then(read_active_phase)
            .and_then(|p| sanitize_optional_token(Some(p)))
    } else {
        None
    };

    let display_name = sanitize_optional_token(
        record
            .compose_file
            .file_stem()
            .and_then(|s| s.to_str())
            .map(str::to_string),
    );

    let mut out = PromptOutput::idle();
    out.active = true;
    out.source = Some("local".to_string());
    out.state = kind;
    out.job_id = Some(sanitize_prompt_token(&record.job_id));
    out.display_name = display_name;
    out.scheduler_state = sanitize_optional_token(Some(scheduler_state));
    out.gpu_util_pct = gpu_util_pct;
    out.cpu_util_pct = cpu_util_pct;
    out.elapsed_seconds = elapsed_seconds;
    out.active_phase = active_phase;
    out.failed = failed;
    out.rendered = render_prompt_segment(&out, PromptFormat::Text, options.ascii);
    Some(out)
}
