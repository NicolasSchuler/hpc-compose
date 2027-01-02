//! Canonical Rust-computed presentation helpers (`failure_headline`,
//! `plain_failure_headline`, `sign_in_detail`, insight formatting) populated
//! into `snapshot.json` for thin UI consumers.

use crate::shell::resolved_fix_command;

use super::job::scheduler_state_word;
use super::{
    BarSnapshot, ClusterSessionSnapshot, Freshness, JobCardSnapshot, PatternFindingBrief,
    PostMortemEventRow, cluster_label, derive_pet_state,
};

/// Formats a service exit status, decoding the shell `128 + signal`
/// convention with Linux signal numbers (`137` → `exit 137 (SIGKILL)`).
#[must_use]
pub fn format_exit_status(code: i32) -> String {
    format!("exit {}", exit_code_with_signal(code))
}

/// An exit code with its decoded signal, if any (`137` → `137 (SIGKILL)`,
/// `1` → `1`); see [`format_exit_status`].
#[must_use]
pub fn exit_code_with_signal(code: i32) -> String {
    let signal = match code {
        129 => Some("SIGHUP"),
        130 => Some("SIGINT"),
        131 => Some("SIGQUIT"),
        134 => Some("SIGABRT"),
        135 => Some("SIGBUS"),
        136 => Some("SIGFPE"),
        137 => Some("SIGKILL"),
        139 => Some("SIGSEGV"),
        141 => Some("SIGPIPE"),
        143 => Some("SIGTERM"),
        _ => None,
    };
    match signal {
        Some(sig) => format!("{code} ({sig})"),
        None => code.to_string(),
    }
}

/// One-line factual failure summary built only from structured fields. A
/// finished job reads as scheduler state, decoded exit status, and the first
/// failing service/node (`OUT_OF_MEMORY · exit 137 (SIGKILL) · vllm-server on
/// node-01`). A job that is still running never presents its scheduler state
/// as the outcome; its first failing service is named instead
/// (`vllm-server exited 137 (SIGKILL) on node-01 · job still running`).
#[must_use]
pub fn failure_headline(job: &JobCardSnapshot) -> String {
    let Some(pm) = job.post_mortem.as_ref() else {
        return job.headline.clone();
    };
    let first_failure = pm
        .timeline
        .iter()
        .find(|r| !r.collateral && r.exit_code.is_some());
    if !job.terminal {
        if let Some(row) = first_failure
            && let Some(code) = row.exit_code
        {
            let place = row
                .node
                .as_deref()
                .map(|node| format!(" on {node}"))
                .unwrap_or_default();
            return format!(
                "{} exited {}{place} · job still running",
                row.service,
                exit_code_with_signal(code)
            );
        }
        return if !job.headline.is_empty() {
            job.headline.clone()
        } else {
            pm.outcome.clone()
        };
    }
    let mut parts = vec![job.scheduler_state.clone()];
    if let Some(code) = pm.exit_code {
        parts.push(format_exit_status(code));
    }
    if let Some(row) = first_failure {
        parts.push(match row.node.as_deref() {
            Some(node) => format!("{} on {node}", row.service),
            None => row.service.clone(),
        });
    }
    parts.join(" · ")
}

fn plain_end_state(state: &str) -> Option<&'static str> {
    match state {
        "OUT_OF_MEMORY" => Some("Out of memory"),
        "TIMEOUT" | "DEADLINE" => Some("Time limit reached"),
        "FAILED" => Some("Failed"),
        "NODE_FAIL" => Some("Node failed"),
        "BOOT_FAIL" => Some("Node did not start"),
        "PREEMPTED" => Some("Preempted"),
        "CANCELLED" => Some("Cancelled"),
        "COMPLETED" => Some("Completed"),
        _ => None,
    }
}

fn plain_service_failure(row: &PostMortemEventRow, code: i32) -> String {
    let what = match code {
        137 => "was killed",
        143 => "was stopped",
        c if c > 128 => "crashed",
        0 => "ended",
        _ => "exited with an error",
    };
    let place = row
        .node
        .as_deref()
        .map(|node| format!(" on {node}"))
        .unwrap_or_default();
    format!("{} {what}{place} (exit {code})", row.service)
}

/// Plain-language failure summary serialized into
/// [`JobCardSnapshot::failure_headline`] for thin UI consumers (returns `None`
/// when `job.post_mortem` is `None`).
///
/// Mirrors the structured wording shown on macOS job cards:
/// - Finished job: `Out of memory: vllm-server was killed on node-01 (exit 137)`
/// - Running job with a failed service: `vllm-server was killed on node-01 (exit 137) · job still running`
#[must_use]
pub fn plain_failure_headline(job: &JobCardSnapshot) -> Option<String> {
    let pm = job.post_mortem.as_ref()?;
    let first_failure = pm
        .timeline
        .iter()
        .find(|r| !r.collateral && r.exit_code.is_some());
    if !job.terminal {
        if let Some(row) = first_failure
            && let Some(code) = row.exit_code
        {
            return Some(format!(
                "{} · job still running",
                plain_service_failure(row, code)
            ));
        }
        return Some(if !job.headline.is_empty() {
            job.headline.clone()
        } else {
            pm.outcome.clone()
        });
    }
    let state_word = scheduler_state_word(&job.scheduler_state);
    let cause = plain_end_state(state_word).unwrap_or(&job.scheduler_state);
    if let Some(row) = first_failure
        && let Some(code) = row.exit_code
    {
        return Some(format!("{cause}: {}", plain_service_failure(row, code)));
    }
    Some(match pm.exit_code {
        Some(code) => format!("{cause} (exit {code})"),
        None => cause.to_string(),
    })
}

/// Populates all Rust-computed presentation fields (`cluster_label`,
/// `failure_headline`, `next_command`, `sign_in_detail`, and `pet_state`) on
/// `snapshot` at `now_unix` so thin UI consumers (macOS menu bar, status-line
/// renderers) read canonical values directly from `snapshot.json`.
pub fn populate_presentation_fields(snapshot: &mut BarSnapshot, now_unix: u64) {
    for job in &mut snapshot.jobs {
        job.cluster_label = Some(cluster_label(job.profile.as_deref(), job.remote.as_deref()));
        if let Some(post_mortem) = job.post_mortem.as_mut() {
            if post_mortem.fix_command.is_none()
                && let Some(fix) = post_mortem.fix.as_deref()
            {
                post_mortem.fix_command = resolved_fix_command(
                    fix,
                    &job.project_root,
                    job.profile.as_deref(),
                    job.remote.as_deref(),
                );
            }
            post_mortem.next_command = post_mortem.fix_command.clone();
        }
        job.failure_headline = plain_failure_headline(job);
    }
    for session in &mut snapshot.sessions {
        if session.freshness == Freshness::AuthRequired {
            let affected = active_jobs_on(session, &snapshot.jobs);
            let mail = mail_jobs_on(session, &snapshot.jobs);
            session.sign_in_detail = Some(sign_in_detail(affected, mail));
        } else {
            session.sign_in_detail = None;
        }
    }
    snapshot.pet_state = Some(derive_pet_state(snapshot, now_unix));
}

/// The pattern finding a one-line surface shows for `job`: its most severe
/// one, the first in snapshot order among equals. A finished job shows none.
#[must_use]
pub fn leading_insight(job: &JobCardSnapshot) -> Option<&PatternFindingBrief> {
    if job.terminal {
        return None;
    }
    job.telemetry
        .as_ref()?
        .pattern_findings
        .iter()
        .min_by_key(|finding| finding.severity_rank())
}

/// The span pattern findings were computed over, rounded to whole minutes
/// and never less than one: `15 min`, `1 min`, `1h`, `1h 30m`.
#[must_use]
pub fn format_insight_window(seconds: u64) -> String {
    let minutes = (seconds.saturating_add(30) / 60).max(1);
    if minutes < 60 {
        format!("{minutes} min")
    } else {
        let hours = minutes / 60;
        let rem = minutes % 60;
        if rem == 0 {
            format!("{hours}h")
        } else {
            format!("{hours}h {rem:02}m")
        }
    }
}

/// Non-terminal jobs whose project polls through `session` (matching
/// `settings_profile` when present, or profile-less jobs on `login_host`).
pub(super) fn active_jobs_on(session: &ClusterSessionSnapshot, jobs: &[JobCardSnapshot]) -> usize {
    jobs.iter()
        .filter(|j| {
            !j.terminal
                && j.remote.as_deref() == Some(session.login_host.as_str())
                && match session.settings_profile.as_deref() {
                    Some(sp) => j.profile.as_deref() == Some(sp),
                    None => j.profile.as_deref().is_none_or(|p| p == session.profile),
                }
        })
        .count()
}

/// What a needed sign-in means for a cluster's `affected_jobs` running jobs,
/// `mail_jobs` of which belong to a project that configured Slurm mail
/// (`2 jobs not updating · Slurm mail configured for 1`, or
/// `no running jobs affected`). Mail is described as configured, never as
/// delivered: the bar cannot see whether Slurm sends it.
#[must_use]
pub fn sign_in_detail(affected_jobs: usize, mail_jobs: usize) -> String {
    let jobs = match affected_jobs {
        0 => return "no running jobs affected".to_string(),
        1 => "1 job".to_string(),
        count => format!("{count} jobs"),
    };
    let mail = match mail_jobs.min(affected_jobs) {
        0 => String::new(),
        all if all == affected_jobs => " · Slurm mail configured".to_string(),
        some => format!(" · Slurm mail configured for {some}"),
    };
    format!("{jobs} not updating{mail}")
}

/// Full one-line summary for a `SessionTransitionKind::SignInRequired` event.
pub(super) fn sign_in_summary(affected_jobs: usize, mail_jobs: usize) -> String {
    format!(
        "sign-in needed · {}",
        sign_in_detail(affected_jobs, mail_jobs)
    )
}

/// Running jobs on `session` whose project configured Slurm mail (none
/// when no project on the session did).
pub(super) fn mail_jobs_on(session: &ClusterSessionSnapshot, jobs: &[JobCardSnapshot]) -> usize {
    if !session.notify_email_configured {
        return 0;
    }
    jobs.iter()
        .filter(|j| {
            j.notify_email_configured
                && !j.terminal
                && j.remote.as_deref() == Some(session.login_host.as_str())
                && match session.settings_profile.as_deref() {
                    Some(sp) => j.profile.as_deref() == Some(sp),
                    None => j.profile.as_deref().is_none_or(|p| p == session.profile),
                }
        })
        .count()
}
