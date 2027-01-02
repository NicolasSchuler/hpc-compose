//! Text/panel host renderers (`tmux`, SwiftBar, Waybar) sharing one visual
//! grammar, figure-space anti-jitter counts, and per-host escaping of remote
//! text (SwiftBar `|` and line-leading `-`, tmux `#`, Waybar Pango `< > &`).

use crate::sanitize::{middle_ellipsis, sanitize_remote_text};
use crate::snapshot::{
    BarSnapshot, ClusterSessionSnapshot, Freshness, JobCardSnapshot, MonitoringState,
    ProjectPollState, VisualAttention, effective_freshness, format_insight_window, leading_insight,
};
use crate::tokens::design_tokens;

mod glance;
mod swiftbar;
#[cfg(test)]
mod tests;
mod waybar;

pub use glance::{RenderOptions, render_glance_text, render_tmux};
pub use swiftbar::render_swiftbar;
pub use waybar::render_waybar_json;

#[cfg(test)]
use swiftbar::{job_handoff_args, safe_swiftbar_project_root, swiftbar_quote_param};

/// How many jobs a menu or tooltip lists before `+N more`.
pub(crate) const LISTED_JOBS: usize = 6;
/// How many non-auth sessions a menu or tooltip lists; every session that
/// needs a sign-in is always listed.
pub(super) const LISTED_LIVE_SESSIONS: usize = 3;
/// Characters kept of a finding's headline in a submenu or tooltip line.
const INSIGHT_HEADLINE_MAX_CHARS: usize = 60;

/// Jobs most in need of attention first (failures, then degraded, running,
/// healthy, completed, acknowledged), keeping snapshot order among equals,
/// so a list cut to its first few entries never hides a failure.
#[must_use]
pub fn jobs_by_priority(snapshot: &BarSnapshot) -> Vec<&JobCardSnapshot> {
    let mut jobs: Vec<&JobCardSnapshot> = snapshot.jobs.iter().collect();
    jobs.sort_by_key(|job| std::cmp::Reverse(job.attention.urgency_rank()));
    jobs
}

/// `45s`, `12m`, `3h`, `2d`.
#[must_use]
pub fn format_age(seconds: u64) -> String {
    match seconds {
        0..60 => format!("{seconds}s"),
        60..3_600 => format!("{}m", seconds / 60),
        3_600..86_400 => format!("{}h", seconds / 3_600),
        _ => format!("{}d", seconds / 86_400),
    }
}

/// How old the data behind a non-live fleet is: since the oldest
/// observation among jobs not observed by the last poll, else since the last
/// successful poll (or the snapshot itself).
pub(super) fn fleet_data_age(snapshot: &BarSnapshot, now_unix: u64) -> u64 {
    let oldest_job = snapshot
        .jobs
        .iter()
        .filter(|j| j.freshness.is_hollow())
        .filter_map(|j| j.observed_at_unix)
        .min();
    let since = oldest_job.unwrap_or_else(|| {
        snapshot
            .last_success_unix
            .unwrap_or(snapshot.generated_at_unix)
            .min(snapshot.generated_at_unix)
    });
    now_unix.saturating_sub(since)
}

/// Short word after the compact glance that keeps a non-live state readable
/// without hollowing the status glyphs: ` 5m old`, ` offline`, ` waiting`
/// (no poll yet), ` no projects`, ` example` (`poll --demo` data). Empty
/// while live and when a sign-in glyph already says why.
#[must_use]
pub fn glance_suffix(snapshot: &BarSnapshot, now_unix: u64) -> String {
    if snapshot.demo {
        return " example".to_string();
    }
    match snapshot.monitoring_state {
        Some(MonitoringState::FirstSync) => return " waiting".to_string(),
        Some(MonitoringState::NoProjects) => return " no projects".to_string(),
        _ => {}
    }
    match effective_freshness(snapshot, now_unix) {
        Freshness::Live | Freshness::AuthRequired => String::new(),
        Freshness::Stale => format!(" {} old", format_age(fleet_data_age(snapshot, now_unix))),
        Freshness::Offline => " offline".to_string(),
    }
}

/// ` · stale 5m`, ` · offline 2h`, ` · sign-in needed`: why a job's line
/// shows old data. Empty for a live job.
pub(crate) fn job_freshness_suffix(job: &JobCardSnapshot, now_unix: u64) -> String {
    let age = job
        .observed_at_unix
        .map(|at| format!(" {}", format_age(now_unix.saturating_sub(at))))
        .unwrap_or_default();
    match job.freshness {
        Freshness::Live => String::new(),
        Freshness::Stale => format!(" · stale{age}"),
        Freshness::Offline => format!(" · offline{age}"),
        Freshness::AuthRequired => format!(" · sign-in needed{age}"),
    }
}

/// Read-only hand-off viewers allowed as a job's one-click primary action
/// (matching Swift's `jobActions`). A tampered or future snapshot can never
/// promote a mutating action (`restart`, `cancel-*`, `rerun`, `down`, `shell`)
/// into a one-click entry.
pub(crate) const READ_ONLY_PRIMARY_ACTIONS: [&str; 4] = ["debug", "status", "watch", "logs"];

/// The action a one-click entry runs: the first read-only viewer listed in the
/// card's `actions`, or for a snapshot without one, Debug for a failed finished
/// job, Status for another finished job, and Watch otherwise.
#[must_use]
pub(crate) fn primary_action(job: &JobCardSnapshot) -> &'static str {
    if let Some(action) = job.actions.iter().find_map(|a| {
        READ_ONLY_PRIMARY_ACTIONS
            .iter()
            .copied()
            .find(|&allowed| allowed == a)
    }) {
        return action;
    }
    if job.ended_in_failure() {
        "debug"
    } else if job.terminal {
        "status"
    } else {
        "watch"
    }
}

/// `Debug`, `Watch`, `Status`: the label of a hand-off action.
#[must_use]
pub fn action_label(action: &str) -> String {
    match action {
        "cancel-graceful" => "Request graceful stop".to_string(),
        "cancel-queued" => "Withdraw queued job".to_string(),
        "remote-login" => "Sign in".to_string(),
        other => {
            let mut chars = other.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_uppercase().chain(chars).collect::<String>()
            })
        }
    }
}

/// `gpu (u@login.example)`, `u@login.example`: a session's name and host.
pub(crate) fn session_label(session: &ClusterSessionSnapshot) -> String {
    let profile = sanitize_remote_text(&session.profile);
    let host = sanitize_remote_text(&session.login_host);
    if profile == host {
        host
    } else {
        format!("{profile} ({host})")
    }
}

/// Up to `limit` lines naming projects that are not live
/// (`! vllm-eval: cannot reach hpc-compose · last success 5m ago`).
pub(super) fn project_problem_lines(
    snapshot: &BarSnapshot,
    now_unix: u64,
    limit: usize,
) -> Vec<String> {
    let problems: Vec<_> = snapshot
        .projects
        .iter()
        .filter(|p| p.state != ProjectPollState::Live)
        .collect();
    let mut lines: Vec<String> = problems
        .iter()
        .take(limit)
        .map(|p| {
            let what = match p.state {
                ProjectPollState::Live => "live",
                ProjectPollState::Paused => "paused · refresh manually to see new jobs",
                ProjectPollState::AuthRequired => "sign-in needed",
                ProjectPollState::Unreachable => "cannot reach hpc-compose",
                ProjectPollState::Unreadable => "unreadable job records",
                ProjectPollState::Misconfigured => "invalid projects.toml entry",
            };
            let last = p.last_success_unix.map_or_else(
                || " · never polled".to_string(),
                |at| {
                    format!(
                        " · last success {} ago",
                        format_age(now_unix.saturating_sub(at))
                    )
                },
            );
            let duplicate = if p.duplicate_alias {
                " · alias used twice"
            } else {
                ""
            };
            format!(
                "! {}: {what}{last}{duplicate}",
                sanitize_remote_text(&p.alias)
            )
        })
        .collect();
    if problems.len() > limit {
        lines.push(format!(
            "+{} more project(s) not live",
            problems.len() - limit
        ));
    }
    lines
}

/// Monitoring summary string accounting for dead-poller staleness: never claims
/// `"all projects updating"` (`MonitoringState::Active`) once effective
/// freshness is no longer live.
#[must_use]
pub(crate) fn monitoring_summary(snapshot: &BarSnapshot, fresh: Freshness) -> &'static str {
    match (snapshot.monitoring_state, fresh) {
        (Some(MonitoringState::Active), Freshness::Stale) => "updates delayed",
        (Some(MonitoringState::Active), Freshness::Offline) => "offline",
        (Some(MonitoringState::Active), Freshness::AuthRequired) => "sign-in needed",
        (Some(state), _) => state.summary(),
        (None, f) => f.as_str(),
    }
}

/// What a freshness means to a reader: `sign-in needed`, not `auth_required`.
pub(crate) fn freshness_label(fresh: Freshness) -> &'static str {
    match fresh {
        Freshness::AuthRequired => "sign-in needed",
        other => other.as_str(),
    }
}

/// `1 job`, `3 jobs`.
pub(crate) fn count_noun(count: usize, noun: &str) -> String {
    let plural = if count == 1 { "" } else { "s" };
    format!("{count} {noun}{plural}")
}

/// One line on what monitoring can say as a whole, with the age of the last
/// successful poll when it is not current.
pub(super) fn monitoring_line(snapshot: &BarSnapshot, now_unix: u64) -> String {
    if snapshot.demo {
        return "Example data (poll --demo) · run `hpc-compose-bar poll` to return to your jobs"
            .to_string();
    }
    let fresh = effective_freshness(snapshot, now_unix);
    let state = monitoring_summary(snapshot, fresh).to_string();
    let stale = fresh != Freshness::Live;
    match snapshot.last_success_unix {
        Some(at) if stale => format!(
            "{state} · last successful poll {} ago",
            format_age(now_unix.saturating_sub(at))
        ),
        _ => state,
    }
}

pub(super) fn glyph_for(attention: VisualAttention, hollow: bool, ascii: bool) -> String {
    let g = &design_tokens().glyphs;
    let pick = |pair: &crate::tokens::GlyphPair| -> String {
        if ascii {
            if hollow {
                pair.hollow_ascii
                    .clone()
                    .unwrap_or_else(|| pair.ascii.clone())
            } else {
                pair.ascii.clone()
            }
        } else if hollow {
            pair.hollow.clone().unwrap_or_else(|| pair.unicode.clone())
        } else {
            pair.unicode.clone()
        }
    };
    match attention {
        VisualAttention::ActionRequired => pick(&g.action_required),
        VisualAttention::Degraded => pick(&g.degraded),
        VisualAttention::Progressing => pick(&g.progressing),
        VisualAttention::Healthy => pick(&g.healthy),
        VisualAttention::Completed => pick(&g.completed),
        VisualAttention::None => {
            if ascii {
                "-".to_string()
            } else {
                "·".to_string()
            }
        }
    }
}

/// `insight: dips to 45% about every 6m (last 15 min)`: the job's leading
/// pattern finding as one line of neutral text for its submenu or tooltip
/// (never for the always-visible bar text). The caller escapes it for its
/// host. `None` for a finished job and for a job without findings.
pub(super) fn insight_line(job: &JobCardSnapshot, ascii: bool) -> Option<String> {
    let finding = leading_insight(job)?;
    let headline = middle_ellipsis(finding.headline(), INSIGHT_HEADLINE_MAX_CHARS, ascii);
    let window = job
        .telemetry
        .as_ref()
        .and_then(|t| t.pattern_window_seconds)
        .map(|seconds| format!(" (last {})", format_insight_window(seconds)))
        .unwrap_or_default();
    Some(format!("insight: {headline}{window}"))
}

pub(super) fn auth_glyph(ascii: bool) -> String {
    let g = &design_tokens().glyphs.auth_required;
    if ascii {
        g.ascii.clone()
    } else {
        g.unicode.clone()
    }
}

/// What a needed sign-in leaves running, stated without promising delivery.
pub(super) fn sign_in_consequence(session: &ClusterSessionSnapshot) -> &'static str {
    if session.notify_email_configured {
        "alerts paused until sign-in · Slurm mail configured (delivery not checked)"
    } else {
        "alerts paused until sign-in"
    }
}
