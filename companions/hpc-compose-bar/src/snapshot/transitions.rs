//! Alert-worthy job and cluster-session transition detection, retention
//! windows, and urgent-first banner-alert merging.

use std::collections::{BTreeMap, BTreeSet};

use crate::keys::session_key;

use super::presentation::{active_jobs_on, mail_jobs_on, sign_in_summary};
use super::{
    AlertTransition, BannerAlert, BarSnapshot, ClusterSessionSnapshot, Freshness, JobCardSnapshot,
    MAX_TRANSITIONS, ServiceBrief, SessionTransition, SessionTransitionKind,
    TRANSITION_RETENTION_SECONDS, TransitionKind, VisualAttention, failure_headline,
};

fn needs_action(job: &JobCardSnapshot) -> bool {
    job.attention == VisualAttention::ActionRequired
}

pub(super) fn is_failed(job: &JobCardSnapshot) -> bool {
    needs_action(job) && job.terminal
}

pub(super) fn needs_live_action(job: &JobCardSnapshot) -> bool {
    needs_action(job) && !job.terminal
}

fn is_degraded_or_live_action(job: &JobCardSnapshot) -> bool {
    job.attention == VisualAttention::Degraded || needs_live_action(job)
}

fn is_completed(job: &JobCardSnapshot) -> bool {
    job.attention == VisualAttention::Completed
}

/// Still running, and neither degraded nor in need of operator action.
fn is_live_and_normal(job: &JobCardSnapshot) -> bool {
    !job.terminal && !is_degraded_or_live_action(job)
}

fn all_services_ready(job: &JobCardSnapshot) -> bool {
    !job.terminal && !job.services.is_empty() && job.services.iter().all(ServiceBrief::is_settled)
}

fn same_job(a: &JobCardSnapshot, b: &JobCardSnapshot) -> bool {
    a.job_id == b.job_id && a.profile == b.profile && a.remote == b.remote
}

/// Classifies `job` against its previous observation (`None` = not in the
/// previous snapshot). Returns the transition kind and whether it is urgent.
fn classify_transition(
    before: Option<&JobCardSnapshot>,
    job: &JobCardSnapshot,
) -> Option<(TransitionKind, bool)> {
    let had = |pred: fn(&JobCardSnapshot) -> bool| before.is_some_and(pred);
    if is_failed(job) && !had(is_failed) {
        return Some((TransitionKind::Failed, true));
    }
    if needs_live_action(job) && !had(needs_action) {
        return Some((TransitionKind::Degraded, true));
    }
    if job.attention == VisualAttention::Degraded && !had(is_degraded_or_live_action) {
        return Some((TransitionKind::Degraded, false));
    }
    if is_completed(job) && !had(is_completed) {
        return Some((TransitionKind::Completed, false));
    }
    if is_live_and_normal(job) && had(is_degraded_or_live_action) {
        return Some((TransitionKind::Recovered, false));
    }
    if all_services_ready(job) && !had(all_services_ready) {
        return Some((TransitionKind::Ready, false));
    }
    None
}

/// Whether the state a transition of `kind` reported is still true for `job`
/// (the job is still failed, still degraded or in need of action, still
/// completed and unacknowledged, still fully ready, or still running
/// normally).
#[must_use]
pub fn transition_still_applies(kind: TransitionKind, job: &JobCardSnapshot) -> bool {
    match kind {
        TransitionKind::Failed => is_failed(job),
        TransitionKind::Degraded => is_degraded_or_live_action(job),
        TransitionKind::Completed => is_completed(job),
        TransitionKind::Ready => all_services_ready(job),
        TransitionKind::Recovered => is_live_and_normal(job),
    }
}

pub(super) fn transition_summary(kind: TransitionKind, job: &JobCardSnapshot) -> String {
    match kind {
        TransitionKind::Failed => failure_headline(job),
        TransitionKind::Degraded | TransitionKind::Completed => job.headline.clone(),
        TransitionKind::Ready => format!("all {} services ready", job.services.len()),
        TransitionKind::Recovered => format!("back to normal · {}", job.headline),
    }
}

/// Detects alert-worthy job changes between the previously persisted snapshot
/// and freshly polled `jobs`; every returned transition is new in this poll.
///
/// First observations are baselines and never alert: without a previous
/// snapshot nothing is reported, and jobs of projects missing from
/// `baselined_projects` (identity keys, see [`JobCardSnapshot::project_key`],
/// of projects not yet polled successfully) are skipped so registering a
/// project does not replay its job history as alerts.
#[must_use]
pub fn detect_transitions(
    prev: Option<&BarSnapshot>,
    jobs: &[JobCardSnapshot],
    baselined_projects: &BTreeSet<String>,
    now_unix: u64,
) -> Vec<AlertTransition> {
    detect_transitions_with_known_terminals(
        prev,
        jobs,
        baselined_projects,
        &BTreeSet::new(),
        now_unix,
    )
}

/// Same as [`detect_transitions`], additionally consulting `known_terminal_jobs`
/// (cluster-qualified card keys of terminal jobs already observed on an earlier
/// poll) so historical terminal jobs evicted from `prev.jobs` by
/// [`super::bound_snapshot_jobs`] or temporarily absent during a partial poll never
/// raise phantom alerts when they reappear.
#[must_use]
pub fn detect_transitions_with_known_terminals(
    prev: Option<&BarSnapshot>,
    jobs: &[JobCardSnapshot],
    baselined_projects: &BTreeSet<String>,
    known_terminal_jobs: &BTreeSet<String>,
    now_unix: u64,
) -> Vec<AlertTransition> {
    let Some(prev) = prev else {
        return Vec::new();
    };
    jobs.iter()
        .filter(|job| baselined_projects.contains(&job.project_key()))
        .filter_map(|job| {
            let before = prev.jobs.iter().find(|p| same_job(p, job));
            if before.is_none() && job.terminal && known_terminal_jobs.contains(&job.card_key()) {
                return None;
            }
            let (kind, urgent) = classify_transition(before, job)?;
            Some(AlertTransition {
                job_id: job.job_id.clone(),
                display_name: job.display_name.clone(),
                profile: job.profile.clone(),
                remote: job.remote.clone(),
                kind,
                summary: transition_summary(kind, job),
                at_unix: now_unix,
                urgent,
            })
        })
        .collect()
}

/// Merges `new` transitions with earlier ones from `prev` that are younger than
/// [`TRANSITION_RETENTION_SECONDS`], not superseded by a new transition of the
/// same job, and still true for that job in `jobs` (acknowledging a failed job
/// drops its alert). Returns newest first, at most [`MAX_TRANSITIONS`]; when
/// more are left, urgent ones (failures, live jobs needing action) are kept
/// first so a burst of completions never pushes a failure out.
#[must_use]
pub fn retain_transitions(
    new: &[AlertTransition],
    prev: Option<&BarSnapshot>,
    jobs: &[JobCardSnapshot],
    now_unix: u64,
) -> Vec<AlertTransition> {
    let mut out = new.to_vec();
    for earlier in prev.map(|p| p.transitions.as_slice()).unwrap_or_default() {
        let earlier_cluster = earlier.cluster_key();
        let recent = now_unix.saturating_sub(earlier.at_unix) < TRANSITION_RETENTION_SECONDS;
        let superseded = new
            .iter()
            .any(|t| t.job_id == earlier.job_id && t.cluster_key() == earlier_cluster);
        let still_applies = jobs
            .iter()
            .find(|j| j.job_id == earlier.job_id && j.cluster_key() == earlier_cluster)
            .is_none_or(|j| transition_still_applies(earlier.kind, j));
        if recent && !superseded && still_applies {
            out.push(earlier.clone());
        }
    }
    keep_urgent_first(&mut out, MAX_TRANSITIONS, |t| t.urgent, |t| t.at_unix);
    out
}

/// Orders `items` newest first (urgent first among equally old ones) and
/// trims them to `limit`, dropping non-urgent items before urgent ones.
fn keep_urgent_first<T>(
    items: &mut Vec<T>,
    limit: usize,
    urgent: impl Fn(&T) -> bool,
    at_unix: impl Fn(&T) -> u64,
) {
    items.sort_by_key(|t| (std::cmp::Reverse(at_unix(t)), !urgent(t)));
    if items.len() <= limit {
        return;
    }
    let urgent_kept = items.iter().filter(|t| urgent(t)).count().min(limit);
    let mut urgent_room = urgent_kept;
    let mut other_room = limit - urgent_kept;
    items.retain(|t| {
        let room = if urgent(t) {
            &mut urgent_room
        } else {
            &mut other_room
        };
        let keep = *room > 0;
        *room = room.saturating_sub(1);
        keep
    });
}

pub(super) fn same_session(a: &ClusterSessionSnapshot, b: &ClusterSessionSnapshot) -> bool {
    if a.settings_profile.is_none()
        && b.settings_profile.is_none()
        && a.profile == a.login_host
        && b.profile == b.login_host
    {
        a.login_host == b.login_host
    } else {
        a.profile == b.profile && a.login_host == b.login_host
    }
}

/// Detects cluster sign-in changes between the previously persisted snapshot
/// and this poll's `sessions`: `Live` → `AuthRequired` is
/// [`SessionTransitionKind::SignInRequired`] and `AuthRequired` → `Live` is
/// [`SessionTransitionKind::Reconnected`]. Without a previous snapshot, or
/// for a session missing from it, the observation is a baseline and never
/// alerts. `jobs` are this poll's cards (including carried-forward ones).
#[must_use]
pub fn detect_session_transitions(
    prev: Option<&BarSnapshot>,
    sessions: &[ClusterSessionSnapshot],
    jobs: &[JobCardSnapshot],
    now_unix: u64,
) -> Vec<SessionTransition> {
    detect_session_transitions_with_history(prev, sessions, jobs, &BTreeMap::new(), now_unix)
}

/// Same as [`detect_session_transitions`], comparing against the persisted last
/// definite session state (`Live` or `AuthRequired`) whenever the immediately
/// preceding snapshot recorded an indefinite state (`Stale` or `Offline`) or
/// omitted the session, so `Live → Stale/Offline → AuthRequired` still triggers
/// [`SessionTransitionKind::SignInRequired`] and `AuthRequired → Stale/Offline → Live`
/// still triggers [`SessionTransitionKind::Reconnected`].
#[must_use]
pub fn detect_session_transitions_with_history(
    prev: Option<&BarSnapshot>,
    sessions: &[ClusterSessionSnapshot],
    jobs: &[JobCardSnapshot],
    last_definite_freshness: &BTreeMap<String, Freshness>,
    now_unix: u64,
) -> Vec<SessionTransition> {
    let Some(prev) = prev else {
        return Vec::new();
    };
    sessions
        .iter()
        .filter_map(|session| {
            let before_freshness = prev
                .sessions
                .iter()
                .find(|p| same_session(p, session))
                .map(|p| p.freshness);
            let prior_definite = match before_freshness {
                Some(f @ (Freshness::Live | Freshness::AuthRequired)) => f,
                _ => *last_definite_freshness
                    .get(&session_key(&session.profile, &session.login_host))?,
            };
            let affected_jobs = active_jobs_on(session, jobs);
            let (kind, summary) = match (prior_definite, session.freshness) {
                (Freshness::Live, Freshness::AuthRequired) => (
                    SessionTransitionKind::SignInRequired,
                    sign_in_summary(affected_jobs, mail_jobs_on(session, jobs)),
                ),
                (Freshness::AuthRequired, Freshness::Live) => (
                    SessionTransitionKind::Reconnected,
                    "signed in · updates resumed".to_string(),
                ),
                _ => return None,
            };
            Some(SessionTransition {
                profile: session.profile.clone(),
                login_host: session.login_host.clone(),
                kind,
                summary,
                at_unix: now_unix,
                affected_jobs,
            })
        })
        .collect()
}

/// Whether the state a session transition of `kind` reported is still true
/// for `session` (it still needs a sign-in, or is still live).
#[must_use]
pub fn session_transition_still_applies(
    kind: SessionTransitionKind,
    session: &ClusterSessionSnapshot,
) -> bool {
    let expected = match kind {
        SessionTransitionKind::SignInRequired => Freshness::AuthRequired,
        SessionTransitionKind::Reconnected => Freshness::Live,
    };
    session.freshness == expected
}

/// Merges `new` session transitions with earlier ones from `prev` under the
/// same rules as [`retain_transitions`]: younger than
/// [`TRANSITION_RETENTION_SECONDS`], not superseded by a new transition of
/// the same session, and still true for that session in `sessions` (a
/// sign-in alert drops once the session is live again). Returns newest
/// first, at most [`MAX_TRANSITIONS`].
#[must_use]
pub fn retain_session_transitions(
    new: &[SessionTransition],
    prev: Option<&BarSnapshot>,
    sessions: &[ClusterSessionSnapshot],
    now_unix: u64,
) -> Vec<SessionTransition> {
    let mut out = new.to_vec();
    for earlier in prev
        .map(|p| p.session_transitions.as_slice())
        .unwrap_or_default()
    {
        let same = |profile: &str, login_host: &str| {
            profile == earlier.profile && login_host == earlier.login_host
        };
        let recent = now_unix.saturating_sub(earlier.at_unix) < TRANSITION_RETENTION_SECONDS;
        let superseded = new.iter().any(|t| same(&t.profile, &t.login_host));
        let still_applies = sessions
            .iter()
            .find(|s| same(&s.profile, &s.login_host))
            .is_none_or(|s| session_transition_still_applies(earlier.kind, s));
        if recent && !superseded && still_applies {
            out.push(earlier.clone());
        }
    }
    out.sort_by_key(|t| std::cmp::Reverse(t.at_unix));
    out.truncate(MAX_TRANSITIONS);
    out
}

/// Merges the alerts a dispatch just released (`new`, in the order they were
/// sent) with `earlier` ones of the previous snapshot that are younger than
/// [`TRANSITION_RETENTION_SECONDS`], so an app that misses one snapshot still
/// sees them. An alert is listed once: an earlier one with the id of a newer
/// one is dropped. Returns newest first (urgent first among alerts released
/// together), at most [`MAX_TRANSITIONS`].
///
/// Unlike a transition, a released alert is not withdrawn when the state it
/// reported ends: it records what the sinks were told.
#[must_use]
pub fn retain_banner_alerts(
    new: &[BannerAlert],
    earlier: &[BannerAlert],
    now_unix: u64,
) -> Vec<BannerAlert> {
    // The alert sent last is the newest of its dispatch.
    let mut out: Vec<BannerAlert> = new.iter().rev().cloned().collect();
    for alert in earlier {
        let recent = now_unix.saturating_sub(alert.released_at_unix) < TRANSITION_RETENTION_SECONDS;
        let listed = out.iter().any(|kept| kept.id == alert.id);
        if recent && !listed {
            out.push(alert.clone());
        }
    }
    // Stable, so alerts of one dispatch keep the order set above, except
    // that its urgent ones lead and are the last to overflow.
    out.sort_by_key(|alert| (std::cmp::Reverse(alert.released_at_unix), !alert.urgent));
    if out.len() > MAX_TRANSITIONS {
        let overflow = out.split_off(MAX_TRANSITIONS);
        let simultaneous: Vec<BannerAlert> = overflow
            .into_iter()
            .filter(|a| a.released_at_unix == now_unix)
            .collect();
        if !simultaneous.is_empty()
            && let Some(slot) = out.last_mut()
        {
            let mut extra = simultaneous.len();
            if !slot.urgent
                && let Some(urgent_pos) = simultaneous.iter().position(|a| a.urgent)
            {
                *slot = simultaneous[urgent_pos].clone();
            }
            slot.urgent |= simultaneous.iter().any(|a| a.urgent);
            if let Some((prefix, rest)) = slot.body.rsplit_once(" (+")
                && let Some(num) = rest.strip_suffix(" more)")
                && let Ok(prev_more) = num.parse::<usize>()
            {
                extra = extra.saturating_add(prev_more);
                slot.body = format!("{prefix} (+{extra} more)");
            } else {
                slot.body = format!("{} (+{extra} more)", slot.body);
            }
        }
    }
    out
}
