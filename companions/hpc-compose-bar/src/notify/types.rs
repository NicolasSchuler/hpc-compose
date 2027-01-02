//! Alert event model, closed alert/suppression enums, observed-state
//! snapshots, dedup hashing, and dispatch context/report types.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::{BarConfig, NotificationSinksConfig, QuietHoursConfig};
use crate::keys::{job_cluster_key, session_key};
use crate::sanitize::sanitize_remote_text;
use crate::snapshot::{
    AlertTransition, BannerAlert, BarSnapshot, JobCardSnapshot, SessionTransition,
    SessionTransitionKind, TransitionKind, VisualAttention, cluster_label,
    session_transition_still_applies, transition_still_applies,
};

use super::sinks::{NTFY_HARD_TIMEOUT, SINK_TIMEOUT};

/// A non-urgent `job.degraded` or `job.recovered` alert is held back while an
/// alert of the same kind for the same job was delivered less than this many
/// seconds ago, so a flapping job does not alert on every swing.
pub const FLAP_COOLDOWN_SECONDS: u64 = 600;
/// Ledger entries older than this are dropped whenever the ledger is rewritten.
pub const LEDGER_RETENTION_SECONDS: u64 = 7 * 24 * 3600;
/// Alert kinds that only confirm expected progress (kept in parity with the
/// macOS app's `kindsWithoutBanner`).
#[cfg(test)]
pub(super) const CONFIRMING_ALERT_KINDS: [&str; 2] = [
    AlertKind::JobReady.as_str(),
    AlertKind::SessionReconnected.as_str(),
];

/// Closed set of recognized alert event kinds emitted by `hpc-compose-bar`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum AlertKind {
    JobFailed,
    JobNeedsAction,
    JobDegraded,
    JobCompleted,
    JobReady,
    JobRecovered,
    SessionSignInRequired,
    SessionReconnected,
}

impl AlertKind {
    pub(super) const DEFERRABLE_JOB_KINDS: [Self; 4] = [
        Self::JobDegraded,
        Self::JobCompleted,
        Self::JobReady,
        Self::JobRecovered,
    ];

    pub(super) const ARRAY_TALLY_ORDER: [(Self, &'static str); 6] = [
        (Self::JobFailed, "failed"),
        (Self::JobNeedsAction, "need action"),
        (Self::JobDegraded, "degraded"),
        (Self::JobCompleted, "completed"),
        (Self::JobReady, "ready"),
        (Self::JobRecovered, "recovered"),
    ];

    pub(super) fn parse(raw: &str) -> Option<Self> {
        match raw {
            "job.failed" => Some(Self::JobFailed),
            "job.needs_action" => Some(Self::JobNeedsAction),
            "job.degraded" => Some(Self::JobDegraded),
            "job.completed" => Some(Self::JobCompleted),
            "job.ready" => Some(Self::JobReady),
            "job.recovered" => Some(Self::JobRecovered),
            "session.sign_in_required" => Some(Self::SessionSignInRequired),
            "session.reconnected" => Some(Self::SessionReconnected),
            _ => None,
        }
    }

    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::JobFailed => "job.failed",
            Self::JobNeedsAction => "job.needs_action",
            Self::JobDegraded => "job.degraded",
            Self::JobCompleted => "job.completed",
            Self::JobReady => "job.ready",
            Self::JobRecovered => "job.recovered",
            Self::SessionSignInRequired => "session.sign_in_required",
            Self::SessionReconnected => "session.reconnected",
        }
    }

    /// Alert kinds that recur for the same job or session as separate episodes.
    pub(super) const fn is_episode(self) -> bool {
        matches!(
            self,
            Self::JobFailed
                | Self::JobDegraded
                | Self::JobNeedsAction
                | Self::JobRecovered
                | Self::SessionSignInRequired
                | Self::SessionReconnected
        )
    }

    /// Alert kinds that report a lasting state and stay in the ledger while
    /// held back by the flap guard or quiet hours.
    pub(super) const fn is_deferrable(self) -> bool {
        matches!(
            self,
            Self::JobDegraded
                | Self::JobCompleted
                | Self::JobReady
                | Self::JobRecovered
                | Self::SessionSignInRequired
        )
    }

    /// Alert kinds subject to the flap-guard cooldown when non-urgent.
    pub(super) const fn is_flappable(self) -> bool {
        matches!(self, Self::JobDegraded | Self::JobRecovered)
    }

    /// Urgent job kinds that count against the array rate limit only among
    /// themselves.
    pub(super) const fn is_urgent_job(self) -> bool {
        matches!(self, Self::JobFailed | Self::JobNeedsAction)
    }

    /// Alert kinds that only confirm what the user set in motion or expects;
    /// bursts prefer leading with any non-confirming alert first.
    pub(super) const fn is_confirming(self) -> bool {
        matches!(self, Self::JobReady | Self::SessionReconnected)
    }

    /// For an alert that ends an episode, the alert kinds that open it.
    pub(super) const fn episode_openers(self) -> &'static [Self] {
        match self {
            Self::JobRecovered => &[Self::JobDegraded, Self::JobNeedsAction],
            Self::SessionReconnected => &[Self::SessionSignInRequired],
            _ => &[],
        }
    }
}

/// Closed set of reasons recorded on a ledger entry when an alert reaches no sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SuppressionReason {
    FlapGuard,
    QuietRecovery,
    QuietHours,
    Snoozed,
    ArrayRateLimit,
}

impl SuppressionReason {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::FlapGuard => "flap_guard",
            Self::QuietRecovery => "quiet_recovery",
            Self::QuietHours => "quiet_hours",
            Self::Snoozed => "snoozed",
            Self::ArrayRateLimit => "array_rate_limit",
        }
    }

    pub(super) const fn is_held_back(self) -> bool {
        matches!(self, Self::FlapGuard | Self::QuietHours)
    }
}

/// One normalized job or cluster-session notification event passed into ledger
/// deduplication and outbound sinks.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AlertEvent {
    /// Human-facing cluster profile or fallback scope name.
    pub profile: String,
    /// Qualified job scope, separate from the human-facing profile. Absent
    /// on session alerts and on pre-qualification ledger entries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_cluster: Option<String>,
    /// Empty for session alerts.
    pub job_id: String,
    /// Attempt counter distinguishing repeated executions of the same job ID.
    pub attempt: u32,
    /// Machine-readable event kind (for example `job.failed` or `session.sign_in_required`).
    pub kind: String,
    /// Sanitized notification title.
    pub title: String,
    /// Sanitized notification body text.
    pub body: String,
    /// Whether this alert bypasses quiet hours, flap cooldown, and snoozes.
    pub urgent: bool,
    /// Slurm array master ID when `job_id` belongs to a job array.
    pub array_master_id: Option<String>,
    /// When the transition behind this alert was detected, i.e. when its
    /// episode started; part of the dedup key of episode kinds (see
    /// [`compute_dedup_key`]).
    #[serde(default)]
    pub at_unix: u64,
    /// Login host of a session alert; `None` for job alerts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login_host: Option<String>,
}

fn job_subject(profile: &str, job_id: &str) -> String {
    format!("job:{profile}/{job_id}")
}

fn session_subject(profile: &str, login_host: &str) -> String {
    format!("session:{profile}/{login_host}")
}

impl AlertEvent {
    pub(super) fn scope(&self) -> &str {
        self.job_cluster.as_deref().unwrap_or(&self.profile)
    }

    /// The job or cluster session the alert is about, as stored in the ledger.
    pub(super) fn subject(&self) -> String {
        match self.login_host.as_deref() {
            Some(host) => session_subject(&self.profile, host),
            None => job_subject(self.scope(), &self.job_id),
        }
    }

    pub(super) fn parsed_kind(&self) -> Option<AlertKind> {
        AlertKind::parse(&self.kind)
    }
}

/// Whether an alert of `kind` reports a lasting state, so that it is kept
/// for later delivery when the flap guard or quiet hours hold it back.
pub(super) fn is_deferrable(kind: &str) -> bool {
    AlertKind::parse(kind).is_some_and(AlertKind::is_deferrable)
}

/// Whether the lasting state a job alert of `kind` reports is true for `job`.
fn job_state_holds(kind: AlertKind, job: &JobCardSnapshot) -> bool {
    match kind {
        // Plain degradation only: a job that needs action by now got its own
        // urgent alert, which nothing holds back.
        AlertKind::JobDegraded => job.attention == VisualAttention::Degraded,
        AlertKind::JobCompleted => transition_still_applies(TransitionKind::Completed, job),
        AlertKind::JobReady => transition_still_applies(TransitionKind::Ready, job),
        // Still running, and neither degraded nor in need of action: a job
        // that degraded again or ended is not "recovered" any more.
        AlertKind::JobRecovered => transition_still_applies(TransitionKind::Recovered, job),
        _ => false,
    }
}

/// What a poll observed about the lasting states alerts report: which of
/// them hold now, and which jobs it could not observe at all. With it
/// [`super::dispatch_alerts`] decides whether an alert it held back is still true.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObservedStates {
    /// `(subject, alert kind)` of every lasting state that holds.
    pub(super) holding: BTreeSet<(String, String)>,
    /// Subjects of running jobs the poll could not observe (their cluster
    /// needs a sign-in, or polling is paused), whose state is unknown.
    pub(super) unobserved: BTreeSet<String>,
    /// Active per-job snooze deadlines observed on snapshot cards, keyed by
    /// `job:<cluster>/<job_id>`.
    pub(super) snoozed_until: BTreeMap<String, u64>,
}

impl ObservedStates {
    /// Reads the states off the snapshot a poll just produced. A running job
    /// that the poll carried forward instead of observing (its
    /// `observed_at_unix` is not the snapshot's time) is unobserved; a
    /// finished job cannot change any more, so its last known state stands.
    #[must_use]
    pub fn from_snapshot(snapshot: &BarSnapshot) -> Self {
        let mut states = Self::default();
        for job in &snapshot.jobs {
            let cluster = job_cluster_key(job.profile.as_deref(), job.remote.as_deref());
            let subject = job_subject(&cluster, &job.job_id);
            if let Some(until) = job.snoozed_until_unix
                && until > snapshot.generated_at_unix
            {
                states.snoozed_until.insert(subject.clone(), until);
            }
            if !job.terminal && job.observed_at_unix != Some(snapshot.generated_at_unix) {
                states.unobserved.insert(subject);
                continue;
            }
            for kind in AlertKind::DEFERRABLE_JOB_KINDS {
                if job_state_holds(kind, job) {
                    states
                        .holding
                        .insert((subject.clone(), kind.as_str().to_string()));
                }
            }
        }
        for session in &snapshot.sessions {
            if session_transition_still_applies(SessionTransitionKind::SignInRequired, session) {
                states.holding.insert((
                    session_subject(&session.profile, &session.login_host),
                    AlertKind::SessionSignInRequired.as_str().to_string(),
                ));
            }
        }
        states
    }

    pub(super) fn holds(&self, subject: &str, kind: &str) -> bool {
        self.holding
            .contains(&(subject.to_string(), kind.to_string()))
    }

    pub(super) fn is_unobserved(&self, subject: &str) -> bool {
        self.unobserved.contains(subject)
    }
}

/// Executable paths or program names used by each outbound notification sink.
#[derive(Debug, Clone, Default)]
pub struct SinkBinaries {
    /// Path or name of `terminal-notifier` on macOS.
    pub terminal_notifier: String,
    /// Path or name of `osascript` fallback on macOS.
    pub osascript: String,
    /// Path or name of `tmux` for terminal-multiplexer alerts.
    pub tmux: String,
    /// Path or name of `notify-send` on Linux desktops.
    pub notify_send: String,
    /// Path or name of `curl` for outbound `ntfy` delivery.
    pub curl: String,
}

impl SinkBinaries {
    /// Returns the default unqualified binary names resolved via `PATH`.
    #[must_use]
    pub fn system_defaults() -> Self {
        Self {
            terminal_notifier: "terminal-notifier".to_string(),
            osascript: "osascript".to_string(),
            tmux: "tmux".to_string(),
            notify_send: "notify-send".to_string(),
            curl: "curl".to_string(),
        }
    }
}

/// Summary counts and released banner alerts produced by one
/// [`super::dispatch_alerts`] run.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct DispatchReport {
    /// Alerts sent to the sinks (a coalesced burst counts once).
    pub dispatched_events: usize,
    /// Events skipped because their dedup key was already recorded in the ledger.
    pub deduplicated_events: usize,
    /// Events suppressed by the per-array-master rate limit.
    pub rate_limited_events: usize,
    /// Non-urgent alerts held back by the configured quiet-hours window.
    pub quiet_suppressed_events: usize,
    /// Non-urgent alerts suppressed by an active per-job snooze.
    pub snoozed_suppressed_events: usize,
    /// Non-urgent degradations and recoveries suppressed by the flap guard.
    pub flap_suppressed_events: usize,
    /// Recoveries and reconnections kept in the ledger only, because the
    /// last thing the sinks heard about their job or session was not a
    /// problem.
    pub quiet_recovery_events: usize,
    /// Alerts an earlier dispatch held back that were delivered by this one.
    pub deferred_delivered_events: usize,
    /// Total sink subprocess invocations executed during this dispatch.
    pub sink_invocations: usize,
    /// The alerts this dispatch released to the sinks, in the order they
    /// were sent: one per `dispatched_events` (a coalesced burst is one
    /// alert), each with its dedup key as `id`, the sanitized text the sinks
    /// got, and the time of this dispatch. An alert is listed whether or not
    /// any sink is configured.
    pub released_alerts: Vec<BannerAlert>,
}

/// Execution context for one [`super::dispatch_alerts`] invocation.
#[derive(Debug, Clone, Copy)]
pub struct DispatchContext<'a> {
    /// Directory storing the alert ledger and companion state files.
    pub state_dir: &'a Path,
    /// Enabled outbound notification sinks for this dispatch.
    pub sinks: &'a NotificationSinksConfig,
    /// Quiet-hours suppression window for non-urgent alerts.
    pub quiet: &'a QuietHoursConfig,
    /// Local wall-clock minute of day (`0..1440`).
    pub minute_of_day: u16,
    /// Current Unix timestamp in seconds.
    pub now_unix: u64,
    /// Whether wake-after-sleep coalescing is active for this poll.
    pub wake_coalesce: bool,
    /// External sink binary overrides.
    pub bins: &'a SinkBinaries,
}

/// Hard execution timeouts applied to outbound alert sink subprocesses.
#[derive(Debug, Clone, Copy)]
pub struct SinkTimeouts {
    /// Timeout for local desktop/tmux/hook sinks.
    pub sink: Duration,
    /// Hard wall-clock timeout for `curl` ntfy delivery.
    pub ntfy: Duration,
}

impl Default for SinkTimeouts {
    fn default() -> Self {
        Self {
            sink: SINK_TIMEOUT,
            ntfy: NTFY_HARD_TIMEOUT,
        }
    }
}

/// Configuration and environment context for dispatching a poll's alerts.
#[derive(Debug, Clone, Copy)]
pub struct PollAlertContext<'a> {
    /// Loaded `hpc-compose-bar` configuration.
    pub config: &'a BarConfig,
    /// Directory storing `snapshot.json`, `brain-state.json`, and the ledger.
    pub state_dir: &'a Path,
    /// Local minute of day (`None` disables quiet-hours suppression).
    pub local_minute: Option<u16>,
    /// Whether local desktop sinks (`macos`, `linux_notify`) are enabled.
    pub desktop: bool,
    /// External sink binary overrides.
    pub bins: &'a SinkBinaries,
}

/// Dedup key of an alert: a hash of `scope|job|attempt|kind`, including
/// both profile and host in the scope of a job alert. Add the
/// login host for session alerts and, for episode kinds (`job.failed`,
/// `job.degraded`, `job.needs_action`, `job.recovered`, `session.*`), the
/// episode start `at_unix`, so a later episode alerts again while a replay
/// of the same episode stays deduplicated. Other job kinds keep the per-job
/// key.
#[must_use]
pub fn compute_dedup_key(event: &AlertEvent) -> String {
    let mut h = Sha256::new();
    h.update(event.scope().as_bytes());
    h.update(b"|");
    h.update(event.job_id.as_bytes());
    h.update(b"|");
    h.update(event.attempt.to_string().as_bytes());
    h.update(b"|");
    h.update(event.kind.as_bytes());
    if let Some(host) = event.login_host.as_deref() {
        h.update(b"|");
        h.update(host.as_bytes());
    }
    if event.parsed_kind().is_some_and(AlertKind::is_episode) {
        h.update(b"|");
        h.update(event.at_unix.to_string().as_bytes());
    }
    let digest = h.finalize();
    digest.iter().take(12).map(|b| format!("{b:02x}")).collect()
}

/// `summary` without a leading clause that is exactly `label`, the word the
/// alert's title already ends in (`sign-in needed · 3 jobs not updating` →
/// `3 jobs not updating`); empty when the summary is nothing but the label.
fn without_repeated_label<'a>(summary: &'a str, label: &str) -> &'a str {
    match summary.strip_prefix(label) {
        Some("") => "",
        Some(rest) => rest.strip_prefix(" · ").unwrap_or(summary),
        None => summary,
    }
}

/// Body of an alert: `detail` and `subject` (the job, or the login host)
/// joined with ` · `, or `subject` alone without a detail.
fn alert_body(detail: &str, subject: &str) -> String {
    if detail.is_empty() {
        subject.to_string()
    } else {
        format!("{detail} · {subject}")
    }
}

/// Builds the ledger/sink event for one snapshot alert transition. A live job
/// that newly needs action gets its own `job.needs_action` kind so the
/// ledger never deduplicates it against an earlier `job.degraded` alert. A
/// recovery (`job.recovered`) is never urgent.
#[must_use]
pub fn alert_event_from_transition(t: &AlertTransition) -> AlertEvent {
    let (kind, label) = match (t.kind, t.urgent) {
        (TransitionKind::Failed, _) => (AlertKind::JobFailed, "failed"),
        (TransitionKind::Degraded, true) => (AlertKind::JobNeedsAction, "needs action"),
        (TransitionKind::Degraded, false) => (AlertKind::JobDegraded, "degraded"),
        (TransitionKind::Completed, _) => (AlertKind::JobCompleted, "completed"),
        (TransitionKind::Ready, _) => (AlertKind::JobReady, "ready"),
        (TransitionKind::Recovered, _) => (AlertKind::JobRecovered, "recovered"),
    };
    let subject = if t.profile.is_some() || t.remote.is_some() {
        format!(
            "job {} · {}",
            t.job_id,
            cluster_label(t.profile.as_deref(), t.remote.as_deref())
        )
    } else {
        format!("job {}", t.job_id)
    };
    AlertEvent {
        profile: t
            .profile
            .as_deref()
            .or(t.remote.as_deref())
            .unwrap_or(crate::snapshot::LOCAL_PROFILE)
            .to_string(),
        job_cluster: Some(t.cluster_key()),
        job_id: t.job_id.clone(),
        attempt: 0,
        kind: kind.as_str().to_string(),
        title: format!("{} {label}", t.display_name),
        body: alert_body(without_repeated_label(&t.summary, label), &subject),
        urgent: t.urgent && t.kind != TransitionKind::Recovered,
        array_master_id: t
            .job_id
            .split_once('_')
            .map(|(master, _)| master.to_string()),
        at_unix: t.at_unix,
        login_host: None,
    }
}

/// Builds the ledger/sink event for one cluster sign-in change. Neither kind
/// is urgent; `session.reconnected` stays in the ledger unless the sign-in
/// alert was delivered (see [`super::dispatch_alerts`]).
#[must_use]
pub fn alert_event_from_session_transition(t: &SessionTransition) -> AlertEvent {
    let (kind, label) = match t.kind {
        SessionTransitionKind::SignInRequired => {
            (AlertKind::SessionSignInRequired, "sign-in needed")
        }
        SessionTransitionKind::Reconnected => (AlertKind::SessionReconnected, "signed in"),
    };
    AlertEvent {
        profile: t.profile.clone(),
        job_cluster: None,
        job_id: String::new(),
        attempt: 0,
        kind: kind.as_str().to_string(),
        title: format!("{}: {label}", t.profile),
        body: alert_body(without_repeated_label(&t.summary, label), &t.login_host),
        urgent: false,
        array_master_id: None,
        at_unix: t.at_unix,
        login_host: Some(t.login_host.clone()),
    }
}

/// Sinks for one poll. With `desktop = false` the macOS and Linux desktop
/// sinks are skipped, while the terminal, ntfy, and shell-hook sinks still
/// fire.
#[must_use]
pub fn sinks_for_poll(sinks: &NotificationSinksConfig, desktop: bool) -> NotificationSinksConfig {
    let mut out = sinks.clone();
    if !desktop {
        out.macos = false;
        out.linux_notify = false;
    }
    out
}

/// Sanitizes every string field of an [`AlertEvent`] before forwarding to
/// external sinks, environment variables, `shell_hook` JSON stdin, or banners.
pub(super) fn sanitize_alert_event(ev: &AlertEvent) -> AlertEvent {
    AlertEvent {
        profile: sanitize_remote_text(&ev.profile),
        job_cluster: ev.job_cluster.as_deref().map(sanitize_remote_text),
        job_id: sanitize_remote_text(&ev.job_id),
        attempt: ev.attempt,
        kind: sanitize_remote_text(&ev.kind),
        title: sanitize_remote_text(&ev.title),
        body: sanitize_remote_text(&ev.body),
        urgent: ev.urgent,
        array_master_id: ev
            .array_master_id
            .as_deref()
            .map(sanitize_remote_text)
            .filter(|s| !s.is_empty()),
        at_unix: ev.at_unix,
        login_host: ev
            .login_host
            .as_deref()
            .map(sanitize_remote_text)
            .filter(|s| !s.is_empty()),
    }
}

/// What `snapshot.json` records about an alert released at `now_unix` under
/// the dedup key `key`, with the sanitized `title` and `body` the sinks got.
pub(super) fn released_alert(
    key: &str,
    ev: &AlertEvent,
    title: &str,
    body: &str,
    now_unix: u64,
    failed_sinks: Vec<String>,
) -> BannerAlert {
    let (job_card, session) = match ev.login_host.as_deref() {
        Some(host) => (None, Some(session_key(&ev.profile, host))),
        None => (Some(format!("{}/{}", ev.scope(), ev.job_id)), None),
    };
    BannerAlert {
        id: key.to_string(),
        kind: ev.kind.clone(),
        title: title.to_string(),
        body: body.to_string(),
        urgent: ev.urgent,
        job_card_key: job_card,
        session_key: session,
        released_at_unix: now_unix,
        failed_sinks,
    }
}
