//! Ledger-first deduplicated notification dispatcher. An alert can reach
//! five sinks:
//! 1. Native macOS notifications (`terminal-notifier` argv / parameterized `osascript`)
//! 2. The terminal multiplexer (`tmux display-message`). ([`format_osc9_alert`]
//!    builds the `OSC 777` form of an alert, but no sink uses it and nothing
//!    in this crate calls it.)
//! 3. Linux desktop notifications (`notify-send` argv)
//! 4. Laptop-outbound `ntfy` push via `curl` (`X-Tag` dedup, zero HTTP crate)
//! 5. Custom local shell hook (argv-only + structured env & JSON stdin, never `sh -c`)
//!
//! The macOS app is a sixth destination that this module does not call: every
//! alert a dispatch releases to the sinks is reported in
//! [`DispatchReport::released_alerts`], a poll records those in
//! `banner_alerts` of `snapshot.json` (see
//! [`dispatch_and_record_poll_alerts`]), and the app posts its native banners
//! from that list alone. The app's banners therefore follow the same rules
//! as the sinks below: quiet hours, the flap guard, the quiet recovery, the
//! array rate limit, burst coalescing, and the later delivery of held-back
//! alerts.
//!
//! Every sink receives neutral text (no control characters, see
//! [`sanitize_remote_text`]) as plain arguments, and each host gets what it
//! needs to read remote text as text and nothing else: `tmux display-message`
//! expands `#` formats and `%` time conversions ([`escape_tmux_text`]),
//! `notify-send` servers render Pango markup ([`escape_pango_markup`]), both
//! get an end-of-options marker so a title such as `--help` is not an option,
//! `terminal-notifier` values carry its backslash escape, and the ntfy body
//! is sent with `--data-raw` so a leading `@` never names a file.
//!
//! Alerts are edge-triggered: one transition, one event. An alert that
//! reports a lasting state (a recovery included: the job runs normally
//! again) and is held back by the flap guard or by quiet hours therefore
//! stays in the ledger and is delivered once the suppression has lapsed, if
//! the state still holds (see [`dispatch_alerts`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::{BarConfig, NotificationSinksConfig, QuietHoursConfig, validate_ntfy_url};
use crate::fetch_guard::PollOutcome;
use crate::fs_lock::{
    StateLock, ensure_private_dir, lock_file_exclusive, open_private_append, write_private_atomic,
};
use crate::keys::{job_cluster_key, session_key};
use crate::process::{TimedOutput, run_command_with_timeout};
use crate::sanitize::{
    escape_pango_markup, escape_tmux_text, sanitize_remote_text, validate_job_id,
};
use crate::snapshot::{
    AlertTransition, BannerAlert, BarSnapshot, JobCardSnapshot, MAX_TRANSITIONS, SessionTransition,
    SessionTransitionKind, TRANSITION_RETENTION_SECONDS, TransitionKind, VisualAttention,
    cluster_label, load_seen_state, retain_banner_alerts, save_seen_state,
    session_transition_still_applies, transition_still_applies, write_snapshot_atomic,
};

/// A non-urgent `job.degraded` or `job.recovered` alert is held back while an
/// alert of the same kind for the same job was delivered less than this many
/// seconds ago, so a flapping job does not alert on every swing.
pub const FLAP_COOLDOWN_SECONDS: u64 = 600;
/// Ledger entries older than this are dropped whenever the ledger is rewritten.
pub const LEDGER_RETENTION_SECONDS: u64 = 7 * 24 * 3600;
/// At most [`ARRAY_RATE_LIMIT`] alerts per array master within this window.
const ARRAY_RATE_WINDOW_SECONDS: u64 = 60;
const ARRAY_RATE_LIMIT: usize = 3;
/// Upper bound in seconds (a `curl --max-time` value) for one ntfy request.
const NTFY_TIMEOUT_SECONDS: &str = "15";
/// Hard wall-clock cap for external notification sinks (`terminal-notifier`,
/// `osascript`, `tmux`, `notify-send`, `shell_hook`).
const SINK_TIMEOUT: Duration = Duration::from_secs(15);
/// Hard wall-clock cap for `curl` (strictly above `NTFY_TIMEOUT_SECONDS` so
/// `curl` exits cleanly on its own timeout first).
const NTFY_HARD_TIMEOUT: Duration = Duration::from_secs(20);
/// Maximum pending transitions retained across transient ledger errors.
const MAX_PENDING_TRANSITIONS: usize = 64;
const LEDGER_FILE: &str = "notifications-ledger.jsonl";
/// Lock file next to the ledger (see [`LedgerLock`]).
const LEDGER_LOCK_FILE: &str = "notifications-ledger.lock";

/// Reasons a ledger entry records for an alert that reached no sink.
const FLAP_GUARD: &str = "flap_guard";
const QUIET_RECOVERY: &str = "quiet_recovery";
const QUIET_HOURS: &str = "quiet_hours";
const SNOOZED: &str = "snoozed";
const ARRAY_RATE_LIMIT_REACHED: &str = "array_rate_limit";

/// Job alert kinds that report a lasting state and that the flap guard or
/// quiet hours can hold back. `job.recovered` is one of them: it reports
/// that the job runs normally again, and without it the last thing heard
/// about a job that recovered during quiet hours would be "degraded".
/// (`job.failed` and `job.needs_action` are urgent, so nothing holds them
/// back.)
const DEFERRABLE_JOB_ALERTS: [&str; 4] = [
    "job.degraded",
    "job.completed",
    "job.ready",
    "job.recovered",
];
/// The session alert kind that reports a lasting state. A held-back
/// `session.reconnected` is not kept: the user signed in themselves.
const SIGN_IN_ALERT: &str = "session.sign_in_required";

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
    fn scope(&self) -> &str {
        self.job_cluster.as_deref().unwrap_or(&self.profile)
    }

    /// The job or cluster session the alert is about, as stored in the ledger.
    fn subject(&self) -> String {
        match self.login_host.as_deref() {
            Some(host) => session_subject(&self.profile, host),
            None => job_subject(self.scope(), &self.job_id),
        }
    }
}

/// Whether an alert of `kind` reports a lasting state, so that it is kept
/// for later delivery when the flap guard or quiet hours hold it back.
fn is_deferrable(kind: &str) -> bool {
    kind == SIGN_IN_ALERT || DEFERRABLE_JOB_ALERTS.contains(&kind)
}

/// Whether the lasting state a job alert of `kind` (one of
/// [`DEFERRABLE_JOB_ALERTS`]) reports is true for `job`.
fn job_state_holds(kind: &str, job: &JobCardSnapshot) -> bool {
    match kind {
        // Plain degradation only: a job that needs action by now got its own
        // urgent alert, which nothing holds back.
        "job.degraded" => job.attention == VisualAttention::Degraded,
        "job.completed" => transition_still_applies(TransitionKind::Completed, job),
        "job.ready" => transition_still_applies(TransitionKind::Ready, job),
        // Still running, and neither degraded nor in need of action: a job
        // that degraded again or ended is not "recovered" any more.
        "job.recovered" => transition_still_applies(TransitionKind::Recovered, job),
        _ => false,
    }
}

/// What a poll observed about the lasting states alerts report: which of
/// them hold now, and which jobs it could not observe at all. With it
/// [`dispatch_alerts`] decides whether an alert it held back is still true.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObservedStates {
    /// `(subject, alert kind)` of every lasting state that holds.
    holding: BTreeSet<(String, String)>,
    /// Subjects of running jobs the poll could not observe (their cluster
    /// needs a sign-in, or polling is paused), whose state is unknown.
    unobserved: BTreeSet<String>,
    /// Active per-job snooze deadlines observed on snapshot cards, keyed by
    /// `job:<cluster>/<job_id>`.
    snoozed_until: BTreeMap<String, u64>,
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
            for kind in DEFERRABLE_JOB_ALERTS {
                if job_state_holds(kind, job) {
                    states.holding.insert((subject.clone(), kind.to_string()));
                }
            }
        }
        for session in &snapshot.sessions {
            if session_transition_still_applies(SessionTransitionKind::SignInRequired, session) {
                states.holding.insert((
                    session_subject(&session.profile, &session.login_host),
                    SIGN_IN_ALERT.to_string(),
                ));
            }
        }
        states
    }

    fn holds(&self, subject: &str, kind: &str) -> bool {
        self.holding
            .contains(&(subject.to_string(), kind.to_string()))
    }

    fn is_unobserved(&self, subject: &str) -> bool {
        self.unobserved.contains(subject)
    }
}

/// One line of `notifications-ledger.jsonl`. Fields added later default
/// when missing, and fields this version does not know are kept, so ledgers
/// written by older and newer versions both read and survive a rewrite.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LedgerEntry {
    dedup_key: String,
    /// When the alert was recorded; for an alert that was held back and
    /// delivered later, when it was delivered.
    ts_unix: u64,
    array_master_id: Option<String>,
    kind: String,
    /// [`AlertEvent::subject`]; empty in entries written before it existed.
    #[serde(default)]
    subject: String,
    /// Why no sink received the alert (`flap_guard`, `quiet_recovery`,
    /// `quiet_hours`, or `array_rate_limit`); `None` means it was delivered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    suppressed: Option<String>,
    /// The alert itself, kept while it is held back by the flap guard or
    /// quiet hours and may still be delivered; removed once it was delivered
    /// or the state it reports ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deferred: Option<AlertEvent>,
    /// Fields written by another version.
    #[serde(flatten)]
    other: BTreeMap<String, serde_json::Value>,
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

/// Alert kinds that recur for the same job or session as separate episodes.
/// A failure is one too: a requeued or restarted job that fails again is a
/// new failure, detected by a new transition (the job ran in between).
fn is_episode_kind(kind: &str) -> bool {
    matches!(
        kind,
        "job.failed"
            | "job.degraded"
            | "job.needs_action"
            | "job.recovered"
            | "session.sign_in_required"
            | "session.reconnected"
    )
}

/// Alert kinds that are urgent (a failure, or a running job that needs
/// action). Among the alerts of one array, these count against
/// [`ARRAY_RATE_LIMIT`] only among themselves, so completions never use up
/// the room a failure needs.
const URGENT_JOB_KINDS: [&str; 2] = ["job.failed", "job.needs_action"];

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
    if is_episode_kind(&event.kind) {
        h.update(b"|");
        h.update(event.at_unix.to_string().as_bytes());
    }
    let digest = h.finalize();
    digest.iter().take(12).map(|b| format!("{b:02x}")).collect()
}

/// `summary` without a leading clause that is exactly `label`, the word the
/// alert's title already ends in (`sign-in needed · 3 jobs not updating` →
/// `3 jobs not updating`); empty when the summary is nothing but the label.
/// A clause that merely contains the label, or spells it differently
/// (`FAILED · exit 1`), stays.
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
/// recovery (`job.recovered`) is never urgent. The body is the transition's
/// summary and the job; a leading clause of the summary that only repeats
/// the title's label (hpc-compose's fallback headline `degraded`) is left
/// out to avoid redundant phrasing.
#[must_use]
pub fn alert_event_from_transition(t: &AlertTransition) -> AlertEvent {
    let (slug, label) = match (t.kind, t.urgent) {
        (TransitionKind::Failed, _) => ("failed", "failed"),
        (TransitionKind::Degraded, true) => ("needs_action", "needs action"),
        (TransitionKind::Degraded, false) => ("degraded", "degraded"),
        (TransitionKind::Completed, _) => ("completed", "completed"),
        (TransitionKind::Ready, _) => ("ready", "ready"),
        (TransitionKind::Recovered, _) => ("recovered", "recovered"),
    };
    // Name the cluster, so the same job ID on two clusters reads as two
    // jobs; a local job without a profile needs no name.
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
        kind: format!("job.{slug}"),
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
/// alert was delivered (see [`dispatch_alerts`]). The title carries the
/// label (`haicore: sign-in needed`), so the body leaves out the summary's
/// leading clause that only repeats it and
/// reads `3 jobs not updating · Slurm mail still active · <login host>`.
#[must_use]
pub fn alert_event_from_session_transition(t: &SessionTransition) -> AlertEvent {
    let label = match t.kind {
        SessionTransitionKind::SignInRequired => "sign-in needed",
        SessionTransitionKind::Reconnected => "signed in",
    };
    AlertEvent {
        profile: t.profile.clone(),
        job_cluster: None,
        job_id: String::new(),
        attempt: 0,
        kind: format!("session.{}", t.kind.as_str()),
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
/// fire. The macOS app polls this way: it posts the alerts the dispatch
/// releases (`banner_alerts` in `snapshot.json`) as native banners itself,
/// so the `terminal-notifier` sink would show each of them twice.
#[must_use]
pub fn sinks_for_poll(sinks: &NotificationSinksConfig, desktop: bool) -> NotificationSinksConfig {
    let mut out = sinks.clone();
    if !desktop {
        out.macos = false;
        out.linux_notify = false;
    }
    out
}

fn parse_hhmm(s: &str) -> Option<u16> {
    let (h, m) = s.split_once(':')?;
    let hh: u16 = h.parse().ok()?;
    let mm: u16 = m.parse().ok()?;
    (hh < 24 && mm < 60).then_some(hh * 60 + mm)
}

#[cfg(all(unix, target_env = "musl"))]
type TimeT = i64;
#[cfg(all(unix, not(target_env = "musl")))]
type TimeT = std::ffi::c_long;

#[cfg(unix)]
#[repr(C)]
struct Tm {
    tm_sec: std::ffi::c_int,
    tm_min: std::ffi::c_int,
    tm_hour: std::ffi::c_int,
    tm_mday: std::ffi::c_int,
    tm_mon: std::ffi::c_int,
    tm_year: std::ffi::c_int,
    tm_wday: std::ffi::c_int,
    tm_yday: std::ffi::c_int,
    tm_isdst: std::ffi::c_int,
    tm_gmtoff: std::ffi::c_long,
    tm_zone: *const std::ffi::c_char,
    _pad: [usize; 4],
}

#[cfg(unix)]
unsafe extern "C" {
    fn localtime_r(timep: *const TimeT, result: *mut Tm) -> *mut Tm;
}

#[cfg(unix)]
fn local_minute_of_day_at(unix_secs: i64) -> Option<u16> {
    let time_val = TimeT::try_from(unix_secs).ok()?;
    let mut out = std::mem::MaybeUninit::<Tm>::zeroed();
    // SAFETY: `time_val` points to a valid `TimeT` and `out` is a properly
    // aligned, zeroed buffer matching POSIX `struct tm` plus BSD/glibc
    // extensions with trailing slack. `localtime_r` is thread-safe and writes
    // into `out`, returning null on error.
    let ptr = unsafe { localtime_r(&time_val, out.as_mut_ptr()) };
    if ptr.is_null() {
        return None;
    }
    // SAFETY: `localtime_r` succeeded (non-null), so the `struct tm` fields
    // read below are initialized.
    let tm = unsafe { out.assume_init() };
    let hh = u16::try_from(tm.tm_hour).ok()?;
    let mm = u16::try_from(tm.tm_min).ok()?;
    (hh < 24 && mm < 60).then_some(hh * 60 + mm)
}

/// Local wall-clock minute of day (`0..1440`) resolved in-process via POSIX
/// `localtime_r` without spawning a subprocess; `None` when unavailable.
#[must_use]
pub fn local_minute_of_day() -> Option<u16> {
    #[cfg(unix)]
    {
        let secs = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
        let unix_secs = i64::try_from(secs).ok()?;
        local_minute_of_day_at(unix_secs)
    }
    #[cfg(not(unix))]
    {
        None
    }
}

/// Returns the earliest Unix timestamp strictly after `now_unix` when
/// `quiet_hours` will end, or `None` if `minute_of_day` is not currently quiet.
fn quiet_hours_end_unix(cfg: &QuietHoursConfig, minute_of_day: u16, now_unix: u64) -> Option<u64> {
    if !is_quiet_minute(cfg, minute_of_day) {
        return None;
    }
    let end = parse_hhmm(&cfg.end)?;
    let delta_minutes = if minute_of_day < end {
        u64::from(end - minute_of_day)
    } else {
        u64::from(24 * 60 - minute_of_day + end)
    };
    let current_minute_start = (now_unix / 60) * 60;
    let release = current_minute_start
        .saturating_add(delta_minutes.saturating_mul(60))
        .saturating_add(1);
    Some(release.max(now_unix.saturating_add(1)))
}

/// Evaluates whether local minute-of-day `hh * 60 + mm` falls within `quiet_hours`.
#[must_use]
pub fn is_quiet_minute(cfg: &QuietHoursConfig, minute_of_day: u16) -> bool {
    if !cfg.enabled {
        return false;
    }
    let (Some(start), Some(end)) = (parse_hhmm(&cfg.start), parse_hhmm(&cfg.end)) else {
        return false;
    };
    if start <= end {
        minute_of_day >= start && minute_of_day < end
    } else {
        minute_of_day >= start || minute_of_day < end
    }
}

/// Builds the terminal escape sequence `ESC ] 777 ; notify ; title ; body BEL`
/// for one alert: the `OSC 777` notification request, which a terminal
/// emulator that supports it shows as a desktop notification. (Despite the
/// function's name this is not the `OSC 9` form.)
///
/// Nothing in this crate calls it: no sink of [`dispatch_alerts`] writes to
/// a terminal, and its only use is its own test. It is kept for a host that
/// prints alerts to a terminal itself, for which it makes remote text safe
/// to embed: `title` and `body` are sanitized (see [`sanitize_remote_text`])
/// and lose every control character (ESC and BEL included, so the text
/// cannot end the sequence or start another) and every `;` (the field
/// separator).
#[must_use]
pub fn format_osc9_alert(title: &str, body: &str) -> String {
    let clean = |s: &str| -> String {
        sanitize_remote_text(s)
            .chars()
            .filter(|&c| !c.is_control() && c != '\x1b' && c != '\x07' && c != ';')
            .collect()
    };
    format!("\x1b]777;notify;{};{}\x07", clean(title), clean(body))
}

/// Summary counts and released banner alerts produced by one [`dispatch_alerts`] run.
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

/// Sanitizes every string field of an [`AlertEvent`] before forwarding to
/// external sinks, environment variables, `shell_hook` JSON stdin, or banners.
fn sanitize_alert_event(ev: &AlertEvent) -> AlertEvent {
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

/// Formats a value as a double-quoted `curl --config -` parameter so secrets,
/// URLs, headers, and bodies never appear in argv / `ps`.
fn curl_config_quote(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' | '\r' => out.push(' '),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// What `snapshot.json` records about an alert released at `now_unix` under
/// the dedup key `key`, with the sanitized `title` and `body` the sinks got.
fn released_alert(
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

/// For an alert that ends an episode, the alert kinds that open it.
fn episode_openers(kind: &str) -> &'static [&'static str] {
    match kind {
        "job.recovered" => &["job.degraded", "job.needs_action"],
        "session.reconnected" => &["session.sign_in_required"],
        _ => &[],
    }
}

/// Exclusive advisory lock that serialises the read-modify-replace of the
/// ledger. Nothing stops two pollers from running at once (the macOS app's
/// timer, a `poll` typed in a terminal, a status-bar plugin), and without
/// the lock the later rename would discard the other poller's entries. The
/// lock lives on its own file because the ledger itself is replaced by a
/// rename, and is released when the guard is dropped or the process dies.
struct LedgerLock {
    _file: fs::File,
}

impl LedgerLock {
    /// Blocks until the lock is held. On a filesystem without `flock(2)`
    /// support (`EOPNOTSUPP` / `ENOSYS`), logs a warning to stderr and
    /// continues unlocked rather than dropping every alert; other `flock`
    /// errors are returned as `Err`.
    fn acquire(state_dir: &Path) -> Result<Self> {
        ensure_private_dir(state_dir)?;
        let path = state_dir.join(LEDGER_LOCK_FILE);
        let file = open_private_append(&path)
            .with_context(|| format!("failed to open {}", path.display()))?;
        lock_file_exclusive(&file, &path, "ledger lock")?;
        Ok(Self { _file: file })
    }
}

/// One ledger entry with the line it was read from.
struct LedgerLine {
    entry: LedgerEntry,
    /// The line as read from disk, which a rewrite copies verbatim; `None`
    /// for an entry this dispatch added or changed.
    on_disk: Option<String>,
}

/// `notifications-ledger.jsonl` in memory.
struct Ledger {
    lines: Vec<LedgerLine>,
    /// Whether an entry was added or changed, so the file must be rewritten.
    changed: bool,
}

impl Ledger {
    /// Reads the ledger. A missing file is an empty ledger; lines that do
    /// not parse are skipped, so the next rewrite drops them.
    fn read(path: &Path) -> Result<Self> {
        let raw = match fs::read(path) {
            Ok(raw) => raw,
            Err(err) if err.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(err) => {
                return Err(err).with_context(|| format!("failed to read {}", path.display()));
            }
        };
        let lines = String::from_utf8_lossy(&raw)
            .lines()
            .filter_map(|line| {
                Some(LedgerLine {
                    entry: serde_json::from_str(line).ok()?,
                    on_disk: Some(line.to_string()),
                })
            })
            .collect();
        Ok(Self {
            lines,
            changed: false,
        })
    }

    fn entries(&self) -> impl DoubleEndedIterator<Item = &LedgerEntry> {
        self.lines.iter().map(|line| &line.entry)
    }

    fn flap_cooldown_end_unix(&self, ev: &AlertEvent, subject: &str, now_unix: u64) -> Option<u64> {
        if ev.urgent || !matches!(ev.kind.as_str(), "job.degraded" | "job.recovered") {
            return None;
        }
        self.entries()
            .filter(|e| {
                e.suppressed.is_none()
                    && e.subject == subject
                    && e.kind == ev.kind
                    && now_unix.saturating_sub(e.ts_unix) < FLAP_COOLDOWN_SECONDS
            })
            .map(|e| e.ts_unix.saturating_add(FLAP_COOLDOWN_SECONDS))
            .max()
    }

    /// A non-urgent `job.degraded` / `job.recovered` while an alert of the
    /// same kind for the same job was delivered less than
    /// [`FLAP_COOLDOWN_SECONDS`] ago. Only delivered alerts count: an alert
    /// that was itself held back does not extend the cooldown, otherwise a
    /// job flapping faster than the cooldown would stay silent forever.
    fn is_flapping(&self, ev: &AlertEvent, subject: &str, now_unix: u64) -> bool {
        self.flap_cooldown_end_unix(ev, subject, now_unix).is_some()
    }

    /// An alert that ends an episode (see [`episode_openers`]) while the last
    /// thing the sinks heard about its subject was not a problem: among the
    /// delivered entries of the opening kinds and of the alert's own kind,
    /// the newest is missing or is of the alert's own kind.
    ///
    /// Only delivered entries count. After a delivered degradation, a
    /// recovery and a second degradation that were both held back, the next
    /// recovery is therefore still announced: "degraded" is what was heard
    /// last.
    fn ends_unannounced_episode(&self, ev: &AlertEvent, subject: &str) -> bool {
        let openers = episode_openers(&ev.kind);
        if openers.is_empty() {
            return false;
        }
        let last_heard = self.entries().rfind(|e| {
            e.subject == subject
                && e.suppressed.is_none()
                && (e.kind == ev.kind || openers.contains(&e.kind.as_str()))
        });
        last_heard.is_none_or(|e| e.kind == ev.kind)
    }

    /// Whether the array `ev` belongs to on `ev.profile`'s cluster already had
    /// [`ARRAY_RATE_LIMIT`] alerts delivered within [`ARRAY_RATE_WINDOW_SECONDS`].
    /// An urgent alert counts only the urgent ones ([`URGENT_JOB_KINDS`]).
    fn array_limit_reached(&self, ev: &AlertEvent, now_unix: u64) -> bool {
        let Some(master) = ev.array_master_id.as_deref() else {
            return false;
        };
        let recent = self
            .entries()
            .filter(|e| {
                let same_cluster = e
                    .subject
                    .strip_prefix("job:")
                    .and_then(|rest| rest.rsplit_once('/'))
                    .map(|(cluster, _)| cluster)
                    .is_some_and(|cluster| cluster == ev.scope());
                e.suppressed.is_none()
                    && same_cluster
                    && e.array_master_id.as_deref() == Some(master)
                    && (!ev.urgent || URGENT_JOB_KINDS.contains(&e.kind.as_str()))
                    && now_unix.saturating_sub(e.ts_unix) < ARRAY_RATE_WINDOW_SECONDS
            })
            .count();
        recent >= ARRAY_RATE_LIMIT
    }

    /// Earliest Unix timestamp when any still-deferred alert in the ledger can
    /// be released once its active quiet-hours, flap-guard, or snooze blocker
    /// lapses, or `None` when no timer-bound deferred alert remains.
    fn next_deferred_release_unix(
        &self,
        quiet: &QuietHoursConfig,
        minute_of_day: u16,
        snoozed: &BTreeMap<String, u64>,
        now_unix: u64,
    ) -> Option<u64> {
        let quiet_end = quiet_hours_end_unix(quiet, minute_of_day, now_unix);
        let mut earliest: Option<u64> = None;
        for line in &self.lines {
            let Some(ev) = line.entry.deferred.as_ref() else {
                continue;
            };
            if ev.urgent {
                continue;
            }
            let mut release_at: Option<u64> = quiet_end;
            if let Some(flap_end) = self.flap_cooldown_end_unix(ev, &line.entry.subject, now_unix) {
                release_at = Some(release_at.map_or(flap_end, |cur| cur.max(flap_end)));
            }
            if let Some(&snooze_end) = snoozed.get(&line.entry.subject)
                && snooze_end > now_unix
            {
                release_at = Some(release_at.map_or(snooze_end, |cur| cur.max(snooze_end)));
            }
            if let Some(ts) = release_at {
                earliest = Some(earliest.map_or(ts, |cur| cur.min(ts)));
            }
        }
        earliest
    }

    /// Records every event whose dedup key is not in the ledger yet and
    /// returns those that may reach the sinks now. An event that the flap
    /// guard or quiet hours hold back keeps its alert in the entry when it
    /// reports a lasting state (see [`is_deferrable`]).
    ///
    /// The quiet recovery is checked first because it is final: a recovery
    /// whose degradation was never announced must not count as merely held
    /// back by the flap guard or quiet hours, or it would be kept and
    /// announced later.
    fn record_new(
        &mut self,
        events: &[AlertEvent],
        is_quiet: &dyn Fn(&AlertEvent) -> bool,
        is_snoozed: &dyn Fn(&AlertEvent, &str) -> bool,
        now_unix: u64,
        report: &mut DispatchReport,
    ) -> Vec<(String, AlertEvent)> {
        let mut seen_keys: BTreeSet<String> = self.entries().map(|e| e.dedup_key.clone()).collect();
        let mut to_send = Vec::new();
        // Urgent alerts first, so a failure never waits behind the
        // completions of its array for room under the rate limit.
        let mut ordered: Vec<AlertEvent> = events.to_vec();
        ordered.sort_by_key(|ev| !ev.urgent);
        let array_tallies = array_tallies(&ordered);
        for ev in &ordered {
            let mut ev = ev.clone();
            if let Some(tally) = ev
                .array_master_id
                .as_deref()
                .and_then(|master| array_tallies.get(&(ev.scope().to_string(), master.to_string())))
            {
                ev.body = format!("{} · {tally}", ev.body);
            }
            let ev = &ev;
            let key = compute_dedup_key(ev);
            if !seen_keys.insert(key.clone()) {
                report.deduplicated_events += 1;
                continue;
            }
            let subject = ev.subject();
            let suppressed = if self.ends_unannounced_episode(ev, &subject) {
                report.quiet_recovery_events += 1;
                Some(QUIET_RECOVERY)
            } else if is_snoozed(ev, &subject) {
                report.snoozed_suppressed_events += 1;
                Some(SNOOZED)
            } else if self.is_flapping(ev, &subject, now_unix) {
                report.flap_suppressed_events += 1;
                Some(FLAP_GUARD)
            } else if is_quiet(ev) {
                report.quiet_suppressed_events += 1;
                Some(QUIET_HOURS)
            } else if self.array_limit_reached(ev, now_unix) {
                report.rate_limited_events += 1;
                Some(ARRAY_RATE_LIMIT_REACHED)
            } else {
                None
            };
            let held_back = matches!(suppressed, Some(FLAP_GUARD | QUIET_HOURS));
            self.lines.push(LedgerLine {
                entry: LedgerEntry {
                    dedup_key: key.clone(),
                    ts_unix: now_unix,
                    array_master_id: ev.array_master_id.clone(),
                    kind: ev.kind.clone(),
                    subject,
                    suppressed: suppressed.map(str::to_string),
                    deferred: (held_back && is_deferrable(&ev.kind)).then(|| ev.clone()),
                    other: BTreeMap::new(),
                },
                on_disk: None,
            });
            self.changed = true;
            if suppressed.is_none() {
                to_send.push((key, ev.clone()));
            }
        }
        to_send
    }

    /// Settles the alerts earlier dispatches held back and returns those to
    /// deliver now. A held-back alert
    /// - waits while its job cannot be observed, since nobody knows whether
    ///   its state still holds;
    /// - is dropped for good, staying suppressed, at the first poll that
    ///   sees its state ended;
    /// - waits while the flap guard, quiet hours, or a per-job snooze still
    ///   apply to it;
    /// - is otherwise delivered and recorded as delivered now, unless its
    ///   array is over the rate limit, which drops it like any other alert.
    fn release_deferred(
        &mut self,
        observed: &ObservedStates,
        is_quiet: &dyn Fn(&AlertEvent) -> bool,
        is_snoozed: &dyn Fn(&AlertEvent, &str) -> bool,
        now_unix: u64,
        report: &mut DispatchReport,
    ) -> Vec<(String, AlertEvent)> {
        let held_back: Vec<usize> = (0..self.lines.len())
            .filter(|&index| self.lines[index].entry.deferred.is_some())
            .collect();
        let mut to_send = Vec::new();
        for index in held_back {
            let entry = &self.lines[index].entry;
            let Some(ev) = entry.deferred.clone() else {
                continue;
            };
            let subject = entry.subject.clone();
            if observed.is_unobserved(&subject) {
                continue;
            }
            let still_true = observed.holds(&subject, &ev.kind);
            if still_true
                && (self.is_flapping(&ev, &subject, now_unix)
                    || is_quiet(&ev)
                    || is_snoozed(&ev, &subject))
            {
                continue;
            }
            let rate_limited = still_true && self.array_limit_reached(&ev, now_unix);
            let line = &mut self.lines[index];
            line.on_disk = None;
            line.entry.deferred = None;
            self.changed = true;
            if !still_true {
                continue;
            }
            if rate_limited {
                line.entry.suppressed = Some(ARRAY_RATE_LIMIT_REACHED.to_string());
                report.rate_limited_events += 1;
            } else {
                line.entry.suppressed = None;
                line.entry.ts_unix = now_unix;
                report.deferred_delivered_events += 1;
                to_send.push((line.entry.dedup_key.clone(), ev));
            }
        }
        to_send
    }

    /// Replaces the ledger file atomically (owner-only temp file, fsync,
    /// rename) with every entry not older than [`LEDGER_RETENTION_SECONDS`].
    fn rewrite(&self, state_dir: &Path, now_unix: u64) -> Result<()> {
        let mut out = String::new();
        for line in &self.lines {
            if now_unix.saturating_sub(line.entry.ts_unix) > LEDGER_RETENTION_SECONDS {
                continue;
            }
            match &line.on_disk {
                Some(raw) => out.push_str(raw),
                None => out.push_str(&serde_json::to_string(&line.entry)?),
            }
            out.push('\n');
        }
        write_private_atomic(state_dir, LEDGER_FILE, out.as_bytes())
    }
}

/// For every array with more than one alert among `events`, keyed by
/// (cluster scope, array master ID), a tally of what its tasks did, urgent
/// outcomes first: `array 501: 1 failed, 9 completed`. Added to each alert
/// of that array, so whichever one reaches the user tells the whole story.
fn array_tallies(events: &[AlertEvent]) -> BTreeMap<(String, String), String> {
    let mut groups: BTreeMap<(String, String), BTreeMap<&str, usize>> = BTreeMap::new();
    for ev in events {
        if let Some(master) = ev.array_master_id.as_deref() {
            *groups
                .entry((ev.scope().to_string(), master.to_string()))
                .or_default()
                .entry(ev.kind.as_str())
                .or_default() += 1;
        }
    }
    const ORDER: [(&str, &str); 6] = [
        ("job.failed", "failed"),
        ("job.needs_action", "need action"),
        ("job.degraded", "degraded"),
        ("job.completed", "completed"),
        ("job.ready", "ready"),
        ("job.recovered", "recovered"),
    ];
    groups
        .into_iter()
        .filter(|(_, kinds)| kinds.values().sum::<usize>() > 1)
        .map(|((scope, master), kinds)| {
            let parts: Vec<String> = ORDER
                .iter()
                .filter_map(|(kind, label)| kinds.get(kind).map(|n| format!("{n} {label}")))
                .collect();
            (
                (scope, master.clone()),
                format!("array {master}: {}", parts.join(", ")),
            )
        })
        .collect()
}

/// Alert kinds that only confirm what the user set in motion or expects: a
/// job's services came up, a cluster is signed in again. A burst leads with
/// one of them only when it holds nothing else (see [`coalesce`]), and the
/// macOS app posts no native banner for them (`BannerAlert.kindsWithoutBanner`
/// in `Models.swift`). The two rules belong together: a burst the app shows
/// no banner for then never stands for an alert it would have shown.
const CONFIRMING_ALERT_KINDS: [&str; 2] = ["job.ready", "session.reconnected"];

/// Collapses a burst into its most important alert and appends how many
/// other alerts it stands for. The most important alert is the newest urgent
/// one, else the newest that is more than a confirmation
/// ([`CONFIRMING_ALERT_KINDS`]), else the newest.
fn coalesce(mut burst: Vec<(String, AlertEvent)>) -> Vec<(String, AlertEvent)> {
    let Some(newest) = burst.len().checked_sub(1) else {
        return burst;
    };
    let pick = burst
        .iter()
        .rposition(|(_, ev)| ev.urgent)
        .or_else(|| {
            burst
                .iter()
                .rposition(|(_, ev)| !CONFIRMING_ALERT_KINDS.contains(&ev.kind.as_str()))
        })
        .unwrap_or(newest);
    let (key, mut ev) = burst.remove(pick);
    ev.body = format!("{} (+{} more)", ev.body, burst.len());
    vec![(key, ev)]
}

/// Execution context for one [`dispatch_alerts`] invocation.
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

/// Records every new event in `notifications-ledger.jsonl` **before**
/// dispatching to the configured sinks, and delivers alerts that earlier
/// dispatches held back. The ledger is read, changed, and replaced under an
/// exclusive advisory lock, rewritten atomically, fsynced, and
/// pruned of entries older than [`LEDGER_RETENTION_SECONDS`].
///
/// An event whose dedup key is already in the ledger is skipped without a
/// new entry. Every other event is recorded, and reaches no sink (its entry
/// names the first reason that applies) when it is
/// 1. a quiet recovery: `job.recovered` and `session.reconnected` are
///    announced only when the last thing the sinks heard about the job or
///    session was a problem, that is, when the newest delivered alert among
///    the kinds that open their episode (`job.degraded` /
///    `job.needs_action`, `session.sign_in_required`) and their own kind is
///    one that opens it;
/// 2. snoozed: a non-urgent job alert while the job has an active snooze in
///    `brain-state.json` or the snapshot;
/// 3. flapping: a non-urgent `job.degraded` / `job.recovered` while an alert
///    of the same kind for the same job was delivered less than
///    [`FLAP_COOLDOWN_SECONDS`] ago;
/// 4. non-urgent during quiet hours; or
/// 5. over the array rate limit (`<= 3/min` per array master on that cluster).
///
/// Alerts are edge-triggered, so an alert that reports a lasting state
/// (`job.degraded`, `job.completed`, `job.ready`, `job.recovered`,
/// `session.sign_in_required`) and is held back by 3 or 4 would otherwise
/// never be heard. Its entry keeps the alert, and every later dispatch
/// checks it against `observed`, the states of the poll being dispatched: it
/// is delivered by the first dispatch after the flap guard, quiet hours, and
/// snooze stopped applying, provided the state still holds, and dropped for
/// good by the first dispatch that sees the state ended (the matching recovery
/// then stays quiet under 1). Each such alert is delivered at most once.
///
/// A held-back recovery is such an alert: a problem was the last thing heard
/// (1 would have ended it otherwise), so it is delivered once the job is seen
/// running normally outside quiet hours, and dropped when the job degraded
/// again or ended first. A held-back `session.reconnected` is not kept.
///
/// A burst coalesces into one alert (`+N more`) that leads with its most
/// important alert: every alert of a poll after a wake-up
/// (`wake_coalesce`), every poll that delivers more than one held-back alert,
/// and any simultaneous burst exceeding [`MAX_TRANSITIONS`].
///
/// Alerts not already delivered directly by the macOS desktop sink are
/// returned in [`DispatchReport::released_alerts`] for the macOS app.
pub fn dispatch_alerts(
    ctx: &DispatchContext<'_>,
    events: &[AlertEvent],
    observed: &ObservedStates,
) -> Result<DispatchReport> {
    let (report, _) = dispatch_alerts_inner(ctx, events, observed, SinkTimeouts::default())?;
    Ok(report)
}

struct PreparedDispatch {
    batch: Vec<(String, AlertEvent)>,
    report: DispatchReport,
    next_deferred_release_unix: Option<u64>,
}

fn prepare_dispatch_batch(
    ctx: &DispatchContext<'_>,
    events: &[AlertEvent],
    observed: &ObservedStates,
) -> Result<PreparedDispatch> {
    let DispatchContext {
        state_dir,
        quiet,
        minute_of_day,
        now_unix,
        wake_coalesce,
        ..
    } = *ctx;
    ensure_private_dir(state_dir)?;
    let ledger_path = state_dir.join(LEDGER_FILE);
    let mut snoozed = observed.snoozed_until.clone();
    let persisted_seen = load_seen_state(state_dir);
    for (card_key, until) in persisted_seen.snoozed_jobs_until_unix {
        if until > now_unix {
            let subject = format!("job:{card_key}");
            snoozed
                .entry(subject)
                .and_modify(|cur| *cur = (*cur).max(until))
                .or_insert(until);
        }
    }

    let mut report = DispatchReport::default();
    let (to_send, next_deferred_release_unix) = {
        // Held until the ledger is replaced; the sinks run without it.
        let _lock = LedgerLock::acquire(state_dir)?;
        let mut ledger = Ledger::read(&ledger_path)?;
        let is_quiet = |ev: &AlertEvent| !ev.urgent && is_quiet_minute(quiet, minute_of_day);
        let is_snoozed = |ev: &AlertEvent, subject: &str| {
            !ev.urgent && snoozed.get(subject).is_some_and(|&until| until > now_unix)
        };
        let new = ledger.record_new(events, &is_quiet, &is_snoozed, now_unix, &mut report);
        // Held-back alerts are older than this poll's events, so they go first.
        let mut to_send =
            ledger.release_deferred(observed, &is_quiet, &is_snoozed, now_unix, &mut report);
        to_send.extend(new);
        let next_deferred =
            ledger.next_deferred_release_unix(quiet, minute_of_day, &snoozed, now_unix);
        if ledger.changed {
            // Ledger-first: persist and fsync BEFORE dispatching to any external sink.
            ledger.rewrite(state_dir, now_unix)?;
        }
        (to_send, next_deferred)
    };

    let burst =
        wake_coalesce || report.deferred_delivered_events > 1 || to_send.len() > MAX_TRANSITIONS;
    let dispatch_batch = if burst && to_send.len() > 1 {
        coalesce(to_send)
    } else {
        to_send
    };
    Ok(PreparedDispatch {
        batch: dispatch_batch,
        report,
        next_deferred_release_unix,
    })
}

fn pre_sink_banner_alerts(
    dispatch_batch: &[(String, AlertEvent)],
    now_unix: u64,
) -> Vec<BannerAlert> {
    dispatch_batch
        .iter()
        .map(|(raw_key, raw_ev)| {
            let ev = sanitize_alert_event(raw_ev);
            let key = sanitize_remote_text(raw_key);
            released_alert(&key, &ev, &ev.title, &ev.body, now_unix, Vec::new())
        })
        .collect()
}

fn deliver_dispatch_batch(
    dispatch_batch: Vec<(String, AlertEvent)>,
    ctx: &DispatchContext<'_>,
    timeouts: SinkTimeouts,
    report: &mut DispatchReport,
) -> Result<()> {
    let DispatchContext {
        sinks,
        now_unix,
        bins,
        ..
    } = *ctx;
    let SinkTimeouts {
        sink: sink_timeout,
        ntfy: ntfy_timeout,
    } = timeouts;
    for (raw_key, raw_ev) in dispatch_batch {
        report.dispatched_events += 1;
        // Neutral text for every sink and every field: no control or bidi
        // characters, so no terminal escape, env injection, or HTTP header
        // injection can reach any external process.
        let ev = sanitize_alert_event(&raw_ev);
        let key = sanitize_remote_text(&raw_key);
        let title = ev.title.as_str();
        let body = ev.body.as_str();

        let mut macos_desktop_delivered = false;
        if sinks.macos {
            // terminal-notifier reads option values through `NSUserDefaults`,
            // which misreads a value that starts with `-`, `[`, `(`, `{`, or
            // `"`. It strips one leading backslash from every value, so the
            // prefix makes any text unambiguous without changing what is shown.
            let mut tn = Command::new(&bins.terminal_notifier);
            tn.args([
                "-title",
                &format!("\\{title}"),
                "-message",
                &format!("\\{body}"),
                "-group",
                &key,
                "-sender",
                "com.apple.Terminal",
            ]);
            let sent = run_command_with_timeout(tn, None, false, sink_timeout)
                .is_ok_and(|out| !out.timed_out && out.status.is_some_and(|s| s.success()));
            if sent {
                macos_desktop_delivered = true;
            } else {
                let script = "on run argv\ndisplay notification (item 2 of argv) with title (item 1 of argv)\nend run";
                let mut osa = Command::new(&bins.osascript);
                osa.args(["-e", script, "--", title, body]);
                macos_desktop_delivered = run_command_with_timeout(osa, None, false, sink_timeout)
                    .is_ok_and(|out| !out.timed_out && out.status.is_some_and(|s| s.success()));
            }
            report.sink_invocations += 1;
        }
        // A sink that cannot take the alert is named on stderr and in the
        // released alert, never skipped silently.
        let mut failed_sinks: Vec<String> = Vec::new();
        let mut sink_result = |sink: &str, result: std::io::Result<TimedOutput>| {
            let problem = match result {
                Ok(out) if out.timed_out => Some("timed out".to_string()),
                Ok(out) if out.status.is_some_and(|s| s.success()) => None,
                Ok(out) => Some(format!(
                    "exited with {}",
                    out.status
                        .and_then(|s| s.code())
                        .map_or_else(|| "a signal".to_string(), |c| c.to_string())
                )),
                Err(err) => Some(format!("could not start: {err}")),
            };
            if let Some(problem) = problem {
                eprintln!("hpc-compose-bar: alert sink {sink} {problem}");
                failed_sinks.push(sink.to_string());
            }
        };

        if sinks.terminal {
            // `display-message` expands `#` formats (`#(…)` runs a command)
            // and `%` time conversions; `--` keeps a message that starts with
            // `-` from being read as an option.
            let message = escape_tmux_text(&format!("{title}: {body}"));
            let mut tmux = Command::new(&bins.tmux);
            tmux.args(["display-message", "--", &message]);
            sink_result(
                "tmux",
                run_command_with_timeout(tmux, None, false, sink_timeout),
            );
            report.sink_invocations += 1;
        }

        if sinks.linux_notify {
            // Notification servers render notify-send text as Pango markup;
            // `--` keeps a title that starts with `-` from being an option.
            let urgency = if ev.urgent { "critical" } else { "normal" };
            let mut ns = Command::new(&bins.notify_send);
            ns.args([
                "--app-name=hpc-compose-bar",
                &format!("--urgency={urgency}"),
                "--",
                &escape_pango_markup(title),
                &escape_pango_markup(body),
            ]);
            sink_result(
                "notify-send",
                run_command_with_timeout(ns, None, false, sink_timeout),
            );
            report.sink_invocations += 1;
        }

        if let Some(url) = sinks.ntfy_url.as_deref()
            && validate_ntfy_url(url).is_ok()
        {
            let priority = if ev.urgent { "high" } else { "default" };
            // Pass URL, headers, and body via `--config -` on stdin so private
            // ntfy topic URLs/tokens never appear in `ps` / `/proc/<pid>/cmdline`,
            // and use `data-raw` so a leading `@` never reads a local file.
            let curl_cfg = format!(
                "url = {}\nheader = {}\nheader = {}\nheader = {}\ndata-raw = {}\n",
                curl_config_quote(url.trim()),
                curl_config_quote(&format!("Title: {title}")),
                curl_config_quote(&format!("Priority: {priority}")),
                curl_config_quote(&format!("X-Tag: {key}")),
                curl_config_quote(body),
            );
            let mut curl = Command::new(&bins.curl);
            curl.args([
                "--proto",
                "=https",
                "--tlsv1.2",
                "--max-time",
                NTFY_TIMEOUT_SECONDS,
                "-fsS",
                "-X",
                "POST",
                "--config",
                "-",
            ]);
            sink_result(
                "ntfy",
                run_command_with_timeout(curl, Some(curl_cfg.as_bytes()), false, ntfy_timeout),
            );
            report.sink_invocations += 1;
        }

        if let Some(hook) = sinks.shell_hook.as_ref()
            && let Some((prog, fixed_args)) = hook.split_first()
        {
            let payload = serde_json::to_string(&ev)?;
            let mut cmd = Command::new(prog);
            cmd.args(fixed_args)
                .env("HPC_COMPOSE_ALERT_JOB_ID", &ev.job_id)
                .env("HPC_COMPOSE_ALERT_PROFILE", &ev.profile)
                .env("HPC_COMPOSE_ALERT_KIND", &ev.kind)
                .env("HPC_COMPOSE_ALERT_DEDUP_KEY", &key);
            let result =
                run_command_with_timeout(cmd, Some(payload.as_bytes()), false, sink_timeout);
            if result.is_ok() {
                report.sink_invocations += 1;
            }
            sink_result("shell_hook", result);
        }
        if sinks.macos && !macos_desktop_delivered {
            // The macOS app may still post it from `banner_alerts`.
            eprintln!("hpc-compose-bar: alert sink macos could not post the notification");
            failed_sinks.push("macos".to_string());
        }
        // Only hand the alert to `snapshot.banner_alerts` (the macOS menu-bar
        // app's native banner feed) when this poll did NOT already deliver a
        // macOS desktop notification directly, preventing duplicate banners.
        if !macos_desktop_delivered {
            report.released_alerts.push(released_alert(
                &key,
                &ev,
                title,
                body,
                now_unix,
                failed_sinks,
            ));
        }
    }
    Ok(())
}

fn dispatch_alerts_inner(
    ctx: &DispatchContext<'_>,
    events: &[AlertEvent],
    observed: &ObservedStates,
    timeouts: SinkTimeouts,
) -> Result<(DispatchReport, Option<u64>)> {
    let PreparedDispatch {
        batch: dispatch_batch,
        mut report,
        next_deferred_release_unix,
    } = prepare_dispatch_batch(ctx, events, observed)?;
    deliver_dispatch_batch(dispatch_batch, ctx, timeouts, &mut report)?;
    Ok((report, next_deferred_release_unix))
}

fn dispatch_poll_alerts_with_schedule(
    ctx: &PollAlertContext<'_>,
    outcome: &PollOutcome,
) -> Result<(DispatchReport, Option<u64>)> {
    let events: Vec<AlertEvent> = outcome
        .new_transitions
        .iter()
        .map(alert_event_from_transition)
        .chain(
            outcome
                .new_session_transitions
                .iter()
                .map(alert_event_from_session_transition),
        )
        .collect();
    let quiet = QuietHoursConfig {
        enabled: ctx.config.quiet_hours.enabled && ctx.local_minute.is_some(),
        ..ctx.config.quiet_hours.clone()
    };
    let effective_sinks = sinks_for_poll(&ctx.config.notifications, ctx.desktop);
    let dispatch_ctx = DispatchContext {
        state_dir: ctx.state_dir,
        sinks: &effective_sinks,
        quiet: &quiet,
        minute_of_day: ctx.local_minute.unwrap_or(0),
        now_unix: outcome.snapshot.generated_at_unix,
        wake_coalesce: outcome.snapshot.coalesced_wake_events > 0,
        bins: ctx.bins,
    };
    dispatch_alerts_inner(
        &dispatch_ctx,
        &events,
        &ObservedStates::from_snapshot(&outcome.snapshot),
        SinkTimeouts::default(),
    )
}

/// Sends the alerts of one poll through [`dispatch_alerts`]: the job and
/// cluster sign-in transitions the poll newly detected, plus earlier alerts
/// that were held back and can be delivered now. It must run after every
/// poll, including one without new transitions, because that is when
/// held-back alerts are settled.
///
/// `ctx.local_minute` is the local minute of day (see [`local_minute_of_day`]).
/// Without a clock reading quiet hours cannot be evaluated, so alerts are
/// delivered rather than held back. With `ctx.desktop = false` the desktop
/// sinks are skipped (see [`sinks_for_poll`]).
pub fn dispatch_poll_alerts(
    ctx: &PollAlertContext<'_>,
    outcome: &PollOutcome,
) -> Result<DispatchReport> {
    let (report, _) = dispatch_poll_alerts_with_schedule(ctx, outcome)?;
    Ok(report)
}

fn merge_pending_job_transitions(
    pending: &[AlertTransition],
    new: &[AlertTransition],
    now_unix: u64,
) -> Vec<AlertTransition> {
    let mut out = Vec::new();
    for t in pending.iter().chain(new.iter()) {
        if now_unix.saturating_sub(t.at_unix) >= TRANSITION_RETENTION_SECONDS {
            continue;
        }
        let cluster = t.cluster_key();
        let dup = out.iter().any(|existing: &AlertTransition| {
            existing.cluster_key() == cluster
                && existing.job_id == t.job_id
                && existing.kind == t.kind
                && existing.at_unix == t.at_unix
        });
        if !dup {
            out.push(t.clone());
        }
    }
    if out.len() > MAX_PENDING_TRANSITIONS {
        let drop_n = out.len() - MAX_PENDING_TRANSITIONS;
        out.drain(0..drop_n);
    }
    out
}

fn merge_pending_session_transitions(
    pending: &[SessionTransition],
    new: &[SessionTransition],
    now_unix: u64,
) -> Vec<SessionTransition> {
    let mut out = Vec::new();
    for s in pending.iter().chain(new.iter()) {
        if now_unix.saturating_sub(s.at_unix) >= TRANSITION_RETENTION_SECONDS {
            continue;
        }
        let dup = out.iter().any(|existing: &SessionTransition| {
            existing.profile == s.profile
                && existing.login_host == s.login_host
                && existing.kind == s.kind
                && existing.at_unix == s.at_unix
        });
        if !dup {
            out.push(s.clone());
        }
    }
    if out.len() > MAX_PENDING_TRANSITIONS {
        let drop_n = out.len() - MAX_PENDING_TRANSITIONS;
        out.drain(0..drop_n);
    }
    out
}

/// Dispatches the alerts of one poll (see [`dispatch_poll_alerts`]) and
/// records the alerts the ledger released as `banner_alerts` (plus any
/// `next_deferred_release_unix` wake-up timestamp) in `outcome.snapshot` and
/// `snapshot.json` under an exclusive [`StateLock`].
///
/// If the ledger dispatch fails transiently, the poll's transitions are
/// preserved in `brain-state.json` so the next poll replays them cleanly on
/// recovery without losing alerts, while leaving `snapshot.json` intact.
pub fn dispatch_and_record_poll_alerts(
    ctx: &PollAlertContext<'_>,
    outcome: &mut PollOutcome,
) -> Result<DispatchReport> {
    let lock = StateLock::acquire(ctx.state_dir)?;
    dispatch_and_record_poll_alerts_with_lock(ctx, outcome, &lock)
}

/// Same as [`dispatch_and_record_poll_alerts`], reusing an already-held
/// [`StateLock`] from the caller (such as `hpc-compose-bar poll`).
///
/// Persists `banner_alerts` (and any updated `next_deferred_release_unix`) to
/// `snapshot.json` BEFORE invoking slow external webhook/command sinks
/// (`tmux`, `notify-send`, `ntfy`, `shell_hook`) whenever the macOS desktop
/// sink is not taking the alert directly, so a process kill mid-sink can never
/// permanently drop banner alerts after their ledger keys were recorded.
pub fn dispatch_and_record_poll_alerts_with_lock(
    ctx: &PollAlertContext<'_>,
    outcome: &mut PollOutcome,
    _lock: &StateLock,
) -> Result<DispatchReport> {
    let PollAlertContext {
        config,
        state_dir,
        local_minute,
        desktop,
        bins,
    } = *ctx;
    let now_unix = outcome.snapshot.generated_at_unix;
    let mut seen = load_seen_state(state_dir);
    let combined_jobs = merge_pending_job_transitions(
        &seen.pending_transitions,
        &outcome.new_transitions,
        now_unix,
    );
    let combined_sessions = merge_pending_session_transitions(
        &seen.pending_session_transitions,
        &outcome.new_session_transitions,
        now_unix,
    );
    let events: Vec<AlertEvent> = combined_jobs
        .iter()
        .map(alert_event_from_transition)
        .chain(
            combined_sessions
                .iter()
                .map(alert_event_from_session_transition),
        )
        .collect();
    let quiet = QuietHoursConfig {
        enabled: config.quiet_hours.enabled && local_minute.is_some(),
        ..config.quiet_hours.clone()
    };
    let effective_sinks = sinks_for_poll(&config.notifications, desktop);
    let observed = ObservedStates::from_snapshot(&outcome.snapshot);
    let dispatch_ctx = DispatchContext {
        state_dir,
        sinks: &effective_sinks,
        quiet: &quiet,
        minute_of_day: local_minute.unwrap_or(0),
        now_unix,
        wake_coalesce: outcome.snapshot.coalesced_wake_events > 0,
        bins,
    };

    let PreparedDispatch {
        batch: dispatch_batch,
        mut report,
        next_deferred_release_unix: next_deferred,
    } = match prepare_dispatch_batch(&dispatch_ctx, &events, &observed) {
        Ok(res) => res,
        Err(err) => {
            if !combined_jobs.is_empty() || !combined_sessions.is_empty() {
                seen.pending_transitions = combined_jobs;
                seen.pending_session_transitions = combined_sessions;
                let _ = save_seen_state(state_dir, &seen);
            }
            return Err(err);
        }
    };

    if !seen.pending_transitions.is_empty() || !seen.pending_session_transitions.is_empty() {
        seen.pending_transitions.clear();
        seen.pending_session_transitions.clear();
        let _ = save_seen_state(state_dir, &seen);
    }

    let earlier_alerts = outcome.snapshot.banner_alerts.clone();
    let earlier_schedule = outcome.snapshot.next_deferred_release_unix;
    let schedule_changed = earlier_schedule != next_deferred;

    // Persist `banner_alerts` and deferred-release schedule to `snapshot.json`
    // BEFORE running slow external sinks when the macOS desktop sink is off.
    let pre_sink_alerts = if !effective_sinks.macos {
        pre_sink_banner_alerts(&dispatch_batch, now_unix)
    } else {
        Vec::new()
    };
    let mut wrote_pre_sink = false;
    let mut pre_sink_write_err: Option<anyhow::Error> = None;
    if (!pre_sink_alerts.is_empty() || schedule_changed) && !effective_sinks.macos {
        let snapshot = &mut outcome.snapshot;
        if !pre_sink_alerts.is_empty() {
            snapshot.banner_alerts =
                retain_banner_alerts(&pre_sink_alerts, &earlier_alerts, now_unix);
        }
        snapshot.next_deferred_release_unix = next_deferred;
        match write_snapshot_atomic(state_dir, snapshot) {
            Ok(()) => wrote_pre_sink = true,
            Err(err) => {
                snapshot.banner_alerts = earlier_alerts.clone();
                snapshot.next_deferred_release_unix = earlier_schedule;
                pre_sink_write_err = Some(err);
            }
        }
    }

    deliver_dispatch_batch(
        dispatch_batch,
        &dispatch_ctx,
        SinkTimeouts::default(),
        &mut report,
    )?;

    let alerts_changed = !report.released_alerts.is_empty();
    let need_final_write = if wrote_pre_sink {
        report.released_alerts != pre_sink_alerts
    } else {
        alerts_changed || schedule_changed
    };
    if need_final_write {
        let snapshot = &mut outcome.snapshot;
        if alerts_changed {
            snapshot.banner_alerts =
                retain_banner_alerts(&report.released_alerts, &earlier_alerts, now_unix);
        } else {
            snapshot.banner_alerts = earlier_alerts.clone();
        }
        snapshot.next_deferred_release_unix = next_deferred;
        if let Err(err) = write_snapshot_atomic(state_dir, snapshot) {
            snapshot.banner_alerts = earlier_alerts;
            snapshot.next_deferred_release_unix = earlier_schedule;
            return Err(
                err.context("the alerts were sent, but snapshot.json could not record them")
            );
        }
    } else if let Some(err) = pre_sink_write_err {
        return Err(err.context("the alerts were sent, but snapshot.json could not record them"));
    }

    Ok(report)
}

/// Validates that `job_root` is a safe directory path for writing
/// `annotations.jsonl`: non-empty, free of control characters and `..`
/// traversal components, and (if already present) a real directory rather than
/// a symlink or non-directory entry. Returns `true` if `job_root` already
/// exists on disk.
fn validate_snooze_job_root(job_root: &Path) -> Result<bool> {
    if job_root.as_os_str().is_empty() {
        bail!("job_root must not be empty");
    }
    if job_root.to_string_lossy().chars().any(char::is_control) {
        bail!("job_root contains control characters");
    }
    if job_root
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        bail!(
            "job_root {} must not contain '..' path traversal components",
            job_root.display()
        );
    }
    let normalized: PathBuf = job_root.components().collect();
    match fs::symlink_metadata(&normalized) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                bail!("refusing to follow symlink job_root {}", job_root.display());
            }
            if !meta.file_type().is_dir() {
                bail!("job_root {} is not a directory", job_root.display());
            }
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => {
            Err(err).with_context(|| format!("failed to inspect job_root {}", job_root.display()))
        }
    }
}

/// Appends a non-authoritative `snooze` record to `<job_root>/annotations.jsonl`
/// matching `schema/annotations.schema.json` (version 1).
///
/// Validates `job_id` and `job_root`, refuses symlinks and non-regular files,
/// creates/tightens `annotations.jsonl` to owner-only `0o600` permissions, and
/// serializes appends under an exclusive advisory `flock`.
pub fn record_snooze_annotation(
    job_root: &Path,
    job_id: &str,
    now_unix: u64,
    snooze_until_unix: u64,
) -> Result<()> {
    validate_job_id(job_id)?;
    let job_root_exists = validate_snooze_job_root(job_root)?;
    if !job_root_exists {
        ensure_private_dir(job_root)?;
    }

    let ann_path = job_root.join("annotations.jsonl");
    match fs::symlink_metadata(&ann_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                bail!(
                    "refusing to append snooze annotation through symlink {}",
                    ann_path.display()
                );
            }
            if !meta.file_type().is_file() {
                bail!(
                    "refusing to append snooze annotation to non-regular path {}",
                    ann_path.display()
                );
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err).with_context(|| format!("failed to inspect {}", ann_path.display()));
        }
    }

    let rec = serde_json::json!({
        "schema_version": 1,
        "id": format!("snooze-{job_id}-{now_unix}"),
        "created_at_unix": now_unix,
        "author": "hpc-compose-bar",
        "kind": "snooze",
        "summary": "Operator snoozed ambient alerts for this job.",
        "provenance": "declared",
        "snooze_until_unix": snooze_until_unix,
    });
    let mut line = serde_json::to_string(&rec)?;
    line.push('\n');

    let mut f = open_private_append(&ann_path)
        .with_context(|| format!("failed to open {}", ann_path.display()))?;
    lock_file_exclusive(&f, &ann_path, "annotations lock")?;
    let meta = f
        .metadata()
        .with_context(|| format!("failed to inspect open {}", ann_path.display()))?;
    if !meta.file_type().is_file() {
        bail!(
            "refusing to append snooze annotation to non-regular file {}",
            ann_path.display()
        );
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        f.set_permissions(fs::Permissions::from_mode(0o600))
            .with_context(|| format!("failed to set 0600 permissions on {}", ann_path.display()))?;
    }
    f.write_all(line.as_bytes()).with_context(|| {
        format!(
            "failed to append snooze annotation to {}",
            ann_path.display()
        )
    })?;
    f.sync_data()
        .with_context(|| format!("failed to sync {}", ann_path.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{
        Freshness, TRANSITION_RETENTION_SECONDS, demo_snapshot, detect_session_transitions,
        detect_transitions, job_card_key, read_snapshot,
    };
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::sync::mpsc;
    use std::time::Instant;

    /// Writes an executable test script at `path`.
    ///
    /// On macOS, executing a newly created `0o755` script triggers per-inode
    /// `syspolicyd` scanning. Caching one `0o755` trampoline per shell
    /// interpreter under a user-private temp directory, storing `body` in
    /// `<path>.body` (`0o644`), and hardlinking (or symlinking) the cached
    /// trampoline to `path` avoids that per-script latency across test runs.
    fn write_test_script(path: &Path, body: &str) {
        #[cfg(target_os = "macos")]
        {
            if try_write_macos_trampoline_script(path, body) {
                return;
            }
        }
        let _ = fs::remove_file(path);
        fs::write(path, body).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[cfg(target_os = "macos")]
    fn try_write_macos_trampoline_script(path: &Path, body: &str) -> bool {
        use std::sync::atomic::{AtomicU64, Ordering};

        static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

        let (trampoline_name, trampoline_body) = if body.starts_with("#!/bin/sh\n") {
            ("tramp-sh", "#!/bin/sh\nexec /bin/sh \"$0.body\" \"$@\"\n")
        } else if body.starts_with("#!/bin/bash\n") {
            (
                "tramp-bin-bash",
                "#!/bin/sh\nexec /bin/bash \"$0.body\" \"$@\"\n",
            )
        } else if body.starts_with("#!/usr/bin/env bash\n") {
            (
                "tramp-env-bash",
                "#!/bin/sh\nexec /usr/bin/env bash \"$0.body\" \"$@\"\n",
            )
        } else {
            return false;
        };

        let cache_dir = std::env::temp_dir().join("hpc-compose-test-trampolines-v1");
        if fs::create_dir_all(&cache_dir).is_err() {
            return false;
        }
        if !fs::symlink_metadata(&cache_dir)
            .map(|meta| meta.is_dir())
            .unwrap_or(false)
        {
            return false;
        }
        if fs::set_permissions(&cache_dir, fs::Permissions::from_mode(0o700)).is_err() {
            return false;
        }

        let trampoline_path = cache_dir.join(trampoline_name);
        if fs::symlink_metadata(&trampoline_path).is_err() {
            let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let tmp_path = cache_dir.join(format!(
                ".{trampoline_name}.tmp.{}.{seq}",
                std::process::id()
            ));
            if fs::write(&tmp_path, trampoline_body).is_err()
                || fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o755)).is_err()
            {
                let _ = fs::remove_file(&tmp_path);
                return false;
            }
            match fs::hard_link(&tmp_path, &trampoline_path) {
                Ok(()) => {
                    let _ = fs::remove_file(&tmp_path);
                }
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                    let _ = fs::remove_file(&tmp_path);
                }
                Err(_) => {
                    if fs::rename(&tmp_path, &trampoline_path).is_err() {
                        let _ = fs::remove_file(&tmp_path);
                        return false;
                    }
                }
            }
        }

        let mut body_os = path.as_os_str().to_os_string();
        body_os.push(".body");
        let body_path = PathBuf::from(body_os);
        if fs::write(&body_path, body).is_err()
            || fs::set_permissions(&body_path, fs::Permissions::from_mode(0o644)).is_err()
        {
            let _ = fs::remove_file(&body_path);
            return false;
        }

        let _ = fs::remove_file(path);
        if fs::hard_link(&trampoline_path, path).is_ok()
            || std::os::unix::fs::symlink(&trampoline_path, path).is_ok()
        {
            return true;
        }
        let _ = fs::remove_file(&body_path);
        false
    }

    /// Fake sink binary that logs `name:arguments` on one line per call.
    fn write_recorder(dir: &Path, name: &str, log_path: &Path) -> String {
        let bin = dir.join(name);
        let script = format!(
            "#!/bin/sh\nprintf '%s:%s\\n' '{}' \"$*\" >> '{}'\n",
            name,
            log_path.display()
        );
        write_test_script(&bin, &script);
        bin.display().to_string()
    }

    /// Fake sink binary that logs each argument on its own line, so an
    /// argument containing a newline would show up as an extra line.
    fn write_arg_recorder(dir: &Path, name: &str) -> (String, PathBuf) {
        let bin = dir.join(name);
        let log = dir.join(format!("{name}.args"));
        let script = format!(
            "#!/bin/sh\nfor arg in \"$@\"; do printf '%s\\n' \"$arg\"; done >> '{}'\n",
            log.display()
        );
        write_test_script(&bin, &script);
        (bin.display().to_string(), log)
    }

    /// Fake sink binary that logs each argument on its own line AND captures
    /// stdin into a separate file (used for `curl --config -` verification).
    fn write_arg_and_stdin_recorder(dir: &Path, name: &str) -> (String, PathBuf, PathBuf) {
        let bin = dir.join(name);
        let args_log = dir.join(format!("{name}.args"));
        let stdin_log = dir.join(format!("{name}.stdin"));
        let script = format!(
            "#!/bin/sh\nfor arg in \"$@\"; do printf '%s\\n' \"$arg\"; done >> '{}'\ncat >> '{}'\n",
            args_log.display(),
            stdin_log.display()
        );
        write_test_script(&bin, &script);
        (bin.display().to_string(), args_log, stdin_log)
    }

    /// Fake shell hook that logs the JSON payload it reads, one per line.
    fn write_stdin_recorder(dir: &Path, name: &str) -> (String, PathBuf) {
        let bin = dir.join(name);
        let log = dir.join(format!("{name}.stdin"));
        let script = format!("#!/bin/sh\n{{ cat; echo; }} >> '{}'\n", log.display());
        write_test_script(&bin, &script);
        (bin.display().to_string(), log)
    }

    fn read_lines(log: &Path) -> Vec<String> {
        fs::read_to_string(log)
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    const DAYTIME: u16 = 14 * 60;
    const NIGHT: u16 = 23 * 60;

    fn job_event(kind: &str, urgent: bool, at_unix: u64) -> AlertEvent {
        AlertEvent {
            profile: "haicore".to_string(),
            job_cluster: None,
            job_id: "4242140".to_string(),
            attempt: 0,
            kind: kind.to_string(),
            title: format!("triton-resnet50-2node {kind}"),
            body: "1 of 2 nodes reporting telemetry · job 4242140".to_string(),
            urgent,
            array_master_id: None,
            at_unix,
            login_host: None,
        }
    }

    /// `job_event` for another job, titled `"{name} {kind}"`.
    fn named_job_event(job_id: &str, name: &str, kind: &str, at_unix: u64) -> AlertEvent {
        AlertEvent {
            job_id: job_id.to_string(),
            title: format!("{name} {kind}"),
            body: format!("{name} · job {job_id}"),
            ..job_event(kind, false, at_unix)
        }
    }

    fn session_event(kind: SessionTransitionKind, at_unix: u64) -> AlertEvent {
        alert_event_from_session_transition(&SessionTransition {
            profile: "haicore".to_string(),
            login_host: "researcher@haicore.example".to_string(),
            kind,
            summary: "sign-in needed · 2 jobs not updating".to_string(),
            at_unix,
            affected_jobs: 2,
        })
    }

    /// What a poll observed when the state each of `events` reports holds
    /// and no other state does.
    fn holding(events: &[&AlertEvent]) -> ObservedStates {
        ObservedStates {
            holding: events
                .iter()
                .map(|ev| (ev.subject(), ev.kind.clone()))
                .collect(),
            unobserved: BTreeSet::new(),
            snoozed_until: BTreeMap::new(),
        }
    }

    /// Dispatches `events` at `now` under the default 22:00-07:00 quiet
    /// hours, for a poll that observed exactly the states they report.
    fn dispatch_at(
        state: &Path,
        sinks: &NotificationSinksConfig,
        minute: u16,
        now: u64,
        events: &[AlertEvent],
        bins: &SinkBinaries,
    ) -> DispatchReport {
        let quiet = QuietHoursConfig::default();
        let observed = holding(&events.iter().collect::<Vec<_>>());
        dispatch_alerts(
            &DispatchContext {
                state_dir: state,
                sinks,
                quiet: &quiet,
                minute_of_day: minute,
                now_unix: now,
                wake_coalesce: false,
                bins,
            },
            events,
            &observed,
        )
        .unwrap()
    }

    /// A state directory whose only sink is a recorded `tmux`, driven with a
    /// fake clock (`minute` of day and `now`) under the default quiet hours.
    struct Fixture {
        state: PathBuf,
        log: PathBuf,
        sinks: NotificationSinksConfig,
        bins: SinkBinaries,
        _tmp: tempfile::TempDir,
    }

    impl Fixture {
        fn new() -> Self {
            let tmp = tempfile::tempdir().unwrap();
            let log = tmp.path().join("sinks.log");
            Self {
                state: tmp.path().join("state"),
                bins: SinkBinaries {
                    tmux: write_recorder(tmp.path(), "tmux", &log),
                    ..SinkBinaries::default()
                },
                sinks: NotificationSinksConfig {
                    terminal: true,
                    ..NotificationSinksConfig::default()
                },
                log,
                _tmp: tmp,
            }
        }

        fn dispatch(
            &self,
            minute: u16,
            now: u64,
            wake_coalesce: bool,
            events: &[AlertEvent],
            observed: &ObservedStates,
        ) -> DispatchReport {
            let quiet = QuietHoursConfig::default();
            dispatch_alerts(
                &DispatchContext {
                    state_dir: &self.state,
                    sinks: &self.sinks,
                    quiet: &quiet,
                    minute_of_day: minute,
                    now_unix: now,
                    wake_coalesce,
                    bins: &self.bins,
                },
                events,
                observed,
            )
            .unwrap()
        }

        /// A poll that detected `events` and observed exactly their states.
        fn send(&self, minute: u16, now: u64, events: &[AlertEvent]) -> DispatchReport {
            let observed = holding(&events.iter().collect::<Vec<_>>());
            self.dispatch(minute, now, false, events, &observed)
        }

        /// A poll that detected nothing new and observed `observed`.
        fn poll(&self, minute: u16, now: u64, observed: &ObservedStates) -> DispatchReport {
            self.dispatch(minute, now, false, &[], observed)
        }

        /// One line per alert the sink received, oldest first.
        fn delivered(&self) -> Vec<String> {
            read_lines(&self.log)
        }
    }

    fn ledger_values(state: &Path) -> Vec<serde_json::Value> {
        fs::read_to_string(state.join(LEDGER_FILE))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn suppression_reasons(state: &Path) -> Vec<Option<String>> {
        ledger_values(state)
            .iter()
            .map(|v| v["suppressed"].as_str().map(str::to_string))
            .collect()
    }

    /// Ledger entries that still hold an alert back.
    fn waiting_entries(state: &Path) -> usize {
        ledger_values(state)
            .iter()
            .filter(|v| v.get("deferred").is_some())
            .count()
    }

    #[test]
    fn array_failure_is_delivered_before_its_completed_siblings_and_tells_their_tally() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let sinks = NotificationSinksConfig::default();
        let bins = SinkBinaries::default();
        let task = |n: u32, kind: TransitionKind, urgent: bool| {
            alert_event_from_transition(&AlertTransition {
                job_id: format!("501_{n}"),
                display_name: "sweep".to_string(),
                profile: Some("gpu".to_string()),
                remote: Some("u@login.example".to_string()),
                kind,
                summary: if urgent {
                    "OUT_OF_MEMORY · exit 137".to_string()
                } else {
                    "COMPLETED cleanly".to_string()
                },
                at_unix: 1_000,
                urgent,
            })
        };
        // Nine completions detected before the failure of task 9.
        let mut events: Vec<AlertEvent> = (0..9)
            .map(|n| task(n, TransitionKind::Completed, false))
            .collect();
        events.push(task(9, TransitionKind::Failed, true));

        let report = dispatch_at(&state, &sinks, DAYTIME, 1_000, &events, &bins);
        let released = &report.released_alerts;
        assert_eq!(released.len(), ARRAY_RATE_LIMIT, "{released:?}");
        assert_eq!(released[0].kind, "job.failed", "{released:?}");
        assert_eq!(
            released[0].body,
            "OUT_OF_MEMORY · exit 137 · job 501_9 · gpu on login.example · array 501: 1 failed, 9 completed"
        );
        assert!(released.iter().skip(1).all(|a| a.kind == "job.completed"));
        assert_eq!(report.rate_limited_events, 7);

        // Completions already delivered never use up a later failure's room.
        let later = [task(8, TransitionKind::Failed, true)];
        let report = dispatch_at(&state, &sinks, DAYTIME, 1_010, &later, &bins);
        assert_eq!(report.released_alerts.len(), 1, "{report:?}");
        assert_eq!(report.released_alerts[0].kind, "job.failed");
    }

    #[test]
    fn a_sink_that_fails_is_named_on_the_released_alert() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let failing_tmux = tmp.path().join("tmux");
        write_test_script(&failing_tmux, "#!/bin/sh\nexit 1\n");
        let bins = SinkBinaries {
            tmux: failing_tmux.display().to_string(),
            notify_send: tmp.path().join("missing-notify-send").display().to_string(),
            ..SinkBinaries::default()
        };
        let sinks = NotificationSinksConfig {
            terminal: true,
            linux_notify: true,
            ..NotificationSinksConfig::default()
        };
        let report = dispatch_at(
            &state,
            &sinks,
            DAYTIME,
            1_000,
            &[job_event("job.failed", true, 1_000)],
            &bins,
        );
        assert_eq!(report.released_alerts.len(), 1);
        assert_eq!(
            report.released_alerts[0].failed_sinks,
            ["tmux", "notify-send"]
        );
    }

    #[test]
    fn alert_reaches_all_five_sinks_once_and_a_replay_is_deduplicated() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let log = tmp.path().join("sinks.log");
        let curl_stdin = tmp.path().join("curl.stdin");
        let curl_bin = tmp.path().join("curl");
        write_test_script(
            &curl_bin,
            &format!(
                "#!/bin/sh\nprintf 'curl:%s\\n' \"$*\" >> '{}'\ncat >> '{}'\n",
                log.display(),
                curl_stdin.display()
            ),
        );
        let bins = SinkBinaries {
            terminal_notifier: write_recorder(tmp.path(), "terminal-notifier", &log),
            osascript: write_recorder(tmp.path(), "osascript", &log),
            tmux: write_recorder(tmp.path(), "tmux", &log),
            notify_send: write_recorder(tmp.path(), "notify-send", &log),
            curl: curl_bin.display().to_string(),
        };
        let hook = write_recorder(tmp.path(), "hook", &log);
        let sinks = NotificationSinksConfig {
            macos: true,
            terminal: true,
            linux_notify: true,
            ntfy_url: Some("https://ntfy.example/hpc".to_string()),
            shell_hook: Some(vec![hook, "--flag".to_string()]),
        };
        let ev = AlertEvent {
            job_id: "4242137".to_string(),
            title: "Job 4242137 failed".to_string(),
            body: "server exited 137".to_string(),
            ..job_event("job.failed", true, 1_000)
        };
        let r1 = dispatch_at(
            &state,
            &sinks,
            DAYTIME,
            1_000,
            std::slice::from_ref(&ev),
            &bins,
        );
        assert_eq!(r1.dispatched_events, 1);
        assert_eq!(r1.sink_invocations, 5);

        // Second identical dispatch is deduplicated by the fsynced ledger.
        let r2 = dispatch_at(&state, &sinks, DAYTIME, 1_010, &[ev], &bins);
        assert_eq!(r2.dispatched_events, 0);
        assert_eq!(r2.deduplicated_events, 1);

        let recorded = read_lines(&log);
        assert_eq!(recorded.len(), 5, "one call per sink: {recorded:?}");
        for sink in [
            "terminal-notifier:",
            "tmux:display-message -- Job 4242137 failed: server exited 137",
            "notify-send:",
            "curl:",
            "hook:--flag",
        ] {
            assert!(
                recorded.iter().any(|line| line.starts_with(sink)),
                "{sink} missing in {recorded:?}"
            );
        }
        let curl_line = recorded
            .iter()
            .find(|line| line.starts_with("curl:"))
            .unwrap();
        assert!(curl_line.contains("--config -"), "{curl_line}");
        assert!(
            !curl_line.contains("https://ntfy.example/hpc"),
            "ntfy URL must not appear in argv/ps: {curl_line}"
        );
        let curl_cfg = fs::read_to_string(&curl_stdin).unwrap();
        assert!(
            curl_cfg.contains("url = \"https://ntfy.example/hpc\""),
            "{curl_cfg}"
        );
        assert!(curl_cfg.contains("header = \"X-Tag:"), "{curl_cfg}");
        assert!(
            !recorded.iter().any(|line| line.starts_with("osascript:")),
            "the fallback is unused while terminal-notifier works"
        );
    }

    #[test]
    fn quiet_hours_wrap_midnight_and_terminal_escape_text_carries_no_controls() {
        let quiet = QuietHoursConfig::default();
        assert!(is_quiet_minute(&quiet, 23 * 60));
        assert!(is_quiet_minute(&quiet, 6 * 60 + 59));
        assert!(!is_quiet_minute(&quiet, 7 * 60));
        assert!(!is_quiet_minute(&quiet, 14 * 60));
        let disabled = QuietHoursConfig {
            enabled: false,
            ..QuietHoursConfig::default()
        };
        assert!(!is_quiet_minute(&disabled, 23 * 60));

        let osc = format_osc9_alert("a\x1b]b", "c\x07d;e");
        assert!(osc.starts_with("\x1b]777;notify;"));
        let inner = &osc["\x1b]777;notify;".len()..osc.len() - 1];
        assert!(!inner.chars().any(char::is_control), "{inner:?}");
        assert_eq!(inner.matches(';').count(), 1, "only the field separator");
    }

    #[test]
    fn transitions_become_distinct_ledger_events_and_desktop_sinks_can_be_skipped() {
        let base = AlertTransition {
            job_id: "4242137_3".to_string(),
            display_name: "vllm-qwen25-72b-tp4".to_string(),
            profile: Some("haicore".to_string()),
            remote: None,
            kind: TransitionKind::Failed,
            summary: "OUT_OF_MEMORY · exit 137 (SIGKILL) · vllm-server on node-01".to_string(),
            at_unix: 1_000,
            urgent: true,
        };
        let failed = alert_event_from_transition(&base);
        assert_eq!(failed.kind, "job.failed");
        assert_eq!(failed.title, "vllm-qwen25-72b-tp4 failed");
        assert!(failed.body.ends_with("· job 4242137_3 · haicore"));
        assert!(failed.urgent);
        assert_eq!(failed.array_master_id.as_deref(), Some("4242137"));
        assert_eq!(failed.at_unix, 1_000);

        let degraded = AlertTransition {
            kind: TransitionKind::Degraded,
            urgent: false,
            ..base.clone()
        };
        let needs_action = AlertTransition {
            urgent: true,
            ..degraded.clone()
        };
        let (d, n) = (
            alert_event_from_transition(&degraded),
            alert_event_from_transition(&needs_action),
        );
        assert_eq!(n.title, "vllm-qwen25-72b-tp4 needs action");
        assert_ne!(compute_dedup_key(&d), compute_dedup_key(&n));

        let recovered = alert_event_from_transition(&AlertTransition {
            kind: TransitionKind::Recovered,
            urgent: true,
            ..base.clone()
        });
        assert_eq!(recovered.kind, "job.recovered");
        assert_eq!(recovered.title, "vllm-qwen25-72b-tp4 recovered");
        assert!(!recovered.urgent, "recoveries are never urgent");

        // Episode kinds key on the episode start. Stable job keys now include
        // the host, so a legacy profile-only key cannot silence another job.
        let later = |t: &AlertTransition| {
            alert_event_from_transition(&AlertTransition {
                at_unix: 2_000,
                ..t.clone()
            })
        };
        assert_ne!(compute_dedup_key(&d), compute_dedup_key(&later(&degraded)));
        assert_ne!(
            compute_dedup_key(&n),
            compute_dedup_key(&later(&needs_action))
        );
        // A failure is an episode too: the same job failing again after it
        // ran (requeued, restarted) is a new alert, while a replay of the
        // same failure keeps its key.
        assert_ne!(compute_dedup_key(&failed), compute_dedup_key(&later(&base)));
        assert_eq!(
            compute_dedup_key(&failed),
            compute_dedup_key(&alert_event_from_transition(&base))
        );
        let legacy: String = Sha256::digest(b"haicore|4242137_3|0|job.failed")
            .iter()
            .take(12)
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_ne!(compute_dedup_key(&failed), legacy);
        let remote_job = |host: &str| {
            alert_event_from_transition(&AlertTransition {
                remote: Some(host.into()),
                ..base.clone()
            })
        };
        let (first, second) = (remote_job("cluster-a"), remote_job("cluster-b"));
        assert_eq!(first.profile, second.profile);
        assert_ne!(first.subject(), second.subject());
        assert_ne!(compute_dedup_key(&first), compute_dedup_key(&second));

        let local = AlertTransition {
            profile: None,
            job_id: "9".to_string(),
            ..base
        };
        let local = alert_event_from_transition(&local);
        assert_eq!(
            (local.profile.as_str(), local.array_master_id),
            ("local", None)
        );

        let all = NotificationSinksConfig {
            macos: true,
            terminal: true,
            linux_notify: true,
            ntfy_url: Some("https://ntfy.example/hpc".to_string()),
            shell_hook: None,
        };
        let app_poll = sinks_for_poll(&all, false);
        assert!(!app_poll.macos && !app_poll.linux_notify);
        assert!(app_poll.terminal && app_poll.ntfy_url.is_some());
        assert_eq!(sinks_for_poll(&all, true), all);
        assert_eq!(parse_hhmm("07:05"), Some(425));
        assert_eq!(parse_hhmm("24:00"), None);
    }

    #[test]
    fn degradation_recovery_and_a_later_degradation_each_alert_once() {
        let fx = Fixture::new();
        let degraded = |at| job_event("job.degraded", false, at);

        let first = fx.send(DAYTIME, 1_000, &[degraded(1_000)]);
        let second = fx.send(DAYTIME, 1_700, &[job_event("job.recovered", false, 1_700)]);
        // A new episode more than FLAP_COOLDOWN_SECONDS after the first one.
        let third = fx.send(DAYTIME, 2_400, &[degraded(2_400)]);
        assert_eq!(
            [
                first.dispatched_events,
                second.dispatched_events,
                third.dispatched_events
            ],
            [1, 1, 1]
        );
        let shown = fx.delivered();
        assert_eq!(shown.len(), 3);
        assert!(shown[1].contains("triton-resnet50-2node job.recovered"));

        let replay = fx.send(DAYTIME, 2_460, &[degraded(2_400)]);
        assert_eq!(
            (replay.dispatched_events, replay.deduplicated_events),
            (0, 1),
            "replaying the same episode stays deduplicated"
        );
        assert_eq!(suppression_reasons(&fx.state), vec![None, None, None]);
    }

    #[test]
    fn flap_guard_suppresses_quick_non_urgent_repeats_but_never_urgent_alerts() {
        let fx = Fixture::new();
        let send = |now: u64, ev: AlertEvent| fx.send(DAYTIME, now, &[ev]);

        assert_eq!(
            send(1_000, job_event("job.degraded", false, 1_000)).dispatched_events,
            1
        );
        assert_eq!(
            send(1_200, job_event("job.recovered", false, 1_200)).dispatched_events,
            1
        );
        let again = send(1_400, job_event("job.degraded", false, 1_400));
        assert_eq!(
            (again.dispatched_events, again.flap_suppressed_events),
            (0, 1)
        );
        // The recovery of a degradation nobody was told about is quiet for
        // good, which is checked before the flap guard: an alert the flap
        // guard holds back may still be delivered later.
        let recovered_again = send(1_500, job_event("job.recovered", false, 1_500));
        assert_eq!(
            (
                recovered_again.flap_suppressed_events,
                recovered_again.quiet_recovery_events
            ),
            (0, 1)
        );
        // Urgent alerts inside the cooldown window still fire, every episode.
        assert_eq!(
            send(1_550, job_event("job.needs_action", true, 1_550)).dispatched_events,
            1
        );
        assert_eq!(
            send(1_560, job_event("job.needs_action", true, 1_560)).dispatched_events,
            1
        );
        // The cooldown runs from the last degradation alert that was
        // delivered (at 1 000); the one held back at 1 400 does not extend it.
        let after_cooldown = send(1_700, job_event("job.degraded", false, 1_700));
        assert_eq!(
            (
                after_cooldown.dispatched_events,
                after_cooldown.flap_suppressed_events
            ),
            (1, 0)
        );

        assert_eq!(
            suppression_reasons(&fx.state),
            vec![
                None,
                None,
                Some("flap_guard".to_string()),
                Some("quiet_recovery".to_string()),
                None,
                None,
                None,
            ]
        );
        assert_eq!(fx.delivered().len(), 5);
        let subjects: BTreeSet<String> = ledger_values(&fx.state)
            .iter()
            .map(|v| v["subject"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            subjects,
            BTreeSet::from(["job:haicore/4242140".to_string()])
        );
    }

    #[test]
    fn degradation_held_back_by_the_flap_guard_is_delivered_once_the_cooldown_lapsed() {
        let fx = Fixture::new();
        let again = AlertEvent {
            title: "triton-resnet50-2node degraded again".to_string(),
            ..job_event("job.degraded", false, 1_400)
        };
        fx.send(DAYTIME, 1_000, &[job_event("job.degraded", false, 1_000)]);
        fx.send(DAYTIME, 1_200, &[job_event("job.recovered", false, 1_200)]);
        let held = fx.send(DAYTIME, 1_400, std::slice::from_ref(&again));
        assert_eq!(
            (held.dispatched_events, held.flap_suppressed_events),
            (0, 1)
        );
        assert_eq!(fx.delivered().len(), 2);
        let waiting = &ledger_values(&fx.state)[2];
        assert_eq!(waiting["suppressed"], "flap_guard");
        assert_eq!(waiting["deferred"]["title"], again.title.as_str());

        // The job stays degraded. One second before the cooldown of the
        // degradation alert delivered at 1 000 ends, nothing happens.
        let still_degraded = holding(&[&again]);
        assert_eq!(
            fx.poll(DAYTIME, 1_599, &still_degraded),
            DispatchReport::default()
        );
        let due = fx.poll(DAYTIME, 1_600, &still_degraded);
        assert_eq!(
            (
                due.dispatched_events,
                due.deferred_delivered_events,
                due.sink_invocations
            ),
            (1, 1, 1)
        );
        let shown = fx.delivered();
        assert_eq!(shown.len(), 3);
        assert!(shown[2].contains("degraded again"), "{shown:?}");

        // Delivered at most once, however long the job stays degraded.
        for now in [1_630, 1_660, 2_300, 90_000] {
            assert_eq!(
                fx.poll(DAYTIME, now, &still_degraded),
                DispatchReport::default()
            );
        }
        assert_eq!(fx.delivered().len(), 3);
        let ledger = ledger_values(&fx.state);
        assert_eq!(suppression_reasons(&fx.state), vec![None, None, None]);
        assert_eq!(ledger[2]["ts_unix"], 1_600, "recorded as delivered then");
        assert_eq!(waiting_entries(&fx.state), 0);

        // The degradation was announced after all, so its recovery is too.
        let recovery = fx.send(
            DAYTIME,
            90_100,
            &[job_event("job.recovered", false, 90_100)],
        );
        assert_eq!(recovery.dispatched_events, 1);
    }

    #[test]
    fn sign_in_alert_held_back_by_quiet_hours_is_delivered_in_the_morning() {
        let fx = Fixture::new();
        let sign_in = session_event(SessionTransitionKind::SignInRequired, 1_000);
        let night = fx.send(NIGHT, 1_000, std::slice::from_ref(&sign_in));
        assert_eq!(
            (night.dispatched_events, night.quiet_suppressed_events),
            (0, 1)
        );

        let needs_sign_in = holding(&[&sign_in]);
        assert_eq!(
            fx.poll(NIGHT, 1_030, &needs_sign_in),
            DispatchReport::default()
        );
        assert_eq!(
            fx.poll(6 * 60 + 59, 29_740, &needs_sign_in),
            DispatchReport::default(),
            "06:59 is still quiet"
        );
        assert!(fx.delivered().is_empty());

        let morning = fx.poll(7 * 60, 29_800, &needs_sign_in);
        assert_eq!(
            (morning.dispatched_events, morning.deferred_delivered_events),
            (1, 1)
        );
        assert_eq!(
            fx.poll(7 * 60 + 1, 29_860, &needs_sign_in),
            DispatchReport::default(),
            "delivered at most once"
        );
        let shown = fx.delivered();
        assert_eq!(shown.len(), 1);
        assert!(shown[0].contains("haicore: sign-in needed"), "{shown:?}");

        // The sign-in alert was delivered, so signing in is announced too.
        let reconnected = session_event(SessionTransitionKind::Reconnected, 30_000);
        assert_eq!(
            fx.send(DAYTIME, 30_000, &[reconnected]).dispatched_events,
            1
        );
        assert_eq!(suppression_reasons(&fx.state), vec![None, None]);
    }

    #[test]
    fn completed_and_ready_alerts_of_the_night_arrive_in_the_morning_as_one_alert() {
        let fx = Fixture::new();
        let completed = named_job_event("4242120", "tokenize", "job.completed", 1_000);
        let acknowledged = named_job_event("4242121", "acknowledged", "job.completed", 1_000);
        let ready = named_job_event("4242155", "finetune", "job.ready", 1_060);
        let all = holding(&[&completed, &acknowledged, &ready]);

        let first = fx.dispatch(
            NIGHT,
            1_000,
            false,
            &[completed.clone(), acknowledged.clone()],
            &all,
        );
        let second = fx.dispatch(NIGHT, 1_060, false, std::slice::from_ref(&ready), &all);
        assert_eq!(
            (
                first.quiet_suppressed_events,
                second.quiet_suppressed_events
            ),
            (2, 1)
        );
        assert!(fx.delivered().is_empty());
        assert_eq!(waiting_entries(&fx.state), 3);

        // By morning one completed job was acknowledged in the popover.
        let morning = fx.poll(DAYTIME, 30_000, &holding(&[&completed, &ready]));
        assert_eq!(
            (
                morning.deferred_delivered_events,
                morning.dispatched_events,
                morning.sink_invocations
            ),
            (2, 1, 1),
            "two alerts, coalesced into one"
        );
        let shown = fx.delivered();
        assert_eq!(shown.len(), 1);
        // The completion leads although "ready" is newer: a confirmation
        // never stands for an alert that says more.
        assert!(shown[0].contains("tokenize job.completed"), "{shown:?}");
        assert!(shown[0].ends_with("(+1 more)"), "{shown:?}");

        // Nothing is delivered twice, and the dropped alert stays dropped
        // even if its state were observed again.
        let replay = fx.dispatch(
            DAYTIME,
            30_030,
            false,
            &[completed, acknowledged, ready],
            &all,
        );
        assert_eq!(
            (replay.dispatched_events, replay.deduplicated_events),
            (0, 3)
        );
        assert_eq!(fx.poll(DAYTIME, 30_060, &all), DispatchReport::default());
        assert_eq!(fx.delivered().len(), 1);
        assert_eq!(
            suppression_reasons(&fx.state),
            vec![None, Some("quiet_hours".to_string()), None]
        );
        assert_eq!(waiting_entries(&fx.state), 0);
    }

    #[test]
    fn held_back_alert_is_dropped_when_its_state_ended_before_the_suppression_lapsed() {
        let healthy = ObservedStates::default();

        // Quiet hours: degraded and recovered again during the night.
        let fx = Fixture::new();
        let first = job_event("job.degraded", false, 1_000);
        fx.send(NIGHT, 1_000, std::slice::from_ref(&first));
        let recovered = fx.dispatch(
            NIGHT,
            1_300,
            false,
            &[job_event("job.recovered", false, 1_300)],
            &healthy,
        );
        assert_eq!(
            (recovered.dispatched_events, recovered.quiet_recovery_events),
            (0, 1),
            "the recovery of an unannounced degradation stays quiet"
        );
        assert_eq!(waiting_entries(&fx.state), 0, "dropped for good");
        assert_eq!(
            fx.poll(DAYTIME, 30_000, &healthy),
            DispatchReport::default()
        );
        // Even a poll that saw the job degraded would not bring it back: a
        // new degradation comes with its own alert.
        assert_eq!(
            fx.poll(DAYTIME, 30_030, &holding(&[&first])),
            DispatchReport::default()
        );
        assert!(fx.delivered().is_empty());
        let second = AlertEvent {
            title: "second episode".to_string(),
            ..job_event("job.degraded", false, 40_000)
        };
        assert_eq!(fx.send(DAYTIME, 40_000, &[second]).dispatched_events, 1);
        let shown = fx.delivered();
        assert_eq!(shown.len(), 1);
        assert!(shown[0].contains("second episode"), "{shown:?}");
        assert_eq!(
            suppression_reasons(&fx.state),
            vec![
                Some("quiet_hours".to_string()),
                Some("quiet_recovery".to_string()),
                None
            ]
        );

        // Flap guard: the repeated degradation ends inside the cooldown.
        let fx = Fixture::new();
        fx.send(DAYTIME, 1_000, &[job_event("job.degraded", false, 1_000)]);
        fx.send(DAYTIME, 1_200, &[job_event("job.recovered", false, 1_200)]);
        let again = job_event("job.degraded", false, 1_400);
        fx.send(DAYTIME, 1_400, std::slice::from_ref(&again));
        assert_eq!(waiting_entries(&fx.state), 1);
        fx.dispatch(
            DAYTIME,
            1_500,
            false,
            &[job_event("job.recovered", false, 1_500)],
            &healthy,
        );
        assert_eq!(waiting_entries(&fx.state), 0);
        for now in [1_600, 1_630, 2_500] {
            assert_eq!(fx.poll(DAYTIME, now, &healthy), DispatchReport::default());
        }
        assert_eq!(fx.delivered().len(), 2, "only the first episode was shown");
    }

    #[test]
    fn urgent_alert_is_delivered_at_once_at_night_and_never_held_back() {
        let fx = Fixture::new();
        let needs_action = job_event("job.needs_action", true, 1_000);
        let first = fx.send(NIGHT, 1_000, std::slice::from_ref(&needs_action));
        assert_eq!(
            (first.dispatched_events, first.quiet_suppressed_events),
            (1, 0)
        );
        // A second episode right away, inside the flap cooldown, and a failure.
        let again = job_event("job.needs_action", true, 1_100);
        assert_eq!(fx.send(NIGHT, 1_100, &[again]).dispatched_events, 1);
        let failed = named_job_event("4242137", "vllm", "job.failed", 1_200);
        let failed = AlertEvent {
            urgent: true,
            ..failed
        };
        assert_eq!(fx.send(NIGHT, 1_200, &[failed]).dispatched_events, 1);

        assert_eq!(fx.delivered().len(), 3);
        assert_eq!(suppression_reasons(&fx.state), vec![None, None, None]);
        assert_eq!(waiting_entries(&fx.state), 0);
        // Nothing is left for the morning, whatever it observes.
        assert_eq!(
            fx.poll(DAYTIME, 30_000, &holding(&[&needs_action])),
            DispatchReport::default()
        );
        assert_eq!(fx.delivered().len(), 3);
    }

    #[test]
    fn held_back_alert_waits_while_its_job_cannot_be_observed() {
        let fx = Fixture::new();
        let degraded = job_event("job.degraded", false, 1_000);
        fx.send(NIGHT, 1_000, std::slice::from_ref(&degraded));

        // Morning, but the cluster needs a sign-in: nobody knows whether the
        // job is still degraded, so the alert is neither sent nor dropped.
        let unknown = ObservedStates {
            holding: BTreeSet::new(),
            unobserved: BTreeSet::from([degraded.subject()]),
            snoozed_until: BTreeMap::new(),
        };
        assert_eq!(
            fx.poll(DAYTIME, 30_000, &unknown),
            DispatchReport::default()
        );
        assert_eq!(waiting_entries(&fx.state), 1);

        let seen_again = fx.poll(DAYTIME, 30_060, &holding(&[&degraded]));
        assert_eq!(seen_again.deferred_delivered_events, 1);
        assert_eq!(fx.delivered().len(), 1);
    }

    #[test]
    fn observed_states_are_read_off_the_snapshot_with_the_subjects_and_kinds_alerts_use() {
        let now = 1_700_000_000;
        let after = demo_snapshot(now);
        // The poll before: every job running normally with its services
        // still starting, and every cluster signed in.
        let mut before = demo_snapshot(now - 30);
        for job in &mut before.jobs {
            job.attention = VisualAttention::Healthy;
            job.terminal = false;
            for service in &mut job.services {
                service.ready = false;
                service.status = "starting".to_string();
            }
        }
        for session in &mut before.sessions {
            session.freshness = Freshness::Live;
        }
        let projects: BTreeSet<String> = after
            .jobs
            .iter()
            .map(JobCardSnapshot::project_key)
            .collect();
        let events: Vec<AlertEvent> =
            detect_transitions(Some(&before), &after.jobs, &projects, now)
                .iter()
                .map(alert_event_from_transition)
                .chain(
                    detect_session_transitions(Some(&before), &after.sessions, &after.jobs, now)
                        .iter()
                        .map(alert_event_from_session_transition),
                )
                .collect();

        // Every alert that can be held back is found again in the states of
        // the snapshot it was detected in.
        let observed = ObservedStates::from_snapshot(&after);
        let mut confirmed = BTreeSet::new();
        for ev in events.iter().filter(|ev| is_deferrable(&ev.kind)) {
            let subject = ev.subject();
            if observed.is_unobserved(&subject) {
                continue;
            }
            assert!(observed.holds(&subject, &ev.kind), "{ev:?}");
            confirmed.insert(ev.kind.as_str());
        }
        assert_eq!(
            confirmed,
            BTreeSet::from([
                "job.completed",
                "job.degraded",
                "job.ready",
                "session.sign_in_required"
            ])
        );
        assert!(observed.holds(
            "job:haicore|researcher@haicore.example/4242140",
            "job.degraded"
        ));
        assert!(observed.holds(
            "job:devcluster|researcher@devcluster.local/4242120",
            "job.completed"
        ));
        assert!(observed.holds(
            "session:horeka/researcher@horeka.example",
            "session.sign_in_required"
        ));
        assert!(!observed.holds(
            "session:haicore/researcher@haicore.example",
            "session.sign_in_required"
        ));
        assert!(
            !observed.holds(
                "job:haicore|researcher@haicore.example/4242137",
                "job.completed"
            ),
            "a failed job is not completed"
        );

        // A running job the poll carried forward is unobserved; a finished
        // one keeps its last known state. A job that needs action by now is
        // not reported as merely degraded, and a job without a profile is
        // filed under `local`.
        let mut later = demo_snapshot(now);
        later.generated_at_unix = now + 30;
        for job in &mut later.jobs {
            job.observed_at_unix = Some(now);
        }
        let carried = ObservedStates::from_snapshot(&later);
        assert!(carried.is_unobserved("job:haicore|researcher@haicore.example/4242140"));
        assert!(!carried.holds(
            "job:haicore|researcher@haicore.example/4242140",
            "job.degraded"
        ));
        assert!(!carried.is_unobserved("job:devcluster|researcher@devcluster.local/4242120"));
        assert!(carried.holds(
            "job:devcluster|researcher@devcluster.local/4242120",
            "job.completed"
        ));

        let mut escalated = demo_snapshot(now);
        for job in &mut escalated.jobs {
            if job.job_id == "4242140" {
                job.attention = VisualAttention::ActionRequired;
                job.profile = None;
                job.remote = None;
            }
            if job.job_id == "4242120" {
                // Acknowledged in the popover.
                job.attention = VisualAttention::None;
            }
        }
        let escalated = ObservedStates::from_snapshot(&escalated);
        assert!(!escalated.holds("job:|/4242140", "job.degraded"));
        assert!(!escalated.holds(
            "job:haicore|researcher@haicore.example/4242140",
            "job.degraded"
        ));
        assert!(!escalated.holds(
            "job:devcluster|researcher@devcluster.local/4242120",
            "job.completed"
        ));
        assert!(escalated.holds("job:|/4242140", "job.ready"));
    }

    #[test]
    fn array_rate_limit_drops_alerts_beyond_three_per_minute_including_held_back_ones() {
        let fx = Fixture::new();
        let task = |n: u32, kind: &str, urgent: bool, at: u64| AlertEvent {
            job_id: format!("900_{n}"),
            array_master_id: Some("900".to_string()),
            title: format!("task {n} {kind}"),
            ..job_event(kind, urgent, at)
        };

        // Five tasks of one array fail in the same poll.
        let failures: Vec<AlertEvent> = (1..=5)
            .map(|n| task(n, "job.failed", true, 1_000))
            .collect();
        let burst = fx.send(DAYTIME, 1_000, &failures);
        assert_eq!((burst.dispatched_events, burst.rate_limited_events), (3, 2));
        // Inside the same minute the array stays limited; afterwards not.
        let sixth = fx.send(DAYTIME, 1_059, &[task(6, "job.failed", true, 1_059)]);
        assert_eq!(sixth.rate_limited_events, 1);
        let seventh = fx.send(DAYTIME, 1_060, &[task(7, "job.failed", true, 1_060)]);
        assert_eq!(seventh.dispatched_events, 1);
        // Another array is not affected.
        let other = AlertEvent {
            job_id: "901_1".to_string(),
            array_master_id: Some("901".to_string()),
            ..task(1, "job.failed", true, 1_000)
        };
        assert_eq!(fx.send(DAYTIME, 1_061, &[other]).dispatched_events, 1);
        assert_eq!(fx.delivered().len(), 5);

        // Five tasks complete at night. In the morning the limit still
        // applies: three are delivered (as one alert), two are dropped.
        let done: Vec<AlertEvent> = (11..=15)
            .map(|n| task(n, "job.completed", false, 50_000))
            .collect();
        let night = fx.send(NIGHT, 50_000, &done);
        assert_eq!(night.quiet_suppressed_events, 5);
        let all_done = holding(&done.iter().collect::<Vec<_>>());
        let morning = fx.poll(DAYTIME, 80_000, &all_done);
        assert_eq!(
            (
                morning.deferred_delivered_events,
                morning.rate_limited_events,
                morning.dispatched_events
            ),
            (3, 2, 1)
        );
        let shown = fx.delivered();
        assert_eq!(shown.len(), 6);
        assert!(shown[5].contains("task 13 job.completed"), "{shown:?}");
        assert!(shown[5].ends_with("(+2 more)"), "{shown:?}");
        // The two dropped alerts are not retried once the minute is over.
        assert_eq!(
            fx.poll(DAYTIME, 80_120, &all_done),
            DispatchReport::default()
        );
        assert_eq!(waiting_entries(&fx.state), 0);
        let rate_limited = suppression_reasons(&fx.state)
            .iter()
            .filter(|reason| reason.as_deref() == Some("array_rate_limit"))
            .count();
        assert_eq!(rate_limited, 5);
    }

    #[test]
    fn burst_after_a_wake_up_is_summarised_by_its_newest_urgent_alert() {
        let fx = Fixture::new();
        let urgent = |job_id: &str, name: &str, kind: &str| AlertEvent {
            urgent: true,
            ..named_job_event(job_id, name, kind, 1_000)
        };
        let events = [
            urgent("1", "first", "job.failed"),
            urgent("2", "second", "job.needs_action"),
            named_job_event("3", "third", "job.completed", 1_000),
        ];
        let observed = holding(&events.iter().collect::<Vec<_>>());
        let report = fx.dispatch(DAYTIME, 1_000, true, &events, &observed);
        assert_eq!((report.dispatched_events, report.sink_invocations), (1, 1));
        let shown = fx.delivered();
        assert_eq!(shown.len(), 1);
        assert!(
            shown[0].contains("second job.needs_action"),
            "an urgent alert is not hidden behind a later routine one: {shown:?}"
        );
        assert!(shown[0].ends_with("(+2 more)"), "{shown:?}");

        // A single alert is sent as it is.
        let single = named_job_event("4", "fourth", "job.completed", 2_000);
        let observed = holding(&[&single]);
        fx.dispatch(
            DAYTIME,
            2_000,
            true,
            std::slice::from_ref(&single),
            &observed,
        );
        let shown = fx.delivered();
        assert_eq!(shown.len(), 2);
        assert!(shown[1].ends_with("fourth · job 4"), "{shown:?}");
    }

    #[test]
    fn recovery_stays_in_the_ledger_when_its_degradation_was_not_delivered() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let log = tmp.path().join("sinks.log");
        let bins = SinkBinaries {
            terminal_notifier: write_recorder(tmp.path(), "terminal-notifier", &log),
            osascript: write_recorder(tmp.path(), "osascript", &log),
            tmux: write_recorder(tmp.path(), "tmux", &log),
            notify_send: write_recorder(tmp.path(), "notify-send", &log),
            curl: write_recorder(tmp.path(), "curl", &log),
        };
        let sinks = NotificationSinksConfig {
            macos: true,
            terminal: true,
            linux_notify: true,
            ntfy_url: Some("https://ntfy.example/hpc".to_string()),
            shell_hook: Some(vec![write_recorder(tmp.path(), "hook", &log)]),
        };

        // The degradation lands in quiet hours, so nobody was told about it.
        let night = dispatch_at(
            &state,
            &sinks,
            NIGHT,
            1_000,
            &[job_event("job.degraded", false, 1_000)],
            &bins,
        );
        assert_eq!(
            (night.dispatched_events, night.quiet_suppressed_events),
            (0, 1)
        );
        let recovered = dispatch_at(
            &state,
            &sinks,
            DAYTIME,
            9_000,
            &[job_event("job.recovered", false, 9_000)],
            &bins,
        );
        assert_eq!(
            (recovered.dispatched_events, recovered.quiet_recovery_events),
            (0, 1)
        );
        // No degradation in the ledger at all: just as quiet.
        let unknown = AlertEvent {
            job_id: "77".to_string(),
            ..job_event("job.recovered", false, 9_100)
        };
        let unknown = dispatch_at(&state, &sinks, DAYTIME, 9_100, &[unknown], &bins);
        assert_eq!(unknown.quiet_recovery_events, 1);

        assert!(!log.exists(), "no sink fired");
        assert_eq!(
            suppression_reasons(&state),
            vec![
                Some("quiet_hours".to_string()),
                Some("quiet_recovery".to_string()),
                Some("quiet_recovery".to_string()),
            ],
            "every decision is recorded"
        );
    }

    /// 21:50, ten minutes before the default quiet hours begin.
    const EVENING: u16 = 21 * 60 + 50;
    /// 22:10, inside the default quiet hours.
    const LATE_EVENING: u16 = 22 * 60 + 10;
    /// 07:00, when the default quiet hours end.
    const MORNING: u16 = 7 * 60;

    /// A job whose degradation was delivered at 21:50 (second 1 000) and
    /// whose recovery was held back by quiet hours at 22:10 (second 2 200).
    /// Returns the recovery; 07:00 is second 34 000.
    fn recovery_held_back_at_night() -> (Fixture, AlertEvent) {
        let fx = Fixture::new();
        let degraded = fx.send(EVENING, 1_000, &[job_event("job.degraded", false, 1_000)]);
        assert_eq!(degraded.dispatched_events, 1);
        let recovered = job_event("job.recovered", false, 2_200);
        let night = fx.send(LATE_EVENING, 2_200, std::slice::from_ref(&recovered));
        assert_eq!(
            (
                night.dispatched_events,
                night.quiet_suppressed_events,
                night.quiet_recovery_events
            ),
            (0, 1, 0)
        );
        assert!(night.released_alerts.is_empty());
        assert_eq!(waiting_entries(&fx.state), 1);
        (fx, recovered)
    }

    /// Kinds of the alerts the ledger still holds back, oldest first.
    fn waiting_kinds(state: &Path) -> Vec<String> {
        ledger_values(state)
            .iter()
            .filter(|v| v.get("deferred").is_some())
            .map(|v| v["kind"].as_str().unwrap().to_string())
            .collect()
    }

    #[test]
    fn recovery_held_back_by_quiet_hours_is_delivered_in_the_morning_while_the_job_runs_normally() {
        let (fx, recovered) = recovery_held_back_at_night();
        let runs_normally = holding(&[&recovered]);
        assert_eq!(
            fx.poll(NIGHT, 5_000, &runs_normally),
            DispatchReport::default()
        );
        assert_eq!(
            fx.poll(MORNING - 1, 33_940, &runs_normally),
            DispatchReport::default(),
            "06:59 is still quiet"
        );
        assert_eq!(fx.delivered().len(), 1, "only the degradation so far");

        let morning = fx.poll(MORNING, 34_000, &runs_normally);
        assert_eq!(
            (
                morning.dispatched_events,
                morning.deferred_delivered_events,
                morning.sink_invocations
            ),
            (1, 1, 1)
        );
        assert_eq!(
            morning.released_alerts,
            vec![BannerAlert {
                id: compute_dedup_key(&recovered),
                kind: "job.recovered".to_string(),
                title: recovered.title.clone(),
                body: recovered.body.clone(),
                urgent: false,
                job_card_key: Some("haicore/4242140".to_string()),
                session_key: None,
                released_at_unix: 34_000,
                ..Default::default()
            }],
            "the banner alerts carry the recovery too"
        );

        // Delivered once, however long the job keeps running normally.
        for now in [34_060, 40_000, 120_000] {
            assert_eq!(
                fx.poll(DAYTIME, now, &runs_normally),
                DispatchReport::default()
            );
        }
        let shown = fx.delivered();
        assert_eq!(shown.len(), 2);
        assert!(
            shown[1].contains("triton-resnet50-2node job.recovered"),
            "{shown:?}"
        );
        assert_eq!(suppression_reasons(&fx.state), vec![None, None]);
        assert_eq!(ledger_values(&fx.state)[1]["ts_unix"], 34_000);
        assert_eq!(waiting_entries(&fx.state), 0);
    }

    #[test]
    fn recovery_held_back_by_quiet_hours_is_dropped_when_the_job_degrades_again_before_the_morning()
    {
        let (fx, recovered) = recovery_held_back_at_night();
        let again = AlertEvent {
            title: "triton-resnet50-2node degraded again".to_string(),
            ..job_event("job.degraded", false, 5_000)
        };
        let night = fx.send(NIGHT, 5_000, std::slice::from_ref(&again));
        assert_eq!(
            (night.dispatched_events, night.quiet_suppressed_events),
            (0, 1)
        );
        assert_eq!(
            waiting_kinds(&fx.state),
            ["job.degraded"],
            "the recovery is dropped; only the new degradation waits"
        );

        // The new degradation follows its own rules: the job is still
        // degraded when quiet hours end, so it is delivered then.
        let morning = fx.poll(MORNING, 34_000, &holding(&[&again]));
        assert_eq!(
            (morning.deferred_delivered_events, morning.dispatched_events),
            (1, 1)
        );
        assert_eq!(morning.released_alerts.len(), 1);
        assert_eq!(morning.released_alerts[0].kind, "job.degraded");

        // The dropped recovery stays dropped, even for a poll that sees the
        // job running normally: a new recovery comes with its own alert.
        assert_eq!(
            fx.poll(DAYTIME, 40_000, &holding(&[&recovered])),
            DispatchReport::default()
        );
        let shown = fx.delivered();
        assert_eq!(shown.len(), 2);
        assert!(shown[1].contains("degraded again"), "{shown:?}");
        assert!(!shown.iter().any(|line| line.contains("job.recovered")));
        assert_eq!(
            suppression_reasons(&fx.state),
            vec![None, Some("quiet_hours".to_string()), None]
        );
    }

    #[test]
    fn recovery_after_a_second_degradation_nobody_heard_is_announced_in_the_morning() {
        // 21:50 degraded (delivered), 22:10 recovered (held back). During the
        // night the job degrades and recovers a second time; neither alert
        // is heard. The last thing anybody heard is "degraded", so the
        // morning has to say that the job runs normally again.
        let (fx, _first_recovery) = recovery_held_back_at_night();
        let again = job_event("job.degraded", false, 5_000);
        let degraded_again = fx.send(NIGHT, 5_000, std::slice::from_ref(&again));
        assert_eq!(
            (
                degraded_again.dispatched_events,
                degraded_again.quiet_suppressed_events
            ),
            (0, 1)
        );
        let second_recovery = AlertEvent {
            title: "triton-resnet50-2node recovered again".to_string(),
            ..job_event("job.recovered", false, 6_000)
        };
        let recovered_again = fx.send(NIGHT, 6_000, std::slice::from_ref(&second_recovery));
        assert_eq!(
            (
                recovered_again.dispatched_events,
                recovered_again.quiet_suppressed_events,
                recovered_again.quiet_recovery_events
            ),
            (0, 1, 0),
            "held back by quiet hours, not ended as the recovery of an unannounced problem"
        );
        assert_eq!(
            waiting_kinds(&fx.state),
            ["job.recovered"],
            "the first recovery and the second degradation are dropped; the second recovery waits"
        );

        let morning = fx.poll(MORNING, 34_000, &holding(&[&second_recovery]));
        assert_eq!(
            (morning.deferred_delivered_events, morning.dispatched_events),
            (1, 1)
        );
        assert_eq!(morning.released_alerts.len(), 1);
        assert_eq!(morning.released_alerts[0].kind, "job.recovered");
        let shown = fx.delivered();
        assert_eq!(shown.len(), 2, "the evening degradation and one recovery");
        assert!(shown[1].contains("recovered again"), "{shown:?}");

        // Had the second degradation still held in the morning, it would
        // have been the alert of the morning instead (the test above); and a
        // third recovery after this delivered one is quiet again unless a
        // problem is announced first.
        let third_recovery = job_event("job.recovered", false, 50_000);
        let later = fx.send(DAYTIME, 50_000, std::slice::from_ref(&third_recovery));
        assert_eq!(
            (later.dispatched_events, later.quiet_recovery_events),
            (0, 1)
        );
    }

    #[test]
    fn recovery_held_back_by_quiet_hours_is_dropped_when_the_job_ended_before_the_morning() {
        // The job completes during the night: its completion is the alert
        // of the morning, the recovery is not.
        let (fx, _recovered) = recovery_held_back_at_night();
        let completed = job_event("job.completed", false, 5_000);
        let night = fx.send(NIGHT, 5_000, std::slice::from_ref(&completed));
        assert_eq!(night.quiet_suppressed_events, 1);
        assert_eq!(waiting_kinds(&fx.state), ["job.completed"]);
        let morning = fx.poll(MORNING, 34_000, &holding(&[&completed]));
        assert_eq!(
            (morning.deferred_delivered_events, morning.dispatched_events),
            (1, 1)
        );
        assert_eq!(morning.released_alerts[0].kind, "job.completed");
        let shown = fx.delivered();
        assert_eq!(shown.len(), 2);
        assert!(shown[1].contains("job.completed"), "{shown:?}");

        // The job fails during the night: the failure is urgent and goes
        // out at once, and nothing is left for the morning.
        let (fx, _recovered) = recovery_held_back_at_night();
        let failed = job_event("job.failed", true, 5_000);
        assert_eq!(fx.send(NIGHT, 5_000, &[failed]).dispatched_events, 1);
        assert_eq!(waiting_entries(&fx.state), 0);
        assert_eq!(
            fx.poll(MORNING, 34_000, &ObservedStates::default()),
            DispatchReport::default()
        );
        let shown = fx.delivered();
        assert_eq!(shown.len(), 2);
        assert!(!shown.iter().any(|line| line.contains("job.recovered")));
    }

    #[test]
    fn recovery_of_a_degradation_the_flap_guard_held_back_and_dropped_stays_quiet_for_good() {
        let fx = Fixture::new();
        fx.send(DAYTIME, 1_000, &[job_event("job.degraded", false, 1_000)]);
        fx.send(DAYTIME, 1_200, &[job_event("job.recovered", false, 1_200)]);
        let held = fx.send(DAYTIME, 1_400, &[job_event("job.degraded", false, 1_400)]);
        assert_eq!(held.flap_suppressed_events, 1);
        assert_eq!(waiting_kinds(&fx.state), ["job.degraded"]);

        // The job recovers inside both cooldowns. Its second degradation was
        // never announced, so the second recovery is not either: it is not
        // an alert the flap guard merely holds back.
        let second_recovery = job_event("job.recovered", false, 1_500);
        let runs_normally = holding(&[&second_recovery]);
        let quiet = fx.dispatch(
            DAYTIME,
            1_500,
            false,
            std::slice::from_ref(&second_recovery),
            &runs_normally,
        );
        assert_eq!(
            (
                quiet.dispatched_events,
                quiet.quiet_recovery_events,
                quiet.flap_suppressed_events
            ),
            (0, 1, 0)
        );
        assert_eq!(
            waiting_entries(&fx.state),
            0,
            "neither the degradation nor its recovery is kept"
        );

        // Nothing follows: not when the cooldown of the degradation (1 600)
        // or of the recovery (1 800) is over, and not the next day.
        for now in [1_600, 1_800, 2_500, 90_000] {
            assert_eq!(
                fx.poll(DAYTIME, now, &runs_normally),
                DispatchReport::default()
            );
        }
        assert_eq!(fx.delivered().len(), 2, "only the first episode was shown");
        assert_eq!(
            suppression_reasons(&fx.state),
            vec![
                None,
                None,
                Some("flap_guard".to_string()),
                Some("quiet_recovery".to_string()),
            ]
        );
    }

    #[test]
    fn recovery_of_a_degradation_that_was_never_delivered_is_not_kept_for_the_morning() {
        let fx = Fixture::new();
        // The degradation and its recovery both land in quiet hours.
        fx.send(NIGHT, 1_000, &[job_event("job.degraded", false, 1_000)]);
        let recovered = job_event("job.recovered", false, 1_300);
        // A recovery of a job the ledger knows no degradation of.
        let unknown = AlertEvent {
            job_id: "77".to_string(),
            ..job_event("job.recovered", false, 1_300)
        };
        let both_run_normally = holding(&[&recovered, &unknown]);
        let night = fx.dispatch(
            NIGHT,
            1_300,
            false,
            &[recovered, unknown],
            &both_run_normally,
        );
        assert_eq!(
            (night.quiet_recovery_events, night.quiet_suppressed_events),
            (2, 0),
            "quiet for good, not held back by quiet hours"
        );
        assert_eq!(waiting_entries(&fx.state), 0);

        assert_eq!(
            fx.poll(MORNING, 30_000, &both_run_normally),
            DispatchReport::default()
        );
        assert!(fx.delivered().is_empty());
        assert_eq!(
            suppression_reasons(&fx.state),
            vec![
                Some("quiet_hours".to_string()),
                Some("quiet_recovery".to_string()),
                Some("quiet_recovery".to_string()),
            ]
        );
    }

    #[test]
    fn recovery_held_back_by_the_flap_guard_is_delivered_after_the_cooldown_when_its_problem_was_announced()
     {
        let fx = Fixture::new();
        fx.send(DAYTIME, 1_000, &[job_event("job.degraded", false, 1_000)]);
        fx.send(DAYTIME, 1_200, &[job_event("job.recovered", false, 1_200)]);
        // Urgent, so it is delivered inside the cooldown: the user was told
        // that the job needs action.
        let needs_action = fx.send(
            DAYTIME,
            1_300,
            &[job_event("job.needs_action", true, 1_300)],
        );
        assert_eq!(needs_action.dispatched_events, 1);

        let recovered = AlertEvent {
            title: "triton-resnet50-2node recovered again".to_string(),
            ..job_event("job.recovered", false, 1_400)
        };
        let runs_normally = holding(&[&recovered]);
        let held = fx.dispatch(
            DAYTIME,
            1_400,
            false,
            std::slice::from_ref(&recovered),
            &runs_normally,
        );
        assert_eq!(
            (
                held.dispatched_events,
                held.flap_suppressed_events,
                held.quiet_recovery_events
            ),
            (0, 1, 0)
        );
        assert_eq!(waiting_kinds(&fx.state), ["job.recovered"]);

        // The cooldown runs from the recovery delivered at 1 200.
        assert_eq!(
            fx.poll(DAYTIME, 1_799, &runs_normally),
            DispatchReport::default()
        );
        let due = fx.poll(DAYTIME, 1_800, &runs_normally);
        assert_eq!(
            (due.dispatched_events, due.deferred_delivered_events),
            (1, 1)
        );
        let shown = fx.delivered();
        assert_eq!(shown.len(), 4);
        assert!(shown[3].contains("recovered again"), "{shown:?}");
        assert_eq!(waiting_entries(&fx.state), 0);
    }

    #[test]
    fn reconnection_held_back_by_quiet_hours_is_not_kept_for_the_morning() {
        let fx = Fixture::new();
        let sign_in = session_event(SessionTransitionKind::SignInRequired, 1_000);
        assert_eq!(fx.send(EVENING, 1_000, &[sign_in]).dispatched_events, 1);
        // The user signed in themselves; nothing needs to be said about it
        // in the morning.
        let reconnected = session_event(SessionTransitionKind::Reconnected, 2_200);
        let night = fx.send(LATE_EVENING, 2_200, &[reconnected]);
        assert_eq!(
            (night.dispatched_events, night.quiet_suppressed_events),
            (0, 1)
        );
        assert_eq!(waiting_entries(&fx.state), 0);
        assert_eq!(
            fx.poll(MORNING, 34_000, &ObservedStates::default()),
            DispatchReport::default()
        );
        assert_eq!(fx.delivered().len(), 1);
    }

    #[test]
    fn released_alerts_list_each_dispatched_alert_with_its_key_and_the_text_the_sinks_got() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        // No sink is configured: what the ledger releases does not depend
        // on where it is sent.
        let sinks = NotificationSinksConfig::default();
        let bins = SinkBinaries::default();
        let failed = AlertEvent {
            title: "evil\x1b[31m\nname failed".to_string(),
            body: "OUT_OF_MEMORY\t· exit 137 · job 4242140".to_string(),
            ..job_event("job.failed", true, 1_000)
        };
        let local = alert_event_from_transition(&AlertTransition {
            job_id: "9".to_string(),
            display_name: "notebook".to_string(),
            profile: None,
            remote: None,
            kind: TransitionKind::Completed,
            summary: "COMPLETED cleanly".to_string(),
            at_unix: 1_000,
            urgent: false,
        });
        let sign_in = session_event(SessionTransitionKind::SignInRequired, 1_000);
        let events = [failed.clone(), local.clone(), sign_in.clone()];

        let report = dispatch_at(&state, &sinks, DAYTIME, 1_000, &events, &bins);
        assert_eq!((report.dispatched_events, report.sink_invocations), (3, 0));
        assert_eq!(
            report.released_alerts,
            vec![
                BannerAlert {
                    id: compute_dedup_key(&failed),
                    kind: "job.failed".to_string(),
                    title: "evil[31m name failed".to_string(),
                    body: "OUT_OF_MEMORY · exit 137 · job 4242140".to_string(),
                    urgent: true,
                    job_card_key: Some("haicore/4242140".to_string()),
                    session_key: None,
                    released_at_unix: 1_000,
                    ..Default::default()
                },
                BannerAlert {
                    id: compute_dedup_key(&local),
                    kind: "job.completed".to_string(),
                    title: "notebook completed".to_string(),
                    body: "COMPLETED cleanly · job 9".to_string(),
                    urgent: false,
                    job_card_key: Some("|/9".to_string()),
                    session_key: None,
                    released_at_unix: 1_000,
                    ..Default::default()
                },
                BannerAlert {
                    id: compute_dedup_key(&sign_in),
                    kind: "session.sign_in_required".to_string(),
                    title: "haicore: sign-in needed".to_string(),
                    body: "2 jobs not updating · researcher@haicore.example".to_string(),
                    urgent: false,
                    job_card_key: None,
                    session_key: Some("haicore|researcher@haicore.example".to_string()),
                    released_at_unix: 1_000,
                    ..Default::default()
                },
            ]
        );

        // A replay releases nothing, so nothing is bannered twice.
        let replay = dispatch_at(&state, &sinks, DAYTIME, 1_010, &events, &bins);
        assert_eq!(replay.deduplicated_events, 3);
        assert!(replay.released_alerts.is_empty());
    }

    #[test]
    fn dispatch_in_quiet_hours_releases_no_alert_and_a_burst_is_released_as_one() {
        let fx = Fixture::new();
        let completed = named_job_event("4242120", "tokenize", "job.completed", 1_000);
        let ready = named_job_event("4242155", "finetune", "job.ready", 1_000);
        let night = fx.send(NIGHT, 1_000, &[completed.clone(), ready.clone()]);
        assert_eq!(night.quiet_suppressed_events, 2);
        assert!(
            night.released_alerts.is_empty(),
            "nothing to banner during quiet hours"
        );

        // The morning dispatch delivers both held-back alerts as one. It
        // leads with the completion although the "ready" alert is newer: a
        // confirmation never stands for an alert that says more, so the
        // macOS app, which posts no banner for "ready", still shows this one.
        let morning = fx.poll(MORNING, 30_000, &holding(&[&completed, &ready]));
        assert_eq!(
            (morning.deferred_delivered_events, morning.dispatched_events),
            (2, 1)
        );
        assert_eq!(
            morning.released_alerts,
            vec![BannerAlert {
                id: compute_dedup_key(&completed),
                kind: "job.completed".to_string(),
                title: "tokenize job.completed".to_string(),
                body: "tokenize · job 4242120 (+1 more)".to_string(),
                urgent: false,
                job_card_key: Some("haicore/4242120".to_string()),
                session_key: None,
                released_at_unix: 30_000,
                ..Default::default()
            }]
        );

        // A burst of confirmations only leads with its newest one, and the
        // app's list of kinds without a banner is this list.
        let confirmations = [
            named_job_event("4242156", "serve", "job.ready", 31_000),
            AlertEvent {
                at_unix: 31_000,
                ..session_event(SessionTransitionKind::Reconnected, 31_000)
            },
        ];
        let picked = coalesce(
            confirmations
                .iter()
                .map(|ev| (compute_dedup_key(ev), ev.clone()))
                .collect(),
        );
        assert_eq!(picked.len(), 1);
        assert_eq!(picked[0].1.kind, "session.reconnected");
        assert!(
            picked[0].1.body.ends_with("(+1 more)"),
            "{}",
            picked[0].1.body
        );
        let swift_models = include_str!("../macos/Sources/HpcComposeBarCore/Models.swift");
        assert!(
            swift_models.contains(
                r#"kindsWithoutBanner: Set<String> = ["job.ready", "session.reconnected"]"#
            ),
            "the macOS app's kinds without a banner must equal CONFIRMING_ALERT_KINDS"
        );
        assert_eq!(CONFIRMING_ALERT_KINDS, ["job.ready", "session.reconnected"]);

        // A burst after a wake-up is one alert as well, the newest urgent one.
        let urgent = |job_id: &str, name: &str, kind: &str| AlertEvent {
            urgent: true,
            ..named_job_event(job_id, name, kind, 40_000)
        };
        let burst = [
            urgent("1", "first", "job.failed"),
            urgent("2", "second", "job.needs_action"),
            named_job_event("3", "third", "job.completed", 40_000),
        ];
        let observed = holding(&burst.iter().collect::<Vec<_>>());
        let woke = fx.dispatch(DAYTIME, 40_000, true, &burst, &observed);
        assert_eq!(woke.dispatched_events, 1);
        assert_eq!(woke.released_alerts.len(), 1);
        let lead = &woke.released_alerts[0];
        assert_eq!(lead.id, compute_dedup_key(&burst[1]));
        assert_eq!(
            (lead.kind.as_str(), lead.urgent, lead.body.as_str()),
            ("job.needs_action", true, "second · job 2 (+2 more)")
        );
        assert_eq!(lead.job_card_key.as_deref(), Some("haicore/2"));
    }

    #[test]
    fn released_alert_names_the_job_card_or_the_session_row_it_is_about() {
        let mut snapshot = demo_snapshot(1_000);
        // One local job without a profile and one remote-only job without a profile.
        snapshot.jobs[1].profile = None;
        snapshot.jobs[1].remote = None;
        for job in &snapshot.jobs {
            let ev = alert_event_from_transition(&AlertTransition {
                job_id: job.job_id.clone(),
                display_name: job.display_name.clone(),
                profile: job.profile.clone(),
                remote: job.remote.clone(),
                kind: TransitionKind::Failed,
                summary: job.headline.clone(),
                at_unix: 1_000,
                urgent: true,
            });
            let alert = released_alert("key", &ev, &ev.title, &ev.body, 1_000, Vec::new());
            assert_eq!(
                alert.job_card_key,
                Some(job.card_key()),
                "the key the app computes for the card of {}",
                job.job_id
            );
            assert_eq!(alert.session_key, None);
        }
        assert_eq!(job_card_key(None, &snapshot.jobs[1].job_id), "|/4242155");
        for session in &snapshot.sessions {
            let ev = alert_event_from_session_transition(&SessionTransition {
                profile: session.profile.clone(),
                login_host: session.login_host.clone(),
                kind: SessionTransitionKind::SignInRequired,
                summary: "sign-in needed · no running jobs affected".to_string(),
                at_unix: 1_000,
                affected_jobs: 0,
            });
            let alert = released_alert("key", &ev, &ev.title, &ev.body, 1_000, Vec::new());
            assert_eq!(
                alert.session_key,
                Some(session_key(&session.profile, &session.login_host))
            );
            assert_eq!(alert.job_card_key, None);
        }
    }

    /// What `poll_all_projects` leaves behind for a poll of the demo fleet
    /// at `now` that newly detected `jobs` and `sessions`: `snapshot.json`
    /// written once, with the released alerts of the snapshot before it
    /// carried over.
    fn polled(
        state: &Path,
        now: u64,
        jobs: Vec<AlertTransition>,
        sessions: Vec<SessionTransition>,
    ) -> PollOutcome {
        let earlier = read_snapshot(state)
            .map(|previous| previous.banner_alerts)
            .unwrap_or_default();
        let mut snapshot = demo_snapshot(now);
        snapshot.banner_alerts = retain_banner_alerts(&[], &earlier, now);
        write_snapshot_atomic(state, &snapshot).unwrap();
        PollOutcome {
            snapshot,
            new_transitions: jobs,
            new_session_transitions: sessions,
        }
    }

    fn snapshot_json(state: &Path) -> serde_json::Value {
        serde_json::from_str(&fs::read_to_string(state.join("snapshot.json")).unwrap()).unwrap()
    }

    #[test]
    fn poll_records_the_alerts_it_released_in_the_snapshot_and_none_during_quiet_hours() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        // Default quiet hours (22:00 to 07:00) and no sink at all.
        let config = BarConfig::default();
        let bins = SinkBinaries::default();
        let night = 1_700_000_000;
        let degraded = AlertTransition {
            job_id: "4242140".to_string(),
            display_name: "triton-resnet50-2node".to_string(),
            profile: Some("haicore".to_string()),
            remote: Some("researcher@haicore.example".to_string()),
            kind: TransitionKind::Degraded,
            summary: "1 of 2 nodes reporting telemetry".to_string(),
            at_unix: night,
            urgent: false,
        };
        let sign_in = SessionTransition {
            profile: "horeka".to_string(),
            login_host: "researcher@horeka.example".to_string(),
            kind: SessionTransitionKind::SignInRequired,
            summary: "sign-in needed · 1 job not updating".to_string(),
            at_unix: night,
            affected_jobs: 1,
        };

        // Quiet hours: both alerts are held back, so the snapshot lists none.
        let mut held = polled(&state, night, vec![degraded], vec![sign_in.clone()]);
        let report = dispatch_and_record_poll_alerts(
            &PollAlertContext {
                config: &config,
                state_dir: &state,
                local_minute: Some(NIGHT),
                desktop: false,
                bins: &bins,
            },
            &mut held,
        )
        .unwrap();
        assert_eq!(report.quiet_suppressed_events, 2);
        assert!(report.released_alerts.is_empty() && held.snapshot.banner_alerts.is_empty());
        assert_eq!(
            snapshot_json(&state)["banner_alerts"],
            serde_json::json!([]),
            "written even when empty, so the app never falls back to the transitions"
        );

        // The morning poll detects nothing new and releases both as one alert.
        let morning_at = night + 9 * 3_600;
        let mut morning = polled(&state, morning_at, Vec::new(), Vec::new());
        let report = dispatch_and_record_poll_alerts(
            &PollAlertContext {
                config: &config,
                state_dir: &state,
                local_minute: Some(8 * 60),
                desktop: false,
                bins: &bins,
            },
            &mut morning,
        )
        .unwrap();
        assert_eq!(
            (
                report.deferred_delivered_events,
                report.dispatched_events,
                report.sink_invocations
            ),
            (2, 1, 0)
        );
        let sign_in_alert = BannerAlert {
            id: compute_dedup_key(&alert_event_from_session_transition(&sign_in)),
            kind: "session.sign_in_required".to_string(),
            title: "horeka: sign-in needed".to_string(),
            body: "1 job not updating · researcher@horeka.example (+1 more)".to_string(),
            urgent: false,
            job_card_key: None,
            session_key: Some("horeka|researcher@horeka.example".to_string()),
            released_at_unix: morning_at,
            ..Default::default()
        };
        assert_eq!(morning.snapshot.banner_alerts, vec![sign_in_alert.clone()]);
        assert_eq!(
            read_snapshot(&state).unwrap(),
            morning.snapshot,
            "snapshot.json was written again with the released alert"
        );

        // Half a minute later a poll with the desktop sinks enabled (one
        // typed in a terminal) detects a failure. It is recorded too, and
        // the earlier alert stays listed behind it.
        let failed = AlertTransition {
            job_id: "4242137".to_string(),
            display_name: "vllm-qwen25-72b-tp4".to_string(),
            profile: Some("haicore".to_string()),
            remote: Some("researcher@haicore.example".to_string()),
            kind: TransitionKind::Failed,
            summary: "OUT_OF_MEMORY · exit 137 (SIGKILL) · vllm-server on node-01".to_string(),
            at_unix: morning_at + 30,
            urgent: true,
        };
        let mut later = polled(&state, morning_at + 30, vec![failed], Vec::new());
        assert_eq!(
            later.snapshot.banner_alerts,
            vec![sign_in_alert],
            "carried over by the poll itself"
        );
        dispatch_and_record_poll_alerts(
            &PollAlertContext {
                config: &config,
                state_dir: &state,
                local_minute: Some(8 * 60),
                desktop: true,
                bins: &bins,
            },
            &mut later,
        )
        .unwrap();
        let listed = |snapshot: &BarSnapshot| -> Vec<(String, Option<String>)> {
            snapshot
                .banner_alerts
                .iter()
                .map(|alert| (alert.kind.clone(), alert.job_card_key.clone()))
                .collect()
        };
        assert_eq!(
            listed(&later.snapshot),
            [
                (
                    "job.failed".to_string(),
                    Some("haicore|researcher@haicore.example/4242137".to_string())
                ),
                ("session.sign_in_required".to_string(), None),
            ],
            "newest first"
        );
        assert_eq!(read_snapshot(&state).unwrap(), later.snapshot);

        // Ten minutes after the morning poll its alert has left the
        // snapshot; a poll that releases nothing does not write it again.
        let mut expired = polled(
            &state,
            morning_at + TRANSITION_RETENTION_SECONDS,
            Vec::new(),
            Vec::new(),
        );
        let written_by_the_poll = fs::read(state.join("snapshot.json")).unwrap();
        let report = dispatch_and_record_poll_alerts(
            &PollAlertContext {
                config: &config,
                state_dir: &state,
                local_minute: Some(8 * 60 + 10),
                desktop: false,
                bins: &bins,
            },
            &mut expired,
        )
        .unwrap();
        assert_eq!(report, DispatchReport::default());
        assert_eq!(
            listed(&expired.snapshot),
            [(
                "job.failed".to_string(),
                Some("haicore|researcher@haicore.example/4242137".to_string())
            )]
        );
        assert_eq!(
            fs::read(state.join("snapshot.json")).unwrap(),
            written_by_the_poll
        );
    }

    #[test]
    fn failed_dispatch_leaves_the_snapshot_the_poll_wrote_in_place() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        // A ledger that cannot be read: a directory sits in its place.
        fs::create_dir_all(state.join(LEDGER_FILE)).unwrap();
        let failed = AlertTransition {
            job_id: "4242137".to_string(),
            display_name: "vllm-qwen25-72b-tp4".to_string(),
            profile: Some("haicore".to_string()),
            remote: None,
            kind: TransitionKind::Failed,
            summary: "OUT_OF_MEMORY".to_string(),
            at_unix: 1_700_000_000,
            urgent: true,
        };
        let mut outcome = polled(&state, 1_700_000_000, vec![failed], Vec::new());
        let written_by_the_poll = fs::read(state.join("snapshot.json")).unwrap();

        let cfg = BarConfig::default();
        let bins = SinkBinaries::default();
        let result = dispatch_and_record_poll_alerts(
            &PollAlertContext {
                config: &cfg,
                state_dir: &state,
                local_minute: Some(DAYTIME),
                desktop: false,
                bins: &bins,
            },
            &mut outcome,
        );
        assert!(result.is_err(), "the dispatch reports its failure");
        assert!(outcome.snapshot.banner_alerts.is_empty());
        assert_eq!(
            fs::read(state.join("snapshot.json")).unwrap(),
            written_by_the_poll
        );
    }

    #[test]
    fn alert_body_leaves_out_a_leading_clause_that_only_repeats_the_label_of_the_title() {
        let session = |kind, summary: &str| {
            alert_event_from_session_transition(&SessionTransition {
                profile: "haicore".to_string(),
                login_host: "login.haicore.example".to_string(),
                kind,
                summary: summary.to_string(),
                at_unix: 1_000,
                affected_jobs: 3,
            })
        };
        let sign_in = session(
            SessionTransitionKind::SignInRequired,
            "sign-in needed · 3 jobs not updating · Slurm mail still active",
        );
        assert_eq!(sign_in.title, "haicore: sign-in needed");
        assert_eq!(
            sign_in.body,
            "3 jobs not updating · Slurm mail still active · login.haicore.example"
        );
        let reconnected = session(
            SessionTransitionKind::Reconnected,
            "signed in · updates resumed",
        );
        assert_eq!(reconnected.title, "haicore: signed in");
        assert_eq!(reconnected.body, "updates resumed · login.haicore.example");
        // A summary that is nothing but the label leaves the login host.
        assert_eq!(
            session(SessionTransitionKind::SignInRequired, "sign-in needed").body,
            "login.haicore.example"
        );
        // Only a whole leading clause equal to this kind's label is left out.
        assert_eq!(
            session(
                SessionTransitionKind::SignInRequired,
                "sign-in needed again · 1 job not updating"
            )
            .body,
            "sign-in needed again · 1 job not updating · login.haicore.example"
        );
        assert_eq!(
            session(
                SessionTransitionKind::Reconnected,
                "sign-in needed · 1 job not updating"
            )
            .body,
            "sign-in needed · 1 job not updating · login.haicore.example"
        );

        let job = |kind, urgent, summary: &str| {
            alert_event_from_transition(&AlertTransition {
                job_id: "4242140".to_string(),
                display_name: "triton-resnet50-2node".to_string(),
                profile: Some("haicore".to_string()),
                remote: None,
                kind,
                summary: summary.to_string(),
                at_unix: 1_000,
                urgent,
            })
        };
        // hpc-compose's fallback headline of a degraded job is the label.
        let degraded = job(TransitionKind::Degraded, false, "degraded");
        assert_eq!(degraded.title, "triton-resnet50-2node degraded");
        // The body names the cluster, so the same job ID on two clusters
        // reads as two jobs.
        assert_eq!(degraded.body, "job 4242140 · haicore");
        assert_eq!(
            job(
                TransitionKind::Degraded,
                false,
                "degraded · walltime: 5m left"
            )
            .body,
            "walltime: 5m left · job 4242140 · haicore"
        );
        // A clause that merely contains the label's word, or a scheduler
        // state in capitals, is information and stays.
        for (kind, urgent, summary) in [
            (
                TransitionKind::Degraded,
                false,
                "gpu telemetry degraded (1/2 nodes reporting)",
            ),
            (
                TransitionKind::Failed,
                true,
                "FAILED · exit 1 · vllm-server",
            ),
            (TransitionKind::Failed, true, "service 'vllm-server' failed"),
            (TransitionKind::Completed, false, "COMPLETED cleanly"),
            (TransitionKind::Degraded, true, "action required"),
            (TransitionKind::Ready, false, "all 3 services ready"),
            (
                TransitionKind::Recovered,
                false,
                "back to normal · all 3 services healthy",
            ),
        ] {
            assert_eq!(
                job(kind, urgent, summary).body,
                format!("{summary} · job 4242140 · haicore")
            );
        }
    }

    #[test]
    fn ledger_rewrite_prunes_week_old_entries_and_keeps_older_format_lines() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        fs::create_dir_all(&state).unwrap();
        let now = 30 * 24 * 3600;
        let failed = job_event("job.failed", true, now - 3_600);
        // Written before `subject`/`suppressed` existed, plus a field from
        // some other version: still read, and kept verbatim.
        let day_old = format!(
            r#"{{"dedup_key":"{}","ts_unix":{},"array_master_id":null,"kind":"job.failed","written_by":"another-version"}}"#,
            compute_dedup_key(&failed),
            now - 24 * 3600
        );
        let week_old = format!(
            r#"{{"dedup_key":"week-old","ts_unix":{},"array_master_id":null,"kind":"job.completed"}}"#,
            now - LEDGER_RETENTION_SECONDS - 1
        );
        fs::write(
            state.join(LEDGER_FILE),
            format!("{week_old}\n{day_old}\nnot json\n"),
        )
        .unwrap();

        let completed = job_event("job.completed", false, now);
        let report = dispatch_at(
            &state,
            &NotificationSinksConfig::default(),
            DAYTIME,
            now,
            &[failed, completed],
            &SinkBinaries::default(),
        );
        assert_eq!(
            (report.deduplicated_events, report.dispatched_events),
            (1, 1)
        );

        let raw = fs::read_to_string(state.join(LEDGER_FILE)).unwrap();
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(lines.len(), 2, "{raw}");
        assert_eq!(lines[0], day_old);
        assert!(!raw.contains("week-old") && !raw.contains("not json"));
        let added: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(added["kind"], "job.completed");
        assert_eq!(added["subject"], "job:haicore/4242140");
        assert!(added.get("suppressed").is_none(), "delivered");
    }

    #[test]
    fn ledger_entry_changed_by_a_late_delivery_keeps_fields_this_version_does_not_know() {
        let fx = Fixture::new();
        let degraded = job_event("job.degraded", false, 1_000);
        fx.send(NIGHT, 1_000, std::slice::from_ref(&degraded));

        // Another version added fields to the waiting entry and to a
        // delivered one that this dispatch will not change.
        let path = fx.state.join(LEDGER_FILE);
        let mut waiting = ledger_values(&fx.state).remove(0);
        waiting["written_by"] = serde_json::json!("another-version");
        waiting["extra"] = serde_json::json!({ "nested": [1, 2] });
        let untouched = r#"{"kind":"job.failed","ts_unix":900,"dedup_key":"other","array_master_id":null,"extra":true}"#;
        fs::write(&path, format!("{untouched}\n{waiting}\n")).unwrap();

        let morning = fx.poll(DAYTIME, 30_000, &holding(&[&degraded]));
        assert_eq!(morning.deferred_delivered_events, 1);

        let raw = fs::read_to_string(&path).unwrap();
        assert_eq!(raw.lines().next(), Some(untouched), "copied verbatim");
        let delivered = &ledger_values(&fx.state)[1];
        assert_eq!(delivered["written_by"], "another-version");
        assert_eq!(delivered["extra"]["nested"][1], 2);
        assert_eq!(delivered["ts_unix"], 30_000);
        assert_eq!(
            delivered["dedup_key"],
            compute_dedup_key(&degraded).as_str()
        );
        assert!(delivered.get("deferred").is_none() && delivered.get("suppressed").is_none());
    }

    #[test]
    fn concurrent_dispatchers_never_lose_ledger_entries() {
        const DISPATCHERS: usize = 4;
        const ALERTS_EACH: usize = 20;
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let sinks = NotificationSinksConfig::default();
        let bins = SinkBinaries::default();
        std::thread::scope(|scope| {
            for dispatcher in 0..DISPATCHERS {
                let (state, sinks, bins) = (&state, &sinks, &bins);
                scope.spawn(move || {
                    for alert in 0..ALERTS_EACH {
                        let job_id = format!("{dispatcher}{alert:03}");
                        let ev = named_job_event(&job_id, "job", "job.completed", 1_000);
                        dispatch_at(state, sinks, DAYTIME, 1_000, &[ev], bins);
                    }
                });
            }
        });
        let keys: BTreeSet<String> = ledger_values(&state)
            .iter()
            .map(|v| v["dedup_key"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(keys.len(), DISPATCHERS * ALERTS_EACH);
    }

    #[test]
    fn ledger_lock_excludes_a_second_holder_until_it_is_released() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let first = LedgerLock::acquire(dir).unwrap();
        let (acquired, second_holds_lock) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                let _second = LedgerLock::acquire(dir).unwrap();
                acquired.send(()).unwrap();
            });
            assert!(
                second_holds_lock
                    .recv_timeout(Duration::from_millis(300))
                    .is_err(),
                "a second holder got the lock while the first still held it"
            );
            drop(first);
            second_holds_lock
                .recv_timeout(Duration::from_secs(30))
                .expect("the released lock is acquired by the waiting holder");
        });
    }

    #[test]
    fn session_alerts_fire_per_episode_and_reconnect_quietly_unless_sign_in_was_delivered() {
        let transition = |kind, at_unix| SessionTransition {
            profile: "haicore".to_string(),
            login_host: "researcher@haicore.example".to_string(),
            kind,
            summary: "sign-in needed · 2 jobs not updating".to_string(),
            at_unix,
            affected_jobs: 2,
        };
        let sign_in = |at| session_event(SessionTransitionKind::SignInRequired, at);
        let reconnected = |at| session_event(SessionTransitionKind::Reconnected, at);
        let first = sign_in(1_000);
        assert_eq!(first.kind, "session.sign_in_required");
        assert_eq!(first.title, "haicore: sign-in needed");
        assert_eq!(
            first.body, "2 jobs not updating · researcher@haicore.example",
            "the body does not repeat the title's label"
        );
        assert!(!first.urgent && first.job_id.is_empty());
        assert_eq!(reconnected(1_200).title, "haicore: signed in");
        assert_eq!(reconnected(1_200).kind, "session.reconnected");
        let other_host = alert_event_from_session_transition(&SessionTransition {
            login_host: "researcher@login2.haicore.example".to_string(),
            ..transition(SessionTransitionKind::SignInRequired, 1_000)
        });
        assert_ne!(compute_dedup_key(&first), compute_dedup_key(&other_host));

        let fx = Fixture::new();
        let send = |minute, now, ev| fx.send(minute, now, &[ev]);

        assert_eq!(send(DAYTIME, 1_000, first).dispatched_events, 1);
        // A second episode right away still alerts: no flap guard for sign-in.
        assert_eq!(send(DAYTIME, 1_100, sign_in(1_100)).dispatched_events, 1);
        assert_eq!(
            send(DAYTIME, 1_200, reconnected(1_200)).dispatched_events,
            1
        );
        let night = send(NIGHT, 50_000, sign_in(50_000));
        assert_eq!(night.quiet_suppressed_events, 1);
        // Signed in again before the morning: both stay in the ledger only.
        let quiet = send(DAYTIME, 60_000, reconnected(60_000));
        assert_eq!(
            (quiet.dispatched_events, quiet.quiet_recovery_events),
            (0, 1)
        );
        assert_eq!(fx.delivered().len(), 3);
        assert_eq!(
            suppression_reasons(&fx.state),
            vec![
                None,
                None,
                None,
                Some("quiet_hours".to_string()),
                Some("quiet_recovery".to_string()),
            ]
        );
    }

    #[test]
    fn poll_alerts_are_dispatched_after_every_poll_so_held_back_ones_arrive() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("sinks.log");
        let (hook, hook_log) = write_stdin_recorder(tmp.path(), "hook");
        let bins = SinkBinaries {
            terminal_notifier: write_recorder(tmp.path(), "terminal-notifier", &log),
            ..SinkBinaries::default()
        };
        let config = BarConfig {
            notifications: NotificationSinksConfig {
                macos: true,
                shell_hook: Some(vec![hook]),
                ..NotificationSinksConfig::default()
            },
            ..BarConfig::default()
        };
        let night = 1_700_000_000;
        let detected = |snapshot: BarSnapshot| PollOutcome {
            new_transitions: vec![AlertTransition {
                job_id: "4242140".to_string(),
                display_name: "triton-resnet50-2node".to_string(),
                profile: Some("haicore".to_string()),
                remote: Some("researcher@haicore.example".to_string()),
                kind: TransitionKind::Degraded,
                summary: "1 of 2 nodes reporting telemetry".to_string(),
                at_unix: snapshot.generated_at_unix,
                urgent: false,
            }],
            new_session_transitions: vec![SessionTransition {
                profile: "horeka".to_string(),
                login_host: "researcher@horeka.example".to_string(),
                kind: SessionTransitionKind::SignInRequired,
                summary: "sign-in needed · 1 job not updating".to_string(),
                at_unix: snapshot.generated_at_unix,
                affected_jobs: 1,
            }],
            snapshot,
        };
        let nothing_new = |snapshot: BarSnapshot| PollOutcome {
            snapshot,
            new_transitions: Vec::new(),
            new_session_transitions: Vec::new(),
        };

        // At night both alerts are held back. The poll is the app's
        // (`desktop = false`: it posts the released alerts as banners
        // itself), so only the shell hook is a sink.
        let state = tmp.path().join("state");
        let held = dispatch_poll_alerts(
            &PollAlertContext {
                config: &config,
                state_dir: &state,
                local_minute: Some(NIGHT),
                desktop: false,
                bins: &bins,
            },
            &detected(demo_snapshot(night)),
        )
        .unwrap();
        assert_eq!(
            (held.dispatched_events, held.quiet_suppressed_events),
            (0, 2)
        );
        assert!(read_lines(&hook_log).is_empty());

        // The morning poll detects nothing new, and still delivers them.
        let morning = dispatch_poll_alerts(
            &PollAlertContext {
                config: &config,
                state_dir: &state,
                local_minute: Some(8 * 60),
                desktop: false,
                bins: &bins,
            },
            &nothing_new(demo_snapshot(night + 9 * 3_600)),
        )
        .unwrap();
        assert_eq!(
            (
                morning.deferred_delivered_events,
                morning.dispatched_events,
                morning.sink_invocations
            ),
            (2, 1, 1)
        );
        let payloads = read_lines(&hook_log);
        assert_eq!(payloads.len(), 1, "{payloads:?}");
        let payload: AlertEvent = serde_json::from_str(&payloads[0]).unwrap();
        assert_eq!(payload.kind, "session.sign_in_required");
        assert!(payload.body.ends_with("(+1 more)"), "{}", payload.body);
        assert!(
            !log.exists(),
            "terminal-notifier is skipped when the app posts banners"
        );

        // Without a clock reading quiet hours cannot be evaluated: the
        // alerts go out at once, here through the desktop sink as well.
        let no_clock_state = tmp.path().join("no-clock");
        let at_once = dispatch_poll_alerts(
            &PollAlertContext {
                config: &config,
                state_dir: &no_clock_state,
                local_minute: None,
                desktop: true,
                bins: &bins,
            },
            &detected(demo_snapshot(night)),
        )
        .unwrap();
        assert_eq!(
            (
                at_once.dispatched_events,
                at_once.quiet_suppressed_events,
                at_once.sink_invocations
            ),
            (2, 0, 4)
        );
        assert_eq!(read_lines(&log).len(), 2, "two terminal-notifier calls");
    }

    /// The four program sinks as argument recorders (no `osascript`, so a
    /// failing `terminal-notifier` could not hide behind the fallback).
    struct ArgSinks {
        sinks: NotificationSinksConfig,
        bins: SinkBinaries,
        macos: PathBuf,
        tmux: PathBuf,
        notify_send: PathBuf,
        curl: PathBuf,
        curl_stdin: PathBuf,
    }

    impl ArgSinks {
        fn new(dir: &Path) -> Self {
            let (terminal_notifier, macos) = write_arg_recorder(dir, "terminal-notifier");
            let (tmux_bin, tmux) = write_arg_recorder(dir, "tmux");
            let (notify_send_bin, notify_send) = write_arg_recorder(dir, "notify-send");
            let (curl_bin, curl, curl_stdin) = write_arg_and_stdin_recorder(dir, "curl");
            Self {
                sinks: NotificationSinksConfig {
                    macos: true,
                    terminal: true,
                    linux_notify: true,
                    ntfy_url: Some("https://ntfy.example/hpc".to_string()),
                    shell_hook: None,
                },
                bins: SinkBinaries {
                    terminal_notifier,
                    osascript: "/nonexistent/osascript".to_string(),
                    tmux: tmux_bin,
                    notify_send: notify_send_bin,
                    curl: curl_bin,
                },
                macos,
                tmux,
                notify_send,
                curl,
                curl_stdin,
            }
        }

        /// The arguments one sink received, one per line.
        fn args(log: &Path) -> Vec<String> {
            let raw = fs::read_to_string(log).unwrap();
            assert!(!raw.contains('\x1b'), "terminal escape reached a sink");
            raw.lines().map(str::to_string).collect()
        }

        fn clear_logs(&self) {
            for log in [
                &self.macos,
                &self.tmux,
                &self.notify_send,
                &self.curl,
                &self.curl_stdin,
            ] {
                let _ = fs::remove_file(log);
            }
        }
    }

    /// No raw `<` or `>`, and every `&` starts an entity.
    fn assert_pango_safe(markup: &str) {
        assert!(!markup.contains(['<', '>']), "raw markup in {markup:?}");
        for (at, _) in markup.match_indices('&') {
            let rest = &markup[at..];
            assert!(
                ["&amp;", "&lt;", "&gt;"]
                    .iter()
                    .any(|e| rest.starts_with(e)),
                "bare & in {markup:?}"
            );
        }
    }

    #[test]
    fn hostile_alert_text_is_escaped_for_tmux_and_notify_send_and_neutral_elsewhere() {
        const HOSTILE: &str = "evil | bash=rm # <b>&\nparam9=x\x1b[31m 5%H";
        const NEUTRAL: &str = "evil | bash=rm # <b>& param9=x[31m 5%H";
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let recorders = ArgSinks::new(tmp.path());
        let ev = AlertEvent {
            title: format!("{HOSTILE} failed"),
            body: format!("{HOSTILE} · job 4242140"),
            ..job_event("job.failed", true, 1_000)
        };
        let report = dispatch_at(
            &state,
            &recorders.sinks,
            DAYTIME,
            1_000,
            &[ev],
            &recorders.bins,
        );
        assert_eq!(report.sink_invocations, 4);

        // One line per argument: the remote newline never split an argument.
        let notify = ArgSinks::args(&recorders.notify_send);
        assert_eq!(notify.len(), 5, "{notify:?}");
        for text in &notify[3..] {
            assert_pango_safe(text);
            assert!(text.contains("evil | bash=rm # &lt;b&gt;&amp; param9=x[31m 5%H"));
        }

        // No `#` format and no `%` time conversion is left for tmux to expand.
        let tmux = ArgSinks::args(&recorders.tmux);
        assert_eq!(tmux.len(), 3, "{tmux:?}");
        assert!(!tmux[2].contains('#'), "{:?}", tmux[2]);
        assert!(tmux[2].starts_with("evil | bash=rm ＃ <b>& param9=x[31m 5%%H failed: "));
        assert!(!tmux[2].replace("%%", "").contains('%'), "{:?}", tmux[2]);

        let macos = ArgSinks::args(&recorders.macos);
        assert_eq!(macos.len(), 8, "{macos:?}");
        assert_eq!(
            macos[1],
            format!("\\{NEUTRAL} failed"),
            "plain-text banners stay neutral"
        );
        assert_eq!(macos[3], format!("\\{NEUTRAL} · job 4242140"));

        let curl_args = ArgSinks::args(&recorders.curl);
        assert!(
            !curl_args.iter().any(|a| a.contains("ntfy.example")),
            "URL must stay out of curl argv: {curl_args:?}"
        );
        let curl_cfg = fs::read_to_string(&recorders.curl_stdin).unwrap();
        assert!(!curl_cfg.contains('\x1b'));
        assert!(
            curl_cfg.contains(&format!(
                "header = {}",
                curl_config_quote(&format!("Title: {NEUTRAL} failed"))
            )),
            "{curl_cfg}"
        );
        assert!(
            curl_cfg.contains(&format!(
                "data-raw = {}",
                curl_config_quote(&format!("{NEUTRAL} · job 4242140"))
            )),
            "{curl_cfg}"
        );
    }

    #[test]
    fn alert_text_that_looks_like_an_option_or_a_file_reference_reaches_every_sink_as_text() {
        // (job name, failure summary): the title starts with the name and
        // the body with the summary.
        let cases = [
            ("--help", "@/etc/passwd"),
            ("-t0", "-d @secrets.txt"),
            ("[draft] eval", "{exit = 1;}"),
            ("(retry)", "\"quoted\""),
        ];
        let tmp = tempfile::tempdir().unwrap();
        let recorders = ArgSinks::new(tmp.path());
        for (index, (name, summary)) in cases.into_iter().enumerate() {
            recorders.clear_logs();
            let ev = alert_event_from_transition(&AlertTransition {
                job_id: format!("70{index}"),
                display_name: name.to_string(),
                profile: Some("haicore".to_string()),
                remote: None,
                kind: TransitionKind::Failed,
                summary: summary.to_string(),
                at_unix: 1_000,
                urgent: true,
            });
            let (title, body) = (ev.title.clone(), ev.body.clone());
            assert!(title.starts_with(name) && body.starts_with(summary));
            let (title, body) = (title.as_str(), body.as_str());
            let message = format!("{title}: {body}");
            let (escaped_title, escaped_body) = (format!("\\{title}"), format!("\\{body}"));
            let key = compute_dedup_key(&ev);
            let report = dispatch_at(
                &tmp.path().join(format!("state-{index}")),
                &recorders.sinks,
                DAYTIME,
                1_000,
                &[ev],
                &recorders.bins,
            );
            assert_eq!(report.sink_invocations, 4);

            // tmux and notify-send: nothing after `--` is an option.
            assert_eq!(
                ArgSinks::args(&recorders.tmux),
                ["display-message", "--", message.as_str()],
                "tmux for {name:?}"
            );
            assert_eq!(
                ArgSinks::args(&recorders.notify_send),
                [
                    "--app-name=hpc-compose-bar",
                    "--urgency=critical",
                    "--",
                    title,
                    body
                ],
                "notify-send for {name:?}"
            );

            // terminal-notifier: every value starts with the backslash it
            // strips, so none starts with `-`, `[`, `(`, `{`, or `"`.
            assert_eq!(
                ArgSinks::args(&recorders.macos),
                [
                    "-title",
                    escaped_title.as_str(),
                    "-message",
                    escaped_body.as_str(),
                    "-group",
                    key.as_str(),
                    "-sender",
                    "com.apple.Terminal"
                ],
                "terminal-notifier for {name:?}"
            );

            // curl: URL, headers, and body go via `--config -` on stdin so
            // private topic secrets never appear in argv / `ps`, and `data-raw`
            // never reads a file for a leading `@`.
            let curl = ArgSinks::args(&recorders.curl);
            assert_eq!(&curl[..3], ["--proto", "=https", "--tlsv1.2"]);
            let timeout = curl.iter().position(|arg| arg == "--max-time").unwrap();
            assert_eq!(curl[timeout + 1], NTFY_TIMEOUT_SECONDS);
            assert_eq!(&curl[curl.len() - 2..], ["--config", "-"]);
            assert!(
                !curl
                    .iter()
                    .any(|arg| matches!(arg.as_str(), "-d" | "--data" | "--data-binary" | "-H")),
                "{curl:?}"
            );
            assert!(
                !curl.iter().any(|arg| arg.contains("ntfy.example")),
                "ntfy URL must not appear in curl argv: {curl:?}"
            );
            let curl_cfg = fs::read_to_string(&recorders.curl_stdin).unwrap();
            assert!(
                curl_cfg.contains("url = \"https://ntfy.example/hpc\""),
                "curl config for {name:?}: {curl_cfg}"
            );
            assert!(
                curl_cfg.contains(&format!("data-raw = {}", curl_config_quote(body))),
                "curl config for {name:?}: {curl_cfg}"
            );
            assert!(
                curl_cfg.contains(&format!(
                    "header = {}",
                    curl_config_quote(&format!("X-Tag: {key}"))
                )),
                "curl config for {name:?}: {curl_cfg}"
            );
        }
    }

    #[test]
    fn macos_fallback_passes_alert_text_as_arguments_after_the_end_of_options() {
        let tmp = tempfile::tempdir().unwrap();
        let (osascript, log) = write_arg_recorder(tmp.path(), "osascript");
        let bins = SinkBinaries {
            terminal_notifier: "/nonexistent/terminal-notifier".to_string(),
            osascript,
            ..SinkBinaries::default()
        };
        let sinks = NotificationSinksConfig {
            macos: true,
            ..NotificationSinksConfig::default()
        };
        let ev = AlertEvent {
            title: "--help failed".to_string(),
            body: "-e 'do shell script \"id\"'".to_string(),
            ..job_event("job.failed", true, 1_000)
        };
        dispatch_at(
            &tmp.path().join("state"),
            &sinks,
            DAYTIME,
            1_000,
            &[ev],
            &bins,
        );
        let args = read_lines(&log);
        // `-e`, the three-line script, `--`, then title and body.
        assert_eq!(args.len(), 7, "{args:?}");
        assert_eq!(args[0], "-e");
        assert_eq!(
            &args[4..],
            ["--", "--help failed", "-e 'do shell script \"id\"'"]
        );
    }

    #[test]
    fn array_rate_limit_is_scoped_per_cluster() {
        let fx = Fixture::new();
        let task = |cluster: &str, n: u32| AlertEvent {
            profile: cluster.to_string(),
            job_id: format!("900_{n}"),
            array_master_id: Some("900".to_string()),
            title: format!("{cluster} task {n} failed"),
            ..job_event("job.failed", true, 1_000)
        };
        let haicore: Vec<AlertEvent> = (1..=4).map(|n| task("haicore", n)).collect();
        let r1 = fx.send(DAYTIME, 1_000, &haicore);
        assert_eq!((r1.dispatched_events, r1.rate_limited_events), (3, 1));

        // Same numeric array master ID on another cluster (profile or remote host)
        // must NOT be throttled by `haicore`'s burst.
        let r2 = fx.send(DAYTIME, 1_005, &[task("horeka", 1), task("u@cluster-b", 1)]);
        assert_eq!((r2.dispatched_events, r2.rate_limited_events), (2, 0));
    }

    #[test]
    fn snooze_suppresses_non_urgent_alerts_but_never_urgent_alerts() {
        let fx = Fixture::new();
        let mut seen = load_seen_state(&fx.state);
        seen.set_job_snooze(
            crate::snapshot::JobCardKey::new(Some("haicore"), None, "4242140"),
            2_000,
        );
        save_seen_state(&fx.state, &seen).unwrap();

        let scoped_alert = |kind, urgent, at| AlertEvent {
            job_cluster: Some(job_cluster_key(Some("haicore"), None)),
            ..job_event(kind, urgent, at)
        };
        let non_urgent = scoped_alert("job.degraded", false, 1_500);
        let r1 = fx.send(DAYTIME, 1_500, &[non_urgent]);
        assert_eq!((r1.dispatched_events, r1.snoozed_suppressed_events), (0, 1));
        assert_eq!(
            suppression_reasons(&fx.state),
            vec![Some("snoozed".to_string())]
        );

        // Urgent failure on the same snoozed job still alerts immediately.
        let urgent = scoped_alert("job.failed", true, 1_600);
        let r2 = fx.send(DAYTIME, 1_600, &[urgent]);
        assert_eq!((r2.dispatched_events, r2.snoozed_suppressed_events), (1, 0));

        // Same job ID on a different cluster is not affected by haicore's snooze.
        let other_cluster = AlertEvent {
            job_cluster: Some(job_cluster_key(Some("haicore"), Some("another.example"))),
            ..job_event("job.degraded", false, 1_700)
        };
        let r3 = fx.send(DAYTIME, 1_700, &[other_cluster]);
        assert_eq!((r3.dispatched_events, r3.snoozed_suppressed_events), (1, 0));

        // Once snooze expires, a new non-urgent alert on haicore/4242140 fires.
        let after_expiry = scoped_alert("job.degraded", false, 2_000);
        let r4 = fx.send(DAYTIME, 2_000, &[after_expiry]);
        assert_eq!((r4.dispatched_events, r4.snoozed_suppressed_events), (1, 0));
    }

    #[test]
    fn next_deferred_release_unix_tracks_quiet_hours_and_flap_guard_and_clears_on_release() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let config = BarConfig::default();
        let bins = SinkBinaries::default();

        // Quiet hours at 23:00 (default ends 07:00 = +8h = +28_800s).
        let night = 1_700_000_040;
        let degraded = AlertTransition {
            job_id: "4242140".to_string(),
            display_name: "triton-resnet50-2node".to_string(),
            profile: Some("haicore".to_string()),
            remote: Some("researcher@haicore.example".to_string()),
            kind: TransitionKind::Degraded,
            summary: "1 of 2 nodes reporting".to_string(),
            at_unix: night,
            urgent: false,
        };
        let mut held = polled(&state, night, vec![degraded], Vec::new());
        let report = dispatch_and_record_poll_alerts(
            &PollAlertContext {
                config: &config,
                state_dir: &state,
                local_minute: Some(NIGHT),
                desktop: false,
                bins: &bins,
            },
            &mut held,
        )
        .unwrap();
        assert_eq!(report.quiet_suppressed_events, 1);
        let wake = held
            .snapshot
            .next_deferred_release_unix
            .expect("quiet-hours deferral must set next_deferred_release_unix");
        assert!(
            wake > night && wake <= night + 8 * 3_600 + 60,
            "wake={wake}"
        );
        assert_eq!(
            read_snapshot(&state).unwrap().next_deferred_release_unix,
            Some(wake)
        );

        // Morning release clears `next_deferred_release_unix`.
        let morning_at = night + 9 * 3_600;
        let mut morning = polled(&state, morning_at, Vec::new(), Vec::new());
        morning.snapshot.next_deferred_release_unix = Some(wake);
        let r2 = dispatch_and_record_poll_alerts(
            &PollAlertContext {
                config: &config,
                state_dir: &state,
                local_minute: Some(MORNING),
                desktop: false,
                bins: &bins,
            },
            &mut morning,
        )
        .unwrap();
        assert_eq!(r2.deferred_delivered_events, 1);
        assert_eq!(morning.snapshot.next_deferred_release_unix, None);
        assert_eq!(
            read_snapshot(&state).unwrap().next_deferred_release_unix,
            None
        );

        // Flap guard sets exact `ts + FLAP_COOLDOWN_SECONDS` wake-up timestamp.
        let fx = Fixture::new();
        let quiet = QuietHoursConfig::default();
        let (_, s1) = dispatch_alerts_inner(
            &DispatchContext {
                state_dir: &fx.state,
                sinks: &fx.sinks,
                quiet: &quiet,
                minute_of_day: DAYTIME,
                now_unix: 1_000,
                wake_coalesce: false,
                bins: &fx.bins,
            },
            &[job_event("job.degraded", false, 1_000)],
            &holding(&[&job_event("job.degraded", false, 1_000)]),
            SinkTimeouts::default(),
        )
        .unwrap();
        assert_eq!(s1, None);
        fx.send(DAYTIME, 1_200, &[job_event("job.recovered", false, 1_200)]);
        let again = job_event("job.degraded", false, 1_400);
        let (_, s2) = dispatch_alerts_inner(
            &DispatchContext {
                state_dir: &fx.state,
                sinks: &fx.sinks,
                quiet: &quiet,
                minute_of_day: DAYTIME,
                now_unix: 1_400,
                wake_coalesce: false,
                bins: &fx.bins,
            },
            std::slice::from_ref(&again),
            &holding(&[&again]),
            SinkTimeouts::default(),
        )
        .unwrap();
        assert_eq!(s2, Some(1_000 + FLAP_COOLDOWN_SECONDS));
        let (r3, s3) = dispatch_alerts_inner(
            &DispatchContext {
                state_dir: &fx.state,
                sinks: &fx.sinks,
                quiet: &quiet,
                minute_of_day: DAYTIME,
                now_unix: 1_000 + FLAP_COOLDOWN_SECONDS,
                wake_coalesce: false,
                bins: &fx.bins,
            },
            &[],
            &holding(&[&again]),
            SinkTimeouts::default(),
        )
        .unwrap();
        assert_eq!(r3.deferred_delivered_events, 1);
        assert_eq!(s3, None);
    }

    #[test]
    fn transient_ledger_failure_retains_transitions_and_replays_on_recovery() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        fs::create_dir_all(state.join(LEDGER_FILE)).unwrap();

        let failed = AlertTransition {
            job_id: "4242137".to_string(),
            display_name: "vllm-qwen25-72b-tp4".to_string(),
            profile: Some("haicore".to_string()),
            remote: None,
            kind: TransitionKind::Failed,
            summary: "OUT_OF_MEMORY".to_string(),
            at_unix: 1_700_000_000,
            urgent: true,
        };
        let mut first = polled(&state, 1_700_000_000, vec![failed], Vec::new());
        let default_cfg = BarConfig::default();
        let default_bins = SinkBinaries::default();
        let err = dispatch_and_record_poll_alerts(
            &PollAlertContext {
                config: &default_cfg,
                state_dir: &state,
                local_minute: Some(DAYTIME),
                desktop: false,
                bins: &default_bins,
            },
            &mut first,
        );
        assert!(err.is_err());
        assert_eq!(load_seen_state(&state).pending_transitions.len(), 1);

        // Ledger recovers: next poll has no NEW transitions, yet replays the
        // retained failure cleanly and clears `pending_transitions`.
        fs::remove_dir_all(state.join(LEDGER_FILE)).unwrap();
        let mut recovered = polled(&state, 1_700_000_030, Vec::new(), Vec::new());
        let report = dispatch_and_record_poll_alerts(
            &PollAlertContext {
                config: &default_cfg,
                state_dir: &state,
                local_minute: Some(DAYTIME),
                desktop: false,
                bins: &default_bins,
            },
            &mut recovered,
        )
        .unwrap();
        assert_eq!(report.dispatched_events, 1);
        assert_eq!(recovered.snapshot.banner_alerts.len(), 1);
        assert_eq!(recovered.snapshot.banner_alerts[0].kind, "job.failed");
        assert!(load_seen_state(&state).pending_transitions.is_empty());
    }

    #[test]
    fn desktop_delivery_ownership_prevents_duplicate_banners_and_large_bursts_coalesce() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let log = tmp.path().join("sinks.log");
        let ok_tn = write_recorder(tmp.path(), "terminal-notifier", &log);
        let sinks = NotificationSinksConfig {
            macos: true,
            ..NotificationSinksConfig::default()
        };
        let bins_ok = SinkBinaries {
            terminal_notifier: ok_tn,
            osascript: "/nonexistent/osascript".to_string(),
            ..SinkBinaries::default()
        };
        // Direct macOS delivery succeeded -> omitted from `released_alerts`.
        let r_direct = dispatch_at(
            &state,
            &sinks,
            DAYTIME,
            1_000,
            &[named_job_event("101", "a", "job.completed", 1_000)],
            &bins_ok,
        );
        assert_eq!(r_direct.dispatched_events, 1);
        assert!(
            r_direct.released_alerts.is_empty(),
            "macOS app must not duplicate a banner already posted by terminal-notifier"
        );

        // Direct macOS delivery failed -> kept in `released_alerts` for the app.
        let bins_fail = SinkBinaries {
            terminal_notifier: "/nonexistent/terminal-notifier".to_string(),
            osascript: "/nonexistent/osascript".to_string(),
            ..SinkBinaries::default()
        };
        let r_fallback = dispatch_at(
            &state,
            &sinks,
            DAYTIME,
            1_010,
            &[named_job_event("102", "b", "job.completed", 1_010)],
            &bins_fail,
        );
        assert_eq!(r_fallback.dispatched_events, 1);
        assert_eq!(r_fallback.released_alerts.len(), 1);

        // Simultaneous burst > MAX_TRANSITIONS coalesces instead of truncating.
        let fx = Fixture::new();
        let burst: Vec<AlertEvent> = (0..MAX_TRANSITIONS + 3)
            .map(|n| named_job_event(&format!("20{n}"), &format!("j{n}"), "job.completed", 2_000))
            .collect();
        let r_burst = fx.send(DAYTIME, 2_000, &burst);
        assert_eq!(r_burst.dispatched_events, 1);
        assert_eq!(r_burst.released_alerts.len(), 1);
        assert!(
            r_burst.released_alerts[0]
                .body
                .ends_with(&format!("(+{} more)", MAX_TRANSITIONS + 2)),
            "{:?}",
            r_burst.released_alerts[0]
        );
    }

    #[test]
    fn shell_hook_sanitizes_all_fields_and_kills_hung_hook_on_timeout() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let env_log = tmp.path().join("hook.env");
        let stdin_log = tmp.path().join("hook.stdin");
        let hook = tmp.path().join("hook");
        write_test_script(
            &hook,
            &format!(
                "#!/bin/sh\nprintf 'JOB=%s\\nPROF=%s\\nKIND=%s\\nKEY=%s\\n' \"$HPC_COMPOSE_ALERT_JOB_ID\" \"$HPC_COMPOSE_ALERT_PROFILE\" \"$HPC_COMPOSE_ALERT_KIND\" \"$HPC_COMPOSE_ALERT_DEDUP_KEY\" > '{}'\ncat > '{}'\n",
                env_log.display(),
                stdin_log.display()
            ),
        );

        let sinks = NotificationSinksConfig {
            shell_hook: Some(vec![hook.display().to_string()]),
            ..NotificationSinksConfig::default()
        };
        let hostile = AlertEvent {
            job_cluster: None,
            profile: "haicore\n\x1b[31m\u{202e}x".to_string(),
            job_id: "42\r\n99".to_string(),
            attempt: 0,
            kind: "job.failed\nINJECT".to_string(),
            title: "bad\r\ntitle".to_string(),
            body: "bad\u{202e}body".to_string(),
            urgent: true,
            array_master_id: None,
            at_unix: 1_000,
            login_host: Some("u@host\n\x07".to_string()),
        };
        let r = dispatch_at(
            &state,
            &sinks,
            DAYTIME,
            1_000,
            &[hostile],
            &SinkBinaries::default(),
        );
        assert_eq!(r.sink_invocations, 1);

        let env_raw = fs::read_to_string(&env_log).unwrap();
        assert_eq!(
            env_raw.lines().count(),
            4,
            "no CR/LF injection in env: {env_raw:?}"
        );
        assert!(!env_raw.contains('\x1b') && !env_raw.contains('\u{202e}'));

        let payload: AlertEvent =
            serde_json::from_str(&fs::read_to_string(&stdin_log).unwrap()).unwrap();
        for field in [
            payload.profile.as_str(),
            payload.job_id.as_str(),
            payload.kind.as_str(),
            payload.title.as_str(),
            payload.body.as_str(),
            payload.login_host.as_deref().unwrap_or(""),
        ] {
            assert!(
                !field.chars().any(|c| c.is_control() || c == '\u{202e}'),
                "unsanitized field: {field:?}"
            );
        }

        // Hung shell_hook is killed and reaped within timeout.
        let hung = tmp.path().join("hung-hook");
        write_test_script(&hung, "#!/bin/sh\nsleep 30\n");
        let hung_sinks = NotificationSinksConfig {
            shell_hook: Some(vec![hung.display().to_string()]),
            ..NotificationSinksConfig::default()
        };
        let t0 = Instant::now();
        let hung_state = tmp.path().join("state-hung");
        let default_quiet = QuietHoursConfig::default();
        let default_bins = SinkBinaries::default();
        let (r_hung, _) = dispatch_alerts_inner(
            &DispatchContext {
                state_dir: &hung_state,
                sinks: &hung_sinks,
                quiet: &default_quiet,
                minute_of_day: DAYTIME,
                now_unix: 2_000,
                wake_coalesce: false,
                bins: &default_bins,
            },
            &[named_job_event("500", "hung", "job.failed", 2_000)],
            &ObservedStates::default(),
            SinkTimeouts {
                sink: Duration::from_millis(120),
                ntfy: Duration::from_millis(120),
            },
        )
        .unwrap();
        assert_eq!(r_hung.sink_invocations, 1);
        assert!(t0.elapsed() < Duration::from_secs(5));
    }

    #[cfg(unix)]
    #[test]
    fn dispatch_and_record_persists_banner_alerts_before_external_sinks_run() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().join("state");
        let snapshot_copy = tmp.path().join("snapshot-mid-hook.json");
        let hook = tmp.path().join("failing-hook");
        // Copy snapshot.json while the external hook is executing, then fail
        // so we also verify failed_sinks is written back afterward.
        write_test_script(
            &hook,
            &format!(
                "#!/bin/sh\ncp '{}' '{}'\nexit 1\n",
                state.join("snapshot.json").display(),
                snapshot_copy.display()
            ),
        );

        let failed = AlertTransition {
            job_id: "4242137".to_string(),
            display_name: "vllm-qwen25-72b-tp4".to_string(),
            profile: Some("haicore".to_string()),
            remote: None,
            kind: TransitionKind::Failed,
            summary: "OUT_OF_MEMORY".to_string(),
            at_unix: 1_700_000_000,
            urgent: true,
        };
        let mut outcome = polled(&state, 1_700_000_000, vec![failed], Vec::new());
        let mut config = BarConfig::default();
        config.quiet_hours.enabled = false;
        config.notifications.shell_hook = Some(vec![hook.display().to_string()]);

        let default_bins = SinkBinaries::default();
        let report = dispatch_and_record_poll_alerts(
            &PollAlertContext {
                config: &config,
                state_dir: &state,
                local_minute: Some(DAYTIME),
                desktop: false,
                bins: &default_bins,
            },
            &mut outcome,
        )
        .unwrap();

        // Mid-hook snapshot ALREADY had the banner alert durably written.
        let mid_hook: BarSnapshot =
            serde_json::from_str(&fs::read_to_string(&snapshot_copy).unwrap()).unwrap();
        assert_eq!(mid_hook.banner_alerts.len(), 1);
        assert_eq!(mid_hook.banner_alerts[0].id, report.released_alerts[0].id);
        assert_eq!(mid_hook.banner_alerts[0].kind, "job.failed");
        assert!(mid_hook.banner_alerts[0].failed_sinks.is_empty());

        // Final snapshot on disk records the hook failure in failed_sinks without duplicating the alert.
        let final_snap = read_snapshot(&state).unwrap();
        assert_eq!(final_snap.banner_alerts.len(), 1);
        assert_eq!(final_snap.banner_alerts[0].id, report.released_alerts[0].id);
        assert_eq!(
            final_snap.banner_alerts[0].failed_sinks,
            vec!["shell_hook".to_string()]
        );
    }

    #[cfg(unix)]
    #[test]
    fn record_snooze_annotation_enforces_private_mode_locking_and_path_safety() {
        use std::os::unix::fs::symlink;
        use std::time::Duration;

        let tmp = tempfile::tempdir().unwrap();
        let job_root = tmp.path().join("job-4242");

        // Creating a fresh annotation creates job_root at 0o700 and annotations.jsonl at 0o600.
        record_snooze_annotation(&job_root, "4242", 1_700_000_000, 1_700_001_800).unwrap();
        let ann_path = job_root.join("annotations.jsonl");
        let dir_mode = fs::metadata(&job_root).unwrap().permissions().mode() & 0o777;
        let file_mode = fs::metadata(&ann_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700, "newly created job_root must be owner-only");
        assert_eq!(file_mode, 0o600, "annotations.jsonl must be 0o600");

        // Loosening permissions on an existing annotations.jsonl is tightened back to 0o600 on append.
        fs::set_permissions(&ann_path, fs::Permissions::from_mode(0o644)).unwrap();
        record_snooze_annotation(&job_root, "4242", 1_700_000_060, 1_700_003_600).unwrap();
        let tightened_mode = fs::metadata(&ann_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            tightened_mode, 0o600,
            "existing annotations.jsonl must be tightened to 0o600"
        );
        let lines: Vec<serde_json::Value> = fs::read_to_string(&ann_path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["id"], "snooze-4242-1700000000");
        assert_eq!(lines[0]["kind"], "snooze");
        assert_eq!(lines[0]["snooze_until_unix"], 1_700_001_800);
        assert_eq!(lines[1]["id"], "snooze-4242-1700000060");

        // Advisory flock serializes writers: holding LOCK_EX blocks a concurrent append until released.
        let holder = open_private_append(&ann_path).unwrap();
        lock_file_exclusive(&holder, &ann_path, "test lock").unwrap();
        let (tx, rx) = mpsc::channel();
        let locked_root = job_root.clone();
        let writer = std::thread::spawn(move || {
            record_snooze_annotation(&locked_root, "4242", 1_700_000_120, 1_700_005_400).unwrap();
            tx.send(()).unwrap();
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(80)).is_err(),
            "record_snooze_annotation must block while advisory lock is held"
        );
        drop(holder);
        rx.recv_timeout(Duration::from_secs(5))
            .expect("writer completes once advisory lock is released");
        writer.join().unwrap();
        assert_eq!(fs::read_to_string(&ann_path).unwrap().lines().count(), 3);

        // Reject unsafe paths and invalid job IDs.
        assert!(record_snooze_annotation(Path::new(""), "4242", 1, 2).is_err());
        assert!(
            record_snooze_annotation(&tmp.path().join("a/../escape"), "4242", 1, 2).is_err(),
            "must reject '..' traversal"
        );
        assert!(
            record_snooze_annotation(&tmp.path().join("bad\npath"), "4242", 1, 2).is_err(),
            "must reject control characters"
        );
        assert!(
            record_snooze_annotation(&job_root, "../evil", 1, 2).is_err(),
            "must reject invalid job_id"
        );

        let file_as_dir = tmp.path().join("not-a-dir");
        fs::write(&file_as_dir, "plain").unwrap();
        assert!(record_snooze_annotation(&file_as_dir, "4242", 1, 2).is_err());

        let symlink_root = tmp.path().join("symlink-root");
        symlink(&job_root, &symlink_root).unwrap();
        assert!(
            record_snooze_annotation(&symlink_root, "4242", 1, 2).is_err(),
            "must refuse symlink job_root"
        );
        let trailing_slash_symlink = PathBuf::from(format!("{}/", symlink_root.display()));
        assert!(
            record_snooze_annotation(&trailing_slash_symlink, "4242", 1, 2).is_err(),
            "must refuse symlink job_root even with trailing slash"
        );

        let victim_dir = tmp.path().join("victim-job");
        fs::create_dir_all(&victim_dir).unwrap();
        let outside_target = tmp.path().join("outside.txt");
        fs::write(&outside_target, "untouched").unwrap();
        symlink(&outside_target, victim_dir.join("annotations.jsonl")).unwrap();
        assert!(
            record_snooze_annotation(&victim_dir, "4242", 1, 2).is_err(),
            "must refuse symlink annotations.jsonl"
        );
        assert_eq!(fs::read_to_string(&outside_target).unwrap(), "untouched");

        let broken_link_dir = tmp.path().join("broken-link-job");
        fs::create_dir_all(&broken_link_dir).unwrap();
        symlink(
            tmp.path().join("does-not-exist"),
            broken_link_dir.join("annotations.jsonl"),
        )
        .unwrap();
        assert!(
            record_snooze_annotation(&broken_link_dir, "4242", 1, 2).is_err(),
            "must refuse broken symlink annotations.jsonl"
        );

        let dir_as_ann = tmp.path().join("dir-as-ann");
        fs::create_dir_all(dir_as_ann.join("annotations.jsonl")).unwrap();
        assert!(
            record_snooze_annotation(&dir_as_ann, "4242", 1, 2).is_err(),
            "must refuse directory at annotations.jsonl"
        );
    }

    #[cfg(unix)]
    #[test]
    fn local_minute_of_day_uses_in_process_localtime_r_with_valid_minutes() {
        let now_min = local_minute_of_day().expect("localtime_r returns local minute");
        assert!(now_min < 24 * 60, "out of range: {now_min}");

        // Mid-January timestamp (well clear of any DST transition): adding 60s
        // advances local minute of day by exactly 1 modulo 1440.
        let base_unix: i64 = 1_768_478_400; // 2026-01-15T12:00:00Z
        let m0 = local_minute_of_day_at(base_unix).expect("base timestamp");
        let m1 = local_minute_of_day_at(base_unix + 60).expect("base + 60s");
        let m60 = local_minute_of_day_at(base_unix + 3_600).expect("base + 1h");
        assert_eq!(m1, (m0 + 1) % (24 * 60));
        assert_eq!(m60, (m0 + 60) % (24 * 60));
    }
}
