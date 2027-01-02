//! Canonical `snapshot.json` model, `AttentionSummary × Freshness` urgency
//! reducer, alert-transition detection, dead-poller staleness clamp, atomic
//! persistence, and `--demo` mode.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};

use crate::fs_lock::write_private_atomic;
pub use crate::fs_lock::{STATE_LOCK_FILE, StateLock};
pub use crate::keys::{
    JobCardKey, job_card_key, job_card_key_for, job_cluster_key, project_identity_key, session_key,
};
use crate::sanitize::validate_safe_ident;
use crate::shell::resolved_fix_command;

/// Schema version of the persisted `snapshot.json` contract.
pub const SNAPSHOT_SCHEMA_VERSION: u32 = 1;
/// Schema version of the compact `prompt.json` digest written alongside `snapshot.json`.
pub const PROMPT_DIGEST_SCHEMA_VERSION: u32 = 1;
/// Compact shell-prompt digest file written atomically alongside `snapshot.json`.
pub const PROMPT_DIGEST_FILE: &str = "prompt.json";
/// Maximum number of terminal (finished) job cards retained in `snapshot.json`
/// so large historical projects stay bounded well below 1 MiB.
pub const MAX_SNAPSHOT_TERMINAL_JOBS: usize = 100;
/// Age threshold (7 days) after which seen or non-urgent terminal jobs are aged
/// out of `snapshot.json`.
pub const TERMINAL_JOB_RETENTION_SECONDS: u64 = 7 * 24 * 3600;
/// Maximum number of compact job summaries retained in `prompt.json`.
pub const MAX_PROMPT_DIGEST_JOBS: usize = 32;
/// Maximum number of GPU-utilization samples kept per job card.
pub const GPU_UTIL_HISTORY_MAX: usize = 30;
/// Maximum number of telemetry pattern findings kept per job card.
pub const PATTERN_FINDINGS_MAX: usize = 6;
/// How long an alert transition, and a released alert (`banner_alerts`),
/// stays in `snapshot.json` so late readers (the macOS app opening after a
/// poll) still see it.
pub const TRANSITION_RETENTION_SECONDS: u64 = 600;
/// Upper bound on the job transitions, on the session transitions, and on
/// the released alerts carried in one snapshot.
pub const MAX_TRANSITIONS: usize = 8;
/// Profile name that alerts and job card keys use for jobs of a project
/// without a profile.
pub const LOCAL_PROFILE: &str = "local";

/// Reduced visual urgency state (explicitly ordered for worst-wins reduction;
/// does NOT reuse wire `AttentionLevel`'s declaration order).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, Default, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum VisualAttention {
    /// No active or unacknowledged jobs requiring attention.
    #[default]
    None,
    /// At least one unseen completed job without active issues.
    Completed,
    /// Active jobs running normally with all configured services healthy.
    Healthy,
    /// Active jobs queued, starting, or bootstrapping.
    Progressing,
    /// Active or terminal jobs with non-fatal degradation warnings.
    Degraded,
    /// Unseen terminal failure or live job requiring operator intervention.
    ActionRequired,
}

impl VisualAttention {
    /// Numeric priority rank (`0` = `None` .. `5` = `ActionRequired`) for worst-wins reduction.
    #[must_use]
    pub const fn urgency_rank(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Completed => 1,
            Self::Healthy => 2,
            Self::Progressing => 3,
            Self::Degraded => 4,
            Self::ActionRequired => 5,
        }
    }

    /// Returns the more urgent of `self` and `other`.
    #[must_use]
    pub fn worst(self, other: Self) -> Self {
        if other.urgency_rank() > self.urgency_rank() {
            other
        } else {
            self
        }
    }

    /// Stable snake-case string representation matching `snapshot.json`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Completed => "completed",
            Self::Healthy => "healthy",
            Self::Progressing => "progressing",
            Self::Degraded => "degraded",
            Self::ActionRequired => "action_required",
        }
    }
}

/// Observer transport freshness axis (orthogonal to [`VisualAttention`]).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, Default, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Freshness {
    /// Observation is current within the configured freshness window.
    Live,
    /// Last observation is older than the freshness window or polling is paused.
    Stale,
    /// Default: nothing was observed.
    #[default]
    Offline,
    /// Remote SSH ControlMaster session is absent; interactive 2FA login needed.
    AuthRequired,
}

impl Freshness {
    /// Numeric severity rank (`0` = `Live` .. `3` = `AuthRequired`) for worst-wins reduction.
    #[must_use]
    pub const fn worst_rank(self) -> u8 {
        match self {
            Self::Live => 0,
            Self::Stale => 1,
            Self::Offline => 2,
            Self::AuthRequired => 3,
        }
    }

    /// Returns the more degraded freshness state of `self` and `other`.
    #[must_use]
    pub fn worst(self, other: Self) -> Self {
        if other.worst_rank() > self.worst_rank() {
            other
        } else {
            self
        }
    }

    /// Returns `true` when icons should render hollow (any state other than [`Self::Live`]).
    #[must_use]
    pub const fn is_hollow(self) -> bool {
        !matches!(self, Self::Live)
    }

    /// Stable snake-case string representation matching `snapshot.json`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Stale => "stale",
            Self::Offline => "offline",
            Self::AuthRequired => "auth_required",
        }
    }
}

/// One chronological supervisor event row in a job's post-mortem timeline.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PostMortemEventRow {
    /// Monotonic supervisor event sequence number.
    pub seq: u64,
    /// Unix timestamp (seconds) when the event occurred.
    pub ts_unix: u64,
    /// Service name associated with this event.
    pub service: String,
    /// Exit status code if the event represents a process exit.
    pub exit_code: Option<i32>,
    /// Supervisor stop reason (for example `cleanup` or `oom`), if recorded.
    pub stop_reason: Option<String>,
    /// Compute node hostname where the event occurred, if recorded.
    pub node: Option<String>,
    /// Whether this exit was collateral teardown after an earlier root failure.
    pub collateral: bool,
}

/// Factual post-mortem summary attached to failed jobs or jobs with crashed services.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct PostMortemSnapshot {
    /// Short factual outcome summary (for example `OUT_OF_MEMORY · exit 137 (SIGKILL)`).
    pub outcome: String,
    /// Root failing exit code, if known.
    pub exit_code: Option<i32>,
    /// Likely root cause summarized from supervisor/accounting evidence.
    pub likely_cause: Option<String>,
    /// The next command as `hpc-compose` suggested it, without a target.
    pub fix: Option<String>,
    /// `fix` resolved against this card's target: run from the project root
    /// and with the card's `--profile` and `--remote` (e.g. `cd /work/proj &&
    /// hpc-compose stats --job-id 501 --profile gpu --remote=u@host`). Copy
    /// and show this one; `None` when `fix` is `None` or is not an
    /// `hpc-compose` command.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix_command: Option<String>,
    /// Canonical validated next command resolved against this card's verified
    /// target (`project_root`, `--profile`, `--remote`), emitted alongside
    /// `fix_command` for thin UI consumers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_command: Option<String>,
    /// What `hpc-compose` advises changing before the next run, as prose
    /// (`failure.recommendation`). Empty until the CLI sends one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommendation: Option<String>,
    /// Active lifecycle phase at the time of failure, if recorded.
    pub phase_at_failure: Option<String>,
    /// Post-run verification verdict, if assertions ran.
    pub verify_verdict: Option<String>,
    /// Structured chronological failure timeline rows.
    pub timeline: Vec<PostMortemEventRow>,
    /// Supervisor events as pre-formatted by hpc-compose (`failure.event_chain`
    /// in `jobs list --with-status`), oldest first. Shown verbatim: the strings
    /// carry no structure to rebuild timeline rows from.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub event_chain: Vec<String>,
}

/// Compact live utilization summary for one job. Every field is optional so
/// payloads from older `hpc-compose` binaries without telemetry decode cleanly.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct TelemetryBrief {
    /// Latest aggregate GPU utilization percentage (`0..=100`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<f64>,
    /// Latest GPU memory used in GiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_used_gib: Option<f64>,
    /// Total allocated GPU memory capacity in GiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_total_gib: Option<f64>,
    /// Latest aggregate GPU power draw in Watts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub power_w: Option<f64>,
    /// Aggregate GPU power limit in Watts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub power_limit_w: Option<f64>,
    /// Latest aggregate CPU utilization percentage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_util_pct: Option<f64>,
    /// Most recent GPU-utilization samples, oldest first, at most
    /// [`GPU_UTIL_HISTORY_MAX`]. `None` marks a telemetry gap and must never be
    /// drawn as 0 %.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpu_util_history: Vec<Option<u8>>,
    /// Fraction of expected telemetry intervals with valid samples (`0..=100`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry_uptime_pct: Option<f64>,
    /// Distinct physical GPUs in the latest sample; never 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_count: Option<u32>,
    /// Seconds between two slots of `gpu_util_history` and
    /// `cpu_util_history`; never 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_interval_seconds: Option<u64>,
    /// Time of the last slot of both histories.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_end_unix: Option<u64>,
    /// Most recent CPU-utilization samples, laid out like `gpu_util_history`:
    /// oldest first, at most [`GPU_UTIL_HISTORY_MAX`], `None` for a gap.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cpu_util_history: Vec<Option<u8>>,
    /// Telemetry pattern findings of a running job, most severe first, at
    /// most [`PATTERN_FINDINGS_MAX`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pattern_findings: Vec<PatternFindingBrief>,
    /// Span of telemetry the findings were computed over; never 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern_window_seconds: Option<u64>,
    /// When the newest GPU sample was taken: the reading `gpu_util_pct`,
    /// `vram_*`, `power_*`, and `gpu_count` come from. Measured per
    /// collector, so a fresh CPU sample never makes old GPU readings look
    /// current. `None` from an `hpc-compose` that does not report it (then
    /// `history_end_unix`, the newest sample of either collector, is the
    /// best known bound).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_sampled_at_unix: Option<u64>,
    /// When the newest CPU sample was taken (the reading of `cpu_util_pct`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_sampled_at_unix: Option<u64>,
}

/// Seconds after which a collector's latest reading is no longer current:
/// at least five minutes, and never less than five history slots, so one
/// late sample does not flip a reading to "last seen".
pub const TELEMETRY_STALE_AFTER_SECONDS: u64 = 300;

/// A telemetry collector whose latest reading has a measurement time of its
/// own (see [`TelemetryBrief::gpu_sampled_at_unix`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Collector {
    /// GPU telemetry sampler (utilization, VRAM, power).
    Gpu,
    /// CPU telemetry sampler.
    Cpu,
}

impl TelemetryBrief {
    /// When `collector`'s latest reading was measured: its own sample time,
    /// else the end of the histories (an upper bound from an older
    /// `hpc-compose`).
    #[must_use]
    pub fn sampled_at_unix(&self, collector: Collector) -> Option<u64> {
        match collector {
            Collector::Gpu => self.gpu_sampled_at_unix,
            Collector::Cpu => self.cpu_sampled_at_unix,
        }
        .or(self.history_end_unix)
    }

    /// Age threshold for this job's readings: [`TELEMETRY_STALE_AFTER_SECONDS`],
    /// or five history slots when the sampler is slower than that.
    #[must_use]
    pub fn stale_after_seconds(&self) -> u64 {
        self.history_interval_seconds
            .map_or(TELEMETRY_STALE_AFTER_SECONDS, |slot| {
                slot.saturating_mul(5).max(TELEMETRY_STALE_AFTER_SECONDS)
            })
    }

    /// Whether `collector`'s latest reading is older than
    /// [`Self::stale_after_seconds`] at `now_unix`; `false` when it has no
    /// reading or no known measurement time.
    #[must_use]
    pub fn is_reading_stale(&self, collector: Collector, now_unix: u64) -> bool {
        let has_reading = match collector {
            Collector::Gpu => self.gpu_util_pct.is_some() || self.power_w.is_some(),
            Collector::Cpu => self.cpu_util_pct.is_some(),
        };
        has_reading
            && self
                .sampled_at_unix(collector)
                .is_some_and(|at| now_unix.saturating_sub(at) > self.stale_after_seconds())
    }
}

/// One telemetry pattern finding of a running job (`pattern_findings[]` in
/// the telemetry of `hpc-compose jobs list`), such as periodic GPU
/// utilization dips. A finding is an insight, not an alert: it never changes
/// a job's attention level, the fleet counts, or the alert transitions.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PatternFindingBrief {
    /// Detector identifier such as `periodic_dips` (`[a-z0-9_]+`).
    pub id: String,
    /// `info`, `warn`, or `critical`. An identifier this version does not
    /// know is kept and treated like `info`.
    pub severity: String,
    /// Name of the pattern (`Periodic GPU utilization dips`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,
    /// One phrase for a one-line surface (`dips to 45% about every 1m`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub short_summary: String,
    /// The full explanation in sentences.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub summary: String,
}

impl PatternFindingBrief {
    /// Display order of findings: `critical` (0), `warn` (1), then `info`
    /// and every unknown severity (2).
    #[must_use]
    pub fn severity_rank(&self) -> u8 {
        match self.severity.as_str() {
            "critical" => 0,
            "warn" => 1,
            _ => 2,
        }
    }

    /// The text a one-line surface shows: `short_summary`, else `title`,
    /// else `summary`.
    #[must_use]
    pub fn headline(&self) -> &str {
        [&self.short_summary, &self.title, &self.summary]
            .into_iter()
            .find(|text| !text.is_empty())
            .map_or("", String::as_str)
    }
}

/// One service inside a job, as last observed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ServiceBrief {
    /// Service name declared in the Compose spec.
    pub name: String,
    /// `running`, `ready`, `starting`, `exited`, `failed`, or `stopped`.
    pub status: String,
    /// Whether the service currently passes its readiness probe (or needs none).
    #[serde(default)]
    pub ready: bool,
    /// Readiness probe target such as `http:8000` or `tcp:6379`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness_label: Option<String>,
    /// Compute node running or hosting this service, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Upstream service names this service depends on.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    /// Number of supervisor-driven restarts recorded for this service.
    #[serde(default)]
    pub restarts: u32,
    /// Most recent process exit code, if the service has exited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// Whether this service exiting ends the whole job.
    #[serde(default)]
    pub completes_job: bool,
    /// Latest GPU utilization attributed to this service, 0 to 100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<f64>,
    /// GPUs attributed to this service; never 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_count: Option<u32>,
    /// Dependencies whose `depends_on` condition is not yet met.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiting_on: Vec<String>,
}

impl ServiceBrief {
    /// Ready, running without a probe, or a one-shot that exited cleanly.
    #[must_use]
    pub fn is_settled(&self) -> bool {
        // `running` is hpc-compose's status for an active service without a
        // readiness probe, so there is nothing left to wait for.
        self.ready
            || self.status == "running"
            || (self.status == "exited" && self.exit_code == Some(0))
    }
}

/// Alert-worthy change of one job between two consecutive polls.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TransitionKind {
    /// Terminal job that newly needs action (failed, timed out, OOM-killed).
    Failed,
    /// Live job that is newly degraded, or newly needs operator action
    /// (then the transition is `urgent`).
    Degraded,
    /// Terminal job that newly finished cleanly.
    Completed,
    /// Live job whose services newly all report ready.
    Ready,
    /// Live job that was degraded or needed operator action in the previous
    /// poll and now is neither.
    Recovered,
}

impl TransitionKind {
    /// Stable snake-case string representation matching `snapshot.json`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Failed => "failed",
            Self::Degraded => "degraded",
            Self::Completed => "completed",
            Self::Ready => "ready",
            Self::Recovered => "recovered",
        }
    }
}

/// One alert-worthy job state transition retained in `snapshot.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AlertTransition {
    /// Slurm or local job ID.
    pub job_id: String,
    /// Sanitized display name of the job.
    pub display_name: String,
    /// Optional settings profile for cluster qualification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Optional SSH remote destination for cluster qualification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<String>,
    /// Transition category (`failed`, `degraded`, `completed`, `ready`, `recovered`).
    pub kind: TransitionKind,
    /// Human-readable one-line summary of the change.
    pub summary: String,
    /// Unix timestamp (seconds) when the transition was first observed.
    pub at_unix: u64,
    /// Whether this transition requires urgent notification delivery.
    pub urgent: bool,
}

impl AlertTransition {
    /// Settings profile and remote host of this job.
    #[must_use]
    pub fn cluster_key(&self) -> String {
        job_cluster_key(self.profile.as_deref(), self.remote.as_deref())
    }

    /// Typed cluster-qualified key referencing this job card.
    #[must_use]
    pub fn key(&self) -> JobCardKey<'_> {
        JobCardKey::new(
            self.profile.as_deref(),
            self.remote.as_deref(),
            &self.job_id,
        )
    }

    /// Cluster-qualified job card key (`<cluster_key>/<job_id>`).
    #[must_use]
    pub fn card_key(&self) -> String {
        self.key().encode()
    }
}

/// Sign-in change of one cluster session between two polls.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum SessionTransitionKind {
    /// The session was live and now needs an interactive (2FA) sign-in.
    SignInRequired,
    /// The session needed sign-in and is live again.
    Reconnected,
}

impl SessionTransitionKind {
    /// Stable snake-case string representation matching `snapshot.json`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SignInRequired => "sign_in_required",
            Self::Reconnected => "reconnected",
        }
    }
}

/// Alert-worthy change of one cluster session between two polls.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionTransition {
    /// Display profile or fallback login-host label of the cluster session.
    pub profile: String,
    /// SSH login destination (`host` or `user@host`).
    pub login_host: String,
    /// Direction of the sign-in transition.
    pub kind: SessionTransitionKind,
    /// Human-readable one-line summary of the session change.
    pub summary: String,
    /// Unix timestamp (seconds) when the session transition was observed.
    pub at_unix: u64,
    /// Non-terminal jobs polled through this session.
    pub affected_jobs: usize,
}

/// One alert the notification ledger released to its sinks (see
/// `dispatch_alerts` in `notify.rs`). The macOS app posts these, and nothing
/// else, as native banners, so its banners follow quiet hours, the flap
/// guard, the array rate limit, and the later delivery of held-back alerts
/// like every other sink.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct BannerAlert {
    /// Stable identifier: the alert's dedup key in the ledger.
    pub id: String,
    /// Alert kind such as `job.failed` or `session.sign_in_required`.
    pub kind: String,
    /// Title as the sinks got it: neutral text without control characters.
    pub title: String,
    /// Body as the sinks got it; a coalesced burst ends in `(+N more)`.
    pub body: String,
    /// Whether the alert is urgent (a failure, or a running job that needs
    /// action). The macOS app plays the notification sound for these only.
    pub urgent: bool,
    /// The job card a job alert belongs to (see [`job_card_key`]); `None`
    /// for a session alert.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_card_key: Option<String>,
    /// The cluster session a session alert belongs to (see
    /// [`session_key`]); `None` for a job alert.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_key: Option<String>,
    /// When the ledger released the alert to the sinks.
    pub released_at_unix: u64,
    /// Configured sinks that failed to take the alert (`tmux`,
    /// `notify-send`, `ntfy`, `shell_hook`, `macos`), so a surface can say
    /// the alert was released but not delivered there.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_sinks: Vec<String>,
}

/// The login host without its `user@` part.
fn host_name(remote: &str) -> &str {
    remote.rsplit_once('@').map_or(remote, |(_, host)| host)
}

/// Short cluster name: the profile, the host (without `user@`), both as
/// `profile on host` when a profile is shared by several hosts, or `local`.
#[must_use]
pub fn cluster_label(profile: Option<&str>, remote: Option<&str>) -> String {
    match (
        profile.filter(|p| !p.is_empty()),
        remote.filter(|r| !r.is_empty()),
    ) {
        (Some(profile), Some(remote)) => format!("{profile} on {}", host_name(remote)),
        (Some(profile), None) => profile.to_string(),
        (None, Some(remote)) => host_name(remote).to_string(),
        (None, None) => LOCAL_PROFILE.to_string(),
    }
}

/// Persisted summary card for one tracked job in `snapshot.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct JobCardSnapshot {
    /// Slurm job ID or local tracked job ID (`local-<ts>-<pid>`).
    pub job_id: String,
    /// Sanitized display name derived from Compose project/job metadata.
    pub display_name: String,
    /// Display alias of the tracked project that produced this card.
    pub project_alias: String,
    /// Local filesystem directory of the tracked project.
    pub project_root: String,
    /// The Compose file the tracked project is configured with
    /// (`compose_file` in `projects.toml`), as written there. With
    /// `project_root`, `profile`, and `remote` it identifies the project that
    /// produced this card (see [`JobCardSnapshot::project_key`]); the alias
    /// is only a display name and may repeat.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_compose_file: Option<String>,
    /// More than one tracked project lists this job and none of them can be
    /// told apart as its owner, so `project_root` may not be the directory
    /// it was submitted from. Job-changing actions are left out of
    /// `actions` while this is set.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub target_ambiguous: bool,
    /// The tracked project configured Slurm mail for its jobs
    /// (`notify_email_configured` in `projects.toml`). Configured, not a
    /// delivery guarantee.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub notify_email_configured: bool,
    /// How specifically the producing project matches this job (see
    /// `fetch_guard::project_match`: 3 its Compose file, 2 its directory, 1
    /// under its root, 0 unverified). Picks one owner when several projects
    /// list the job; not written to `snapshot.json`.
    #[serde(skip)]
    pub project_match: u8,
    /// Copied from an earlier snapshot because its project could not be
    /// polled (not observed by the current poll); not written to
    /// `snapshot.json`.
    #[serde(skip)]
    pub carried_forward: bool,
    /// Hand-off actions (`hpc-compose-bar open --action <name>`) this job's
    /// lifecycle, backend, freshness, and target allow, the primary action
    /// first (see [`job_actions`]). Empty only in a snapshot written before
    /// the field existed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<String>,
    /// Local primary Compose path mapped from a terminal application job.
    /// The full stack is checked against status at handoff time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerun_file: Option<String>,
    /// Optional settings profile (`--profile`) for this job's cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Optional SSH remote destination (`--remote`) for this job's cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<String>,
    /// Pre-formatted short cluster name (`profile on host`, `profile`, `host`,
    /// or `local`) computed canonically by Rust for thin UI consumers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_label: Option<String>,
    /// Pre-formatted plain-language failure headline computed canonically by
    /// Rust when `post_mortem` is present (`None` for jobs without failure
    /// evidence).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_headline: Option<String>,
    /// Raw scheduler state reported by `hpc-compose` (for example `RUNNING`, `OUT_OF_MEMORY`).
    pub scheduler_state: String,
    /// Whether the job has reached a terminal state.
    pub terminal: bool,
    /// Reduced visual urgency state for this job card.
    pub attention: VisualAttention,
    /// Transport freshness of this job's latest observation.
    pub freshness: Freshness,
    /// Sanitized one-line summary headline.
    pub headline: String,
    /// Attention reason summaries, most important first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
    /// hpc-compose rule (`attention.reasons[].kind`, e.g. `service_failed`)
    /// behind each entry of `reasons`: same length and order, `""` where the
    /// upstream kind was missing or not a plain identifier.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reason_kinds: Vec<String>,
    /// Poll time at which this job was last observed; a job carried forward
    /// while its cluster cannot be polled keeps its last observation time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at_unix: Option<u64>,
    /// Unix timestamp when the job was submitted, when reported by `hpc-compose`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_at_unix: Option<u64>,
    /// Unix timestamp when a terminal job finished (reported by `hpc-compose`,
    /// or stamped when first observed transitioning to a terminal state).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_unix: Option<u64>,
    /// Active declared lifecycle phase name, if reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_phase: Option<String>,
    /// Elapsed allocation walltime in seconds, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_elapsed_seconds: Option<u64>,
    /// Requested allocation walltime limit in seconds, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_limit_seconds: Option<u64>,
    /// Latest aggregate GPU utilization percentage (`0..=100`), if reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<f64>,
    /// Number of nodes currently reporting telemetry/status for this allocation.
    pub observed_nodes: usize,
    /// Total expected node count for this allocation.
    pub expected_nodes: usize,
    /// Whether node coverage is sufficient for allocation-wide conclusions.
    pub supports_allocation_conclusions: bool,
    /// Rollup summary for sibling tasks of the same Slurm job array, if applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub array_summary: Option<String>,
    /// Factual post-mortem summary when the job failed or a service crashed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub post_mortem: Option<PostMortemSnapshot>,
    /// Whether the operator has acknowledged this terminal job via `ack`.
    #[serde(default)]
    pub seen: bool,
    /// Unix timestamp until which non-urgent alerts for this job are snoozed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snoozed_until_unix: Option<u64>,
    /// Compact live utilization and pattern-finding brief, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry: Option<TelemetryBrief>,
    /// Last-observed per-service statuses within this job.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub services: Vec<ServiceBrief>,
}

impl JobCardSnapshot {
    /// Settings profile and remote host of this job.
    #[must_use]
    pub fn cluster_key(&self) -> String {
        job_cluster_key(self.profile.as_deref(), self.remote.as_deref())
    }

    /// Identity of the tracked project that produced this card (see
    /// [`project_identity_key`]).
    #[must_use]
    pub fn project_key(&self) -> String {
        project_identity_key(
            &self.project_root,
            self.project_compose_file.as_deref(),
            self.profile.as_deref(),
            self.remote.as_deref(),
        )
    }

    /// Short cluster name for one-line surfaces and alerts: the profile,
    /// the login host's name without the user, both (`gpu on
    /// login.example`), or `local`.
    #[must_use]
    pub fn cluster_label(&self) -> String {
        cluster_label(self.profile.as_deref(), self.remote.as_deref())
    }

    /// Typed cluster-qualified key referencing this job card.
    #[must_use]
    pub fn key(&self) -> JobCardKey<'_> {
        JobCardKey::new(
            self.profile.as_deref(),
            self.remote.as_deref(),
            &self.job_id,
        )
    }

    /// Cluster-qualified job card key (`<cluster_key>/<job_id>`).
    #[must_use]
    pub fn card_key(&self) -> String {
        self.key().encode()
    }

    /// The job waits in the queue: nothing of it has run yet.
    #[must_use]
    pub fn is_queued(&self) -> bool {
        !self.terminal && is_queued_scheduler_state(&self.scheduler_state)
    }

    /// The job ended without succeeding. Stays true after the failure was
    /// acknowledged (`attention` then becomes `none`), so the primary action
    /// remains Debug.
    #[must_use]
    pub fn ended_in_failure(&self) -> bool {
        self.terminal
            && (self.attention == VisualAttention::ActionRequired
                || self.post_mortem.is_some()
                || !matches!(
                    scheduler_state_word(&self.scheduler_state),
                    "COMPLETED" | "CANCELLED"
                ))
    }

    /// Runs on the local backend (no Slurm, no `srun` into services).
    #[must_use]
    pub fn is_local_backend(&self) -> bool {
        self.remote.is_none() && self.job_id.starts_with("local-")
    }

    /// Timestamp used to age and rank terminal jobs in bounded snapshots:
    /// prefers `finished_at_unix`, then `submitted_at_unix`, falling back to
    /// `observed_at_unix`.
    #[must_use]
    pub fn terminal_recency_unix(&self) -> Option<u64> {
        self.finished_at_unix
            .or(self.submitted_at_unix)
            .or(self.observed_at_unix)
    }
}

/// First word of a scheduler state without trailing marks
/// (`CANCELLED by 1234` -> `CANCELLED`; `sacct` truncates that to
/// `CANCELLED+`, which also reads `CANCELLED`). The macOS app's
/// `schedulerStateName` applies the same rule.
fn scheduler_state_word(state: &str) -> &str {
    let word = state.split_whitespace().next().unwrap_or_default();
    let end = word
        .find(|c: char| !(c.is_alphabetic() || c == '_'))
        .unwrap_or(word.len());
    &word[..end]
}

/// Returns `true` when `state` is a queued or held scheduler state aligned with
/// core CLI `JobState::is_queued()` (`PENDING`, `CONFIGURING`, `REQUEUED`,
/// `REQUEUE_HOLD`, `REQUEUE_FED`, `RESV_DEL_HOLD`, `SPECIAL_EXIT`): the job
/// holds no running allocation yet.
#[must_use]
pub fn is_queued_scheduler_state(state: &str) -> bool {
    matches!(
        scheduler_state_word(state),
        "PENDING"
            | "CONFIGURING"
            | "REQUEUED"
            | "REQUEUE_HOLD"
            | "REQUEUE_FED"
            | "RESV_DEL_HOLD"
            | "SPECIAL_EXIT"
    )
}

/// Telemetry- and phase-reactive companion pet state derived deterministically
/// from a [`BarSnapshot`] (mirrored 1:1 by `PetState` in macOS Swift
/// `HpcComposeBarCore`).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, Default)]
#[serde(rename_all = "snake_case")]
pub enum PetState {
    /// Fleet idle with no active or unacknowledged jobs.
    #[default]
    Sleeping,
    /// Queued, starting, or loading model weights/dependencies.
    Loading,
    /// Active jobs running at moderate load.
    Working,
    /// Active GPU workload running at high utilization (`>= 75%`).
    Sprinting,
    /// Active job approaching power or VRAM limits (`>= 90%`).
    Sweating,
    /// Active job triggering an idle-resource watchdog warning.
    Dozing,
    /// Fleet idle except for unseen clean completions.
    Celebrating,
    /// Fleet has an active alert, failure, or degraded telemetry coverage.
    Alert,
}

impl PetState {
    /// All eight reactive [`PetState`] variants in canonical order.
    pub const ALL: [Self; 8] = [
        Self::Sleeping,
        Self::Loading,
        Self::Working,
        Self::Sprinting,
        Self::Sweating,
        Self::Dozing,
        Self::Celebrating,
        Self::Alert,
    ];

    /// Stable snake-case identifier matching Swift `PetState`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sleeping => "sleeping",
            Self::Loading => "loading",
            Self::Working => "working",
            Self::Sprinting => "sprinting",
            Self::Sweating => "sweating",
            Self::Dozing => "dozing",
            Self::Celebrating => "celebrating",
            Self::Alert => "alert",
        }
    }

    /// Short human-readable status note for tray tooltips and accessibility.
    #[must_use]
    pub const fn status_note(self) -> &'static str {
        match self {
            Self::Sleeping => "sleeping (idle)",
            Self::Loading => "loading (startup / model load)",
            Self::Working => "working (running)",
            Self::Sprinting => "sprinting (high GPU compute)",
            Self::Sweating => "sweating (near power or VRAM limit)",
            Self::Dozing => "dozing (idle GPU watchdog)",
            Self::Celebrating => "celebrating (completed)",
            Self::Alert => "alert (needs attention)",
        }
    }
}

fn job_is_idle_watchdog_warning(job: &JobCardSnapshot) -> bool {
    if job.terminal {
        return false;
    }
    if job.reason_kinds.iter().any(|k| {
        matches!(
            k.to_ascii_lowercase().as_str(),
            "undeclared_idle" | "gpu_idle" | "idle_watchdog" | "idle_gpu"
        )
    }) {
        return true;
    }
    if let Some(tel) = &job.telemetry
        && tel.pattern_findings.iter().any(|f| {
            matches!(
                f.id.to_ascii_lowercase().as_str(),
                "undeclared_idle" | "gpu_idle" | "idle_watchdog" | "sustained_idle"
            )
        })
    {
        return true;
    }
    job.reasons.iter().any(|r| {
        let lower = r.to_ascii_lowercase();
        lower.contains("undeclared idle")
            || lower.contains("idle watchdog")
            || lower.contains("gpu idle")
    })
}

fn job_is_alert(job: &JobCardSnapshot) -> bool {
    let unseen = !job.terminal || !job.seen;
    if unseen && job.attention == VisualAttention::ActionRequired {
        return true;
    }
    if job.terminal && !job.seen && job.ended_in_failure() {
        return true;
    }
    if !job.terminal
        && job.attention == VisualAttention::Degraded
        && !job_is_idle_watchdog_warning(job)
    {
        return true;
    }
    if !job.terminal
        && job
            .telemetry
            .as_ref()
            .and_then(|t| t.telemetry_uptime_pct)
            .is_some_and(|uptime| uptime < 50.0)
    {
        return true;
    }
    false
}

fn job_is_sweating(job: &JobCardSnapshot, now_unix: u64) -> bool {
    if job.terminal {
        return false;
    }
    let Some(tel) = &job.telemetry else {
        return false;
    };
    if tel.is_reading_stale(Collector::Gpu, now_unix) {
        return false;
    }
    if let (Some(power), Some(limit)) = (tel.power_w, tel.power_limit_w)
        && limit > 0.0
        && power / limit >= 0.90
    {
        return true;
    }
    if let (Some(used), Some(total)) = (tel.vram_used_gib, tel.vram_total_gib)
        && total > 0.0
        && used / total >= 0.90
    {
        return true;
    }
    tel.pattern_findings.iter().any(|f| {
        let id = f.id.to_ascii_lowercase();
        id.contains("thermal")
            || id.contains("power_cap")
            || id.contains("power_throttle")
            || id.contains("vram_pressure")
    })
}

fn job_is_loading(job: &JobCardSnapshot) -> bool {
    if job.terminal {
        return false;
    }
    if job.is_queued() {
        return true;
    }
    if let Some(phase) = &job.active_phase {
        let lower = phase.to_ascii_lowercase();
        if [
            "load", "startup", "init", "stage", "staging", "warmup", "warm_up", "boot", "download",
        ]
        .iter()
        .any(|needle| lower.contains(needle))
        {
            return true;
        }
    }
    if job.reason_kinds.iter().any(|k| {
        matches!(
            k.to_ascii_lowercase().as_str(),
            "expect_idle" | "declared_idle" | "starting"
        )
    }) {
        return true;
    }
    !job.services.is_empty() && job.services.iter().any(|s| !s.is_settled())
}

fn job_is_sprinting(job: &JobCardSnapshot, now_unix: u64) -> bool {
    if job.terminal {
        return false;
    }
    let gpu_util = job
        .telemetry
        .as_ref()
        .and_then(|t| {
            if t.is_reading_stale(Collector::Gpu, now_unix) {
                None
            } else {
                t.gpu_util_pct
            }
        })
        .or(job.gpu_util_pct);
    gpu_util.is_some_and(|pct| pct >= 75.0)
}

/// Derives the single fleet-level [`PetState`] deterministically from
/// `snapshot` at `now_unix` using the fixed priority order:
/// `Alert > Dozing > Sweating > Loading > Sprinting > Working > Celebrating > Sleeping`.
#[must_use]
pub fn derive_pet_state(snapshot: &BarSnapshot, now_unix: u64) -> PetState {
    if snapshot.worst_attention == VisualAttention::ActionRequired
        || snapshot.jobs.iter().any(job_is_alert)
    {
        return PetState::Alert;
    }
    let active: Vec<&JobCardSnapshot> = snapshot.jobs.iter().filter(|j| !j.terminal).collect();
    if active.iter().any(|j| job_is_idle_watchdog_warning(j)) {
        return PetState::Dozing;
    }
    if active.iter().any(|j| job_is_sweating(j, now_unix)) {
        return PetState::Sweating;
    }
    if active.iter().any(|j| job_is_loading(j)) {
        return PetState::Loading;
    }
    if active.iter().any(|j| job_is_sprinting(j, now_unix)) {
        return PetState::Sprinting;
    }
    if !active.is_empty() {
        return PetState::Working;
    }
    if snapshot.worst_attention == VisualAttention::Completed {
        return PetState::Celebrating;
    }
    PetState::Sleeping
}

/// Sets `array_summary` on every task of a job array with more than one
/// task card on its cluster: `array 501 · 10 tasks: 1 failed, 9 completed`,
/// failures first, so any one task's card tells how its siblings ended.
/// Cards of jobs that are not array tasks (no `_` in the ID) are untouched.
pub fn summarize_arrays(jobs: &mut [JobCardSnapshot]) {
    let master_of = |job: &JobCardSnapshot| -> Option<(String, String)> {
        let (master, _task) = job.job_id.split_once('_')?;
        Some((job.cluster_key(), master.to_string()))
    };
    let outcome = |job: &JobCardSnapshot| -> usize {
        if job.ended_in_failure() {
            0
        } else if job.attention == VisualAttention::ActionRequired
            || job.attention == VisualAttention::Degraded
        {
            1
        } else if job.is_queued() {
            3
        } else if !job.terminal {
            2
        } else if scheduler_state_word(&job.scheduler_state) == "COMPLETED" {
            4
        } else {
            5
        }
    };
    const LABELS: [&str; 6] = [
        "failed",
        "need attention",
        "running",
        "queued",
        "completed",
        "cancelled",
    ];
    let mut tallies: BTreeMap<(String, String), [usize; 6]> = BTreeMap::new();
    for job in jobs.iter() {
        if let Some(key) = master_of(job) {
            tallies.entry(key).or_default()[outcome(job)] += 1;
        }
    }
    for job in jobs.iter_mut() {
        let Some(key) = master_of(job) else {
            continue;
        };
        let Some(counts) = tallies.get(&key) else {
            continue;
        };
        let total: usize = counts.iter().sum();
        if total < 2 {
            continue;
        }
        let parts: Vec<String> = counts
            .iter()
            .zip(LABELS)
            .filter(|(n, _)| **n > 0)
            .map(|(n, label)| format!("{n} {label}"))
            .collect();
        job.array_summary = Some(format!(
            "array {} · {total} tasks: {}",
            key.1,
            parts.join(", ")
        ));
    }
}

/// Hand-off actions that change a job (as opposed to reading its state).
pub const JOB_CHANGING_ACTIONS: [&str; 5] = [
    "restart",
    "cancel-graceful",
    "cancel-queued",
    "rerun",
    "down",
];

/// The hand-off actions (`hpc-compose-bar open --action <name>`) a job card
/// offers, primary action first:
///
/// - ended in failure: `debug`, `logs`, `status`; ended otherwise: `status`,
///   `logs`. `rerun` when the application file maps to this project.
/// - queued: `watch`, `status`, and `cancel-queued` (withdraws it; a graceful
///   cancel would wait for a supervisor that has not started).
/// - running: `watch`, `logs`, `status`, `shell` (Slurm jobs only),
///   `restart`, and `cancel-graceful`.
///
/// Actions on the live job (`shell`, `restart`, cancels) need a current
/// observation. Nothing job-changing is offered while the card's target
/// project is ambiguous.
#[must_use]
pub fn job_actions(job: &JobCardSnapshot) -> Vec<String> {
    let mut actions: Vec<&str> = Vec::new();
    let current = job.freshness == Freshness::Live && !job.target_ambiguous;
    if job.terminal {
        if job.ended_in_failure() {
            actions.extend(["debug", "logs", "status"]);
        } else {
            actions.extend(["status", "logs"]);
        }
        if job.rerun_file.is_some() && !job.target_ambiguous {
            actions.push("rerun");
        }
    } else if job.is_queued() {
        actions.extend(["watch", "status"]);
        if current {
            actions.push("cancel-queued");
        }
    } else {
        actions.extend(["watch", "logs", "status"]);
        if current {
            if !job.is_local_backend() {
                actions.push("shell");
            }
            actions.extend(["restart", "cancel-graceful"]);
        }
    }
    actions.into_iter().map(str::to_string).collect()
}

/// SSH ControlMaster session status for one remote cluster target.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ClusterSessionSnapshot {
    /// Display label for this cluster session (`settings_profile` when
    /// configured, otherwise `login_host`).
    pub profile: String,
    /// Optional `settings.toml` profile name when explicitly configured on the
    /// tracked project (`None` for remote-only projects so hand-offs never pass
    /// a project alias or hostname as `--profile`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings_profile: Option<String>,
    /// SSH login destination (`host` or `user@host`).
    pub login_host: String,
    /// Current transport freshness of this cluster session.
    pub freshness: Freshness,
    /// Optional Unix timestamp when polling cap or estimated ControlPersist expires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_unix: Option<u64>,
    /// Policy basis explaining `deadline_unix` (`keepalive_cap`, `while_jobs_active`, etc.).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_basis: Option<String>,
    /// Some tracked project on this cluster configured Slurm mail. Mail is
    /// configured for that project's jobs, not for every job on the cluster,
    /// and configuring it guarantees no delivery.
    pub notify_email_configured: bool,
    /// Optional sanitized explanatory note (for example sign-in prompt or pause reason).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Root of the first tracked project polled through this session: the
    /// directory a sign-in hand-off runs in, so a profile defined in that
    /// project's `settings.toml` resolves. `None` in a snapshot written
    /// before the field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_root: Option<String>,
    /// `deadline_unix` is an estimate: the end of an assumed 600 s SSH
    /// `ControlPersist` window after the last poll, not a measured expiry of
    /// the connection. `false` when the deadline is a configured keepalive
    /// cap (or there is none).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deadline_is_estimate: bool,
    /// Pre-formatted impact summary for an `auth_required` session (for
    /// example `2 jobs not updating · Slurm mail configured for 1`), computed
    /// canonically by Rust for thin UI consumers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sign_in_detail: Option<String>,
}

impl ClusterSessionSnapshot {
    /// Returns the `settings.toml` profile name to pass to `--profile`, if any.
    /// For legacy snapshots written before `settings_profile` existed, falls
    /// back to `profile` only when it differs from `login_host` and is a valid
    /// safe identifier.
    #[must_use]
    pub fn effective_settings_profile(&self) -> Option<&str> {
        if let Some(sp) = self.settings_profile.as_deref() {
            return Some(sp);
        }
        (self.profile != self.login_host && validate_safe_ident("profile", &self.profile).is_ok())
            .then_some(self.profile.as_str())
    }
}

/// Reduced job and cluster-auth tallies across the fleet snapshot.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct FleetCounts {
    /// Count of jobs requiring immediate operator action.
    pub action_required: usize,
    /// Count of degraded jobs.
    pub degraded: usize,
    /// Count of queued or starting jobs.
    pub progressing: usize,
    /// Count of healthy running jobs.
    pub healthy: usize,
    /// Count of unseen cleanly completed jobs.
    pub completed_unseen: usize,
    /// Count of cluster sessions requiring interactive SSH sign-in.
    pub auth_required_clusters: usize,
}

/// How a tracked project fared in the poll that wrote the snapshot.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ProjectPollState {
    /// `hpc-compose jobs list` ran and its jobs are current.
    #[default]
    Live,
    /// The keepalive policy skipped it: no job of it was running. New jobs
    /// appear after a manual refresh (`poll --manual`).
    Paused,
    /// Its cluster needs an interactive sign-in; nothing was sent.
    AuthRequired,
    /// `hpc-compose` failed, timed out, or could not be started.
    Unreachable,
    /// `hpc-compose` answered with output this version cannot read.
    Unreadable,
    /// Its entry in `projects.toml` is invalid (profile or remote host).
    Misconfigured,
}

impl ProjectPollState {
    /// Stable snake-case string representation matching `snapshot.json`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Paused => "paused",
            Self::AuthRequired => "auth_required",
            Self::Unreachable => "unreachable",
            Self::Unreadable => "unreadable",
            Self::Misconfigured => "misconfigured",
        }
    }

    /// The poll failed for this project (as opposed to skipping it).
    #[must_use]
    pub const fn is_failure(self) -> bool {
        matches!(
            self,
            Self::Unreachable | Self::Unreadable | Self::Misconfigured
        )
    }
}

/// One tracked project of `projects.toml` as the last poll saw it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ProjectStatusSnapshot {
    /// Short display alias from `projects.toml`.
    pub alias: String,
    /// Local filesystem directory of the tracked project.
    pub project_root: String,
    /// Optional explicit Compose filename or relative path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compose_file: Option<String>,
    /// Optional cluster settings profile (`--profile`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Optional SSH remote destination (`--remote`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<String>,
    /// Poll outcome for this project in the latest snapshot.
    pub state: ProjectPollState,
    /// When `jobs list` last succeeded for this project; `None` if it never
    /// has (since this state directory exists).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_success_unix: Option<u64>,
    /// Whether the next automatic poll queries this project. `false` while
    /// the keepalive policy pauses it: then new jobs appear only after a
    /// manual refresh.
    pub automatic_polling: bool,
    /// Another entry of `projects.toml` has the same alias. Each entry is
    /// still tracked on its own; rename one so alerts and menus can tell
    /// them apart.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub duplicate_alias: bool,
    /// Why the project is not live (sanitized, at most 160 characters).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Local directories to watch for state changes, resolved via
    /// `hpc-compose context --format json` (`runtime_paths.{metadata_root,
    /// jobs_dir}`). Always empty for remote projects.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub watch_paths: Vec<String>,
}

impl ProjectStatusSnapshot {
    /// See [`project_identity_key`].
    #[must_use]
    pub fn identity_key(&self) -> String {
        project_identity_key(
            &self.project_root,
            self.compose_file.as_deref(),
            self.profile.as_deref(),
            self.remote.as_deref(),
        )
    }
}

/// What the snapshot as a whole can say about monitoring, so an empty job
/// list is never mistaken for an empty installation.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum MonitoringState {
    /// No poll has completed yet (no `snapshot.json`).
    #[default]
    FirstSync,
    /// `projects.toml` tracks no project.
    NoProjects,
    /// Every project was polled; at least one job is running or queued.
    Active,
    /// Every project was polled and no job is running or queued.
    ConnectedIdle,
    /// Some projects were polled, others were skipped or failed (see
    /// `projects`).
    Partial,
    /// No project was polled because the keepalive policy paused them all;
    /// new jobs appear after a manual refresh.
    Paused,
    /// No project was polled; a cluster needs an interactive sign-in.
    AuthRequired,
    /// No project was polled; `hpc-compose` failed or timed out.
    Unreachable,
    /// No project was polled; `hpc-compose` output could not be read.
    Unreadable,
    /// No project was polled; `projects.toml` entries are invalid.
    Misconfigured,
}

impl MonitoringState {
    /// Stable snake-case string representation matching `snapshot.json`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FirstSync => "first_sync",
            Self::NoProjects => "no_projects",
            Self::Active => "active",
            Self::ConnectedIdle => "connected_idle",
            Self::Partial => "partial",
            Self::Paused => "paused",
            Self::AuthRequired => "auth_required",
            Self::Unreachable => "unreachable",
            Self::Unreadable => "unreadable",
            Self::Misconfigured => "misconfigured",
        }
    }

    /// One line for a tooltip or menu header.
    #[must_use]
    pub const fn summary(self) -> &'static str {
        match self {
            Self::FirstSync => "waiting for the first poll",
            Self::NoProjects => "no projects tracked (add one to projects.toml)",
            Self::Active => "all projects updating",
            Self::ConnectedIdle => "connected · no running jobs",
            Self::Partial => "some projects not updating",
            Self::Paused => "paused · refresh manually to see new jobs",
            Self::AuthRequired => "sign-in needed",
            Self::Unreachable => "cannot reach hpc-compose · retrying",
            Self::Unreadable => "unreadable job records",
            Self::Misconfigured => "invalid projects.toml entry",
        }
    }
}

/// Reduces the per-project poll states into the fleet's [`MonitoringState`].
/// With no project polled, the most actionable failure names the state.
#[must_use]
pub fn reduce_monitoring_state(
    projects: &[ProjectStatusSnapshot],
    jobs: &[JobCardSnapshot],
) -> MonitoringState {
    if projects.is_empty() {
        return MonitoringState::NoProjects;
    }
    let live = projects
        .iter()
        .filter(|p| p.state == ProjectPollState::Live)
        .count();
    if live == projects.len() {
        return if jobs.iter().any(|j| !j.terminal) {
            MonitoringState::Active
        } else {
            MonitoringState::ConnectedIdle
        };
    }
    if live > 0 {
        return MonitoringState::Partial;
    }
    let any = |state: ProjectPollState| projects.iter().any(|p| p.state == state);
    if any(ProjectPollState::Misconfigured) {
        MonitoringState::Misconfigured
    } else if any(ProjectPollState::Unreadable) {
        MonitoringState::Unreadable
    } else if any(ProjectPollState::Unreachable) {
        MonitoringState::Unreachable
    } else if any(ProjectPollState::AuthRequired) {
        MonitoringState::AuthRequired
    } else {
        MonitoringState::Paused
    }
}

/// Canonical persisted `snapshot.json` document consumed by status-line
/// renderers, the Linux tray, and the macOS menu-bar app.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct BarSnapshot {
    /// Snapshot wire schema version (currently [`SNAPSHOT_SCHEMA_VERSION`]).
    pub schema_version: u32,
    /// Unix timestamp (seconds) when this snapshot was generated.
    pub generated_at_unix: u64,
    /// Configured polling interval in seconds.
    pub poll_interval_seconds: u64,
    /// Worst-wins reduced [`VisualAttention`] across the fleet.
    pub worst_attention: VisualAttention,
    /// Worst-wins reduced [`Freshness`] across active fleet observations.
    pub fleet_freshness: Freshness,
    /// Canonical fleet-level reactive [`PetState`] computed at
    /// `generated_at_unix` so thin UI consumers need not re-derive it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pet_state: Option<PetState>,
    /// Reduced job and auth-required cluster tallies.
    pub counts: FleetCounts,
    /// Tracked job cards in bounded display/retention order.
    pub jobs: Vec<JobCardSnapshot>,
    /// Remote cluster SSH session rows.
    pub sessions: Vec<ClusterSessionSnapshot>,
    /// Count of wake-up events coalesced by this poll.
    #[serde(default)]
    pub coalesced_wake_events: usize,
    /// Latest active per-job snooze deadline across the fleet, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snoozed_until_unix: Option<u64>,
    /// Earliest Unix timestamp when any deferred quiet-hours, flap-guard, or
    /// snoozed alert in the ledger can be released, so the macOS app can
    /// schedule a wake-up even when all jobs are terminal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_deferred_release_unix: Option<u64>,
    /// Recent alert transitions, newest first (see [`detect_transitions`] and
    /// [`retain_transitions`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub transitions: Vec<AlertTransition>,
    /// Recent cluster sign-in changes, newest first (see
    /// [`detect_session_transitions`] and [`retain_session_transitions`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub session_transitions: Vec<SessionTransition>,
    /// Alerts the notification ledger released to its sinks, newest first
    /// (see [`BannerAlert`] and [`retain_banner_alerts`]). Written even when
    /// empty: the macOS app posts its native banners from this list alone
    /// whenever the field is present, and from `transitions` only for a
    /// snapshot without it (one written before the field existed).
    #[serde(default)]
    pub banner_alerts: Vec<BannerAlert>,
    /// What monitoring can say as a whole (see [`MonitoringState`]).
    /// Missing in a snapshot written before the field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monitoring_state: Option<MonitoringState>,
    /// Every tracked project with its poll state, in `projects.toml` order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub projects: Vec<ProjectStatusSnapshot>,
    /// Newest successful `jobs list` of any project; `None` if none ever
    /// succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_success_unix: Option<u64>,
    /// The snapshot is fabricated example data (`poll --demo`): no job in it
    /// exists, so hand-offs and job control must be disabled. The next
    /// ordinary poll replaces it and resumes from the real snapshot it
    /// set aside.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub demo: bool,
    /// Age after which a collector's latest reading counts as old (see
    /// [`TelemetryBrief::stale_after_seconds`], which widens it for slow
    /// samplers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry_stale_after_seconds: Option<u64>,
}

/// Maps wire `AttentionLevel` (`ok`, `running`, `completed`, `degraded`,
/// `action_required`, `failed`) + acknowledgement state into [`VisualAttention`].
#[must_use]
pub fn map_wire_attention(wire: &str, terminal: bool, seen: bool) -> VisualAttention {
    if terminal && seen {
        return VisualAttention::None;
    }
    match wire {
        "action_required" | "failed" => VisualAttention::ActionRequired,
        "degraded" => VisualAttention::Degraded,
        "running" => VisualAttention::Progressing,
        "ok" => VisualAttention::Healthy,
        "completed" => VisualAttention::Completed,
        _ => VisualAttention::Progressing,
    }
}

/// Maps wire freshness string (`live`, `auth_required`, `offline`, or fallback
/// `stale`) into [`Freshness`].
#[must_use]
pub fn map_wire_freshness(wire: &str) -> Freshness {
    match wire {
        "live" => Freshness::Live,
        "auth_required" => Freshness::AuthRequired,
        "offline" => Freshness::Offline,
        _ => Freshness::Stale,
    }
}

/// Reduces job cards and cluster sessions into fleet-level `worst_attention`,
/// `fleet_freshness`, and `FleetCounts`.
///
/// A session that needs a sign-in always counts towards the freshness. Any
/// other session counts only while a running job is polled through it: a
/// paused cluster without running jobs does not hold the fleet's freshness back.
pub fn reduce_fleet(
    jobs: &[JobCardSnapshot],
    sessions: &[ClusterSessionSnapshot],
) -> (VisualAttention, Freshness, FleetCounts) {
    let mut worst = VisualAttention::None;
    let mut counts = FleetCounts::default();

    for job in jobs {
        let effective_attn = if job.terminal && job.seen {
            VisualAttention::None
        } else {
            job.attention
        };
        worst = worst.worst(effective_attn);
        match effective_attn {
            VisualAttention::ActionRequired => counts.action_required += 1,
            VisualAttention::Degraded => counts.degraded += 1,
            VisualAttention::Progressing => counts.progressing += 1,
            VisualAttention::Healthy => counts.healthy += 1,
            VisualAttention::Completed => counts.completed_unseen += 1,
            VisualAttention::None => {}
        }
    }

    let mut fresh = Freshness::Live;
    for s in sessions {
        if s.freshness == Freshness::AuthRequired {
            counts.auth_required_clusters += 1;
        }
        let has_active_job = active_jobs_on(s, jobs) > 0;
        if has_active_job || s.freshness == Freshness::AuthRequired {
            fresh = fresh.worst(s.freshness);
        }
    }
    for j in jobs {
        if !j.terminal {
            fresh = fresh.worst(j.freshness);
        }
    }

    (worst, fresh, counts)
}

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

fn needs_action(job: &JobCardSnapshot) -> bool {
    job.attention == VisualAttention::ActionRequired
}

fn is_failed(job: &JobCardSnapshot) -> bool {
    needs_action(job) && job.terminal
}

fn needs_live_action(job: &JobCardSnapshot) -> bool {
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

fn transition_summary(kind: TransitionKind, job: &JobCardSnapshot) -> String {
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
/// [`bound_snapshot_jobs`] or temporarily absent during a partial poll never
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
pub(crate) fn keep_urgent_first<T>(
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

fn same_session(a: &ClusterSessionSnapshot, b: &ClusterSessionSnapshot) -> bool {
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

/// Non-terminal jobs whose project polls through `session` (matching
/// `settings_profile` when present, or profile-less jobs on `login_host`).
fn active_jobs_on(session: &ClusterSessionSnapshot, jobs: &[JobCardSnapshot]) -> usize {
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
fn sign_in_summary(affected_jobs: usize, mail_jobs: usize) -> String {
    format!(
        "sign-in needed · {}",
        sign_in_detail(affected_jobs, mail_jobs)
    )
}

/// Running jobs on `session` whose project configured Slurm mail (none
/// when no project on the session did).
fn mail_jobs_on(session: &ClusterSessionSnapshot, jobs: &[JobCardSnapshot]) -> usize {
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

/// Empty offline snapshot returned when no cached `snapshot.json` exists yet
/// (never fabricates demo jobs unless `--demo` was requested explicitly).
#[must_use]
pub fn empty_offline_snapshot(now_unix: u64) -> BarSnapshot {
    let mut snapshot = BarSnapshot {
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        generated_at_unix: now_unix,
        poll_interval_seconds: 30,
        worst_attention: VisualAttention::None,
        fleet_freshness: Freshness::Offline,
        pet_state: Some(PetState::Sleeping),
        counts: FleetCounts::default(),
        jobs: Vec::new(),
        sessions: Vec::new(),
        coalesced_wake_events: 0,
        snoozed_until_unix: None,
        next_deferred_release_unix: None,
        transitions: Vec::new(),
        session_transitions: Vec::new(),
        banner_alerts: Vec::new(),
        // Shown only while no poll has written a snapshot yet.
        monitoring_state: Some(MonitoringState::FirstSync),
        ..BarSnapshot::default()
    };
    populate_presentation_fields(&mut snapshot, now_unix);
    snapshot
}

/// Applies the dead-poller staleness clamp (`now - generated_at > 2 * interval`):
/// live data turns stale. A sign-in need and an offline fleet stay what they
/// are, since an older snapshot cannot make them better.
#[must_use]
pub fn effective_freshness(snapshot: &BarSnapshot, now_unix: u64) -> Freshness {
    if matches!(
        snapshot.fleet_freshness,
        Freshness::AuthRequired | Freshness::Offline
    ) {
        return snapshot.fleet_freshness;
    }
    let max_age = snapshot.poll_interval_seconds.saturating_mul(2).max(10);
    if now_unix.saturating_sub(snapshot.generated_at_unix) > max_age {
        Freshness::Stale
    } else {
        snapshot.fleet_freshness
    }
}

/// Effective freshness of one job card or cluster session (mirrors
/// `BarSnapshot.effectiveItemFreshness` in `Models.swift`): an item recorded
/// as `Live` becomes `Offline` on an offline fleet, else `Stale` once the
/// snapshot is past its freshness window, while healthy clusters stay `Live`
/// when another cluster needs a sign-in.
#[must_use]
pub fn effective_item_freshness(
    snapshot: &BarSnapshot,
    item: Freshness,
    now_unix: u64,
) -> Freshness {
    if item != Freshness::Live {
        return item;
    }
    if snapshot.fleet_freshness == Freshness::Offline {
        return Freshness::Offline;
    }
    let max_age = snapshot.poll_interval_seconds.saturating_mul(2).max(10);
    if now_unix.saturating_sub(snapshot.generated_at_unix) > max_age {
        Freshness::Stale
    } else {
        Freshness::Live
    }
}

/// Compact per-job summary stored inside `prompt.json` for `hpc-compose prompt --source bar`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PromptJobDigest {
    /// Slurm or local job ID.
    pub job_id: String,
    /// Sanitized display name of the job.
    pub display_name: String,
    /// Local filesystem root of the tracked project.
    pub project_root: String,
    /// Optional settings profile for cluster qualification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Optional SSH remote destination for cluster qualification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<String>,
    /// Raw scheduler state string.
    pub scheduler_state: String,
    /// Whether the job has reached a terminal state.
    pub terminal: bool,
    /// Whether a terminal job ended in failure rather than clean completion/cancel.
    pub ended_in_failure: bool,
    /// Reduced visual urgency state.
    pub attention: VisualAttention,
    /// Transport freshness of the job's latest observation.
    pub freshness: Freshness,
    /// Unix timestamp when this job was last observed, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at_unix: Option<u64>,
    /// Active lifecycle phase name, if reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_phase: Option<String>,
    /// Elapsed allocation walltime in seconds, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_elapsed_seconds: Option<u64>,
    /// Latest finite GPU utilization percentage, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<f64>,
    /// Latest finite CPU utilization percentage, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_util_pct: Option<f64>,
    /// Whether the operator has acknowledged this terminal job.
    #[serde(default)]
    pub seen: bool,
}

impl PromptJobDigest {
    /// Projects one full [`JobCardSnapshot`] into a compact [`PromptJobDigest`].
    #[must_use]
    pub fn from_card(card: &JobCardSnapshot) -> Self {
        let gpu_util_pct = card
            .gpu_util_pct
            .or_else(|| card.telemetry.as_ref().and_then(|t| t.gpu_util_pct))
            .filter(|v| v.is_finite());
        let cpu_util_pct = card
            .telemetry
            .as_ref()
            .and_then(|t| t.cpu_util_pct)
            .filter(|v| v.is_finite());
        Self {
            job_id: card.job_id.clone(),
            display_name: card.display_name.clone(),
            project_root: card.project_root.clone(),
            profile: card.profile.clone(),
            remote: card.remote.clone(),
            scheduler_state: card.scheduler_state.clone(),
            terminal: card.terminal,
            ended_in_failure: card.ended_in_failure(),
            attention: card.attention,
            freshness: card.freshness,
            observed_at_unix: card.observed_at_unix,
            active_phase: card.active_phase.clone(),
            wall_elapsed_seconds: card.wall_elapsed_seconds,
            gpu_util_pct,
            cpu_util_pct,
            seen: card.seen,
        }
    }
}

/// Compact per-cluster session summary stored inside `prompt.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PromptSessionDigest {
    /// Display profile or fallback login-host label.
    pub profile: String,
    /// SSH login destination (`host` or `user@host`).
    pub login_host: String,
    /// Transport freshness of this session.
    pub freshness: Freshness,
}

/// Compact atomic shell-prompt digest (`prompt.json`) written alongside
/// `snapshot.json` so `hpc-compose prompt --source bar` stays O(1) and tiny
/// regardless of job history size.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BarPromptDigest {
    /// Prompt digest schema version (currently [`PROMPT_DIGEST_SCHEMA_VERSION`]).
    pub schema_version: u32,
    /// Unix timestamp (seconds) when the source snapshot was generated.
    pub generated_at_unix: u64,
    /// Configured polling interval in seconds.
    pub poll_interval_seconds: u64,
    /// Worst-wins reduced [`VisualAttention`] across the fleet.
    pub worst_attention: VisualAttention,
    /// Worst-wins reduced [`Freshness`] across active fleet observations.
    pub fleet_freshness: Freshness,
    /// Newest successful poll timestamp across tracked projects, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_success_unix: Option<u64>,
    /// Reduced fleet tallies.
    pub counts: FleetCounts,
    /// Total count of non-terminal jobs in the source snapshot.
    pub active_jobs: usize,
    /// Total count of unacknowledged failed terminal jobs.
    pub failed_unseen_jobs: usize,
    /// Total count of jobs retained in the source snapshot.
    pub total_jobs: usize,
    /// Highest-priority job summaries, capped at [`MAX_PROMPT_DIGEST_JOBS`].
    #[serde(default)]
    pub jobs: Vec<PromptJobDigest>,
    /// Compact cluster session summaries.
    #[serde(default)]
    pub sessions: Vec<PromptSessionDigest>,
    /// Whether the underlying snapshot was produced by `poll --demo`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub demo: bool,
}

fn prompt_job_priority(job: &JobCardSnapshot) -> u8 {
    if job.terminal && !job.seen && job.ended_in_failure() {
        6
    } else if !job.terminal && job.attention == VisualAttention::ActionRequired {
        5
    } else if !job.terminal && job.attention == VisualAttention::Degraded {
        4
    } else if !job.terminal && job.attention == VisualAttention::Progressing {
        3
    } else if !job.terminal {
        2
    } else if !job.seen {
        1
    } else {
        0
    }
}

impl BarPromptDigest {
    /// Builds the compact prompt digest directly from a [`BarSnapshot`].
    #[must_use]
    pub fn from_snapshot(snapshot: &BarSnapshot) -> Self {
        let active_jobs = snapshot.jobs.iter().filter(|j| !j.terminal).count();
        let failed_unseen_jobs = snapshot
            .jobs
            .iter()
            .filter(|j| j.terminal && !j.seen && j.ended_in_failure())
            .count();

        let mut ranked: Vec<(usize, &JobCardSnapshot)> = snapshot.jobs.iter().enumerate().collect();
        ranked.sort_by_key(|(idx, job)| {
            (
                std::cmp::Reverse(prompt_job_priority(job)),
                std::cmp::Reverse(job.observed_at_unix.unwrap_or(0)),
                *idx,
            )
        });
        ranked.truncate(MAX_PROMPT_DIGEST_JOBS);

        let jobs = ranked
            .into_iter()
            .map(|(_, card)| PromptJobDigest::from_card(card))
            .collect();
        let sessions = snapshot
            .sessions
            .iter()
            .map(|s| PromptSessionDigest {
                profile: s.profile.clone(),
                login_host: s.login_host.clone(),
                freshness: s.freshness,
            })
            .collect();

        Self {
            schema_version: PROMPT_DIGEST_SCHEMA_VERSION,
            generated_at_unix: snapshot.generated_at_unix,
            poll_interval_seconds: snapshot.poll_interval_seconds,
            worst_attention: snapshot.worst_attention,
            fleet_freshness: snapshot.fleet_freshness,
            last_success_unix: snapshot.last_success_unix,
            counts: snapshot.counts.clone(),
            active_jobs,
            failed_unseen_jobs,
            total_jobs: snapshot.jobs.len(),
            jobs,
            sessions,
            demo: snapshot.demo,
        }
    }
}

/// Bounds historical terminal jobs in `snapshot.json`:
/// - Never drops active (non-terminal) jobs.
/// - Ages out seen or non-urgent terminal jobs older than
///   [`TERMINAL_JOB_RETENTION_SECONDS`] using `finished_at_unix` /
///   `submitted_at_unix` (falling back to `observed_at_unix`).
/// - Caps retained terminal jobs at [`MAX_SNAPSHOT_TERMINAL_JOBS`], keeping
///   unseen failures first, then unseen completions, then newest terminal jobs
///   ranked by `finished_at_unix` / `submitted_at_unix` (falling back to
///   `observed_at_unix`).
pub fn bound_snapshot_jobs(jobs: &mut Vec<JobCardSnapshot>, now_unix: u64) {
    jobs.retain(|job| {
        if !job.terminal {
            return true;
        }
        let is_unseen_failure = !job.seen && job.ended_in_failure();
        if is_unseen_failure {
            return true;
        }
        let aged_out = job.terminal_recency_unix().is_some_and(|ts| {
            ts > 0 && now_unix.saturating_sub(ts) > TERMINAL_JOB_RETENTION_SECONDS
        });
        !aged_out
    });

    let terminal_indices: Vec<usize> = jobs
        .iter()
        .enumerate()
        .filter(|(_, j)| j.terminal)
        .map(|(i, _)| i)
        .collect();
    if terminal_indices.len() <= MAX_SNAPSHOT_TERMINAL_JOBS {
        return;
    }

    let mut ranked = terminal_indices;
    ranked.sort_by_key(|&idx| {
        let job = &jobs[idx];
        let tier: u8 = if !job.seen && job.ended_in_failure() {
            3
        } else if !job.seen && job.attention == VisualAttention::Completed {
            2
        } else if job.ended_in_failure() {
            1
        } else {
            0
        };
        (
            std::cmp::Reverse(tier),
            std::cmp::Reverse(job.terminal_recency_unix().unwrap_or(0)),
            idx,
        )
    });
    let keep: BTreeSet<usize> = ranked
        .into_iter()
        .take(MAX_SNAPSHOT_TERMINAL_JOBS)
        .collect();
    let mut index = 0usize;
    jobs.retain(|job| {
        let current = index;
        index += 1;
        !job.terminal || keep.contains(&current)
    });
}

/// Persists `snapshot.json` and the compact `prompt.json` digest atomically
/// (`tmp` + `sync_all` + `rename`) with `0o600` permissions so watchers and
/// `hpc-compose prompt` never see a partially written JSON file.
pub fn write_snapshot_atomic(state_dir: &Path, snapshot: &BarSnapshot) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(snapshot).context("failed to serialize snapshot")?;
    write_private_atomic(state_dir, SNAPSHOT_FILE, &bytes)?;
    write_prompt_digest_atomic(state_dir, snapshot)
}

/// Persists only the compact `prompt.json` digest atomically.
pub fn write_prompt_digest_atomic(state_dir: &Path, snapshot: &BarSnapshot) -> Result<()> {
    let digest = BarPromptDigest::from_snapshot(snapshot);
    let bytes = serde_json::to_vec(&digest).context("failed to serialize prompt digest")?;
    write_private_atomic(state_dir, PROMPT_DIGEST_FILE, &bytes)
}

/// Reads the compact `prompt.json` digest from `state_dir`.
pub fn read_prompt_digest(state_dir: &Path) -> Result<BarPromptDigest> {
    let target = state_dir.join(PROMPT_DIGEST_FILE);
    let raw = fs::read_to_string(&target)
        .with_context(|| format!("failed to read {}", target.display()))?;
    serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", target.display()))
}

/// Reads and parses `snapshot.json` from `state_dir`.
pub fn read_snapshot(state_dir: &Path) -> Result<BarSnapshot> {
    read_snapshot_file(state_dir, SNAPSHOT_FILE)
}

const SNAPSHOT_FILE: &str = "snapshot.json";

/// Where `poll --demo` keeps the real snapshot while `snapshot.json` shows
/// example data.
const SNAPSHOT_BEFORE_DEMO_FILE: &str = "snapshot.before-demo.json";

fn read_snapshot_file(state_dir: &Path, file_name: &str) -> Result<BarSnapshot> {
    let target = state_dir.join(file_name);
    let raw = fs::read_to_string(&target)
        .with_context(|| format!("failed to read {}", target.display()))?;
    serde_json::from_str(&raw).with_context(|| format!("failed to parse {}", target.display()))
}

/// Writes the example `snapshot` of `poll --demo`. A real `snapshot.json` is
/// set aside first (a demo already shown keeps the one set aside before it),
/// so the next ordinary poll compares against real monitoring state: its
/// alert baselines, carried jobs, and released alerts are untouched by the
/// demo.
pub fn write_demo_snapshot(state_dir: &Path, snapshot: &BarSnapshot) -> Result<()> {
    if let Ok(current) = read_snapshot(state_dir)
        && !current.demo
    {
        let bytes = serde_json::to_vec_pretty(&current).context("failed to serialize snapshot")?;
        write_private_atomic(state_dir, SNAPSHOT_BEFORE_DEMO_FILE, &bytes)?;
    }
    write_snapshot_atomic(state_dir, snapshot)
}

/// The last snapshot an ordinary poll wrote: `snapshot.json`, or while it
/// shows `poll --demo` data, the real snapshot the demo set aside (`None`
/// when there was none).
#[must_use]
pub fn read_previous_real_snapshot(state_dir: &Path) -> Option<BarSnapshot> {
    let current = read_snapshot(state_dir).ok()?;
    if !current.demo {
        return Some(current);
    }
    read_snapshot_file(state_dir, SNAPSHOT_BEFORE_DEMO_FILE)
        .ok()
        .filter(|set_aside| !set_aside.demo)
}

/// Removes the real snapshot `poll --demo` set aside, once an ordinary poll
/// replaced the demo.
pub fn discard_snapshot_set_aside_for_demo(state_dir: &Path) {
    let _ = fs::remove_file(state_dir.join(SNAPSHOT_BEFORE_DEMO_FILE));
}

/// Persistent local companion state (`brain-state.json`) tracking acknowledged
/// jobs, known terminal history, session keepalive clocks, active snoozes, and
/// pending alert transitions.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SeenState {
    /// Cluster-qualified keys (`<cluster_key>/<job_id>`) of acknowledged
    /// terminal jobs.
    #[serde(default)]
    pub seen_terminal_jobs: BTreeSet<String>,
    /// Cluster-qualified keys (`<cluster_key>/<job_id>`) of terminal jobs
    /// already observed on a previous poll, preventing historical jobs dropped
    /// from `snapshot.json` by [`bound_snapshot_jobs`] (or missing during a
    /// partial poll) from raising phantom alerts on later polls.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub known_terminal_jobs: BTreeSet<String>,
    /// Last definite session freshness (`Live` or `AuthRequired`) per
    /// [`session_key`], so `Live -> Stale/Offline -> AuthRequired` still
    /// triggers [`SessionTransitionKind::SignInRequired`].
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub last_definite_session_freshness: BTreeMap<String, Freshness>,
    /// Unix timestamp when each SSH ControlMaster session was first observed live,
    /// keyed by [`session_key`], for `CapHours` keepalive deadlines.
    #[serde(default)]
    pub session_opened_seen_unix: BTreeMap<String, u64>,
    /// Unix timestamp of the last remote poll activity per [`session_key`].
    #[serde(default)]
    pub last_mux_activity_unix: BTreeMap<String, u64>,
    /// Unix timestamp of the last completed poll across all projects.
    #[serde(default)]
    pub last_poll_unix: Option<u64>,
    /// Identity keys (see [`project_identity_key`]) of projects polled
    /// successfully at least once; state written before identity keys holds
    /// aliases. A project's first successful poll is a baseline that never
    /// raises alert transitions.
    #[serde(default)]
    pub baselined_projects: BTreeSet<String>,
    /// Active snooze expiry timestamps keyed by cluster-qualified job key
    /// (`<cluster_key>/<job_id>`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub snoozed_jobs_until_unix: BTreeMap<String, u64>,
    /// Transitions retained across a transient alert-ledger failure so the next
    /// poll replays them cleanly once the ledger recovers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_transitions: Vec<AlertTransition>,
    /// Session transitions retained across a transient alert-ledger failure.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_session_transitions: Vec<SessionTransition>,
}

impl SeenState {
    /// Returns `true` when the identified terminal job has been acknowledged.
    #[must_use]
    pub fn is_job_seen(&self, key: JobCardKey<'_>) -> bool {
        self.seen_terminal_jobs.contains(&key.encode())
    }

    /// Marks the identified terminal job as acknowledged (`ack`).
    pub fn mark_job_seen(&mut self, key: JobCardKey<'_>) {
        self.seen_terminal_jobs.insert(key.encode());
    }

    /// Drops the acknowledgment of a job, e.g. once it runs again: it was
    /// for the attempt that ended, not for the next one.
    pub fn forget_job_seen(&mut self, key: JobCardKey<'_>) {
        self.seen_terminal_jobs.remove(&key.encode());
    }

    /// Records a terminal job as already observed so historical retention
    /// eviction never triggers duplicate alerts.
    pub fn mark_known_terminal_job(&mut self, key: JobCardKey<'_>) {
        self.known_terminal_jobs.insert(key.encode());
    }

    /// Removes a job from `known_terminal_jobs` when a requeued job runs again.
    pub fn forget_known_terminal_job(&mut self, key: JobCardKey<'_>) {
        self.known_terminal_jobs.remove(&key.encode());
    }

    /// Records a definite (`Live` or `AuthRequired`) freshness observation for
    /// a cluster session to detect sign-in transitions across intermediate stale polls.
    pub fn record_definite_session_freshness(
        &mut self,
        profile: &str,
        login_host: &str,
        freshness: Freshness,
    ) {
        if matches!(freshness, Freshness::Live | Freshness::AuthRequired) {
            self.last_definite_session_freshness
                .insert(session_key(profile, login_host), freshness);
        }
    }

    /// Returns the active snooze deadline for a job if it expires after `now_unix`.
    #[must_use]
    pub fn snooze_until(&self, key: JobCardKey<'_>, now_unix: u64) -> Option<u64> {
        self.snoozed_jobs_until_unix
            .get(&key.encode())
            .copied()
            .filter(|&until| until > now_unix)
    }

    /// Sets or updates the non-urgent alert snooze expiry for a job.
    pub fn set_job_snooze(&mut self, key: JobCardKey<'_>, until_unix: u64) {
        self.snoozed_jobs_until_unix
            .insert(key.encode(), until_unix);
    }

    /// Removes snooze entries whose expiry timestamp is at or before `now_unix`.
    pub fn prune_expired_snoozes(&mut self, now_unix: u64) {
        self.snoozed_jobs_until_unix
            .retain(|_, until| *until > now_unix);
    }

    /// Returns the latest active snooze deadline across all snoozed jobs, if any.
    #[must_use]
    pub fn active_snooze_until(&self, now_unix: u64) -> Option<u64> {
        self.snoozed_jobs_until_unix
            .values()
            .copied()
            .filter(|&until| until > now_unix)
            .max()
    }
}

/// Loads `brain-state.json` from `state_dir`, returning defaults if missing or
/// unreadable and pruning legacy unqualified keys.
pub fn load_seen_state(state_dir: &Path) -> SeenState {
    let path = state_dir.join("brain-state.json");
    let mut state: SeenState = fs::read_to_string(&path)
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default();
    // A previous profile-only key could refer to any host. Do not silently
    // transfer an acknowledgement or snooze to a different job.
    state.seen_terminal_jobs.retain(|key| key.contains('|'));
    state.known_terminal_jobs.retain(|key| key.contains('|'));
    state
        .snoozed_jobs_until_unix
        .retain(|key, _| key.contains('|'));
    state
        .last_definite_session_freshness
        .retain(|_, freshness| matches!(freshness, Freshness::Live | Freshness::AuthRequired));
    state
}

/// Atomically persists `brain-state.json` into `state_dir` with owner-only permissions.
pub fn save_seen_state(state_dir: &Path, state: &SeenState) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(state).context("failed to serialize brain state")?;
    write_private_atomic(state_dir, "brain-state.json", &bytes)
}

struct DemoServiceSpec<'a> {
    name: &'a str,
    status: &'a str,
    ready: bool,
    readiness_label: Option<&'a str>,
    node: &'a str,
    depends_on: &'a [&'a str],
    exit_code: Option<i32>,
    completes_job: bool,
}

fn demo_service(spec: DemoServiceSpec<'_>) -> ServiceBrief {
    ServiceBrief {
        name: spec.name.to_string(),
        status: spec.status.to_string(),
        ready: spec.ready,
        readiness_label: spec.readiness_label.map(str::to_string),
        node: Some(spec.node.to_string()),
        depends_on: spec.depends_on.iter().map(|d| (*d).to_string()).collect(),
        restarts: 0,
        exit_code: spec.exit_code,
        completes_job: spec.completes_job,
        gpu_util_pct: None,
        gpu_count: None,
        waiting_on: Vec::new(),
    }
}

fn observed_samples(samples: &[u8]) -> Vec<Option<u8>> {
    samples.iter().copied().map(Some).collect()
}

/// `service` with the GPU utilization and GPU count attributed to it.
fn with_gpu_share(service: ServiceBrief, gpu_util_pct: f64, gpu_count: u32) -> ServiceBrief {
    ServiceBrief {
        gpu_util_pct: Some(gpu_util_pct),
        gpu_count: Some(gpu_count),
        ..service
    }
}

fn demo_finding(
    id: &str,
    severity: &str,
    title: &str,
    short_summary: &str,
    summary: &str,
) -> PatternFindingBrief {
    PatternFindingBrief {
        id: id.to_string(),
        severity: severity.to_string(),
        title: title.to_string(),
        short_summary: short_summary.to_string(),
        summary: summary.to_string(),
    }
}

fn demo_event(
    seq: u64,
    ts_unix: u64,
    service: &str,
    exit_code: Option<i32>,
    stop_reason: Option<&str>,
    node: Option<&str>,
    collateral: bool,
) -> PostMortemEventRow {
    PostMortemEventRow {
        seq,
        ts_unix,
        service: service.to_string(),
        exit_code,
        stop_reason: stop_reason.map(str::to_string),
        node: node.map(str::to_string),
        collateral,
    }
}

/// Deterministic multi-service, multi-cluster `--demo` snapshot for visual and
/// renderer verification without live cluster access. Failure evidence is
/// factual Slurm/cgroup output, never invented tuning advice.
#[must_use]
pub fn demo_snapshot(now_unix: u64) -> BarSnapshot {
    let haicore_remote = Some("researcher@haicore.example".to_string());
    let failed = JobCardSnapshot {
        job_id: "4242137".to_string(),
        display_name: "vllm-qwen25-72b-tp4".to_string(),
        project_alias: "vllm-eval".to_string(),
        project_root: "/workspace/vllm-eval".to_string(),
        rerun_file: None,
        profile: Some("haicore".to_string()),
        remote: haicore_remote.clone(),
        scheduler_state: "OUT_OF_MEMORY".to_string(),
        terminal: true,
        attention: VisualAttention::ActionRequired,
        freshness: Freshness::Live,
        headline: "vllm-server failed · exit 137 (SIGKILL) on node-01".to_string(),
        reasons: vec!["vllm-server exit 137 on node-01".to_string()],
        reason_kinds: vec!["service_failed".to_string()],
        observed_at_unix: Some(now_unix),
        active_phase: None,
        wall_elapsed_seconds: Some(372),
        wall_limit_seconds: Some(14_400),
        gpu_util_pct: None,
        observed_nodes: 2,
        expected_nodes: 2,
        supports_allocation_conclusions: true,
        array_summary: None,
        post_mortem: Some(PostMortemSnapshot {
            outcome: "OUT_OF_MEMORY · exit 137 (SIGKILL)".to_string(),
            exit_code: Some(137),
            likely_cause: Some(
                "MaxRSS 498/500 GiB · slurmstepd: Detected 1 oom-kill event in StepId=4242137.0"
                    .to_string(),
            ),
            fix: Some("hpc-compose stats --job-id 4242137 --accounting".to_string()),
            phase_at_failure: Some("load_weights · 6m 12s in".to_string()),
            verify_verdict: Some("consistent · 0 errors · 1 warning".to_string()),
            timeline: vec![
                demo_event(
                    17,
                    now_unix.saturating_sub(75),
                    "vllm-server",
                    Some(137),
                    None,
                    Some("node-01"),
                    false,
                ),
                demo_event(
                    18,
                    now_unix.saturating_sub(74),
                    "lm-eval-client",
                    Some(143),
                    Some("cleanup"),
                    Some("node-02"),
                    true,
                ),
                demo_event(
                    19,
                    now_unix.saturating_sub(72),
                    "slurm",
                    None,
                    Some("OUT_OF_MEMORY"),
                    None,
                    false,
                ),
            ],
            event_chain: Vec::new(),
            ..Default::default()
        }),
        seen: false,
        snoozed_until_unix: None,
        telemetry: None,
        services: vec![
            demo_service(DemoServiceSpec {
                name: "redis-cache",
                status: "ready",
                ready: true,
                readiness_label: Some("tcp:6379"),
                node: "node-01",
                depends_on: &[],
                exit_code: None,
                completes_job: false,
            }),
            demo_service(DemoServiceSpec {
                name: "vllm-server",
                status: "failed",
                ready: false,
                readiness_label: Some("http:8000"),
                node: "node-01",
                depends_on: &["redis-cache"],
                exit_code: Some(137),
                completes_job: false,
            }),
            demo_service(DemoServiceSpec {
                name: "lm-eval-client",
                status: "stopped",
                ready: false,
                readiness_label: None,
                node: "node-02",
                depends_on: &["vllm-server"],
                exit_code: Some(143),
                completes_job: true,
            }),
        ],
        ..Default::default()
    };
    let running = JobCardSnapshot {
        job_id: "4242155".to_string(),
        display_name: "llama3-70b-finetune-2n".to_string(),
        project_alias: "finetune".to_string(),
        project_root: "/workspace/finetune".to_string(),
        rerun_file: None,
        profile: Some("haicore".to_string()),
        remote: haicore_remote.clone(),
        scheduler_state: "RUNNING".to_string(),
        terminal: false,
        attention: VisualAttention::Healthy,
        freshness: Freshness::Live,
        headline: "all 3 services healthy".to_string(),
        reasons: Vec::new(),
        reason_kinds: Vec::new(),
        observed_at_unix: Some(now_unix),
        active_phase: Some("train".to_string()),
        wall_elapsed_seconds: Some(5_520),
        wall_limit_seconds: Some(14_400),
        gpu_util_pct: Some(92.0),
        observed_nodes: 2,
        expected_nodes: 2,
        supports_allocation_conclusions: true,
        array_summary: None,
        post_mortem: None,
        seen: false,
        snoozed_until_unix: None,
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(92.0),
            vram_used_gib: Some(68.4),
            vram_total_gib: Some(80.0),
            power_w: Some(1_140.0),
            power_limit_w: Some(1_400.0),
            cpu_util_pct: Some(48.0),
            // Training that dips about every six minutes (twelve 30 s slots)
            // while the data loader refills.
            gpu_util_history: [
                94, 95, 93, 95, 94, 71, 45, 63, 93, 95, 94, 95, 93, 94, 95, 94, 93, 70, 46, 64, 94,
                95, 93, 95, 94, 95, 94, 93, 94, 92,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            telemetry_uptime_pct: Some(100.0),
            gpu_count: Some(4),
            history_interval_seconds: Some(30),
            history_end_unix: Some(now_unix),
            cpu_util_history: [
                47, 48, 46, 49, 48, 61, 72, 66, 49, 47, 48, 46, 48, 49, 47, 48, 46, 60, 71, 65, 48,
                47, 49, 48, 46, 48, 47, 49, 48, 48,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            pattern_findings: vec![
                demo_finding(
                    "periodic_dips",
                    "warn",
                    "Periodic GPU utilization dips",
                    "dips to 45% about every 6m",
                    "GPU utilization swings between 45% and 95% about every 6m, a sawtooth \
                     typical of data-loader or I/O starvation.",
                ),
                demo_finding(
                    "gpu_imbalance",
                    "info",
                    "Uneven GPU utilization",
                    "node-02 GPU 1 runs 30 pp below median",
                    "node-02 GPU 1 averages 68% while the median GPU of the job runs at 98%.",
                ),
            ],
            pattern_window_seconds: Some(900),
            ..Default::default()
        }),
        services: vec![
            demo_service(DemoServiceSpec {
                name: "weight-stage",
                status: "exited",
                ready: true,
                readiness_label: None,
                node: "node-01",
                depends_on: &[],
                exit_code: Some(0),
                completes_job: false,
            }),
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "trainer-head",
                    status: "ready",
                    ready: true,
                    readiness_label: Some("tcp:29500"),
                    node: "node-01",
                    depends_on: &["weight-stage"],
                    exit_code: None,
                    completes_job: true,
                }),
                98.0,
                2,
            ),
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "trainer-worker",
                    status: "running",
                    ready: true,
                    readiness_label: None,
                    node: "node-02",
                    depends_on: &["trainer-head"],
                    exit_code: None,
                    completes_job: false,
                }),
                86.0,
                2,
            ),
        ],
        ..Default::default()
    };
    let degraded = JobCardSnapshot {
        job_id: "4242140".to_string(),
        display_name: "triton-resnet50-2node".to_string(),
        project_alias: "triton-bench".to_string(),
        project_root: "/workspace/triton-bench".to_string(),
        rerun_file: None,
        profile: Some("haicore".to_string()),
        remote: haicore_remote,
        scheduler_state: "RUNNING".to_string(),
        terminal: false,
        attention: VisualAttention::Degraded,
        freshness: Freshness::Live,
        // As in the live feed, the headline is the most important reason.
        headline: "1 of 2 nodes reporting telemetry".to_string(),
        reasons: vec![
            "1 of 2 nodes reporting telemetry".to_string(),
            "phase 'benchmark' over its 30m warning threshold (41m)".to_string(),
        ],
        reason_kinds: vec!["coverage_degraded".to_string(), "phase_overrun".to_string()],
        observed_at_unix: Some(now_unix),
        active_phase: Some("benchmark".to_string()),
        wall_elapsed_seconds: Some(2_700),
        wall_limit_seconds: Some(7_200),
        gpu_util_pct: Some(64.0),
        observed_nodes: 1,
        expected_nodes: 2,
        supports_allocation_conclusions: false,
        array_summary: None,
        post_mortem: None,
        seen: false,
        snoozed_until_unix: None,
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(64.0),
            vram_used_gib: Some(9.6),
            vram_total_gib: Some(80.0),
            power_w: Some(432.0),
            power_limit_w: Some(1_400.0),
            cpu_util_pct: Some(22.0),
            // Three telemetry gaps in 15 minutes of 30 s slots.
            gpu_util_history: [
                observed_samples(&[61, 63, 66, 64, 65]),
                vec![None, None],
                observed_samples(&[58, 62, 64, 66, 65, 63]),
                vec![None],
                observed_samples(&[64, 66, 65, 64, 63, 65, 64, 62]),
                vec![None],
                observed_samples(&[63, 65, 64, 66, 65, 63, 64]),
            ]
            .concat(),
            telemetry_uptime_pct: Some(84.0),
            gpu_count: Some(1),
            history_interval_seconds: Some(30),
            history_end_unix: Some(now_unix),
            cpu_util_history: Vec::new(),
            // No finding: `hpc-compose` sends none for telemetry gaps that
            // the job's degraded reason already states.
            pattern_findings: Vec::new(),
            pattern_window_seconds: Some(900),
            ..Default::default()
        }),
        services: vec![
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "triton-server",
                    status: "ready",
                    ready: true,
                    readiness_label: Some("http:8000"),
                    node: "node-01",
                    depends_on: &[],
                    exit_code: None,
                    completes_job: false,
                }),
                64.0,
                1,
            ),
            demo_service(DemoServiceSpec {
                name: "bench-driver",
                status: "running",
                ready: true,
                readiness_label: None,
                node: "node-02",
                depends_on: &["triton-server"],
                exit_code: None,
                completes_job: true,
            }),
        ],
        ..Default::default()
    };
    let completed = JobCardSnapshot {
        job_id: "4242120".to_string(),
        display_name: "dataset-tokenize-shard".to_string(),
        project_alias: "data-prep".to_string(),
        project_root: "/workspace/data-prep".to_string(),
        rerun_file: None,
        profile: Some("devcluster".to_string()),
        remote: Some("researcher@devcluster.local".to_string()),
        scheduler_state: "COMPLETED".to_string(),
        terminal: true,
        attention: VisualAttention::Completed,
        freshness: Freshness::Live,
        headline: "completed cleanly · tokenizer exit 0".to_string(),
        reasons: Vec::new(),
        reason_kinds: Vec::new(),
        observed_at_unix: Some(now_unix),
        active_phase: None,
        wall_elapsed_seconds: Some(1_104),
        wall_limit_seconds: Some(3_600),
        gpu_util_pct: None,
        observed_nodes: 1,
        expected_nodes: 1,
        supports_allocation_conclusions: true,
        array_summary: None,
        post_mortem: None,
        seen: false,
        snoozed_until_unix: None,
        telemetry: None,
        services: vec![demo_service(DemoServiceSpec {
            name: "tokenizer",
            status: "exited",
            ready: true,
            readiness_label: None,
            node: "node-01",
            depends_on: &[],
            exit_code: Some(0),
            completes_job: true,
        })],
        ..Default::default()
    };
    // A service crashed while the job keeps running: action is needed, but
    // the job is not finished.
    let live_failure = JobCardSnapshot {
        job_id: "4242161".to_string(),
        display_name: "rag-serve-bge-qdrant".to_string(),
        project_alias: "rag-serve".to_string(),
        project_root: "/workspace/rag-serve".to_string(),
        rerun_file: None,
        attention: VisualAttention::ActionRequired,
        headline: "service 'embedder' failed".to_string(),
        reasons: vec!["service 'embedder' failed".to_string()],
        reason_kinds: vec!["service_failed".to_string()],
        active_phase: Some("serve".to_string()),
        wall_elapsed_seconds: Some(4_380),
        wall_limit_seconds: Some(21_600),
        gpu_util_pct: Some(31.0),
        post_mortem: Some(PostMortemSnapshot {
            outcome: "service failed · job still running".to_string(),
            exit_code: Some(139),
            likely_cause: Some("exit_code=139".to_string()),
            fix: Some("hpc-compose debug --job-id 4242161".to_string()),
            phase_at_failure: None,
            verify_verdict: None,
            timeline: vec![demo_event(
                9,
                now_unix.saturating_sub(240),
                "embedder",
                Some(139),
                None,
                Some("node-02"),
                false,
            )],
            event_chain: Vec::new(),
            ..Default::default()
        }),
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(31.0),
            vram_used_gib: Some(22.6),
            vram_total_gib: Some(80.0),
            power_w: Some(388.0),
            power_limit_w: Some(1_400.0),
            cpu_util_pct: Some(17.0),
            // Load drops when the embedder dies. Reported by an hpc-compose
            // that sends neither GPU counts, a history interval, nor findings.
            gpu_util_history: [
                72, 74, 71, 75, 73, 76, 74, 72, 75, 73, 74, 76, 75, 73, 71, 48, 33, 31, 30, 32, 31,
                30, 31, 31,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            telemetry_uptime_pct: Some(100.0),
            ..TelemetryBrief::default()
        }),
        services: vec![
            demo_service(DemoServiceSpec {
                name: "qdrant",
                status: "ready",
                ready: true,
                readiness_label: Some("http:6333"),
                node: "node-01",
                depends_on: &[],
                exit_code: None,
                completes_job: false,
            }),
            demo_service(DemoServiceSpec {
                name: "embedder",
                status: "failed",
                ready: false,
                readiness_label: Some("http:8080"),
                node: "node-02",
                depends_on: &["qdrant"],
                exit_code: Some(139),
                completes_job: false,
            }),
            demo_service(DemoServiceSpec {
                name: "api-gateway",
                status: "ready",
                ready: true,
                readiness_label: Some("http:8000"),
                node: "node-01",
                depends_on: &["qdrant", "embedder"],
                exit_code: None,
                completes_job: true,
            }),
        ],
        ..running.clone()
    };
    // More than 90 % of the walltime is used: hpc-compose asks for action
    // although nothing has failed. The numbers are the widest the card shows.
    let walltime_imminent = JobCardSnapshot {
        job_id: "4242149".to_string(),
        display_name: "esm2-650m-embed-uniref50".to_string(),
        project_alias: "protein-embed".to_string(),
        project_root: "/workspace/protein-embed".to_string(),
        rerun_file: None,
        attention: VisualAttention::ActionRequired,
        headline: "walltime 93% elapsed (17m remaining)".to_string(),
        reasons: vec!["walltime 93% elapsed (17m remaining)".to_string()],
        reason_kinds: vec!["walltime_imminent".to_string()],
        active_phase: Some("embed".to_string()),
        wall_elapsed_seconds: Some(13_380),
        wall_limit_seconds: Some(14_400),
        gpu_util_pct: Some(100.0),
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(100.0),
            vram_used_gib: Some(78.4),
            vram_total_gib: Some(80.0),
            power_w: Some(2_560.0),
            power_limit_w: Some(2_800.0),
            cpu_util_pct: Some(61.0),
            gpu_util_history: [
                99, 100, 100, 99, 100, 100, 100, 98, 100, 100, 99, 100, 100, 100, 100, 99, 100,
                100, 100, 100, 99, 100, 100, 100, 100, 99, 100, 100, 100, 100,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            telemetry_uptime_pct: Some(100.0),
            gpu_count: Some(8),
            history_interval_seconds: Some(30),
            history_end_unix: Some(now_unix),
            pattern_window_seconds: Some(900),
            ..TelemetryBrief::default()
        }),
        services: vec![
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "embed-worker",
                    status: "running",
                    ready: true,
                    readiness_label: None,
                    node: "node-01",
                    depends_on: &[],
                    exit_code: None,
                    completes_job: true,
                }),
                100.0,
                8,
            ),
            demo_service(DemoServiceSpec {
                name: "shard-writer",
                status: "running",
                ready: true,
                readiness_label: None,
                node: "node-02",
                depends_on: &["embed-worker"],
                exit_code: None,
                completes_job: false,
            }),
        ],
        ..running.clone()
    };
    // No GPU in the allocation: utilisation, memory, and power are unknown.
    let cpu_only = JobCardSnapshot {
        job_id: "4242158".to_string(),
        display_name: "bwa-mem2-align-batch07".to_string(),
        project_alias: "genomics-align".to_string(),
        project_root: "/workspace/genomics-align".to_string(),
        rerun_file: None,
        profile: Some("devcluster".to_string()),
        remote: Some("researcher@devcluster.local".to_string()),
        headline: "all 2 services healthy".to_string(),
        active_phase: Some("align".to_string()),
        wall_elapsed_seconds: Some(1_920),
        wall_limit_seconds: Some(10_800),
        gpu_util_pct: None,
        observed_nodes: 1,
        expected_nodes: 1,
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: None,
            vram_used_gib: None,
            vram_total_gib: None,
            power_w: None,
            power_limit_w: None,
            cpu_util_pct: Some(87.0),
            telemetry_uptime_pct: Some(100.0),
            history_interval_seconds: Some(30),
            history_end_unix: Some(now_unix),
            cpu_util_history: [
                84, 86, 88, 87, 85, 89, 90, 88, 86, 87, 91, 89, 88, 86, 85, 87, 88, 90, 89, 87, 86,
                88, 89, 87, 85, 86, 88, 89, 88, 87,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            ..TelemetryBrief::default()
        }),
        services: vec![
            demo_service(DemoServiceSpec {
                name: "reference-index",
                status: "exited",
                ready: true,
                readiness_label: None,
                node: "node-01",
                depends_on: &[],
                exit_code: Some(0),
                completes_job: false,
            }),
            demo_service(DemoServiceSpec {
                name: "aligner",
                status: "running",
                ready: true,
                readiness_label: None,
                node: "node-01",
                depends_on: &["reference-index"],
                exit_code: None,
                completes_job: true,
            }),
        ],
        ..running.clone()
    };
    // Two jobs on the cluster that needs a sign-in: carried forward from the
    // last poll that reached it, so they are last-known, not observed.
    let horeka_remote = Some("researcher@horeka.example".to_string());
    let last_seen_on_horeka = now_unix.saturating_sub(2_520);
    let carried_healthy = JobCardSnapshot {
        job_id: "3187204".to_string(),
        display_name: "mistral-7b-lora-sweep-r16".to_string(),
        project_alias: "lora-sweep".to_string(),
        project_root: "/workspace/lora-sweep".to_string(),
        rerun_file: None,
        profile: Some("horeka".to_string()),
        remote: horeka_remote.clone(),
        freshness: Freshness::AuthRequired,
        headline: "all 2 services healthy".to_string(),
        observed_at_unix: Some(last_seen_on_horeka),
        active_phase: Some("train".to_string()),
        wall_elapsed_seconds: Some(9_240),
        wall_limit_seconds: Some(43_200),
        gpu_util_pct: Some(88.0),
        observed_nodes: 1,
        expected_nodes: 1,
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(88.0),
            vram_used_gib: Some(31.2),
            vram_total_gib: Some(40.0),
            power_w: Some(612.0),
            power_limit_w: Some(700.0),
            cpu_util_pct: Some(35.0),
            gpu_util_history: [
                84, 86, 88, 87, 89, 88, 86, 88, 90, 88, 87, 89, 88, 86, 87, 88, 89, 88, 87, 88, 89,
                88, 87, 88, 86, 88, 89, 87, 88, 88,
            ]
            .into_iter()
            .map(Some)
            .collect(),
            telemetry_uptime_pct: Some(100.0),
            gpu_count: Some(2),
            history_interval_seconds: Some(30),
            history_end_unix: Some(last_seen_on_horeka),
            // Kept from the last poll that reached the cluster.
            pattern_findings: vec![demo_finding(
                "vram_growth",
                "warn",
                "Growing GPU memory",
                "GPU memory +96 MiB/min",
                "GPU memory in use grew by about 96 MiB per minute over the last 15m \
                 (29.8 to 31.2 GiB) without levelling off.",
            )],
            pattern_window_seconds: Some(900),
            ..TelemetryBrief::default()
        }),
        services: vec![
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "adapter-trainer",
                    status: "running",
                    ready: true,
                    readiness_label: None,
                    node: "hkn0712",
                    depends_on: &[],
                    exit_code: None,
                    completes_job: true,
                }),
                88.0,
                2,
            ),
            demo_service(DemoServiceSpec {
                name: "eval-sidecar",
                status: "ready",
                ready: true,
                readiness_label: Some("http:9000"),
                node: "hkn0712",
                depends_on: &["adapter-trainer"],
                exit_code: None,
                completes_job: false,
            }),
        ],
        ..running.clone()
    };
    let carried_starting = JobCardSnapshot {
        job_id: "3187219".to_string(),
        display_name: "whisper-large-v3-batch".to_string(),
        project_alias: "asr-batch".to_string(),
        project_root: "/workspace/asr-batch".to_string(),
        rerun_file: None,
        profile: Some("horeka".to_string()),
        remote: horeka_remote,
        attention: VisualAttention::Progressing,
        freshness: Freshness::AuthRequired,
        headline: "1 of 3 services ready".to_string(),
        observed_at_unix: Some(last_seen_on_horeka),
        active_phase: Some("warmup".to_string()),
        wall_elapsed_seconds: Some(180),
        wall_limit_seconds: Some(7_200),
        gpu_util_pct: Some(4.0),
        observed_nodes: 1,
        expected_nodes: 1,
        telemetry: Some(TelemetryBrief {
            gpu_util_pct: Some(4.0),
            vram_used_gib: Some(3.1),
            vram_total_gib: Some(40.0),
            power_w: Some(96.0),
            power_limit_w: Some(700.0),
            cpu_util_pct: Some(12.0),
            // Three minutes old: six 30 s slots.
            gpu_util_history: [0, 0, 1, 3, 4, 4].into_iter().map(Some).collect(),
            telemetry_uptime_pct: Some(100.0),
            gpu_count: Some(1),
            history_interval_seconds: Some(30),
            history_end_unix: Some(last_seen_on_horeka),
            pattern_findings: vec![demo_finding(
                "startup_idle",
                "info",
                "Slow GPU start",
                "GPUs idle for the first 2m 30s",
                "GPU utilization stayed below 5% for the first 2m 30s of the run while its \
                 services were starting.",
            )],
            pattern_window_seconds: Some(180),
            ..TelemetryBrief::default()
        }),
        services: vec![
            demo_service(DemoServiceSpec {
                name: "model-cache",
                status: "exited",
                ready: true,
                readiness_label: None,
                node: "hkn0518",
                depends_on: &[],
                exit_code: Some(0),
                completes_job: false,
            }),
            with_gpu_share(
                demo_service(DemoServiceSpec {
                    name: "asr-server",
                    status: "starting",
                    ready: false,
                    readiness_label: Some("http:8000"),
                    node: "hkn0518",
                    depends_on: &["model-cache"],
                    exit_code: None,
                    completes_job: false,
                }),
                4.0,
                1,
            ),
            // Not started: it waits for `asr-server` to report healthy.
            ServiceBrief {
                waiting_on: vec!["asr-server".to_string()],
                ..demo_service(DemoServiceSpec {
                    name: "batch-client",
                    status: "unknown",
                    ready: false,
                    readiness_label: None,
                    node: "hkn0518",
                    depends_on: &["asr-server"],
                    exit_code: None,
                    completes_job: true,
                })
            },
        ],
        ..running.clone()
    };
    // Newest first, as `retain_transitions` returns them.
    let transitions = vec![
        AlertTransition {
            job_id: failed.job_id.clone(),
            display_name: failed.display_name.clone(),
            profile: failed.profile.clone(),
            remote: failed.remote.clone(),
            kind: TransitionKind::Failed,
            summary: failure_headline(&failed),
            at_unix: now_unix.saturating_sub(60),
            urgent: true,
        },
        // The fine-tune was degraded for a while and is back to normal.
        AlertTransition {
            job_id: running.job_id.clone(),
            display_name: running.display_name.clone(),
            profile: running.profile.clone(),
            remote: running.remote.clone(),
            kind: TransitionKind::Recovered,
            summary: transition_summary(TransitionKind::Recovered, &running),
            at_unix: now_unix.saturating_sub(150),
            urgent: false,
        },
        AlertTransition {
            job_id: live_failure.job_id.clone(),
            display_name: live_failure.display_name.clone(),
            profile: live_failure.profile.clone(),
            remote: live_failure.remote.clone(),
            kind: TransitionKind::Degraded,
            summary: transition_summary(TransitionKind::Degraded, &live_failure),
            at_unix: now_unix.saturating_sub(240),
            urgent: true,
        },
    ];
    let mut jobs = vec![
        failed,
        running,
        degraded,
        completed,
        live_failure,
        walltime_imminent,
        cpu_only,
        carried_healthy,
        carried_starting,
    ];
    for job in &mut jobs {
        // Mail is configured on the haicore and horeka projects, as their
        // session rows below say.
        job.notify_email_configured = job.profile.as_deref() != Some("devcluster");
        if let Some(post_mortem) = job.post_mortem.as_mut() {
            post_mortem.fix_command = post_mortem.fix.as_deref().and_then(|fix| {
                resolved_fix_command(
                    fix,
                    &job.project_root,
                    job.profile.as_deref(),
                    job.remote.as_deref(),
                )
            });
        }
        job.actions = job_actions(job);
    }
    let sessions = vec![
        ClusterSessionSnapshot {
            profile: "haicore".to_string(),
            settings_profile: Some("haicore".to_string()),
            login_host: "researcher@haicore.example".to_string(),
            freshness: Freshness::Live,
            deadline_unix: Some(now_unix + 8040),
            deadline_basis: Some("keepalive_cap".to_string()),
            notify_email_configured: true,
            note: None,
            ..Default::default()
        },
        ClusterSessionSnapshot {
            profile: "devcluster".to_string(),
            settings_profile: Some("devcluster".to_string()),
            login_host: "researcher@devcluster.local".to_string(),
            freshness: Freshness::Live,
            deadline_unix: Some(now_unix + 600),
            deadline_basis: Some("while_jobs_active".to_string()),
            notify_email_configured: false,
            note: None,
            ..Default::default()
        },
        ClusterSessionSnapshot {
            profile: "horeka".to_string(),
            settings_profile: Some("horeka".to_string()),
            login_host: "researcher@horeka.example".to_string(),
            freshness: Freshness::AuthRequired,
            deadline_unix: None,
            deadline_basis: None,
            notify_email_configured: true,
            note: Some("Not signed in: no SSH session is open (nothing was sent)".to_string()),
            ..Default::default()
        },
    ];
    // Detected by the first poll after the last one that reached the cluster.
    let session_transitions = vec![SessionTransition {
        profile: "horeka".to_string(),
        login_host: "researcher@horeka.example".to_string(),
        kind: SessionTransitionKind::SignInRequired,
        summary: "sign-in needed · 2 jobs not updating · Slurm mail configured".to_string(),
        at_unix: last_seen_on_horeka + 30,
        affected_jobs: 2,
    }];
    let (worst_attention, fleet_freshness, counts) = reduce_fleet(&jobs, &sessions);
    // One project per job; the horeka ones wait for a sign-in.
    let projects: Vec<ProjectStatusSnapshot> = jobs
        .iter()
        .map(|job| {
            let signed_out = job.freshness == Freshness::AuthRequired;
            ProjectStatusSnapshot {
                alias: job.project_alias.clone(),
                project_root: job.project_root.clone(),
                compose_file: job.project_compose_file.clone(),
                profile: job.profile.clone(),
                remote: job.remote.clone(),
                state: if signed_out {
                    ProjectPollState::AuthRequired
                } else {
                    ProjectPollState::Live
                },
                last_success_unix: job.observed_at_unix,
                automatic_polling: true,
                duplicate_alias: false,
                note: signed_out.then(|| {
                    "Not signed in: no SSH session is open (nothing was sent)".to_string()
                }),
                watch_paths: Vec::new(),
            }
        })
        .collect();
    let monitoring_state = reduce_monitoring_state(&projects, &jobs);
    let mut snapshot = BarSnapshot {
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        generated_at_unix: now_unix,
        poll_interval_seconds: 30,
        worst_attention,
        fleet_freshness,
        pet_state: None,
        counts,
        jobs,
        sessions,
        coalesced_wake_events: 0,
        snoozed_until_unix: None,
        next_deferred_release_unix: None,
        transitions,
        session_transitions,
        // Demo jobs are fabricated, so no alert about them is ever released.
        banner_alerts: Vec::new(),
        monitoring_state: Some(monitoring_state),
        projects,
        last_success_unix: Some(now_unix),
        demo: true,
        telemetry_stale_after_seconds: Some(TELEMETRY_STALE_AFTER_SECONDS),
    };
    populate_presentation_fields(&mut snapshot, now_unix);
    snapshot
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;
    use crate::fs_lock::{ensure_private_dir, is_flock_unsupported};

    #[test]
    fn urgency_ordering_ranks_running_above_completed_and_respects_seen() {
        assert!(
            VisualAttention::ActionRequired.urgency_rank()
                > VisualAttention::Degraded.urgency_rank()
        );
        assert!(
            VisualAttention::Progressing.urgency_rank() > VisualAttention::Completed.urgency_rank()
        );
        assert_eq!(
            map_wire_attention("failed", true, false),
            VisualAttention::ActionRequired
        );
        assert_eq!(
            map_wire_attention("failed", true, true),
            VisualAttention::None
        );
        assert_eq!(
            map_wire_attention("completed", true, false),
            VisualAttention::Completed
        );
        assert_eq!(
            map_wire_attention("completed", true, true),
            VisualAttention::None
        );
    }

    #[test]
    fn dead_poller_clamp_marks_old_snapshot_stale_without_hiding_auth() {
        let mut snap = demo_snapshot(1_000);
        assert_eq!(effective_freshness(&snap, 1_500), Freshness::AuthRequired);
        snap.fleet_freshness = Freshness::Live;
        assert_eq!(effective_freshness(&snap, 1_020), Freshness::Live);
        assert_eq!(effective_freshness(&snap, 1_100), Freshness::Stale);
        snap.fleet_freshness = Freshness::Offline;
        assert_eq!(effective_freshness(&snap, 1_100), Freshness::Offline);
    }

    #[test]
    fn exit_status_decodes_linux_signal_convention() {
        assert_eq!(format_exit_status(137), "exit 137 (SIGKILL)");
        assert_eq!(format_exit_status(143), "exit 143 (SIGTERM)");
        assert_eq!(format_exit_status(139), "exit 139 (SIGSEGV)");
        assert_eq!(format_exit_status(1), "exit 1");
        assert_eq!(exit_code_with_signal(137), "137 (SIGKILL)");
        assert_eq!(exit_code_with_signal(2), "2");
    }

    #[test]
    fn live_failure_headline_names_the_failed_service_not_the_scheduler_state() {
        let mut job = demo_snapshot(1_000).jobs[0].clone();
        job.terminal = false;
        job.scheduler_state = "RUNNING".to_string();
        assert_eq!(
            failure_headline(&job),
            "vllm-server exited 137 (SIGKILL) on node-01 · job still running"
        );
        let pm = job.post_mortem.as_mut().unwrap();
        pm.exit_code = Some(1);
        pm.timeline[0].exit_code = Some(1);
        pm.timeline[0].node = None;
        assert_eq!(
            failure_headline(&job),
            "vllm-server exited 1 · job still running"
        );
        job.terminal = true;
        job.scheduler_state = "FAILED".to_string();
        assert_eq!(
            failure_headline(&job),
            "FAILED · exit 1 · vllm-server",
            "finished jobs keep the scheduler outcome"
        );
    }

    #[test]
    fn demo_snapshot_is_factual_multi_service_and_round_trips_json() {
        let snap = demo_snapshot(1_765_100_000);
        assert_eq!(snap.jobs.len(), 9);
        let raw = serde_json::to_string(&snap).unwrap();
        assert!(
            !raw.contains("gpu-memory-utilization"),
            "no invented tuning advice"
        );
        assert_eq!(serde_json::from_str::<BarSnapshot>(&raw).unwrap(), snap);

        let failed = &snap.jobs[0];
        assert_eq!(failed.services.len(), 3);
        let pm = failed.post_mortem.as_ref().unwrap();
        assert!(pm.fix.as_deref().unwrap().starts_with("hpc-compose "));
        assert_eq!(pm.timeline.len(), 3);
        assert_eq!(
            failure_headline(failed),
            "OUT_OF_MEMORY · exit 137 (SIGKILL) · vllm-server on node-01"
        );

        let running = snap.jobs.iter().find(|j| j.job_id == "4242155").unwrap();
        let telemetry = running.telemetry.as_ref().unwrap();
        assert_eq!(telemetry.gpu_util_history.len(), GPU_UTIL_HISTORY_MAX);
        assert!(telemetry.gpu_util_history.iter().all(Option::is_some));

        let degraded = snap.jobs.iter().find(|j| j.job_id == "4242140").unwrap();
        assert_eq!((degraded.observed_nodes, degraded.expected_nodes), (1, 2));
        let history = &degraded.telemetry.as_ref().unwrap().gpu_util_history;
        assert!(history.contains(&None), "telemetry gap must stay a gap");
        let history_json = serde_json::to_string(history).unwrap();
        assert!(history_json.contains(",null,"), "gaps serialize as null");
        assert!(!history_json.contains(",0,"), "gaps never serialize as 0");

        assert_eq!(snap.transitions[0].kind, TransitionKind::Failed);
        assert!(snap.transitions[0].urgent);
        assert!(
            snap.transitions
                .windows(2)
                .all(|pair| pair[0].at_unix >= pair[1].at_unix),
            "newest first"
        );
        assert_eq!(snap.counts.action_required, 3);
        assert_eq!(snap.counts.degraded, 1);

        for job in &snap.jobs {
            assert_eq!(job.reason_kinds.len(), job.reasons.len(), "parallel arrays");
        }
        assert_eq!(failed.reason_kinds, vec!["service_failed".to_string()]);
        assert_eq!(
            failed.reasons,
            vec!["vllm-server exit 137 on node-01".to_string()]
        );

        // Snapshots written before these fields existed still parse.
        let mut older = serde_json::to_value(&snap).unwrap();
        older.as_object_mut().unwrap().remove("session_transitions");
        for job in older["jobs"].as_array_mut().unwrap() {
            let job = job.as_object_mut().unwrap();
            job.remove("reason_kinds");
            job.remove("observed_at_unix");
        }
        let older: BarSnapshot = serde_json::from_value(older).unwrap();
        assert!(
            older
                .jobs
                .iter()
                .all(|j| j.reason_kinds.is_empty() && j.observed_at_unix.is_none())
        );
        assert!(older.session_transitions.is_empty());
    }

    #[test]
    fn demo_snapshot_covers_every_state_the_popover_draws() {
        let now = 1_765_100_000;
        let snap = demo_snapshot(now);
        let find = |what: &str, pred: &dyn Fn(&JobCardSnapshot) -> bool| {
            snap.jobs
                .iter()
                .find(|job| pred(job))
                .unwrap_or_else(|| panic!("no demo job for: {what}"))
        };

        find("a finished failure", &is_failed);
        let live_failure = find("a running job with a crashed service", &|job| {
            needs_live_action(job) && job.post_mortem.is_some()
        });
        assert_eq!(
            failure_headline(live_failure),
            "embedder exited 139 (SIGSEGV) on node-02 · job still running"
        );
        assert!(live_failure.services.iter().any(|s| s.status == "failed"));

        let walltime = find("a job at 90 % of its walltime or more", &|job| {
            needs_live_action(job) && job.post_mortem.is_none()
        });
        let used = walltime.wall_elapsed_seconds.unwrap() * 10;
        assert!(used >= walltime.wall_limit_seconds.unwrap() * 9);
        assert_eq!(walltime.reason_kinds, ["walltime_imminent"]);
        assert_eq!(failure_headline(walltime), walltime.headline);

        let degraded = find("a degraded job", &|job| {
            job.attention == VisualAttention::Degraded
        });
        assert_eq!(degraded.reasons.len(), 2);
        assert_eq!(degraded.reasons[0], degraded.headline);
        assert_eq!(
            degraded.reason_kinds,
            ["coverage_degraded", "phase_overrun"]
        );

        let recovered = snap
            .transitions
            .iter()
            .find(|t| t.kind == TransitionKind::Recovered)
            .expect("a recovered transition");
        let recovered_job = find("the recovered job", &|job| job.job_id == recovered.job_id);
        assert!(transition_still_applies(
            TransitionKind::Recovered,
            recovered_job
        ));
        assert!(!recovered.urgent);
        assert!(recovered.summary.starts_with("back to normal · "));

        find("a job without a GPU", &|job| {
            !job.terminal
                && job
                    .telemetry
                    .as_ref()
                    .is_some_and(|t| t.gpu_util_pct.is_none() && t.cpu_util_pct.is_some())
        });
        find("a service of unknown status", &|job| {
            job.services.iter().any(|s| s.status == "unknown")
        });

        // One cluster needs a sign-in. Its jobs are carried forward from the
        // last poll that reached it; every other job was observed just now.
        let session = snap
            .sessions
            .iter()
            .find(|s| s.freshness == Freshness::AuthRequired)
            .expect("a cluster that needs a sign-in");
        assert_eq!(snap.fleet_freshness, Freshness::AuthRequired);
        let sign_in = &snap.session_transitions[0];
        assert_eq!(sign_in.kind, SessionTransitionKind::SignInRequired);
        assert_eq!(
            (&sign_in.profile, &sign_in.login_host),
            (&session.profile, &session.login_host)
        );
        assert_eq!(sign_in.affected_jobs, active_jobs_on(session, &snap.jobs));
        assert_eq!(sign_in.affected_jobs, 2);
        for job in &snap.jobs {
            let on_that_cluster = job.profile.as_deref() == Some(session.profile.as_str());
            assert_eq!(
                job.freshness == Freshness::AuthRequired,
                on_that_cluster,
                "{}",
                job.job_id
            );
            let observed = job.observed_at_unix.unwrap();
            if on_that_cluster {
                assert!(observed < sign_in.at_unix && sign_in.at_unix < now);
            } else {
                assert_eq!(observed, now);
            }
        }
    }

    /// Keys added to the telemetry brief and to each service brief together
    /// with the pattern findings.
    const NEWER_TELEMETRY_KEYS: [&str; 6] = [
        "gpu_count",
        "history_interval_seconds",
        "history_end_unix",
        "cpu_util_history",
        "pattern_findings",
        "pattern_window_seconds",
    ];
    const NEWER_SERVICE_KEYS: [&str; 3] = ["gpu_util_pct", "gpu_count", "waiting_on"];

    fn demo_job(snap: &BarSnapshot, job_id: &str) -> JobCardSnapshot {
        snap.jobs
            .iter()
            .find(|job| job.job_id == job_id)
            .unwrap_or_else(|| panic!("no demo job {job_id}"))
            .clone()
    }

    #[test]
    fn demo_snapshot_carries_every_insight_element_the_popover_draws() {
        let snap = demo_snapshot(1_765_100_000);
        let finding_ids = |job: &JobCardSnapshot| -> Vec<(String, String)> {
            job.telemetry
                .iter()
                .flat_map(|t| &t.pattern_findings)
                .map(|f| (f.id.clone(), f.severity.clone()))
                .collect()
        };
        let pair = |id: &str, severity: &str| (id.to_string(), severity.to_string());

        // A healthy training job: two findings, a GPU count, 30 s slots, and
        // GPU shares per service.
        let healthy = demo_job(&snap, "4242155");
        assert_eq!(healthy.attention, VisualAttention::Healthy);
        assert_eq!(
            finding_ids(&healthy),
            [pair("periodic_dips", "warn"), pair("gpu_imbalance", "info")]
        );
        let telemetry = healthy.telemetry.as_ref().unwrap();
        assert_eq!(
            (telemetry.gpu_count, telemetry.history_interval_seconds),
            (Some(4), Some(30))
        );
        assert_eq!(telemetry.history_end_unix, Some(1_765_100_000));
        assert_eq!(telemetry.pattern_window_seconds, Some(900));
        assert_eq!(telemetry.gpu_util_history.iter().flatten().min(), Some(&45));
        let shares: Vec<(Option<f64>, Option<u32>)> = healthy
            .services
            .iter()
            .map(|s| (s.gpu_util_pct, s.gpu_count))
            .collect();
        assert_eq!(
            shares,
            [(None, None), (Some(98.0), Some(2)), (Some(86.0), Some(2))]
        );

        // The degraded job: its gaps are stated by the degraded reason and
        // drawn in the history, so it carries no finding repeating them.
        let degraded = demo_job(&snap, "4242140");
        assert_eq!(degraded.attention, VisualAttention::Degraded);
        assert!(finding_ids(&degraded).is_empty());
        let gaps = &degraded.telemetry.as_ref().unwrap().gpu_util_history;
        assert_eq!(gaps.len(), GPU_UTIL_HISTORY_MAX);
        assert_eq!(gaps.iter().filter(|sample| sample.is_none()).count(), 4);

        // The CPU-only job: a CPU history with a time scale and no GPU reading.
        let cpu_only = demo_job(&snap, "4242158");
        let telemetry = cpu_only.telemetry.as_ref().unwrap();
        assert!(telemetry.gpu_util_history.is_empty() && telemetry.gpu_count.is_none());
        assert_eq!(telemetry.cpu_util_history.len(), GPU_UTIL_HISTORY_MAX);
        assert_eq!(telemetry.history_interval_seconds, Some(30));

        // The warming-up job: a service waits for its dependency.
        let warming_up = demo_job(&snap, "3187219");
        let waiting: Vec<&ServiceBrief> = warming_up
            .services
            .iter()
            .filter(|s| !s.waiting_on.is_empty())
            .collect();
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].waiting_on, ["asr-server"]);
        assert!(waiting[0].depends_on.contains(&"asr-server".to_string()));
        assert!(!waiting[0].is_settled());

        // Carried-forward jobs keep the findings of their last observation.
        for job in snap.jobs.iter().filter(|j| j.freshness.is_hollow()) {
            assert_eq!(finding_ids(job).len(), 1, "{}", job.job_id);
            let telemetry = job.telemetry.as_ref().unwrap();
            assert_eq!(telemetry.history_end_unix, job.observed_at_unix);
        }

        // One job is reported as by an hpc-compose without the newer fields.
        let older = serde_json::to_value(demo_job(&snap, "4242161")).unwrap();
        for key in NEWER_TELEMETRY_KEYS {
            assert!(older["telemetry"].get(key).is_none(), "{key}");
        }
        for service in older["services"].as_array().unwrap() {
            for key in NEWER_SERVICE_KEYS {
                assert!(service.get(key).is_none(), "{key}");
            }
        }

        for job in &snap.jobs {
            for finding in job.telemetry.iter().flat_map(|t| &t.pattern_findings) {
                assert!(!job.terminal, "findings belong to running jobs");
                assert!(
                    finding.short_summary.chars().count() <= 40,
                    "{}",
                    finding.id
                );
                assert!(!finding.title.is_empty() && !finding.summary.is_empty());
            }
        }
    }

    #[test]
    fn insights_never_change_attention_counts_or_alert_transitions() {
        let with_findings = demo_snapshot(1_000);
        let mut without = with_findings.clone();
        for job in &mut without.jobs {
            if let Some(telemetry) = job.telemetry.as_mut() {
                telemetry.pattern_findings.clear();
                telemetry.pattern_window_seconds = None;
            }
        }
        assert_ne!(
            with_findings.jobs, without.jobs,
            "the demo carries findings"
        );
        assert_eq!(
            reduce_fleet(&with_findings.jobs, &with_findings.sessions),
            reduce_fleet(&without.jobs, &without.sessions)
        );
        let attention = |snap: &BarSnapshot| -> Vec<VisualAttention> {
            snap.jobs.iter().map(|job| job.attention).collect()
        };
        assert_eq!(attention(&with_findings), attention(&without));

        // Findings that appear, change, or disappear between two polls raise
        // no job or session transition.
        let baselined: BTreeSet<String> = with_findings
            .jobs
            .iter()
            .map(JobCardSnapshot::project_key)
            .collect();
        for (previous, next) in [(&without, &with_findings), (&with_findings, &without)] {
            assert!(detect_transitions(Some(previous), &next.jobs, &baselined, 1_030).is_empty());
            assert!(
                detect_session_transitions(Some(previous), &next.sessions, &next.jobs, 1_030)
                    .is_empty()
            );
        }
    }

    #[test]
    fn leading_insight_is_the_most_severe_finding_of_a_running_job() {
        let snap = demo_snapshot(1_000);
        let mut job = demo_job(&snap, "4242155");
        assert_eq!(leading_insight(&job).unwrap().id, "periodic_dips");

        let telemetry = job.telemetry.as_mut().unwrap();
        telemetry.pattern_findings.reverse();
        assert_eq!(telemetry.pattern_findings[0].id, "gpu_imbalance");
        assert_eq!(
            leading_insight(&job).unwrap().id,
            "periodic_dips",
            "`warn` leads `info` whatever the order in the snapshot"
        );

        let telemetry = job.telemetry.as_mut().unwrap();
        let mut critical = telemetry.pattern_findings[1].clone();
        critical.id = "telemetry_gaps".to_string();
        critical.severity = "critical".to_string();
        let mut unknown = critical.clone();
        unknown.id = "from_a_newer_version".to_string();
        unknown.severity = "fatal".to_string();
        telemetry.pattern_findings.insert(0, unknown.clone());
        telemetry.pattern_findings.push(critical);
        assert_eq!(leading_insight(&job).unwrap().id, "telemetry_gaps");
        assert_eq!(
            unknown.severity_rank(),
            2,
            "an unknown severity ranks like info"
        );

        // Equal severities keep the snapshot order.
        let telemetry = job.telemetry.as_mut().unwrap();
        telemetry
            .pattern_findings
            .retain(|f| f.severity_rank() == 2);
        assert_eq!(leading_insight(&job).unwrap().id, "from_a_newer_version");

        job.terminal = true;
        assert!(leading_insight(&job).is_none(), "a finished job shows none");
        assert!(leading_insight(&demo_job(&snap, "4242161")).is_none());
        assert!(leading_insight(&demo_job(&snap, "4242137")).is_none());

        let mut finding = unknown;
        assert_eq!(finding.headline(), "dips to 45% about every 6m");
        finding.short_summary.clear();
        assert_eq!(finding.headline(), "Periodic GPU utilization dips");
        finding.title.clear();
        assert!(finding.headline().starts_with("GPU utilization swings"));
    }

    #[test]
    fn insight_window_is_rounded_to_whole_minutes() {
        assert_eq!(format_insight_window(900), "15 min");
        assert_eq!(format_insight_window(180), "3 min");
        assert_eq!(format_insight_window(929), "15 min");
        assert_eq!(format_insight_window(930), "16 min");
        assert_eq!(format_insight_window(20), "1 min", "never 0 min");
        assert_eq!(format_insight_window(3_570), "1h");
        assert_eq!(format_insight_window(3_600), "1h");
        assert_eq!(format_insight_window(3_660), "1h 01m");
        assert_eq!(format_insight_window(5_400), "1h 30m");
        assert!(
            format_insight_window(u64::MAX).ends_with('h'),
            "no overflow"
        );
    }

    #[test]
    fn snapshot_round_trips_with_and_without_the_newer_fields() {
        let snap = demo_snapshot(1_765_100_000);
        let with_fields = serde_json::to_value(&snap).unwrap();
        let demo_jobs = with_fields["jobs"].as_array().unwrap();
        for key in NEWER_TELEMETRY_KEYS {
            assert!(
                demo_jobs
                    .iter()
                    .any(|job| job["telemetry"].get(key).is_some()),
                "the demo writes telemetry.{key}"
            );
        }
        for key in NEWER_SERVICE_KEYS {
            let written = demo_jobs
                .iter()
                .filter_map(|job| job["services"].as_array())
                .flatten()
                .any(|service| service.get(key).is_some());
            assert!(written, "the demo writes services[].{key}");
        }
        assert_eq!(
            serde_json::from_value::<BarSnapshot>(with_fields.clone()).unwrap(),
            snap
        );

        // A snapshot.json written before the fields existed: every key gone.
        let mut without_fields = with_fields.clone();
        for job in without_fields["jobs"].as_array_mut().unwrap() {
            if let Some(telemetry) = job.get_mut("telemetry").and_then(|t| t.as_object_mut()) {
                for key in NEWER_TELEMETRY_KEYS {
                    telemetry.remove(key);
                }
            }
            if let Some(services) = job.get_mut("services").and_then(|s| s.as_array_mut()) {
                for service in services {
                    for key in NEWER_SERVICE_KEYS {
                        service.as_object_mut().unwrap().remove(key);
                    }
                }
            }
        }
        let older: BarSnapshot = serde_json::from_value(without_fields.clone()).unwrap();
        for job in &older.jobs {
            if let Some(telemetry) = &job.telemetry {
                assert_eq!(
                    (
                        telemetry.gpu_count,
                        telemetry.history_interval_seconds,
                        telemetry.history_end_unix,
                        telemetry.pattern_window_seconds
                    ),
                    (None, None, None, None)
                );
                assert!(telemetry.cpu_util_history.is_empty());
                assert!(telemetry.pattern_findings.is_empty());
            }
            for service in &job.services {
                assert_eq!((service.gpu_util_pct, service.gpu_count), (None, None));
                assert!(service.waiting_on.is_empty());
            }
        }
        assert_eq!(
            serde_json::to_value(&older).unwrap(),
            without_fields,
            "absent fields are written back as absent, never as null, 0 or []"
        );
        assert_eq!(
            (older.worst_attention, &older.counts),
            (snap.worst_attention, &snap.counts)
        );

        // Keys this version does not know are ignored the same way, which is
        // what lets the previous app read a snapshot written by this one.
        let mut from_a_later_writer = with_fields;
        let job = &mut from_a_later_writer["jobs"][1];
        job["telemetry"]["a_later_field"] = serde_json::json!({ "nested": [1, 2] });
        job["telemetry"]["pattern_findings"][0]["a_later_field"] = serde_json::json!(true);
        job["services"][1]["a_later_field"] = serde_json::json!("x");
        assert_eq!(
            serde_json::from_value::<BarSnapshot>(from_a_later_writer).unwrap(),
            snap
        );
    }

    fn card(job_id: &str, attention: VisualAttention, terminal: bool) -> JobCardSnapshot {
        // The demo's running job is all-settled, so readiness never changes
        // between `prev` and `next` unless a test edits its services.
        let mut job = demo_snapshot(0).jobs[1].clone();
        job.job_id = job_id.to_string();
        job.project_alias = "proj".to_string();
        job.attention = attention;
        job.terminal = terminal;
        job
    }

    /// The baseline of the project every [`card`] belongs to.
    fn proj_baseline() -> BTreeSet<String> {
        BTreeSet::from([card("0", VisualAttention::Healthy, false).project_key()])
    }

    fn snapshot_with(jobs: Vec<JobCardSnapshot>, transitions: Vec<AlertTransition>) -> BarSnapshot {
        let mut snap = demo_snapshot(1_000);
        snap.jobs = jobs;
        snap.transitions = transitions;
        snap
    }

    fn kinds(transitions: &[AlertTransition]) -> Vec<(&str, TransitionKind, bool)> {
        transitions
            .iter()
            .map(|t| (t.job_id.as_str(), t.kind, t.urgent))
            .collect()
    }

    #[test]
    fn transitions_detect_failure_degradation_completion_readiness_and_fast_failures() {
        use VisualAttention::{ActionRequired, Completed, Degraded, Healthy};
        let mut starting = card("4", Healthy, false);
        starting.services[2].status = "starting".to_string();
        starting.services[2].ready = false;
        let prev = snapshot_with(
            vec![
                card("1", Healthy, false),
                card("2", Healthy, false),
                card("3", Healthy, false),
                starting,
                card("5", Degraded, false),
                card("7", Healthy, false),
            ],
            Vec::new(),
        );
        let next = vec![
            card("1", ActionRequired, true),
            card("2", Degraded, false),
            card("3", Completed, true),
            card("4", Healthy, false),
            card("5", Degraded, false),
            // Absent from `prev` but in a baselined project: a fast failure.
            card("6", ActionRequired, true),
            // Live action (e.g. walltime imminent) is urgent but not "failed".
            card("7", ActionRequired, false),
        ];
        let baselined = proj_baseline();
        let found = detect_transitions(Some(&prev), &next, &baselined, 2_000);
        assert_eq!(
            kinds(&found),
            vec![
                ("1", TransitionKind::Failed, true),
                ("2", TransitionKind::Degraded, false),
                ("3", TransitionKind::Completed, false),
                ("4", TransitionKind::Ready, false),
                ("6", TransitionKind::Failed, true),
                ("7", TransitionKind::Degraded, true),
            ]
        );
        assert!(found.iter().all(|t| t.at_unix == 2_000));
    }

    #[test]
    fn recovery_alerts_for_live_jobs_only_and_a_later_degradation_alerts_again() {
        use VisualAttention::{ActionRequired, Completed, Degraded, Healthy, Progressing};
        let baselined = proj_baseline();
        let prev = snapshot_with(
            vec![
                card("1", Degraded, false),
                card("2", Degraded, false),
                card("3", ActionRequired, false),
                card("4", Degraded, false),
                card("5", Degraded, false),
            ],
            Vec::new(),
        );
        let next = vec![
            card("1", Healthy, false),
            card("2", ActionRequired, true),
            card("3", Progressing, false),
            // Terminal jobs never recover: they complete, fail, or go quiet.
            card("4", Completed, true),
            card("5", Healthy, true),
        ];
        let found = detect_transitions(Some(&prev), &next, &baselined, 2_000);
        assert_eq!(
            kinds(&found),
            vec![
                ("1", TransitionKind::Recovered, false),
                ("2", TransitionKind::Failed, true),
                ("3", TransitionKind::Recovered, false),
                ("4", TransitionKind::Completed, false),
            ]
        );
        assert_eq!(found[0].summary, "back to normal · all 3 services healthy");

        let recovered = snapshot_with(next, found);
        let again = detect_transitions(
            Some(&recovered),
            &[card("1", Degraded, false)],
            &baselined,
            3_000,
        );
        assert_eq!(kinds(&again), vec![("1", TransitionKind::Degraded, false)]);
    }

    #[test]
    fn recovered_transitions_are_retained_only_while_the_job_runs_normally() {
        use VisualAttention::{Completed, Degraded, Healthy};
        let recovered = |job_id: &str| AlertTransition {
            job_id: job_id.to_string(),
            display_name: job_id.to_string(),
            profile: Some("haicore".to_string()),
            remote: Some("researcher@haicore.example".to_string()),
            kind: TransitionKind::Recovered,
            summary: String::new(),
            at_unix: 1_000,
            urgent: false,
        };
        let prev = snapshot_with(
            Vec::new(),
            vec![recovered("1"), recovered("2"), recovered("3")],
        );
        let jobs = vec![
            card("1", Healthy, false),
            card("2", Degraded, false),
            card("3", Completed, true),
        ];
        let kept = retain_transitions(&[], Some(&prev), &jobs, 1_100);
        assert_eq!(kinds(&kept), vec![("1", TransitionKind::Recovered, false)]);
    }

    fn haicore_session(freshness: Freshness, email: bool) -> ClusterSessionSnapshot {
        ClusterSessionSnapshot {
            profile: "haicore".to_string(),
            settings_profile: Some("haicore".to_string()),
            login_host: "researcher@haicore.example".to_string(),
            freshness,
            deadline_unix: None,
            deadline_basis: None,
            notify_email_configured: email,
            note: None,
            ..Default::default()
        }
    }

    #[test]
    fn session_sign_in_changes_alert_after_a_baseline_and_retire_once_resolved() {
        use VisualAttention::{Completed, Healthy};
        let mut elsewhere = card("9", Healthy, false);
        elsewhere.remote = Some("researcher@other.example".to_string());
        // Two live jobs on the cluster, a finished one, and one on another host.
        let jobs = vec![
            card("1", Healthy, false),
            card("2", Healthy, false),
            card("3", Completed, true),
            elsewhere,
        ];
        let with_sessions =
            |sessions: Vec<ClusterSessionSnapshot>, session_transitions: Vec<SessionTransition>| {
                let mut snap = snapshot_with(jobs.clone(), Vec::new());
                snap.sessions = sessions;
                snap.session_transitions = session_transitions;
                snap
            };
        let live = vec![haicore_session(Freshness::Live, true)];
        let auth = vec![haicore_session(Freshness::AuthRequired, true)];

        assert!(
            detect_session_transitions(None, &auth, &jobs, 2_000).is_empty(),
            "the first observation is a baseline"
        );

        let signed_out = detect_session_transitions(
            Some(&with_sessions(live.clone(), Vec::new())),
            &auth,
            &jobs,
            2_000,
        );
        assert_eq!(signed_out.len(), 1);
        let alert = &signed_out[0];
        assert_eq!(alert.kind, SessionTransitionKind::SignInRequired);
        assert_eq!(
            alert.summary,
            "sign-in needed · 2 jobs not updating · Slurm mail configured"
        );
        assert_eq!((alert.affected_jobs, alert.at_unix), (2, 2_000));
        // Mail configured by a sibling project does not cover a job whose
        // own project has none.
        let mut mixed_mail = jobs.clone();
        let running_on_haicore = mixed_mail
            .iter_mut()
            .find(|j| !j.terminal && j.profile.as_deref() == Some("haicore"))
            .unwrap();
        running_on_haicore.notify_email_configured = false;
        let partly = detect_session_transitions(
            Some(&with_sessions(live.clone(), Vec::new())),
            &auth,
            &mixed_mail,
            2_000,
        );
        assert_eq!(
            partly[0].summary,
            "sign-in needed · 2 jobs not updating · Slurm mail configured for 1"
        );
        assert_eq!(
            (alert.profile.as_str(), alert.login_host.as_str()),
            ("haicore", "researcher@haicore.example")
        );

        let waiting = with_sessions(auth.clone(), signed_out.clone());
        assert!(detect_session_transitions(Some(&waiting), &auth, &jobs, 2_100).is_empty());
        assert_eq!(
            retain_session_transitions(&[], Some(&waiting), &auth, 2_100),
            signed_out,
            "kept while sign-in is still needed"
        );
        assert!(
            retain_session_transitions(&[], Some(&waiting), &live, 2_100).is_empty(),
            "dropped once the session is live again"
        );
        assert!(
            retain_session_transitions(
                &[],
                Some(&waiting),
                &auth,
                2_000 + TRANSITION_RETENTION_SECONDS
            )
            .is_empty(),
            "expires after the retention window"
        );

        let back = detect_session_transitions(Some(&waiting), &live, &jobs, 2_100);
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].kind, SessionTransitionKind::Reconnected);
        assert_eq!(back[0].summary, "signed in · updates resumed");
        assert_eq!(
            retain_session_transitions(&back, Some(&waiting), &live, 2_100),
            back,
            "the reconnection supersedes the sign-in alert"
        );

        let without_mail = detect_session_transitions(
            Some(&with_sessions(
                vec![haicore_session(Freshness::Live, false)],
                Vec::new(),
            )),
            &[haicore_session(Freshness::AuthRequired, false)],
            &jobs,
            2_000,
        );
        assert_eq!(
            without_mail[0].summary,
            "sign-in needed · 2 jobs not updating"
        );
        let idle = detect_session_transitions(
            Some(&with_sessions(live.clone(), Vec::new())),
            &auth,
            &[card("3", Completed, true)],
            2_000,
        );
        assert_eq!(
            (idle[0].affected_jobs, idle[0].summary.as_str()),
            (0, "sign-in needed · no running jobs affected"),
            "no job is left to stop updating or to send mail"
        );
        assert!(
            detect_session_transitions(
                Some(&with_sessions(
                    vec![haicore_session(Freshness::Stale, true)],
                    Vec::new()
                )),
                &auth,
                &jobs,
                2_000,
            )
            .is_empty(),
            "only a live session going away asks for sign-in"
        );
    }

    #[test]
    fn first_poll_and_unbaselined_projects_never_alert() {
        let next = vec![card("1", VisualAttention::ActionRequired, true)];
        let baselined = proj_baseline();
        assert!(detect_transitions(None, &next, &baselined, 2_000).is_empty());
        let prev = snapshot_with(Vec::new(), Vec::new());
        assert!(detect_transitions(Some(&prev), &next, &BTreeSet::new(), 2_000).is_empty());
    }

    #[test]
    fn retained_transitions_expire_drop_when_resolved_and_yield_to_newer_ones() {
        use VisualAttention::{ActionRequired, Degraded, None as Acked};
        let earlier = |job_id: &str, kind| AlertTransition {
            job_id: job_id.to_string(),
            display_name: job_id.to_string(),
            profile: Some("haicore".to_string()),
            remote: Some("researcher@haicore.example".to_string()),
            kind,
            summary: String::new(),
            at_unix: 1_000,
            urgent: false,
        };
        let prev = snapshot_with(
            Vec::new(),
            vec![
                earlier("1", TransitionKind::Failed),
                earlier("2", TransitionKind::Failed),
                earlier("3", TransitionKind::Degraded),
                earlier("gone", TransitionKind::Completed),
            ],
        );
        let jobs = vec![
            card("1", ActionRequired, true),
            // Acknowledged (seen) failure maps to `None` attention.
            card("2", Acked, true),
            card("3", Degraded, false),
        ];
        let newer = vec![AlertTransition {
            at_unix: 1_100,
            ..earlier("3", TransitionKind::Failed)
        }];

        let kept = retain_transitions(&newer, Some(&prev), &jobs, 1_100);
        let ids: Vec<_> = kept.iter().map(|t| (t.job_id.as_str(), t.kind)).collect();
        assert_eq!(
            ids,
            vec![
                ("3", TransitionKind::Failed),
                ("1", TransitionKind::Failed),
                ("gone", TransitionKind::Completed),
            ]
        );

        let expired = retain_transitions(
            &[],
            Some(&prev),
            &jobs,
            1_000 + TRANSITION_RETENTION_SECONDS,
        );
        assert!(expired.is_empty());
    }

    /// An alert about job `id` that the ledger released at `released_at_unix`.
    fn released(id: &str, released_at_unix: u64) -> BannerAlert {
        BannerAlert {
            id: id.to_string(),
            kind: "job.failed".to_string(),
            title: format!("{id} failed"),
            body: format!("job {id}"),
            urgent: true,
            job_card_key: Some(job_card_key(Some("haicore"), id)),
            session_key: None,
            released_at_unix,
            ..Default::default()
        }
    }

    #[test]
    fn released_alerts_stay_listed_for_ten_minutes_newest_first_and_capped() {
        let ids = |alerts: &[BannerAlert]| -> Vec<String> {
            alerts.iter().map(|alert| alert.id.clone()).collect()
        };
        let earlier = [released("b", 1_500), released("a", 1_000)];

        // Carried over while younger than the retention.
        let last_second = 1_000 + TRANSITION_RETENTION_SECONDS - 1;
        assert_eq!(
            ids(&retain_banner_alerts(&[], &earlier, last_second)),
            ["b", "a"]
        );
        assert_eq!(
            ids(&retain_banner_alerts(&[], &earlier, last_second + 1)),
            ["b"]
        );
        assert!(
            retain_banner_alerts(&[], &earlier, 1_500 + TRANSITION_RETENTION_SECONDS).is_empty()
        );

        // A dispatch at 1 560 sent "c" and then "d": the alert sent last
        // leads, and both come before the earlier ones.
        let new = [released("c", 1_560), released("d", 1_560)];
        assert_eq!(
            ids(&retain_banner_alerts(&new, &earlier, 1_560)),
            ["d", "c", "b", "a"]
        );

        // An alert released again under the same id is listed once, as
        // released last.
        let merged = retain_banner_alerts(&[released("a", 1_560)], &earlier, 1_560);
        assert_eq!(ids(&merged), ["a", "b"]);
        assert_eq!(merged[0].released_at_unix, 1_560);

        // At most MAX_TRANSITIONS: simultaneous overflow is coalesced into the
        // last retained slot (`(+N more)`) rather than silently dropped.
        let many: Vec<BannerAlert> = (0..MAX_TRANSITIONS + 3)
            .map(|n| released(&format!("n{n}"), 2_000))
            .collect();
        let capped = retain_banner_alerts(&many, &earlier, 2_000);
        assert_eq!(capped.len(), MAX_TRANSITIONS);
        assert_eq!(capped[0].id, format!("n{}", MAX_TRANSITIONS + 2));
        assert_eq!(capped[MAX_TRANSITIONS - 1].id, "n3");
        assert_eq!(capped[MAX_TRANSITIONS - 1].body, "job n3 (+3 more)");

        // An urgent alert released with routine ones leads them, so it is
        // never the one that overflows (urgent news is never buried).
        let mut mixed: Vec<BannerAlert> = (0..MAX_TRANSITIONS + 2)
            .map(|n| BannerAlert {
                urgent: n == 0,
                ..released(&format!("m{n}"), 3_000)
            })
            .collect();
        mixed[0].kind = "job.failed".to_string();
        let kept = retain_banner_alerts(&mixed, &[], 3_000);
        assert_eq!(kept.len(), MAX_TRANSITIONS);
        assert_eq!(kept[0].id, "m0");
        assert!(kept[0].urgent);
        let tail = kept.last().unwrap();
        assert_eq!(tail.id, "m3");
        assert_eq!(tail.body, "job m3 (+2 more)");
    }

    #[test]
    fn snapshot_without_banner_alerts_loads_and_the_field_is_written_even_when_empty() {
        let tmp = tempfile::tempdir().unwrap();
        let mut snap = demo_snapshot(1_765_100_000);
        assert!(
            snap.banner_alerts.is_empty(),
            "a demo snapshot never has banner alerts"
        );
        assert!(empty_offline_snapshot(1_000).banner_alerts.is_empty());
        let written = serde_json::to_value(&snap).unwrap();
        assert_eq!(
            written["banner_alerts"],
            serde_json::json!([]),
            "the app falls back to transitions only when the field is absent"
        );

        // A snapshot.json written before the field existed.
        let mut older = written;
        older.as_object_mut().unwrap().remove("banner_alerts");
        fs::write(tmp.path().join("snapshot.json"), older.to_string()).unwrap();
        assert_eq!(read_snapshot(tmp.path()).unwrap(), snap);

        // With alerts the snapshot round-trips through the file; a key that
        // does not apply to an alert is absent, not null.
        snap.banner_alerts = vec![
            BannerAlert {
                id: "s1".to_string(),
                kind: "session.sign_in_required".to_string(),
                title: "horeka: sign-in needed".to_string(),
                body: "2 jobs not updating · researcher@horeka.example".to_string(),
                urgent: false,
                job_card_key: None,
                session_key: Some(session_key("horeka", "researcher@horeka.example")),
                released_at_unix: 1_765_100_000,
                ..Default::default()
            },
            released("4242137", 1_765_099_990),
        ];
        write_snapshot_atomic(tmp.path(), &snap).unwrap();
        assert_eq!(read_snapshot(tmp.path()).unwrap(), snap);
        let raw: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(tmp.path().join("snapshot.json")).unwrap())
                .unwrap();
        assert_eq!(
            raw["banner_alerts"],
            serde_json::json!([
                {
                    "id": "s1",
                    "kind": "session.sign_in_required",
                    "title": "horeka: sign-in needed",
                    "body": "2 jobs not updating · researcher@horeka.example",
                    "urgent": false,
                    "session_key": "horeka|researcher@horeka.example",
                    "released_at_unix": 1_765_100_000_u64
                },
                {
                    "id": "4242137",
                    "kind": "job.failed",
                    "title": "4242137 failed",
                    "body": "job 4242137",
                    "urgent": true,
                    "job_card_key": "haicore|/4242137",
                    "released_at_unix": 1_765_099_990_u64
                }
            ])
        );

        // A field added to an alert by a later version is ignored.
        let mut from_a_later_writer = raw;
        from_a_later_writer["banner_alerts"][0]["a_later_field"] = serde_json::json!([1, 2]);
        assert_eq!(
            serde_json::from_value::<BarSnapshot>(from_a_later_writer).unwrap(),
            snap
        );
    }

    #[test]
    fn job_card_and_session_keys_are_the_ones_the_macos_app_computes() {
        // The Swift self-test (`macos/Sources/HpcComposeBarSelfTest`) checks
        // `JobCardSnapshot.id` and `ClusterSessionSnapshot.id` against the
        // same literals for the same profiles, job ids, and login host.
        assert_eq!(job_card_key(Some("haicore"), "4242137"), "haicore|/4242137");
        assert_eq!(job_card_key(None, "79"), "|/79");
        assert_eq!(
            job_card_key(Some("haicore"), "4242137_3"),
            "haicore|/4242137_3"
        );
        assert_eq!(
            job_card_key_for(Some("haicore"), Some("login2.haicore.example"), "79"),
            "haicore|login2.haicore.example/79"
        );
        assert_eq!(
            session_key("haicore", "login2.haicore.example"),
            "haicore|login2.haicore.example"
        );
    }

    #[test]
    fn fleet_freshness_follows_a_paused_session_only_while_a_running_job_is_polled_through_it() {
        let session = |profile: &str, login_host: &str, freshness| ClusterSessionSnapshot {
            profile: profile.to_string(),
            settings_profile: None,
            login_host: login_host.to_string(),
            freshness,
            deadline_unix: None,
            deadline_basis: None,
            notify_email_configured: false,
            note: None,
            ..Default::default()
        };
        // A job observed live, of project `train`.
        let job = |profile: Option<&str>, remote: Option<&str>, terminal: bool| {
            let mut job = card("1", VisualAttention::Healthy, terminal);
            job.profile = profile.map(str::to_string);
            job.project_alias = "train".to_string();
            job.remote = remote.map(str::to_string);
            job.freshness = Freshness::Live;
            job
        };
        let freshness = |job: JobCardSnapshot, sessions: &[ClusterSessionSnapshot]| {
            reduce_fleet(&[job], sessions).1
        };
        let paused = [session("haicore", "login1", Freshness::Stale)];

        // A running job polled through the paused session: its data is delayed.
        assert_eq!(
            freshness(job(Some("haicore"), Some("login1"), false), &paused),
            Freshness::Stale
        );
        // A job of the same profile that runs locally, or is polled through
        // another login host, is not polled through the paused session.
        assert_eq!(
            freshness(job(Some("haicore"), None, false), &paused),
            Freshness::Live
        );
        assert_eq!(
            freshness(job(Some("haicore"), Some("login2"), false), &paused),
            Freshness::Live
        );
        // A finished job does not make the session count either.
        assert_eq!(
            freshness(job(Some("haicore"), Some("login1"), true), &paused),
            Freshness::Live
        );
        // The session row of a project without a profile is keyed by the
        // project alias; its running job is found under that key.
        assert_eq!(
            freshness(
                job(None, Some("login1"), false),
                &[session("train", "login1", Freshness::Stale)]
            ),
            Freshness::Stale
        );
        // A needed sign-in always shows, whatever runs.
        assert_eq!(
            freshness(
                job(Some("haicore"), None, false),
                &[session("haicore", "login1", Freshness::AuthRequired)]
            ),
            Freshness::AuthRequired
        );
    }

    #[test]
    fn map_wire_attention_and_live_failure_headline_handle_edge_cases() {
        // `terminal && seen` always clears attention; non-terminal jobs stay active.
        assert_eq!(
            map_wire_attention("action_required", true, true),
            VisualAttention::None
        );
        assert_eq!(
            map_wire_attention("degraded", true, true),
            VisualAttention::None
        );
        assert_eq!(
            map_wire_attention("failed", false, true),
            VisualAttention::ActionRequired
        );
        assert_eq!(
            map_wire_attention("action_required", false, true),
            VisualAttention::ActionRequired
        );

        // Live job with a post_mortem lacking a non-collateral exit row must
        // fall back to `headline` (then `pm.outcome`), never `RUNNING`.
        let mut job = demo_snapshot(1_000).jobs[0].clone();
        job.terminal = false;
        job.scheduler_state = "RUNNING".to_string();
        job.headline = "service 'worker' crashed".to_string();
        let pm = job.post_mortem.as_mut().unwrap();
        pm.timeline.clear();
        pm.outcome = "service failed · job still running".to_string();
        assert_eq!(failure_headline(&job), "service 'worker' crashed");
        job.headline.clear();
        assert_eq!(failure_headline(&job), "service failed · job still running");
    }

    #[test]
    fn remote_only_jobs_on_distinct_hosts_never_collapse_transitions_or_acks() {
        let mut a_prev = card("100", VisualAttention::Healthy, false);
        a_prev.profile = None;
        a_prev.remote = Some("u@cluster-a".to_string());
        let mut b_prev = card("100", VisualAttention::Healthy, false);
        b_prev.profile = None;
        b_prev.remote = Some("u@cluster-b".to_string());

        assert_eq!(a_prev.card_key(), "|u@cluster-a/100");
        assert_eq!(b_prev.card_key(), "|u@cluster-b/100");
        assert_ne!(a_prev.card_key(), b_prev.card_key());

        let prev = snapshot_with(vec![a_prev.clone(), b_prev.clone()], Vec::new());
        let mut a_next = a_prev;
        a_next.attention = VisualAttention::ActionRequired;
        a_next.terminal = true;
        let baselined = BTreeSet::from([a_next.project_key(), b_prev.project_key()]);
        let found = detect_transitions(Some(&prev), &[a_next, b_prev], &baselined, 2_000);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].remote.as_deref(), Some("u@cluster-a"));
        assert_eq!(found[0].card_key(), "|u@cluster-a/100");

        let mut seen = SeenState::default();
        let key_a = JobCardKey::new(None, Some("u@cluster-a"), "100");
        let key_b = JobCardKey::new(None, Some("u@cluster-b"), "100");
        let key_local = JobCardKey::new(None, None, "100");
        seen.mark_job_seen(key_a);
        assert!(seen.is_job_seen(key_a));
        assert!(!seen.is_job_seen(key_b));
        assert!(!seen.is_job_seen(key_local));

        seen.set_job_snooze(key_a, 5_000);
        assert_eq!(seen.snooze_until(key_a, 4_000), Some(5_000));
        assert_eq!(seen.snooze_until(key_b, 4_000), None);
        assert_eq!(seen.snooze_until(key_a, 5_000), None);
        seen.prune_expired_snoozes(5_000);
        assert!(seen.snoozed_jobs_until_unix.is_empty());
    }

    fn lifecycle_card(job_id: &str, state: &str, terminal: bool) -> JobCardSnapshot {
        JobCardSnapshot {
            job_id: job_id.to_string(),
            scheduler_state: state.to_string(),
            terminal,
            freshness: Freshness::Live,
            attention: if terminal {
                VisualAttention::Completed
            } else {
                VisualAttention::Healthy
            },
            ..JobCardSnapshot::default()
        }
    }

    #[test]
    fn truncated_cancelled_state_ends_like_a_cancel_and_not_like_a_failure() {
        // `sacct` truncates `CANCELLED by 1234` to `CANCELLED+`; the macOS app
        // reads both as a cancel, so the poller must too.
        for state in ["CANCELLED", "CANCELLED by 1234", "CANCELLED+"] {
            assert!(
                !lifecycle_card("501", state, true).ended_in_failure(),
                "{state} is a cancel"
            );
        }
        for state in ["FAILED", "OUT_OF_MEMORY", "TIMEOUT+", "NODE_FAIL"] {
            assert!(
                lifecycle_card("501", state, true).ended_in_failure(),
                "{state} is a failure"
            );
        }
        for queued_state in [
            "PENDING",
            "PENDING (Resources)",
            "PENDING+",
            "CONFIGURING",
            "REQUEUED",
            "REQUEUE_HOLD",
            "REQUEUE_FED",
            "RESV_DEL_HOLD",
            "SPECIAL_EXIT",
        ] {
            assert!(
                is_queued_scheduler_state(queued_state),
                "{queued_state} should be queued"
            );
            let card = lifecycle_card("502", queued_state, false);
            assert!(card.is_queued(), "{queued_state} card should be queued");
            assert_eq!(
                job_actions(&card),
                ["watch", "status", "cancel-queued"],
                "{queued_state} should only offer queued actions (no shell or restart)"
            );
        }
        assert!(!is_queued_scheduler_state("RUNNING"));
        assert!(!is_queued_scheduler_state("SUSPENDED"));
        assert!(!is_queued_scheduler_state("COMPLETING"));
    }

    #[test]
    fn actions_follow_lifecycle_backend_freshness_and_target() {
        let actions = |job: &JobCardSnapshot| job_actions(job);
        let running = lifecycle_card("501", "RUNNING", false);
        assert_eq!(
            actions(&running),
            [
                "watch",
                "logs",
                "status",
                "shell",
                "restart",
                "cancel-graceful"
            ]
        );
        // The local backend has no `srun` to open a shell with.
        let local = lifecycle_card("local-1765100000-4242", "RUNNING", false);
        assert_eq!(
            actions(&local),
            ["watch", "logs", "status", "restart", "cancel-graceful"]
        );
        // Nothing that acts on the live job without a current observation or
        // with an ambiguous target.
        let stale = JobCardSnapshot {
            freshness: Freshness::Stale,
            ..running.clone()
        };
        assert_eq!(actions(&stale), ["watch", "logs", "status"]);
        let ambiguous = JobCardSnapshot {
            target_ambiguous: true,
            ..running.clone()
        };
        assert_eq!(actions(&ambiguous), ["watch", "logs", "status"]);
        // A queued job is withdrawn, not stopped gracefully.
        let queued = lifecycle_card("502", "PENDING", false);
        assert_eq!(actions(&queued), ["watch", "status", "cancel-queued"]);
        let signed_out = JobCardSnapshot {
            freshness: Freshness::AuthRequired,
            ..queued
        };
        assert_eq!(actions(&signed_out), ["watch", "status"]);
        // A failure leads with Debug, also once acknowledged.
        let failed = JobCardSnapshot {
            attention: VisualAttention::ActionRequired,
            rerun_file: Some("train.yaml".to_string()),
            ..lifecycle_card("503", "OUT_OF_MEMORY", true)
        };
        assert_eq!(actions(&failed), ["debug", "logs", "status", "rerun"]);
        let acknowledged = JobCardSnapshot {
            attention: VisualAttention::None,
            freshness: Freshness::Stale,
            ..failed.clone()
        };
        assert_eq!(actions(&acknowledged), ["debug", "logs", "status", "rerun"]);
        let completed = JobCardSnapshot {
            rerun_file: Some("train.yaml".to_string()),
            target_ambiguous: true,
            ..lifecycle_card("504", "COMPLETED", true)
        };
        assert_eq!(actions(&completed), ["status", "logs"]);
    }

    #[test]
    fn each_collector_reading_ages_on_its_own_sample_time() {
        let telemetry = TelemetryBrief {
            gpu_util_pct: Some(90.0),
            cpu_util_pct: Some(40.0),
            history_end_unix: Some(1_000),
            gpu_sampled_at_unix: Some(600),
            cpu_sampled_at_unix: Some(1_000),
            ..TelemetryBrief::default()
        };
        assert!(telemetry.is_reading_stale(Collector::Gpu, 1_000));
        assert!(!telemetry.is_reading_stale(Collector::Cpu, 1_000));
        // A slow sampler allows five of its slots.
        let slow = TelemetryBrief {
            history_interval_seconds: Some(120),
            ..telemetry.clone()
        };
        assert_eq!(slow.stale_after_seconds(), 600);
        assert!(!slow.is_reading_stale(Collector::Gpu, 1_000));
        // An older `hpc-compose` without sample times: the history end bounds
        // both readings.
        let older = TelemetryBrief {
            gpu_sampled_at_unix: None,
            cpu_sampled_at_unix: None,
            ..telemetry
        };
        assert_eq!(older.sampled_at_unix(Collector::Gpu), Some(1_000));
        assert!(!older.is_reading_stale(Collector::Gpu, 1_300));
        assert!(older.is_reading_stale(Collector::Gpu, 1_301));
        // No reading, nothing to call stale.
        let gpu_only = TelemetryBrief {
            cpu_util_pct: None,
            ..older
        };
        assert!(!gpu_only.is_reading_stale(Collector::Cpu, 10_000));
    }

    #[test]
    fn a_burst_of_completions_never_pushes_a_failure_out_of_the_retained_alerts() {
        let transition =
            |job_id: &str, kind: TransitionKind, urgent: bool, at_unix: u64| AlertTransition {
                job_id: job_id.to_string(),
                display_name: "sweep".to_string(),
                profile: Some("gpu".to_string()),
                remote: None,
                kind,
                summary: String::new(),
                at_unix,
                urgent,
            };
        // The failure is the oldest of ten.
        let mut new = vec![transition("501_9", TransitionKind::Failed, true, 990)];
        new.extend(
            (0..9)
                .map(|n| transition(&format!("501_{n}"), TransitionKind::Completed, false, 1_000)),
        );
        let kept = retain_transitions(&new, None, &[], 1_000);
        assert_eq!(kept.len(), MAX_TRANSITIONS);
        assert!(
            kept.iter().any(|t| t.job_id == "501_9" && t.urgent),
            "{kept:?}"
        );
        // Newest first: the failure, older, comes last.
        assert_eq!(kept.last().unwrap().job_id, "501_9");
    }

    #[test]
    fn array_tasks_tell_how_their_siblings_ended_failures_first() {
        let mut jobs: Vec<JobCardSnapshot> = (0..9)
            .map(|n| lifecycle_card(&format!("501_{n}"), "COMPLETED", true))
            .collect();
        jobs.push(JobCardSnapshot {
            attention: VisualAttention::ActionRequired,
            ..lifecycle_card("501_9", "OUT_OF_MEMORY", true)
        });
        jobs.push(lifecycle_card("777", "RUNNING", false));
        // Array 501 on another cluster is another array.
        jobs.push(JobCardSnapshot {
            remote: Some("u@other.example".to_string()),
            ..lifecycle_card("501_0", "RUNNING", false)
        });
        summarize_arrays(&mut jobs);
        for task in &jobs[..10] {
            assert_eq!(
                task.array_summary.as_deref(),
                Some("array 501 · 10 tasks: 1 failed, 9 completed")
            );
        }
        assert_eq!(jobs[10].array_summary, None);
        assert_eq!(jobs[11].array_summary, None, "one task is no summary");
    }

    #[test]
    fn state_files_use_owner_only_permissions_and_next_deferred_release_round_trips() {
        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("private-state");
        let _lock = StateLock::acquire(&state_dir).unwrap();
        let mut snap = demo_snapshot(1_765_100_000);
        snap.next_deferred_release_unix = Some(1_765_128_800);
        write_snapshot_atomic(&state_dir, &snap).unwrap();
        save_seen_state(&state_dir, &SeenState::default()).unwrap();

        let reloaded = read_snapshot(&state_dir).unwrap();
        assert_eq!(reloaded.next_deferred_release_unix, Some(1_765_128_800));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir_mode = fs::metadata(&state_dir).unwrap().permissions().mode() & 0o777;
            let snap_mode = fs::metadata(state_dir.join("snapshot.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            let brain_mode = fs::metadata(state_dir.join("brain-state.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700);
            assert_eq!(snap_mode, 0o600);
            assert_eq!(brain_mode, 0o600);
        }
    }

    #[test]
    fn freshness_worst_has_strict_distinct_ranks_and_is_commutative() {
        let ordered = [
            Freshness::Live,
            Freshness::Stale,
            Freshness::Offline,
            Freshness::AuthRequired,
        ];
        for pair in ordered.windows(2) {
            assert!(
                pair[0].worst_rank() < pair[1].worst_rank(),
                "{:?} should rank below {:?}",
                pair[0],
                pair[1]
            );
        }
        assert_eq!(
            Freshness::Stale.worst(Freshness::Offline),
            Freshness::Offline
        );
        assert_eq!(
            Freshness::Offline.worst(Freshness::Stale),
            Freshness::Offline
        );
        for &a in &ordered {
            for &b in &ordered {
                assert_eq!(a.worst(b), b.worst(a), "worst({a:?}, {b:?})");
            }
        }
    }

    #[test]
    fn effective_item_freshness_propagates_offline_and_dead_poller_without_clobbering_live_peer() {
        let mut snap = demo_snapshot(1_000);
        snap.poll_interval_seconds = 30;
        snap.fleet_freshness = Freshness::AuthRequired;
        assert_eq!(
            effective_item_freshness(&snap, Freshness::Live, 1_010),
            Freshness::Live
        );
        assert_eq!(
            effective_item_freshness(&snap, Freshness::Live, 1_100),
            Freshness::Stale
        );
        assert_eq!(
            effective_item_freshness(&snap, Freshness::AuthRequired, 1_100),
            Freshness::AuthRequired
        );
        snap.fleet_freshness = Freshness::Offline;
        assert_eq!(
            effective_item_freshness(&snap, Freshness::Live, 1_010),
            Freshness::Offline
        );
    }

    #[test]
    fn derive_pet_state_covers_all_eight_states_with_strict_priority() {
        let now = 1_765_100_000;
        let base_snap = |jobs: Vec<JobCardSnapshot>, worst: VisualAttention| {
            let mut snap = empty_offline_snapshot(now);
            snap.fleet_freshness = Freshness::Live;
            snap.worst_attention = worst;
            snap.jobs = jobs;
            snap
        };
        let running_job = |id: &str| JobCardSnapshot {
            job_id: id.to_string(),
            display_name: format!("job-{id}"),
            scheduler_state: "RUNNING".to_string(),
            terminal: false,
            attention: VisualAttention::Healthy,
            freshness: Freshness::Live,
            observed_at_unix: Some(now),
            ..JobCardSnapshot::default()
        };

        // 1. Sleeping (idle / no active jobs)
        assert_eq!(
            derive_pet_state(&base_snap(vec![], VisualAttention::None), now),
            PetState::Sleeping
        );

        // 2. Celebrating (unseen completed job, no active jobs)
        let mut done = running_job("100");
        done.terminal = true;
        done.scheduler_state = "COMPLETED".to_string();
        done.attention = VisualAttention::Completed;
        assert_eq!(
            derive_pet_state(&base_snap(vec![done], VisualAttention::Completed), now),
            PetState::Celebrating
        );

        // 3. Working (running nominal with moderate GPU util)
        let mut nominal = running_job("101");
        nominal.gpu_util_pct = Some(45.0);
        assert_eq!(
            derive_pet_state(
                &base_snap(vec![nominal.clone()], VisualAttention::Healthy),
                now
            ),
            PetState::Working
        );

        // 4. Sprinting (high GPU compute >= 75%)
        let mut sprint = running_job("102");
        sprint.telemetry = Some(TelemetryBrief {
            gpu_util_pct: Some(92.0),
            gpu_sampled_at_unix: Some(now),
            ..TelemetryBrief::default()
        });
        assert_eq!(
            derive_pet_state(
                &base_snap(
                    vec![nominal.clone(), sprint.clone()],
                    VisualAttention::Healthy
                ),
                now
            ),
            PetState::Sprinting
        );

        // 5. Loading (model_load phase beats sprinting)
        let mut loading = running_job("103");
        loading.active_phase = Some("model_load".to_string());
        loading.attention = VisualAttention::Progressing;
        assert_eq!(
            derive_pet_state(
                &base_snap(
                    vec![sprint.clone(), loading.clone()],
                    VisualAttention::Progressing
                ),
                now
            ),
            PetState::Loading
        );

        // 6. Sweating (power >= 90% limit beats loading)
        let mut sweating = running_job("104");
        sweating.telemetry = Some(TelemetryBrief {
            gpu_util_pct: Some(88.0),
            power_w: Some(650.0),
            power_limit_w: Some(700.0),
            gpu_sampled_at_unix: Some(now),
            ..TelemetryBrief::default()
        });
        assert_eq!(
            derive_pet_state(
                &base_snap(
                    vec![loading.clone(), sweating.clone()],
                    VisualAttention::Healthy
                ),
                now
            ),
            PetState::Sweating
        );

        // 7. Dozing (undeclared_idle watchdog warning beats sweating)
        let mut dozing = running_job("105");
        dozing.attention = VisualAttention::Degraded;
        dozing.reason_kinds = vec!["undeclared_idle".to_string()];
        assert_eq!(
            derive_pet_state(
                &base_snap(
                    vec![sweating.clone(), dozing.clone()],
                    VisualAttention::Degraded
                ),
                now
            ),
            PetState::Dozing
        );

        // 8. Alert (failed / degraded telemetry coverage beats dozing)
        let mut alert_cov = running_job("106");
        alert_cov.telemetry = Some(TelemetryBrief {
            telemetry_uptime_pct: Some(32.0),
            ..TelemetryBrief::default()
        });
        assert_eq!(
            derive_pet_state(
                &base_snap(vec![dozing, alert_cov], VisualAttention::Degraded),
                now
            ),
            PetState::Alert
        );
    }

    #[test]
    fn bound_snapshot_jobs_caps_terminal_history_while_keeping_active_and_unseen_failures() {
        let now = 2_000_000u64;
        let mut jobs = Vec::new();
        // 5 active jobs
        for i in 0..5 {
            jobs.push(JobCardSnapshot {
                job_id: format!("100{i}"),
                display_name: format!("active-{i}"),
                project_root: "/work/proj".into(),
                scheduler_state: "RUNNING".into(),
                terminal: false,
                attention: VisualAttention::Healthy,
                freshness: Freshness::Live,
                observed_at_unix: Some(now),
                ..Default::default()
            });
        }
        // 2 unseen terminal failures
        for i in 0..2 {
            jobs.push(JobCardSnapshot {
                job_id: format!("200{i}"),
                display_name: format!("oom-{i}"),
                project_root: "/work/proj".into(),
                scheduler_state: "OUT_OF_MEMORY".into(),
                terminal: true,
                attention: VisualAttention::ActionRequired,
                freshness: Freshness::Live,
                observed_at_unix: Some(now - 500),
                seen: false,
                ..Default::default()
            });
        }
        // 1 old aged-out completed job (> 7 days old)
        jobs.push(JobCardSnapshot {
            job_id: "3000".into(),
            display_name: "ancient".into(),
            project_root: "/work/proj".into(),
            scheduler_state: "COMPLETED".into(),
            terminal: true,
            attention: VisualAttention::None,
            freshness: Freshness::Live,
            observed_at_unix: Some(now - TERMINAL_JOB_RETENTION_SECONDS - 10),
            seen: true,
            ..Default::default()
        });
        // 1200 recent completed jobs
        for i in 0..1200u64 {
            jobs.push(JobCardSnapshot {
                job_id: format!("{}", 4000 + i),
                display_name: format!("done-{i}"),
                project_root: "/work/proj".into(),
                scheduler_state: "COMPLETED".into(),
                terminal: true,
                attention: VisualAttention::None,
                freshness: Freshness::Live,
                observed_at_unix: Some(now - 1200 + i),
                seen: true,
                ..Default::default()
            });
        }

        bound_snapshot_jobs(&mut jobs, now);
        let active_count = jobs.iter().filter(|j| !j.terminal).count();
        let terminal_count = jobs.iter().filter(|j| j.terminal).count();
        assert_eq!(active_count, 5, "all active jobs must survive bounding");
        assert_eq!(terminal_count, MAX_SNAPSHOT_TERMINAL_JOBS);
        assert!(jobs.iter().any(|j| j.job_id == "2000"));
        assert!(jobs.iter().any(|j| j.job_id == "2001"));
        assert!(
            !jobs.iter().any(|j| j.job_id == "3000"),
            "aged-out completed job should be pruned"
        );
        // Newest completed jobs survive over oldest ones.
        assert!(jobs.iter().any(|j| j.job_id == "5199"));
        assert!(!jobs.iter().any(|j| j.job_id == "4000"));

        // Compact prompt.json written atomically alongside snapshot.json stays tiny.
        let tmp = tempfile::tempdir().unwrap();
        let (worst, fresh, counts) = reduce_fleet(&jobs, &[]);
        let snap = BarSnapshot {
            schema_version: SNAPSHOT_SCHEMA_VERSION,
            generated_at_unix: now,
            poll_interval_seconds: 30,
            worst_attention: worst,
            fleet_freshness: fresh,
            counts,
            jobs,
            sessions: vec![],
            ..Default::default()
        };
        write_snapshot_atomic(tmp.path(), &snap).unwrap();
        let digest = read_prompt_digest(tmp.path()).unwrap();
        assert_eq!(digest.schema_version, PROMPT_DIGEST_SCHEMA_VERSION);
        assert_eq!(digest.active_jobs, 5);
        assert_eq!(digest.failed_unseen_jobs, 2);
        assert_eq!(digest.jobs.len(), MAX_PROMPT_DIGEST_JOBS);
        assert_eq!(
            digest.jobs[0].job_id, "2000",
            "unseen terminal failure ranks first in prompt.json"
        );
        let prompt_len = fs::metadata(tmp.path().join(PROMPT_DIGEST_FILE))
            .unwrap()
            .len();
        assert!(
            prompt_len < 16 * 1024,
            "prompt.json must remain compact ({prompt_len} bytes)"
        );
    }

    #[test]
    fn bound_snapshot_jobs_ranks_and_ages_by_finished_and_submitted_timestamps() {
        let now = 2_000_000u64;
        let mut jobs = vec![
            // Old completed job polled today (`observed_at_unix = now`), submitted >7d ago.
            JobCardSnapshot {
                job_id: "old-sub".into(),
                display_name: "old-sub".into(),
                project_root: "/work/proj".into(),
                scheduler_state: "COMPLETED".into(),
                terminal: true,
                attention: VisualAttention::Completed,
                freshness: Freshness::Live,
                observed_at_unix: Some(now),
                submitted_at_unix: Some(now - TERMINAL_JOB_RETENTION_SECONDS - 60),
                finished_at_unix: None,
                seen: false,
                ..Default::default()
            },
            // Long-running job submitted >7d ago, but finished 10 minutes ago -> must survive!
            JobCardSnapshot {
                job_id: "recent-fin".into(),
                display_name: "recent-fin".into(),
                project_root: "/work/proj".into(),
                scheduler_state: "COMPLETED".into(),
                terminal: true,
                attention: VisualAttention::Completed,
                freshness: Freshness::Live,
                observed_at_unix: Some(now),
                submitted_at_unix: Some(now - TERMINAL_JOB_RETENTION_SECONDS - 3600),
                finished_at_unix: Some(now - 600),
                seen: false,
                ..Default::default()
            },
        ];
        // Add 105 recent jobs all polled at `now`, with distinct `submitted_at_unix`
        // so ranking MUST prefer higher `submitted_at_unix` instead of input order.
        for i in 0..105u64 {
            jobs.push(JobCardSnapshot {
                job_id: format!("hist-{i}"),
                display_name: format!("hist-{i}"),
                project_root: "/work/proj".into(),
                scheduler_state: "COMPLETED".into(),
                terminal: true,
                attention: VisualAttention::Completed,
                freshness: Freshness::Live,
                observed_at_unix: Some(now),
                submitted_at_unix: Some(now - 10_000 + i),
                finished_at_unix: None,
                seen: false,
                ..Default::default()
            });
        }

        bound_snapshot_jobs(&mut jobs, now);
        assert!(
            !jobs.iter().any(|j| j.job_id == "old-sub"),
            "old completed job must age out by submitted_at_unix even when observed_at_unix == now"
        );
        assert!(
            jobs.iter().any(|j| j.job_id == "recent-fin"),
            "recently finished long-running job must survive by finished_at_unix"
        );
        assert_eq!(jobs.len(), MAX_SNAPSHOT_TERMINAL_JOBS);
        assert!(jobs.iter().any(|j| j.job_id == "hist-104"));
        assert!(!jobs.iter().any(|j| j.job_id == "hist-0"));
    }

    #[test]
    fn detect_transitions_with_known_terminals_suppresses_dropped_history_without_hiding_new_failures()
     {
        let prev = BarSnapshot {
            schema_version: SNAPSHOT_SCHEMA_VERSION,
            generated_at_unix: 1_000,
            jobs: vec![JobCardSnapshot {
                job_id: "active-1".into(),
                display_name: "active".into(),
                project_root: "/work/proj".into(),
                scheduler_state: "RUNNING".into(),
                terminal: false,
                attention: VisualAttention::Healthy,
                freshness: Freshness::Live,
                ..Default::default()
            }],
            ..Default::default()
        };
        let dropped_historical = JobCardSnapshot {
            job_id: "hist-5".into(),
            display_name: "hist".into(),
            project_root: "/work/proj".into(),
            scheduler_state: "COMPLETED".into(),
            terminal: true,
            attention: VisualAttention::Completed,
            freshness: Freshness::Live,
            ..Default::default()
        };
        let newly_failed = JobCardSnapshot {
            job_id: "active-1".into(),
            display_name: "active".into(),
            project_root: "/work/proj".into(),
            scheduler_state: "FAILED".into(),
            terminal: true,
            attention: VisualAttention::ActionRequired,
            freshness: Freshness::Live,
            ..Default::default()
        };
        let baselined = BTreeSet::from([dropped_historical.project_key()]);
        let known = BTreeSet::from([dropped_historical.card_key()]);

        let transitions = detect_transitions_with_known_terminals(
            Some(&prev),
            &[dropped_historical, newly_failed],
            &baselined,
            &known,
            1_030,
        );
        assert_eq!(transitions.len(), 1, "{transitions:?}");
        assert_eq!(transitions[0].job_id, "active-1");
        assert_eq!(transitions[0].kind, TransitionKind::Failed);
    }

    #[test]
    fn detect_session_transitions_with_history_tracks_live_through_stale_and_offline_to_auth_required()
     {
        let running = JobCardSnapshot {
            job_id: "501".into(),
            display_name: "train".into(),
            project_root: "/work/proj".into(),
            profile: Some("haicore".into()),
            remote: Some("u@haicore.example".into()),
            scheduler_state: "RUNNING".into(),
            terminal: false,
            attention: VisualAttention::Healthy,
            freshness: Freshness::Stale,
            ..Default::default()
        };
        let mk_session = |freshness: Freshness| ClusterSessionSnapshot {
            profile: "haicore".into(),
            settings_profile: Some("haicore".into()),
            login_host: "u@haicore.example".into(),
            freshness,
            ..Default::default()
        };

        let mut history = BTreeMap::new();
        history.insert(session_key("haicore", "u@haicore.example"), Freshness::Live);

        // Live -> Stale -> AuthRequired still raises SignInRequired.
        for intermediate in [Freshness::Stale, Freshness::Offline] {
            let prev = BarSnapshot {
                schema_version: SNAPSHOT_SCHEMA_VERSION,
                generated_at_unix: 1_000,
                sessions: vec![mk_session(intermediate)],
                ..Default::default()
            };
            let found = detect_session_transitions_with_history(
                Some(&prev),
                &[mk_session(Freshness::AuthRequired)],
                std::slice::from_ref(&running),
                &history,
                1_030,
            );
            assert_eq!(found.len(), 1, "intermediate={intermediate:?}");
            assert_eq!(found[0].kind, SessionTransitionKind::SignInRequired);
            assert_eq!(found[0].affected_jobs, 1);
        }

        // AuthRequired -> Stale -> AuthRequired does NOT re-alert.
        history.insert(
            session_key("haicore", "u@haicore.example"),
            Freshness::AuthRequired,
        );
        let prev_stale = BarSnapshot {
            schema_version: SNAPSHOT_SCHEMA_VERSION,
            generated_at_unix: 1_030,
            sessions: vec![mk_session(Freshness::Stale)],
            ..Default::default()
        };
        assert!(
            detect_session_transitions_with_history(
                Some(&prev_stale),
                &[mk_session(Freshness::AuthRequired)],
                std::slice::from_ref(&running),
                &history,
                1_060,
            )
            .is_empty()
        );

        // AuthRequired -> Stale -> Live raises Reconnected.
        let back = detect_session_transitions_with_history(
            Some(&prev_stale),
            &[mk_session(Freshness::Live)],
            std::slice::from_ref(&running),
            &history,
            1_090,
        );
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].kind, SessionTransitionKind::Reconnected);
    }

    #[test]
    fn is_flock_unsupported_distinguishes_unsupported_from_fatal_errors() {
        assert!(is_flock_unsupported(&io::Error::new(
            io::ErrorKind::Unsupported,
            "not supported"
        )));
        assert!(!is_flock_unsupported(&io::Error::new(
            io::ErrorKind::PermissionDenied,
            "denied"
        )));
        assert!(!is_flock_unsupported(&io::Error::new(
            io::ErrorKind::InvalidInput,
            "bad fd"
        )));
    }

    #[test]
    fn enum_str_and_summary_helpers_cover_all_variants_and_signals() {
        for (kind, expected) in [
            (TransitionKind::Failed, "failed"),
            (TransitionKind::Degraded, "degraded"),
            (TransitionKind::Completed, "completed"),
            (TransitionKind::Ready, "ready"),
            (TransitionKind::Recovered, "recovered"),
        ] {
            assert_eq!(kind.as_str(), expected);
        }

        assert_eq!(cluster_label(None, None), LOCAL_PROFILE);

        for state in [
            PetState::Sleeping,
            PetState::Loading,
            PetState::Working,
            PetState::Sprinting,
            PetState::Sweating,
            PetState::Dozing,
            PetState::Celebrating,
            PetState::Alert,
        ] {
            assert!(!state.as_str().is_empty());
            assert!(state.status_note().contains(state.as_str()));
        }

        for (ps, expected) in [
            (ProjectPollState::Live, "live"),
            (ProjectPollState::Paused, "paused"),
            (ProjectPollState::AuthRequired, "auth_required"),
            (ProjectPollState::Unreachable, "unreachable"),
            (ProjectPollState::Unreadable, "unreadable"),
            (ProjectPollState::Misconfigured, "misconfigured"),
        ] {
            assert_eq!(ps.as_str(), expected);
        }

        for (ms, expected) in [
            (MonitoringState::FirstSync, "first_sync"),
            (MonitoringState::NoProjects, "no_projects"),
            (MonitoringState::Active, "active"),
            (MonitoringState::ConnectedIdle, "connected_idle"),
            (MonitoringState::Partial, "partial"),
            (MonitoringState::Paused, "paused"),
            (MonitoringState::AuthRequired, "auth_required"),
            (MonitoringState::Unreachable, "unreachable"),
            (MonitoringState::Unreadable, "unreadable"),
            (MonitoringState::Misconfigured, "misconfigured"),
        ] {
            assert_eq!(ms.as_str(), expected);
            assert!(!ms.summary().is_empty());
        }

        assert_eq!(map_wire_freshness("live"), Freshness::Live);
        assert_eq!(map_wire_freshness("auth_required"), Freshness::AuthRequired);
        assert_eq!(map_wire_freshness("offline"), Freshness::Offline);
        assert_eq!(map_wire_freshness("unknown"), Freshness::Stale);

        for (code, sig) in [
            (129, "SIGHUP"),
            (130, "SIGINT"),
            (131, "SIGQUIT"),
            (134, "SIGABRT"),
            (135, "SIGBUS"),
            (136, "SIGFPE"),
            (141, "SIGPIPE"),
        ] {
            assert!(exit_code_with_signal(code).contains(sig));
        }
    }

    #[test]
    fn pet_predicates_failure_headline_and_session_helpers_cover_all_branches() {
        const T: u64 = 1_765_100_000;

        // Terminal cards return false for active-only pet predicates.
        let mut term = card("10", VisualAttention::Completed, true);
        term.seen = true;
        assert!(!job_is_idle_watchdog_warning(&term));
        assert!(!job_is_sweating(&term, T));
        assert!(!job_is_loading(&term));
        assert!(!job_is_sprinting(&term, T));

        // Idle watchdog via pattern finding and via reason prose.
        let mut idle_by_finding = card("11", VisualAttention::Degraded, false);
        idle_by_finding.telemetry = Some(TelemetryBrief {
            pattern_findings: vec![PatternFindingBrief {
                id: "undeclared_idle".into(),
                severity: "warning".into(),
                title: "GPU idle".into(),
                short_summary: "0%".into(),
                summary: "0%".into(),
            }],
            ..Default::default()
        });
        assert!(job_is_idle_watchdog_warning(&idle_by_finding));

        let mut idle_by_reason = card("12", VisualAttention::Degraded, false);
        idle_by_reason.telemetry = None;
        idle_by_reason.reasons = vec!["idle watchdog fired".into()];
        assert!(job_is_idle_watchdog_warning(&idle_by_reason));

        // `job_needs_alert_pose`: unseen ActionRequired, unseen terminal failure, active non-idle Degraded.
        let unseen_ar = card("13", VisualAttention::ActionRequired, false);
        assert!(job_is_alert(&unseen_ar));
        let mut unseen_fail = card("14", VisualAttention::None, true);
        unseen_fail.scheduler_state = "FAILED".into();
        unseen_fail.seen = false;
        assert!(job_is_alert(&unseen_fail));
        let mut active_deg = card("15", VisualAttention::Degraded, false);
        active_deg.telemetry = None;
        active_deg.reasons.clear();
        active_deg.reason_kinds.clear();
        assert!(job_is_alert(&active_deg));

        // `job_is_sweating` & `job_is_sprinting`: stale GPU reading returns false; high VRAM or
        // thermal/vram_pressure pattern finding triggers sweating.
        let mut stale_gpu = card("16", VisualAttention::Healthy, false);
        stale_gpu.gpu_util_pct = None;
        stale_gpu.telemetry = Some(TelemetryBrief {
            gpu_util_pct: Some(98.0),
            gpu_sampled_at_unix: Some(T - 10_000),
            vram_used_gib: Some(79.0),
            vram_total_gib: Some(80.0),
            ..Default::default()
        });
        assert!(!job_is_sweating(&stale_gpu, T));
        assert!(!job_is_sprinting(&stale_gpu, T));

        let mut vram_hot = card("17", VisualAttention::Healthy, false);
        vram_hot.telemetry = Some(TelemetryBrief {
            gpu_sampled_at_unix: Some(T - 5),
            vram_used_gib: Some(74.0),
            vram_total_gib: Some(80.0),
            ..Default::default()
        });
        assert!(job_is_sweating(&vram_hot, T));

        let mut finding_hot = card("18", VisualAttention::Healthy, false);
        finding_hot.telemetry = Some(TelemetryBrief {
            gpu_sampled_at_unix: Some(T - 5),
            pattern_findings: vec![PatternFindingBrief {
                id: "vram_pressure_high".into(),
                severity: "warning".into(),
                title: "VRAM".into(),
                short_summary: "95%".into(),
                summary: "95%".into(),
            }],
            ..Default::default()
        });
        assert!(job_is_sweating(&finding_hot, T));

        // `job_is_loading`: queued job, loading active_phase, and `expect_idle` reason_kind.
        let mut queued = card("19", VisualAttention::Progressing, false);
        queued.scheduler_state = "PENDING".into();
        assert!(job_is_loading(&queued));

        let mut phase_load = card("20", VisualAttention::Healthy, false);
        phase_load.active_phase = Some("loading_checkpoint".into());
        assert!(job_is_loading(&phase_load));

        let mut reason_load = card("21", VisualAttention::Healthy, false);
        reason_load.active_phase = None;
        reason_load.reason_kinds = vec!["expect_idle".into()];
        assert!(job_is_loading(&reason_load));

        // `failure_headline` with exit_code and first_failure without node.
        let mut failed_with_pm = card("22", VisualAttention::ActionRequired, true);
        failed_with_pm.scheduler_state = "FAILED".into();
        failed_with_pm.post_mortem = Some(PostMortemSnapshot {
            outcome: "failed".into(),
            exit_code: Some(137),
            timeline: vec![PostMortemEventRow {
                seq: 1,
                ts_unix: T,
                service: "trainer".into(),
                exit_code: Some(137),
                stop_reason: None,
                node: None,
                collateral: false,
            }],
            ..Default::default()
        });
        let hl = failure_headline(&failed_with_pm);
        assert!(hl.contains("FAILED") && hl.contains("trainer"), "{hl}");

        // `same_session` for remote-only profileless sessions + `reduce_fleet` matching active job.
        let s1 = ClusterSessionSnapshot {
            profile: "u@login.example".into(),
            settings_profile: None,
            login_host: "u@login.example".into(),
            freshness: Freshness::Live,
            ..Default::default()
        };
        let s2 = s1.clone();
        assert!(same_session(&s1, &s2));

        let mut remote_job = card("23", VisualAttention::Healthy, false);
        remote_job.remote = Some("u@login.example".into());
        remote_job.profile = None;
        let mut paused_s = s1.clone();
        paused_s.freshness = Freshness::Stale;
        let (_, fleet_fresh, _) = reduce_fleet(&[remote_job], &[paused_s]);
        assert_eq!(fleet_fresh, Freshness::Stale);
    }

    #[test]
    fn retain_banner_alerts_merges_existing_more_count_and_promotes_simultaneous_urgent() {
        const NOW: u64 = 2_000;
        let mk = |id: &str, ts: u64, urgent: bool, body: &str| BannerAlert {
            id: id.into(),
            kind: "job.failed".into(),
            job_card_key: None,
            session_key: None,
            title: "Alert".into(),
            body: body.into(),
            urgent,
            released_at_unix: ts,
            failed_sinks: Vec::new(),
        };

        // Create MAX_TRANSITIONS non-urgent alerts at NOW + 1 urgent alert at NOW (which sits
        // in overflow after stable sort? Wait: urgent sorts ahead of non-urgent at same ts,
        // so put an urgent alert at NOW with earlier timestamp alerts filling slots, OR put
        // MAX_TRANSITIONS+2 alerts at NOW where slot already ends with ` (+2 more)`).
        let mut earlier: Vec<BannerAlert> = (0..MAX_TRANSITIONS)
            .map(|i| {
                let body = if i + 1 == MAX_TRANSITIONS {
                    "last alert (+2 more)"
                } else {
                    "older alert"
                };
                mk(&format!("e{i}"), NOW + 10, false, body)
            })
            .collect();
        // Put 2 simultaneous alerts at NOW (one urgent) into `new`: because earlier alerts have
        // timestamp NOW+10 they sort first and fill `out`, placing both `NOW` alerts in overflow!
        let new = vec![
            mk("n1", NOW, false, "info one"),
            mk("n2", NOW, true, "urgent boom (+1 more)"),
        ];
        // Make sure `earlier` timestamps are within retention window (saturating_sub = 0).
        let retained = retain_banner_alerts(&new, &earlier, NOW);
        assert_eq!(retained.len(), MAX_TRANSITIONS);
        let last = retained.last().unwrap();
        assert!(
            last.urgent,
            "simultaneous urgent overflow must promote slot"
        );
        assert!(last.body.contains("(+3 more)"), "{}", last.body);

        // Also exercise the non-urgent slot merging an existing `(+2 more)` body without replacement.
        earlier.pop();
        earlier.push(mk("e_last", NOW + 10, false, "summary (+2 more)"));
        let retained2 = retain_banner_alerts(&[mk("n3", NOW, false, "extra")], &earlier, NOW);
        assert!(
            retained2.last().unwrap().body.contains("(+3 more)"),
            "{}",
            retained2.last().unwrap().body
        );
    }

    #[test]
    fn summarize_arrays_tallies_attention_queued_cancelled_and_state_io_errors() {
        let mut deg = card("500_0", VisualAttention::Degraded, false);
        deg.scheduler_state = "RUNNING".into();
        let mut queued = card("500_1", VisualAttention::Progressing, false);
        queued.scheduler_state = "PENDING".into();
        let mut cancelled = card("500_2", VisualAttention::None, true);
        cancelled.scheduler_state = "CANCELLED".into();
        let mut jobs = vec![deg, queued, cancelled];
        summarize_arrays(&mut jobs);
        let summary = jobs[0].array_summary.as_deref().unwrap();
        assert!(summary.contains("1 need attention"), "{summary}");
        assert!(summary.contains("1 queued"), "{summary}");
        assert!(summary.contains("1 cancelled"), "{summary}");

        // Error branches in `read_prompt_state`, `ensure_private_dir`, `write_file_atomic`, `StateLock`.
        let tmp = tempfile::tempdir().unwrap();
        assert!(read_prompt_digest(tmp.path()).is_err());

        let file_blocking_dir = tmp.path().join("blocker");
        fs::write(&file_blocking_dir, "not a dir").unwrap();
        assert!(ensure_private_dir(&file_blocking_dir.join("child")).is_err());
        assert!(StateLock::acquire(&file_blocking_dir).is_err());

        // Attempting atomic rename over an existing directory fails cleanly and removes temp file.
        let target_dir = tmp.path().join("snapshot.json");
        fs::create_dir_all(&target_dir).unwrap();
        assert!(write_private_atomic(tmp.path(), "snapshot.json", b"{}").is_err());
    }

    #[test]
    fn snapshot_json_conforms_to_checked_in_schema_and_populates_presentation_fields() {
        use serde_json::Value;

        fn resolve_schema<'a>(root: &'a Value, schema: &'a Value) -> &'a Value {
            if let Some(ref_str) = schema.get("$ref").and_then(Value::as_str) {
                let target = ref_str
                    .strip_prefix("#/$defs/")
                    .unwrap_or_else(|| panic!("unsupported $ref: {ref_str}"));
                return &root["$defs"][target];
            }
            schema
        }

        fn validate(root: &Value, schema: &Value, value: &Value, path: &str) {
            let schema = resolve_schema(root, schema);
            if let Some(variants) = schema.get("anyOf").and_then(Value::as_array) {
                let matched = variants.iter().any(|variant| {
                    let v = resolve_schema(root, variant);
                    if v.get("type").and_then(Value::as_str) == Some("null") {
                        value.is_null()
                    } else if let Some(enums) = v.get("enum").and_then(Value::as_array) {
                        enums.contains(value)
                    } else if v.get("type").and_then(Value::as_str) == Some("object") {
                        value.is_object()
                    } else {
                        false
                    }
                });
                assert!(matched, "anyOf mismatch at {path}: {value}");
                if !value.is_null()
                    && let Some(obj_variant) = variants
                        .iter()
                        .map(|v| resolve_schema(root, v))
                        .find(|v| v.get("type").and_then(Value::as_str) == Some("object"))
                {
                    validate(root, obj_variant, value, path);
                }
                return;
            }
            if let Some(const_val) = schema.get("const") {
                assert_eq!(value, const_val, "const mismatch at {path}");
            }
            if let Some(enums) = schema.get("enum").and_then(Value::as_array) {
                assert!(
                    enums.contains(value),
                    "enum mismatch at {path}: {value} not in {enums:?}"
                );
            }
            if let Some(ty) = schema.get("type") {
                let types: Vec<&str> = match ty {
                    Value::String(s) => vec![s.as_str()],
                    Value::Array(arr) => arr.iter().filter_map(Value::as_str).collect(),
                    _ => Vec::new(),
                };
                let ok = types.iter().any(|t| match *t {
                    "object" => value.is_object(),
                    "array" => value.is_array(),
                    "string" => value.is_string(),
                    "boolean" => value.is_boolean(),
                    "null" => value.is_null(),
                    "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
                    "number" => value.is_number(),
                    _ => false,
                });
                assert!(
                    ok,
                    "type mismatch at {path}: expected {types:?}, got {value}"
                );
            }
            if let Some(min) = schema.get("minimum").and_then(Value::as_f64)
                && let Some(n) = value.as_f64()
            {
                assert!(n >= min, "minimum violation at {path}: {n} < {min}");
            }
            if let Some(obj) = value.as_object() {
                if let Some(required) = schema.get("required").and_then(Value::as_array) {
                    for req in required.iter().filter_map(Value::as_str) {
                        assert!(
                            obj.contains_key(req),
                            "missing required field '{req}' at {path}"
                        );
                    }
                }
                if let Some(props) = schema.get("properties").and_then(Value::as_object) {
                    for (k, v) in obj {
                        let prop_schema = props.get(k).unwrap_or_else(|| {
                            panic!("serialized field '{k}' at {path} missing from bar-snapshot.schema.json")
                        });
                        validate(root, prop_schema, v, &format!("{path}.{k}"));
                    }
                }
            }
            if let Some(arr) = value.as_array()
                && let Some(item_schema) = schema.get("items")
            {
                for (idx, item) in arr.iter().enumerate() {
                    validate(root, item_schema, item, &format!("{path}[{idx}]"));
                }
            }
        }

        let schema: Value =
            serde_json::from_str(include_str!("../../../schema/bar-snapshot.schema.json"))
                .expect("parse bar-snapshot.schema.json");
        assert_eq!(schema["x-schema-version"], serde_json::json!(1));

        // Pin every Rust enum variant set 1:1 against schema $defs.
        let enum_defs: [(&str, Vec<&str>); 7] = [
            (
                "VisualAttention",
                [
                    VisualAttention::None,
                    VisualAttention::Completed,
                    VisualAttention::Healthy,
                    VisualAttention::Progressing,
                    VisualAttention::Degraded,
                    VisualAttention::ActionRequired,
                ]
                .iter()
                .map(|v| v.as_str())
                .collect(),
            ),
            (
                "Freshness",
                [
                    Freshness::Live,
                    Freshness::Stale,
                    Freshness::Offline,
                    Freshness::AuthRequired,
                ]
                .iter()
                .map(|v| v.as_str())
                .collect(),
            ),
            (
                "PetState",
                PetState::ALL.iter().map(|v| v.as_str()).collect(),
            ),
            (
                "TransitionKind",
                [
                    TransitionKind::Failed,
                    TransitionKind::Degraded,
                    TransitionKind::Completed,
                    TransitionKind::Ready,
                    TransitionKind::Recovered,
                ]
                .iter()
                .map(|v| v.as_str())
                .collect(),
            ),
            (
                "SessionTransitionKind",
                [
                    SessionTransitionKind::SignInRequired,
                    SessionTransitionKind::Reconnected,
                ]
                .iter()
                .map(|v| v.as_str())
                .collect(),
            ),
            (
                "MonitoringState",
                [
                    MonitoringState::FirstSync,
                    MonitoringState::NoProjects,
                    MonitoringState::Active,
                    MonitoringState::ConnectedIdle,
                    MonitoringState::Partial,
                    MonitoringState::Paused,
                    MonitoringState::AuthRequired,
                    MonitoringState::Unreachable,
                    MonitoringState::Unreadable,
                    MonitoringState::Misconfigured,
                ]
                .iter()
                .map(|v| v.as_str())
                .collect(),
            ),
            (
                "ProjectPollState",
                [
                    ProjectPollState::Live,
                    ProjectPollState::Paused,
                    ProjectPollState::AuthRequired,
                    ProjectPollState::Unreachable,
                    ProjectPollState::Unreadable,
                    ProjectPollState::Misconfigured,
                ]
                .iter()
                .map(|v| v.as_str())
                .collect(),
            ),
        ];
        for (def_name, expected) in enum_defs {
            let actual: Vec<&str> = schema["$defs"][def_name]["enum"]
                .as_array()
                .unwrap_or_else(|| panic!("missing enum $defs.{def_name}"))
                .iter()
                .filter_map(Value::as_str)
                .collect();
            assert_eq!(actual, expected, "enum drift for $defs.{def_name}");
        }

        let now = 1_765_100_000;
        let demo = demo_snapshot(now);
        assert_eq!(demo.pet_state, Some(PetState::Alert));
        assert_eq!(
            demo.jobs[0].cluster_label.as_deref(),
            Some("haicore on haicore.example")
        );
        assert_eq!(
            demo.jobs[0].failure_headline.as_deref(),
            Some("Out of memory: vllm-server was killed on node-01 (exit 137)")
        );
        assert_eq!(
            demo.jobs[0]
                .post_mortem
                .as_ref()
                .and_then(|pm| pm.next_command.as_deref()),
            Some(
                "cd /workspace/vllm-eval && hpc-compose stats --job-id 4242137 --accounting --profile haicore --remote=researcher@haicore.example"
            )
        );
        assert_eq!(
            demo.sessions[2].sign_in_detail.as_deref(),
            Some("2 jobs not updating · Slurm mail configured")
        );
        assert_eq!(demo.sessions[0].sign_in_detail, None);

        // Validate demo, offline, and maximally populated snapshots against schema.
        let mut rich = demo.clone();
        rich.demo = false;
        rich.coalesced_wake_events = 2;
        rich.snoozed_until_unix = Some(now + 3_600);
        rich.next_deferred_release_unix = Some(now + 1_800);
        rich.banner_alerts.push(BannerAlert {
            id: "deadbeef0123456789abcdef".to_string(),
            kind: "job.failed".to_string(),
            title: "vllm-eval failed".to_string(),
            body: "OUT_OF_MEMORY · job 4242137".to_string(),
            urgent: true,
            job_card_key: Some("haicore|researcher@haicore.example/4242137".to_string()),
            session_key: None,
            released_at_unix: now,
            failed_sinks: vec!["ntfy".to_string()],
        });
        rich.jobs[0].submitted_at_unix = Some(now - 600);
        rich.jobs[0].finished_at_unix = Some(now - 60);
        rich.jobs[0].target_ambiguous = true;
        rich.jobs[0].array_summary = Some("array 4242137 · 2 tasks: 1 failed, 1 completed".into());
        if let Some(pm) = rich.jobs[0].post_mortem.as_mut() {
            pm.recommendation = Some("Increase slurm.mem".into());
            pm.event_chain = vec!["17: vllm-server exit 137".into()];
        }
        rich.projects[0].watch_paths = vec![
            "/workspace/vllm-eval/.hpc-compose".to_string(),
            "/workspace/vllm-eval/.hpc-compose/jobs".to_string(),
        ];

        for (label, snap) in [
            ("demo", demo),
            ("offline", empty_offline_snapshot(now)),
            ("rich", rich),
        ] {
            let val = serde_json::to_value(&snap).expect("serialize snapshot");
            validate(&schema, &schema, &val, label);
        }
    }
}
