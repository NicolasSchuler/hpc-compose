//! Core snapshot data transfer structs, telemetry/service briefs, alert
//! transition records, and monitoring-state enums persisted in `snapshot.json`.

use serde::{Deserialize, Serialize};

use crate::keys::{JobCardKey, job_cluster_key, project_identity_key};
use crate::sanitize::validate_safe_ident;

use super::{FleetCounts, Freshness, JobCardSnapshot, PetState, VisualAttention};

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
    /// [`super::GPU_UTIL_HISTORY_MAX`]. `None` marks a telemetry gap and must never be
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
    /// oldest first, at most [`super::GPU_UTIL_HISTORY_MAX`], `None` for a gap.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cpu_util_history: Vec<Option<u8>>,
    /// Telemetry pattern findings of a running job, most severe first, at
    /// most [`super::PATTERN_FINDINGS_MAX`].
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
    /// The job card a job alert belongs to (see [`super::job_card_key`]); `None`
    /// for a session alert.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_card_key: Option<String>,
    /// The cluster session a session alert belongs to (see
    /// [`super::session_key`]); `None` for a job alert.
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
    /// Snapshot wire schema version (currently [`super::SNAPSHOT_SCHEMA_VERSION`]).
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
    /// Recent alert transitions, newest first (see [`super::detect_transitions`] and
    /// [`super::retain_transitions`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub transitions: Vec<AlertTransition>,
    /// Recent cluster sign-in changes, newest first (see
    /// [`super::detect_session_transitions`] and [`super::retain_session_transitions`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub session_transitions: Vec<SessionTransition>,
    /// Alerts the notification ledger released to its sinks, newest first
    /// (see [`BannerAlert`] and [`super::retain_banner_alerts`]). Written even when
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
