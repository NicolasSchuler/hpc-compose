//! Canonical `snapshot.json` model, `AttentionSummary × Freshness` urgency
//! reducer, alert-transition detection, dead-poller staleness clamp, atomic
//! persistence, and `--demo` mode.

use clap::ValueEnum;
use serde::{Deserialize, Serialize};

pub use crate::fs_lock::{STATE_LOCK_FILE, StateLock};
pub use crate::keys::{
    JobCardKey, job_card_key, job_card_key_for, job_cluster_key, project_identity_key, session_key,
};

mod demo;
mod job;
mod persist;
mod pet;
mod presentation;
#[cfg(test)]
mod tests;
mod transitions;
mod types;

pub use demo::demo_snapshot;
pub use job::{
    JOB_CHANGING_ACTIONS, JobCardSnapshot, cluster_label, effective_freshness,
    effective_item_freshness, empty_offline_snapshot, is_queued_scheduler_state, job_actions,
    map_wire_attention, map_wire_freshness, reduce_fleet, summarize_arrays,
};
pub use persist::{
    SeenState, bound_snapshot_jobs, discard_snapshot_set_aside_for_demo, load_seen_state,
    read_previous_real_snapshot, read_snapshot, save_seen_state, write_demo_snapshot,
    write_snapshot_atomic,
};
pub use pet::{PetState, derive_pet_state};
pub use presentation::{
    exit_code_with_signal, failure_headline, format_exit_status, format_insight_window,
    leading_insight, plain_failure_headline, populate_presentation_fields, sign_in_detail,
};
pub use transitions::{
    detect_session_transitions, detect_session_transitions_with_history, detect_transitions,
    detect_transitions_with_known_terminals, retain_banner_alerts, retain_session_transitions,
    retain_transitions, session_transition_still_applies, transition_still_applies,
};
pub use types::{
    AlertTransition, BannerAlert, BarSnapshot, ClusterSessionSnapshot, Collector, MonitoringState,
    PatternFindingBrief, PostMortemEventRow, PostMortemSnapshot, ProjectPollState,
    ProjectStatusSnapshot, ServiceBrief, SessionTransition, SessionTransitionKind,
    TELEMETRY_STALE_AFTER_SECONDS, TelemetryBrief, TransitionKind, reduce_monitoring_state,
};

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
