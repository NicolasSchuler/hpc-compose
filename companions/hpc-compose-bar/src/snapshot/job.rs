//! Per-job card model, scheduler-state classification, array summarization,
//! hand-off action derivation, fleet reduction, and freshness clamps.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::keys::{JobCardKey, job_cluster_key, project_identity_key};

use super::presentation::{active_jobs_on, populate_presentation_fields};
use super::{
    BarSnapshot, ClusterSessionSnapshot, FleetCounts, Freshness, LOCAL_PROFILE, MonitoringState,
    PetState, PostMortemSnapshot, SNAPSHOT_SCHEMA_VERSION, ServiceBrief, TelemetryBrief,
    VisualAttention,
};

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
pub(super) fn scheduler_state_word(state: &str) -> &str {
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
