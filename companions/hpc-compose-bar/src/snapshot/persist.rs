//! Atomic persistence for `snapshot.json`, `prompt.json`, `brain-state.json`,
//! `--demo` backup handling, and bounded terminal-job history retention.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::fs_lock::write_private_atomic;
use crate::keys::{JobCardKey, session_key};

use super::{
    AlertTransition, BarPromptDigest, BarSnapshot, Freshness, JobCardSnapshot,
    MAX_SNAPSHOT_TERMINAL_JOBS, PROMPT_DIGEST_FILE, SessionTransition,
    TERMINAL_JOB_RETENTION_SECONDS, VisualAttention,
};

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
pub(crate) fn write_prompt_digest_atomic(state_dir: &Path, snapshot: &BarSnapshot) -> Result<()> {
    let digest = BarPromptDigest::from_snapshot(snapshot);
    let bytes = serde_json::to_vec(&digest).context("failed to serialize prompt digest")?;
    write_private_atomic(state_dir, PROMPT_DIGEST_FILE, &bytes)
}

/// Reads the compact `prompt.json` digest from `state_dir`.
#[cfg(test)]
pub(super) fn read_prompt_digest(state_dir: &Path) -> Result<BarPromptDigest> {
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
    /// triggers [`super::SessionTransitionKind::SignInRequired`].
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
    /// Identity keys (see [`super::project_identity_key`]) of projects polled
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
