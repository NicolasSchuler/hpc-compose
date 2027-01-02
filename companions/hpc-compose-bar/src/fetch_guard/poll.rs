//! Multi-project fail-closed polling orchestration, keepalive policy checks,
//! card deduplication, carry-forward handling, and atomic snapshot persistence.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::Result;

use crate::config::{BarConfig, KeepalivePolicy, ProjectsRegistry, TrackedProject};
use crate::fs_lock::{StateLock, now_unix};
use crate::keys::session_key;
use crate::process::{PollError, run_hpc_compose_json_with_timeout};
use crate::sanitize::{
    middle_ellipsis, sanitize_remote_text, validate_remote_host, validate_safe_ident,
};
use crate::shell::build_fail_closed_ssh_opts;
use crate::snapshot::{
    AlertTransition, BarSnapshot, ClusterSessionSnapshot, Freshness, JobCardSnapshot,
    ProjectPollState, ProjectStatusSnapshot, SNAPSHOT_SCHEMA_VERSION, SeenState, SessionTransition,
    TELEMETRY_STALE_AFTER_SECONDS, VisualAttention, bound_snapshot_jobs,
    detect_session_transitions_with_history, detect_transitions_with_known_terminals,
    discard_snapshot_set_aside_for_demo, job_actions, load_seen_state,
    populate_presentation_fields, read_previous_real_snapshot, reduce_fleet,
    reduce_monitoring_state, retain_banner_alerts, retain_session_transitions, retain_transitions,
    save_seen_state, summarize_arrays, write_snapshot_atomic,
};

use super::mux::{
    CONTEXT_WATCH_PATHS_TIMEOUT, MuxChecks, SSH_MUX_CHECK_TIMEOUT,
    check_ssh_mux_local_with_timeout, check_ssh_mux_via_remote_status, resolve_local_watch_paths,
};
use super::parse::{PolledJobCard, ProjectMatchRank, parse_jobs_list_polled};

const HPC_COMPOSE_POLL_TIMEOUT: Duration = Duration::from_secs(30);
/// Overall wall-clock budget for one multi-project poll, strictly below the
/// macOS app's 45 s subprocess kill timeout so slow projects never starve
/// healthy ones or get `poll` killed mid-run.
const OVERALL_POLL_BUDGET: Duration = Duration::from_secs(35);
/// Seconds an SSH master is assumed to stay open after the last command
/// (`ControlPersist`); the bar cannot read the real value.
const ASSUMED_CONTROL_PERSIST_SECONDS: u64 = 600;

/// Evaluates whether the configured [`KeepalivePolicy`] permits an automatic
/// remote poll for `profile` at `now`.
#[must_use]
pub fn keepalive_allows_poll(
    policy: &KeepalivePolicy,
    manual_trigger: bool,
    has_active_job: bool,
    session_first_seen_unix: Option<u64>,
    now: u64,
) -> (bool, Option<u64>, &'static str) {
    if manual_trigger {
        return (true, None, "manual");
    }
    match policy {
        KeepalivePolicy::Manual => (false, None, "manual_only"),
        KeepalivePolicy::WhileJobsActive => (has_active_job, None, "while_jobs_active"),
        KeepalivePolicy::CapHours { cap_hours } => {
            let start = session_first_seen_unix.unwrap_or(now);
            let cap_deadline = start.saturating_add(cap_hours.saturating_mul(3600));
            (now < cap_deadline, Some(cap_deadline), "keepalive_cap")
        }
    }
}

/// Result of one poll: the persisted snapshot plus the job and session
/// transitions first detected by this poll (carried-forward earlier ones are
/// excluded).
#[derive(Debug, Clone)]
pub struct PollOutcome {
    /// Newly reduced and persisted fleet snapshot.
    pub snapshot: BarSnapshot,
    /// Job alert transitions first observed during this poll.
    pub new_transitions: Vec<AlertTransition>,
    /// Cluster session sign-in transitions first observed during this poll.
    pub new_session_transitions: Vec<SessionTransition>,
}

/// How one tracked project was handled during a poll.
enum ProjectPoll {
    /// `hpc-compose jobs list` ran and its jobs were parsed.
    Polled,
    /// No remote command ran (SSH master absent, or the keepalive policy
    /// paused polling); previously known jobs are carried forward marked with
    /// `freshness` instead of vanishing.
    Skipped {
        freshness: Freshness,
        state: ProjectPollState,
        note: String,
    },
}

/// Checks the parts of a `projects.toml` entry that end up on a command line.
fn validate_project(project: &TrackedProject) -> Result<()> {
    if let Some(profile) = project.profile.as_deref() {
        validate_safe_ident("profile", profile)?;
    }
    if let Some(remote_host) = project.remote.as_deref() {
        validate_remote_host(remote_host)?;
    }
    Ok(())
}

/// Classifies a poll failure via its typed [`PollError`] carrier rather than
/// scraping English error strings.
fn classify_poll_failure(err: &anyhow::Error) -> ProjectPollState {
    if let Some(poll_err) = err.downcast_ref::<PollError>() {
        return match poll_err {
            PollError::Misconfigured(_) => ProjectPollState::Misconfigured,
            PollError::Unreadable(_) => ProjectPollState::Unreadable,
            PollError::Unreachable(_) => ProjectPollState::Unreachable,
        };
    }
    ProjectPollState::Unreachable
}

/// Whether `job`, a card of an earlier snapshot, was produced by `project`.
/// Cards written before they carried `project_compose_file` match on root,
/// profile, and remote host.
fn card_belongs_to(job: &JobCardSnapshot, project: &TrackedProject) -> bool {
    if job.project_key() == project.identity_key() {
        return true;
    }
    job.project_compose_file.is_none()
        && Path::new(&job.project_root) == project.project_root
        && job.profile == project.profile
        && job.remote == project.remote
}

/// Polls all registered projects strictly through the fail-closed fetch guard,
/// compares the result with the previous `snapshot.json` to find alert
/// transitions, writes the new snapshot atomically under an exclusive
/// `StateLock`, and returns both.
pub fn poll_all_projects(
    config: &BarConfig,
    registry: &ProjectsRegistry,
    state_dir: &Path,
    manual_trigger: bool,
) -> Result<PollOutcome> {
    let lock = StateLock::acquire(state_dir)?;
    poll_all_projects_with_lock(config, registry, state_dir, manual_trigger, &lock)
}

#[derive(Debug, Clone, Copy)]
pub(super) struct PollBudget {
    pub(super) overall: Duration,
    pub(super) per_project: Duration,
}

impl Default for PollBudget {
    fn default() -> Self {
        Self {
            overall: OVERALL_POLL_BUDGET,
            per_project: HPC_COMPOSE_POLL_TIMEOUT,
        }
    }
}

struct PollContext<'a> {
    config: &'a BarConfig,
    previous: Option<&'a BarSnapshot>,
    baselined: &'a BTreeSet<String>,
    state_dir: &'a Path,
    existing_ssh_opts: Option<&'a str>,
    manual_trigger: bool,
    now: u64,
}

struct PollRunState {
    seen: SeenState,
    mux_checks: MuxChecks,
    jobs: Vec<PolledJobCard>,
    sessions: Vec<ClusterSessionSnapshot>,
}

/// Same as [`poll_all_projects`], reusing an already-held [`StateLock`] so a
/// caller (such as `hpc-compose-bar poll`) can hold the lock continuously
/// across both polling and alert recording.
///
/// Projects are told apart by identity (root, Compose file, profile, remote
/// host), never by alias: a project that cannot be polled carries forward
/// only the cards it produced itself, and the cards of all projects are
/// merged into one per job before anything is counted, compared, or written.
pub fn poll_all_projects_with_lock(
    config: &BarConfig,
    registry: &ProjectsRegistry,
    state_dir: &Path,
    manual_trigger: bool,
    lock: &StateLock,
) -> Result<PollOutcome> {
    poll_all_projects_with_lock_and_budget(
        config,
        registry,
        state_dir,
        manual_trigger,
        lock,
        PollBudget::default(),
    )
}

pub(super) fn poll_all_projects_with_lock_and_budget(
    config: &BarConfig,
    registry: &ProjectsRegistry,
    state_dir: &Path,
    manual_trigger: bool,
    _lock: &StateLock,
    budget: PollBudget,
) -> Result<PollOutcome> {
    let poll_deadline = Instant::now() + budget.overall;
    let now = now_unix();
    // Compare against real monitoring state, never against `poll --demo`.
    let previous = read_previous_real_snapshot(state_dir);
    let mut seen = load_seen_state(state_dir);
    seen.prune_expired_snoozes(now);
    let wake_jump = seen.last_poll_unix.is_some_and(|prev| {
        now.saturating_sub(prev) > config.poll_interval_seconds.saturating_mul(4).max(120)
    });
    let duplicate_aliases = registry.duplicate_aliases();
    // State written before projects had identity keys lists aliases; such an
    // entry still counts for a project whose alias is unique.
    let mut baselined: BTreeSet<String> = registry
        .projects
        .iter()
        .filter(|p| {
            seen.baselined_projects.contains(&p.identity_key())
                || (!duplicate_aliases.contains(&p.alias)
                    && seen.baselined_projects.contains(&p.alias))
        })
        .map(TrackedProject::identity_key)
        .collect();

    let mut run_state = PollRunState {
        seen,
        mux_checks: MuxChecks::default(),
        jobs: Vec::new(),
        sessions: Vec::new(),
    };
    let mut polled_projects = BTreeSet::new();
    let mut project_statuses = Vec::with_capacity(registry.projects.len());
    let existing_ssh_opts = std::env::var("HPC_COMPOSE_REMOTE_SSH_OPTS").ok();
    let min_slice = (budget.overall / 7).min(Duration::from_secs(5));
    let poll_ctx = PollContext {
        config,
        previous: previous.as_ref(),
        baselined: &baselined,
        state_dir,
        existing_ssh_opts: existing_ssh_opts.as_deref(),
        manual_trigger,
        now,
    };

    for (idx, project) in registry.projects.iter().enumerate() {
        let identity = project.identity_key();
        let previous_project = previous
            .as_ref()
            .and_then(|p| p.projects.iter().find(|s| s.identity_key() == identity));
        let mut status = ProjectStatusSnapshot {
            alias: project.alias.clone(),
            project_root: project.project_root.display().to_string(),
            compose_file: project.configured_compose_file().map(str::to_string),
            profile: project.profile.clone(),
            remote: project.remote.clone(),
            state: ProjectPollState::Live,
            last_success_unix: previous_project.and_then(|s| s.last_success_unix),
            automatic_polling: false,
            duplicate_alias: duplicate_aliases.contains(&project.alias),
            note: None,
            watch_paths: if project.remote.is_none() {
                previous_project
                    .map(|s| s.watch_paths.clone())
                    .unwrap_or_default()
            } else {
                Vec::new()
            },
        };
        let remaining = poll_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            let note = format!(
                "overall poll budget ({}s) exhausted; carried forward",
                budget.overall.as_secs().max(1)
            );
            let has_prev_jobs = previous
                .as_ref()
                .is_some_and(|p| p.jobs.iter().any(|j| card_belongs_to(j, project)));
            let carried_freshness = if has_prev_jobs {
                Freshness::Stale
            } else {
                Freshness::Offline
            };
            if let Some(remote_host) = project.remote.as_deref() {
                push_session_row(
                    &mut run_state.sessions,
                    session_row(project, remote_host, carried_freshness, Some(note.clone())),
                );
            }
            carry_forward_jobs(
                previous.as_ref(),
                project,
                carried_freshness,
                &run_state.seen,
                now,
                &mut run_state.jobs,
            );
            status.state = ProjectPollState::Unreachable;
            status.note = Some(note);
            project_statuses.push(status);
            continue;
        }
        let remaining_projects = registry.projects.len().saturating_sub(idx);
        let fair_share = if remaining_projects > 1 {
            (remaining / remaining_projects as u32).max(min_slice.min(remaining))
        } else {
            remaining
        };
        let project_timeout = fair_share.min(budget.per_project).min(remaining);
        let outcome = validate_project(project)
            .map_err(|err| (ProjectPollState::Misconfigured, err))
            .and_then(|()| {
                poll_one_project(&poll_ctx, project, project_timeout, &mut run_state)
                    .map_err(|err| (classify_poll_failure(&err), err))
            });
        match outcome {
            Ok(ProjectPoll::Polled) => {
                status.last_success_unix = Some(now);
                polled_projects.insert(identity);
                if project.remote.is_none() {
                    let context_timeout = poll_deadline
                        .saturating_duration_since(Instant::now())
                        .min(CONTEXT_WATCH_PATHS_TIMEOUT);
                    if let Some(paths) = resolve_local_watch_paths(
                        &config.hpc_compose_bin,
                        project,
                        state_dir,
                        context_timeout,
                    ) {
                        status.watch_paths = paths;
                    }
                }
            }
            Ok(ProjectPoll::Skipped {
                freshness,
                state,
                note,
            }) => {
                status.state = state;
                status.note = Some(note);
                carry_forward_jobs(
                    previous.as_ref(),
                    project,
                    freshness,
                    &run_state.seen,
                    now,
                    &mut run_state.jobs,
                );
            }
            Err((state, err)) => {
                let clean_note =
                    middle_ellipsis(&sanitize_remote_text(&format!("{err:#}")), 160, false);
                eprintln!(
                    "hpc-compose-bar: poll failed for project '{}': {clean_note}",
                    sanitize_remote_text(&project.alias)
                );
                let has_prev_jobs = previous
                    .as_ref()
                    .is_some_and(|p| p.jobs.iter().any(|j| card_belongs_to(j, project)));
                let carried_freshness = if has_prev_jobs {
                    Freshness::Stale
                } else {
                    Freshness::Offline
                };
                if state != ProjectPollState::Misconfigured
                    && let Some(remote_host) = project.remote.as_deref()
                {
                    push_session_row(
                        &mut run_state.sessions,
                        session_row(
                            project,
                            remote_host,
                            carried_freshness,
                            Some(clean_note.clone()),
                        ),
                    );
                }
                carry_forward_jobs(
                    previous.as_ref(),
                    project,
                    carried_freshness,
                    &run_state.seen,
                    now,
                    &mut run_state.jobs,
                );
                status.state = state;
                status.note = Some(clean_note);
                if state == ProjectPollState::Misconfigured {
                    status.watch_paths.clear();
                }
            }
        }
        project_statuses.push(status);
    }

    let PollRunState {
        mut seen,
        mut jobs,
        sessions,
        ..
    } = run_state;

    // Preserve `finished_at_unix` across polls (and stamp `now` when a previously
    // active job is first observed terminal) so bounded terminal ranking/aging
    // reflects real finish/submission age instead of the latest poll time.
    if let Some(prev) = previous.as_ref() {
        for entry in &mut jobs {
            let job = &mut entry.card;
            if job.terminal
                && job.finished_at_unix.is_none()
                && let Some(prev_job) = prev.jobs.iter().find(|p| p.card_key() == job.card_key())
            {
                if let Some(ts) = prev_job.finished_at_unix {
                    job.finished_at_unix = Some(ts);
                } else if !prev_job.terminal {
                    job.finished_at_unix = Some(now);
                }
            }
        }
    }

    // An acknowledgment is for the attempt that ended. A job observed
    // running again (requeued or restarted) is a new attempt whose outcome
    // nobody has seen yet.
    for entry in jobs
        .iter_mut()
        .filter(|e| !e.card.terminal && !e.carried_forward)
    {
        seen.forget_job_seen(entry.card.key());
        seen.forget_known_terminal_job(entry.card.key());
        entry.card.seen = false;
    }
    let mut jobs = deduplicate_job_cards(jobs);
    for job in &mut jobs {
        job.actions = job_actions(job);
    }
    // Summarize arrays and detect transitions against the full uncapped job list
    // before bounding `snapshot.json`, so array headers reflect full task counts
    // and newly finished jobs never slip past alerting under the terminal cap.
    summarize_arrays(&mut jobs);

    let new_transitions = detect_transitions_with_known_terminals(
        previous.as_ref(),
        &jobs,
        &baselined,
        &seen.known_terminal_jobs,
        now,
    );
    // Persist all observed terminal job keys (including those about to be dropped
    // by `bound_snapshot_jobs`) so later acks or transient sibling poll failures
    // never raise phantom alerts for previously dropped historical jobs.
    for job in jobs.iter().filter(|j| j.terminal) {
        seen.mark_known_terminal_job(job.key());
    }
    let new_session_transitions = detect_session_transitions_with_history(
        previous.as_ref(),
        &sessions,
        &jobs,
        &seen.last_definite_session_freshness,
        now,
    );
    for session in &sessions {
        seen.record_definite_session_freshness(
            &session.profile,
            &session.login_host,
            session.freshness,
        );
    }

    bound_snapshot_jobs(&mut jobs, now);
    let transitions = retain_transitions(&new_transitions, previous.as_ref(), &jobs, now);
    let session_transitions =
        retain_session_transitions(&new_session_transitions, previous.as_ref(), &sessions, now);

    seen.last_poll_unix = Some(now);
    baselined.extend(polled_projects.iter().cloned());
    // Compute whether the next automatic poll will query each project against
    // the updated job cards and baselined set.
    for (project, status) in registry.projects.iter().zip(&mut project_statuses) {
        if status.state == ProjectPollState::Misconfigured {
            status.automatic_polling = false;
            continue;
        }
        let Some(remote_host) = project.remote.as_deref() else {
            status.automatic_polling = true;
            continue;
        };
        let session_label = project
            .profile
            .clone()
            .unwrap_or_else(|| remote_host.to_string());
        let session_key_id = session_key(&session_label, remote_host);
        let first_seen = seen.session_opened_seen_unix.get(&session_key_id).copied();
        let has_active_job_now = !baselined.contains(&project.identity_key())
            || jobs
                .iter()
                .any(|j| !j.terminal && card_belongs_to(j, project));
        status.automatic_polling = keepalive_allows_poll(
            &config.keepalive_policy,
            false,
            has_active_job_now,
            first_seen,
            now,
        )
        .0;
    }
    // Keep the entries of projects not tracked right now: re-adding one must
    // not replay its job history as alerts.
    seen.baselined_projects.extend(baselined);
    let _ = save_seen_state(state_dir, &seen);

    let (worst_attention, mut fleet_freshness, counts) = reduce_fleet(&jobs, &sessions);
    let any_failed = project_statuses.iter().any(|p| p.state.is_failure());
    if any_failed && fleet_freshness != Freshness::AuthRequired {
        // A project that could not be read makes the fleet's picture old even
        // when its cluster has no running job; with nothing read at all,
        // there is no picture.
        fleet_freshness = if polled_projects.is_empty() && jobs.is_empty() {
            Freshness::Offline
        } else {
            fleet_freshness.worst(Freshness::Stale)
        };
    }
    let monitoring_state = reduce_monitoring_state(&project_statuses, &jobs);
    let last_success_unix = project_statuses
        .iter()
        .filter_map(|p| p.last_success_unix)
        .max()
        .or_else(|| previous.as_ref().and_then(|p| p.last_success_unix));
    let mut snapshot = BarSnapshot {
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        generated_at_unix: now,
        poll_interval_seconds: config.poll_interval_seconds,
        worst_attention,
        fleet_freshness,
        pet_state: None,
        counts,
        jobs,
        sessions,
        coalesced_wake_events: usize::from(wake_jump),
        snoozed_until_unix: seen.active_snooze_until(now),
        next_deferred_release_unix: previous
            .as_ref()
            .and_then(|p| p.next_deferred_release_unix)
            .filter(|&ts| ts > now),
        transitions,
        session_transitions,
        // Alerts released after earlier polls; the alert dispatch that
        // follows this poll adds its own (`notify.rs`).
        banner_alerts: retain_banner_alerts(
            &[],
            previous
                .as_ref()
                .map(|p| p.banner_alerts.as_slice())
                .unwrap_or_default(),
            now,
        ),
        monitoring_state: Some(monitoring_state),
        projects: project_statuses,
        last_success_unix,
        demo: false,
        telemetry_stale_after_seconds: Some(TELEMETRY_STALE_AFTER_SECONDS),
    };
    populate_presentation_fields(&mut snapshot, now);
    write_snapshot_atomic(state_dir, &snapshot)?;
    discard_snapshot_set_aside_for_demo(state_dir);
    Ok(PollOutcome {
        snapshot,
        new_transitions,
        new_session_transitions,
    })
}

/// Compares two polled cards for the same job: fresh observations outrank
/// carried-forward ones; among fresh cards the more specific
/// [`ProjectMatchRank`] wins; among carried-forward cards the newer
/// observation wins.
fn compare_card_rank(candidate: &PolledJobCard, kept: &PolledJobCard) -> std::cmp::Ordering {
    match (!candidate.carried_forward, !kept.carried_forward) {
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (true, true) => candidate.match_rank.cmp(&kept.match_rank),
        (false, false) => candidate
            .card
            .observed_at_unix
            .cmp(&kept.card.observed_at_unix),
    }
}

/// Merges polled cards across all projects into one [`JobCardSnapshot`] per job
/// (`profile`, `remote`, job ID; array tasks have IDs of their own), so nothing
/// is counted, compared, or alerted twice.
pub(super) fn deduplicate_job_cards(jobs: Vec<PolledJobCard>) -> Vec<JobCardSnapshot> {
    let mut out: Vec<PolledJobCard> = Vec::with_capacity(jobs.len());
    let mut index_by_key: BTreeMap<String, usize> = BTreeMap::new();
    for entry in jobs {
        let key = entry.card.card_key();
        let Some(&index) = index_by_key.get(&key) else {
            index_by_key.insert(key, out.len());
            out.push(entry);
            continue;
        };
        let kept = &mut out[index];
        match compare_card_rank(&entry, kept) {
            std::cmp::Ordering::Greater => {
                *kept = entry;
            }
            std::cmp::Ordering::Less => {}
            std::cmp::Ordering::Equal => {
                if kept.card.project_key() != entry.card.project_key() {
                    kept.card.target_ambiguous = true;
                } else {
                    kept.card.target_ambiguous |= entry.card.target_ambiguous;
                }
            }
        }
    }
    out.into_iter().map(|entry| entry.card).collect()
}

/// Adds one project's session row, or merges it into the row of another
/// project on the same cluster so every cluster has exactly one row.
pub(super) fn push_session_row(
    sessions: &mut Vec<ClusterSessionSnapshot>,
    row: ClusterSessionSnapshot,
) {
    let Some(existing) = sessions.iter_mut().find(|s| {
        if row.settings_profile.is_none() && s.settings_profile.is_none() {
            s.login_host == row.login_host
        } else {
            s.profile == row.profile && s.login_host == row.login_host
        }
    }) else {
        sessions.push(row);
        return;
    };
    let row_is_worse = row.freshness.worst_rank() > existing.freshness.worst_rank();
    existing.freshness = existing.freshness.worst(row.freshness);
    existing.note = if row_is_worse {
        row.note.or(existing.note.take())
    } else {
        existing.note.take().or(row.note)
    };
    if let Some(deadline) = row.deadline_unix
        && existing.deadline_unix.is_none_or(|d| deadline < d)
    {
        existing.deadline_unix = Some(deadline);
        existing.deadline_basis = row.deadline_basis;
        existing.deadline_is_estimate = row.deadline_is_estimate;
    }
    existing.notify_email_configured |= row.notify_email_configured;
    // The first project's root stays the sign-in directory.
    if existing.project_root.is_none() {
        existing.project_root = row.project_root;
    }
}

/// Re-emits the previous snapshot's jobs of a project that could not be
/// polled, marked with `freshness` (hollow in every renderer).
pub(super) fn carry_forward_jobs(
    previous: Option<&BarSnapshot>,
    project: &TrackedProject,
    freshness: Freshness,
    seen: &SeenState,
    now: u64,
    jobs_out: &mut Vec<PolledJobCard>,
) {
    let Some(previous) = previous else {
        return;
    };
    for job in previous.jobs.iter().filter(|j| card_belongs_to(j, project)) {
        let mut job = job.clone();
        job.freshness = freshness;
        job.seen = job.terminal && seen.is_job_seen(job.key());
        if job.seen {
            job.attention = VisualAttention::None;
        }
        job.snoozed_until_unix = (!job.terminal)
            .then(|| seen.snooze_until(job.key(), now))
            .flatten();
        jobs_out.push(PolledJobCard {
            card: job,
            match_rank: ProjectMatchRank::Unverified,
            carried_forward: true,
        });
    }
}

/// Session row of `project` on `remote_host`.
fn session_row(
    project: &TrackedProject,
    remote_host: &str,
    freshness: Freshness,
    note: Option<String>,
) -> ClusterSessionSnapshot {
    ClusterSessionSnapshot {
        profile: project
            .profile
            .clone()
            .unwrap_or_else(|| remote_host.to_string()),
        settings_profile: project.profile.clone(),
        login_host: remote_host.to_string(),
        freshness,
        deadline_unix: None,
        deadline_basis: None,
        notify_email_configured: project.notify_email_configured,
        note,
        project_root: Some(project.project_root.display().to_string()),
        deadline_is_estimate: false,
        sign_in_detail: None,
    }
}

fn poll_one_project(
    ctx: &PollContext<'_>,
    project: &TrackedProject,
    project_timeout: Duration,
    state: &mut PollRunState,
) -> Result<ProjectPoll> {
    let PollContext {
        config,
        previous,
        baselined,
        state_dir,
        existing_ssh_opts,
        manual_trigger,
        now,
    } = *ctx;
    let PollRunState {
        seen,
        mux_checks,
        jobs: jobs_out,
        sessions: sessions_out,
    } = state;
    if let Some(remote_host) = project.remote.as_deref() {
        // Distinct from `project.alias`: profile-less projects sharing one
        // `login_host` share one session row and one keepalive cap clock.
        let session_label = project
            .profile
            .clone()
            .unwrap_or_else(|| remote_host.to_string());
        let session_key_id = session_key(&session_label, remote_host);
        let mux_timeout = project_timeout.min(SSH_MUX_CHECK_TIMEOUT);
        let remote_status_key = (
            project.project_root.clone(),
            project.profile.clone(),
            remote_host.to_string(),
        );
        let remote_status_live = *mux_checks
            .remote_status
            .entry(remote_status_key)
            .or_insert_with(|| {
                check_ssh_mux_via_remote_status(
                    &config.hpc_compose_bin,
                    &project.project_root,
                    project.profile.as_deref(),
                    remote_host,
                    existing_ssh_opts,
                    state_dir,
                    mux_timeout,
                )
            });
        let mux_live = match remote_status_live {
            Some(live) => live,
            None => *mux_checks
                .local_ssh
                .entry((config.ssh_bin.clone(), remote_host.to_string()))
                .or_insert_with(|| {
                    check_ssh_mux_local_with_timeout(
                        &config.ssh_bin,
                        remote_host,
                        existing_ssh_opts,
                        state_dir,
                        mux_timeout,
                    )
                }),
        };
        if !mux_live {
            // Clear the session start timestamp so signing back in begins a fresh CapHours window.
            seen.session_opened_seen_unix.remove(&session_key_id);
            let note = "Not signed in: no SSH session is open (nothing was sent)".to_string();
            push_session_row(
                sessions_out,
                session_row(
                    project,
                    remote_host,
                    Freshness::AuthRequired,
                    Some(note.clone()),
                ),
            );
            return Ok(ProjectPoll::Skipped {
                freshness: Freshness::AuthRequired,
                state: ProjectPollState::AuthRequired,
                note,
            });
        }

        let first_seen = *seen
            .session_opened_seen_unix
            .entry(session_key_id.clone())
            .or_insert(now);
        let has_active_job = !baselined.contains(&project.identity_key())
            || previous.is_some_and(|prev| {
                prev.jobs
                    .iter()
                    .any(|j| !j.terminal && card_belongs_to(j, project))
            });
        let (allowed, cap_deadline, basis) = keepalive_allows_poll(
            &config.keepalive_policy,
            manual_trigger,
            has_active_job,
            Some(first_seen),
            now,
        );
        if !allowed {
            let note = format!("keepalive policy '{basis}' paused automatic polling");
            push_session_row(
                sessions_out,
                ClusterSessionSnapshot {
                    deadline_unix: cap_deadline,
                    deadline_basis: Some(basis.to_string()),
                    ..session_row(project, remote_host, Freshness::Stale, Some(note.clone()))
                },
            );
            return Ok(ProjectPoll::Skipped {
                freshness: Freshness::Stale,
                state: ProjectPollState::Paused,
                note: format!("{note}; refresh manually to see new jobs"),
            });
        }

        let mut args = vec![
            "jobs".to_string(),
            "list".to_string(),
            "--with-status".to_string(),
            "--mux-only".to_string(),
            format!("--remote={remote_host}"),
            "--format".to_string(),
            "json".to_string(),
        ];
        if let Some(file) = project.configured_compose_file() {
            args.push("-f".to_string());
            args.push(file.to_string());
        }
        if let Some(profile) = project.profile.as_deref() {
            args.push("--profile".to_string());
            args.push(profile.to_string());
        }
        let fail_closed = build_fail_closed_ssh_opts(existing_ssh_opts);
        let val = run_hpc_compose_json_with_timeout(
            &config.hpc_compose_bin,
            &project.project_root,
            &args,
            Some(&fail_closed),
            state_dir,
            project_timeout,
        )?;
        seen.last_mux_activity_unix
            .insert(session_key_id.clone(), now);
        let persist_deadline = now.saturating_add(ASSUMED_CONTROL_PERSIST_SECONDS);
        let (deadline, deadline_is_estimate) = match cap_deadline {
            Some(cap) if cap <= persist_deadline => (cap, false),
            _ => (persist_deadline, true),
        };
        push_session_row(
            sessions_out,
            ClusterSessionSnapshot {
                deadline_unix: Some(deadline),
                deadline_basis: Some(basis.to_string()),
                deadline_is_estimate,
                ..session_row(project, remote_host, Freshness::Live, None)
            },
        );
        parse_jobs_list_polled(&val, project, seen, now, jobs_out)?;
    } else {
        let mut args = vec![
            "jobs".to_string(),
            "list".to_string(),
            "--with-status".to_string(),
            "--format".to_string(),
            "json".to_string(),
        ];
        if let Some(file) = project.configured_compose_file() {
            args.push("-f".to_string());
            args.push(file.to_string());
        }
        if let Some(profile) = project.profile.as_deref() {
            args.push("--profile".to_string());
            args.push(profile.to_string());
        }
        let val = run_hpc_compose_json_with_timeout(
            &config.hpc_compose_bin,
            &project.project_root,
            &args,
            None,
            state_dir,
            project_timeout,
        )?;
        parse_jobs_list_polled(&val, project, seen, now, jobs_out)?;
    }
    Ok(ProjectPoll::Polled)
}
