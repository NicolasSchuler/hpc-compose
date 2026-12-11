//! Orthogonal two-axis job health (`AttentionSummary`) and observer transport
//! (`FreshnessSummary`) contracts.
//!
//! **Invariants:**
//! - `AttentionSummary` reflects only observed job/service/telemetry facts.
//!   Transport staleness, expired 2FA (`auth_required`), or offline state never
//!   upgrades attention to `action_required`/`failed` and never hides a known
//!   failure.
//! - Terminal jobs (and `--archive-root` replays) never transition to `stale`.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::time_util::format_duration_human;

/// Threshold (seconds) after which a non-terminal live job's `state.json`
/// `updated_at_unix` is considered stale when no recent scheduler heartbeat
/// refreshes it.
pub const LIVE_STATE_STALE_AFTER_SECONDS: u64 = 180;

/// Job-fact attention level (orthogonal to observer transport freshness).
#[derive(
    Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum AttentionLevel {
    /// Active job with all configured services healthy/ready and no warnings.
    Ok,
    /// Active job progressing normally (queued, bootstrapping, or starting).
    Running,
    /// Terminal job that finished cleanly.
    Completed,
    /// Active or terminal job with non-fatal degradation (watchdog warning,
    /// partial telemetry coverage, restart backoff, or held queue reason).
    Degraded,
    /// Live job requiring operator intervention (imminent walltime, active
    /// failing service, or blocked scheduler action).
    ActionRequired,
    /// Terminal job that failed, timed out, was OOM-killed, or failed assertions.
    Failed,
}

impl AttentionLevel {
    /// Canonical wire string for this attention level.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Degraded => "degraded",
            Self::ActionRequired => "action_required",
            Self::Failed => "failed",
        }
    }
}

/// Chronological first-failure summary derived from supervisor runtime state.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct AttentionFirstFailure {
    /// Name of the service that recorded the first failure.
    pub service: String,
    /// Unix timestamp (seconds) when the first failure occurred, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at_unix: Option<u64>,
    /// Exit code of the first failing service, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// Node where the first failure occurred, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// Rank where the first failure occurred, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<String>,
}

/// One typed, priority-sorted reason contributing to [`AttentionSummary`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct AttentionReason {
    /// Machine-readable reason identifier (e.g. `service_failed`,
    /// `walltime_imminent`, `watchdog_warning`, `coverage_degraded`).
    pub kind: String,
    /// Short human-readable summary of the condition.
    pub summary: String,
    /// Supporting structured evidence (exit code, node count, percentages, etc.).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<String>,
    /// Deadline Unix timestamp by which an operator action is still useful
    /// (e.g. estimated walltime expiry).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actionable_until_unix: Option<u64>,
    /// Suggested follow-up CLI command (never carrying `--yes`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_command: Option<String>,
    /// Policy tier of `next_command` (e.g. `automatic-read-only`,
    /// `explicit-runtime-or-external-mutation`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_tier: Option<String>,
}

/// Deterministic job-fact attention summary attached to status and list outputs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct AttentionSummary {
    /// Overall job attention level.
    pub level: AttentionLevel,
    /// Single-line deterministic headline summarizing job state.
    pub headline: String,
    /// Priority-sorted list of active warnings, degradations, or failures.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<AttentionReason>,
    /// Chronological first failing service when a failure occurred.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure: Option<AttentionFirstFailure>,
}

impl Default for AttentionSummary {
    fn default() -> Self {
        Self {
            level: AttentionLevel::Running,
            headline: String::new(),
            reasons: Vec::new(),
            first_failure: None,
        }
    }
}

/// Observer transport freshness state (orthogonal to [`AttentionLevel`]).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FreshnessLevel {
    /// Observation is current (or the job is terminal / replayed from archive).
    Live,
    /// Live job state has not been updated within the expected freshness window.
    Stale,
    /// Remote SSH ControlMaster session is absent or expired; 2FA/OTP login needed.
    AuthRequired,
    /// Local host is offline or remote login node is unreachable over the network.
    Offline,
}

impl FreshnessLevel {
    /// Canonical wire string for this freshness level.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Stale => "stale",
            Self::AuthRequired => "auth_required",
            Self::Offline => "offline",
        }
    }
}

/// Monotonic supervisor event cursor `(attempt, seq)` for incremental `events --since`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct EventCursor {
    /// Attempt index (`SLURM_RESTART_COUNT`, `0` for single-attempt runs).
    pub attempt: u32,
    /// Highest observed monotonic event sequence number within `attempt`.
    pub seq: u64,
}

/// Observer transport freshness metadata attached to status and list outputs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct FreshnessSummary {
    /// Transport/observation freshness state.
    pub state: FreshnessLevel,
    /// Unix timestamp (seconds) when this snapshot was observed.
    pub observed_at_unix: u64,
    /// Age in seconds of the underlying `state.json` `updated_at_unix`, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_age_seconds: Option<u64>,
    /// Highest observed event cursor in `events.jsonl`, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<EventCursor>,
}

impl Default for FreshnessSummary {
    fn default() -> Self {
        Self {
            state: FreshnessLevel::Live,
            observed_at_unix: 0,
            state_age_seconds: None,
            cursor: None,
        }
    }
}

/// Minimal per-service view required to derive [`AttentionSummary`].
#[derive(Debug, Clone)]
pub(crate) struct AttentionServiceInput<'a> {
    pub(crate) name: &'a str,
    pub(crate) status: &'a str,
    pub(crate) readiness_configured: bool,
    pub(crate) last_exit_code: Option<i32>,
    pub(crate) assertion_failed: bool,
    pub(crate) first_failure_at: Option<u64>,
    pub(crate) first_failure_exit_code: Option<i32>,
    pub(crate) first_failure_node: Option<&'a str>,
    pub(crate) first_failure_rank: Option<&'a str>,
    pub(crate) backoff_until_unix: Option<u64>,
}

/// Minimal collector-coverage view required to derive [`AttentionSummary`].
#[derive(Debug, Clone)]
pub(crate) struct AttentionCoverageInput<'a> {
    pub(crate) collector: &'a str,
    /// Coverage was incomplete at some point during the run.
    pub(crate) degraded: bool,
    /// Coverage is still incomplete in the most recent ticks.
    pub(crate) currently_degraded: bool,
    pub(crate) expected_nodes: usize,
    pub(crate) observed_nodes: usize,
    pub(crate) coverage_ratio: f64,
}

/// Minimal watchdog view required to derive [`AttentionSummary`].
#[derive(Debug, Clone)]
pub(crate) struct AttentionWatchdogInput<'a> {
    pub(crate) status: &'a str,
    pub(crate) reason: Option<&'a str>,
}

/// Full read-only inputs for deterministic [`derive_attention_and_freshness`].
#[derive(Debug, Clone)]
pub(crate) struct AttentionInput<'a> {
    pub(crate) job_id: &'a str,
    pub(crate) scheduler_state: &'a str,
    pub(crate) scheduler_terminal: bool,
    pub(crate) scheduler_failed: bool,
    pub(crate) queue_reason: Option<&'a str>,
    pub(crate) requested_walltime_seconds: Option<u64>,
    pub(crate) job_started_at: Option<u64>,
    pub(crate) state_updated_at_unix: Option<u64>,
    pub(crate) archive_mode: bool,
    pub(crate) observed_at_unix: u64,
    pub(crate) cursor: Option<EventCursor>,
    pub(crate) services: Vec<AttentionServiceInput<'a>>,
    pub(crate) coverage: Vec<AttentionCoverageInput<'a>>,
    pub(crate) watchdog: Option<AttentionWatchdogInput<'a>>,
    pub(crate) phase_overruns: Vec<(String, String, u64, Option<u64>)>,
    pub(crate) phase_too_short: Vec<(String, u64, u64)>,
}

/// Matches `JobState::parse(raw) == JobState::Running` without importing
/// `super::scheduler` (which depends on `runtime_state -> record -> attention`).
fn scheduler_state_is_running(raw: &str) -> bool {
    raw.split_whitespace()
        .next()
        .unwrap_or(raw)
        .trim_end_matches('+')
        .eq_ignore_ascii_case("RUNNING")
}

/// Deterministic severity priority used to select the attention headline from
/// the highest-priority reason driving `AttentionLevel`.
fn reason_priority(kind: &str) -> u8 {
    match kind {
        "service_failed" => 0,
        "assertion_failed" => 1,
        "scheduler_failed" => 2,
        "walltime_imminent" => 3,
        "watchdog_warning" => 10,
        "coverage_degraded" => 11,
        "service_restarting" => 12,
        "queue_blocked" => 13,
        "phase_overrun" => 14,
        "phase_too_short" => 15,
        _ => 20,
    }
}

/// Deterministically derives orthogonal [`AttentionSummary`] and
/// [`FreshnessSummary`] from observed job/service/telemetry facts.
#[must_use]
pub(crate) fn derive_attention_and_freshness(
    input: &AttentionInput<'_>,
) -> (AttentionSummary, FreshnessSummary) {
    let mut reasons: Vec<AttentionReason> = Vec::new();

    // 1. Chronological first failure across services with recorded
    //    service-level failure evidence (so prelaunch cancellation or
    //    scheduler-only projection never fabricates an alphabetically first
    //    failing service).
    let first_failure = input
        .services
        .iter()
        .filter(|svc| {
            svc.first_failure_exit_code.is_some()
                || svc.first_failure_at.is_some()
                || (svc.status == "failed" && svc.last_exit_code.is_some_and(|code| code != 0))
        })
        .min_by_key(|svc| (svc.first_failure_at.unwrap_or(u64::MAX), svc.name))
        .map(|svc| AttentionFirstFailure {
            service: svc.name.to_string(),
            at_unix: svc.first_failure_at,
            exit_code: svc.first_failure_exit_code.or(svc.last_exit_code),
            node: svc.first_failure_node.map(str::to_string),
            rank: svc.first_failure_rank.map(str::to_string),
        });

    let mut has_failed_service = false;
    let mut has_assertion_failure = false;
    let mut has_restarting_service = false;
    for svc in &input.services {
        if svc.status == "failed" {
            has_failed_service = true;
            let evidence = svc
                .last_exit_code
                .map(|code| format!("exit_code={code}"))
                .or_else(|| {
                    svc.first_failure_exit_code
                        .map(|code| format!("exit_code={code}"))
                });
            reasons.push(AttentionReason {
                kind: "service_failed".to_string(),
                summary: format!("service '{}' failed", svc.name),
                evidence,
                actionable_until_unix: None,
                next_command: Some(format!("hpc-compose debug --job-id {}", input.job_id)),
                authorization_tier: Some("automatic-read-only".to_string()),
            });
        }
        if svc.assertion_failed {
            has_assertion_failure = true;
            reasons.push(AttentionReason {
                kind: "assertion_failed".to_string(),
                summary: format!("service '{}' failed post-run assertions", svc.name),
                evidence: None,
                actionable_until_unix: None,
                next_command: Some(format!("hpc-compose debug --job-id {}", input.job_id)),
                authorization_tier: Some("automatic-read-only".to_string()),
            });
        }
        if svc.status == "restarting" {
            has_restarting_service = true;
            reasons.push(AttentionReason {
                kind: "service_restarting".to_string(),
                summary: format!("service '{}' is in restart backoff", svc.name),
                evidence: svc
                    .backoff_until_unix
                    .map(|ts| format!("backoff_until_unix={ts}")),
                actionable_until_unix: svc.backoff_until_unix,
                next_command: Some(format!(
                    "hpc-compose logs --job-id {} --service {}",
                    input.job_id, svc.name
                )),
                authorization_tier: Some("automatic-read-only".to_string()),
            });
        }
    }

    if input.scheduler_failed {
        reasons.push(AttentionReason {
            kind: "scheduler_failed".to_string(),
            summary: format!(
                "scheduler reported terminal state {}",
                input.scheduler_state
            ),
            evidence: Some(format!("state={}", input.scheduler_state)),
            actionable_until_unix: None,
            next_command: Some(format!("hpc-compose debug --job-id {}", input.job_id)),
            authorization_tier: Some("automatic-read-only".to_string()),
        });
    }

    // Walltime >= 90% elapsed strictly on an actively RUNNING live job.
    let mut walltime_imminent = false;
    if scheduler_state_is_running(input.scheduler_state)
        && !input.scheduler_terminal
        && !input.archive_mode
        && let (Some(limit_s), Some(started_at)) =
            (input.requested_walltime_seconds, input.job_started_at)
        && limit_s > 0
    {
        let elapsed = input.observed_at_unix.saturating_sub(started_at);
        let pct = (elapsed as f64 / limit_s as f64) * 100.0;
        if pct >= 90.0 {
            walltime_imminent = true;
            let deadline = started_at.saturating_add(limit_s);
            let remaining = deadline.saturating_sub(input.observed_at_unix);
            // A job can outlive its limit (a scheduler grace period); then
            // nothing remains, and the line says since when.
            let summary = if elapsed < limit_s {
                // Never 100% while time remains: the last half percent
                // would round up to it.
                format!(
                    "walltime {:.0}% elapsed ({} remaining)",
                    pct.round().min(99.0),
                    format_duration_human(remaining)
                )
            } else {
                let limit = format_duration_human(limit_s);
                match elapsed - limit_s {
                    0 => format!("walltime limit of {limit} reached"),
                    overrun => format!(
                        "walltime limit of {limit} reached {} ago",
                        format_duration_human(overrun)
                    ),
                }
            };
            reasons.push(AttentionReason {
                kind: "walltime_imminent".to_string(),
                summary,
                evidence: Some(format!("elapsed_s={elapsed},limit_s={limit_s}")),
                actionable_until_unix: Some(deadline),
                next_command: Some(format!(
                    "hpc-compose cancel --graceful --job-id {}",
                    input.job_id
                )),
                authorization_tier: Some("explicit-runtime-or-external-mutation".to_string()),
            });
        }
    }

    // Watchdog warning (read-side).
    let mut has_watchdog_warning = false;
    if let Some(wd) = &input.watchdog
        && matches!(wd.status, "warning" | "triggered")
    {
        has_watchdog_warning = true;
        reasons.push(AttentionReason {
            kind: "watchdog_warning".to_string(),
            summary: wd
                .reason
                .map(str::to_string)
                .unwrap_or_else(|| format!("watchdog status: {}", wd.status)),
            evidence: Some(format!("watchdog_status={}", wd.status)),
            actionable_until_unix: None,
            next_command: Some(format!("hpc-compose stats --job-id {}", input.job_id)),
            authorization_tier: Some("automatic-read-only".to_string()),
        });
    }

    // Telemetry collector coverage: only a live job whose latest ticks are
    // still incomplete is degraded. A gap that has since recovered, or any gap
    // of a finished job, is informational and never drives level or headline.
    let mut has_degraded_coverage = false;
    let mut informational_reasons: Vec<AttentionReason> = Vec::new();
    for cov in &input.coverage {
        let degraded_now = !input.scheduler_terminal && cov.currently_degraded;
        if !degraded_now && !cov.degraded {
            continue;
        }
        let (kind, summary) = if degraded_now {
            (
                "coverage_degraded",
                format!(
                    "{} telemetry degraded ({}/{} nodes reporting)",
                    cov.collector, cov.observed_nodes, cov.expected_nodes
                ),
            )
        } else {
            (
                "coverage_interrupted_earlier",
                format!(
                    "{} telemetry was interrupted earlier ({}/{} nodes reporting)",
                    cov.collector, cov.observed_nodes, cov.expected_nodes
                ),
            )
        };
        let reason = AttentionReason {
            kind: kind.to_string(),
            summary,
            evidence: Some(format!(
                "collector={},observed_nodes={},expected_nodes={},coverage_ratio={:.3}",
                cov.collector, cov.observed_nodes, cov.expected_nodes, cov.coverage_ratio
            )),
            actionable_until_unix: None,
            next_command: Some(format!("hpc-compose stats --job-id {}", input.job_id)),
            authorization_tier: Some("automatic-read-only".to_string()),
        };
        if degraded_now {
            has_degraded_coverage = true;
            reasons.push(reason);
        } else {
            informational_reasons.push(reason);
        }
    }

    // Queue hold / blocked pending reason.
    let mut queue_blocked = false;
    if !input.scheduler_terminal
        && input.scheduler_state.eq_ignore_ascii_case("PENDING")
        && let Some(reason) = input.queue_reason
    {
        let upper = reason.to_ascii_uppercase();
        if upper.contains("HELD")
            || upper.contains("DEPENDENCYNEVER")
            || upper.contains("BADCONSTRAINTS")
            || upper.contains("QOSMAX")
            || upper.contains("ASSOCGRP")
        {
            queue_blocked = true;
            reasons.push(AttentionReason {
                kind: "queue_blocked".to_string(),
                summary: format!("job pending in queue ({reason})"),
                evidence: Some(format!("reason={reason}")),
                actionable_until_unix: None,
                next_command: Some(format!("hpc-compose status --job-id {}", input.job_id)),
                authorization_tier: Some("automatic-read-only".to_string()),
            });
        }
    }

    // Declared phase overrun / too-short warnings.
    let mut has_phase_warning = false;
    for (phase_name, track, elapsed_s, warn_after_s) in &input.phase_overruns {
        has_phase_warning = true;
        let track_prefix = if track == "main" {
            String::new()
        } else {
            format!("[{track}] ")
        };
        let elapsed = format_duration_human(*elapsed_s);
        let summary = match warn_after_s {
            Some(threshold) => format!(
                "{track_prefix}phase '{phase_name}' over its {} warning threshold ({elapsed})",
                format_duration_human(*threshold)
            ),
            None => {
                format!("{track_prefix}phase '{phase_name}' ran longer than expected ({elapsed})")
            }
        };
        reasons.push(AttentionReason {
            kind: "phase_overrun".to_string(),
            summary,
            evidence: Some(format!(
                "phase={phase_name},track={track},elapsed_s={elapsed_s},warn_after_s={}",
                warn_after_s.map_or_else(|| "none".to_string(), |w| w.to_string())
            )),
            actionable_until_unix: None,
            next_command: Some(format!(
                "hpc-compose events --job-id {} --kind phase.",
                input.job_id
            )),
            authorization_tier: Some("automatic-read-only".to_string()),
        });
    }
    for (phase_name, elapsed_s, min_s) in &input.phase_too_short {
        has_phase_warning = true;
        reasons.push(AttentionReason {
            kind: "phase_too_short".to_string(),
            summary: format!(
                "phase '{phase_name}' exited after {} (minimum {})",
                format_duration_human(*elapsed_s),
                format_duration_human(*min_s)
            ),
            evidence: Some(format!(
                "phase={phase_name},elapsed_s={elapsed_s},min_s={min_s}"
            )),
            actionable_until_unix: None,
            next_command: Some(format!(
                "hpc-compose events --job-id {} --kind phase.",
                input.job_id
            )),
            authorization_tier: Some("automatic-read-only".to_string()),
        });
    }

    let level = if input.scheduler_terminal
        && (input.scheduler_failed || has_failed_service || has_assertion_failure)
    {
        AttentionLevel::Failed
    } else if !input.scheduler_terminal
        && (has_failed_service || has_assertion_failure || walltime_imminent)
    {
        AttentionLevel::ActionRequired
    } else if has_watchdog_warning
        || has_degraded_coverage
        || has_restarting_service
        || queue_blocked
        || has_phase_warning
    {
        AttentionLevel::Degraded
    } else if input.scheduler_terminal {
        AttentionLevel::Completed
    } else if !input.services.is_empty()
        && input.services.iter().all(|svc| {
            svc.status == "ready"
                || (svc.status == "running" && !svc.readiness_configured)
                || svc.status == "exited"
                || svc.status == "stopped"
        })
        && input
            .services
            .iter()
            .any(|svc| matches!(svc.status, "ready" | "running"))
    {
        AttentionLevel::Ok
    } else {
        AttentionLevel::Running
    };

    reasons.sort_by_key(|r| reason_priority(r.kind.as_str()));
    let headline = if let Some(first_reason) = reasons.first() {
        first_reason.summary.clone()
    } else {
        match level {
            AttentionLevel::Ok => format!(
                "{} ({} service{} active)",
                input.scheduler_state,
                input.services.len(),
                if input.services.len() == 1 { "" } else { "s" }
            ),
            AttentionLevel::Running => {
                if input.scheduler_state.eq_ignore_ascii_case("PENDING") {
                    if let Some(reason) = input.queue_reason {
                        format!("PENDING ({reason})")
                    } else {
                        "PENDING in scheduler queue".to_string()
                    }
                } else {
                    format!("{} (starting services)", input.scheduler_state)
                }
            }
            AttentionLevel::Completed => format!("{} cleanly", input.scheduler_state),
            AttentionLevel::Degraded => "degraded".to_string(),
            AttentionLevel::ActionRequired => "action required".to_string(),
            AttentionLevel::Failed => format!("failed ({})", input.scheduler_state),
        }
    };
    reasons.extend(informational_reasons);

    let state_age_seconds = input
        .state_updated_at_unix
        .map(|updated| input.observed_at_unix.saturating_sub(updated));

    // Invariant: terminal jobs and archive replays never report `stale`.
    let freshness_state = if input.archive_mode || input.scheduler_terminal {
        FreshnessLevel::Live
    } else if state_age_seconds.is_some_and(|age| age > LIVE_STATE_STALE_AFTER_SECONDS) {
        FreshnessLevel::Stale
    } else {
        FreshnessLevel::Live
    };

    let attention = AttentionSummary {
        level,
        headline,
        reasons,
        first_failure,
    };
    let freshness = FreshnessSummary {
        state: freshness_state,
        observed_at_unix: input.observed_at_unix,
        state_age_seconds,
        cursor: input.cursor,
    };
    (attention, freshness)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_input<'a>() -> AttentionInput<'a> {
        AttentionInput {
            job_id: "12345",
            scheduler_state: "RUNNING",
            scheduler_terminal: false,
            scheduler_failed: false,
            queue_reason: None,
            requested_walltime_seconds: Some(3600),
            job_started_at: Some(1_700_000_000),
            state_updated_at_unix: Some(1_700_000_100),
            archive_mode: false,
            observed_at_unix: 1_700_000_120,
            cursor: Some(EventCursor { attempt: 0, seq: 5 }),
            services: vec![AttentionServiceInput {
                name: "server",
                status: "ready",
                readiness_configured: true,
                last_exit_code: None,
                assertion_failed: false,
                first_failure_at: None,
                first_failure_exit_code: None,
                first_failure_node: None,
                first_failure_rank: None,
                backoff_until_unix: None,
            }],
            coverage: Vec::new(),
            watchdog: None,
            phase_overruns: Vec::new(),
            phase_too_short: Vec::new(),
        }
    }

    #[test]
    fn healthy_live_job_is_ok_and_live() {
        let (attention, freshness) = derive_attention_and_freshness(&base_input());
        assert_eq!(attention.level, AttentionLevel::Ok);
        assert!(attention.reasons.is_empty());
        assert_eq!(freshness.state, FreshnessLevel::Live);
        assert_eq!(freshness.state_age_seconds, Some(20));
        assert_eq!(freshness.cursor, Some(EventCursor { attempt: 0, seq: 5 }));
    }

    #[test]
    fn stale_live_state_never_upgrades_attention_to_failed_or_action_required() {
        let mut input = base_input();
        input.observed_at_unix = 1_700_001_000;
        let (attention, freshness) = derive_attention_and_freshness(&input);
        assert_eq!(freshness.state, FreshnessLevel::Stale);
        assert_eq!(attention.level, AttentionLevel::Ok);
    }

    #[test]
    fn terminal_jobs_never_go_stale() {
        let mut input = base_input();
        input.scheduler_state = "COMPLETED";
        input.scheduler_terminal = true;
        input.observed_at_unix = 1_700_099_999;
        let (attention, freshness) = derive_attention_and_freshness(&input);
        assert_eq!(attention.level, AttentionLevel::Completed);
        assert_eq!(freshness.state, FreshnessLevel::Live);
    }

    #[test]
    fn walltime_over_90_percent_triggers_action_required_with_deadline() {
        let mut input = base_input();
        input.observed_at_unix = 1_700_003_300; // 3300/3600 = 91.6%
        input.state_updated_at_unix = Some(1_700_003_290);
        let (attention, freshness) = derive_attention_and_freshness(&input);
        assert_eq!(attention.level, AttentionLevel::ActionRequired);
        assert_eq!(freshness.state, FreshnessLevel::Live);
        assert!(attention.reasons.iter().any(
            |r| r.kind == "walltime_imminent" && r.actionable_until_unix == Some(1_700_003_600)
        ));
        let walltime = attention
            .reasons
            .iter()
            .find(|r| r.kind == "walltime_imminent")
            .expect("walltime reason");
        assert_eq!(walltime.summary, "walltime 92% elapsed (5m remaining)");
        assert_eq!(
            walltime.evidence.as_deref(),
            Some("elapsed_s=3300,limit_s=3600")
        );
        assert_eq!(attention.headline, walltime.summary);
    }

    /// Walltime reason of a running job with a two-hour limit, observed
    /// `elapsed` seconds after it started.
    fn walltime_reason_after(elapsed: u64) -> (AttentionSummary, AttentionReason) {
        let mut input = base_input();
        input.requested_walltime_seconds = Some(7_200);
        input.observed_at_unix = 1_700_000_000 + elapsed;
        input.state_updated_at_unix = Some(input.observed_at_unix - 10);
        let (attention, _) = derive_attention_and_freshness(&input);
        let walltime = attention
            .reasons
            .iter()
            .find(|r| r.kind == "walltime_imminent")
            .expect("walltime reason")
            .clone();
        (attention, walltime)
    }

    #[test]
    fn walltime_just_below_the_limit_states_the_share_and_what_remains() {
        let (attention, walltime) = walltime_reason_after(7_128); // 99.0%
        assert_eq!(walltime.summary, "walltime 99% elapsed (1m 12s remaining)");
        assert_eq!(
            walltime.evidence.as_deref(),
            Some("elapsed_s=7128,limit_s=7200")
        );
        assert_eq!(walltime.actionable_until_unix, Some(1_700_007_200));
        assert_eq!(attention.level, AttentionLevel::ActionRequired);

        // Five seconds before the limit is 99.93%: it must not read 100%
        // while time remains.
        let (_, walltime) = walltime_reason_after(7_195);
        assert_eq!(walltime.summary, "walltime 99% elapsed (5s remaining)");
    }

    #[test]
    fn walltime_exactly_at_the_limit_says_the_limit_is_reached() {
        let (attention, walltime) = walltime_reason_after(7_200);
        assert_eq!(walltime.summary, "walltime limit of 2h reached");
        assert_eq!(
            walltime.evidence.as_deref(),
            Some("elapsed_s=7200,limit_s=7200")
        );
        assert_eq!(walltime.actionable_until_unix, Some(1_700_007_200));
        assert_eq!(attention.level, AttentionLevel::ActionRequired);
        assert_eq!(attention.headline, walltime.summary);
    }

    #[test]
    fn walltime_past_the_limit_says_how_long_ago_it_was_reached() {
        // A job in a scheduler grace period keeps running past its limit.
        for (elapsed, expected) in [
            (7_201, "walltime limit of 2h reached 1s ago"),
            (7_265, "walltime limit of 2h reached 1m 05s ago"),
            (7_320, "walltime limit of 2h reached 2m ago"),
            (11_100, "walltime limit of 2h reached 1h 05m ago"),
        ] {
            let (attention, walltime) = walltime_reason_after(elapsed);
            assert_eq!(walltime.summary, expected, "elapsed {elapsed}s");
            assert!(
                !walltime.summary.contains('%') && !walltime.summary.contains("remaining"),
                "{}",
                walltime.summary
            );
            // Kind, evidence, deadline and level are those of the limit
            // being close.
            assert_eq!(
                walltime.evidence.as_deref(),
                Some(format!("elapsed_s={elapsed},limit_s=7200").as_str())
            );
            assert_eq!(walltime.actionable_until_unix, Some(1_700_007_200));
            assert_eq!(attention.level, AttentionLevel::ActionRequired);
            assert_eq!(attention.headline, walltime.summary);
        }

        // The limit itself reads through the same formatter.
        let mut input = base_input();
        input.requested_walltime_seconds = Some(5_400);
        input.observed_at_unix = 1_700_000_000 + 5_400 + 45;
        input.state_updated_at_unix = Some(input.observed_at_unix - 10);
        let (attention, _) = derive_attention_and_freshness(&input);
        assert_eq!(
            attention.headline,
            "walltime limit of 1h 30m reached 45s ago"
        );
    }

    #[test]
    fn phase_warnings_use_readable_durations_and_keep_raw_evidence() {
        let mut input = base_input();
        input.phase_overruns = vec![
            ("train".into(), "main".into(), 5_916, Some(3_600)),
            ("warmup".into(), "loader".into(), 372, None),
        ];
        input.phase_too_short = vec![("eval".into(), 45, 120)];
        let (attention, _) = derive_attention_and_freshness(&input);
        let rendered = attention
            .reasons
            .iter()
            .map(|r| {
                (
                    r.summary.as_str(),
                    r.evidence.as_deref().unwrap_or_default(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            rendered,
            vec![
                (
                    "phase 'train' over its 1h warning threshold (1h 38m)",
                    "phase=train,track=main,elapsed_s=5916,warn_after_s=3600"
                ),
                (
                    "[loader] phase 'warmup' ran longer than expected (6m 12s)",
                    "phase=warmup,track=loader,elapsed_s=372,warn_after_s=none"
                ),
                (
                    "phase 'eval' exited after 45s (minimum 2m)",
                    "phase=eval,elapsed_s=45,min_s=120"
                ),
            ]
        );
    }

    fn gpu_coverage(
        degraded: bool,
        currently_degraded: bool,
        observed_nodes: usize,
    ) -> AttentionCoverageInput<'static> {
        AttentionCoverageInput {
            collector: "gpu",
            degraded,
            currently_degraded,
            expected_nodes: 2,
            observed_nodes,
            coverage_ratio: observed_nodes as f64 / 2.0,
        }
    }

    #[test]
    fn finished_job_with_a_past_coverage_gap_completes_cleanly() {
        for currently_degraded in [false, true] {
            let mut input = base_input();
            input.scheduler_state = "COMPLETED";
            input.scheduler_terminal = true;
            input
                .coverage
                .push(gpu_coverage(true, currently_degraded, 2));
            let (attention, _) = derive_attention_and_freshness(&input);
            assert_eq!(attention.level, AttentionLevel::Completed);
            assert_eq!(attention.headline, "COMPLETED cleanly");
            assert_eq!(attention.reasons.len(), 1);
            assert_eq!(attention.reasons[0].kind, "coverage_interrupted_earlier");
            assert_eq!(
                attention.reasons[0].summary,
                "gpu telemetry was interrupted earlier (2/2 nodes reporting)"
            );
        }
    }

    #[test]
    fn running_job_with_recovered_coverage_stays_ok_with_an_informational_reason() {
        let mut input = base_input();
        input.coverage.push(gpu_coverage(true, false, 2));
        let (attention, _) = derive_attention_and_freshness(&input);
        assert_eq!(attention.level, AttentionLevel::Ok);
        assert_eq!(attention.headline, "RUNNING (1 service active)");
        assert_eq!(attention.reasons.len(), 1);
        let reason = &attention.reasons[0];
        assert_eq!(reason.kind, "coverage_interrupted_earlier");
        assert_eq!(
            reason.evidence.as_deref(),
            Some("collector=gpu,observed_nodes=2,expected_nodes=2,coverage_ratio=1.000")
        );
        assert_eq!(
            reason.next_command.as_deref(),
            Some("hpc-compose stats --job-id 12345")
        );
        assert_eq!(
            reason.authorization_tier.as_deref(),
            Some("automatic-read-only")
        );

        let mut starting = base_input();
        starting.services[0].status = "starting";
        starting.coverage.push(gpu_coverage(true, false, 2));
        let (attention, _) = derive_attention_and_freshness(&starting);
        assert_eq!(attention.level, AttentionLevel::Running);
        assert_eq!(attention.headline, "RUNNING (starting services)");
    }

    #[test]
    fn running_job_with_incomplete_latest_coverage_is_degraded() {
        let mut input = base_input();
        input.coverage.push(gpu_coverage(true, true, 1));
        let (attention, _) = derive_attention_and_freshness(&input);
        assert_eq!(attention.level, AttentionLevel::Degraded);
        assert_eq!(
            attention.headline,
            "gpu telemetry degraded (1/2 nodes reporting)"
        );
        assert_eq!(attention.reasons.len(), 1);
        assert_eq!(attention.reasons[0].kind, "coverage_degraded");
        assert_eq!(
            attention.reasons[0].evidence.as_deref(),
            Some("collector=gpu,observed_nodes=1,expected_nodes=2,coverage_ratio=0.500")
        );
    }

    #[test]
    fn informational_coverage_reason_is_listed_last_and_never_the_headline() {
        let mut input = base_input();
        input.coverage.push(gpu_coverage(true, false, 2));
        input.watchdog = Some(AttentionWatchdogInput {
            status: "warning",
            reason: Some("GPU utilization below threshold"),
        });
        let (attention, _) = derive_attention_and_freshness(&input);
        assert_eq!(attention.level, AttentionLevel::Degraded);
        assert_eq!(attention.headline, "GPU utilization below threshold");
        let kinds = attention
            .reasons
            .iter()
            .map(|r| r.kind.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            kinds,
            vec!["watchdog_warning", "coverage_interrupted_earlier"]
        );
    }

    #[test]
    fn degraded_coverage_and_watchdog_set_degraded_without_failed() {
        let mut input = base_input();
        input.coverage.push(AttentionCoverageInput {
            collector: "gpu",
            degraded: true,
            currently_degraded: true,
            expected_nodes: 2,
            observed_nodes: 1,
            coverage_ratio: 0.5,
        });
        input.watchdog = Some(AttentionWatchdogInput {
            status: "warning",
            reason: Some("GPU utilization below threshold"),
        });
        let (attention, _) = derive_attention_and_freshness(&input);
        assert_eq!(attention.level, AttentionLevel::Degraded);
        assert_eq!(attention.reasons.len(), 2);
    }

    #[test]
    fn terminal_failure_records_chronological_first_failure() {
        let mut input = base_input();
        input.scheduler_state = "FAILED";
        input.scheduler_terminal = true;
        input.scheduler_failed = true;
        input.services = vec![
            AttentionServiceInput {
                name: "client",
                status: "failed",
                readiness_configured: false,
                last_exit_code: Some(137),
                assertion_failed: false,
                first_failure_at: Some(1_700_000_200),
                first_failure_exit_code: Some(137),
                first_failure_node: Some("node02"),
                first_failure_rank: None,
                backoff_until_unix: None,
            },
            AttentionServiceInput {
                name: "server",
                status: "failed",
                readiness_configured: true,
                last_exit_code: Some(1),
                assertion_failed: false,
                first_failure_at: Some(1_700_000_150),
                first_failure_exit_code: Some(1),
                first_failure_node: Some("node01"),
                first_failure_rank: Some("0"),
                backoff_until_unix: None,
            },
        ];
        let (attention, freshness) = derive_attention_and_freshness(&input);
        assert_eq!(attention.level, AttentionLevel::Failed);
        assert_eq!(freshness.state, FreshnessLevel::Live);
        let ff = attention.first_failure.expect("first failure");
        assert_eq!(ff.service, "server");
        assert_eq!(ff.exit_code, Some(1));
        assert_eq!(ff.node.as_deref(), Some("node01"));
    }

    #[test]
    fn walltime_imminent_requires_running_state_and_priority_headline_beats_restarting() {
        use crate::job::scheduler::JobState;

        for raw in [
            "RUNNING",
            "running",
            "RUNNING+",
            "COMPLETING",
            "PENDING",
            "CONFIGURING",
            "FAILED",
            "WAITING_FOR_SCHEDULER",
        ] {
            assert_eq!(
                scheduler_state_is_running(raw),
                JobState::parse(raw) == JobState::Running,
                "parity mismatch for {raw}"
            );
        }

        // Non-RUNNING states (COMPLETING, PENDING, WAITING_FOR_SCHEDULER) must NOT trigger walltime_imminent.
        for state in [
            "COMPLETING",
            "PENDING",
            "CONFIGURING",
            "WAITING_FOR_SCHEDULER",
        ] {
            let mut input = base_input();
            input.scheduler_state = state;
            input.scheduler_terminal = false;
            input.observed_at_unix = 1_700_003_500; // >97% elapsed
            let (attention, _) = derive_attention_and_freshness(&input);
            assert!(
                !attention
                    .reasons
                    .iter()
                    .any(|r| r.kind == "walltime_imminent"),
                "{state} must not emit walltime_imminent"
            );
            assert_ne!(attention.level, AttentionLevel::ActionRequired);
        }

        // Prelaunch cancellation/failure projecting status="failed" with no recorded service failure
        // evidence must NOT fabricate an alphabetically first failing service.
        let mut prelaunch = base_input();
        prelaunch.scheduler_state = "CANCELLED";
        prelaunch.scheduler_terminal = true;
        prelaunch.scheduler_failed = true;
        prelaunch.services = vec![
            AttentionServiceInput {
                name: "alpha",
                status: "failed",
                readiness_configured: false,
                last_exit_code: None,
                assertion_failed: false,
                first_failure_at: None,
                first_failure_exit_code: None,
                first_failure_node: None,
                first_failure_rank: None,
                backoff_until_unix: None,
            },
            AttentionServiceInput {
                name: "zeta",
                status: "failed",
                readiness_configured: false,
                last_exit_code: None,
                assertion_failed: false,
                first_failure_at: None,
                first_failure_exit_code: None,
                first_failure_node: None,
                first_failure_rank: None,
                backoff_until_unix: None,
            },
        ];
        let (pre_att, _) = derive_attention_and_freshness(&prelaunch);
        assert_eq!(pre_att.first_failure, None);

        // Highest-priority reason drives headline: walltime_imminent and scheduler_failed beat restarting.
        let mut restart_plus_wall = base_input();
        restart_plus_wall.observed_at_unix = 1_700_003_300;
        restart_plus_wall.services[0].status = "restarting";
        restart_plus_wall.services[0].backoff_until_unix = Some(1_700_003_330);
        let (rw_att, _) = derive_attention_and_freshness(&restart_plus_wall);
        assert_eq!(rw_att.level, AttentionLevel::ActionRequired);
        assert_eq!(rw_att.reasons[0].kind, "walltime_imminent");
        assert!(rw_att.headline.contains("walltime"));

        let mut restart_plus_sched = base_input();
        restart_plus_sched.scheduler_state = "TIMEOUT";
        restart_plus_sched.scheduler_terminal = true;
        restart_plus_sched.scheduler_failed = true;
        restart_plus_sched.services[0].status = "restarting";
        let (rs_att, _) = derive_attention_and_freshness(&restart_plus_sched);
        assert_eq!(rs_att.level, AttentionLevel::Failed);
        assert_eq!(rs_att.reasons[0].kind, "scheduler_failed");
        assert!(rs_att.headline.contains("TIMEOUT"));
    }
}
