//! O(1)-token anomaly-triggered wakeup gate.
//!
//! Zero tokens while jobs are healthy (`ok` / `running` / `completed` with no
//! new anomaly events). Wakes only on deterministic anomalies (`degraded`,
//! `action_required`, `failed`, `phase.overrun`, `phase.too_short`, or
//! baseline divergence), capped by [`AnomalyGateConfig`] (default `<= 6` tool
//! calls, `<= 8,000` tokens, and max 1 dive per `(job_id, trigger)` per 30
//! minutes), memoized on `(job_id, trigger) -> EventCursor` strictly on actual
//! wakeups.

use std::collections::BTreeMap;
use std::fmt;

use serde_json::Value as JsonValue;

pub(crate) const DEFAULT_MAX_TOOL_CALLS_PER_DIVE: usize = 6;
pub(crate) const DEFAULT_MAX_TOKENS_PER_DIVE: usize = 8_000;
pub(crate) const DEFAULT_DIVE_COOLDOWN_SECONDS: u64 = 1_800;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AnomalyGateConfig {
    pub(crate) max_tool_calls_per_dive: usize,
    pub(crate) max_tokens_per_dive: usize,
    pub(crate) dive_cooldown_seconds: u64,
}

impl Default for AnomalyGateConfig {
    fn default() -> Self {
        Self {
            max_tool_calls_per_dive: DEFAULT_MAX_TOOL_CALLS_PER_DIVE,
            max_tokens_per_dive: DEFAULT_MAX_TOKENS_PER_DIVE,
            dive_cooldown_seconds: DEFAULT_DIVE_COOLDOWN_SECONDS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum AttentionLevel {
    Ok,
    Running,
    Completed,
    Degraded,
    ActionRequired,
    Failed,
}

impl AttentionLevel {
    #[must_use]
    pub(crate) fn from_label(label: &str) -> Self {
        match label {
            "running" => Self::Running,
            "completed" => Self::Completed,
            "degraded" => Self::Degraded,
            "action_required" => Self::ActionRequired,
            "failed" => Self::Failed,
            _ => Self::Ok,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum AnomalyEventKind {
    PhaseOverrun,
    PhaseTooShort,
}

impl AnomalyEventKind {
    #[must_use]
    pub(crate) fn from_event_kind(kind: &str) -> Option<Self> {
        match kind {
            "phase.overrun" => Some(Self::PhaseOverrun),
            "phase.too_short" => Some(Self::PhaseTooShort),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum WakeTrigger {
    AttentionActionRequired,
    AttentionFailed,
    AttentionDegraded,
    PhaseOverrun,
    PhaseTooShort,
    BaselineDiverged,
}

impl WakeTrigger {
    #[must_use]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::AttentionActionRequired => "attention.action_required",
            Self::AttentionFailed => "attention.failed",
            Self::AttentionDegraded => "attention.degraded",
            Self::PhaseOverrun => "phase.overrun",
            Self::PhaseTooShort => "phase.too_short",
            Self::BaselineDiverged => "baseline.diverged",
        }
    }
}

impl fmt::Display for WakeTrigger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct WakeKey {
    pub(crate) job_id: String,
    pub(crate) trigger: WakeTrigger,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct EventCursor {
    pub(crate) attempt: u32,
    pub(crate) seq: u64,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct AnomalyGateState {
    /// Memoized last woken cursor keyed by typed `(job_id, trigger)`.
    pub(crate) last_wakeup_cursor_by_key: BTreeMap<WakeKey, EventCursor>,
    /// Timestamp of the last wakeup keyed by typed `(job_id, trigger)`.
    pub(crate) last_dive_unix_by_key: BTreeMap<WakeKey, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WakeInput {
    pub(crate) job_id: String,
    pub(crate) attention_level: AttentionLevel,
    pub(crate) cursor: EventCursor,
    pub(crate) event_kinds: Vec<AnomalyEventKind>,
    pub(crate) baseline_diverged: bool,
    pub(crate) now_unix: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WakeDecision {
    SleepHealthy,
    SleepMemoized,
    SleepCooldown {
        remaining_seconds: u64,
    },
    Wake {
        trigger: WakeTrigger,
        max_tool_calls: usize,
        max_tokens: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PrimaryFailureEvent {
    pub(crate) attempt: u32,
    pub(crate) seq: u64,
    pub(crate) service: String,
    pub(crate) exit_code: Option<i64>,
    pub(crate) stop_reason: Option<String>,
}

/// Identifies the earliest non-cleanup service failure in a supervisor
/// `events.jsonl` slice, ordered chronologically by `(attempt, seq)`.
#[must_use]
pub(crate) fn identify_primary_failure_event(events: &[JsonValue]) -> Option<PrimaryFailureEvent> {
    events
        .iter()
        .filter_map(|ev| {
            let service = ev.get("service").and_then(JsonValue::as_str)?;
            if service.is_empty() {
                return None;
            }
            let stop_reason = ev
                .get("stop_reason")
                .and_then(JsonValue::as_str)
                .map(String::from);
            if matches!(
                stop_reason.as_deref(),
                Some("cleanup" | "completed_trigger")
            ) {
                return None;
            }
            let exit_code = ev.get("exit_code").and_then(JsonValue::as_i64);
            let kind = ev.get("kind").and_then(JsonValue::as_str);
            let is_failure = stop_reason.as_deref() == Some("failed")
                || exit_code.is_some_and(|code| code != 0)
                || kind == Some("service.failed");
            if !is_failure {
                return None;
            }
            let attempt = ev
                .get("attempt")
                .and_then(JsonValue::as_u64)
                .and_then(|v| u32::try_from(v).ok())
                .unwrap_or(0);
            let seq = ev
                .get("seq")
                .and_then(JsonValue::as_u64)
                .unwrap_or(u64::MAX);
            Some(PrimaryFailureEvent {
                attempt,
                seq,
                service: service.to_string(),
                exit_code,
                stop_reason,
            })
        })
        .min_by_key(|ev| (ev.attempt, ev.seq))
}

#[must_use]
pub(crate) fn evaluate_wakeup(state: &mut AnomalyGateState, input: &WakeInput) -> WakeDecision {
    evaluate_wakeup_with_config(state, input, AnomalyGateConfig::default())
}

#[must_use]
pub(crate) fn evaluate_wakeup_with_config(
    state: &mut AnomalyGateState,
    input: &WakeInput,
    config: AnomalyGateConfig,
) -> WakeDecision {
    let Some(trigger) = detect_trigger(input) else {
        return WakeDecision::SleepHealthy;
    };

    let key = WakeKey {
        job_id: input.job_id.clone(),
        trigger,
    };
    if state
        .last_wakeup_cursor_by_key
        .get(&key)
        .is_some_and(|prev| *prev >= input.cursor)
    {
        return WakeDecision::SleepMemoized;
    }

    if let Some(&last_ts) = state.last_dive_unix_by_key.get(&key) {
        let elapsed = input.now_unix.saturating_sub(last_ts);
        if elapsed < config.dive_cooldown_seconds {
            return WakeDecision::SleepCooldown {
                remaining_seconds: config.dive_cooldown_seconds - elapsed,
            };
        }
    }

    state
        .last_wakeup_cursor_by_key
        .insert(key.clone(), input.cursor);
    state.last_dive_unix_by_key.insert(key, input.now_unix);
    WakeDecision::Wake {
        trigger,
        max_tool_calls: config.max_tool_calls_per_dive,
        max_tokens: config.max_tokens_per_dive,
    }
}

fn detect_trigger(input: &WakeInput) -> Option<WakeTrigger> {
    match input.attention_level {
        AttentionLevel::ActionRequired => return Some(WakeTrigger::AttentionActionRequired),
        AttentionLevel::Failed => return Some(WakeTrigger::AttentionFailed),
        AttentionLevel::Degraded => return Some(WakeTrigger::AttentionDegraded),
        AttentionLevel::Ok | AttentionLevel::Running | AttentionLevel::Completed => {}
    }
    if let Some(&kind) = input.event_kinds.first() {
        return Some(match kind {
            AnomalyEventKind::PhaseOverrun => WakeTrigger::PhaseOverrun,
            AnomalyEventKind::PhaseTooShort => WakeTrigger::PhaseTooShort,
        });
    }
    input
        .baseline_diverged
        .then_some(WakeTrigger::BaselineDiverged)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn healthy_runs_cost_zero_wakeups_and_anomalies_respect_cursor_and_cooldown() {
        let mut st = AnomalyGateState::default();
        for seq in 1..=120 {
            let level = match seq % 3 {
                0 => AttentionLevel::Ok,
                1 => AttentionLevel::Running,
                _ => AttentionLevel::Completed,
            };
            let dec = evaluate_wakeup(
                &mut st,
                &WakeInput {
                    job_id: "100".into(),
                    attention_level: level,
                    cursor: EventCursor { attempt: 0, seq },
                    event_kinds: vec![],
                    baseline_diverged: false,
                    now_unix: 1000 + seq * 30,
                },
            );
            assert_eq!(dec, WakeDecision::SleepHealthy);
        }
        assert!(st.last_wakeup_cursor_by_key.is_empty());

        // Anomaly at the SAME cursor (seq 120) observed while healthy MUST still wake.
        let w_same_seq = evaluate_wakeup(
            &mut st,
            &WakeInput {
                job_id: "100".into(),
                attention_level: AttentionLevel::Degraded,
                cursor: EventCursor {
                    attempt: 0,
                    seq: 120,
                },
                event_kinds: vec![],
                baseline_diverged: false,
                now_unix: 5000,
            },
        );
        assert_eq!(
            w_same_seq,
            WakeDecision::Wake {
                trigger: WakeTrigger::AttentionDegraded,
                max_tool_calls: DEFAULT_MAX_TOOL_CALLS_PER_DIVE,
                max_tokens: DEFAULT_MAX_TOKENS_PER_DIVE,
            }
        );

        // Same (job_id, trigger) at the same cursor is memoized.
        let w2 = evaluate_wakeup(
            &mut st,
            &WakeInput {
                job_id: "100".into(),
                attention_level: AttentionLevel::Degraded,
                cursor: EventCursor {
                    attempt: 0,
                    seq: 120,
                },
                event_kinds: vec![],
                baseline_diverged: false,
                now_unix: 5030,
            },
        );
        assert_eq!(w2, WakeDecision::SleepMemoized);

        // Distinct trigger (e.g., OOM -> failed) at the SAME cursor still wakes.
        let w_distinct = evaluate_wakeup(
            &mut st,
            &WakeInput {
                job_id: "100".into(),
                attention_level: AttentionLevel::Failed,
                cursor: EventCursor {
                    attempt: 0,
                    seq: 120,
                },
                event_kinds: vec![],
                baseline_diverged: false,
                now_unix: 5060,
            },
        );
        assert_eq!(
            w_distinct,
            WakeDecision::Wake {
                trigger: WakeTrigger::AttentionFailed,
                max_tool_calls: DEFAULT_MAX_TOOL_CALLS_PER_DIVE,
                max_tokens: DEFAULT_MAX_TOKENS_PER_DIVE,
            }
        );

        // New cursor within 30m cooldown for the same trigger sleeps.
        let w3 = evaluate_wakeup(
            &mut st,
            &WakeInput {
                job_id: "100".into(),
                attention_level: AttentionLevel::Degraded,
                cursor: EventCursor {
                    attempt: 0,
                    seq: 122,
                },
                event_kinds: vec![],
                baseline_diverged: false,
                now_unix: 5600,
            },
        );
        assert_eq!(
            w3,
            WakeDecision::SleepCooldown {
                remaining_seconds: DEFAULT_DIVE_COOLDOWN_SECONDS - 600,
            }
        );

        // New cursor after 30m cooldown wakes again.
        let w4 = evaluate_wakeup(
            &mut st,
            &WakeInput {
                job_id: "100".into(),
                attention_level: AttentionLevel::Degraded,
                cursor: EventCursor {
                    attempt: 0,
                    seq: 123,
                },
                event_kinds: vec![],
                baseline_diverged: false,
                now_unix: 5000 + DEFAULT_DIVE_COOLDOWN_SECONDS,
            },
        );
        assert!(matches!(
            w4,
            WakeDecision::Wake {
                trigger: WakeTrigger::AttentionDegraded,
                ..
            }
        ));
    }

    #[test]
    fn all_triggers_custom_config_and_typed_wake_keys_behave_deterministically() {
        let mut st = AnomalyGateState::default();
        let cfg = AnomalyGateConfig {
            max_tool_calls_per_dive: 3,
            max_tokens_per_dive: 2_500,
            dive_cooldown_seconds: 120,
        };

        let cases = [
            (
                "job-a",
                AttentionLevel::ActionRequired,
                vec![],
                false,
                WakeTrigger::AttentionActionRequired,
                "attention.action_required",
            ),
            (
                "job-a",
                AttentionLevel::Failed,
                vec![],
                false,
                WakeTrigger::AttentionFailed,
                "attention.failed",
            ),
            (
                "job-a",
                AttentionLevel::Degraded,
                vec![],
                false,
                WakeTrigger::AttentionDegraded,
                "attention.degraded",
            ),
            (
                "job-a",
                AttentionLevel::Ok,
                vec![AnomalyEventKind::PhaseOverrun],
                false,
                WakeTrigger::PhaseOverrun,
                "phase.overrun",
            ),
            (
                "job-a",
                AttentionLevel::Ok,
                vec![AnomalyEventKind::PhaseTooShort],
                false,
                WakeTrigger::PhaseTooShort,
                "phase.too_short",
            ),
            (
                "job-a",
                AttentionLevel::Ok,
                vec![],
                true,
                WakeTrigger::BaselineDiverged,
                "baseline.diverged",
            ),
        ];

        assert_eq!(AttentionLevel::from_label("ok"), AttentionLevel::Ok);
        assert_eq!(
            AttentionLevel::from_label("running"),
            AttentionLevel::Running
        );
        assert_eq!(
            AttentionLevel::from_label("completed"),
            AttentionLevel::Completed
        );
        assert_eq!(
            AttentionLevel::from_label("degraded"),
            AttentionLevel::Degraded
        );
        assert_eq!(
            AttentionLevel::from_label("action_required"),
            AttentionLevel::ActionRequired
        );
        assert_eq!(AttentionLevel::from_label("failed"), AttentionLevel::Failed);
        assert_eq!(
            AnomalyEventKind::from_event_kind("phase.overrun"),
            Some(AnomalyEventKind::PhaseOverrun)
        );
        assert_eq!(
            AnomalyEventKind::from_event_kind("phase.too_short"),
            Some(AnomalyEventKind::PhaseTooShort)
        );
        assert_eq!(AnomalyEventKind::from_event_kind("job.started"), None);

        for (idx, (job, level, kinds, diverged, expected_trigger, expected_str)) in
            cases.into_iter().enumerate()
        {
            assert_eq!(expected_trigger.as_str(), expected_str);
            assert_eq!(expected_trigger.to_string(), expected_str);
            let dec = evaluate_wakeup_with_config(
                &mut st,
                &WakeInput {
                    job_id: job.into(),
                    attention_level: level,
                    cursor: EventCursor {
                        attempt: 0,
                        seq: idx as u64 + 1,
                    },
                    event_kinds: kinds,
                    baseline_diverged: diverged,
                    now_unix: 10_000,
                },
                cfg,
            );
            assert_eq!(
                dec,
                WakeDecision::Wake {
                    trigger: expected_trigger,
                    max_tool_calls: 3,
                    max_tokens: 2_500,
                }
            );
        }

        // Typed WakeKey avoids string delimiter collisions even if a job_id contains `|`.
        let dec = evaluate_wakeup_with_config(
            &mut st,
            &WakeInput {
                job_id: "job-a|phase.overrun".into(),
                attention_level: AttentionLevel::Ok,
                cursor: EventCursor { attempt: 0, seq: 1 },
                event_kinds: vec![AnomalyEventKind::PhaseOverrun],
                baseline_diverged: false,
                now_unix: 10_000,
            },
            cfg,
        );
        assert!(matches!(
            dec,
            WakeDecision::Wake {
                trigger: WakeTrigger::PhaseOverrun,
                ..
            }
        ));
    }

    #[test]
    fn identify_primary_failure_event_orders_by_attempt_and_seq_excluding_cleanup() {
        let events = vec![
            json!({"attempt": 0, "seq": 10, "service": "", "exit_code": 1}),
            json!({"attempt": 0, "seq": 20, "service": "ok", "exit_code": 0}),
            json!({"attempt": 0, "seq": 42, "service": "client", "exit_code": 143, "stop_reason": "cleanup"}),
            json!({"attempt": 0, "seq": 41, "service": "server", "exit_code": 137, "stop_reason": "failed"}),
            json!({"attempt": 1, "seq": 5, "service": "worker", "exit_code": 1, "stop_reason": "failed"}),
        ];
        let primary = identify_primary_failure_event(&events).expect("primary failure");
        assert_eq!(primary.service, "server");
        assert_eq!(primary.seq, 41);
        assert_eq!(primary.exit_code, Some(137));
    }
}
