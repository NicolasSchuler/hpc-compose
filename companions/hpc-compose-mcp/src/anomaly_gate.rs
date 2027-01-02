//! O(1)-token anomaly-triggered wakeup gate.
//!
//! Zero tokens while jobs are healthy (`ok` / `running` / `completed` with no
//! new anomaly events). Wakes only on deterministic anomalies (`degraded`,
//! `action_required`, `failed`, `phase.overrun`, `phase.too_short`, or
//! baseline divergence), capped at `<= 6` tool calls / `<= 8,000` tokens,
//! max 1 dive per `(job_id, trigger)` per 30 minutes, memoized on
//! `(job_id, trigger) -> EventCursor` strictly on actual wakeups.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

pub(crate) const MAX_TOOL_CALLS_PER_DIVE: usize = 6;
pub(crate) const MAX_TOKENS_PER_DIVE: usize = 8_000;
const DIVE_COOLDOWN_SECONDS: u64 = 1_800;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct EventCursor {
    pub(crate) attempt: u32,
    pub(crate) seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct AnomalyGateState {
    /// Retained for backwards-compatible deserialization; healthy ticks never
    /// write here so later anomalies at the same `EventCursor` always wake.
    #[serde(default)]
    pub(crate) last_cursor_by_job: BTreeMap<String, EventCursor>,
    /// Memoized last woken cursor keyed by `"{job_id}|{trigger}"`.
    #[serde(default)]
    pub(crate) last_wakeup_cursor_by_key: BTreeMap<String, EventCursor>,
    #[serde(default)]
    pub(crate) last_dive_unix_by_key: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WakeInput {
    pub(crate) job_id: String,
    pub(crate) attention_level: String,
    pub(crate) cursor: EventCursor,
    pub(crate) event_kinds: Vec<String>,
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
        trigger: String,
        max_tool_calls: usize,
        max_tokens: usize,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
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
    let Some(trigger) = detect_trigger(input) else {
        return WakeDecision::SleepHealthy;
    };

    let key = format!("{}|{}", input.job_id, trigger);
    if state
        .last_wakeup_cursor_by_key
        .get(&key)
        .is_some_and(|prev| *prev >= input.cursor)
    {
        return WakeDecision::SleepMemoized;
    }

    if let Some(&last_ts) = state.last_dive_unix_by_key.get(&key) {
        let elapsed = input.now_unix.saturating_sub(last_ts);
        if elapsed < DIVE_COOLDOWN_SECONDS {
            return WakeDecision::SleepCooldown {
                remaining_seconds: DIVE_COOLDOWN_SECONDS - elapsed,
            };
        }
    }

    state
        .last_wakeup_cursor_by_key
        .insert(key.clone(), input.cursor);
    state.last_dive_unix_by_key.insert(key, input.now_unix);
    WakeDecision::Wake {
        trigger,
        max_tool_calls: MAX_TOOL_CALLS_PER_DIVE,
        max_tokens: MAX_TOKENS_PER_DIVE,
    }
}

fn detect_trigger(input: &WakeInput) -> Option<String> {
    if matches!(
        input.attention_level.as_str(),
        "action_required" | "failed" | "degraded"
    ) {
        return Some(format!("attention.{}", input.attention_level));
    }
    for kind in &input.event_kinds {
        if matches!(kind.as_str(), "phase.overrun" | "phase.too_short") {
            return Some(kind.clone());
        }
    }
    if input.baseline_diverged {
        return Some("baseline.diverged".to_string());
    }
    None
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn healthy_runs_cost_zero_wakeups_and_anomalies_respect_cursor_and_cooldown() {
        let mut st = AnomalyGateState::default();
        for seq in 1..=120 {
            let dec = evaluate_wakeup(
                &mut st,
                &WakeInput {
                    job_id: "100".into(),
                    attention_level: "ok".into(),
                    cursor: EventCursor { attempt: 0, seq },
                    event_kinds: vec![],
                    baseline_diverged: false,
                    now_unix: 1000 + seq * 30,
                },
            );
            assert_eq!(dec, WakeDecision::SleepHealthy);
        }
        assert!(st.last_cursor_by_job.is_empty());
        assert!(st.last_wakeup_cursor_by_key.is_empty());

        // Anomaly at the SAME cursor (seq 120) observed while healthy MUST still wake.
        let w_same_seq = evaluate_wakeup(
            &mut st,
            &WakeInput {
                job_id: "100".into(),
                attention_level: "degraded".into(),
                cursor: EventCursor {
                    attempt: 0,
                    seq: 120,
                },
                event_kinds: vec![],
                baseline_diverged: false,
                now_unix: 5000,
            },
        );
        assert!(matches!(w_same_seq, WakeDecision::Wake { .. }));

        // Same (job_id, trigger) at the same cursor is memoized.
        let w2 = evaluate_wakeup(
            &mut st,
            &WakeInput {
                job_id: "100".into(),
                attention_level: "degraded".into(),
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

        // Distinct trigger (e.g., OOM -> failed) at the SAME cursor still wakes!
        let w_distinct = evaluate_wakeup(
            &mut st,
            &WakeInput {
                job_id: "100".into(),
                attention_level: "failed".into(),
                cursor: EventCursor {
                    attempt: 0,
                    seq: 120,
                },
                event_kinds: vec![],
                baseline_diverged: false,
                now_unix: 5060,
            },
        );
        assert!(matches!(
            w_distinct,
            WakeDecision::Wake { ref trigger, .. } if trigger == "attention.failed"
        ));

        // New cursor within 30m cooldown for the same trigger sleeps.
        let w3 = evaluate_wakeup(
            &mut st,
            &WakeInput {
                job_id: "100".into(),
                attention_level: "degraded".into(),
                cursor: EventCursor {
                    attempt: 0,
                    seq: 122,
                },
                event_kinds: vec![],
                baseline_diverged: false,
                now_unix: 5600,
            },
        );
        assert!(matches!(w3, WakeDecision::SleepCooldown { .. }));

        // New cursor after 30m cooldown wakes again.
        let w4 = evaluate_wakeup(
            &mut st,
            &WakeInput {
                job_id: "100".into(),
                attention_level: "degraded".into(),
                cursor: EventCursor {
                    attempt: 0,
                    seq: 123,
                },
                event_kinds: vec![],
                baseline_diverged: false,
                now_unix: 5000 + DIVE_COOLDOWN_SECONDS,
            },
        );
        assert!(matches!(w4, WakeDecision::Wake { .. }));
    }

    #[test]
    fn identify_primary_failure_event_orders_by_attempt_and_seq_excluding_cleanup() {
        let events = vec![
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
