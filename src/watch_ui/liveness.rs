//! Track when a source last answered and which failures need a badge.

use super::worker::ProbeEvent;
use std::time::{Duration, Instant};

/// A probe in flight for at least this long shows the busy badge.
const BUSY_BADGE_AFTER: Duration = Duration::from_secs(2);

/// Freshness of the scheduler (or, for local jobs, runtime-state) source.
#[derive(Debug, Clone, Default)]
pub(super) struct SourceLiveness {
    pub(super) last_ok: Option<Instant>,
    in_flight_since: Option<Instant>,
    pub(super) last_error: Option<String>,
}

impl SourceLiveness {
    pub(super) fn record(&mut self, event: ProbeEvent, at: Instant) {
        match event {
            ProbeEvent::Started => self.in_flight_since = Some(at),
            ProbeEvent::Finished { error } => {
                self.in_flight_since = None;
                match error {
                    Some(error) => self.last_error = Some(error),
                    None => {
                        self.last_error = None;
                        self.last_ok = Some(at);
                    }
                }
            }
        }
    }

    pub(super) fn badge(&self, label: &'static str, now: Instant) -> LivenessBadge {
        let state = match (self.in_flight_since, &self.last_error, self.last_ok) {
            (Some(since), _, _) if now.saturating_duration_since(since) >= BUSY_BADGE_AFTER => {
                LivenessState::Busy {
                    seconds: now.saturating_duration_since(since).as_secs(),
                }
            }
            (_, Some(error), _) => LivenessState::Failed {
                reason: short_probe_reason(error),
            },
            (_, None, Some(ok)) => LivenessState::Ok {
                age_seconds: now.saturating_duration_since(ok).as_secs(),
            },
            _ => LivenessState::Waiting,
        };
        LivenessBadge {
            label,
            state,
            data_age_seconds: self
                .last_ok
                .map(|ok| now.saturating_duration_since(ok).as_secs()),
        }
    }
}

/// Header badge describing how fresh the scheduler data is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LivenessBadge {
    pub(super) label: &'static str,
    pub(super) state: LivenessState,
    /// Seconds since the last successful refresh, if one ever succeeded.
    pub(super) data_age_seconds: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum LivenessState {
    /// Last probe succeeded this many seconds ago.
    Ok { age_seconds: u64 },
    /// A probe has been running for this many seconds.
    Busy { seconds: u64 },
    /// The last probe failed.
    Failed { reason: String },
    /// No probe has completed yet.
    Waiting,
}

pub(super) fn short_probe_reason(detail: &str) -> String {
    let lower = detail.to_ascii_lowercase();
    if lower.contains("timed out") || lower.contains("timeout") {
        "timeout".to_string()
    } else if lower.contains("not found") || lower.contains("no such file") {
        "not found".to_string()
    } else {
        "unavailable".to_string()
    }
}
