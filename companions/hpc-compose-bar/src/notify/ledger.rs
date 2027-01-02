//! Persistent notification deduplication ledger (`notifications-ledger.jsonl`),
//! flap-guard / quiet-hours / snooze / array-rate-limit evaluation, and burst
//! coalescing.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::Path;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::config::QuietHoursConfig;
use crate::fs_lock::{FileLock, write_private_atomic};

use super::schedule::quiet_hours_end_unix;
use super::types::{
    AlertEvent, AlertKind, DispatchReport, FLAP_COOLDOWN_SECONDS, LEDGER_RETENTION_SECONDS,
    ObservedStates, SuppressionReason, compute_dedup_key, is_deferrable,
};

/// At most [`ARRAY_RATE_LIMIT`] alerts per array master within this window.
const ARRAY_RATE_WINDOW_SECONDS: u64 = 60;
pub(super) const ARRAY_RATE_LIMIT: usize = 3;
pub(super) const LEDGER_FILE: &str = "notifications-ledger.jsonl";
/// Advisory lock file serializing read-modify-replace updates to [`LEDGER_FILE`].
pub(super) const LEDGER_LOCK_FILE: &str = "notifications-ledger.lock";

/// Acquires the exclusive advisory lock over [`LEDGER_LOCK_FILE`] using the
/// unified [`FileLock`] primitive.
pub(super) fn acquire_ledger_lock(state_dir: &Path) -> Result<FileLock> {
    FileLock::acquire(state_dir, LEDGER_LOCK_FILE, "ledger lock")
}

/// One line of `notifications-ledger.jsonl`. Fields added later default
/// when missing, and fields this version does not know are kept, so ledgers
/// written by older and newer versions both read and survive a rewrite.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LedgerEntry {
    dedup_key: String,
    /// When the alert was recorded; for an alert that was held back and
    /// delivered later, when it was delivered.
    ts_unix: u64,
    array_master_id: Option<String>,
    kind: String,
    /// [`AlertEvent::subject`]; empty in entries written before it existed.
    #[serde(default)]
    subject: String,
    /// Why no sink received the alert (`flap_guard`, `quiet_recovery`,
    /// `quiet_hours`, `snoozed`, or `array_rate_limit`); `None` means it was delivered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    suppressed: Option<String>,
    /// The alert itself, kept while it is held back by the flap guard or
    /// quiet hours and may still be delivered; removed once it was delivered
    /// or the state it reports ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deferred: Option<AlertEvent>,
    /// Fields written by another version.
    #[serde(flatten)]
    other: BTreeMap<String, serde_json::Value>,
}

/// One ledger entry with the line it was read from.
struct LedgerLine {
    entry: LedgerEntry,
    /// The line as read from disk, which a rewrite copies verbatim; `None`
    /// for an entry this dispatch added or changed.
    on_disk: Option<String>,
}

/// `notifications-ledger.jsonl` in memory.
pub(super) struct Ledger {
    lines: Vec<LedgerLine>,
    /// Whether an entry was added or changed, so the file must be rewritten.
    pub(super) changed: bool,
}

impl Ledger {
    /// Reads the ledger. A missing file is an empty ledger; lines that do
    /// not parse are skipped, so the next rewrite drops them.
    pub(super) fn read(path: &Path) -> Result<Self> {
        let raw = match fs::read(path) {
            Ok(raw) => raw,
            Err(err) if err.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(err) => {
                return Err(err).with_context(|| format!("failed to read {}", path.display()));
            }
        };
        let lines = String::from_utf8_lossy(&raw)
            .lines()
            .filter_map(|line| {
                Some(LedgerLine {
                    entry: serde_json::from_str(line).ok()?,
                    on_disk: Some(line.to_string()),
                })
            })
            .collect();
        Ok(Self {
            lines,
            changed: false,
        })
    }

    fn entries(&self) -> impl DoubleEndedIterator<Item = &LedgerEntry> {
        self.lines.iter().map(|line| &line.entry)
    }

    fn flap_cooldown_end_unix(&self, ev: &AlertEvent, subject: &str, now_unix: u64) -> Option<u64> {
        if ev.urgent || !ev.parsed_kind().is_some_and(AlertKind::is_flappable) {
            return None;
        }
        self.entries()
            .filter(|e| {
                e.suppressed.is_none()
                    && e.subject == subject
                    && e.kind == ev.kind
                    && now_unix.saturating_sub(e.ts_unix) < FLAP_COOLDOWN_SECONDS
            })
            .map(|e| e.ts_unix.saturating_add(FLAP_COOLDOWN_SECONDS))
            .max()
    }

    /// A non-urgent `job.degraded` / `job.recovered` while an alert of the
    /// same kind for the same job was delivered less than
    /// [`FLAP_COOLDOWN_SECONDS`] ago.
    fn is_flapping(&self, ev: &AlertEvent, subject: &str, now_unix: u64) -> bool {
        self.flap_cooldown_end_unix(ev, subject, now_unix).is_some()
    }

    /// An alert that ends an episode while the last thing the sinks heard
    /// about its subject was not a problem.
    fn ends_unannounced_episode(&self, ev: &AlertEvent, subject: &str) -> bool {
        let openers = ev.parsed_kind().map_or(&[][..], AlertKind::episode_openers);
        if openers.is_empty() {
            return false;
        }
        let last_heard = self.entries().rfind(|e| {
            e.subject == subject
                && e.suppressed.is_none()
                && (e.kind == ev.kind
                    || AlertKind::parse(&e.kind).is_some_and(|k| openers.contains(&k)))
        });
        last_heard.is_none_or(|e| e.kind == ev.kind)
    }

    /// Whether the array `ev` belongs to on `ev.profile`'s cluster already had
    /// [`ARRAY_RATE_LIMIT`] alerts delivered within [`ARRAY_RATE_WINDOW_SECONDS`].
    fn array_limit_reached(&self, ev: &AlertEvent, now_unix: u64) -> bool {
        let Some(master) = ev.array_master_id.as_deref() else {
            return false;
        };
        let recent = self
            .entries()
            .filter(|e| {
                let same_cluster = e
                    .subject
                    .strip_prefix("job:")
                    .and_then(|rest| rest.rsplit_once('/'))
                    .map(|(cluster, _)| cluster)
                    .is_some_and(|cluster| cluster == ev.scope());
                e.suppressed.is_none()
                    && same_cluster
                    && e.array_master_id.as_deref() == Some(master)
                    && (!ev.urgent
                        || AlertKind::parse(&e.kind).is_some_and(AlertKind::is_urgent_job))
                    && now_unix.saturating_sub(e.ts_unix) < ARRAY_RATE_WINDOW_SECONDS
            })
            .count();
        recent >= ARRAY_RATE_LIMIT
    }

    /// Earliest Unix timestamp when any still-deferred alert in the ledger can
    /// be released once its active quiet-hours, flap-guard, or snooze blocker
    /// lapses, or `None` when no timer-bound deferred alert remains.
    pub(super) fn next_deferred_release_unix(
        &self,
        quiet: &QuietHoursConfig,
        minute_of_day: u16,
        snoozed: &BTreeMap<String, u64>,
        now_unix: u64,
    ) -> Option<u64> {
        let quiet_end = quiet_hours_end_unix(quiet, minute_of_day, now_unix);
        let mut earliest: Option<u64> = None;
        for line in &self.lines {
            let Some(ev) = line.entry.deferred.as_ref() else {
                continue;
            };
            if ev.urgent {
                continue;
            }
            let mut release_at: Option<u64> = quiet_end;
            if let Some(flap_end) = self.flap_cooldown_end_unix(ev, &line.entry.subject, now_unix) {
                release_at = Some(release_at.map_or(flap_end, |cur| cur.max(flap_end)));
            }
            if let Some(&snooze_end) = snoozed.get(&line.entry.subject)
                && snooze_end > now_unix
            {
                release_at = Some(release_at.map_or(snooze_end, |cur| cur.max(snooze_end)));
            }
            if let Some(ts) = release_at {
                earliest = Some(earliest.map_or(ts, |cur| cur.min(ts)));
            }
        }
        earliest
    }

    /// Records every event whose dedup key is not in the ledger yet and
    /// returns those that may reach the sinks now.
    pub(super) fn record_new(
        &mut self,
        events: &[AlertEvent],
        is_quiet: &dyn Fn(&AlertEvent) -> bool,
        is_snoozed: &dyn Fn(&AlertEvent, &str) -> bool,
        now_unix: u64,
        report: &mut DispatchReport,
    ) -> Vec<(String, AlertEvent)> {
        let mut seen_keys: BTreeSet<String> = self.entries().map(|e| e.dedup_key.clone()).collect();
        let mut to_send = Vec::new();
        // Urgent alerts first, so a failure never waits behind the
        // completions of its array for room under the rate limit.
        let mut ordered: Vec<AlertEvent> = events.to_vec();
        ordered.sort_by_key(|ev| !ev.urgent);
        let array_tallies = array_tallies(&ordered);
        for ev in &ordered {
            let mut ev = ev.clone();
            if let Some(tally) = ev
                .array_master_id
                .as_deref()
                .and_then(|master| array_tallies.get(&(ev.scope().to_string(), master.to_string())))
            {
                ev.body = format!("{} · {tally}", ev.body);
            }
            let ev = &ev;
            let key = compute_dedup_key(ev);
            if !seen_keys.insert(key.clone()) {
                report.deduplicated_events += 1;
                continue;
            }
            let subject = ev.subject();
            let suppressed = if self.ends_unannounced_episode(ev, &subject) {
                report.quiet_recovery_events += 1;
                Some(SuppressionReason::QuietRecovery)
            } else if is_snoozed(ev, &subject) {
                report.snoozed_suppressed_events += 1;
                Some(SuppressionReason::Snoozed)
            } else if self.is_flapping(ev, &subject, now_unix) {
                report.flap_suppressed_events += 1;
                Some(SuppressionReason::FlapGuard)
            } else if is_quiet(ev) {
                report.quiet_suppressed_events += 1;
                Some(SuppressionReason::QuietHours)
            } else if self.array_limit_reached(ev, now_unix) {
                report.rate_limited_events += 1;
                Some(SuppressionReason::ArrayRateLimit)
            } else {
                None
            };
            let held_back = suppressed.is_some_and(SuppressionReason::is_held_back);
            self.lines.push(LedgerLine {
                entry: LedgerEntry {
                    dedup_key: key.clone(),
                    ts_unix: now_unix,
                    array_master_id: ev.array_master_id.clone(),
                    kind: ev.kind.clone(),
                    subject,
                    suppressed: suppressed.map(|r| r.as_str().to_string()),
                    deferred: (held_back && is_deferrable(&ev.kind)).then(|| ev.clone()),
                    other: BTreeMap::new(),
                },
                on_disk: None,
            });
            self.changed = true;
            if suppressed.is_none() {
                to_send.push((key, ev.clone()));
            }
        }
        to_send
    }

    /// Settles the alerts earlier dispatches held back and returns those to
    /// deliver now.
    pub(super) fn release_deferred(
        &mut self,
        observed: &ObservedStates,
        is_quiet: &dyn Fn(&AlertEvent) -> bool,
        is_snoozed: &dyn Fn(&AlertEvent, &str) -> bool,
        now_unix: u64,
        report: &mut DispatchReport,
    ) -> Vec<(String, AlertEvent)> {
        let held_back: Vec<usize> = (0..self.lines.len())
            .filter(|&index| self.lines[index].entry.deferred.is_some())
            .collect();
        let mut to_send = Vec::new();
        for index in held_back {
            let entry = &self.lines[index].entry;
            let Some(ev) = entry.deferred.clone() else {
                continue;
            };
            let subject = entry.subject.clone();
            if observed.is_unobserved(&subject) {
                continue;
            }
            let still_true = observed.holds(&subject, &ev.kind);
            if still_true
                && (self.is_flapping(&ev, &subject, now_unix)
                    || is_quiet(&ev)
                    || is_snoozed(&ev, &subject))
            {
                continue;
            }
            let rate_limited = still_true && self.array_limit_reached(&ev, now_unix);
            let line = &mut self.lines[index];
            line.on_disk = None;
            line.entry.deferred = None;
            self.changed = true;
            if !still_true {
                continue;
            }
            if rate_limited {
                line.entry.suppressed =
                    Some(SuppressionReason::ArrayRateLimit.as_str().to_string());
                report.rate_limited_events += 1;
            } else {
                line.entry.suppressed = None;
                line.entry.ts_unix = now_unix;
                report.deferred_delivered_events += 1;
                to_send.push((line.entry.dedup_key.clone(), ev));
            }
        }
        to_send
    }

    /// Replaces the ledger file atomically (owner-only temp file, fsync,
    /// rename) with every entry not older than [`LEDGER_RETENTION_SECONDS`].
    pub(super) fn rewrite(&self, state_dir: &Path, now_unix: u64) -> Result<()> {
        let mut out = String::new();
        for line in &self.lines {
            if now_unix.saturating_sub(line.entry.ts_unix) > LEDGER_RETENTION_SECONDS {
                continue;
            }
            match &line.on_disk {
                Some(raw) => out.push_str(raw),
                None => out.push_str(&serde_json::to_string(&line.entry)?),
            }
            out.push('\n');
        }
        write_private_atomic(state_dir, LEDGER_FILE, out.as_bytes())
    }
}

/// For every array with more than one alert among `events`, keyed by
/// (cluster scope, array master ID), a tally of what its tasks did, urgent
/// outcomes first: `array 501: 1 failed, 9 completed`.
fn array_tallies(events: &[AlertEvent]) -> BTreeMap<(String, String), String> {
    let mut groups: BTreeMap<(String, String), BTreeMap<AlertKind, usize>> = BTreeMap::new();
    for ev in events {
        if let Some(master) = ev.array_master_id.as_deref()
            && let Some(kind) = ev.parsed_kind()
        {
            *groups
                .entry((ev.scope().to_string(), master.to_string()))
                .or_default()
                .entry(kind)
                .or_default() += 1;
        }
    }
    groups
        .into_iter()
        .filter(|(_, kinds)| kinds.values().sum::<usize>() > 1)
        .map(|((scope, master), kinds)| {
            let parts: Vec<String> = AlertKind::ARRAY_TALLY_ORDER
                .iter()
                .filter_map(|(kind, label)| kinds.get(kind).map(|n| format!("{n} {label}")))
                .collect();
            (
                (scope, master.clone()),
                format!("array {master}: {}", parts.join(", ")),
            )
        })
        .collect()
}

/// Collapses a burst into its most important alert and appends how many
/// other alerts it stands for. The most important alert is the newest urgent
/// one, else the newest that is more than a confirmation, else the newest.
pub(super) fn coalesce(mut burst: Vec<(String, AlertEvent)>) -> Vec<(String, AlertEvent)> {
    let Some(newest) = burst.len().checked_sub(1) else {
        return burst;
    };
    let pick = burst
        .iter()
        .rposition(|(_, ev)| ev.urgent)
        .or_else(|| {
            burst
                .iter()
                .rposition(|(_, ev)| !ev.parsed_kind().is_some_and(AlertKind::is_confirming))
        })
        .unwrap_or(newest);
    let (key, mut ev) = burst.remove(pick);
    ev.body = format!("{} (+{} more)", ev.body, burst.len());
    vec![(key, ev)]
}
