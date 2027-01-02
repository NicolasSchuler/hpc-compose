//! High-level alert dispatch orchestration: ledger-first preparation,
//! pre-sink `banner_alerts` persistence, pending-transition replay, and poll
//! integration.

use anyhow::Result;

use crate::config::QuietHoursConfig;
use crate::fetch_guard::PollOutcome;
use crate::fs_lock::{StateLock, ensure_private_dir};
use crate::sanitize::sanitize_remote_text;
use crate::snapshot::{
    AlertTransition, BannerAlert, MAX_TRANSITIONS, SessionTransition, TRANSITION_RETENTION_SECONDS,
    load_seen_state, retain_banner_alerts, save_seen_state, write_snapshot_atomic,
};

use super::ledger::{LEDGER_FILE, Ledger, acquire_ledger_lock, coalesce};
use super::schedule::is_quiet_minute;
use super::sinks::deliver_dispatch_batch;
use super::types::{
    AlertEvent, DispatchContext, DispatchReport, ObservedStates, PollAlertContext, SinkTimeouts,
    alert_event_from_session_transition, alert_event_from_transition, released_alert,
    sanitize_alert_event, sinks_for_poll,
};

/// Maximum pending transitions retained across transient ledger errors.
const MAX_PENDING_TRANSITIONS: usize = 64;

/// Records every new event in `notifications-ledger.jsonl` **before**
/// dispatching to the configured sinks, and delivers alerts that earlier
/// dispatches held back. The ledger is read, changed, and replaced under an
/// exclusive advisory lock, rewritten atomically, fsynced, and
/// pruned of entries older than [`super::LEDGER_RETENTION_SECONDS`].
///
/// Alerts not already delivered directly by the macOS desktop sink are
/// returned in [`DispatchReport::released_alerts`] for the macOS app.
pub fn dispatch_alerts(
    ctx: &DispatchContext<'_>,
    events: &[AlertEvent],
    observed: &ObservedStates,
) -> Result<DispatchReport> {
    let (report, _) = dispatch_alerts_inner(ctx, events, observed, SinkTimeouts::default())?;
    Ok(report)
}

struct PreparedDispatch {
    batch: Vec<(String, AlertEvent)>,
    report: DispatchReport,
    next_deferred_release_unix: Option<u64>,
}

fn prepare_dispatch_batch(
    ctx: &DispatchContext<'_>,
    events: &[AlertEvent],
    observed: &ObservedStates,
) -> Result<PreparedDispatch> {
    let DispatchContext {
        state_dir,
        quiet,
        minute_of_day,
        now_unix,
        wake_coalesce,
        ..
    } = *ctx;
    ensure_private_dir(state_dir)?;
    let ledger_path = state_dir.join(LEDGER_FILE);
    let mut snoozed = observed.snoozed_until.clone();
    let persisted_seen = load_seen_state(state_dir);
    for (card_key, until) in persisted_seen.snoozed_jobs_until_unix {
        if until > now_unix {
            let subject = format!("job:{card_key}");
            snoozed
                .entry(subject)
                .and_modify(|cur| *cur = (*cur).max(until))
                .or_insert(until);
        }
    }

    let mut report = DispatchReport::default();
    let (to_send, next_deferred_release_unix) = {
        // Held until the ledger is replaced; the sinks run without it.
        let _lock = acquire_ledger_lock(state_dir)?;
        let mut ledger = Ledger::read(&ledger_path)?;
        let is_quiet = |ev: &AlertEvent| !ev.urgent && is_quiet_minute(quiet, minute_of_day);
        let is_snoozed = |ev: &AlertEvent, subject: &str| {
            !ev.urgent && snoozed.get(subject).is_some_and(|&until| until > now_unix)
        };
        let new = ledger.record_new(events, &is_quiet, &is_snoozed, now_unix, &mut report);
        // Held-back alerts are older than this poll's events, so they go first.
        let mut to_send =
            ledger.release_deferred(observed, &is_quiet, &is_snoozed, now_unix, &mut report);
        to_send.extend(new);
        let next_deferred =
            ledger.next_deferred_release_unix(quiet, minute_of_day, &snoozed, now_unix);
        if ledger.changed {
            // Ledger-first: persist and fsync BEFORE dispatching to any external sink.
            ledger.rewrite(state_dir, now_unix)?;
        }
        (to_send, next_deferred)
    };

    let burst =
        wake_coalesce || report.deferred_delivered_events > 1 || to_send.len() > MAX_TRANSITIONS;
    let dispatch_batch = if burst && to_send.len() > 1 {
        coalesce(to_send)
    } else {
        to_send
    };
    Ok(PreparedDispatch {
        batch: dispatch_batch,
        report,
        next_deferred_release_unix,
    })
}

fn pre_sink_banner_alerts(
    dispatch_batch: &[(String, AlertEvent)],
    now_unix: u64,
) -> Vec<BannerAlert> {
    dispatch_batch
        .iter()
        .map(|(raw_key, raw_ev)| {
            let ev = sanitize_alert_event(raw_ev);
            let key = sanitize_remote_text(raw_key);
            released_alert(&key, &ev, &ev.title, &ev.body, now_unix, Vec::new())
        })
        .collect()
}

pub(super) fn dispatch_alerts_inner(
    ctx: &DispatchContext<'_>,
    events: &[AlertEvent],
    observed: &ObservedStates,
    timeouts: SinkTimeouts,
) -> Result<(DispatchReport, Option<u64>)> {
    let PreparedDispatch {
        batch: dispatch_batch,
        mut report,
        next_deferred_release_unix,
    } = prepare_dispatch_batch(ctx, events, observed)?;
    deliver_dispatch_batch(dispatch_batch, ctx, timeouts, &mut report)?;
    Ok((report, next_deferred_release_unix))
}

fn dispatch_poll_alerts_with_schedule(
    ctx: &PollAlertContext<'_>,
    outcome: &PollOutcome,
) -> Result<(DispatchReport, Option<u64>)> {
    let events: Vec<AlertEvent> = outcome
        .new_transitions
        .iter()
        .map(alert_event_from_transition)
        .chain(
            outcome
                .new_session_transitions
                .iter()
                .map(alert_event_from_session_transition),
        )
        .collect();
    let quiet = QuietHoursConfig {
        enabled: ctx.config.quiet_hours.enabled && ctx.local_minute.is_some(),
        ..ctx.config.quiet_hours.clone()
    };
    let effective_sinks = sinks_for_poll(&ctx.config.notifications, ctx.desktop);
    let dispatch_ctx = DispatchContext {
        state_dir: ctx.state_dir,
        sinks: &effective_sinks,
        quiet: &quiet,
        minute_of_day: ctx.local_minute.unwrap_or(0),
        now_unix: outcome.snapshot.generated_at_unix,
        wake_coalesce: outcome.snapshot.coalesced_wake_events > 0,
        bins: ctx.bins,
    };
    dispatch_alerts_inner(
        &dispatch_ctx,
        &events,
        &ObservedStates::from_snapshot(&outcome.snapshot),
        SinkTimeouts::default(),
    )
}

/// Sends the alerts of one poll through [`dispatch_alerts`]: the job and
/// cluster sign-in transitions the poll newly detected, plus earlier alerts
/// that were held back and can be delivered now.
pub fn dispatch_poll_alerts(
    ctx: &PollAlertContext<'_>,
    outcome: &PollOutcome,
) -> Result<DispatchReport> {
    let (report, _) = dispatch_poll_alerts_with_schedule(ctx, outcome)?;
    Ok(report)
}

fn merge_pending_job_transitions(
    pending: &[AlertTransition],
    new: &[AlertTransition],
    now_unix: u64,
) -> Vec<AlertTransition> {
    let mut out = Vec::new();
    for t in pending.iter().chain(new.iter()) {
        if now_unix.saturating_sub(t.at_unix) >= TRANSITION_RETENTION_SECONDS {
            continue;
        }
        let cluster = t.cluster_key();
        let dup = out.iter().any(|existing: &AlertTransition| {
            existing.cluster_key() == cluster
                && existing.job_id == t.job_id
                && existing.kind == t.kind
                && existing.at_unix == t.at_unix
        });
        if !dup {
            out.push(t.clone());
        }
    }
    if out.len() > MAX_PENDING_TRANSITIONS {
        let drop_n = out.len() - MAX_PENDING_TRANSITIONS;
        out.drain(0..drop_n);
    }
    out
}

fn merge_pending_session_transitions(
    pending: &[SessionTransition],
    new: &[SessionTransition],
    now_unix: u64,
) -> Vec<SessionTransition> {
    let mut out = Vec::new();
    for s in pending.iter().chain(new.iter()) {
        if now_unix.saturating_sub(s.at_unix) >= TRANSITION_RETENTION_SECONDS {
            continue;
        }
        let dup = out.iter().any(|existing: &SessionTransition| {
            existing.profile == s.profile
                && existing.login_host == s.login_host
                && existing.kind == s.kind
                && existing.at_unix == s.at_unix
        });
        if !dup {
            out.push(s.clone());
        }
    }
    if out.len() > MAX_PENDING_TRANSITIONS {
        let drop_n = out.len() - MAX_PENDING_TRANSITIONS;
        out.drain(0..drop_n);
    }
    out
}

/// Dispatches the alerts of one poll (see [`dispatch_poll_alerts`]) and
/// records the alerts the ledger released as `banner_alerts` (plus any
/// `next_deferred_release_unix` wake-up timestamp) in `outcome.snapshot` and
/// `snapshot.json` under an exclusive [`StateLock`].
pub fn dispatch_and_record_poll_alerts(
    ctx: &PollAlertContext<'_>,
    outcome: &mut PollOutcome,
) -> Result<DispatchReport> {
    let lock = StateLock::acquire(ctx.state_dir)?;
    dispatch_and_record_poll_alerts_with_lock(ctx, outcome, &lock)
}

/// Same as [`dispatch_and_record_poll_alerts`], reusing an already-held
/// [`StateLock`] from the caller (such as `hpc-compose-bar poll`).
///
/// Persists `banner_alerts` (and any updated `next_deferred_release_unix`) to
/// `snapshot.json` BEFORE invoking slow external webhook/command sinks
/// (`tmux`, `notify-send`, `ntfy`, `shell_hook`) whenever the macOS desktop
/// sink is not taking the alert directly, so a process kill mid-sink can never
/// permanently drop banner alerts after their ledger keys were recorded.
pub fn dispatch_and_record_poll_alerts_with_lock(
    ctx: &PollAlertContext<'_>,
    outcome: &mut PollOutcome,
    _lock: &StateLock,
) -> Result<DispatchReport> {
    let PollAlertContext {
        config,
        state_dir,
        local_minute,
        desktop,
        bins,
    } = *ctx;
    let now_unix = outcome.snapshot.generated_at_unix;
    let mut seen = load_seen_state(state_dir);
    let combined_jobs = merge_pending_job_transitions(
        &seen.pending_transitions,
        &outcome.new_transitions,
        now_unix,
    );
    let combined_sessions = merge_pending_session_transitions(
        &seen.pending_session_transitions,
        &outcome.new_session_transitions,
        now_unix,
    );
    let events: Vec<AlertEvent> = combined_jobs
        .iter()
        .map(alert_event_from_transition)
        .chain(
            combined_sessions
                .iter()
                .map(alert_event_from_session_transition),
        )
        .collect();
    let quiet = QuietHoursConfig {
        enabled: config.quiet_hours.enabled && local_minute.is_some(),
        ..config.quiet_hours.clone()
    };
    let effective_sinks = sinks_for_poll(&config.notifications, desktop);
    let observed = ObservedStates::from_snapshot(&outcome.snapshot);
    let dispatch_ctx = DispatchContext {
        state_dir,
        sinks: &effective_sinks,
        quiet: &quiet,
        minute_of_day: local_minute.unwrap_or(0),
        now_unix,
        wake_coalesce: outcome.snapshot.coalesced_wake_events > 0,
        bins,
    };

    let PreparedDispatch {
        batch: dispatch_batch,
        mut report,
        next_deferred_release_unix: next_deferred,
    } = match prepare_dispatch_batch(&dispatch_ctx, &events, &observed) {
        Ok(res) => res,
        Err(err) => {
            if !combined_jobs.is_empty() || !combined_sessions.is_empty() {
                seen.pending_transitions = combined_jobs;
                seen.pending_session_transitions = combined_sessions;
                let _ = save_seen_state(state_dir, &seen);
            }
            return Err(err);
        }
    };

    if !seen.pending_transitions.is_empty() || !seen.pending_session_transitions.is_empty() {
        seen.pending_transitions.clear();
        seen.pending_session_transitions.clear();
        let _ = save_seen_state(state_dir, &seen);
    }

    let earlier_alerts = outcome.snapshot.banner_alerts.clone();
    let earlier_schedule = outcome.snapshot.next_deferred_release_unix;
    let schedule_changed = earlier_schedule != next_deferred;

    // Persist `banner_alerts` and deferred-release schedule to `snapshot.json`
    // BEFORE running slow external sinks when the macOS desktop sink is off.
    let pre_sink_alerts = if !effective_sinks.macos {
        pre_sink_banner_alerts(&dispatch_batch, now_unix)
    } else {
        Vec::new()
    };
    let mut wrote_pre_sink = false;
    let mut pre_sink_write_err: Option<anyhow::Error> = None;
    if (!pre_sink_alerts.is_empty() || schedule_changed) && !effective_sinks.macos {
        let snapshot = &mut outcome.snapshot;
        if !pre_sink_alerts.is_empty() {
            snapshot.banner_alerts =
                retain_banner_alerts(&pre_sink_alerts, &earlier_alerts, now_unix);
        }
        snapshot.next_deferred_release_unix = next_deferred;
        match write_snapshot_atomic(state_dir, snapshot) {
            Ok(()) => wrote_pre_sink = true,
            Err(err) => {
                snapshot.banner_alerts = earlier_alerts.clone();
                snapshot.next_deferred_release_unix = earlier_schedule;
                pre_sink_write_err = Some(err);
            }
        }
    }

    deliver_dispatch_batch(
        dispatch_batch,
        &dispatch_ctx,
        SinkTimeouts::default(),
        &mut report,
    )?;

    let alerts_changed = !report.released_alerts.is_empty();
    let need_final_write = if wrote_pre_sink {
        report.released_alerts != pre_sink_alerts
    } else {
        alerts_changed || schedule_changed
    };
    if need_final_write {
        let snapshot = &mut outcome.snapshot;
        if alerts_changed {
            snapshot.banner_alerts =
                retain_banner_alerts(&report.released_alerts, &earlier_alerts, now_unix);
        } else {
            snapshot.banner_alerts = earlier_alerts.clone();
        }
        snapshot.next_deferred_release_unix = next_deferred;
        if let Err(err) = write_snapshot_atomic(state_dir, snapshot) {
            snapshot.banner_alerts = earlier_alerts;
            snapshot.next_deferred_release_unix = earlier_schedule;
            return Err(
                err.context("the alerts were sent, but snapshot.json could not record them")
            );
        }
    } else if let Some(err) = pre_sink_write_err {
        return Err(err.context("the alerts were sent, but snapshot.json could not record them"));
    }

    Ok(report)
}
