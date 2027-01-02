//! Status, resource evidence, alerts, phase strips, and tracked-job strip.

mod attention;
mod gauges;
mod jobs_strip;
mod phases;

#[cfg(test)]
pub(super) use self::attention::factual_service_counts;
pub(super) use self::attention::{
    attention_row_shows_error, failure_advice_rows, header_attention_row,
};
pub(super) use self::gauges::{
    evidence_note, evidence_value, fallback_terminal_summary_evidence, format_energy_compact,
    header_gauge_row, headline_segments,
};
pub(super) use self::jobs_strip::render_jobs_strip;
pub(super) use self::phases::{header_status_row, render_phase_strip};

use super::charts::sampler_interval_seconds;
use super::liveness::{LivenessBadge, LivenessState};
use super::model::{COMPACT_ATTENTION_MIN_HEIGHT, WatchFrameModel};
use super::sampler::DEFAULT_SAMPLER_INTERVAL_SECONDS;
use super::telemetry::TelemetryTickSample;
use super::text::{fit_line, sanitize_plain_text, visible_width};
use super::widgets::{Glyphs, compose_left_right, format_compact_duration};
use crate::job::observations::{JobState, format_walltime_duration};
use std::path::Path;

/// Scheduler data older than this shows the header badge as delayed. It sits
/// above the slowest explicit refresh (60 s) so a slow cadence never flickers.
const DATA_DELAYED_AFTER_SECONDS: u64 = 90;
/// A running job whose newest sampler row is this old has stale metrics.
pub(super) const METRICS_STALE_AFTER_SECONDS: u64 = 60;

fn compose_file_label(path: &Path) -> String {
    let file = path
        .file_name()
        .map(|name| sanitize_plain_text(&name.to_string_lossy()).into_owned())
        .unwrap_or_else(|| sanitize_plain_text(&path.display().to_string()).into_owned());
    match path
        .parent()
        .and_then(Path::file_name)
        .map(|name| sanitize_plain_text(&name.to_string_lossy()).into_owned())
    {
        Some(parent) if !parent.is_empty() => format!("{parent}/{file}"),
        _ => file,
    }
}

/// Seconds shown next to the scheduler state in the header, when meaningful.
///
/// Once the job has started this is the time since the snapshot's resolved
/// job start ([`PsSnapshot::job_started_at_unix`]), the same start the
/// walltime gauge counts from, so queue time is never included. It is never
/// clamped to the walltime limit: a job still running past its limit shows
/// how long it has really run. A job that has not started yet (queued, or
/// submitted and not visible to the scheduler or the local runtime yet)
/// shows the time since submission instead. A job in any other state whose
/// start is not known shows nothing rather than a number that silently
/// includes its queue time.
pub(super) fn job_elapsed_seconds(m: &WatchFrameModel<'_>) -> Option<u64> {
    if m.snapshot.scheduler.terminal {
        return None;
    }
    let started = match m.snapshot.job_started_at_unix {
        Some(started) => started,
        // The gauge's progress counts from the same resolved start.
        None if m.walltime_progress.is_some() => {
            return m.walltime_progress.map(|progress| progress.elapsed_seconds);
        }
        None => {
            let state = JobState::parse(&m.snapshot.scheduler.state);
            let waiting_to_start = state.is_queued()
                || matches!(
                    state,
                    JobState::WaitingForScheduler | JobState::WaitingForLocalRuntime
                );
            if !waiting_to_start {
                return None;
            }
            m.snapshot.record.submitted_at
        }
    };
    (started > 0 && m.now >= started).then(|| m.now - started)
}

pub(super) fn header_title_row(
    m: &WatchFrameModel<'_>,
    g: &Glyphs,
    width: usize,
    height: usize,
) -> String {
    let style = &m.style;
    let sep = style.muted(g.vbar);
    let state = sanitize_plain_text(&m.snapshot.scheduler.state);
    let job_id = sanitize_plain_text(&m.snapshot.record.job_id);
    let chip = match job_elapsed_seconds(m).filter(|_| !m.archive_mode || m.replay_badge.is_some())
    {
        Some(seconds) => format!("[{state} {}]", format_walltime_duration(seconds)),
        None => format!("[{state}]"),
    };
    let mut tail = format!("job {job_id} {sep} {}", style.scheduler_state(&chip),);
    if m.readonly && !m.archive_mode {
        tail.push_str(&format!(" {}", style.muted("[RO]")));
    }
    if height < COMPACT_ATTENTION_MIN_HEIGHT {
        let alerts = attention::collect_attention_alert_count(m);
        if alerts > 0 {
            tail.push_str(&format!(
                " {}",
                style.warning(&format!("{}{alerts}", g.warn))
            ));
        }
    }
    let compose_label = compose_file_label(&m.snapshot.record.compose_file);
    let full_left = format!(
        "{} {sep} {} {sep} {tail}",
        style.heading("hpc-compose"),
        compose_label,
    );
    let right = data_state_badge(m, g);
    let right_w = visible_width(&right);
    let tail_w = visible_width(&tail);
    let full_w = visible_width(&full_left);
    if right_w > 0 && full_w + 1 + right_w <= width {
        return compose_left_right(&full_left, &right, width);
    }
    if right_w > 0 && tail_w + 1 + right_w <= width {
        // Shrink compose_file / drop heading before dropping right badges or truncating job ID.
        let left_budget = width - right_w - 1;
        let compact = format!("{compose_label} {sep} {tail}");
        if visible_width(&compact) <= left_budget {
            return compose_left_right(&compact, &right, width);
        }
        return compose_left_right(&tail, &right, width);
    }
    if full_w <= width {
        return fit_line(&full_left, width);
    }
    let compact = format!("{compose_label} {sep} {tail}");
    if visible_width(&compact) <= width {
        return fit_line(&compact, width);
    }
    fit_line(&tail, width)
}

/// Plain text of a scheduler liveness badge, such as `squeue ✓ 2s`.
pub(super) fn liveness_text(badge: &LivenessBadge, g: &Glyphs) -> String {
    match &badge.state {
        LivenessState::Ok { age_seconds } => format!("{} {} {age_seconds}s", badge.label, g.ok),
        LivenessState::Busy { seconds } => format!("{} {} {seconds}s", badge.label, g.busy),
        LivenessState::Failed { reason } => format!("{} {} {reason}", badge.label, g.fail),
        LivenessState::Waiting => format!("{} {}", badge.label, g.busy),
    }
}

/// Header badge saying how current the shown data is: live, delayed (with
/// the reason when a refresh failed), final once the job ended, or an
/// offline archive replay.
pub(super) fn data_state_badge(m: &WatchFrameModel<'_>, g: &Glyphs) -> String {
    let style = &m.style;
    if m.archive_mode {
        if let Some(replay) = m.replay_badge.as_ref() {
            let icon = if replay.playing { g.replay } else { "||" };
            let label = if replay.playing { "REPLAY" } else { "PAUSED" };
            return style.info(&format!(
                "{icon} {label} {} {}",
                g.dot,
                replay.summary_text(g.dot)
            ));
        }
        return style.info(&format!("{} ARCHIVE {} offline replay", g.replay, g.dot));
    }
    let delayed =
        |detail: String| style.warning(&format!("{} DELAYED {} {detail}", g.delayed, g.dot));
    let age = m.status.liveness.and_then(|badge| badge.data_age_seconds);
    if let Some(badge) = m
        .status
        .liveness
        .filter(|badge| matches!(badge.state, LivenessState::Failed { .. }))
    {
        let mut detail = age
            .map(|age| format!("{} {} ", format_compact_duration(age), g.dot))
            .unwrap_or_default();
        detail.push_str(&liveness_text(badge, g));
        return delayed(detail);
    }
    // The newest runtime-state read failed: the services shown are older.
    if let Some(age) = m.status.state_age_seconds {
        return delayed(format!(
            "state {} old {} read failed",
            format_compact_duration(age),
            g.dot
        ));
    }
    if m.snapshot.scheduler.terminal {
        let outcome = if m.snapshot.scheduler.failed {
            "failed"
        } else {
            "completed"
        };
        return style.muted(&format!("{} FINAL {} {outcome}", g.final_state, g.dot));
    }
    let age = match m.status.liveness.map(|badge| &badge.state) {
        Some(LivenessState::Waiting) | None => {
            return delayed(format!(
                "waiting for {}",
                m.status.liveness.map_or("state", |badge| badge.label)
            ));
        }
        Some(LivenessState::Ok { age_seconds }) => Some(*age_seconds),
        // A probe in flight: judge by the age of the last good refresh.
        Some(_) => age,
    };
    match age {
        Some(age) if age < DATA_DELAYED_AFTER_SECONDS => {
            let metrics = metrics_age_seconds(m);
            if let Some(stale) = metrics.filter(|age| *age >= METRICS_STALE_AFTER_SECONDS) {
                return delayed(format!("metrics {}", format_compact_duration(stale)));
            }
            // The scheduler can be current while the collector lags: state
            // both ages instead of calling the readings current.
            if let Some(behind) = metrics.filter(|age| *age > metrics_current_limit(m)) {
                return style.warning(&format!(
                    "{} LIVE {} state {} ago {} metrics {} old",
                    g.live,
                    g.dot,
                    format_compact_duration(age),
                    g.dot,
                    format_compact_duration(behind)
                ));
            }
            style.success(&format!(
                "{} LIVE {} updated {} ago",
                g.live,
                g.dot,
                format_compact_duration(age)
            ))
        }
        Some(age) => delayed(format_compact_duration(age)),
        None => delayed(g.busy.to_string()),
    }
}

/// Seconds since the newest telemetry reading (a stats refresh or a sampler
/// tick) of a running job; `None` without one or once the job ended.
pub(super) fn metrics_age_seconds(m: &WatchFrameModel<'_>) -> Option<u64> {
    if m.archive_mode || m.telemetry.finished.is_some() || m.snapshot.scheduler.terminal {
        return None;
    }
    let refresh = m.telemetry.current.and_then(|telemetry| {
        telemetry
            .sampled_at
            .map(|at| m.now.saturating_sub(at))
            .or(telemetry.sample_age_seconds)
    });
    let tick = m
        .telemetry
        .recent
        .iter()
        .rev()
        .filter(|tick| !tick.is_gap())
        .find_map(TelemetryTickSample::newest_at)
        .map(|at| m.now.saturating_sub(at));
    match (refresh, tick) {
        (Some(refresh), Some(tick)) => Some(refresh.min(tick)),
        (refresh, tick) => refresh.or(tick),
    }
}

/// Readings at most this old are current: two sampler intervals, the rule
/// the charts' `now` column uses, so header and plot agree.
pub(super) fn metrics_current_limit(m: &WatchFrameModel<'_>) -> u64 {
    sampler_interval_seconds(m)
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS)
        .max(1)
        .saturating_mul(2)
}
