//! Live phase strip reconstruction for `status`/`watch`/replay and phase-aware
//! watchdog suppression context extraction.

use std::path::Path;

use crate::job::events::{JobEvent, JobEventsQuery, load_job_events_bounded};
use crate::job::model::SubmissionRecord;
use crate::spec::{DEFAULT_PHASE_TRACK, PhaseIdleResource, PhaseSpec};

use super::intervals::merge_intervals;
use super::timeline::{
    DeclaredTimeline, reconstruct_declared_timeline, reconstruct_declared_timeline_at,
};
use super::{
    LivePhaseOverlayItem, LivePhaseStrip, LivePhaseStripItem, LivePhaseStripItemState,
    MainPhaseWatchdogInterval, PhaseAttentionSignals, PhaseWatchdogContext,
    load_declared_phases_for_record,
};

/// Builds the lightweight live phase strip and phase attention signals for
/// `status` and `watch`, loading `events.jsonl` bounded by `archive_boundary`.
#[cfg(test)]
#[must_use]
pub(super) fn build_live_phase_strip_bounded(
    spec_path: Option<&Path>,
    record: &SubmissionRecord,
    archive_boundary: Option<&Path>,
    archive_mode: bool,
    now_unix: u64,
    terminal: bool,
    terminal_end_unix: Option<u64>,
) -> (Option<LivePhaseStrip>, PhaseAttentionSignals) {
    let events_report =
        load_job_events_bounded(record, &JobEventsQuery::default(), archive_boundary).ok();
    let events = events_report
        .as_ref()
        .map(|r| r.events.as_slice())
        .unwrap_or(&[]);
    build_live_phase_strip_from_events(
        spec_path,
        record,
        events,
        archive_mode,
        now_unix,
        terminal,
        terminal_end_unix,
    )
}

/// Builds the lightweight live phase strip and phase attention signals from
/// already-loaded job events (avoiding a second full `events.jsonl` parse in
/// `status`). Terminal and `archive_mode` runs freeze observation time at
/// `terminal_end_unix` (or the recorded `job.finished`/last event timestamp)
/// instead of advancing with live wall-clock `now_unix`.
#[must_use]
pub(in crate::job) fn build_live_phase_strip_from_events(
    spec_path: Option<&Path>,
    record: &SubmissionRecord,
    events: &[JobEvent],
    archive_mode: bool,
    now_unix: u64,
    terminal: bool,
    terminal_end_unix: Option<u64>,
) -> (Option<LivePhaseStrip>, PhaseAttentionSignals) {
    let declared = load_declared_phases_for_record(spec_path, record, archive_mode);
    let has_phase_events = events.iter().any(|e| e.kind.starts_with("phase."));
    if declared.is_empty() && !has_phase_events {
        return (None, PhaseAttentionSignals::default());
    }

    let obs_end = if terminal || archive_mode {
        terminal_end_unix
            .or_else(|| {
                events
                    .iter()
                    .filter(|e| e.kind == "job.finished")
                    .map(|e| e.ts_unix)
                    .max()
            })
            .or_else(|| events.iter().map(|e| e.ts_unix).max())
            .unwrap_or(0)
    } else {
        now_unix
    };

    let timeline = reconstruct_declared_timeline(&declared, events, obs_end, terminal);
    let (strip, signals) = live_phase_strip_and_signals_from_timeline(&timeline, obs_end);
    (Some(strip), signals)
}

/// Reconstructs the live or replay [`LivePhaseStrip`] as of `cursor_unix`
/// (optionally filtered to one requeue `attempt`), sharing the exact same
/// timeline state machine as [`build_live_phase_strip_from_events`].
///
/// Event-only phases appearing anywhere in `events` for the selected attempt
/// are pre-seeded so upcoming phases render as [`LivePhaseStripItemState::Pending`]
/// before they are entered during DVR replay.
#[must_use]
pub(crate) fn reconstruct_phase_strip(
    declared: &[PhaseSpec],
    events: &[JobEvent],
    attempt: Option<u32>,
    cursor_unix: u64,
    terminal: bool,
) -> Option<LivePhaseStrip> {
    let has_any_phase_events = events.iter().any(|ev| ev.kind.starts_with("phase."));
    if declared.is_empty() && !has_any_phase_events {
        return None;
    }
    let timeline = reconstruct_declared_timeline_at(
        declared,
        events,
        attempt,
        Some(cursor_unix),
        cursor_unix,
        terminal,
    );
    let (strip, _) = live_phase_strip_and_signals_from_timeline(&timeline, cursor_unix);
    Some(strip)
}

pub(super) fn live_phase_strip_and_signals_from_timeline(
    timeline: &DeclaredTimeline,
    obs_end: u64,
) -> (LivePhaseStrip, PhaseAttentionSignals) {
    let mut main_phases = Vec::new();
    let mut active_overlays = Vec::new();
    let mut signals = PhaseAttentionSignals::default();

    for entry in &timeline.entries {
        if entry.too_short
            && let (Some(min_s), Some(elapsed)) = (entry.min_seconds, entry.too_short_elapsed)
        {
            signals
                .too_short_phases
                .push((entry.name.clone(), elapsed, min_s));
        }
        if entry.active && entry.current_overrun {
            let elapsed = entry
                .active_entered_at
                .map(|start| obs_end.saturating_sub(start))
                .unwrap_or(0);
            signals.active_overruns.push((
                entry.name.clone(),
                entry.track.clone(),
                elapsed,
                entry.warn_after_seconds,
            ));
        }

        if entry.track == DEFAULT_PHASE_TRACK {
            let state = if entry.active && entry.current_overrun {
                LivePhaseStripItemState::Overrun
            } else if entry.active {
                LivePhaseStripItemState::Active
            } else if entry.iteration_count > 0 && entry.overrun {
                LivePhaseStripItemState::CompletedOverrun
            } else if entry.iteration_count > 0 {
                LivePhaseStripItemState::Completed
            } else {
                LivePhaseStripItemState::Pending
            };
            let elapsed_seconds = if entry.active {
                entry
                    .active_entered_at
                    .map(|start| obs_end.saturating_sub(start))
            } else if entry.iteration_count > 0 {
                Some(entry.total_duration_seconds())
            } else {
                None
            };
            main_phases.push(LivePhaseStripItem {
                name: entry.name.clone(),
                state,
                iteration: entry.iteration_count,
                expected_count: entry.expect_count,
                elapsed_seconds,
                expect_seconds: entry.expect_seconds,
                warn_after_seconds: entry.warn_after_seconds,
            });
        } else if entry.active {
            let elapsed_seconds = entry
                .active_entered_at
                .map(|start| obs_end.saturating_sub(start))
                .unwrap_or(0);
            active_overlays.push(LivePhaseOverlayItem {
                track: entry.track.clone(),
                name: entry.name.clone(),
                elapsed_seconds,
                overrun: entry.current_overrun,
            });
        }
    }

    (
        LivePhaseStrip {
            main_phases,
            active_overlays,
        },
        signals,
    )
}

/// Builds phase-aware watchdog clipping and `expect_idle` suppression context.
#[cfg(test)]
#[must_use]
pub(super) fn build_phase_watchdog_context(
    spec_path: &Path,
    record: &SubmissionRecord,
    now_unix: u64,
) -> PhaseWatchdogContext {
    build_phase_watchdog_context_bounded(spec_path, record, now_unix, None, false)
}

/// Builds phase-aware watchdog clipping and `expect_idle` suppression context
/// bounded by an optional canonical archive root.
#[must_use]
pub(in crate::job) fn build_phase_watchdog_context_bounded(
    spec_path: &Path,
    record: &SubmissionRecord,
    now_unix: u64,
    archive_boundary: Option<&Path>,
    archive_mode: bool,
) -> PhaseWatchdogContext {
    let declared = load_declared_phases_for_record(Some(spec_path), record, archive_mode);
    if declared.is_empty() {
        return PhaseWatchdogContext::default();
    }
    let events_report =
        load_job_events_bounded(record, &JobEventsQuery::default(), archive_boundary).ok();
    let events = events_report
        .as_ref()
        .map(|r| r.events.as_slice())
        .unwrap_or(&[]);
    phase_watchdog_context(&declared, now_unix, events)
}

pub(in crate::job) fn build_phase_watchdog_context_from_events(
    spec_path: &Path,
    record: &SubmissionRecord,
    now_unix: u64,
    archive_mode: bool,
    events: &[JobEvent],
) -> PhaseWatchdogContext {
    let declared = load_declared_phases_for_record(Some(spec_path), record, archive_mode);
    phase_watchdog_context(&declared, now_unix, events)
}

fn phase_watchdog_context(
    declared: &[PhaseSpec],
    now_unix: u64,
    events: &[JobEvent],
) -> PhaseWatchdogContext {
    let timeline = reconstruct_declared_timeline(declared, events, now_unix, false);

    let mut gpu_intervals = Vec::new();
    let mut cpu_intervals = Vec::new();
    let mut main_phase_intervals = Vec::new();
    let mut active_expect_idle_gpu_phase = None;
    let mut active_expect_idle_cpu_phase = None;
    let mut active_main_phase_entered_at = None;
    let mut active_watchdog_override = None;

    for entry in &timeline.entries {
        let expects_gpu = entry.expect_idle.contains(&PhaseIdleResource::Gpu);
        let expects_cpu = entry.expect_idle.contains(&PhaseIdleResource::Cpu);
        for (idx, &(s, e)) in entry.intervals.iter().enumerate() {
            if expects_gpu {
                gpu_intervals.push((s, e));
            }
            if expects_cpu {
                cpu_intervals.push((s, e));
            }
            if entry.track == DEFAULT_PHASE_TRACK {
                let is_open = entry.active
                    && entry.active_entered_at == Some(s)
                    && idx + 1 == entry.intervals.len();
                main_phase_intervals.push(MainPhaseWatchdogInterval {
                    start: s,
                    end: e,
                    open: is_open,
                    watchdog: entry.watchdog.clone(),
                });
            }
        }
        if entry.active {
            if expects_gpu && active_expect_idle_gpu_phase.is_none() {
                active_expect_idle_gpu_phase = Some(entry.name.clone());
            }
            if expects_cpu && active_expect_idle_cpu_phase.is_none() {
                active_expect_idle_cpu_phase = Some(entry.name.clone());
            }
            if entry.track == DEFAULT_PHASE_TRACK {
                active_main_phase_entered_at = entry.active_entered_at;
                active_watchdog_override = entry.watchdog.clone();
            }
        }
    }
    main_phase_intervals.sort_by_key(|interval| (interval.start, interval.end));

    PhaseWatchdogContext {
        expect_idle_gpu_intervals: merge_intervals(&gpu_intervals),
        expect_idle_cpu_intervals: merge_intervals(&cpu_intervals),
        active_expect_idle_gpu_phase,
        active_expect_idle_cpu_phase,
        active_main_phase_entered_at,
        active_watchdog_override,
        main_phase_intervals,
    }
}
