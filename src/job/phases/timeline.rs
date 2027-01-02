//! Declared and canonical phase timeline reconstruction and job boundary
//! resolution.

use std::collections::BTreeMap;

use crate::job::events::JobEvent;
use crate::job::runtime_state::StopReason;
use crate::job::sampler_protocol::RecordedTelemetry;
use crate::job::telemetry_summary::{all_services_ready_at, readiness_never_completed};
use crate::spec::{DEFAULT_PHASE_TRACK, PhaseIdleResource, PhaseSpec, PhaseWatchdogOverride};
use crate::time_util::parse_rfc3339_utc_unix;

use super::PhaseObservationInput;
use super::intervals::merge_intervals;

#[derive(Debug, Default)]
pub(super) struct ResolvedJobBounds {
    pub(super) submitted_at: Option<u64>,
    pub(super) alloc_start: Option<u64>,
    pub(super) ready_at: Option<u64>,
    /// A service with a readiness probe never reported ready: the whole
    /// observed run is startup, and no workload phase begins.
    pub(super) startup_incomplete: bool,
    pub(super) teardown_start: Option<u64>,
    pub(super) last_observed_ts: Option<u64>,
    pub(super) job_end: Option<u64>,
}

pub(super) fn resolve_job_bounds(input: &PhaseObservationInput<'_>) -> ResolvedJobBounds {
    let record = input.record;
    let runtime_state = input.runtime_state;
    let host_facts = input.host_facts;
    let (scheduler_start_unix, scheduler_end_unix) = input.scheduler_bounds;
    let events = input.events;
    let RecordedTelemetry {
        meta,
        gpu_rows,
        cpu_rows,
        coverage_events,
        ..
    } = input.view.samples;
    let meta = meta.as_ref();
    let submitted_at = (record.submitted_at > 0).then_some(record.submitted_at);

    let min_started = runtime_state
        .and_then(|s| s.services.iter().filter_map(|svc| svc.started_at).min())
        .or_else(|| runtime_state.and_then(|s| s.job_started_at))
        .or(scheduler_start_unix);

    let first_telemetry_ts = coverage_events
        .iter()
        .map(|e| e.ts)
        .chain(
            gpu_rows
                .iter()
                .filter_map(|r| parse_rfc3339_utc_unix(&r.sampled_at)),
        )
        .chain(
            cpu_rows
                .iter()
                .filter_map(|r| r.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix)),
        )
        .min();

    let last_observed_ts = coverage_events
        .iter()
        .map(|e| e.ts)
        .chain(
            gpu_rows
                .iter()
                .filter_map(|r| parse_rfc3339_utc_unix(&r.sampled_at)),
        )
        .chain(
            cpu_rows
                .iter()
                .filter_map(|r| r.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix)),
        )
        .chain(meta.into_iter().flat_map(|m| {
            m.collectors
                .iter()
                .filter_map(|c| c.last_sampled_at.as_deref())
                .filter_map(parse_rfc3339_utc_unix)
        }))
        .max();

    let alloc_start = scheduler_start_unix
        .or_else(|| host_facts.and_then(|f| f.captured_at_unix))
        .or(min_started)
        .or(first_telemetry_ts);

    let max_service_finished = runtime_state.and_then(|s| {
        let all_finished =
            !s.services.is_empty() && s.services.iter().all(|svc| svc.finished_at.is_some());
        all_finished.then(|| s.services.iter().filter_map(|svc| svc.finished_at).max())?
    });

    let job_end = [
        runtime_state.and_then(|s| s.job_finished_at),
        max_service_finished,
        scheduler_end_unix,
    ]
    .into_iter()
    .flatten()
    .max()
    .or(last_observed_ts)
    .or_else(|| runtime_state.and_then(|s| s.updated_at_unix));

    // A service with a readiness probe that never reported ready means the
    // run never left its startup: no moment can be named "all ready".
    let startup_incomplete = runtime_state.is_some_and(readiness_never_completed);
    let ready_at = if startup_incomplete {
        None
    } else {
        runtime_state
            .and_then(all_services_ready_at)
            .or(min_started)
            .or(alloc_start)
    };

    let teardown_from_events = events
        .iter()
        .filter(|e| {
            matches!(
                e.kind.as_str(),
                "job.complete_on_triggered" | "job.graceful_stop_requested" | "job.signal_received"
            )
        })
        .map(|e| e.ts_unix)
        .min();

    let teardown_from_state = runtime_state.and_then(|s| {
        let has_companion_stop = s.services.iter().any(|svc| {
            matches!(
                svc.stop_reason,
                Some(StopReason::CompletedTrigger | StopReason::GracefulStop | StopReason::Cleanup)
            )
        });
        if has_companion_stop {
            s.services
                .iter()
                .filter(|svc| svc.stop_reason.is_none())
                .filter_map(|svc| svc.finished_at)
                .max()
        } else {
            max_service_finished
        }
    });

    let teardown_start = teardown_from_events.or(teardown_from_state);

    ResolvedJobBounds {
        submitted_at,
        alloc_start,
        ready_at,
        startup_incomplete,
        teardown_start,
        last_observed_ts,
        job_end,
    }
}

#[derive(Debug, Clone)]
pub(super) struct DeclaredPhaseEntry {
    pub(super) name: String,
    pub(super) track: String,
    pub(super) intervals: Vec<(u64, u64)>,
    pub(super) iteration_count: u32,
    pub(super) expect_count: Option<u32>,
    pub(super) active: bool,
    pub(super) active_entered_at: Option<u64>,
    /// Historical flag: true if any completed or active iteration overran `warn_after_seconds`.
    pub(super) overrun: bool,
    /// Current-iteration flag: reset on every `phase.entered` so a new iteration of a
    /// repeating phase does not inherit a prior iteration's active overrun warning.
    pub(super) current_overrun: bool,
    pub(super) too_short: bool,
    pub(super) too_short_elapsed: Option<u64>,
    pub(super) expect_seconds: Option<u64>,
    pub(super) warn_after_seconds: Option<u64>,
    pub(super) min_seconds: Option<u64>,
    pub(super) expect_idle: Vec<PhaseIdleResource>,
    pub(super) watchdog: Option<PhaseWatchdogOverride>,
    pub(super) earliest_not_before: Option<u64>,
    pub(super) max_boundary_uncertainty: u64,
}

impl DeclaredPhaseEntry {
    pub(super) fn total_duration_seconds(&self) -> u64 {
        self.intervals
            .iter()
            .map(|&(s, e)| e.saturating_sub(s))
            .sum()
    }
}

pub(super) struct DeclaredTimeline {
    pub(super) entries: Vec<DeclaredPhaseEntry>,
}

pub(super) fn reconstruct_declared_timeline(
    declared: &[PhaseSpec],
    events: &[JobEvent],
    obs_end: u64,
    terminal: bool,
) -> DeclaredTimeline {
    reconstruct_declared_timeline_at(declared, events, None, None, obs_end, terminal)
}

pub(super) fn reconstruct_declared_timeline_at(
    declared: &[PhaseSpec],
    events: &[JobEvent],
    attempt: Option<u32>,
    cursor_unix: Option<u64>,
    obs_end: u64,
    terminal: bool,
) -> DeclaredTimeline {
    let mut entries: Vec<DeclaredPhaseEntry> = declared
        .iter()
        .map(|spec| DeclaredPhaseEntry {
            name: spec.name.clone(),
            track: spec.effective_track().to_string(),
            intervals: Vec::new(),
            iteration_count: 0,
            expect_count: spec.expect_count,
            active: false,
            active_entered_at: None,
            overrun: false,
            current_overrun: false,
            too_short: false,
            too_short_elapsed: None,
            expect_seconds: spec.expect_seconds(),
            warn_after_seconds: spec.warn_after_seconds(),
            min_seconds: spec.min_seconds(),
            expect_idle: spec.expect_idle.clone(),
            watchdog: spec.watchdog.clone(),
            earliest_not_before: None,
            max_boundary_uncertainty: 0,
        })
        .collect();

    let mut index_by_name: BTreeMap<String, usize> = entries
        .iter()
        .enumerate()
        .map(|(i, e)| (e.name.clone(), i))
        .collect();

    let seed_event_phase =
        |ev: &JobEvent,
         entries: &mut Vec<DeclaredPhaseEntry>,
         index_by_name: &mut BTreeMap<String, usize>| {
            let phase_name = ev.phase.as_deref()?;
            if let Some(&existing) = index_by_name.get(phase_name) {
                return Some(existing);
            }
            let track = ev
                .track
                .as_deref()
                .unwrap_or(DEFAULT_PHASE_TRACK)
                .to_string();
            let new_idx = entries.len();
            entries.push(DeclaredPhaseEntry {
                name: phase_name.to_string(),
                track,
                intervals: Vec::new(),
                iteration_count: 0,
                expect_count: None,
                active: false,
                active_entered_at: None,
                overrun: false,
                current_overrun: false,
                too_short: false,
                too_short_elapsed: None,
                expect_seconds: None,
                warn_after_seconds: ev.warn_after_seconds,
                min_seconds: ev.min_seconds,
                expect_idle: Vec::new(),
                watchdog: None,
                earliest_not_before: None,
                max_boundary_uncertainty: 0,
            });
            index_by_name.insert(phase_name.to_string(), new_idx);
            Some(new_idx)
        };

    // When replaying at an intermediate cursor, pre-seed event-only phase names
    // from the whole selected attempt so upcoming phases render as Pending.
    if cursor_unix.is_some() {
        for ev in events {
            if !ev.kind.starts_with("phase.") {
                continue;
            }
            if attempt.is_some_and(|att| ev.attempt != att) {
                continue;
            }
            let _ = seed_event_phase(ev, &mut entries, &mut index_by_name);
        }
    }

    for ev in events {
        if !ev.kind.starts_with("phase.") {
            continue;
        }
        if attempt.is_some_and(|att| ev.attempt != att) {
            continue;
        }
        if cursor_unix.is_some_and(|cursor| ev.ts_unix > cursor) {
            continue;
        }
        let Some(idx) = seed_event_phase(ev, &mut entries, &mut index_by_name) else {
            continue;
        };

        let entry_track = entries[idx].track.clone();
        if let Some(nb) = ev.not_before_unix {
            let entry = &mut entries[idx];
            entry.earliest_not_before = Some(entry.earliest_not_before.map_or(nb, |c| c.min(nb)));
            let unc = ev.ts_unix.saturating_sub(nb);
            if unc > entry.max_boundary_uncertainty {
                entry.max_boundary_uncertainty = unc;
            }
        }

        match ev.kind.as_str() {
            "phase.entered" => {
                // Close any other active peer phase on the same track so
                // same-track phases stay disjoint even when a runtime omits an
                // explicit `phase.exited` event.
                for (other_idx, other) in entries.iter_mut().enumerate() {
                    if other_idx != idx && other.track == entry_track {
                        if let Some(prev_start) = other.active_entered_at.take() {
                            let end = ev.ts_unix.max(prev_start);
                            other.intervals.push((prev_start, end));
                            if let Some(warn_s) = other.warn_after_seconds
                                && end.saturating_sub(prev_start) >= warn_s
                            {
                                other.overrun = true;
                            }
                        }
                        other.active = false;
                        other.current_overrun = false;
                    }
                }
                let entry = &mut entries[idx];
                if let Some(prev_start) = entry.active_entered_at.take() {
                    let end = ev.ts_unix.max(prev_start);
                    entry.intervals.push((prev_start, end));
                    if let Some(warn_s) = entry.warn_after_seconds
                        && end.saturating_sub(prev_start) >= warn_s
                    {
                        entry.overrun = true;
                    }
                }
                entry.iteration_count = ev
                    .phase_iteration
                    .unwrap_or_else(|| entry.iteration_count.saturating_add(1));
                entry.active = true;
                entry.active_entered_at = Some(ev.ts_unix);
                entry.current_overrun = false;
            }
            "phase.exited" => {
                let entry = &mut entries[idx];
                if let Some(start) = entry.active_entered_at.take() {
                    let end = ev.ts_unix.max(start);
                    entry.intervals.push((start, end));
                    if let Some(warn_s) = entry.warn_after_seconds
                        && end.saturating_sub(start) >= warn_s
                    {
                        entry.overrun = true;
                    }
                }
                entry.active = false;
                entry.current_overrun = false;
            }
            "phase.overrun" => {
                let entry = &mut entries[idx];
                entry.overrun = true;
                if entry.active {
                    entry.current_overrun = true;
                }
            }
            "phase.too_short" => {
                let entry = &mut entries[idx];
                entry.too_short = true;
                entry.too_short_elapsed = ev.elapsed_seconds;
                if entry.min_seconds.is_none() {
                    entry.min_seconds = ev.min_seconds;
                }
            }
            _ => {}
        }
    }

    // Close open active phases provisionally at `obs_end` for telemetry
    // integration (keeping `active = true` when the job is still running).
    for entry in &mut entries {
        if let Some(start) = entry.active_entered_at {
            let end = obs_end.max(start);
            entry.intervals.push((start, end));
            if let Some(warn_s) = entry.warn_after_seconds
                && end.saturating_sub(start) >= warn_s
            {
                entry.overrun = true;
                entry.current_overrun = true;
            }
            if terminal {
                entry.active = false;
                entry.active_entered_at = None;
                entry.current_overrun = false;
            }
        }
    }

    DeclaredTimeline { entries }
}

#[derive(Debug, Clone)]
pub(super) struct PhaseCandidate {
    pub(super) name: String,
    pub(super) track: String,
    pub(super) kind: String,
    pub(super) intervals: Vec<(u64, u64)>,
    pub(super) iteration_count: u32,
    pub(super) expect_count: Option<u32>,
    pub(super) active: bool,
    pub(super) overrun: bool,
    pub(super) too_short: bool,
    pub(super) expect_seconds: Option<u64>,
    pub(super) warn_after_seconds: Option<u64>,
    pub(super) min_seconds: Option<u64>,
    pub(super) expect_idle: Vec<PhaseIdleResource>,
    pub(super) earliest_not_before: Option<u64>,
    pub(super) boundary_uncertainty_seconds: Option<u64>,
    pub(super) force_unobserved: bool,
}

impl PhaseCandidate {
    pub(super) fn builtin_queue(start: u64, end: u64) -> Self {
        Self {
            name: "queue".to_string(),
            track: DEFAULT_PHASE_TRACK.to_string(),
            kind: "builtin_queue".to_string(),
            intervals: vec![(start, end.max(start))],
            iteration_count: 1,
            expect_count: None,
            active: false,
            overrun: false,
            too_short: false,
            expect_seconds: None,
            warn_after_seconds: None,
            min_seconds: None,
            expect_idle: Vec::new(),
            earliest_not_before: None,
            boundary_uncertainty_seconds: None,
            force_unobserved: true,
        }
    }

    pub(super) fn builtin(name: &str, start: u64, end: u64, force_unobserved: bool) -> Self {
        Self {
            name: name.to_string(),
            track: DEFAULT_PHASE_TRACK.to_string(),
            kind: "builtin".to_string(),
            intervals: vec![(start, end.max(start))],
            iteration_count: 1,
            expect_count: None,
            active: false,
            overrun: false,
            too_short: false,
            expect_seconds: None,
            warn_after_seconds: None,
            min_seconds: None,
            expect_idle: Vec::new(),
            earliest_not_before: None,
            boundary_uncertainty_seconds: None,
            force_unobserved,
        }
    }

    pub(super) fn from_declared(entry: DeclaredPhaseEntry) -> Self {
        Self {
            name: entry.name,
            track: entry.track,
            kind: "declared".to_string(),
            intervals: merge_intervals(&entry.intervals),
            iteration_count: entry.iteration_count,
            expect_count: entry.expect_count,
            active: entry.active,
            overrun: entry.overrun,
            too_short: entry.too_short,
            expect_seconds: entry.expect_seconds,
            warn_after_seconds: entry.warn_after_seconds,
            min_seconds: entry.min_seconds,
            expect_idle: entry.expect_idle,
            earliest_not_before: entry.earliest_not_before,
            boundary_uncertainty_seconds: (entry.max_boundary_uncertainty > 0)
                .then_some(entry.max_boundary_uncertainty),
            force_unobserved: false,
        }
    }
}

pub(super) fn build_canonical_candidates(bounds: &ResolvedJobBounds) -> Vec<PhaseCandidate> {
    let mut cands = Vec::new();
    let Some(t_alloc) = bounds.alloc_start else {
        return cands;
    };
    let t_job_end = bounds.job_end.unwrap_or(t_alloc).max(t_alloc);
    let t_ready = if bounds.startup_incomplete {
        // Startup never completed: it lasts as long as the run was observed.
        match bounds.last_observed_ts {
            Some(last_ts) if t_job_end > last_ts => last_ts.clamp(t_alloc, t_job_end),
            _ => t_job_end,
        }
    } else {
        bounds.ready_at.unwrap_or(t_alloc).clamp(t_alloc, t_job_end)
    };
    let t_tail_start = match bounds.last_observed_ts {
        Some(last_ts) if t_job_end > last_ts => last_ts.clamp(t_ready, t_job_end),
        _ => t_job_end,
    };
    let t_teardown = bounds
        .teardown_start
        .unwrap_or(t_tail_start)
        .clamp(t_ready, t_tail_start);

    if let Some(t_submit) = bounds.submitted_at
        && t_alloc >= t_submit
    {
        cands.push(PhaseCandidate::builtin_queue(t_submit, t_alloc));
    }
    cands.push(PhaseCandidate::builtin(
        "boot_to_ready",
        t_alloc,
        t_ready,
        false,
    ));
    cands.push(PhaseCandidate::builtin(
        "active_run",
        t_ready,
        t_teardown,
        false,
    ));
    cands.push(PhaseCandidate::builtin(
        "teardown",
        t_teardown,
        t_tail_start,
        false,
    ));
    cands.push(PhaseCandidate::builtin(
        "unobserved_tail",
        t_tail_start,
        t_job_end,
        true,
    ));
    cands
}
