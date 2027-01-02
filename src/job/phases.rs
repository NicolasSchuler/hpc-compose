//! Deterministic semantic phase resolution and boundary-clipped telemetry
//! attribution.
//!
//! Shared lower rollup layer consumed by `job::stats` (`stats --by-phase`),
//! `job::diff` (`diff --jobs --by-phase`), `job::watchdog`, and `job::status`
//! (`watch` phase strip). Depends strictly on lower `job` modules so top-level
//! consumers remain independent in the acyclic module DAG.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::spec::{
    DEFAULT_PHASE_TRACK, EffectiveComposeConfig, MetricsCollector, PhaseIdleResource, PhaseSpec,
    PhaseWatchdogOverride,
};
use crate::time_util::parse_rfc3339_utc_unix;

use super::analytics::parse_f64;
use super::events::{JobEvent, JobEventsQuery, load_job_events_bounded};
use super::model::SubmissionRecord;
use super::record::load_recorded_spec;
use super::runtime_state::{ServiceRuntimeStateFile, StopReason};
use super::sampler_protocol::{
    CpuSampleRow, GpuDeviceSampleRow, MigCoveredParents, RecordedTelemetry, SamplerMetaFile,
};
#[cfg(test)]
use super::telemetry::{
    CollectorCoverageScope, load_host_facts_bounded, metrics_dir_for_record_bounded,
};
use super::telemetry::{CoverageEvent, HostFacts};
use super::telemetry_summary::{
    DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT, RunTelemetrySummary, TelemetryView, UtilizationSummary,
    all_services_ready_at, coverage_ratio, credited_sample_pair, gpu_node_coverage_gaps,
    has_interior_gap, is_mig_slice_row, node_sample_timestamps_from_gpu_rows,
    readiness_never_completed, round2, round4, time_weighted_quantile,
};

/// Default sampler interval fallback (seconds) when `meta.json` is absent.
const DEFAULT_SAMPLER_INTERVAL_SECONDS: u64 = 5;

/// Source of phase boundaries in [`PhaseTelemetryReport`].
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PhaseSourceKind {
    /// Built-in canonical lifecycle partition (`queue`, `boot_to_ready`, `active_run`, `teardown`, `unobserved_tail`).
    CanonicalBuiltin,
    /// User-declared semantic phases from `slurm.phases` (and `events.jsonl` `phase.*` events).
    Declared,
}

impl PhaseSourceKind {
    /// Canonical lowercase wire label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CanonicalBuiltin => "canonical_builtin",
            Self::Declared => "declared",
        }
    }
}

/// Per-phase boundary-clipped telemetry rollup row.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct PhaseTelemetryRow {
    pub name: String,
    pub track: String,
    pub kind: String,
    pub iteration_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_unix: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_unix: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_before_unix: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundary_uncertainty_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundary_energy_uncertainty_wh: Option<f64>,
    pub active: bool,
    pub overrun: bool,
    pub too_short: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warn_after_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expect_idle: Vec<PhaseIdleResource>,
    pub duration_seconds: f64,
    pub observed_seconds: f64,
    pub uncovered_seconds: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage_ratio: Option<f64>,
    pub degraded_coverage: bool,
    pub unobserved: bool,
    pub sub_interval: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_util_pct: Option<UtilizationSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<UtilizationSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_gpu_memory_mib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declared_idle_gpu_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undeclared_idle_gpu_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_joules: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_wh: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_power_mean_w: Option<f64>,
}

/// Conservation check proving that disjoint `"main"`-track phases +
/// `(unattributed)` + withheld sub-interval energy + explicit partial-coverage
/// residual sum to whole-run totals within documented rounding tolerance.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct PhaseConservationSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_seconds_total: Option<u64>,
    pub main_track_duration_seconds: f64,
    pub unattributed_duration_seconds: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_seconds_total: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_track_idle_gpu_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declared_idle_gpu_seconds_total: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undeclared_idle_gpu_seconds_total: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unattributed_idle_gpu_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_residual_seconds: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_wh_total: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_track_gpu_energy_wh: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unattributed_gpu_energy_wh: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub withheld_sub_interval_gpu_energy_wh: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_coverage_residual_gpu_energy_wh: Option<f64>,
    pub conserved_within_tolerance: bool,
}

/// Complete phase-attributed telemetry report returned by `stats --by-phase`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct PhaseTelemetryReport {
    pub source: PhaseSourceKind,
    pub sampler_interval_seconds: u64,
    pub phases: Vec<PhaseTelemetryRow>,
    pub conservation: PhaseConservationSummary,
}

/// Visual state of one main-track phase item in the live `watch` phase strip.
#[allow(missing_docs)]
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LivePhaseStripItemState {
    Pending,
    Active,
    Completed,
    Overrun,
    /// The phase finished, but at some point ran past its `warn_after` budget.
    CompletedOverrun,
}

/// One main-track phase chip rendered in `watch` TUI and `status --format json`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct LivePhaseStripItem {
    pub name: String,
    pub state: LivePhaseStripItemState,
    pub iteration: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warn_after_seconds: Option<u64>,
}

/// One active secondary-track overlay chip rendered beside the main phase strip.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct LivePhaseOverlayItem {
    pub track: String,
    pub name: String,
    pub elapsed_seconds: u64,
    pub overrun: bool,
}

/// Lightweight live phase progress summary attached to `StatusSnapshot`.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct LivePhaseStrip {
    pub main_phases: Vec<LivePhaseStripItem>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_overlays: Vec<LivePhaseOverlayItem>,
}

/// Read-only phase attention signals fed into `AttentionInput`.
#[derive(Debug, Clone, Default)]
pub(super) struct PhaseAttentionSignals {
    /// `(phase_name, track, elapsed_seconds, warn_after_seconds)` for currently active overruns.
    pub(super) active_overruns: Vec<(String, String, u64, Option<u64>)>,
    /// `(phase_name, elapsed_seconds, min_seconds)` for phases that exited below `min_seconds`.
    pub(super) too_short_phases: Vec<(String, u64, u64)>,
}

/// One chronological interval on the main phase track together with its
/// optional per-phase watchdog threshold override.
#[derive(Debug, Clone)]
pub(super) struct MainPhaseWatchdogInterval {
    pub(super) start: u64,
    pub(super) end: u64,
    pub(super) open: bool,
    pub(super) watchdog: Option<PhaseWatchdogOverride>,
}

/// Phase-aware context consumed by `src/job/watchdog.rs` to clip windows and
/// suppress warnings during declared `expect_idle` intervals.
#[derive(Debug, Clone, Default)]
pub(super) struct PhaseWatchdogContext {
    pub(super) expect_idle_gpu_intervals: Vec<(u64, u64)>,
    pub(super) expect_idle_cpu_intervals: Vec<(u64, u64)>,
    pub(super) active_expect_idle_gpu_phase: Option<String>,
    pub(super) active_expect_idle_cpu_phase: Option<String>,
    pub(super) active_main_phase_entered_at: Option<u64>,
    pub(super) active_watchdog_override: Option<PhaseWatchdogOverride>,
    pub(super) main_phase_intervals: Vec<MainPhaseWatchdogInterval>,
}

/// Loads declared `slurm.phases` for `record` from its persisted config
/// snapshot, falling back to `spec_path` when not in `archive_mode`.
#[must_use]
pub(crate) fn load_declared_phases_for_record(
    spec_path: Option<&Path>,
    record: &SubmissionRecord,
    archive_mode: bool,
) -> Vec<PhaseSpec> {
    if let Some(snapshot_yaml) = record.config_snapshot_yaml.as_deref()
        && let Some(phases) = EffectiveComposeConfig::snapshot_declared_phases(snapshot_yaml)
    {
        return phases;
    }
    if !archive_mode {
        let path = spec_path.unwrap_or(record.compose_file.as_path());
        if let Ok(spec) = load_recorded_spec(path, record) {
            return spec.slurm.phases;
        }
    }
    Vec::new()
}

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
pub(super) fn build_live_phase_strip_from_events(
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

fn live_phase_strip_and_signals_from_timeline(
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
pub(super) fn build_phase_watchdog_context_bounded(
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

pub(super) fn build_phase_watchdog_context_from_events(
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

/// Query options for [`build_phase_telemetry_report_bounded_in_window`].
#[cfg(test)]
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct PhaseTelemetryReportOptions<'a> {
    pub(super) archive_boundary: Option<&'a Path>,
    pub(super) archive_mode: bool,
    pub(super) window: Option<(u64, u64)>,
}

/// Computes the deterministic per-phase telemetry report for `record`.
#[must_use]
#[cfg(test)]
pub(super) fn build_phase_telemetry_report_bounded(
    record: &SubmissionRecord,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    host_facts: Option<&HostFacts>,
    scheduler_bounds: (Option<u64>, Option<u64>),
    run_summary: Option<&RunTelemetrySummary>,
    archive_boundary: Option<&Path>,
    archive_mode: bool,
) -> Option<PhaseTelemetryReport> {
    build_phase_telemetry_report_bounded_in_window(
        record,
        runtime_state,
        host_facts,
        scheduler_bounds,
        run_summary,
        &PhaseTelemetryReportOptions {
            archive_boundary,
            archive_mode,
            window: None,
        },
    )
}

/// Computes the deterministic per-phase telemetry report for `record`,
/// optionally clipped to an explicit `[start_unix, end_unix]` analysis window.
#[cfg(test)]
#[must_use]
pub(super) fn build_phase_telemetry_report_bounded_in_window(
    record: &SubmissionRecord,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    host_facts: Option<&HostFacts>,
    scheduler_bounds: (Option<u64>, Option<u64>),
    run_summary: Option<&RunTelemetrySummary>,
    options: &PhaseTelemetryReportOptions<'_>,
) -> Option<PhaseTelemetryReport> {
    if let Some((w_start, w_end)) = options.window
        && w_end <= w_start
    {
        return None;
    }
    let metrics_dir = metrics_dir_for_record_bounded(record, options.archive_boundary);
    let samples = RecordedTelemetry::load(&metrics_dir, options.archive_boundary);
    let events_report =
        load_job_events_bounded(record, &JobEventsQuery::default(), options.archive_boundary).ok();
    let events = events_report
        .as_ref()
        .map(|r| r.events.as_slice())
        .unwrap_or(&[]);
    let host_facts_loaded;
    let host_facts = match host_facts {
        Some(h) => Some(h),
        None => {
            host_facts_loaded = load_host_facts_bounded(record, options.archive_boundary);
            host_facts_loaded.as_ref()
        }
    };
    let view = TelemetryView::new(&samples, options.window);

    phase_report_from_observations(&PhaseObservationInput {
        record,
        runtime_state,
        host_facts,
        scheduler_bounds,
        run_summary,
        archive_mode: options.archive_mode,
        view: &view,
        events,
        observed_until: None,
    })
}

/// Preloaded run state, telemetry, and event inputs for [`phase_report_from_observations`].
pub(super) struct PhaseObservationInput<'a> {
    pub(super) record: &'a SubmissionRecord,
    pub(super) runtime_state: Option<&'a ServiceRuntimeStateFile>,
    pub(super) host_facts: Option<&'a HostFacts>,
    pub(super) scheduler_bounds: (Option<u64>, Option<u64>),
    pub(super) run_summary: Option<&'a RunTelemetrySummary>,
    pub(super) archive_mode: bool,
    pub(super) view: &'a TelemetryView<'a>,
    pub(super) events: &'a [JobEvent],
    pub(super) observed_until: Option<u64>,
}

pub(super) fn phase_report_from_observations(
    input: &PhaseObservationInput<'_>,
) -> Option<PhaseTelemetryReport> {
    let PhaseObservationInput {
        record,
        runtime_state,
        scheduler_bounds,
        run_summary,
        archive_mode,
        view,
        events,
        observed_until,
        ..
    } = *input;
    let samples = view.samples;
    let window = view.window;
    if window.is_some_and(|(start, end)| start >= end) {
        return None;
    }
    let RecordedTelemetry {
        meta,
        gpu_rows,
        cpu_rows,
        coverage_events,
        ..
    } = samples;
    let declared = load_declared_phases_for_record(None, record, archive_mode);
    let has_phase_events = events.iter().any(|e| e.kind.starts_with("phase."));

    let sampler_interval_seconds = meta
        .as_ref()
        .map(|m| m.interval_seconds.max(1))
        .unwrap_or(DEFAULT_SAMPLER_INTERVAL_SECONDS);

    let mut bounds = resolve_job_bounds(input);

    if let Some(end) = observed_until
        && scheduler_bounds.1.is_none()
        && runtime_state.is_some_and(|s| {
            s.job_finished_at.is_none()
                && (s.services.is_empty() || s.services.iter().any(|svc| svc.finished_at.is_none()))
        })
    {
        bounds.job_end = Some(end);
    }

    if bounds.alloc_start.is_none()
        && bounds.job_end.is_none()
        && gpu_rows.is_empty()
        && cpu_rows.is_empty()
        && coverage_events.is_empty()
        && declared.is_empty()
        && !has_phase_events
    {
        return None;
    }

    let obs_end = bounds
        .job_end
        .or(bounds.last_observed_ts)
        .or(bounds.alloc_start)
        .unwrap_or(0);
    let terminal = runtime_state
        .and_then(|s| s.job_finished_at)
        .or(scheduler_bounds.1)
        .is_some();

    let (source, mut candidates, mut expect_idle_gpu_union) =
        if !declared.is_empty() || has_phase_events {
            let timeline = reconstruct_declared_timeline(&declared, events, obs_end, terminal);
            let mut idle_gpu_intervals = Vec::new();
            for entry in &timeline.entries {
                if entry.expect_idle.contains(&PhaseIdleResource::Gpu) {
                    idle_gpu_intervals.extend(entry.intervals.iter().copied());
                }
            }
            let mut cands = Vec::new();
            if let (Some(sub), Some(alloc)) = (bounds.submitted_at, bounds.alloc_start)
                && alloc >= sub
            {
                cands.push(PhaseCandidate::builtin_queue(sub, alloc));
            }
            for entry in timeline.entries {
                cands.push(PhaseCandidate::from_declared(entry));
            }
            (
                PhaseSourceKind::Declared,
                cands,
                merge_intervals(&idle_gpu_intervals),
            )
        } else {
            let cands = build_canonical_candidates(&bounds);
            (PhaseSourceKind::CanonicalBuiltin, cands, Vec::new())
        };

    let mut alloc_start = bounds.alloc_start;
    let mut alloc_end = bounds.job_end.or(bounds.last_observed_ts);

    if let Some((w_start, w_end)) = window {
        for cand in &mut candidates {
            cand.intervals = clip_intervals_to_window(&cand.intervals, (w_start, w_end));
        }
        candidates.retain(|c| !c.intervals.is_empty());
        expect_idle_gpu_union = clip_intervals_to_window(&expect_idle_gpu_union, (w_start, w_end));
        if let (Some(s), Some(e)) = (alloc_start, alloc_end) {
            let lo = s.max(w_start);
            let hi = e.min(w_end);
            if hi > lo {
                alloc_start = Some(lo);
                alloc_end = Some(hi);
            } else {
                alloc_start = None;
                alloc_end = None;
            }
        }
    }
    let report = integrate_phase_telemetry_in_window(
        source,
        &candidates,
        &expect_idle_gpu_union,
        (alloc_start, alloc_end),
        sampler_interval_seconds,
        view,
        run_summary,
    );
    (window.is_none() || !report.phases.is_empty()).then_some(report)
}

#[derive(Debug, Default)]
struct ResolvedJobBounds {
    submitted_at: Option<u64>,
    alloc_start: Option<u64>,
    ready_at: Option<u64>,
    /// A service with a readiness probe never reported ready: the whole
    /// observed run is startup, and no workload phase begins.
    startup_incomplete: bool,
    teardown_start: Option<u64>,
    last_observed_ts: Option<u64>,
    job_end: Option<u64>,
}

fn resolve_job_bounds(input: &PhaseObservationInput<'_>) -> ResolvedJobBounds {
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
struct DeclaredPhaseEntry {
    name: String,
    track: String,
    intervals: Vec<(u64, u64)>,
    iteration_count: u32,
    expect_count: Option<u32>,
    active: bool,
    active_entered_at: Option<u64>,
    /// Historical flag: true if any completed or active iteration overran `warn_after_seconds`.
    overrun: bool,
    /// Current-iteration flag: reset on every `phase.entered` so a new iteration of a
    /// repeating phase does not inherit a prior iteration's active overrun warning.
    current_overrun: bool,
    too_short: bool,
    too_short_elapsed: Option<u64>,
    expect_seconds: Option<u64>,
    warn_after_seconds: Option<u64>,
    min_seconds: Option<u64>,
    expect_idle: Vec<PhaseIdleResource>,
    watchdog: Option<PhaseWatchdogOverride>,
    earliest_not_before: Option<u64>,
    max_boundary_uncertainty: u64,
}

impl DeclaredPhaseEntry {
    fn total_duration_seconds(&self) -> u64 {
        self.intervals
            .iter()
            .map(|&(s, e)| e.saturating_sub(s))
            .sum()
    }
}

struct DeclaredTimeline {
    entries: Vec<DeclaredPhaseEntry>,
}

fn reconstruct_declared_timeline(
    declared: &[PhaseSpec],
    events: &[JobEvent],
    obs_end: u64,
    terminal: bool,
) -> DeclaredTimeline {
    reconstruct_declared_timeline_at(declared, events, None, None, obs_end, terminal)
}

fn reconstruct_declared_timeline_at(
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
    fn builtin_queue(start: u64, end: u64) -> Self {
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

    fn builtin(name: &str, start: u64, end: u64, force_unobserved: bool) -> Self {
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

    fn from_declared(entry: DeclaredPhaseEntry) -> Self {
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

fn build_canonical_candidates(bounds: &ResolvedJobBounds) -> Vec<PhaseCandidate> {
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

fn clip_intervals_to_window(intervals: &[(u64, u64)], window: (u64, u64)) -> Vec<(u64, u64)> {
    let (w_start, w_end) = window;
    intervals
        .iter()
        .filter_map(|&(a, b)| {
            let lo = a.max(w_start);
            let hi = b.min(w_end);
            (hi > lo).then_some((lo, hi))
        })
        .collect()
}

/// Computes the exact deterministic Watt-hour difference between whole-run
/// unsplit trapezoidal scaling (`0.5 * (p0 + p1) * covered_s`) and per-phase
/// linearly-interpolated sub-segment integration when a partial outage trims a
/// ramping power pair `[t0, credited_end]`. Zero whenever no partial outage
/// split occurs on a ramping pair.
fn expected_partial_outage_energy_delta_wh(
    power_by_device: &BTreeMap<(String, String), Vec<(u64, f64)>>,
    node_timestamps: &BTreeMap<String, BTreeSet<u64>>,
    coverage_events: &[CoverageEvent],
    recorded_interval_seconds: Option<u64>,
) -> f64 {
    let mut delta_joules = 0.0_f64;
    for ((node, _), series) in power_by_device {
        let (outages, unobserved_ticks) =
            gpu_node_coverage_gaps(node, node_timestamps, coverage_events);
        if outages.is_empty() {
            continue;
        }
        let merged_outages = merge_intervals(&outages);
        for pair in series.windows(2) {
            let (t0, p0) = pair[0];
            let (t1, p1) = pair[1];
            if t1 <= t0 || has_interior_gap(t0, t1, &unobserved_ticks) {
                continue;
            }
            let (credited_end, stalled) = credited_sample_pair(t0, t1, recorded_interval_seconds);
            if stalled || (p1 - p0).abs() <= 1e-12 {
                continue;
            }
            let covered_segs = subtract_intervals((t0, credited_end), &merged_outages);
            let covered_len: u64 = covered_segs.iter().map(|&(a, b)| b - a).sum();
            let full_len = credited_end - t0;
            if covered_len == 0 || covered_len == full_len {
                continue;
            }
            let whole_run_j = 0.5 * (p0 + p1) * covered_len as f64;
            let dt_pair = (t1 - t0) as f64;
            let phase_interp_j: f64 = covered_segs
                .iter()
                .map(|&(lo, hi)| {
                    let p_lo = p0 + (p1 - p0) * ((lo - t0) as f64 / dt_pair);
                    let p_hi = p0 + (p1 - p0) * ((hi - t0) as f64 / dt_pair);
                    0.5 * (p_lo + p_hi) * (hi - lo) as f64
                })
                .sum();
            delta_joules += whole_run_j - phase_interp_j;
        }
    }
    delta_joules / 3600.0
}

/// Test input bundle for [`integrate_phase_telemetry`].
#[cfg(test)]
pub(super) struct PhaseIntegrationInput<'a> {
    pub(super) source: PhaseSourceKind,
    pub(super) candidates: &'a [PhaseCandidate],
    pub(super) expect_idle_gpu_union: &'a [(u64, u64)],
    pub(super) allocation: (Option<u64>, Option<u64>),
    pub(super) sampler_interval_seconds: u64,
    pub(super) gpu_rows: &'a [GpuDeviceSampleRow],
    pub(super) cpu_rows: &'a [CpuSampleRow],
    pub(super) coverage_events: &'a [CoverageEvent],
    pub(super) meta: Option<&'a SamplerMetaFile>,
    pub(super) run_summary: Option<&'a RunTelemetrySummary>,
}

/// Core pure boundary-clipped integrator shared by production code and
/// conservation property tests.
#[cfg(test)]
pub(super) fn integrate_phase_telemetry(input: &PhaseIntegrationInput<'_>) -> PhaseTelemetryReport {
    let samples = RecordedTelemetry {
        meta: input.meta.cloned(),
        gpu_rows: input.gpu_rows.to_vec(),
        cpu_rows: input.cpu_rows.to_vec(),
        coverage_events: input.coverage_events.to_vec(),
        ..RecordedTelemetry::default()
    };
    integrate_phase_telemetry_in_window(
        input.source,
        input.candidates,
        input.expect_idle_gpu_union,
        input.allocation,
        input.sampler_interval_seconds,
        &TelemetryView::new(&samples, None),
        input.run_summary,
    )
}

fn integrate_phase_telemetry_in_window(
    source: PhaseSourceKind,
    candidates: &[PhaseCandidate],
    expect_idle_gpu_union: &[(u64, u64)],
    allocation: (Option<u64>, Option<u64>),
    sampler_interval_seconds: u64,
    view: &TelemetryView<'_>,
    run_summary: Option<&RunTelemetrySummary>,
) -> PhaseTelemetryReport {
    let (alloc_start, alloc_end) = allocation;
    let window = view.window;
    let RecordedTelemetry {
        meta,
        gpu_rows,
        cpu_rows,
        coverage_events,
        ..
    } = view.samples;
    let meta = meta.as_ref();
    let sampler_interval_seconds = sampler_interval_seconds.max(1);
    let node_timestamps = node_sample_timestamps_from_gpu_rows(gpu_rows);

    // Pre-build per-device physical GPU power series (excluding MIG slice rows).
    let power_by_device = build_physical_gpu_power_series(gpu_rows);
    // Pre-build MIG-deduplicated GPU utilization series per device.
    let util_by_device = build_gpu_util_series(gpu_rows);
    // Pre-build per-node CPU preceding-delta series.
    let cpu_by_node = build_cpu_node_series(cpu_rows);
    // The interval the sampler recorded, which the stall rule needs; the
    // `sampler_interval_seconds` argument falls back to a default without
    // `meta.json` and must not turn ordinary sample pairs into stalls.
    let recorded_interval_seconds = meta.map(|meta| meta.interval_seconds);
    let cov_windows = view.coverage_windows();

    // Determine full telemetry span [min_ts, max_ts] so any sample outside
    // declared main-track phases is honestly captured in `(unattributed)`.
    let telemetry_min = power_by_device
        .values()
        .flat_map(|s| s.first().map(|(t, _)| *t))
        .chain(
            util_by_device
                .values()
                .flat_map(|s| s.first().map(|(t, _)| *t)),
        )
        .chain(coverage_events.iter().map(|e| e.ts))
        .min();
    let telemetry_max = power_by_device
        .values()
        .flat_map(|s| s.last().map(|(t, _)| *t))
        .chain(
            util_by_device
                .values()
                .flat_map(|s| s.last().map(|(t, _)| *t)),
        )
        .chain(coverage_events.iter().map(|e| e.ts))
        .max();

    let raw_domain_start = [alloc_start, telemetry_min].into_iter().flatten().min();
    let raw_domain_end = [alloc_end, telemetry_max].into_iter().flatten().max();
    let (domain_start, domain_end) = match (raw_domain_start, raw_domain_end, window) {
        (Some(s), Some(e), Some((w_start, w_end))) => {
            let lo = s.max(w_start);
            let hi = e.min(w_end);
            if hi > lo {
                (Some(lo), Some(hi))
            } else {
                (None, None)
            }
        }
        (s, e, _) => (s, e),
    };

    // Collect disjoint union of in-allocation `"main"`-track phase intervals.
    let main_covered_intervals: Vec<(u64, u64)> = merge_intervals(
        &candidates
            .iter()
            .filter(|c| c.track == DEFAULT_PHASE_TRACK && c.kind != "builtin_queue")
            .flat_map(|c| c.intervals.iter().copied())
            .collect::<Vec<_>>(),
    );

    let unattributed_intervals = match (domain_start, domain_end) {
        (Some(s), Some(e)) if e > s => subtract_intervals((s, e), &main_covered_intervals),
        _ => Vec::new(),
    };

    let mut rows = Vec::with_capacity(candidates.len() + 1);
    let mut main_track_duration_s = 0.0_f64;
    let mut main_track_idle_s = 0.0_f64;
    let mut main_track_decl_idle_s = 0.0_f64;
    let mut main_track_undecl_idle_s = 0.0_f64;
    let mut main_track_joules = 0.0_f64;
    let mut withheld_sub_interval_joules = 0.0_f64;
    let mut saw_any_idle_interval = false;
    let mut saw_any_energy_interval = false;

    let prepared_series = PreparedTelemetrySeries {
        expect_idle_gpu_union,
        sampler_interval_seconds,
        power_by_device: &power_by_device,
        util_by_device: &util_by_device,
        cpu_by_node: &cpu_by_node,
        gpu_rows,
        node_timestamps: &node_timestamps,
        coverage_events,
        cov_windows,
        meta,
    };

    for cand in candidates {
        let eval = evaluate_candidate(cand, &prepared_series);
        if cand.track == DEFAULT_PHASE_TRACK && cand.kind != "builtin_queue" {
            main_track_duration_s += eval.duration_s;
            if let Some(idle) = eval.idle_s {
                saw_any_idle_interval = true;
                main_track_idle_s += idle;
                main_track_decl_idle_s += eval.decl_idle_s;
                main_track_undecl_idle_s += eval.undecl_idle_s;
            }
            if let Some(j) = eval.raw_joules {
                saw_any_energy_interval = true;
                if eval.row.sub_interval {
                    withheld_sub_interval_joules += j;
                } else {
                    main_track_joules += j;
                }
            }
        }
        rows.push(eval.row);
    }

    // Evaluate `(unattributed)` complement if non-empty.
    let mut unattr_duration_s = 0.0_f64;
    let mut unattr_idle_s = 0.0_f64;
    let mut unattr_joules = 0.0_f64;
    if !unattributed_intervals.is_empty() {
        let unattr_cand = PhaseCandidate {
            name: "(unattributed)".to_string(),
            track: DEFAULT_PHASE_TRACK.to_string(),
            kind: "unattributed".to_string(),
            intervals: unattributed_intervals,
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
            force_unobserved: false,
        };
        let eval = evaluate_candidate(&unattr_cand, &prepared_series);
        unattr_duration_s = eval.duration_s;
        if let Some(idle) = eval.idle_s {
            saw_any_idle_interval = true;
            unattr_idle_s = idle;
            main_track_decl_idle_s += eval.decl_idle_s;
            main_track_undecl_idle_s += eval.undecl_idle_s;
        }
        if let Some(j) = eval.raw_joules {
            saw_any_energy_interval = true;
            if eval.row.sub_interval {
                withheld_sub_interval_joules += j;
            } else {
                unattr_joules = j;
            }
        }
        // Only emit `(unattributed)` row when it has positive duration or telemetry.
        if eval.duration_s > 0.0 || eval.idle_s.is_some() || eval.raw_joules.is_some() {
            // Place `(unattributed)` right after the last main-track row and before secondary tracks.
            let insert_pos = rows
                .iter()
                .rposition(|r| r.track == DEFAULT_PHASE_TRACK)
                .map_or(rows.len(), |idx| idx + 1);
            rows.insert(insert_pos, eval.row);
        }
    }

    // Conservation check against whole-run totals.
    let run_idle_total = run_summary.and_then(|s| s.idle_gpu_seconds);
    let idle_total = run_idle_total
        .or_else(|| saw_any_idle_interval.then(|| round2(main_track_idle_s + unattr_idle_s)));
    let idle_residual = idle_total.map(|tot| round2(tot - (main_track_idle_s + unattr_idle_s)));

    let run_wh_total = run_summary.and_then(|s| s.gpu_energy_wh);
    let main_wh = saw_any_energy_interval.then(|| round4(main_track_joules / 3600.0));
    let unattr_wh = (unattr_joules > 0.0).then(|| round4(unattr_joules / 3600.0));
    let withheld_wh =
        (withheld_sub_interval_joules > 0.0).then(|| round4(withheld_sub_interval_joules / 3600.0));
    let computed_wh_sum =
        (main_track_joules + unattr_joules + withheld_sub_interval_joules) / 3600.0;
    let wh_total =
        run_wh_total.or_else(|| saw_any_energy_interval.then(|| round4(computed_wh_sum)));
    let partial_cov_residual_wh = wh_total.map(|tot| {
        let diff = tot - computed_wh_sum;
        if diff.abs() < 1e-6 { 0.0 } else { round4(diff) }
    });

    let expected_partial_outage_delta_wh = if window.is_some() {
        0.0
    } else {
        expected_partial_outage_energy_delta_wh(
            &power_by_device,
            &node_timestamps,
            coverage_events,
            recorded_interval_seconds,
        )
    };
    let idle_ok = idle_residual.is_none_or(|r| r.abs() <= 0.05);
    let energy_ok = match wh_total {
        Some(tot) => {
            let residual = tot - computed_wh_sum;
            let unexplained_over_attribution =
                computed_wh_sum > tot + (-expected_partial_outage_delta_wh).max(0.0) + 0.001;
            !unexplained_over_attribution
                && (residual - expected_partial_outage_delta_wh).abs() <= 0.001
        }
        None => !saw_any_energy_interval,
    };

    let wall_seconds_total =
        run_summary
            .and_then(|s| s.wall_seconds)
            .or_else(|| match (alloc_start, alloc_end) {
                (Some(s), Some(e)) if e >= s => Some(e - s),
                _ => None,
            });
    let domain_span_s = match (domain_start, domain_end) {
        (Some(s), Some(e)) if e >= s => Some((e - s) as f64),
        _ => None,
    };
    let attributed_duration_s = main_track_duration_s + unattr_duration_s;
    let duration_ok = domain_span_s.is_none_or(|span| (attributed_duration_s - span).abs() <= 0.05)
        && wall_seconds_total.is_none_or(|wall| attributed_duration_s + 0.05 >= wall as f64);

    let conservation = PhaseConservationSummary {
        wall_seconds_total,
        main_track_duration_seconds: round2(main_track_duration_s),
        unattributed_duration_seconds: round2(unattr_duration_s),
        idle_gpu_seconds_total: idle_total,
        main_track_idle_gpu_seconds: saw_any_idle_interval.then(|| round2(main_track_idle_s)),
        declared_idle_gpu_seconds_total: saw_any_idle_interval
            .then(|| round2(main_track_decl_idle_s)),
        undeclared_idle_gpu_seconds_total: saw_any_idle_interval
            .then(|| round2(main_track_undecl_idle_s)),
        unattributed_idle_gpu_seconds: (unattr_idle_s > 0.0).then(|| round2(unattr_idle_s)),
        idle_gpu_residual_seconds: idle_residual,
        gpu_energy_wh_total: wh_total,
        main_track_gpu_energy_wh: main_wh,
        unattributed_gpu_energy_wh: unattr_wh,
        withheld_sub_interval_gpu_energy_wh: withheld_wh,
        partial_coverage_residual_gpu_energy_wh: partial_cov_residual_wh,
        conserved_within_tolerance: idle_ok && energy_ok && duration_ok,
    };

    PhaseTelemetryReport {
        source,
        sampler_interval_seconds,
        phases: rows,
        conservation,
    }
}

struct EvaluatedCandidate {
    row: PhaseTelemetryRow,
    duration_s: f64,
    idle_s: Option<f64>,
    decl_idle_s: f64,
    undecl_idle_s: f64,
    raw_joules: Option<f64>,
}

struct PreparedTelemetrySeries<'a> {
    expect_idle_gpu_union: &'a [(u64, u64)],
    sampler_interval_seconds: u64,
    power_by_device: &'a BTreeMap<(String, String), Vec<(u64, f64)>>,
    util_by_device: &'a BTreeMap<(String, String), Vec<(u64, f64)>>,
    cpu_by_node: &'a BTreeMap<String, Vec<(u64, Option<f64>)>>,
    gpu_rows: &'a [GpuDeviceSampleRow],
    node_timestamps: &'a BTreeMap<String, BTreeSet<u64>>,
    coverage_events: &'a [CoverageEvent],
    cov_windows: &'a [(u64, u64, f64)],
    meta: Option<&'a SamplerMetaFile>,
}

fn evaluate_candidate(
    cand: &PhaseCandidate,
    series: &PreparedTelemetrySeries<'_>,
) -> EvaluatedCandidate {
    let PreparedTelemetrySeries {
        expect_idle_gpu_union,
        sampler_interval_seconds,
        power_by_device,
        util_by_device,
        cpu_by_node,
        gpu_rows,
        node_timestamps,
        coverage_events,
        cov_windows,
        meta,
    } = *series;
    // The recorded interval, not the defaulted `sampler_interval_seconds`:
    // without `meta.json` no sample pair is a stalled stretch.
    let recorded_interval_seconds = meta.map(|meta| meta.interval_seconds);
    let intervals = merge_intervals(&cand.intervals);
    let start_unix = intervals
        .first()
        .map(|(s, _)| *s)
        .or_else(|| cand.intervals.first().map(|(s, _)| *s));
    let end_unix = intervals
        .last()
        .map(|(_, e)| *e)
        .or_else(|| cand.intervals.last().map(|(_, e)| *e));
    let duration_s: f64 = intervals
        .iter()
        .map(|&(s, e)| e.saturating_sub(s) as f64)
        .fold(0.0, |acc, dt| acc + dt);

    let sub_interval = cand.kind != "builtin_queue"
        && !cand.force_unobserved
        && duration_s > 0.0
        && duration_s < sampler_interval_seconds as f64;

    // 1. Coverage within phase intervals.
    let mut coverage_unknown = false;
    let (observed_s, uncovered_s, coverage_ratio, degraded_coverage, mut unobserved) = if cand
        .force_unobserved
        || cand.kind == "builtin_queue"
        || (!coverage_events.is_empty() && cov_windows.is_empty())
    {
        (
            0.0,
            duration_s,
            (duration_s > 0.0).then_some(0.0),
            duration_s > 0.0,
            true,
        )
    } else if duration_s <= 0.0 {
        (0.0, 0.0, None, false, false)
    } else {
        match integrate_phase_coverage(&intervals, duration_s, cov_windows, meta) {
            Some((obs, unc)) => {
                let ratio = coverage_ratio(obs, unc);
                let degraded = unc > 1e-6;
                let unobs = obs <= 1e-6;
                (obs, unc, ratio, degraded, unobs)
            }
            None => {
                coverage_unknown = true;
                (0.0, duration_s, None, false, true)
            }
        }
    };

    // 2. Boundary-clipped GPU idle seconds (declared vs undeclared) & GPU utilization.
    let known_unobserved = unobserved && !coverage_unknown;
    let mut idle_total_s = 0.0_f64;
    let mut decl_idle_s = 0.0_f64;
    let mut undecl_idle_s = 0.0_f64;
    let mut idle_interval_count = 0usize;
    let mut gpu_util_weighted: Vec<(f64, f64)> = Vec::new();
    let mut gpu_util_min = f64::INFINITY;
    let mut gpu_util_max = f64::NEG_INFINITY;
    let mut gpu_util_values: Vec<f64> = Vec::new();
    let mut gpu_util_interior_values: Vec<f64> = Vec::new();
    let mut gpu_util_interior_min = f64::INFINITY;
    let mut gpu_util_interior_max = f64::NEG_INFINITY;

    if !cand.force_unobserved
        && cand.kind != "builtin_queue"
        && !known_unobserved
        && !intervals.is_empty()
    {
        for ((node, _), series) in util_by_device {
            let (outages, unobserved_ticks) =
                gpu_node_coverage_gaps(node, node_timestamps, coverage_events);
            let merged_outages = merge_intervals(&outages);
            for &(ts, u) in series {
                if intervals.iter().any(|&(a, b)| ts >= a && ts <= b) {
                    gpu_util_values.push(u);
                    if intervals.iter().any(|&(a, b)| ts > a && ts < b) {
                        gpu_util_interior_min = gpu_util_interior_min.min(u);
                        gpu_util_interior_max = gpu_util_interior_max.max(u);
                        gpu_util_interior_values.push(u);
                    }
                }
            }
            for pair in series.windows(2) {
                let (t0, u0) = pair[0];
                let (t1, _) = pair[1];
                if t1 <= t0 || has_interior_gap(t0, t1, &unobserved_ticks) {
                    continue;
                }
                // A stalled pair counts for one sampler interval, as in the
                // run total it has to add up to.
                let (credited_end, _) = credited_sample_pair(t0, t1, recorded_interval_seconds);
                let covered_segs = subtract_intervals((t0, credited_end), &merged_outages);
                for &(a, b) in &intervals {
                    for &(c_lo, c_hi) in &covered_segs {
                        let lo = c_lo.max(a);
                        let hi = c_hi.min(b);
                        if hi <= lo {
                            continue;
                        }
                        let dt = (hi - lo) as f64;
                        gpu_util_weighted.push((u0, dt));
                        gpu_util_min = gpu_util_min.min(u0);
                        gpu_util_max = gpu_util_max.max(u0);
                        idle_interval_count += 1;
                        if u0 <= DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT {
                            let decl = overlap_seconds((lo, hi), expect_idle_gpu_union) as f64;
                            let undecl = (dt - decl).max(0.0);
                            idle_total_s += dt;
                            decl_idle_s += decl;
                            undecl_idle_s += undecl;
                        }
                    }
                }
            }
        }
    }

    // ANA-20: When a phase has no covered weighted intervals, only strictly
    // interior samples (not boundary samples from an adjacent phase) can
    // support an unweighted GPU utilization summary; a known-unobserved phase
    // (coverage_ratio == 0.0) always withholds gpu_util_pct.
    let gpu_util_pct = if known_unobserved {
        None
    } else if !gpu_util_weighted.is_empty() {
        let min_v = gpu_util_min.min(gpu_util_interior_min);
        let max_v = gpu_util_max.max(gpu_util_interior_max);
        summarize_weighted(gpu_util_weighted, min_v, max_v, gpu_util_values)
    } else if !gpu_util_interior_values.is_empty() {
        summarize_weighted(
            Vec::new(),
            gpu_util_interior_min,
            gpu_util_interior_max,
            gpu_util_interior_values,
        )
    } else {
        None
    };

    // 3. Peak GPU memory within phase intervals (MIG-deduplicated).
    let peak_gpu_memory_mib =
        if !cand.force_unobserved && cand.kind != "builtin_queue" && !known_unobserved {
            peak_gpu_memory_in_intervals(gpu_rows, &intervals)
        } else {
            None
        };

    // 4. Boundary-clipped CPU utilization (preceding-delta weighting).
    let cpu_util_pct = if !cand.force_unobserved && cand.kind != "builtin_queue" {
        summarize_cpu_in_intervals(cpu_by_node, &intervals)
    } else {
        None
    };

    // 5. Boundary-clipped trapezoidal physical-GPU energy with linear endpoint interpolation.
    let mut raw_joules = 0.0_f64;
    let mut covered_power_device_s = 0.0_f64;
    let mut power_interval_count = 0usize;
    let mut boundary_power_sum_w = 0.0_f64;
    let mut boundary_power_count = 0usize;

    if !cand.force_unobserved
        && cand.kind != "builtin_queue"
        && !known_unobserved
        && !intervals.is_empty()
    {
        for ((node, _), series) in power_by_device {
            let (outages, unobserved_ticks) =
                gpu_node_coverage_gaps(node, node_timestamps, coverage_events);
            let merged_outages = merge_intervals(&outages);
            if let Some(start_ts) = start_unix
                && let Some(p_near) = nearest_power(series, start_ts)
            {
                boundary_power_sum_w += p_near;
                boundary_power_count += 1;
            }
            for pair in series.windows(2) {
                let (t0, p0) = pair[0];
                let (t1, p1) = pair[1];
                if t1 <= t0 || has_interior_gap(t0, t1, &unobserved_ticks) {
                    continue;
                }
                // A stalled pair holds the earlier sample's power for one
                // sampler interval, as in the run total it has to add up to.
                let (credited_end, stalled) =
                    credited_sample_pair(t0, t1, recorded_interval_seconds);
                let p1 = if stalled { p0 } else { p1 };
                let dt_pair = (t1 - t0) as f64;
                let covered_segs = subtract_intervals((t0, credited_end), &merged_outages);
                for &(a, b) in &intervals {
                    for &(c_lo, c_hi) in &covered_segs {
                        let lo = c_lo.max(a);
                        let hi = c_hi.min(b);
                        if hi <= lo {
                            continue;
                        }
                        let p_lo = p0 + (p1 - p0) * ((lo - t0) as f64 / dt_pair);
                        let p_hi = p0 + (p1 - p0) * ((hi - t0) as f64 / dt_pair);
                        let dt = (hi - lo) as f64;
                        raw_joules += 0.5 * (p_lo + p_hi) * dt;
                        covered_power_device_s += dt;
                        power_interval_count += 1;
                    }
                }
            }
        }
    }

    let has_power = power_interval_count > 0 && covered_power_device_s > 0.0;
    if coverage_unknown && (gpu_util_pct.is_some() || cpu_util_pct.is_some() || has_power) {
        unobserved = false;
    }
    let gpu_util_pct = if unobserved { None } else { gpu_util_pct };
    let (gpu_energy_joules, gpu_energy_wh, gpu_power_mean_w) = if has_power && !sub_interval {
        (
            Some(round2(raw_joules)),
            Some(round4(raw_joules / 3600.0)),
            Some(round2(raw_joules / covered_power_device_s)),
        )
    } else {
        (None, None, None)
    };

    let boundary_energy_uncertainty_wh =
        match (cand.boundary_uncertainty_seconds, boundary_power_count > 0) {
            (Some(dt_unc), true) if dt_unc > 0 => {
                Some(round4((boundary_power_sum_w * dt_unc as f64) / 3600.0))
            }
            _ => None,
        };

    let idle_opt = (idle_interval_count > 0).then_some(idle_total_s);

    let row = PhaseTelemetryRow {
        name: cand.name.clone(),
        track: cand.track.clone(),
        kind: cand.kind.clone(),
        iteration_count: cand.iteration_count,
        expected_count: cand.expect_count,
        start_unix,
        end_unix,
        not_before_unix: cand.earliest_not_before,
        boundary_uncertainty_seconds: cand.boundary_uncertainty_seconds,
        boundary_energy_uncertainty_wh,
        active: cand.active,
        overrun: cand.overrun,
        too_short: cand.too_short,
        expect_seconds: cand.expect_seconds,
        warn_after_seconds: cand.warn_after_seconds,
        min_seconds: cand.min_seconds,
        expect_idle: cand.expect_idle.clone(),
        duration_seconds: round2(duration_s),
        observed_seconds: observed_s,
        uncovered_seconds: uncovered_s,
        coverage_ratio,
        degraded_coverage,
        unobserved,
        sub_interval,
        cpu_util_pct,
        gpu_util_pct,
        peak_gpu_memory_mib,
        idle_gpu_seconds: idle_opt.map(round2),
        declared_idle_gpu_seconds: idle_opt.map(|_| round2(decl_idle_s)),
        undeclared_idle_gpu_seconds: idle_opt.map(|_| round2(undecl_idle_s)),
        gpu_energy_joules,
        gpu_energy_wh,
        gpu_power_mean_w,
    };

    EvaluatedCandidate {
        row,
        duration_s,
        idle_s: idle_opt,
        decl_idle_s,
        undecl_idle_s,
        raw_joules: has_power.then_some(raw_joules),
    }
}

fn nearest_power(series: &[(u64, f64)], target: u64) -> Option<f64> {
    series
        .iter()
        .min_by_key(|(ts, _)| ts.abs_diff(target))
        .map(|(_, p)| *p)
}

fn build_physical_gpu_power_series(
    gpu_rows: &[GpuDeviceSampleRow],
) -> BTreeMap<(String, String), Vec<(u64, f64)>> {
    let mut by_device: BTreeMap<(String, String), BTreeMap<u64, f64>> = BTreeMap::new();
    for row in gpu_rows {
        if is_mig_slice_row(row) {
            continue;
        }
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        let Some(power_w) =
            parse_f64(row.power_draw_w.as_deref()).filter(|v| v.is_finite() && *v >= 0.0)
        else {
            continue;
        };
        let node = row.node.clone().unwrap_or_default();
        let dev = row
            .uuid
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| row.index.clone().filter(|s| !s.trim().is_empty()))
            .unwrap_or_else(|| "0".to_string());
        by_device
            .entry((node, dev))
            .or_default()
            .insert(ts, power_w);
    }
    by_device
        .into_iter()
        .map(|(k, map)| (k, map.into_iter().collect()))
        .collect()
}

fn build_gpu_util_series(
    gpu_rows: &[GpuDeviceSampleRow],
) -> BTreeMap<(String, String), Vec<(u64, f64)>> {
    let covered = MigCoveredParents::from_rows(gpu_rows);
    let mut by_device: BTreeMap<(String, String), BTreeMap<u64, f64>> = BTreeMap::new();
    for row in gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        if covered.covers_utilization(row) {
            continue;
        }
        let Some(util) = row.utilization_gpu_reading().non_negative() else {
            continue;
        };
        let node = row.node.clone().unwrap_or_default();
        let dev = row
            .uuid
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| row.index.clone().filter(|s| !s.trim().is_empty()))
            .unwrap_or_else(|| "0".to_string());
        by_device.entry((node, dev)).or_default().insert(ts, util);
    }
    by_device
        .into_iter()
        .map(|(k, map)| (k, map.into_iter().collect()))
        .collect()
}

fn build_cpu_node_series(cpu_rows: &[CpuSampleRow]) -> BTreeMap<String, Vec<(u64, Option<f64>)>> {
    let mut by_node: BTreeMap<String, Vec<(u64, Option<f64>)>> = BTreeMap::new();
    for row in cpu_rows {
        let Some(ts) = row.sampled_at.as_deref().and_then(parse_rfc3339_utc_unix) else {
            continue;
        };
        let util = row.cpu_util_pct.filter(|v| v.is_finite());
        by_node
            .entry(row.node.clone().unwrap_or_default())
            .or_default()
            .push((ts, util));
    }
    for samples in by_node.values_mut() {
        samples.sort_by_key(|(ts, _)| *ts);
    }
    by_node
}

fn integrate_phase_coverage(
    intervals: &[(u64, u64)],
    duration_s: f64,
    cov_windows: &[(u64, u64, f64)],
    meta: Option<&SamplerMetaFile>,
) -> Option<(f64, f64)> {
    if !cov_windows.is_empty() {
        let mut observed = 0.0;
        let mut uncovered = 0.0;
        for &(a, b) in intervals {
            for &(w_start, w_end, frac) in cov_windows {
                let lo = a.max(w_start);
                let hi = b.min(w_end);
                if hi > lo {
                    let dt = (hi - lo) as f64;
                    observed += dt * frac;
                    uncovered += dt * (1.0 - frac);
                }
            }
        }
        let accounted = observed + uncovered;
        if duration_s > accounted {
            uncovered += duration_s - accounted;
        }
        return Some((observed, uncovered));
    }

    // Legacy archive fallback without `coverage.jsonl`: only synthesize
    // coverage when `meta.json` actually recorded collector coverage; never
    // fabricate `1.0` (100% observed) when neither coverage events nor
    // collector coverage telemetry exist.
    let cov = meta.and_then(|m| {
        m.collectors
            .iter()
            .find(|c| c.collector_kind() == Some(MetricsCollector::Gpu))
            .or_else(|| {
                m.collectors
                    .iter()
                    .find(|c| c.collector_kind() == Some(MetricsCollector::Cpu))
            })
            .and_then(|c| c.coverage.as_ref())
    })?;
    let expected = cov.expected_nodes.max(1) as f64;
    let obs = (cov.observed_nodes as f64).min(expected);
    let frac = if !cov.degraded && obs >= expected {
        1.0
    } else if obs <= 0.0 {
        0.0
    } else {
        (obs / expected).clamp(0.0, 1.0)
    };
    Some((duration_s * frac, duration_s * (1.0 - frac)))
}

fn peak_gpu_memory_in_intervals(
    gpu_rows: &[GpuDeviceSampleRow],
    intervals: &[(u64, u64)],
) -> Option<u64> {
    if intervals.is_empty() {
        return None;
    }
    let covered = MigCoveredParents::from_rows(gpu_rows);
    let mut peak: Option<u64> = None;
    for row in gpu_rows {
        let Some(ts) = parse_rfc3339_utc_unix(&row.sampled_at) else {
            continue;
        };
        if !intervals.iter().any(|&(a, b)| ts >= a && ts <= b) {
            continue;
        }
        if covered.covers_memory_used(row) {
            continue;
        }
        if let Some(mem) = row.memory_used_mib_reading().as_u64_rounded() {
            peak = Some(peak.map_or(mem, |curr| curr.max(mem)));
        }
    }
    peak
}

fn summarize_cpu_in_intervals(
    cpu_by_node: &BTreeMap<String, Vec<(u64, Option<f64>)>>,
    intervals: &[(u64, u64)],
) -> Option<UtilizationSummary> {
    if intervals.is_empty() {
        return None;
    }
    let mut weighted: Vec<(f64, f64)> = Vec::new();
    let mut min_v = f64::INFINITY;
    let mut max_v = f64::NEG_INFINITY;
    let mut sample_values: Vec<f64> = Vec::new();
    for samples in cpu_by_node.values() {
        for &(ts, util_opt) in samples {
            if let Some(u) = util_opt
                && intervals.iter().any(|&(a, b)| ts >= a && ts <= b)
            {
                min_v = min_v.min(u);
                max_v = max_v.max(u);
                sample_values.push(u);
            }
        }
        for pair in samples.windows(2) {
            let t0 = pair[0].0;
            let t1 = pair[1].0;
            if t1 <= t0 {
                continue;
            }
            let Some(u) = pair[1].1 else {
                continue;
            };
            for &(a, b) in intervals {
                let lo = t0.max(a);
                let hi = t1.min(b);
                if hi > lo {
                    weighted.push((u, (hi - lo) as f64));
                    min_v = min_v.min(u);
                    max_v = max_v.max(u);
                }
            }
        }
    }
    summarize_weighted(weighted, min_v, max_v, sample_values)
}

fn summarize_weighted(
    weighted: Vec<(f64, f64)>,
    min_v: f64,
    max_v: f64,
    mut sample_values: Vec<f64>,
) -> Option<UtilizationSummary> {
    let total_weight: f64 = weighted.iter().map(|(_, w)| *w).sum();
    if total_weight <= 0.0 {
        if sample_values.is_empty() || !min_v.is_finite() || !max_v.is_finite() {
            return None;
        }
        let mean = sample_values.iter().sum::<f64>() / sample_values.len() as f64;
        sample_values.sort_by(f64::total_cmp);
        let idx = ((sample_values.len() as f64 * 0.95).ceil() as usize)
            .saturating_sub(1)
            .min(sample_values.len() - 1);
        return Some(UtilizationSummary {
            min: Some(round2(min_v)),
            mean: Some(round2(mean)),
            p95: Some(round2(sample_values[idx])),
            max: Some(round2(max_v)),
            sample_count: sample_values.len(),
        });
    }
    let mean = weighted.iter().map(|(v, w)| v * w).sum::<f64>() / total_weight;
    let p95 = time_weighted_quantile(&weighted, 0.95).unwrap_or(max_v);
    Some(UtilizationSummary {
        min: Some(round2(min_v)),
        mean: Some(round2(mean)),
        p95: Some(round2(p95)),
        max: Some(round2(max_v)),
        sample_count: sample_values.len().max(weighted.len()),
    })
}

pub(super) fn merge_intervals(raw: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut sorted: Vec<(u64, u64)> = raw.iter().copied().filter(|&(a, b)| b > a).collect();
    if sorted.is_empty() {
        return Vec::new();
    }
    sorted.sort_unstable();
    let mut merged = vec![sorted[0]];
    for (start, end) in sorted.into_iter().skip(1) {
        let last = merged.last_mut().expect("non-empty");
        if start <= last.1 {
            last.1 = last.1.max(end);
        } else {
            merged.push((start, end));
        }
    }
    merged
}

pub(super) fn subtract_intervals(base: (u64, u64), excluded: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let (start, end) = base;
    if end <= start {
        return Vec::new();
    }
    let merged = merge_intervals(excluded);
    let mut out = Vec::new();
    let mut cursor = start;
    for (ex_s, ex_e) in merged {
        if ex_e <= cursor {
            continue;
        }
        if ex_s >= end {
            break;
        }
        if ex_s > cursor {
            out.push((cursor, ex_s.min(end)));
        }
        cursor = cursor.max(ex_e);
        if cursor >= end {
            break;
        }
    }
    if cursor < end {
        out.push((cursor, end));
    }
    out
}

pub(super) fn overlap_seconds(base: (u64, u64), merged_set: &[(u64, u64)]) -> u64 {
    let (start, end) = base;
    if end <= start {
        return 0;
    }
    let mut total = 0u64;
    for &(s, e) in merged_set {
        let lo = start.max(s);
        let hi = end.min(e);
        if hi > lo {
            total = total.saturating_add(hi - lo);
        }
    }
    total.min(end - start)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn format_utc_rfc3339(ts: u64) -> String {
        crate::time_util::format_unix_rfc3339_utc(ts)
    }

    fn gpu_row(ts: u64, node: &str, uuid: &str, util: f64, power_w: f64) -> GpuDeviceSampleRow {
        GpuDeviceSampleRow {
            sampled_at: format_utc_rfc3339(ts),
            node: Some(node.to_string()),
            rank: None,
            local_rank: None,
            service: None,
            collector: Some("gpu".to_string()),
            vendor: Some("nvidia".to_string()),
            device_kind: Some("physical".to_string()),
            parent_uuid: None,
            mig_gi_id: None,
            mig_ci_id: None,
            mig_profile: None,
            index: Some("0".to_string()),
            uuid: Some(uuid.to_string()),
            name: Some("NVIDIA A100".to_string()),
            utilization_gpu: Some(format!("{util:.1}")),
            utilization_memory: None,
            memory_used_mib: Some("4096".to_string()),
            memory_total_mib: Some("81920".to_string()),
            temperature_c: None,
            power_draw_w: Some(format!("{power_w:.2}")),
            power_limit_w: Some("400.0".to_string()),
        }
    }

    #[test]
    fn startup_that_never_completed_spans_the_observed_run_with_no_workload() {
        let interval = |cands: &[PhaseCandidate], name: &str| {
            cands
                .iter()
                .find(|c| c.name == name)
                .map(|c| c.intervals.clone())
                .unwrap_or_default()
        };
        let bounds = ResolvedJobBounds {
            submitted_at: Some(960),
            alloc_start: Some(1_000),
            ready_at: None,
            startup_incomplete: true,
            teardown_start: None,
            last_observed_ts: Some(1_295),
            job_end: Some(1_300),
        };
        let cands = build_canonical_candidates(&bounds);
        assert_eq!(interval(&cands, "boot_to_ready"), vec![(1_000, 1_295)]);
        // No workload phase begins: it has zero length.
        assert_eq!(interval(&cands, "active_run"), vec![(1_295, 1_295)]);
        assert_eq!(interval(&cands, "unobserved_tail"), vec![(1_295, 1_300)]);

        // With readiness complete the workload starts at the ready time.
        let ready = ResolvedJobBounds {
            ready_at: Some(1_025),
            startup_incomplete: false,
            ..bounds
        };
        let cands = build_canonical_candidates(&ready);
        assert_eq!(interval(&cands, "boot_to_ready"), vec![(1_000, 1_025)]);
        assert_eq!(interval(&cands, "active_run"), vec![(1_025, 1_295)]);
    }

    #[test]
    fn linear_interpolation_conserves_energy_across_split_boundary() {
        // Single pair [100, 110] ramping linearly from 100W to 200W.
        // Whole interval energy = 0.5 * (100 + 200) * 10 = 1500 J = 0.4167 Wh.
        // Split at t = 104 (phase_a = [100, 104], phase_b = [104, 110]).
        // At t = 104, p(104) = 140W.
        // phase_a = 0.5 * (100 + 140) * 4 = 480 J.
        // phase_b = 0.5 * (140 + 200) * 6 = 1020 J.
        // Sum = 480 + 1020 = 1500 J exact!
        let rows = vec![
            gpu_row(100, "n0", "GPU-0", 0.0, 100.0),
            gpu_row(110, "n0", "GPU-0", 90.0, 200.0),
        ];
        let cands = vec![
            PhaseCandidate::builtin("phase_a", 100, 104, false),
            PhaseCandidate::builtin("phase_b", 104, 110, false),
        ];
        let report = integrate_phase_telemetry(&PhaseIntegrationInput {
            source: PhaseSourceKind::Declared,
            candidates: &cands,
            expect_idle_gpu_union: &[(100, 104)], // phase_a expects idle GPU
            allocation: (Some(100), Some(110)),
            sampler_interval_seconds: 1, // sampler interval 1s so neither phase is sub-interval
            gpu_rows: &rows,
            cpu_rows: &[],
            coverage_events: &[],
            meta: None,
            run_summary: None,
        });
        assert!(report.conservation.conserved_within_tolerance);
        assert_eq!(report.phases[0].gpu_energy_joules, Some(480.0));
        assert_eq!(report.phases[1].gpu_energy_joules, Some(1020.0));
        // Left-sample-hold util at t=100 is 0% (idle): 4s declared in phase_a, 6s undeclared in phase_b.
        assert_eq!(report.phases[0].declared_idle_gpu_seconds, Some(4.0));
        assert_eq!(report.phases[0].undeclared_idle_gpu_seconds, Some(0.0));
        assert_eq!(report.phases[1].declared_idle_gpu_seconds, Some(0.0));
        assert_eq!(report.phases[1].undeclared_idle_gpu_seconds, Some(6.0));
    }

    fn complete_gpu_tick(ts: u64) -> CoverageEvent {
        CoverageEvent {
            ts,
            collector: "gpu".to_string(),
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 1,
            observed_nodes: 1,
            degraded: false,
            reason: None,
        }
    }

    fn sampler_meta(interval_seconds: u64) -> SamplerMetaFile {
        serde_json::from_value(serde_json::json!({
            "interval_seconds": interval_seconds,
            "collectors": []
        }))
        .expect("sampler meta")
    }

    #[test]
    fn phases_around_a_sampler_stall_count_one_interval_of_it_and_are_not_fully_observed() {
        // One GPU sampled every 5 s, silent between +10 s and +610 s; every
        // tick that exists is complete. `load` ends in the middle of the
        // stall, `serve` starts there.
        let base = 1_765_100_000u64;
        let offsets = [0u64, 5, 10, 610, 615, 620];
        let rows: Vec<GpuDeviceSampleRow> = offsets
            .iter()
            .zip([
                (2.0, 100.0),
                (2.0, 120.0),
                (2.0, 200.0),
                (90.0, 400.0),
                (90.0, 300.0),
                (90.0, 300.0),
            ])
            .map(|(offset, (util, power))| gpu_row(base + offset, "n0", "GPU-0", util, power))
            .collect();
        let ticks: Vec<CoverageEvent> = offsets
            .iter()
            .map(|offset| complete_gpu_tick(base + offset))
            .collect();
        let cands = vec![
            PhaseCandidate::builtin("load", base, base + 300, false),
            PhaseCandidate::builtin("serve", base + 300, base + 620, false),
        ];
        let integrate = |meta: Option<&SamplerMetaFile>| {
            integrate_phase_telemetry(&PhaseIntegrationInput {
                source: PhaseSourceKind::Declared,
                candidates: &cands,
                expect_idle_gpu_union: &[],
                allocation: (Some(base), Some(base + 620)),
                sampler_interval_seconds: 5,
                gpu_rows: &rows,
                cpu_rows: &[],
                coverage_events: &ticks,
                meta,
                run_summary: None,
            })
        };

        let meta = sampler_meta(5);
        let report = integrate(Some(&meta));
        let (load, serve) = (&report.phases[0], &report.phases[1]);
        // Uptime: the ticks at +0, +5 and +10 s account for 5 s each, the
        // rest of `load` (285 s) and the first 310 s of `serve` for nothing.
        assert_eq!(
            (load.observed_seconds, load.uncovered_seconds),
            (15.0, 285.0)
        );
        assert_eq!(load.coverage_ratio, Some(0.05));
        assert_eq!(
            (serve.observed_seconds, serve.uncovered_seconds),
            (10.0, 310.0)
        );
        assert_eq!(serve.coverage_ratio, Some(10.0 / 320.0));
        // Energy: 550 + 800 J before the stall and 200 W * 5 s for the
        // stalled pair in `load`; 1750 + 1500 J in `serve`.
        assert_eq!(load.gpu_energy_joules, Some(2350.0));
        assert_eq!(serve.gpu_energy_joules, Some(3250.0));
        // Idle: 5 + 5 s and one interval of the stalled pair, all in `load`.
        assert_eq!(load.idle_gpu_seconds, Some(15.0));
        assert_eq!(serve.idle_gpu_seconds, Some(0.0));

        // Without a recorded interval the pair is integrated whole: the
        // 200 W to 400 W ramp crosses 296.67 W at the phase boundary.
        let report = integrate(None);
        let (load, serve) = (&report.phases[0], &report.phases[1]);
        assert_eq!(load.coverage_ratio, Some(1.0));
        assert_eq!(serve.coverage_ratio, Some(1.0));
        // 550 + 800 + 0.5 * (200 + 296.67) * 290 = 73 366.67 J
        assert_eq!(load.gpu_energy_joules, Some(73_366.67));
        // 0.5 * (296.67 + 400) * 310 + 1750 + 1500 = 111 233.33 J
        assert_eq!(serve.gpu_energy_joules, Some(111_233.33));
        assert_eq!(load.idle_gpu_seconds, Some(300.0));
        assert_eq!(serve.idle_gpu_seconds, Some(310.0));
    }

    #[test]
    fn sub_interval_phase_withholds_energy_while_conserving_total() {
        let rows = vec![
            gpu_row(100, "n0", "GPU-0", 80.0, 200.0),
            gpu_row(110, "n0", "GPU-0", 80.0, 200.0),
        ];
        // phase_a is 2s (< 5s sampler interval) -> sub_interval: true, energy: None.
        let cands = vec![
            PhaseCandidate::builtin("short_warmup", 100, 102, false),
            PhaseCandidate::builtin("eval", 102, 110, false),
        ];
        let report = integrate_phase_telemetry(&PhaseIntegrationInput {
            source: PhaseSourceKind::Declared,
            candidates: &cands,
            expect_idle_gpu_union: &[],
            allocation: (Some(100), Some(110)),
            sampler_interval_seconds: 5,
            gpu_rows: &rows,
            cpu_rows: &[],
            coverage_events: &[],
            meta: None,
            run_summary: None,
        });
        assert!(report.phases[0].sub_interval);
        assert_eq!(report.phases[0].gpu_energy_wh, None);
        assert_eq!(report.phases[1].gpu_energy_joules, Some(1600.0));
        assert!(
            report
                .conservation
                .withheld_sub_interval_gpu_energy_wh
                .is_some_and(|w| (w - (400.0 / 3600.0)).abs() < 1e-4)
        );
        assert!(report.conservation.conserved_within_tolerance);
    }

    proptest! {
        #[test]
        fn proptest_disjoint_main_phases_conserve_duration_idle_and_energy(
            deltas in prop::collection::vec(1u64..15, 2..12),
            utils in prop::collection::vec(0u32..100, 3..13),
            powers in prop::collection::vec(20u32..400, 3..13),
            cuts in prop::collection::vec(0u64..120, 1..5),
            expect_idle_first in any::<bool>(),
        ) {
            let base = 1_765_100_000u64;
            let mut ts = base;
            let mut rows = Vec::new();
            let count = deltas.len() + 1;
            for i in 0..count {
                let u = f64::from(utils[i % utils.len()]);
                let p = f64::from(powers[i % powers.len()]);
                rows.push(gpu_row(ts, "n0", "GPU-0", u, p));
                if i < deltas.len() {
                    ts += deltas[i];
                }
            }
            let span = ts - base;
            let mut sorted_cuts: Vec<u64> = cuts.into_iter().map(|c| base + (c % span.max(1))).collect();
            sorted_cuts.sort_unstable();
            sorted_cuts.dedup();

            let mut boundaries = vec![base];
            boundaries.extend(sorted_cuts.into_iter().filter(|&c| c > base && c < ts));
            boundaries.push(ts);

            let mut cands = Vec::new();
            let mut idle_union = Vec::new();
            for (idx, w) in boundaries.windows(2).enumerate() {
                let mut c = PhaseCandidate::builtin(&format!("p{idx}"), w[0], w[1], false);
                if idx == 0 && expect_idle_first {
                    c.expect_idle = vec![PhaseIdleResource::Gpu];
                    idle_union.push((w[0], w[1]));
                }
                cands.push(c);
            }
            // Also add an overlapping secondary track that must NOT double-count main totals.
            let mut overlay = PhaseCandidate::builtin("checkpoint_flush", base, base + (span / 2).max(1), false);
            overlay.track = "io".to_string();
            overlay.expect_idle = vec![PhaseIdleResource::Gpu];
            idle_union.push((base, base + (span / 2).max(1)));
            cands.push(overlay);

            // Compute exact whole-run truth directly from rows.
            let mut truth_joules = 0.0_f64;
            let mut truth_idle = 0.0_f64;
            for pair in rows.windows(2) {
                let t0 = parse_rfc3339_utc_unix(&pair[0].sampled_at).unwrap();
                let t1 = parse_rfc3339_utc_unix(&pair[1].sampled_at).unwrap();
                let dt = (t1 - t0) as f64;
                let p0 = pair[0].power_draw_w.as_deref().unwrap().parse::<f64>().unwrap();
                let p1 = pair[1].power_draw_w.as_deref().unwrap().parse::<f64>().unwrap();
                let u0 = pair[0].utilization_gpu.as_deref().unwrap().parse::<f64>().unwrap();
                truth_joules += 0.5 * (p0 + p1) * dt;
                if u0 <= DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT {
                    truth_idle += dt;
                }
            }

            let idle_union_merged = merge_intervals(&idle_union);
            let report = integrate_phase_telemetry(&PhaseIntegrationInput {
                source: PhaseSourceKind::Declared,
                candidates: &cands,
                expect_idle_gpu_union: &idle_union_merged,
                allocation: (Some(base), Some(ts)),
                sampler_interval_seconds: 5,
                gpu_rows: &rows,
                cpu_rows: &[],
                coverage_events: &[],
                meta: None,
                run_summary: None,
            });

            // Duration conservation.
            let main_dur = report.conservation.main_track_duration_seconds
                + report.conservation.unattributed_duration_seconds;
            prop_assert!((main_dur - span as f64).abs() <= 0.05);

            // Idle conservation (declared + undeclared == truth_idle).
            let decl = report.conservation.declared_idle_gpu_seconds_total.unwrap_or(0.0);
            let undecl = report.conservation.undeclared_idle_gpu_seconds_total.unwrap_or(0.0);
            prop_assert!(((decl + undecl) - truth_idle).abs() <= 0.05);

            // Energy conservation (main + unattributed + withheld == truth_wh).
            let recon_wh = report.conservation.main_track_gpu_energy_wh.unwrap_or(0.0)
                + report.conservation.unattributed_gpu_energy_wh.unwrap_or(0.0)
                + report.conservation.withheld_sub_interval_gpu_energy_wh.unwrap_or(0.0);
            prop_assert!((recon_wh - (truth_joules / 3600.0)).abs() <= 0.002);
            prop_assert!(report.conservation.conserved_within_tolerance);
        }
    }

    #[test]
    fn live_phase_strip_and_watchdog_context_cover_overruns_too_short_and_overlays() {
        use crate::job::events::JobEvent;
        use crate::spec::{
            PhaseServiceEvent, PhaseTriggerSpec, PhaseWatchdogOverride, WatchdogResourceConfig,
        };

        let declared = vec![
            PhaseSpec {
                name: "model_load".to_string(),
                track: None,
                enter: PhaseTriggerSpec::Marker { service: None },
                exit: None,
                expect_idle: vec![PhaseIdleResource::Gpu, PhaseIdleResource::Cpu],
                expect: Some(crate::spec::SpecDuration(30)),
                warn_after: Some(crate::spec::SpecDuration(60)),
                min: Some(crate::spec::SpecDuration(10)),
                repeat: false,
                expect_count: None,
                watchdog: None,
            },
            PhaseSpec {
                name: "eval".to_string(),
                track: None,
                enter: PhaseTriggerSpec::Service {
                    service: "client".to_string(),
                    on: PhaseServiceEvent::Started,
                },
                exit: None,
                expect_idle: vec![PhaseIdleResource::Gpu],
                expect: Some(crate::spec::SpecDuration(20)),
                warn_after: Some(crate::spec::SpecDuration(40)),
                min: None,
                repeat: false,
                expect_count: None,
                watchdog: Some(PhaseWatchdogOverride {
                    gpu: Some(WatchdogResourceConfig {
                        window: Some(crate::spec::SpecDuration(15)),
                        compute_below_pct: Some(5),
                        memory_resident_above_pct: None,
                    }),
                    cpu: None,
                }),
            },
            PhaseSpec {
                name: "cleanup".to_string(),
                track: None,
                enter: PhaseTriggerSpec::Marker { service: None },
                exit: None,
                expect_idle: Vec::new(),
                expect: None,
                warn_after: None,
                min: None,
                repeat: false,
                expect_count: None,
                watchdog: None,
            },
            PhaseSpec {
                name: "checkpoint_flush".to_string(),
                track: Some("io".to_string()),
                enter: PhaseTriggerSpec::Marker { service: None },
                exit: None,
                expect_idle: vec![PhaseIdleResource::Cpu],
                expect: None,
                warn_after: Some(crate::spec::SpecDuration(15)),
                min: None,
                repeat: true,
                expect_count: Some(2),
                watchdog: None,
            },
        ];

        let mk = |seq: u64, ts_unix: u64, kind: &str, phase: Option<&str>, track: Option<&str>| {
            let mut val = serde_json::json!({
                "seq": seq,
                "ts_unix": ts_unix,
                "attempt": 1,
                "kind": kind,
                "not_before_unix": ts_unix.saturating_sub(3),
            });
            if let Some(p) = phase {
                val["phase"] = serde_json::json!(p);
            }
            if let Some(t) = track {
                val["track"] = serde_json::json!(t);
            }
            serde_json::from_value::<JobEvent>(val).expect("job event")
        };

        let mut too_short_ev = mk(
            3,
            1_005,
            "phase.too_short",
            Some("model_load"),
            Some("main"),
        );
        too_short_ev.elapsed_seconds = Some(5);
        too_short_ev.min_seconds = Some(10);

        let events = vec![
            mk(1, 1_000, "phase.entered", Some("model_load"), Some("main")),
            mk(2, 1_005, "phase.exited", Some("model_load"), Some("main")),
            too_short_ev,
            mk(4, 1_005, "phase.entered", Some("eval"), Some("main")),
            mk(
                5,
                1_010,
                "phase.entered",
                Some("checkpoint_flush"),
                Some("io"),
            ),
            mk(
                6,
                1_030,
                "phase.overrun",
                Some("checkpoint_flush"),
                Some("io"),
            ),
            mk(7, 1_015, "phase.entered", Some("ad_hoc"), Some("aux")),
            mk(8, 1_020, "phase.entered", Some("ad_hoc"), Some("aux")),
            mk(9, 1_025, "phase.exited", Some("ad_hoc"), Some("aux")),
        ];

        // Non-terminal reconstruction at now=1060 triggers overrun on active `eval` (>= 40s).
        let live = reconstruct_declared_timeline(&declared, &events, 1_060, false);
        let eval_entry = live.entries.iter().find(|e| e.name == "eval").unwrap();
        assert!(eval_entry.active);
        assert!(eval_entry.overrun);
        let ad_hoc = live.entries.iter().find(|e| e.name == "ad_hoc").unwrap();
        assert_eq!(ad_hoc.intervals.len(), 2);
        assert!(ad_hoc.max_boundary_uncertainty >= 3);

        // Terminal reconstruction closes active phases.
        let term = reconstruct_declared_timeline(&declared, &events, 1_060, true);
        assert!(term.entries.iter().all(|e| !e.active));

        // Exercise build_live_phase_strip_bounded & build_phase_watchdog_context on disk.
        let tmp = tempfile::tempdir().expect("tmpdir");
        let spec_path = tmp.path().join("compose.yaml");
        std::fs::write(
            &spec_path,
            r#"services:
  client:
    image: busybox
    command: ["sh", "-c", "true"]
slurm:
  phases:
    - name: model_load
      enter: { type: marker }
      min: 10
      expect_idle: [gpu, cpu]
    - name: eval
      enter: { type: service, service: client, on: started }
      warn_after: 40
      expect_idle: [gpu]
      watchdog:
        gpu:
          window: 15
          compute_below_pct: 5
    - name: cleanup
      enter: { type: marker }
    - name: checkpoint_flush
      track: io
      enter: { type: marker }
      warn_after: 15
      expect_idle: [cpu]
"#,
        )
        .expect("write spec");
        let job_root = tmp.path().join("1");
        std::fs::create_dir_all(&job_root).expect("mkdir job_root");
        let events_body: String = events
            .iter()
            .map(|e| format!("{}\n", serde_json::to_string(e).unwrap()))
            .collect();
        std::fs::write(job_root.join("events.jsonl"), events_body).expect("write events");

        let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "job_id": "1",
            "submitted_at": 1_000,
            "compose_file": spec_path,
            "submit_dir": tmp.path(),
            "script_path": tmp.path().join("job.sbatch"),
            "cache_dir": tmp.path().join("cache"),
            "runtime_root": tmp.path(),
            "batch_log": tmp.path().join("batch.out"),
            "service_logs": {}
        }))
        .expect("submission record");

        let (strip, signals) = build_live_phase_strip_bounded(
            Some(&spec_path),
            &record,
            None,
            false,
            1_060,
            false,
            None,
        );
        let strip = strip.expect("phase strip");
        assert!(
            strip
                .main_phases
                .iter()
                .any(|p| p.name == "model_load" && p.state == LivePhaseStripItemState::Completed)
        );
        assert!(
            strip
                .main_phases
                .iter()
                .any(|p| p.name == "eval" && p.state == LivePhaseStripItemState::Overrun)
        );
        assert!(
            strip
                .main_phases
                .iter()
                .any(|p| p.name == "cleanup" && p.state == LivePhaseStripItemState::Pending)
        );
        assert_eq!(strip.active_overlays.len(), 1);
        assert_eq!(strip.active_overlays[0].name, "checkpoint_flush");
        assert!(strip.active_overlays[0].overrun);
        assert_eq!(signals.too_short_phases.len(), 1);
        assert_eq!(signals.active_overruns.len(), 2);

        // Once the job is terminal, the finished `eval` phase keeps its overrun
        // marker instead of collapsing into a plain completed chip, and its
        // duration freezes at `terminal_end_unix` even if `now_unix` advances.
        let (terminal_strip, terminal_signals) = build_live_phase_strip_bounded(
            Some(&spec_path),
            &record,
            None,
            false,
            9_999,
            true,
            Some(1_060),
        );
        let terminal_strip = terminal_strip.expect("terminal phase strip");
        let state_of = |name: &str| {
            terminal_strip
                .main_phases
                .iter()
                .find(|p| p.name == name)
                .map(|p| p.state)
        };
        assert_eq!(
            state_of("eval"),
            Some(LivePhaseStripItemState::CompletedOverrun)
        );
        assert_eq!(
            state_of("model_load"),
            Some(LivePhaseStripItemState::Completed)
        );
        assert_eq!(state_of("cleanup"), Some(LivePhaseStripItemState::Pending));
        assert!(terminal_signals.active_overruns.is_empty());
        assert_eq!(
            serde_json::to_value(LivePhaseStripItemState::CompletedOverrun).unwrap(),
            serde_json::json!("completed_overrun")
        );

        let wd_ctx = build_phase_watchdog_context(&spec_path, &record, 1_060);
        assert_eq!(wd_ctx.active_expect_idle_gpu_phase.as_deref(), Some("eval"));
        assert_eq!(
            wd_ctx.active_expect_idle_cpu_phase.as_deref(),
            Some("checkpoint_flush")
        );
        assert_eq!(wd_ctx.active_main_phase_entered_at, Some(1_005));
        assert!(wd_ctx.active_watchdog_override.is_some());
        assert!(!wd_ctx.expect_idle_gpu_intervals.is_empty());
        assert!(!wd_ctx.expect_idle_cpu_intervals.is_empty());
    }

    #[test]
    fn cpu_coverage_windows_and_legacy_meta_fallback_integrate_honestly() {
        use crate::job::sampler_protocol::{CpuSampleRow, SamplerMetaFile};
        use crate::job::telemetry::CoverageEvent;

        let base = 1_700_000_000_u64;
        let cpu_rows: Vec<CpuSampleRow> = vec![
            serde_json::from_value(serde_json::json!({
                "sampled_at": format_utc_rfc3339(base),
                "node": "node01",
                "cpu_util_pct": 20.0
            }))
            .unwrap(),
            serde_json::from_value(serde_json::json!({
                "sampled_at": format_utc_rfc3339(base + 10),
                "node": "node01",
                "cpu_util_pct": 60.0
            }))
            .unwrap(),
            serde_json::from_value(serde_json::json!({
                "sampled_at": "not-a-timestamp",
                "node": "node01",
                "cpu_util_pct": 99.0
            }))
            .unwrap(),
        ];
        let cpu_by_node = build_cpu_node_series(&cpu_rows);
        let cpu_summary =
            summarize_cpu_in_intervals(&cpu_by_node, &[(base, base + 10)]).expect("cpu summary");
        assert_eq!(cpu_summary.min, Some(20.0));
        assert_eq!(cpu_summary.max, Some(60.0));
        assert!(summarize_cpu_in_intervals(&cpu_by_node, &[]).is_none());

        // Single-point fallback in summarize_weighted (zero total weight, sample_count > 0).
        let single_pt =
            summarize_cpu_in_intervals(&cpu_by_node, &[(base, base)]).expect("single-point");
        assert_eq!(single_pt.mean, Some(20.0));

        // Multi-collector coverage windows with full + degraded + unknown scope.
        let cov_events = vec![
            CoverageEvent {
                ts: base,
                collector: "gpu".to_string(),
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 2,
                degraded: false,
                reason: None,
            },
            CoverageEvent {
                ts: base + 10,
                collector: "gpu".to_string(),
                scope: CollectorCoverageScope::BatchNode,
                expected_nodes: 2,
                observed_nodes: 1,
                degraded: true,
                reason: Some("fanout".to_string()),
            },
            CoverageEvent {
                ts: base + 20,
                collector: "gpu".to_string(),
                scope: CollectorCoverageScope::Unknown,
                expected_nodes: 2,
                observed_nodes: 0,
                degraded: true,
                reason: Some("timeout".to_string()),
            },
            CoverageEvent {
                ts: base + 30,
                collector: "gpu".to_string(),
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 2,
                degraded: false,
                reason: None,
            },
            CoverageEvent {
                ts: base,
                collector: "cpu".to_string(),
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 2,
                degraded: false,
                reason: None,
            },
            CoverageEvent {
                ts: base + 30,
                collector: "cpu".to_string(),
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 2,
                degraded: false,
                reason: None,
            },
        ];
        let samples = RecordedTelemetry {
            coverage_events: cov_events,
            ..RecordedTelemetry::default()
        };
        let view = TelemetryView::new(&samples, None);
        let windows = view.coverage_windows();
        assert_eq!(windows.len(), 3);
        let (obs, unc) =
            integrate_phase_coverage(&[(base, base + 30)], 30.0, windows, None).expect("cov");
        assert!((obs - 15.0).abs() < 1e-6);
        assert!((unc - 15.0).abs() < 1e-6);
        // Without coverage windows or collector coverage metadata, coverage is unknown (None).
        assert_eq!(
            integrate_phase_coverage(&[(base, base + 30)], 30.0, &[], None),
            None
        );

        // Legacy fallback using SamplerMetaFile when coverage.jsonl is absent.
        let meta: SamplerMetaFile = serde_json::from_value(serde_json::json!({
            "interval_seconds": 5,
            "collectors": [{
                "name": "gpu",
                "enabled": true,
                "available": true,
                "coverage": {
                    "scope": "batch_node",
                    "expected_nodes": 2,
                    "observed_nodes": 1,
                    "degraded": true,
                    "notes": []
                }
            }]
        }))
        .expect("sampler meta");
        let (legacy_obs, legacy_unc) =
            integrate_phase_coverage(&[(base, base + 20)], 20.0, &[], Some(&meta))
                .expect("legacy cov");
        assert!((legacy_obs - 10.0).abs() < 1e-6);
        assert!((legacy_unc - 10.0).abs() < 1e-6);

        // Peak GPU memory extraction ignores invalid timestamps and respects intervals.
        let mut gpu = gpu_row(base + 5, "node01", "GPU-1", 80.0, 200.0);
        gpu.memory_used_mib = Some("4096".to_string());
        let mut bad_row = gpu_row(base + 5, "node01", "GPU-1", 80.0, 200.0);
        bad_row.sampled_at = "invalid".to_string();
        bad_row.memory_used_mib = Some("9999".to_string());
        assert_eq!(
            peak_gpu_memory_in_intervals(&[gpu, bad_row], &[(base, base + 10)]),
            Some(4096)
        );
        assert_eq!(peak_gpu_memory_in_intervals(&[], &[]), None);
    }

    #[test]
    fn conservation_rejects_inconsistent_energy_and_overlapping_main_durations() {
        let rows = vec![
            gpu_row(100, "n0", "GPU-0", 80.0, 200.0),
            gpu_row(110, "n0", "GPU-0", 80.0, 200.0),
        ];
        // True energy = 2000 J = 0.5556 Wh.
        let cands = vec![
            PhaseCandidate::builtin("p1", 100, 105, false),
            PhaseCandidate::builtin("p2", 105, 110, false),
        ];
        let mut bogus_summary = RunTelemetrySummary {
            observed_seconds: 10.0,
            uncovered_seconds: 0.0,
            coverage_ratio: Some(1.0),
            allocation_evidence: None,
            cpu_util_pct: None,
            gpu_util_pct: None,
            peak_gpu_memory_mib: None,
            peak_fleet_gpu_memory_mib: None,
            idle_gpu_seconds: Some(0.0),
            idle_gpu_threshold_pct: DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
            idle_gpu_basis: None,
            gpu_energy_joules: Some(36_000.0),
            gpu_energy_wh: Some(10.0), // deliberately inconsistent with 0.5556 Wh!
            gpu_power_mean_w: Some(200.0),
            gpu_power_paired_wall_seconds: None,
            gpu_energy_basis: None,
            queue_wait_seconds: None,
            time_to_ready_seconds: None,
            wall_seconds: Some(10),
            parsed_jsonl_lines: 2,
            skipped_jsonl_lines: 0,
            unobserved_tail_seconds: None,
            unobserved_tail_known: true,
            summarized_attempt: None,
            total_attempts: None,
            attempt_scope: None,
        };
        let bad_energy = integrate_phase_telemetry(&PhaseIntegrationInput {
            source: PhaseSourceKind::Declared,
            candidates: &cands,
            expect_idle_gpu_union: &[],
            allocation: (Some(100), Some(110)),
            sampler_interval_seconds: 1,
            gpu_rows: &rows,
            cpu_rows: &[],
            coverage_events: &[],
            meta: None,
            run_summary: Some(&bogus_summary),
        });
        assert!(
            !bad_energy.conservation.conserved_within_tolerance,
            "deliberately inconsistent total Wh MUST fail conservation"
        );

        // Over-attributed energy (computed 0.5556 Wh > reported 0.1 Wh) also fails.
        bogus_summary.gpu_energy_wh = Some(0.1);
        let over_attr = integrate_phase_telemetry(&PhaseIntegrationInput {
            source: PhaseSourceKind::Declared,
            candidates: &cands,
            expect_idle_gpu_union: &[],
            allocation: (Some(100), Some(110)),
            sampler_interval_seconds: 1,
            gpu_rows: &rows,
            cpu_rows: &[],
            coverage_events: &[],
            meta: None,
            run_summary: Some(&bogus_summary),
        });
        assert!(!over_attr.conservation.conserved_within_tolerance);

        // Overlapping main-track candidates fail duration consistency.
        bogus_summary.gpu_energy_wh = Some(0.5556);
        let overlapping = vec![
            PhaseCandidate::builtin("p1", 100, 108, false),
            PhaseCandidate::builtin("p2", 104, 110, false),
        ];
        let bad_dur = integrate_phase_telemetry(&PhaseIntegrationInput {
            source: PhaseSourceKind::Declared,
            candidates: &overlapping,
            expect_idle_gpu_union: &[],
            allocation: (Some(100), Some(110)),
            sampler_interval_seconds: 1,
            gpu_rows: &rows,
            cpu_rows: &[],
            coverage_events: &[],
            meta: None,
            run_summary: Some(&bogus_summary),
        });
        assert!(!bad_dur.conservation.conserved_within_tolerance);
    }

    #[test]
    fn peer_closing_repeat_overrun_reset_archive_freeze_and_zero_weight_mean() {
        use crate::spec::PhaseTriggerSpec;

        let declared = vec![
            PhaseSpec {
                name: "step_a".to_string(),
                track: None,
                enter: PhaseTriggerSpec::Marker { service: None },
                exit: None,
                expect_idle: Vec::new(),
                expect: None,
                warn_after: Some(crate::spec::SpecDuration(10)),
                min: None,
                repeat: true,
                expect_count: Some(2),
                watchdog: None,
            },
            PhaseSpec {
                name: "step_b".to_string(),
                track: None,
                enter: PhaseTriggerSpec::Marker { service: None },
                exit: None,
                expect_idle: Vec::new(),
                expect: None,
                warn_after: None,
                min: None,
                repeat: false,
                expect_count: None,
                watchdog: None,
            },
        ];
        let mk = |seq: u64, ts_unix: u64, kind: &str, phase: &str| {
            serde_json::from_value::<JobEvent>(serde_json::json!({
                "seq": seq,
                "ts_unix": ts_unix,
                "attempt": 0,
                "kind": kind,
                "phase": phase,
                "track": "main"
            }))
            .expect("event")
        };
        // Iteration 1 of step_a enters at 1000 and overruns at 1015; step_b enters at 1020
        // without explicit step_a exit (must close step_a at 1020!); iteration 2 of step_a
        // enters at 1030 (must close step_b at 1030 and NOT immediately raise active overrun!).
        let events = vec![
            mk(1, 1_000, "phase.entered", "step_a"),
            mk(2, 1_015, "phase.overrun", "step_a"),
            mk(3, 1_020, "phase.entered", "step_b"),
            mk(4, 1_030, "phase.entered", "step_a"),
        ];
        let tl = reconstruct_declared_timeline(&declared, &events, 1_033, false);
        let step_a = tl.entries.iter().find(|e| e.name == "step_a").unwrap();
        let step_b = tl.entries.iter().find(|e| e.name == "step_b").unwrap();
        assert_eq!(step_a.intervals, vec![(1_000, 1_020), (1_030, 1_033)]);
        assert_eq!(step_b.intervals, vec![(1_020, 1_030)]);
        assert!(!step_b.active);
        assert!(step_a.active);
        assert!(step_a.overrun, "historical overrun preserved");
        assert!(
            !step_a.current_overrun,
            "fresh iteration must not inherit active overrun"
        );

        // Archive mode freezes elapsed time at recorded event timestamp, ignoring live now=9999.
        let tmp = tempfile::tempdir().expect("tmpdir");
        let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "job_id": "2",
            "submitted_at": 1_000,
            "compose_file": tmp.path().join("compose.yaml"),
            "submit_dir": tmp.path(),
            "script_path": tmp.path().join("job.sbatch"),
            "cache_dir": tmp.path().join("cache"),
            "runtime_root": tmp.path(),
            "batch_log": tmp.path().join("batch.out"),
            "service_logs": {}
        }))
        .expect("record");
        let (strip, signals) = build_live_phase_strip_from_events(
            None,
            &record,
            &events,
            true,
            9_999,
            false,
            Some(1_033),
        );
        let strip = strip.expect("archive strip");
        let item_a = strip
            .main_phases
            .iter()
            .find(|p| p.name == "step_a")
            .unwrap();
        assert_eq!(item_a.state, LivePhaseStripItemState::Active);
        assert_eq!(item_a.elapsed_seconds, Some(3));
        assert!(signals.active_overruns.is_empty());

        // Zero-weight fallback in summarize_weighted uses arithmetic mean, not midrange.
        let zero_wt = summarize_weighted(Vec::new(), 0.0, 100.0, vec![0.0, 0.0, 0.0, 100.0])
            .expect("zero weight summary");
        assert_eq!(zero_wt.mean, Some(25.0));
        assert_eq!(zero_wt.p95, Some(100.0));

        // Window clipping in integrate_phase_telemetry_in_window clips phases and energy cleanly.
        let rows = vec![
            gpu_row(100, "n0", "GPU-0", 80.0, 100.0),
            gpu_row(110, "n0", "GPU-0", 80.0, 200.0),
            gpu_row(120, "n0", "GPU-0", 80.0, 200.0),
        ];
        let cands = vec![
            PhaseCandidate::builtin("p1", 105, 110, false),
            PhaseCandidate::builtin("p2", 110, 115, false),
        ];
        let samples = RecordedTelemetry {
            gpu_rows: rows,
            ..RecordedTelemetry::default()
        };
        let win_report = integrate_phase_telemetry_in_window(
            PhaseSourceKind::Declared,
            &cands,
            &[],
            (Some(105), Some(115)),
            1,
            &TelemetryView::new(&samples, Some((105, 115))),
            None,
        );
        assert_eq!(win_report.phases.len(), 2);
        assert_eq!(win_report.phases[0].gpu_energy_joules, Some(875.0));
        assert_eq!(win_report.phases[1].gpu_energy_joules, Some(1000.0));
        assert!(win_report.conservation.conserved_within_tolerance);
        // No coverage windows & no collector coverage metadata => coverage_ratio is None.
        assert_eq!(win_report.phases[0].coverage_ratio, None);
    }

    #[test]
    fn open_run_with_empty_services_uses_observed_until_and_conserves() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "job_id": "606",
            "submitted_at": 90,
            "compose_file": tmp.path().join("compose.yaml"),
            "submit_dir": tmp.path(),
            "script_path": tmp.path().join("job.sbatch"),
            "cache_dir": tmp.path().join("cache"),
            "runtime_root": tmp.path(),
            "batch_log": tmp.path().join("batch.out"),
            "service_logs": {}
        }))
        .expect("record");

        // Open run with job_started_at set, empty services list, telemetry samples
        // through t=130, and a newer observation cutoff at t=140.
        let runtime_state = ServiceRuntimeStateFile {
            updated_at_unix: Some(140),
            job_started_at: Some(100),
            job_finished_at: None,
            services: Vec::new(),
            ..ServiceRuntimeStateFile::default()
        };
        let samples = RecordedTelemetry {
            gpu_rows: vec![
                gpu_row(100, "n0", "GPU-0", 80.0, 200.0),
                gpu_row(110, "n0", "GPU-0", 80.0, 200.0),
                gpu_row(120, "n0", "GPU-0", 80.0, 200.0),
                gpu_row(130, "n0", "GPU-0", 80.0, 200.0),
            ],
            ..RecordedTelemetry::default()
        };
        let view = TelemetryView::new(&samples, None);
        let rollup = super::super::telemetry_summary::summarize_observations(
            &record,
            Some(&runtime_state),
            None,
            (None, None),
            None,
            &view,
            Some(140),
        );
        let summary = rollup.summary.as_ref().expect("run summary");
        assert_eq!(summary.wall_seconds, Some(40));

        let report = phase_report_from_observations(&PhaseObservationInput {
            record: &record,
            runtime_state: Some(&runtime_state),
            host_facts: None,
            scheduler_bounds: (None, None),
            run_summary: Some(summary),
            archive_mode: true,
            view: &view,
            events: &[],
            observed_until: Some(140),
        })
        .expect("phase report");
        assert_eq!(report.conservation.wall_seconds_total, Some(40));
        assert!(
            report.conservation.conserved_within_tolerance,
            "open run with empty services must conserve with run summary: {:?}",
            report.conservation
        );
    }

    #[test]
    fn zero_second_phase_duration_normalizes_negative_zero() {
        assert!(!round2(-0.0).is_sign_negative());
        assert!(!round4(-0.0).is_sign_negative());
        let json = serde_json::to_string(&round2(-0.0)).expect("json");
        assert_eq!(json, "0.0");
    }

    #[test]
    fn ana20_unobserved_teardown_phase_withholds_gpu_util_instead_of_emitting_zero() {
        // Mirror job 205: active_run [100, 120] observed at 100..=120 with a 0%
        // boundary sample right at t=120, followed by teardown [120, 124] with
        // zero coverage (sampler stopped at 120).
        let base = 1_765_100_100u64;
        let rows = vec![
            gpu_row(base, "n0", "GPU-0", 90.0, 300.0),
            gpu_row(base + 5, "n0", "GPU-0", 90.0, 300.0),
            gpu_row(base + 10, "n0", "GPU-0", 85.0, 280.0),
            gpu_row(base + 15, "n0", "GPU-0", 80.0, 260.0),
            gpu_row(base + 20, "n0", "GPU-0", 0.0, 45.0),
        ];
        let cov = vec![
            complete_gpu_tick(base),
            complete_gpu_tick(base + 5),
            complete_gpu_tick(base + 10),
            complete_gpu_tick(base + 15),
            complete_gpu_tick(base + 20),
        ];
        let meta = sampler_meta(5);
        let cands = vec![
            PhaseCandidate::builtin("eval", base, base + 20, false),
            PhaseCandidate::builtin("teardown", base + 20, base + 24, false),
        ];
        let report = integrate_phase_telemetry(&PhaseIntegrationInput {
            source: PhaseSourceKind::Declared,
            candidates: &cands,
            expect_idle_gpu_union: &[],
            allocation: (Some(base), Some(base + 24)),
            sampler_interval_seconds: 5,
            gpu_rows: &rows,
            cpu_rows: &[],
            coverage_events: &cov,
            meta: Some(&meta),
            run_summary: None,
        });
        let eval = report.phases.iter().find(|p| p.name == "eval").unwrap();
        let teardown = report.phases.iter().find(|p| p.name == "teardown").unwrap();
        assert!(!eval.unobserved);
        assert!(eval.gpu_util_pct.is_some());
        assert!(teardown.unobserved, "teardown must be unobserved");
        assert_eq!(teardown.coverage_ratio, Some(0.0));
        assert_eq!(
            teardown.gpu_util_pct, None,
            "unobserved teardown phase must withhold gpu_util_pct instead of emitting 0.0% from boundary sample"
        );
        assert_eq!(teardown.peak_gpu_memory_mib, None);
        assert!(report.conservation.conserved_within_tolerance);

        // Even without coverage.jsonl, a teardown phase with only a boundary
        // sample at its start timestamp (no interior samples or covered pairs)
        // must withhold gpu_util_pct.
        let no_cov_report = integrate_phase_telemetry(&PhaseIntegrationInput {
            source: PhaseSourceKind::Declared,
            candidates: &cands,
            expect_idle_gpu_union: &[],
            allocation: (Some(base), Some(base + 24)),
            sampler_interval_seconds: 5,
            gpu_rows: &rows,
            cpu_rows: &[],
            coverage_events: &[],
            meta: None,
            run_summary: None,
        });
        let teardown_no_cov = no_cov_report
            .phases
            .iter()
            .find(|p| p.name == "teardown")
            .unwrap();
        assert!(teardown_no_cov.unobserved);
        assert_eq!(teardown_no_cov.gpu_util_pct, None);
    }

    #[test]
    fn reconstruct_phase_strip_preseeds_upcoming_event_phases_filters_attempts_and_matches_live() {
        let mk_ev = |seq: u64,
                     ts_unix: u64,
                     attempt: u32,
                     kind: &str,
                     phase: &str,
                     track: Option<&str>,
                     warn_after: Option<u64>| JobEvent {
            seq,
            ts_unix,
            attempt,
            kind: kind.to_string(),
            service: None,
            log_offset: None,
            exit_code: None,
            signal: None,
            stop_reason: None,
            job_status: None,
            node: None,
            phase: Some(phase.to_string()),
            track: track.map(str::to_string),
            phase_iteration: None,
            not_before_unix: None,
            trigger_type: None,
            elapsed_seconds: None,
            warn_after_seconds: warn_after,
            min_seconds: None,
            request_id: None,
            restart_count: None,
            failure_restart_count: None,
            backoff_seconds: None,
            backoff_until_unix: None,
            is_resume: None,
        };

        let events = vec![
            // Prior attempt 0 phase should be excluded when filtering to attempt 1.
            mk_ev(1, 900, 0, "phase.entered", "stale_attempt", None, None),
            mk_ev(2, 1000, 1, "phase.entered", "load", None, Some(15)),
            mk_ev(3, 1020, 1, "phase.entered", "train", None, Some(60)),
            mk_ev(4, 1025, 1, "phase.entered", "ckpt", Some("io"), None),
            mk_ev(5, 1040, 1, "phase.exited", "ckpt", Some("io"), None),
            mk_ev(6, 1050, 1, "phase.exited", "train", None, None),
        ];

        // At cursor 1010 (attempt 1): `load` is Active, upcoming `train` is Pending,
        // and attempt 0's `stale_attempt` is absent.
        let early = reconstruct_phase_strip(&[], &events, Some(1), 1010, false)
            .expect("strip at cursor 1010");
        assert!(
            early.main_phases.iter().all(|p| p.name != "stale_attempt"),
            "attempt filter must exclude earlier attempt phases"
        );
        assert_eq!(early.main_phases.len(), 2);
        assert_eq!(early.main_phases[0].name, "load");
        assert_eq!(early.main_phases[0].state, LivePhaseStripItemState::Active);
        assert_eq!(early.main_phases[0].elapsed_seconds, Some(10));
        assert_eq!(early.main_phases[1].name, "train");
        assert_eq!(early.main_phases[1].state, LivePhaseStripItemState::Pending);
        assert_eq!(early.main_phases[1].elapsed_seconds, None);
        assert!(early.active_overlays.is_empty());

        // At cursor 1030: `load` completed with overrun (20s >= 15s), `train` is Active,
        // and non-main overlay `ckpt` is active on track `io`.
        let mid = reconstruct_phase_strip(&[], &events, Some(1), 1030, false)
            .expect("strip at cursor 1030");
        assert_eq!(
            mid.main_phases[0].state,
            LivePhaseStripItemState::CompletedOverrun
        );
        assert_eq!(mid.main_phases[0].elapsed_seconds, Some(20));
        assert_eq!(mid.main_phases[1].state, LivePhaseStripItemState::Active);
        assert_eq!(mid.main_phases[1].elapsed_seconds, Some(10));
        assert_eq!(mid.active_overlays.len(), 1);
        assert_eq!(mid.active_overlays[0].track, "io");
        assert_eq!(mid.active_overlays[0].name, "ckpt");
        assert_eq!(mid.active_overlays[0].elapsed_seconds, 5);

        // At terminal end (1050), replay strip matches live timeline reconstruction identically.
        let att1_events: Vec<JobEvent> = events
            .iter()
            .filter(|ev| ev.attempt == 1)
            .cloned()
            .collect();
        let terminal_replay = reconstruct_phase_strip(&[], &events, Some(1), 1050, true)
            .expect("terminal replay strip");
        let timeline = reconstruct_declared_timeline(&[], &att1_events, 1050, true);
        let (live_strip, _) = live_phase_strip_and_signals_from_timeline(&timeline, 1050);
        assert_eq!(terminal_replay, live_strip);
    }
}
