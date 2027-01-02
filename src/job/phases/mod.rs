//! Deterministic semantic phase resolution and boundary-clipped telemetry
//! attribution.
//!
//! Shared lower rollup layer consumed by `job::stats` (`stats --by-phase`),
//! `job::diff` (`diff --jobs --by-phase`), `job::watchdog`, and `job::status`
//! (`watch` phase strip). Depends strictly on lower `job` modules so top-level
//! consumers remain independent in the acyclic module DAG.

mod integrate;
mod intervals;
mod live;
#[cfg(test)]
mod tests;
mod timeline;

use std::path::Path;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::spec::{EffectiveComposeConfig, PhaseIdleResource, PhaseSpec, PhaseWatchdogOverride};

use super::events::JobEvent;
#[cfg(test)]
use super::events::{JobEventsQuery, load_job_events_bounded};
use super::model::SubmissionRecord;
use super::record::load_recorded_spec;
use super::runtime_state::ServiceRuntimeStateFile;
use super::sampler_protocol::RecordedTelemetry;
use super::telemetry::HostFacts;
#[cfg(test)]
use super::telemetry::{load_host_facts_bounded, metrics_dir_for_record_bounded};
use super::telemetry_summary::{RunTelemetrySummary, TelemetryView, UtilizationSummary};

use integrate::integrate_phase_telemetry_in_window;
use intervals::{clip_intervals_to_window, merge_intervals};
use timeline::{
    PhaseCandidate, build_canonical_candidates, reconstruct_declared_timeline, resolve_job_bounds,
};

pub(crate) use live::reconstruct_phase_strip;
pub(super) use live::{
    build_live_phase_strip_from_events, build_phase_watchdog_context_bounded,
    build_phase_watchdog_context_from_events,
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
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct PhaseTelemetryRow {
    /// Phase name (declared name, canonical lifecycle name, or `(unattributed)`).
    pub name: String,
    /// Phase track name (`"main"` for the primary disjoint timeline or an overlay track).
    pub track: String,
    /// Phase classification (`"declared"`, `"builtin"`, `"builtin_queue"`, or `"unattributed"`).
    pub kind: String,
    /// Number of observed iterations of this phase.
    pub iteration_count: u32,
    /// Expected number of iterations configured in `slurm.phases`, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_count: Option<u32>,
    /// Earliest Unix timestamp (seconds) where this phase started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_unix: Option<u64>,
    /// Latest Unix timestamp (seconds) where this phase ended (or observation end while active).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_unix: Option<u64>,
    /// Earliest lower-bound Unix timestamp before which a polled phase transition could not occur.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_before_unix: Option<u64>,
    /// Maximum boundary detection uncertainty in seconds for polled triggers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundary_uncertainty_seconds: Option<u64>,
    /// Estimated GPU energy uncertainty in Watt-hours attributable to boundary detection lag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundary_energy_uncertainty_wh: Option<f64>,
    /// Whether this phase is currently active at the observation cutoff.
    pub active: bool,
    /// Whether any iteration of this phase exceeded its `warn_after` threshold.
    pub overrun: bool,
    /// Whether any iteration exited before its `min_seconds` floor.
    pub too_short: bool,
    /// Expected target duration in seconds from `slurm.phases`, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_seconds: Option<u64>,
    /// Warning duration threshold in seconds from `slurm.phases`, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warn_after_seconds: Option<u64>,
    /// Minimum expected duration in seconds from `slurm.phases`, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_seconds: Option<u64>,
    /// Resources explicitly declared as expected-idle during this phase.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expect_idle: Vec<PhaseIdleResource>,
    /// Total duration of this phase across all merged intervals, in seconds.
    pub duration_seconds: f64,
    /// Seconds within this phase covered by sampler telemetry.
    pub observed_seconds: f64,
    /// Seconds within this phase lacking sampler coverage.
    pub uncovered_seconds: f64,
    /// Fraction of phase duration covered by telemetry (`observed / (observed + uncovered)`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage_ratio: Option<f64>,
    /// Whether any portion of this phase had missing or partial telemetry coverage.
    pub degraded_coverage: bool,
    /// Whether this phase had no usable telemetry coverage.
    pub unobserved: bool,
    /// Whether the phase duration was shorter than one sampler interval (energy withheld).
    pub sub_interval: bool,
    /// Boundary-clipped CPU utilization summary across the phase.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_util_pct: Option<UtilizationSummary>,
    /// Boundary-clipped GPU utilization summary across the phase.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_util_pct: Option<UtilizationSummary>,
    /// Peak observed GPU memory usage (MiB) within the phase intervals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_gpu_memory_mib: Option<u64>,
    /// Total idle GPU-seconds observed during this phase.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_seconds: Option<f64>,
    /// Idle GPU-seconds occurring inside declared `expect_idle: [gpu]` intervals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declared_idle_gpu_seconds: Option<f64>,
    /// Idle GPU-seconds occurring outside declared `expect_idle: [gpu]` intervals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undeclared_idle_gpu_seconds: Option<f64>,
    /// Boundary-clipped physical GPU energy in Joules (withheld for sub-interval phases).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_joules: Option<f64>,
    /// Boundary-clipped physical GPU energy in Watt-hours (withheld for sub-interval phases).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_wh: Option<f64>,
    /// Mean physical GPU power draw in Watts over covered phase intervals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_power_mean_w: Option<f64>,
}

/// Conservation check proving that disjoint `"main"`-track phases +
/// `(unattributed)` + withheld sub-interval energy + explicit partial-coverage
/// residual sum to whole-run totals within documented rounding tolerance.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct PhaseConservationSummary {
    /// Whole-run wall-clock duration in seconds, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_seconds_total: Option<u64>,
    /// Sum of durations across non-queue `"main"`-track phases, in seconds.
    pub main_track_duration_seconds: f64,
    /// Duration of the in-allocation `(unattributed)` complement, in seconds.
    pub unattributed_duration_seconds: f64,
    /// Whole-run idle GPU-seconds total used as the conservation reference.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_seconds_total: Option<f64>,
    /// Sum of idle GPU-seconds attributed to `"main"`-track phases.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_track_idle_gpu_seconds: Option<f64>,
    /// Total idle GPU-seconds falling inside declared `expect_idle` intervals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declared_idle_gpu_seconds_total: Option<f64>,
    /// Total idle GPU-seconds falling outside declared `expect_idle` intervals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undeclared_idle_gpu_seconds_total: Option<f64>,
    /// Idle GPU-seconds attributed to the `(unattributed)` complement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unattributed_idle_gpu_seconds: Option<f64>,
    /// Difference between whole-run idle GPU-seconds and the attributed sum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_gpu_residual_seconds: Option<f64>,
    /// Whole-run physical GPU energy total in Watt-hours.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_energy_wh_total: Option<f64>,
    /// Sum of physical GPU energy attributed to `"main"`-track phases, in Watt-hours.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_track_gpu_energy_wh: Option<f64>,
    /// Physical GPU energy attributed to `(unattributed)`, in Watt-hours.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unattributed_gpu_energy_wh: Option<f64>,
    /// Physical GPU energy withheld from sub-interval phases, in Watt-hours.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub withheld_sub_interval_gpu_energy_wh: Option<f64>,
    /// Residual between whole-run GPU energy and the sum of phase components, in Watt-hours.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_coverage_residual_gpu_energy_wh: Option<f64>,
    /// Whether duration, idle GPU-seconds, and GPU energy all conserve within tolerance.
    pub conserved_within_tolerance: bool,
}

/// Complete phase-attributed telemetry report returned by `stats --by-phase`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct PhaseTelemetryReport {
    /// Whether phase boundaries came from declared phases or the canonical lifecycle split.
    pub source: PhaseSourceKind,
    /// Sampler cadence in seconds used for sub-interval and coverage evaluation.
    pub sampler_interval_seconds: u64,
    /// Ordered per-phase telemetry rows, including `(unattributed)` when non-empty.
    pub phases: Vec<PhaseTelemetryRow>,
    /// Conservation summary reconciling phase totals against whole-run totals.
    pub conservation: PhaseConservationSummary,
}

/// Visual state of one main-track phase item in the live `watch` phase strip.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LivePhaseStripItemState {
    /// The phase has not been entered yet.
    Pending,
    /// The phase is currently active and within its budget.
    Active,
    /// The phase finished without exceeding its `warn_after` budget.
    Completed,
    /// The phase is currently active and has exceeded its `warn_after` budget.
    Overrun,
    /// The phase finished, but at some point ran past its `warn_after` budget.
    CompletedOverrun,
}

/// One main-track phase chip rendered in `watch` TUI and `status --format json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct LivePhaseStripItem {
    /// Phase name displayed in the strip chip.
    pub name: String,
    /// Current lifecycle/budget state of the phase chip.
    pub state: LivePhaseStripItemState,
    /// Current or completed iteration count for this phase.
    pub iteration: u32,
    /// Expected number of iterations configured in `slurm.phases`, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_count: Option<u32>,
    /// Active iteration elapsed seconds, or cumulative completed seconds once exited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_seconds: Option<u64>,
    /// Expected target duration in seconds from `slurm.phases`, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_seconds: Option<u64>,
    /// Warning duration threshold in seconds from `slurm.phases`, if configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warn_after_seconds: Option<u64>,
}

/// One active secondary-track overlay chip rendered beside the main phase strip.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct LivePhaseOverlayItem {
    /// Secondary track name (`"checkpoint"`, `"io"`, etc.).
    pub track: String,
    /// Active overlay phase name.
    pub name: String,
    /// Seconds elapsed since the active overlay iteration started.
    pub elapsed_seconds: u64,
    /// Whether the active overlay iteration has exceeded its `warn_after` threshold.
    pub overrun: bool,
}

/// Lightweight live phase progress summary attached to `StatusSnapshot`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct LivePhaseStrip {
    /// Ordered main-track phase chips.
    pub main_phases: Vec<LivePhaseStripItem>,
    /// Currently active overlay chips from secondary tracks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_overlays: Vec<LivePhaseOverlayItem>,
}

/// Read-only phase attention signals fed into `AttentionInput`.
#[derive(Debug, Clone, Default)]
pub(in crate::job) struct PhaseAttentionSignals {
    /// `(phase_name, track, elapsed_seconds, warn_after_seconds)` for currently active overruns.
    pub(in crate::job) active_overruns: Vec<(String, String, u64, Option<u64>)>,
    /// `(phase_name, elapsed_seconds, min_seconds)` for phases that exited below `min_seconds`.
    pub(in crate::job) too_short_phases: Vec<(String, u64, u64)>,
}

/// One chronological interval on the main phase track together with its
/// optional per-phase watchdog threshold override.
#[derive(Debug, Clone)]
pub(in crate::job) struct MainPhaseWatchdogInterval {
    pub(in crate::job) start: u64,
    pub(in crate::job) end: u64,
    pub(in crate::job) open: bool,
    pub(in crate::job) watchdog: Option<PhaseWatchdogOverride>,
}

/// Phase-aware context consumed by `src/job/watchdog.rs` to clip windows and
/// suppress warnings during declared `expect_idle` intervals.
#[derive(Debug, Clone, Default)]
pub(in crate::job) struct PhaseWatchdogContext {
    pub(in crate::job) expect_idle_gpu_intervals: Vec<(u64, u64)>,
    pub(in crate::job) expect_idle_cpu_intervals: Vec<(u64, u64)>,
    pub(in crate::job) active_expect_idle_gpu_phase: Option<String>,
    pub(in crate::job) active_expect_idle_cpu_phase: Option<String>,
    pub(in crate::job) active_main_phase_entered_at: Option<u64>,
    pub(in crate::job) active_watchdog_override: Option<PhaseWatchdogOverride>,
    pub(in crate::job) main_phase_intervals: Vec<MainPhaseWatchdogInterval>,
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
pub(in crate::job) struct PhaseObservationInput<'a> {
    pub(in crate::job) record: &'a SubmissionRecord,
    pub(in crate::job) runtime_state: Option<&'a ServiceRuntimeStateFile>,
    pub(in crate::job) host_facts: Option<&'a HostFacts>,
    pub(in crate::job) scheduler_bounds: (Option<u64>, Option<u64>),
    pub(in crate::job) run_summary: Option<&'a RunTelemetrySummary>,
    pub(in crate::job) archive_mode: bool,
    pub(in crate::job) view: &'a TelemetryView<'a>,
    pub(in crate::job) events: &'a [JobEvent],
    pub(in crate::job) observed_until: Option<u64>,
}

pub(in crate::job) fn phase_report_from_observations(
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
