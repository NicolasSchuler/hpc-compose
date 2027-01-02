//! Advisory idle-resource watchdog snapshot evaluation over sustained GPU and
//! CPU telemetry.

mod classify;
mod history;
mod terminal;
#[cfg(test)]
mod tests;

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::spec::{
    EffectiveComposeConfig, EffectiveWatchdogConfig, EffectiveWatchdogResourceConfig,
    WatchdogAction, WatchdogResourceConfig,
};

use super::events::JobEvent;
use super::model::SubmissionRecord;
use super::observation::JobObservation;
use super::phases::{
    PhaseWatchdogContext, build_phase_watchdog_context_bounded,
    build_phase_watchdog_context_from_events,
};
use super::record::load_recorded_spec;
use super::runtime_state::ServiceRuntimeStateFile;
use super::sampler_protocol::RecordedTelemetry;
use super::scheduler::{QueueDiagnostics, SchedulerStatus, parse_scheduler_timestamp};
use super::telemetry::{CollectorCoverageSummary, expected_nodes_for_record_with_mode};

use classify::classify_watchdog_for_record_with_end;

/// Status of the advisory idle-resource watchdog.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WatchdogStatus {
    /// Observed resource utilization is active or no warning occurred.
    Ok,
    /// Sustained low utilization crossed the configured watchdog threshold.
    Warning,
    /// Job is not yet running, still within its grace period, or collecting history.
    Pending,
    /// Telemetry is missing or incomplete for an allocation-wide conclusion.
    Unavailable,
}

impl WatchdogStatus {
    /// Returns the stable lowercase status label used in human-readable output.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Warning => "warning",
            Self::Pending => "pending",
            Self::Unavailable => "unavailable",
        }
    }
}

/// Resource classified by the idle-resource watchdog.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WatchdogResource {
    /// Accelerator (GPU) compute and VRAM residency telemetry.
    Gpu,
    /// Host or Slurm-step CPU compute and RSS residency telemetry.
    Cpu,
}

impl WatchdogResource {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Gpu => "gpu",
            Self::Cpu => "cpu",
        }
    }
}

/// Resource state inferred from sustained sampler history.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WatchdogClassification {
    /// Peak compute utilization reached or exceeded the active threshold.
    Active,
    /// Sustained low GPU compute with low or unavailable VRAM residency.
    Idle,
    /// Sustained low GPU compute while significant VRAM remains allocated.
    ResidentIdle,
    /// Sustained low CPU compute with low or unavailable RSS residency.
    WrapperStuck,
    /// Sustained low CPU compute while significant RSS remains resident.
    IoWaitLike,
    /// Collected telemetry window is shorter than the configured threshold or stale.
    InsufficientWindow,
    /// No sampler rows have been recorded for this resource yet.
    NoSamples,
    /// Telemetry lacks a usable or allocation-wide compute utilization signal.
    MissingComputeSignal,
}

impl WatchdogClassification {
    /// Returns the stable lowercase classification label used in human-readable output.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Idle => "idle",
            Self::ResidentIdle => "resident_idle",
            Self::WrapperStuck => "wrapper_stuck",
            Self::IoWaitLike => "io_wait_like",
            Self::InsufficientWindow => "insufficient_window",
            Self::NoSamples => "no_samples",
            Self::MissingComputeSignal => "missing_compute_signal",
        }
    }
}

/// One watchdog observation over a sustained history window.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct WatchdogObservation {
    /// Resource evaluated by this observation (`gpu` or `cpu`).
    pub resource: WatchdogResource,
    /// Resulting watchdog status for this resource.
    pub status: WatchdogStatus,
    /// Inferred utilization/residency classification over the window.
    pub classification: WatchdogClassification,
    /// Configured sliding window duration in seconds.
    pub window_seconds: u64,
    /// Total duration covered by selected samples in seconds.
    pub observed_seconds: u64,
    /// Number of timestamped samples evaluated in the window.
    pub sample_count: usize,
    /// Time-weighted mean compute utilization percentage across the window.
    pub mean_compute_pct: Option<f64>,
    /// Maximum compute utilization percentage observed in the window.
    pub max_compute_pct: Option<f64>,
    /// Time-weighted mean memory residency percentage across the window.
    pub memory_resident_pct: Option<f64>,
    /// Source identifier for the memory residency metric, if available.
    pub memory_signal: Option<String>,
    /// Human-readable summary explaining this observation.
    pub message: String,
}

/// Advisory watchdog snapshot included in status/stats outputs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, schemars::JsonSchema)]
pub struct WatchdogSnapshot {
    /// Whether the watchdog is enabled for this run.
    pub enabled: bool,
    /// Configured advisory action (`warn`, etc.).
    pub action: WatchdogAction,
    /// Overall status aggregated across resource observations.
    pub status: WatchdogStatus,
    /// Human-readable summary of the overall watchdog verdict.
    pub message: String,
    /// Configured startup grace period in seconds before idle warnings fire.
    pub grace_period_seconds: u64,
    /// Per-resource observations evaluated in this snapshot.
    pub observations: Vec<WatchdogObservation>,
    /// Collector coverage summaries backing the evaluation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub telemetry_coverage: Vec<CollectorCoverageSummary>,
    /// Confidence notes explaining degraded or partial telemetry coverage.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub confidence_notes: Vec<String>,
}

impl WatchdogSnapshot {
    /// Returns the first warning message, if the watchdog is warning.
    #[must_use]
    pub fn warning_message(&self) -> Option<&str> {
        (self.status == WatchdogStatus::Warning).then_some(self.message.as_str())
    }
}

#[derive(Debug, Default)]
pub(crate) struct WatchdogBuildOutcome {
    pub(crate) snapshot: Option<WatchdogSnapshot>,
    pub(crate) notes: Vec<String>,
}

/// Resolves the canonical job start timestamp for watchdog grace-period gating
/// so `status` and `stats` agree and never count `PENDING` queue time against
/// the running job's grace period.
///
/// Returns `None` when neither `state.json` nor scheduler queue diagnostics
/// report a start time yet (never falling back to `record.submitted_at`, which
/// includes arbitrary queue wait).
pub(super) fn resolve_watchdog_started_at(
    _record: &SubmissionRecord,
    queue_diagnostics: Option<&QueueDiagnostics>,
    runtime_state: Option<&ServiceRuntimeStateFile>,
) -> Option<u64> {
    runtime_state
        .and_then(|state| state.job_started_at)
        .or_else(|| {
            queue_diagnostics
                .and_then(|queue| queue.start_time.as_deref())
                .and_then(parse_scheduler_timestamp)
        })
        .or_else(|| {
            runtime_state.and_then(|state| {
                state
                    .services
                    .iter()
                    .filter_map(|service| service.started_at)
                    .min()
            })
        })
}

/// Builds an advisory idle-resource watchdog snapshot for a tracked job,
/// bounded by an optional canonical archive root and honoring `archive_mode`
/// (skipping external `ComposeSpec::load(spec_path)`).
pub(crate) fn build_watchdog_snapshot_bounded(
    spec_path: &Path,
    record: &SubmissionRecord,
    scheduler: &SchedulerStatus,
    started_at: Option<u64>,
    now: u64,
    archive_boundary: Option<&Path>,
    archive_mode: bool,
) -> WatchdogBuildOutcome {
    build_watchdog(
        spec_path,
        record,
        scheduler,
        started_at,
        WatchdogInputs {
            now,
            finished_at: None,
            archive_boundary,
            archive_mode,
            events: None,
            history: HistorySource::Files,
        },
    )
}

#[derive(Clone, Copy)]
pub(super) enum HistorySource<'a> {
    Files,
    Recorded(&'a RecordedTelemetry),
    Fleet(&'a RecordedTelemetry),
}

struct WatchdogInputs<'a> {
    now: u64,
    finished_at: Option<u64>,
    archive_boundary: Option<&'a Path>,
    archive_mode: bool,
    events: Option<&'a [JobEvent]>,
    history: HistorySource<'a>,
}

pub(super) fn build_observed_watchdog(
    spec_path: &Path,
    record: &SubmissionRecord,
    scheduler: &SchedulerStatus,
    started_at: Option<u64>,
    observation: &JobObservation,
    history: HistorySource<'_>,
) -> WatchdogBuildOutcome {
    let finished_at = observation.runtime_state().and_then(|state| {
        state.job_finished_at.or_else(|| {
            (!state.services.is_empty()
                && state.services.iter().all(|svc| svc.finished_at.is_some()))
            .then(|| {
                state
                    .services
                    .iter()
                    .filter_map(|svc| svc.finished_at)
                    .max()
            })
            .flatten()
        })
    });
    build_watchdog(
        spec_path,
        record,
        scheduler,
        started_at,
        WatchdogInputs {
            now: observation.observed_at,
            finished_at,
            archive_boundary: observation.boundary.as_deref(),
            archive_mode: observation.archive_mode,
            events: Some(observation.event_rows()),
            history,
        },
    )
}

/// Request enough history for either active policy while staying within
/// the fleet reader's hard per-file cap.
pub(super) fn polling_window_seconds(
    record: &SubmissionRecord,
    observation: &JobObservation,
) -> u64 {
    let path = &record.compose_file;
    let Some(config) =
        watchdog_config_for_record(path, record, false, &mut Vec::new()).filter(|c| c.enabled)
    else {
        return 0;
    };
    let phases = build_phase_watchdog_context_from_events(
        path,
        record,
        observation.observed_at,
        false,
        observation.event_rows(),
    );
    let active = phases.active_watchdog_override.as_ref();
    let gpu = merge_phase_watchdog_override(&config.gpu, active.and_then(|o| o.gpu.as_ref()));
    let cpu = merge_phase_watchdog_override(&config.cpu, active.and_then(|o| o.cpu.as_ref()));
    gpu.window.max(cpu.window)
}

fn build_watchdog(
    spec_path: &Path,
    record: &SubmissionRecord,
    scheduler: &SchedulerStatus,
    started_at: Option<u64>,
    input: WatchdogInputs<'_>,
) -> WatchdogBuildOutcome {
    let WatchdogInputs {
        now,
        finished_at,
        archive_boundary,
        archive_mode,
        events,
        history,
    } = input;
    let mut notes = Vec::new();
    let Some(config) = watchdog_config_for_record(spec_path, record, archive_mode, &mut notes)
    else {
        return WatchdogBuildOutcome {
            snapshot: None,
            notes,
        };
    };
    if !config.enabled {
        return WatchdogBuildOutcome {
            snapshot: None,
            notes,
        };
    }

    let expected_nodes = expected_nodes_for_record_with_mode(spec_path, record, archive_mode);
    let phase_ctx = match events {
        Some(events) => {
            build_phase_watchdog_context_from_events(spec_path, record, now, archive_mode, events)
        }
        None => build_phase_watchdog_context_bounded(
            spec_path,
            record,
            now,
            archive_boundary,
            archive_mode,
        ),
    };
    let snapshot = classify_watchdog_for_record_with_end(
        &WatchdogEvalContext {
            record,
            started_at,
            finished_at,
            config,
            expected_nodes,
            phase_ctx: &phase_ctx,
            archive_boundary,
            source: history,
        },
        scheduler,
        now,
    );
    WatchdogBuildOutcome {
        snapshot: Some(snapshot),
        notes,
    }
}

fn watchdog_config_for_record(
    spec_path: &Path,
    record: &SubmissionRecord,
    archive_mode: bool,
    notes: &mut Vec<String>,
) -> Option<EffectiveWatchdogConfig> {
    if let Some(snapshot_yaml) = record.config_snapshot_yaml.as_deref() {
        match EffectiveComposeConfig::snapshot_watchdog_config(snapshot_yaml) {
            Ok(config) => return config,
            Err(err) => {
                if archive_mode {
                    notes.push(format!("watchdog config snapshot unavailable: {err}"));
                    return None;
                }
                notes.push(format!(
                    "watchdog config snapshot unavailable; falling back to current spec: {err}"
                ));
            }
        }
    }
    if archive_mode {
        return None;
    }

    match load_recorded_spec(spec_path, record) {
        Ok(spec) => spec.slurm.effective_watchdog_config(),
        Err(err) => {
            notes.push(format!("watchdog config unavailable: {err}"));
            None
        }
    }
}

pub(super) struct WatchdogEvalContext<'a> {
    pub(super) record: &'a SubmissionRecord,
    pub(super) started_at: Option<u64>,
    pub(super) finished_at: Option<u64>,
    pub(super) config: EffectiveWatchdogConfig,
    pub(super) expected_nodes: u32,
    pub(super) phase_ctx: &'a PhaseWatchdogContext,
    pub(super) archive_boundary: Option<&'a Path>,
    pub(super) source: HistorySource<'a>,
}

pub(super) fn merge_phase_watchdog_override(
    base: &EffectiveWatchdogResourceConfig,
    override_cfg: Option<&WatchdogResourceConfig>,
) -> EffectiveWatchdogResourceConfig {
    let Some(ov) = override_cfg else {
        return base.clone();
    };
    EffectiveWatchdogResourceConfig {
        window: ov
            .window
            .map(crate::spec::SpecDuration::as_seconds)
            .unwrap_or(base.window),
        compute_below_pct: ov.compute_below_pct.unwrap_or(base.compute_below_pct),
        memory_resident_above_pct: ov
            .memory_resident_above_pct
            .unwrap_or(base.memory_resident_above_pct),
    }
}
