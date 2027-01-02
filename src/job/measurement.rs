//! One attempt's persisted observations and their projections for stats,
//! comparison and reporting. Full-history reads never run on the fleet poll path.

use std::path::{Path, PathBuf};

use crate::time_util::parse_rfc3339_utc_unix;

use super::model::SubmissionRecord;
use super::observation::JobObservation;
use super::phases::{PhaseObservationInput, PhaseTelemetryReport, phase_report_from_observations};
use super::sampler_protocol::RecordedTelemetry;
use super::telemetry::{
    HostFacts, expected_nodes_for_record_with_mode, load_host_facts_bounded,
    metrics_dir_for_record_bounded,
};
use super::telemetry_summary::{RunTelemetrySummary, TelemetryView, summarize_observations};

/// Summarize the persisted observations for a tracked job without scheduler
/// contact. An open run ends at the newest recorded observation.
#[must_use]
pub fn summarize_run_telemetry(record: &SubmissionRecord) -> Option<RunTelemetrySummary> {
    MeasuredRun::load(record, true, None, false, None).summary
}

/// All full-history consumers of a single run share these rows, this
/// observation time and this archive boundary.
pub(crate) struct MeasuredRun {
    pub(crate) observation: JobObservation,
    pub(crate) samples: RecordedTelemetry,
    pub(crate) expected_nodes: u32,
    pub(crate) execution_span: Option<(u64, u64)>,
    pub(crate) window: Option<(u64, u64)>,
    pub(super) metrics_dir: PathBuf,
    pub(super) host_facts: Option<HostFacts>,
    pub(super) summary: Option<RunTelemetrySummary>,
    pub(super) phases: Option<PhaseTelemetryReport>,
}

impl MeasuredRun {
    pub(crate) fn load(
        record: &SubmissionRecord,
        offline: bool,
        boundary: Option<&Path>,
        by_phase: bool,
        window: Option<(u64, u64)>,
    ) -> Self {
        // A finished local watch skips the scheduler but can still resolve
        // the tracked spec. An archive must rely only on recorded evidence.
        Self::load_with_archive_mode(
            record,
            offline,
            boundary.is_some(),
            boundary,
            by_phase,
            window,
        )
    }

    pub(super) fn load_with_archive_mode(
        record: &SubmissionRecord,
        offline: bool,
        archive_mode: bool,
        boundary: Option<&Path>,
        by_phase: bool,
        window: Option<(u64, u64)>,
    ) -> Self {
        let boundary = boundary.map(|p| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_owned()));
        let metrics_dir = metrics_dir_for_record_bounded(record, boundary.as_deref());
        let samples = RecordedTelemetry::load(&metrics_dir, boundary.as_deref());
        let observation = JobObservation::for_measurement(
            record,
            offline,
            archive_mode,
            boundary.as_deref(),
            samples.latest_timestamp(),
        );
        let archive_mode = observation.archive_mode;
        let expected_nodes =
            expected_nodes_for_record_with_mode(&record.compose_file, record, archive_mode);
        let expected_nodes = samples
            .meta
            .iter()
            .flat_map(|meta| &meta.collectors)
            .filter_map(|collector| {
                collector
                    .coverage
                    .as_ref()
                    .map(|coverage| coverage.expected_nodes)
            })
            .chain(
                samples
                    .coverage_events
                    .iter()
                    .map(|event| event.expected_nodes),
            )
            .fold(expected_nodes, u32::max);
        let host_facts = load_host_facts_bounded(record, observation.boundary.as_deref());
        let runtime = observation.runtime_state();
        let events = observation.event_rows();
        let finished = events
            .iter()
            .filter(|event| event.kind == "job.finished")
            .map(|event| event.ts_unix)
            .max();
        // A replay of an open job ends at the newest recorded fact. Preserve
        // the distinction between that cutoff and an actual completion.
        let observed_until = observation.offline.then_some(observation.observed_at);
        let view = TelemetryView::new(&samples, window);
        let rollup = summarize_observations(
            record,
            runtime,
            host_facts.as_ref(),
            (None, finished),
            observation.boundary.as_deref(),
            &view,
            observed_until,
        );
        let phases = if by_phase {
            phase_report_from_observations(&PhaseObservationInput {
                record,
                runtime_state: runtime,
                host_facts: host_facts.as_ref(),
                scheduler_bounds: (None, finished),
                run_summary: rollup.summary.as_ref(),
                archive_mode,
                view: &view,
                events,
                observed_until,
            })
        } else {
            None
        };
        Self {
            observation,
            samples,
            metrics_dir,
            expected_nodes,
            host_facts,
            summary: rollup.summary,
            phases,
            execution_span: rollup.execution_span,
            window,
        }
    }

    pub(crate) fn observed_at(&self) -> u64 {
        self.observation.observed_at
    }
}

impl RecordedTelemetry {
    /// A chart displays observations inside the selected window only. Keep
    /// the originals for integration across its edges. No copy for whole runs.
    pub(crate) fn into_display_and_full(self, window: Option<(u64, u64)>) -> (Self, Option<Self>) {
        let Some((start, end)) = window else {
            return (self, None);
        };
        let inside = |ts| (start..=end).contains(&ts);
        let display = Self {
            gpu_rows: self
                .gpu_rows
                .iter()
                .filter(|row| parse_rfc3339_utc_unix(&row.sampled_at).is_some_and(inside))
                .cloned()
                .collect(),
            cpu_rows: self
                .cpu_rows
                .iter()
                .filter(|row| {
                    row.sampled_at
                        .as_deref()
                        .and_then(parse_rfc3339_utc_unix)
                        .is_some_and(inside)
                })
                .cloned()
                .collect(),
            coverage_events: self
                .coverage_events
                .iter()
                .filter(|e| inside(e.ts))
                .cloned()
                .collect(),
            ..Self::default()
        };
        (display, Some(self))
    }
}
