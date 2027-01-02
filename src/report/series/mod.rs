//! Report layout for the offline HTML report and the shared Rust SVG writer:
//! phase bands, service lanes, log excerpts, percentiles, the device heatmap,
//! the files inventory, the verdict sentence, digests, and annotations, all
//! laid out over the run telemetry derived by `insight::run_telemetry`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::{Serialize, Serializer};
use sha2::{Digest, Sha256};

pub(crate) use crate::domain::format_energy_wh;
use crate::insight::files::{
    JobFilesInventory, LogSeverity, build_job_files_inventory_with_digests, log_severity,
    strip_ansi_sequences,
};
use crate::insight::patterns::{
    DeviceActiveMean, IMBALANCE_LAG_PP, PatternFinding, device_on_node, format_run_offset,
};
pub(crate) use crate::insight::run_telemetry::TotalsEvidence;
use crate::insight::run_telemetry::{
    AlignedTick, CoverageWindow, DeviceSeries, LoadedRunTelemetry, MetricPercentiles, MigBoard,
    PhaseInterval, RequestedVsUsedOptions, RunHealth, RunHealthInput, SamplingAdequacy,
    SamplingAdequacyTier, SamplingSummary, TickBucket, assess_sampling_adequacy,
    best_observed_fraction, coverage_at, derive_requested_vs_used, derive_run_health,
    percentile_linear, round2, run_telemetry_from_measurement, window_is_partial,
};
use crate::insight::service_graph::{ServiceGraph, build_service_graph_bounded};
use crate::job::{
    AllocationEvidence, AnnotationVerification, AppMetricSeries, CoverageEvent,
    DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT, GpuDeviceSampleRow, JobAnnotationRecord, JobEvent,
    MeasuredRun, PhaseSourceKind, RecordedTelemetry, RunTelemetrySummary, ServiceRuntimeStateFile,
    StatsSnapshot, StopReason, SubmissionRecord, allocation_totals_evidence,
    format_uptime_pct_floor, is_mig_slice_row, load_annotations_jsonl, load_app_metrics_for_record,
    load_submission_record_from_archive_root, log_dir_for_record, metrics_dir_for_record,
    metrics_dir_for_record_bounded, runtime_job_root_for_record, sha256_file,
    verify_annotation_numbers_by_reference,
};
use crate::output::contract::{SamplingAdequacyOutput, StatsOutput};
use crate::shell_quote::quote_if_needed_for_display;
use crate::time_util::{parse_rfc3339_utc_unix, utc_date_and_clock};
use crate::tracked_paths;

mod redact;

#[cfg(test)]
use self::redact::scrub_json_value_strings;
use self::redact::{collect_raw_hosts_and_uuids_from_samples, redact_live_single_run_model};

#[cfg(test)]
thread_local! {
    pub(super) static DATASET_TRAVERSALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static RUN_MODELS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// What a report calls the directory its run was read from. Every embedded
/// path under that directory is stated relative to this placeholder, so a
/// report names no path of the machine that rendered it and is the same bytes
/// wherever the archive sits.
pub(crate) const ARCHIVE_ROOT_PLACEHOLDER: &str = "<archive-root>";

/// What the commands of an archive replay call the archive after
/// `--archive-root`. A relative directory is kept as it was typed, so the
/// commands run as copied from the directory the report was rendered in. An
/// absolute directory names a place on the rendering machine and is replaced
/// by the [`ARCHIVE_ROOT_PLACEHOLDER`].
pub(crate) fn replay_archive_label(archive_root: &Path) -> &str {
    match archive_root.to_str() {
        Some(typed) if archive_root.is_relative() && !typed.is_empty() => typed,
        _ => ARCHIVE_ROOT_PLACEHOLDER,
    }
}

/// Archive label of live (non-archive) reports. Live reports are always
/// rendered from an ephemeral redacted export whose location must never be
/// shown, so commands in a live report omit `--archive-root` and every path
/// inside the export is stated relative to this label.
pub(crate) const LIVE_ARCHIVE_LABEL: &str = ARCHIVE_ROOT_PLACEHOLDER;

/// Where a single-run report reads its run from, and so how the commands in
/// the report reach the run again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReportSource<'a> {
    /// The tracked job itself, through a staged export that is thrown away
    /// once the report is written: commands omit `--archive-root`.
    Live,
    /// An archive; commands name it by this label after `--archive-root`.
    Archive(&'a str),
}

impl<'a> ReportSource<'a> {
    /// The source a caller's archive label stands for: [`LIVE_ARCHIVE_LABEL`]
    /// marks a live report, any other label names an archive.
    pub(crate) fn from_archive_label(archive_label: &'a str) -> Self {
        if archive_label == LIVE_ARCHIVE_LABEL {
            Self::Live
        } else {
            Self::Archive(archive_label)
        }
    }

    fn is_live(self) -> bool {
        self == Self::Live
    }

    /// The label the report model carries for this source.
    fn archive_label(self) -> &'a str {
        match self {
            Self::Live => LIVE_ARCHIVE_LABEL,
            Self::Archive(label) => label,
        }
    }
}

/// Upper bound on time buckets per row of the node × GPU heatmap.
const HEATMAP_MAX_BUCKETS: usize = 96;
/// Compose file stems too generic to name a run.
const GENERIC_COMPOSE_STEMS: [&str; 5] = [
    "compose",
    "docker-compose",
    "hpc-compose",
    "compose.override",
    "docker-compose.override",
];
/// Bytes of context read on each side of an event's log offset.
const LOG_EXCERPT_RADIUS_BYTES: usize = 256;
/// How far an excerpt may grow to start and end on a line boundary.
const LOG_EXCERPT_LINE_SEARCH_BYTES: usize = 2048;
/// Longest line an excerpt shows before it is cut with an ellipsis.
const LOG_EXCERPT_MAX_LINE_CHARS: usize = 400;
/// Warning and error lines are looked for in the last 4 MiB of a log: the
/// stretch the files inventory counts them over, so the listed lines are
/// among the counted ones.
const LOG_FINDING_SCAN_TAIL_BYTES: u64 = 4 * 1024 * 1024;
/// Warning and error lines listed per log.
const LOG_FINDING_LINES_PER_LOG: usize = 5;
/// Maximum presentation ticks embedded in an HTML/SVG report model before
/// deterministic pre-bucketing caps the series for compact payloads (`PERF-07`).
const REPORT_MAX_PRESENTATION_TICKS: usize = 2_000;
/// Maximum raw GPU sample rows embedded in `integrator` for browser-side
/// cross-checking. Standard multi-hour runs stay well under this cap; huge
/// multi-day runs omit raw integrator samples so the HTML stays compact and
/// `verifySingleRun` cleanly reports `skipped: true`.
const MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES: usize = 24_000;
/// Maximum raw coverage event rows embedded in `integrator`.
const MAX_EMBEDDED_INTEGRATOR_COVERAGE_EVENTS: usize = 10_000;
/// Maximum live log file size hashed directly during live report dataset
/// fingerprinting so multi-hundred-MB logs are never hashed or staged (`PERF-01`).
const MAX_LIVE_LOG_DIGEST_BYTES: u64 = 16 * 1024 * 1024;

/// Where the start and end a report states for a run come from.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunTimeBasis {
    /// The job's own start and end as its supervisor recorded them: the
    /// stretch the wall time measures.
    Job,
    /// The first and the last recorded fact of the run (samples, events,
    /// service timestamps), because the job's start or end is unknown.
    Samples,
}

/// The stretch of time a report states for a run in its subtitle and in its
/// figure caption, see [`run_time_window`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunTimeWindow {
    pub(crate) start_unix: u64,
    pub(crate) end_unix: u64,
    pub(crate) basis: RunTimeBasis,
}

/// A stretch in which some nodes of the allocation reported, but fewer than
/// in the best-covered stretches of the run. Fleet sums are not drawn inside
/// it, and nothing in it counts as idle.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct PartialTelemetrySpan {
    pub(crate) start_unix: u64,
    pub(crate) end_unix: u64,
    pub(crate) start_rel_s: f64,
    pub(crate) end_rel_s: f64,
    /// Nodes that reported (the fewest over the merged coverage windows).
    pub(crate) observed_nodes: u32,
    /// Nodes the collector expected to report.
    pub(crate) expected_nodes: u32,
}

/// A stretch of the run, in seconds after its first recorded fact.
#[derive(Debug, Clone, Copy, Serialize, PartialEq)]
pub(crate) struct RelativeSpan {
    pub(crate) start_rel_s: f64,
    pub(crate) end_rel_s: f64,
}

/// Where the chart of one collector must read "not observed" or "partial".
/// A chart is hatched by the collector that feeds it: the GPU charts by the
/// primary coverage windows, the CPU chart by these.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub(crate) struct ChartTelemetryGaps {
    /// Merged stretches in which the collector observed nothing.
    pub(crate) outages: Vec<RelativeSpan>,
    /// Merged stretches in which only some nodes reported.
    pub(crate) partial: Vec<PartialTelemetrySpan>,
}

/// One row of `gpu.jsonl` reduced to what the job layer's run integration
/// (`job::telemetry_summary`) reads. Serialized as
/// `[seconds after t0, node, device, utilization %, board power W, kind]`
/// with an optional seventh element, the physical GPU of a MIG slice; node,
/// device and parent are indices into [`IntegratorInput::names`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct IntegratorGpuSample {
    /// Sample time in seconds after `t0_unix`.
    pub(crate) rel_s: i64,
    pub(crate) node: usize,
    /// Job-layer device key: the UUID, else the index, else `0`.
    pub(crate) device: usize,
    /// Utilization as the job layer parses it; `None` when not a number.
    pub(crate) util_pct: Option<f64>,
    /// Board power as the job layer parses it, negative readings included
    /// (the integrator drops them).
    pub(crate) power_w: Option<f64>,
    pub(crate) kind: IntegratorDeviceKind,
    /// Physical GPU a MIG slice names in `parent_uuid`.
    pub(crate) parent: Option<usize>,
}

/// What a GPU sample row describes; decides MIG de-duplication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IntegratorDeviceKind {
    /// A physical GPU keyed by its UUID: its slices may stand in for it.
    PhysicalWithUuid = 0,
    /// A physical GPU the sampler recorded no UUID for.
    PhysicalWithoutUuid = 1,
    /// A MIG slice (`device_kind == "mig"`).
    MigSlice = 2,
}

impl Serialize for IntegratorGpuSample {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let row = (
            self.rel_s,
            self.node,
            self.device,
            self.util_pct,
            self.power_w,
            self.kind as u8,
        );
        match self.parent {
            Some(parent) => {
                (row.0, row.1, row.2, row.3, row.4, row.5, parent).serialize(serializer)
            }
            None => row.serialize(serializer),
        }
    }
}

/// One per-tick coverage event. Serialized as
/// `[seconds after t0, collector, scope, expected nodes, observed nodes,
/// degraded as 0 or 1]`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct IntegratorCoverageEvent {
    pub(crate) rel_s: i64,
    pub(crate) collector: String,
    pub(crate) scope: &'static str,
    pub(crate) expected_nodes: u32,
    pub(crate) observed_nodes: u32,
    pub(crate) degraded: bool,
}

impl Serialize for IntegratorCoverageEvent {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        (
            self.rel_s,
            &self.collector,
            self.scope,
            self.expected_nodes,
            self.observed_nodes,
            u8::from(self.degraded),
        )
            .serialize(serializer)
    }
}

/// Raw inputs of the job layer's run integration, so the page can redo it
/// with the same rules: for the self-check against the embedded run summary
/// and for the statistics of a selected window (`stats --window`).
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub(crate) struct IntegratorInput {
    /// Sampler interval the sampler metadata records; decides where a
    /// stretch between two coverage events is a sampler stall.
    pub(crate) sampler_interval_seconds: Option<u64>,
    /// Node names, device keys and MIG parent UUIDs the samples index into.
    pub(crate) names: Vec<String>,
    /// Every row of `gpu.jsonl` with a readable timestamp, in file order.
    pub(crate) gpu_samples: Vec<IntegratorGpuSample>,
    /// Per-tick coverage events of every collector, in file order.
    pub(crate) coverage_events: Vec<IntegratorCoverageEvent>,
    /// Job execution span `[started, finished]` relative to `t0_unix`, used to
    /// clip windowed wall time the way `stats --window` does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) execution_span_rel_s: Option<[i64; 2]>,
    /// Distinct CPU sample timestamps relative to `t0_unix` when
    /// `coverage.jsonl` is absent (legacy archives).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cpu_sample_rel_s: Option<Vec<i64>>,
    /// Collector coverage fraction (`0.0..=1.0`) from `meta.json` when
    /// `coverage.jsonl` is absent (legacy archives).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) legacy_coverage_fraction: Option<f64>,
}

/// One semantic phase interval for timeline ribbon & SVG rendering.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct ReportPhaseBand {
    pub(crate) name: String,
    pub(crate) track: String,
    pub(crate) start_unix: u64,
    pub(crate) end_unix: u64,
    pub(crate) start_rel_s: f64,
    pub(crate) end_rel_s: f64,
    pub(crate) expect_idle_gpu: bool,
    pub(crate) expect_idle_cpu: bool,
    pub(crate) gpu_energy_wh: Option<f64>,
    pub(crate) duration_seconds: f64,
    pub(crate) overrun: bool,
}

/// Lifecycle status of one service lane in the report timeline.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ServiceLaneStatus {
    /// Service never started (no start, readiness, exit, or health fact).
    NotStarted,
    /// Service started and is still running without a recorded healthy state.
    Running,
    /// Service reported healthy and has not exited yet.
    Ready,
    /// Service exited cleanly (`completed_successfully == Some(true)`).
    Exited,
    /// Service stopped intentionally or finished without a non-zero exit code.
    Stopped,
    /// Service exited with a non-zero exit code without an intentional stop.
    Failed,
}

/// One service lifecycle interval rendered in the service state lane.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct ReportServiceLane {
    pub(crate) service: String,
    pub(crate) status: ServiceLaneStatus,
    pub(crate) start_rel_s: f64,
    pub(crate) ready_rel_s: Option<f64>,
    pub(crate) end_rel_s: f64,
    pub(crate) exit_code: Option<i32>,
    pub(crate) restart_count: u32,
    /// Whether the service declares a readiness probe, as the supervisor
    /// recorded it; `None` when the runtime state does not say. A service
    /// without a probe never reports ready: it runs from its start.
    pub(crate) readiness_probe: Option<bool>,
}

impl ReportServiceLane {
    /// True for a service that declares no readiness probe, so its lane is
    /// one running stretch instead of a boot that never ends.
    #[must_use]
    pub(crate) fn runs_without_readiness_probe(&self) -> bool {
        self.readiness_probe == Some(false) && self.ready_rel_s.is_none()
    }
}

/// Optional scrubbed log excerpt bound to an event `log_offset` (only populated
/// when `--include-logs` was exported into the bundle). Every line is a whole
/// line of the log, or says with an ellipsis where it was cut.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct ReportLogExcerpt {
    pub(crate) service: String,
    pub(crate) log_offset: u64,
    pub(crate) lines: Vec<String>,
}

/// The first warning and error lines of one log, taken from the same
/// exported (already scrubbed) log text as [`ReportLogExcerpt`].
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct ReportLogFindings {
    /// Label of the log in the files inventory: the service name or `batch`.
    pub(crate) label: String,
    /// At most [`LOG_FINDING_LINES_PER_LOG`] lines in log order; error lines
    /// take precedence over warning lines.
    pub(crate) lines: Vec<ReportLogFindingLine>,
    /// Error-looking lines in the scanned stretch of the log.
    pub(crate) error_lines: usize,
    /// Warning-looking lines in the scanned stretch of the log.
    pub(crate) warning_lines: usize,
}

fn serialize_log_severity<S: Serializer>(
    severity: &LogSeverity,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_str(match severity {
        LogSeverity::Error => "error",
        LogSeverity::Warn => "warning",
    })
}

/// One warning or error line of a log.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct ReportLogFindingLine {
    /// One-based line number in the log file.
    pub(crate) line_number: u64,
    /// `error` or `warning` on the wire.
    #[serde(serialize_with = "serialize_log_severity")]
    pub(crate) severity: LogSeverity,
    /// The line without terminal escape sequences.
    pub(crate) text: String,
}

/// One non-authoritative annotation paired with its deterministic
/// Numbers-by-Reference verification result for the opt-in annotations panel
/// of the HTML report.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct VerifiedAnnotationView {
    pub(crate) record: JobAnnotationRecord,
    pub(crate) verification: AnnotationVerification,
}

/// One node × GPU row of the utilization heatmap.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub(crate) struct DeviceHeatmapRow {
    /// Display label such as `node-01 · GPU 2`.
    pub(crate) label: String,
    /// Time-weighted utilization per equal-width bucket over the run span;
    /// `None` where the device was not observed.
    pub(crate) buckets: Vec<Option<f64>>,
    /// Mean utilization over the active window of the run: the mean the
    /// uneven-GPU-utilization finding quotes for this device.
    pub(crate) mean_pct: Option<f64>,
    /// 95th-percentile utilization over the same active window.
    pub(crate) p95_pct: Option<f64>,
    pub(crate) lagging: bool,
    /// The device is a MIG-enabled board: NVML reports no utilization for
    /// it, so its row is not observed although the board was sampled.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(crate) mig_board: bool,
    /// The slices of a MIG-enabled board, such as `2 × 3g.40gb`, when the
    /// sampler recorded their profiles.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) mig_slices: Option<String>,
}

/// One service's container image & profiler wrapper custody chain recorded at
/// prepare/submit time for the offline HTML report's `"Provenance & Chain of
/// Custody"` panel.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub(crate) struct ReportServiceCustody {
    pub(crate) service: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) image_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) registry_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) base_artifact_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) prepare_recipe_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) base_verification: Option<crate::trust::ContainerVerificationReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) runtime_verification: Option<crate::trust::ContainerVerificationReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) wrap_label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) wrap_argv_sha256: Option<String>,
}

/// Non-circular provenance & chain-of-custody metadata rendered inside
/// single-run and comparison HTML reports (§7.4).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub(crate) struct ReportChainOfCustody {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) git_sha: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) git_dirty: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) git_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) source_content_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) script_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) effective_config_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) services: Vec<ReportServiceCustody>,
}

/// Complete deterministic data model for a single-run HTML report and SVG figure.
#[derive(Debug, Serialize)]
pub(crate) struct SingleRunReportModel {
    pub(crate) job_id: String,
    /// Human name of the run: the job name, else a specific compose file stem,
    /// else `Job <id>`.
    pub(crate) display_name: String,
    /// One-sentence outcome summary shown above the fold.
    pub(crate) verdict_sentence: String,
    pub(crate) tool_version: String,
    /// How the report's commands name the archive after `--archive-root`:
    /// the [`replay_archive_label`] of an archive replay rendered by
    /// `stats --archive-root` (the directory as typed when relative, else the
    /// [`ARCHIVE_ROOT_PLACEHOLDER`]), and the placeholder in a live report,
    /// whose commands omit the option.
    pub(crate) archive_label: String,
    /// The report was rendered from the tracked job itself, not from an
    /// archive: its commands omit `--archive-root`.
    pub(crate) live: bool,
    /// File name (no directory) of the compose file the job was submitted
    /// with: the commands of a live report find the job only from that
    /// project, so the report says which one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) compose_file_name: Option<String>,
    pub(crate) dataset_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) bundle_sha256sums_digest: Option<String>,
    pub(crate) t0_unix: u64,
    pub(crate) t_end_unix: u64,
    /// Explicit `[start_unix, end_unix]` analysis window passed via `--window`,
    /// if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) analysis_window_unix: Option<(u64, u64)>,
    /// First and last recorded fact of the whole run when an analysis window
    /// narrows the report to part of it: every time the report states is
    /// relative to the start of the run, not of the window, so `+00:50`
    /// means the same moment with and without `--window`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) run_span_unix: Option<(u64, u64)>,
    /// Wall time of the whole job when an analysis window narrows the
    /// report: `wall_seconds` is then the part of it inside the window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) job_wall_seconds: Option<f64>,
    /// When the run happened and how long it took, such as `2026-12-10 ·
    /// 01:50:18–02:45:27 UTC · 55m 09s`: the stretch `wall_seconds` measures
    /// when the job's start and end were recorded, see [`RunTimeWindow`].
    pub(crate) run_time_label: String,
    /// Where the times in `run_time_label` come from.
    pub(crate) run_time_basis: RunTimeBasis,
    pub(crate) interval_seconds: u64,
    pub(crate) expected_nodes: usize,
    pub(crate) supports_allocation_conclusions: bool,
    /// How the allocation-wide totals (GPU energy, idle GPU time) may be
    /// stated.
    pub(crate) totals_evidence: TotalsEvidence,
    pub(crate) idle_threshold_pct: f64,
    pub(crate) prebucketed: bool,
    pub(crate) raw_tick_count: usize,
    /// Wall time: phase conservation total, else the summary wall time, else
    /// the observed span.
    pub(crate) wall_seconds: Option<f64>,
    pub(crate) sampling: SamplingSummary,
    pub(crate) percentiles: MetricPercentiles,
    #[serde(skip_serializing_if = "service_graph_is_empty")]
    pub(crate) service_graph: ServiceGraph,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) device_heatmap: Vec<DeviceHeatmapRow>,
    /// Telemetry pattern findings, most severe first.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) diagnostics: Vec<PatternFinding>,
    pub(crate) files_inventory: JobFilesInventory,
    pub(crate) stats_output: StatsOutput,
    /// Time-aligned fleet series. The fleet sums (VRAM, power) carry no
    /// value inside a partial-telemetry span, so a missing node reads as a
    /// break instead of a dip.
    pub(crate) ticks: Vec<AlignedTick>,
    /// Raw samples and coverage events for the page's own run integration.
    #[serde(skip_serializing_if = "integrator_input_is_empty")]
    pub(crate) integrator: IntegratorInput,
    pub(crate) coverage_windows: Vec<CoverageWindow>,
    /// Merged stretches in which only some nodes reported.
    pub(crate) partial_telemetry: Vec<PartialTelemetrySpan>,
    /// Gaps of the CPU collector, for the CPU chart: `coverage_windows` and
    /// `partial_telemetry` describe the primary (GPU) collector.
    pub(crate) cpu_telemetry_gaps: ChartTelemetryGaps,
    pub(crate) phase_bands: Vec<ReportPhaseBand>,
    pub(crate) service_lanes: Vec<ReportServiceLane>,
    pub(crate) events: Vec<JobEvent>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) log_excerpts: Vec<ReportLogExcerpt>,
    /// Warning and error lines per log, for logs exported with the bundle.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) log_findings: Vec<ReportLogFindings>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) annotations: Vec<VerifiedAnnotationView>,
    /// Application-reported numeric series (from `$HPC_COMPOSE_APP_METRICS_FILE`
    /// or `slurm.extract` rules), tagged strictly as `AppReported` provenance.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) app_metrics: Vec<AppMetricSeries>,
    /// Non-circular provenance and container/execution chain-of-custody data
    /// captured at submit time (`Option::None` when no provenance or anchors
    /// were recorded on the submission record).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) chain_of_custody: Option<ReportChainOfCustody>,
    /// Unified run health verdict shared by HTML, receipt, badge, SVG, and TUI.
    pub(crate) run_health: RunHealth,
    /// Qualitative assessment of whether the sampler cadence resolved the run.
    pub(crate) sampling_adequacy: SamplingAdequacy,
    /// Whether telemetry metrics sampling was enabled for this run.
    pub(crate) metrics_enabled: bool,
    /// Whether the run had no GPUs requested and none recorded on the host.
    pub(crate) cpu_only_job: bool,
    /// Booked/requested CPU count for this allocation (never the physical node core count).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) requested_cpus: Option<u64>,
    /// Requested allocation walltime limit in seconds (`FEAT-02`, `FEAT-16`),
    /// resolved from `record.requested_walltime` or the persisted config snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) requested_walltime_s: Option<u64>,
    /// Requested allocation memory in MiB (`FEAT-02`), resolved from the
    /// persisted config snapshot (`slurm.mem` / `slurm.mem_per_gpu`),
    /// `sacct` `ReqTRES`/`AllocTRES`, or recorded step `AllocTRES`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) requested_memory_mib: Option<u64>,
    /// Peak observed host RSS across the allocation in MiB (`FEAT-02`),
    /// derived from the highest concurrent per-tick sum of step RSS peaks in
    /// `slurm.jsonl` (or `sacct` `MaxRSS` / step stats when higher).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) peak_rss_mib: Option<u64>,
    /// True only when rendered directly inside a sealed `jobs export --report`
    /// bundle; false for standalone `stats --html` outputs.
    #[serde(default)]
    pub(crate) embedded_in_bundle: bool,
}

fn service_graph_is_empty(graph: &ServiceGraph) -> bool {
    graph.nodes.is_empty()
        && graph.edges.is_empty()
        && !graph.cycle_broken
        && graph.job_name.is_none()
}

fn integrator_input_is_empty(input: &IntegratorInput) -> bool {
    input.sampler_interval_seconds.is_none()
        && input.names.is_empty()
        && input.gpu_samples.is_empty()
        && input.coverage_events.is_empty()
        && input.execution_span_rel_s.is_none()
        && input.cpu_sample_rel_s.is_none()
        && input.legacy_coverage_fraction.is_none()
}

/// How much of [`SingleRunReportModel`] to populate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SingleRunDetail {
    /// Complete single-run report model for `stats --html/--svg`.
    Full { include_annotations: bool },
    /// Lean run payload for multi-run comparisons: omits unrendered single-run
    /// payloads (`integrator`, `log_excerpts`, `log_findings`, `device_heatmap`,
    /// `service_graph`, `diagnostics`) and avoids scanning archive logs.
    Comparison,
}

/// Loads a [`SingleRunReportModel`] strictly read-only from `archive_root`,
/// optionally loading and Numbers-by-Reference-verifying non-authoritative
/// `annotations.jsonl` entries when `include_annotations` is `true`.
pub(crate) fn load_single_run_model_from_archive_with_options(
    archive_root: &Path,
    job_id: Option<&str>,
    archive_label: &str,
    include_annotations: bool,
) -> Result<SingleRunReportModel> {
    load_single_run_model_from_archive_with_options_in_window(
        archive_root,
        job_id,
        archive_label,
        include_annotations,
        None,
    )
}

/// Loads a [`SingleRunReportModel`] strictly read-only from `archive_root`,
/// optionally clipped to an explicit `[start_unix, end_unix]` analysis window.
pub(crate) fn load_single_run_model_from_archive_with_options_in_window(
    archive_root: &Path,
    job_id: Option<&str>,
    archive_label: &str,
    include_annotations: bool,
    window: Option<(u64, u64)>,
) -> Result<SingleRunReportModel> {
    let record = load_submission_record_from_archive_root(archive_root, job_id)?;
    load_single_run_model_for_record_with_options(
        archive_root,
        &record,
        ReportSource::from_archive_label(archive_label),
        include_annotations,
        window,
    )
}

/// Immutable identifiers of the input archive. A comparison and all of its
/// nested reports share the same traversal, labels and checksum file.
pub(super) struct ReportDataset<'a> {
    pub(super) canonical_root: PathBuf,
    pub(super) source: ReportSource<'a>,
    pub(super) archive_root: &'a Path,
    pub(super) dataset_sha256: String,
    digests: BTreeMap<PathBuf, String>,
    bundle_sha256sums_digest: Option<String>,
}

impl<'a> ReportDataset<'a> {
    pub(super) fn load(archive_root: &'a Path, source: ReportSource<'a>) -> Result<Self> {
        let canonical_root = fs::canonicalize(archive_root)?;
        let (dataset_sha256, digests) = compute_dataset_digests(&canonical_root);
        let bundle_sha256sums_digest = if source.is_live() {
            None
        } else {
            confined_file(&canonical_root.join("SHA256SUMS"), &canonical_root)
                .and_then(|sums| sha256_file(&sums).ok())
        };
        Ok(Self {
            canonical_root,
            source,
            archive_root,
            dataset_sha256,
            digests,
            bundle_sha256sums_digest,
        })
    }

    /// Scoped dataset metadata for a live job (`PERF-01`): hashes ONLY this
    /// job's tracked metadata and bounded logs instead of walking sibling jobs,
    /// `artifacts/`, or staging a temporary bundle export.
    pub(super) fn load_live_job(record: &'a SubmissionRecord) -> Result<Self> {
        let canonical_root =
            fs::canonicalize(&record.submit_dir).unwrap_or_else(|_| record.submit_dir.clone());
        let (dataset_sha256, digests) = compute_live_job_digests(record, &canonical_root);
        Ok(Self {
            canonical_root,
            source: ReportSource::Live,
            archive_root: &record.submit_dir,
            dataset_sha256,
            digests,
            bundle_sha256sums_digest: None,
        })
    }

    pub(super) fn read_roots(&self) -> Vec<&Path> {
        let mut roots = vec![self.canonical_root.as_path()];
        if self.archive_root.is_absolute() && self.archive_root != self.canonical_root {
            roots.push(self.archive_root);
        }
        roots
    }
}

/// Loads a publish-safe [`SingleRunReportModel`] directly from a live tracked
/// job without staging a temporary bundle export (`PERF-01`). All sensitive
/// hostnames, GPU UUIDs, paths, site identifiers, and secret values are
/// pseudonymized/scrubbed deterministically in memory.
pub(super) fn load_single_run_model_live_in_window(
    record: &SubmissionRecord,
    known_secrets: &BTreeSet<String>,
    include_annotations: bool,
    window: Option<(u64, u64)>,
) -> Result<SingleRunReportModel> {
    let dataset = ReportDataset::load_live_job(record)?;
    let measurement = MeasuredRun::load(record, true, None, true, window);
    let (extra_hosts, extra_gpu_uuids) =
        collect_raw_hosts_and_uuids_from_samples(&measurement.samples);
    let mut model = single_run_from_measurement(
        &dataset,
        record,
        measurement,
        SingleRunDetail::Full {
            include_annotations,
        },
    )?;
    redact_live_single_run_model(
        &mut model,
        record,
        known_secrets,
        &extra_hosts,
        &extra_gpu_uuids,
    );
    Ok(model)
}

pub(super) fn load_single_run_model_for_record_with_options(
    archive_root: &Path,
    record: &SubmissionRecord,
    source: ReportSource<'_>,
    include_annotations: bool,
    window: Option<(u64, u64)>,
) -> Result<SingleRunReportModel> {
    let dataset = ReportDataset::load(archive_root, source)?;
    let measurement = MeasuredRun::load(record, true, Some(&dataset.canonical_root), true, window);
    single_run_from_measurement(
        &dataset,
        record,
        measurement,
        SingleRunDetail::Full {
            include_annotations,
        },
    )
}

pub(super) fn single_run_from_measurement(
    dataset: &ReportDataset<'_>,
    record: &SubmissionRecord,
    measurement: MeasuredRun,
    detail: SingleRunDetail,
) -> Result<SingleRunReportModel> {
    let full_detail = matches!(detail, SingleRunDetail::Full { .. });
    let include_annotations = matches!(
        detail,
        SingleRunDetail::Full {
            include_annotations: true
        }
    );
    #[cfg(test)]
    RUN_MODELS.set(RUN_MODELS.get() + 1);
    let canonical_root = dataset.canonical_root.as_path();
    let source = dataset.source;
    let live = source.is_live();
    let window = measurement.window;
    let loaded: LoadedRunTelemetry = run_telemetry_from_measurement(record, measurement)?;
    let slurm_path = tracked_paths::MetricsFile::Slurm.path_in(&metrics_dir_for_record_bounded(
        record,
        (!live).then_some(canonical_root),
    ));
    let slurm_is_symlink =
        fs::symlink_metadata(&slurm_path).is_ok_and(|meta| meta.file_type().is_symlink());
    let preloaded_requested_vs_used =
        (!slurm_is_symlink).then(|| loaded.requested_vs_used(full_detail, window));
    let waste_reason = major_gpu_waste_reason(&loaded.telemetry.findings);
    let run_health = loaded.run_health(waste_reason);
    let sampling_adequacy = loaded.sampling_adequacy();
    let metrics_enabled = snapshot_metrics_enabled(&loaded.snapshot);
    let cpu_only_job = loaded.cpu_only_job;
    let requested_cpus = loaded.cpu_breakdown.requested_cpus;
    let mut snapshot = loaded.snapshot;
    let coverage_events = &loaded.display.coverage_events;
    let events = loaded.events;
    let runtime_state = loaded.runtime_state;
    let t0_unix = loaded.t0_unix;
    let t_end_unix = loaded.t_end_unix;
    let run_span_unix = loaded.run_span_unix;
    let execution_span = loaded.execution_span;
    let interval_seconds = loaded.interval_seconds;
    let sampler_interval_seconds = loaded.sampler_interval_seconds;
    let expected_nodes_u32 = loaded.expected_nodes;
    let phase_intervals = loaded.phase_intervals;
    let telemetry = loaded.telemetry;
    let expected_nodes = expected_nodes_u32 as usize;
    let supports_allocation_conclusions = snapshot
        .sampler
        .as_ref()
        .map(|s| {
            crate::job::collector_coverage_summaries(&s.collectors, expected_nodes_u32)
                .iter()
                .filter(|c| c.collector == "gpu")
                .all(|c| {
                    c.coverage
                        .supports_allocation_conclusions(expected_nodes_u32)
                })
        })
        .unwrap_or(true);

    let totals_evidence =
        totals_evidence(snapshot.summary.as_ref(), supports_allocation_conclusions);
    // Keep samples on both sides of clipped intervals for the browser's
    // boundary integration and self-check, including legacy CPU histories.
    // Huge multi-day runs omit raw integrator samples to keep HTML compact.
    let integrator = if full_detail {
        let full = loaded.full_samples.as_ref().unwrap_or(&loaded.display);
        if full.gpu_rows.len() <= MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES
            && full.coverage_events.len() <= MAX_EMBEDDED_INTEGRATOR_COVERAGE_EVENTS
        {
            let mut integrator = build_integrator_input(
                &full.gpu_rows,
                &full.coverage_events,
                t0_unix,
                sampler_interval_seconds,
            );
            populate_integrator_context(&mut integrator, full, loaded.execution_span, t0_unix);
            integrator
        } else {
            IntegratorInput::default()
        }
    } else {
        IntegratorInput::default()
    };
    let partial_telemetry =
        build_partial_telemetry_spans(&telemetry.coverage_windows, coverage_events);
    let cpu_telemetry_gaps = build_cpu_telemetry_gaps(
        &telemetry.cpu_coverage_windows,
        coverage_events,
        &telemetry.ticks,
        telemetry.pattern_interval_seconds,
    );
    let (ticks, prebucketed) = if telemetry.ticks.len() > REPORT_MAX_PRESENTATION_TICKS {
        (
            prebucket_report_ticks(
                telemetry.ticks,
                &telemetry.coverage_windows,
                REPORT_MAX_PRESENTATION_TICKS,
            ),
            true,
        )
    } else {
        (telemetry.ticks, telemetry.prebucketed)
    };
    let phase_bands = build_phase_bands(&snapshot, &phase_intervals, t0_unix, t_end_unix);
    let service_lanes = build_service_lanes(runtime_state.as_ref(), t0_unix, t_end_unix);
    let log_excerpts = if full_detail {
        build_log_excerpts(
            record,
            runtime_state.as_ref(),
            canonical_root,
            live,
            &events,
        )
    } else {
        Vec::new()
    };
    let log_findings = if full_detail {
        build_log_findings(record, canonical_root, live)
    } else {
        Vec::new()
    };

    let mut known_services: BTreeSet<String> = service_lanes
        .iter()
        .map(|lane| lane.service.clone())
        .collect();
    known_services.extend(record.service_logs.keys().cloned());
    let known_services: Vec<String> = known_services.into_iter().collect();
    let built_graph =
        build_service_graph_bounded(record, &known_services, (!live).then_some(canonical_root));
    let display_name = report_display_name(&built_graph, record);
    let service_graph = if full_detail {
        built_graph
    } else {
        ServiceGraph::default()
    };
    let wall_seconds = report_wall_seconds(&snapshot, t0_unix, t_end_unix);
    let run_time = run_time_window(runtime_state.as_ref(), wall_seconds, t0_unix, t_end_unix);
    // A window narrows the numbers, never what the job was: its own start,
    // end and wall time stay as they were recorded.
    let job_ended = runtime_state.as_ref().is_some_and(|state| {
        state.job_finished_at.is_some()
            || (!state.services.is_empty()
                && state
                    .services
                    .iter()
                    .all(|service| service.finished_at.is_some()))
    });
    let window_view = window.map(|_| WindowView {
        run_start_unix: run_span_unix.0,
        start_unix: t0_unix,
        end_unix: t_end_unix,
        run_span_s: run_span_unix.1.saturating_sub(run_span_unix.0) as f64,
    });
    let job_span = execution_span.filter(|(start, end)| job_ended && end > start);
    let job_wall_seconds = window
        .and(job_span)
        .map(|(start, end)| end.saturating_sub(start) as f64);
    let device_heatmap = if full_detail {
        let mut device_heatmap = build_device_heatmap(
            &telemetry.device_series,
            &telemetry.device_active_means,
            &telemetry.coverage_windows,
            t0_unix,
            t_end_unix,
            interval_seconds,
            &telemetry.findings,
        );
        mark_mig_boards(
            &mut device_heatmap,
            &telemetry.device_series,
            &telemetry.mig_boards,
        );
        device_heatmap
    } else {
        Vec::new()
    };
    // `shell` joins a running service, so it is only offered while the job runs.
    let shell_service = (!snapshot.scheduler.terminal)
        .then(|| known_services.first().map(String::as_str))
        .flatten();
    let files_inventory = build_report_files_inventory(record, dataset, shell_service, window);
    let verdict_sentence = build_verdict_sentence(
        &snapshot,
        VerdictScope {
            wall_seconds: if window.is_some() {
                job_wall_seconds
            } else {
                wall_seconds
            },
            window: window_view.as_ref(),
            lanes: &service_lanes,
            metrics_enabled,
            sampling_adequacy: Some(&sampling_adequacy),
        },
        &telemetry.sampling,
        &telemetry.findings,
        totals_evidence.gpu_energy,
    );
    let diagnostics = if full_detail {
        telemetry.findings
    } else {
        Vec::new()
    };

    let requested_vs_used = if let Some(summary) = preloaded_requested_vs_used {
        summary
    } else {
        // Reject symlinked `slurm.jsonl` in both live and archive report modes:
        // strip symlink-sourced step rows before delegating to the canonical
        // bounded symlink-safe Layer-3 derivation.
        snapshot.steps.clear();
        if let Some(sampler) = snapshot.sampler.as_mut() {
            sampler.slurm = None;
        }
        derive_requested_vs_used(
            &snapshot,
            &RequestedVsUsedOptions {
                gpu_covers_allocation: supports_allocation_conclusions,
                cpu_only_job,
                expected_nodes: Some(expected_nodes_u32),
                archive_boundary: (!live).then_some(canonical_root),
                window,
                scan_slurm_jsonl: full_detail,
                preloaded_slurm_peak: None,
            },
        )
    };
    let requested_walltime_s = requested_vs_used.requested_walltime_seconds;
    let requested_memory_mib = requested_vs_used.requested_memory_mib;
    let peak_rss_mib = requested_vs_used.peak_rss_mib;

    let dataset_sha256 = dataset.dataset_sha256.clone();
    let bundle_sha256sums_digest = dataset.bundle_sha256sums_digest.clone();
    relabel_archive_root_paths(&mut snapshot, &dataset.read_roots());

    let job_id = record.job_id.clone();
    let stats_sampling_adequacy = snapshot
        .summary
        .is_some()
        .then(|| SamplingAdequacyOutput::from(&sampling_adequacy));
    let stats_output = StatsOutput::new(snapshot).with_sampling_adequacy(stats_sampling_adequacy);
    let annotations = if include_annotations {
        let facts_json = serde_json::to_value(&stats_output).ok();
        let ann_resolved = if live {
            let live_job_dir = runtime_job_root_for_record(record);
            let ann_path = live_job_dir.join(tracked_paths::ANNOTATIONS_FILE_NAME);
            fs::canonicalize(&live_job_dir)
                .ok()
                .filter(|dir| dir.is_dir())
                .and_then(|dir| confined_file(&ann_path, &dir))
        } else {
            let ann_path = canonical_root
                .join(tracked_paths::METADATA_DIR_NAME)
                .join(&job_id)
                .join(tracked_paths::ANNOTATIONS_FILE_NAME);
            ann_path
                .parent()
                .and_then(|job_dir| confined_dir(job_dir, canonical_root))
                .and_then(|job_dir| confined_file(&ann_path, &job_dir))
        };
        let (records, _) = ann_resolved
            .and_then(|path| load_annotations_jsonl(&path).ok())
            .unwrap_or_default();
        records
            .into_iter()
            .map(|rec| {
                let verification =
                    verify_annotation_numbers_by_reference(&rec, facts_json.as_ref());
                VerifiedAnnotationView {
                    record: rec,
                    verification,
                }
            })
            .collect()
    } else {
        Vec::new()
    };

    let app_metrics = load_app_metrics_for_record(
        record,
        t0_unix,
        (t_end_unix.saturating_sub(t0_unix)) as f64,
        window,
        (!live).then_some(canonical_root),
    );

    let time_label = match &window_view {
        Some(view) => {
            let (job_start, job_end) = job_span.unwrap_or(run_span_unix);
            format!(
                "{}{WINDOW_LABEL_SEPARATOR}{}",
                run_time_label(job_start, job_end),
                view.label()
            )
        }
        None => run_time_label(run_time.start_unix, run_time.end_unix),
    };

    let chain_of_custody = build_chain_of_custody(record);
    let coverage_windows = merge_coverage_windows(telemetry.coverage_windows);

    let mut model = SingleRunReportModel {
        job_id,
        display_name,
        verdict_sentence,
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        archive_label: source.archive_label().to_string(),
        live,
        compose_file_name: record
            .compose_file
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.is_empty())
            .map(str::to_string),
        dataset_sha256,
        bundle_sha256sums_digest,
        t0_unix,
        t_end_unix,
        analysis_window_unix: window,
        run_span_unix: window.map(|_| run_span_unix),
        job_wall_seconds,
        run_time_label: time_label,
        run_time_basis: run_time.basis,
        interval_seconds,
        expected_nodes,
        supports_allocation_conclusions,
        totals_evidence,
        idle_threshold_pct: DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        prebucketed,
        raw_tick_count: telemetry.raw_tick_count,
        wall_seconds,
        sampling: telemetry.sampling,
        percentiles: telemetry.percentiles,
        service_graph,
        device_heatmap,
        diagnostics,
        files_inventory,
        stats_output,
        ticks,
        integrator,
        coverage_windows,
        partial_telemetry,
        cpu_telemetry_gaps,
        phase_bands,
        service_lanes,
        events,
        log_excerpts,
        log_findings,
        annotations,
        app_metrics,
        chain_of_custody,
        run_health,
        sampling_adequacy,
        metrics_enabled,
        cpu_only_job,
        requested_cpus,
        requested_walltime_s,
        requested_memory_mib,
        peak_rss_mib,
        embedded_in_bundle: false,
    };
    if full_detail {
        model.run_health = run_health_for_model(&model);
    }
    Ok(model)
}

/// Finding IDs that represent major GPU waste and must downgrade the unified
/// run health verdict from green `✓` to warning `▲` (`ANA-01`, `VIS-1`).
const MAJOR_GPU_WASTE_FINDING_IDS: [&str; 3] =
    ["gpu_never_used", "gpu_mostly_idle", "gpu_unused_devices"];

/// Returns the first major GPU waste finding title if any finding signals that
/// allocated GPUs went unused or were mostly idle.
#[must_use]
pub(crate) fn major_gpu_waste_reason(findings: &[PatternFinding]) -> Option<String> {
    findings
        .iter()
        .find(|f| MAJOR_GPU_WASTE_FINDING_IDS.contains(&f.id.as_str()))
        .map(|f| f.title.clone())
}

/// Returns whether metrics sampling was enabled for `snapshot` (either a
/// sampler wrote metadata or the recorded config snapshot enabled metrics).
#[must_use]
pub(crate) fn snapshot_metrics_enabled(snapshot: &StatsSnapshot) -> bool {
    if snapshot.sampler.is_some() {
        return true;
    }
    snapshot
        .record
        .as_ref()
        .and_then(|rec| rec.config_snapshot_yaml.as_deref())
        .and_then(|yaml| crate::spec::parse_upgraded_snapshot_yaml(yaml).ok())
        .and_then(|doc| {
            doc.get("slurm").and_then(|s| s.get("metrics")).map(|m| {
                m.as_bool().unwrap_or_else(|| {
                    m.get("enabled")
                        .and_then(serde_norway::Value::as_bool)
                        .unwrap_or(true)
                })
            })
        })
        .unwrap_or(false)
}

/// Derives the live unified [`RunHealth`] verdict from `model`, ensuring all
/// report surfaces (HTML, receipt, badge, SVG) follow the exact same rule even
/// when fields are customized after loading (`VIS-1`, `ANA-01`, `ANA-02`).
#[must_use]
pub(crate) fn run_health_for_model(model: &SingleRunReportModel) -> RunHealth {
    let snapshot = &model.stats_output.inner;
    let summary = snapshot.summary.as_ref();
    let failure_detail = snapshot
        .first_failure
        .as_ref()
        .map(|ff| format!("{} exit {}", ff.service, ff.exit_code))
        .or_else(|| {
            model
                .service_lanes
                .iter()
                .find(|lane| lane.status == ServiceLaneStatus::Failed)
                .map(|lane| match lane.exit_code {
                    Some(code) => format!("{} exit {code}", lane.service),
                    None => format!("{} failed", lane.service),
                })
        });
    let allocation_evidence = Some(model.totals_evidence.overall());
    let unobserved_seconds = summary.map(|s| s.uncovered_seconds);
    let metrics_enabled = model.metrics_enabled || snapshot.sampler.is_some();
    let telemetry_uptime_pct = if model.sampling.sample_count == 0 {
        model
            .sampling
            .telemetry_uptime_pct
            .filter(|pct| pct.is_finite() && *pct <= 0.0)
    } else {
        model
            .sampling
            .telemetry_uptime_pct
            .filter(|pct| pct.is_finite())
            .map(|pct| format_uptime_pct_floor(pct, unobserved_seconds.unwrap_or(0.0)))
    };
    derive_run_health(&RunHealthInput {
        scheduler_state: &snapshot.scheduler.state,
        terminal: snapshot.scheduler.terminal,
        failed: snapshot.scheduler.failed,
        failure_detail,
        metrics_enabled,
        cpu_only_job: model.cpu_only_job,
        telemetry_uptime_pct,
        allocation_evidence,
        unobserved_seconds,
        major_gpu_waste_reason: major_gpu_waste_reason(&model.diagnostics),
        has_major_waste_finding: false,
    })
}

/// Evaluates [`SamplingAdequacy`] from the live fields of `model` (`ANA-03`).
#[must_use]
pub(crate) fn sampling_adequacy_for_model(model: &SingleRunReportModel) -> SamplingAdequacy {
    let wall_seconds = model
        .stats_output
        .inner
        .summary
        .as_ref()
        .and_then(|s| s.wall_seconds)
        .or_else(|| model.wall_seconds.map(|w| w.round() as u64));
    let evidence = model.totals_evidence.overall();
    assess_sampling_adequacy(&model.ticks, &model.sampling, wall_seconds, Some(evidence))
}

fn build_chain_of_custody(record: &SubmissionRecord) -> Option<ReportChainOfCustody> {
    let prov = record.provenance.as_ref();
    let git_sha = prov.and_then(|p| p.git.as_ref().map(|g| g.sha.clone()));
    let git_dirty = prov.and_then(|p| p.git.as_ref()).is_some_and(|g| g.dirty);
    let git_branch = prov.and_then(|p| p.git.as_ref().and_then(|g| g.branch.clone()));
    let source_content_hash = prov.and_then(|p| p.source_content_hash.clone());
    let script_sha256 = record.script_sha256.clone();
    let effective_config_sha256 = record
        .config_snapshot_yaml
        .as_deref()
        .map(|yaml| crate::trust::sha256_hex(yaml.as_bytes()));

    let mut service_names: BTreeSet<String> = BTreeSet::new();
    if let Some(p) = prov {
        service_names.extend(p.image_refs.keys().cloned());
        service_names.extend(p.image_digests.keys().cloned());
        service_names.extend(p.service_wraps.keys().cloned());
    }
    let services: Vec<ReportServiceCustody> = service_names
        .into_iter()
        .map(|service| {
            let image_ref = prov.and_then(|p| p.image_refs.get(&service).cloned());
            let digest = prov.and_then(|p| p.image_digests.get(&service));
            let wrap = prov.and_then(|p| p.service_wraps.get(&service));
            ReportServiceCustody {
                service,
                image_ref,
                registry_digest: digest.and_then(|d| d.registry_digest.clone()),
                base_artifact_sha256: digest.and_then(|d| d.base_artifact_sha256.clone()),
                prepare_recipe_sha256: digest.and_then(|d| d.prepare_recipe_sha256.clone()),
                artifact_sha256: digest.and_then(|d| d.artifact_sha256.clone()),
                base_verification: digest.and_then(|d| d.base_verification.clone()),
                runtime_verification: digest.and_then(|d| d.runtime_verification.clone()),
                wrap_label: wrap.map(|w| w.label.clone()),
                wrap_argv_sha256: wrap.map(|w| w.argv_sha256.clone()),
            }
        })
        .collect();

    if git_sha.is_none()
        && source_content_hash.is_none()
        && script_sha256.is_none()
        && effective_config_sha256.is_none()
        && services.is_empty()
    {
        return None;
    }

    Some(ReportChainOfCustody {
        git_sha,
        git_dirty,
        git_branch,
        source_content_hash,
        script_sha256,
        effective_config_sha256,
        services,
    })
}

/// Evidence class of the allocation-wide totals, from the rule every surface
/// shares ([`allocation_totals_evidence`]).
pub(crate) fn totals_evidence(
    summary: Option<&RunTelemetrySummary>,
    supports_allocation_conclusions: bool,
) -> TotalsEvidence {
    let (gpu_energy, idle_gpu) =
        allocation_totals_evidence(summary, supports_allocation_conclusions);
    TotalsEvidence {
        gpu_energy,
        idle_gpu,
    }
}

/// The stretch a report states for a run: the job's own start and end when
/// the supervisor recorded them, else its first to its last recorded fact
/// (`t0_unix` to `t_end_unix`).
///
/// The job's stretch is the one `wall_seconds` measures (the run summary
/// counts wall time from the first service start to the end of the job), so
/// the duration next to the clock times is the wall time the report shows
/// elsewhere, to the second. A job that has not ended, a run without service
/// timestamps and a wall time that was itself taken from the sample span all
/// fall back to the recorded facts.
pub(crate) fn run_time_window(
    runtime_state: Option<&ServiceRuntimeStateFile>,
    wall_seconds: Option<f64>,
    t0_unix: u64,
    t_end_unix: u64,
) -> RunTimeWindow {
    let recorded = runtime_state.and_then(|state| {
        let start = state
            .services
            .iter()
            .filter_map(|service| service.started_at)
            .min()?;
        let every_service_finished = !state.services.is_empty()
            && state
                .services
                .iter()
                .all(|service| service.finished_at.is_some());
        let job_ended = state.job_finished_at.is_some() || every_service_finished;
        let wall = wall_seconds.filter(|wall| job_ended && wall.is_finite() && *wall > 0.0)?;
        // A selected window can begin after the first service launch.
        // Its duration is already clipped by the run summary.
        let start = start.max(t0_unix);
        Some((start, start.saturating_add(wall.round() as u64)))
    });
    match recorded {
        Some((start_unix, end_unix)) => RunTimeWindow {
            start_unix,
            end_unix,
            basis: RunTimeBasis::Job,
        },
        None => RunTimeWindow {
            start_unix: t0_unix,
            end_unix: t_end_unix,
            basis: RunTimeBasis::Samples,
        },
    }
}

/// States when a run happened, in UTC, with how long it took: `2026-12-10 ·
/// 01:50:18–02:45:27 UTC · 55m 09s`. A run that crosses midnight names both
/// dates. The page subtitle and the figure caption both print this label for
/// the stretch [`run_time_window`] picks.
pub(crate) fn run_time_label(t0_unix: u64, t_end_unix: u64) -> String {
    let (start_date, start_clock) = utc_date_and_clock(t0_unix);
    if t_end_unix <= t0_unix {
        return format!("{start_date} · {start_clock} UTC");
    }
    let (end_date, end_clock) = utc_date_and_clock(t_end_unix);
    let duration = format_duration_short((t_end_unix - t0_unix) as f64);
    if start_date == end_date {
        format!("{start_date} · {start_clock}–{end_clock} UTC · {duration}")
    } else {
        format!("{start_date} {start_clock} – {end_date} {end_clock} UTC · {duration}")
    }
}

/// Reduces the raw rows to the fields the job layer's run integration reads,
/// parsed the way that layer parses them (`job::analytics::parse_f64`: a
/// plain number, no unit suffix), so the page's integrator starts from the
/// same values as `stats --summary`.
fn build_integrator_input(
    gpu_rows: &[GpuDeviceSampleRow],
    coverage_events: &[CoverageEvent],
    t0_unix: u64,
    sampler_interval_seconds: Option<u64>,
) -> IntegratorInput {
    let non_blank = |value: &Option<String>| -> Option<String> {
        value.clone().filter(|text| !text.trim().is_empty())
    };
    let number = |raw: &Option<String>| -> Option<f64> {
        raw.as_deref()
            .and_then(|text| text.trim().parse::<f64>().ok())
            .filter(|value| value.is_finite())
    };
    let rel_s = |ts: u64| ts as i64 - t0_unix as i64;

    struct Row {
        rel_s: i64,
        node: String,
        device: String,
        util_pct: Option<f64>,
        power_w: Option<f64>,
        kind: IntegratorDeviceKind,
        parent: Option<String>,
    }
    let rows: Vec<Row> = gpu_rows
        .iter()
        .filter_map(|row| {
            let ts = parse_rfc3339_utc_unix(&row.sampled_at)?;
            let uuid = non_blank(&row.uuid);
            let mig = is_mig_slice_row(row);
            let kind = if mig {
                IntegratorDeviceKind::MigSlice
            } else if uuid.is_some() {
                IntegratorDeviceKind::PhysicalWithUuid
            } else {
                IntegratorDeviceKind::PhysicalWithoutUuid
            };
            Some(Row {
                rel_s: rel_s(ts),
                node: row.node.clone().unwrap_or_default(),
                device: uuid
                    .or_else(|| non_blank(&row.index))
                    .unwrap_or_else(|| "0".to_string()),
                util_pct: number(&row.utilization_gpu),
                power_w: number(&row.power_draw_w),
                kind,
                parent: mig.then(|| non_blank(&row.parent_uuid)).flatten(),
            })
        })
        .collect();

    let names: Vec<String> = rows
        .iter()
        .flat_map(|row| [Some(&row.node), Some(&row.device), row.parent.as_ref()])
        .flatten()
        .cloned()
        .collect::<BTreeSet<String>>()
        .into_iter()
        .collect();
    let index_of: BTreeMap<&str, usize> = names
        .iter()
        .enumerate()
        .map(|(index, name)| (name.as_str(), index))
        .collect();
    let gpu_samples = rows
        .iter()
        .map(|row| IntegratorGpuSample {
            rel_s: row.rel_s,
            node: index_of[row.node.as_str()],
            device: index_of[row.device.as_str()],
            util_pct: row.util_pct,
            power_w: row.power_w,
            kind: row.kind,
            parent: row.parent.as_deref().map(|parent| index_of[parent]),
        })
        .collect();
    let coverage_events = coverage_events
        .iter()
        .map(|event| IntegratorCoverageEvent {
            rel_s: rel_s(event.ts),
            collector: event.collector.clone(),
            scope: event.scope.as_str(),
            expected_nodes: event.expected_nodes,
            observed_nodes: event.observed_nodes,
            degraded: event.degraded,
        })
        .collect();
    IntegratorInput {
        sampler_interval_seconds,
        names,
        gpu_samples,
        coverage_events,
        execution_span_rel_s: None,
        cpu_sample_rel_s: None,
        legacy_coverage_fraction: None,
    }
}

/// Populates execution-span and legacy-uptime context onto an
/// [`IntegratorInput`] so the page's browser integrator clips windowed wall
/// time and evaluates legacy archives identically to `stats --summary`.
fn populate_integrator_context(
    integrator: &mut IntegratorInput,
    samples: &RecordedTelemetry,
    execution_span: Option<(u64, u64)>,
    t0_unix: u64,
) {
    integrator.execution_span_rel_s = execution_span.map(|(started, finished)| {
        [
            started as i64 - t0_unix as i64,
            finished as i64 - t0_unix as i64,
        ]
    });

    if samples.coverage_events.is_empty() {
        let mut cpu_rel: Vec<i64> = samples
            .cpu_rows
            .iter()
            .filter(|row| row.cpu_util_pct.is_some_and(f64::is_finite))
            .filter_map(|row| parse_rfc3339_utc_unix(row.sampled_at.as_deref()?))
            .map(|ts| ts as i64 - t0_unix as i64)
            .collect();
        cpu_rel.sort_unstable();
        cpu_rel.dedup();
        if !cpu_rel.is_empty() {
            integrator.cpu_sample_rel_s = Some(cpu_rel);
        }
        let has_gpu_util = samples.gpu_rows.iter().any(|r| {
            parse_rfc3339_utc_unix(&r.sampled_at).is_some()
                && r.utilization_gpu
                    .as_deref()
                    .and_then(|s| s.trim().parse::<f64>().ok())
                    .is_some_and(f64::is_finite)
        });
        integrator.legacy_coverage_fraction = samples.legacy_coverage_fraction(has_gpu_util);
    }
}

/// Merges the partially covered coverage windows
/// ([`window_is_partial`]) into spans and states how many nodes reported in
/// each, from the coverage events the windows were built from.
fn build_partial_telemetry_spans(
    coverage_windows: &[CoverageWindow],
    coverage_events: &[CoverageEvent],
) -> Vec<PartialTelemetrySpan> {
    let best = best_observed_fraction(coverage_windows);
    let node_counts: BTreeMap<(&str, u64), (u32, u32)> = coverage_events
        .iter()
        .map(|event| {
            (
                (event.collector.as_str(), event.ts),
                (event.observed_nodes, event.expected_nodes),
            )
        })
        .collect();
    let mut spans: Vec<PartialTelemetrySpan> = Vec::new();
    for window in coverage_windows
        .iter()
        .filter(|window| window_is_partial(window, best))
    {
        let (observed_nodes, expected_nodes) = node_counts
            .get(&(window.collector.as_str(), window.start_unix))
            .copied()
            .unwrap_or((0, 0));
        match spans.last_mut() {
            Some(last)
                if last.end_unix == window.start_unix && last.expected_nodes == expected_nodes =>
            {
                last.end_unix = window.end_unix;
                last.end_rel_s = window.end_rel_s;
                last.observed_nodes = last.observed_nodes.min(observed_nodes);
            }
            _ => spans.push(PartialTelemetrySpan {
                start_unix: window.start_unix,
                end_unix: window.end_unix,
                start_rel_s: window.start_rel_s,
                end_rel_s: window.end_rel_s,
                observed_nodes,
                expected_nodes,
            }),
        }
    }
    spans
}

/// Merges contiguous coverage windows that share the same collector,
/// observed fraction, scope, degraded flag, and reason (`PERF-07`).
pub(crate) fn merge_coverage_windows(windows: Vec<CoverageWindow>) -> Vec<CoverageWindow> {
    let mut merged: Vec<CoverageWindow> = Vec::with_capacity(windows.len().min(64));
    for window in windows {
        match merged.last_mut() {
            Some(last)
                if last.end_unix == window.start_unix
                    && (last.end_rel_s - window.start_rel_s).abs() < 1e-6
                    && last.collector == window.collector
                    && (last.observed_fraction - window.observed_fraction).abs() < 1e-9
                    && last.scope == window.scope
                    && last.degraded == window.degraded
                    && last.reason == window.reason =>
            {
                last.end_unix = window.end_unix;
                last.end_rel_s = window.end_rel_s;
            }
            _ => merged.push(window),
        }
    }
    merged
}

/// Deterministic min/mean/max pre-bucketing for presentation ticks above
/// [`REPORT_MAX_PRESENTATION_TICKS`] (`PERF-07`), preserving explicit gap
/// markers and GPU outage boundaries so charts never bridge unobserved spans.
fn prebucket_report_ticks(
    ticks: Vec<AlignedTick>,
    coverage_windows: &[CoverageWindow],
    target_buckets: usize,
) -> Vec<AlignedTick> {
    let sample_count = ticks.iter().filter(|t| !t.is_gap_marker()).count();
    if sample_count <= target_buckets {
        return ticks;
    }
    let stride = sample_count.div_ceil(target_buckets.max(1)).max(2);
    let best_cov = best_observed_fraction(coverage_windows);
    let gpu_outage = |tick: &AlignedTick| {
        tick.gpu_util_mean_pct.is_none()
            && coverage_at(coverage_windows, tick.ts_unix).is_some_and(|w| {
                w.collector == "gpu" && w.observed_fraction <= 0.0 && tick.ts_unix < w.end_unix
            })
    };

    let mut bucketed = Vec::with_capacity(target_buckets + 64);
    let mut idx = 0usize;
    while idx < ticks.len() {
        if ticks[idx].is_gap_marker() {
            bucketed.push(ticks[idx].clone());
            idx += 1;
            continue;
        }
        let run_start = idx;
        let in_outage = gpu_outage(&ticks[idx]);
        while idx < ticks.len()
            && !ticks[idx].is_gap_marker()
            && gpu_outage(&ticks[idx]) == in_outage
        {
            idx += 1;
        }
        for chunk in ticks[run_start..idx].chunks(stride) {
            let mid = &chunk[chunk.len() / 2];
            let avg = |iter: Vec<f64>| -> Option<f64> {
                (!iter.is_empty()).then(|| round2(iter.iter().sum::<f64>() / iter.len() as f64))
            };
            let g_means: Vec<f64> = chunk.iter().filter_map(|t| t.gpu_util_mean_pct).collect();
            let g_mins: Vec<f64> = chunk.iter().filter_map(|t| t.gpu_util_min_pct).collect();
            let g_maxs: Vec<f64> = chunk.iter().filter_map(|t| t.gpu_util_max_pct).collect();
            let vrams: Vec<f64> = chunk.iter().filter_map(|t| t.vram_used_mib).collect();
            let powers: Vec<f64> = chunk.iter().filter_map(|t| t.gpu_power_total_w).collect();
            let cpus: Vec<f64> = chunk.iter().filter_map(|t| t.cpu_util_mean_pct).collect();
            let partial = chunk
                .iter()
                .any(|t| t.has_partial_node_coverage(coverage_windows, best_cov));
            bucketed.push(AlignedTick {
                ts_unix: mid.ts_unix,
                bucket: Some(TickBucket {
                    start_unix: chunk[0].start_unix(),
                    end_unix: chunk[chunk.len() - 1].end_unix(),
                    partial_coverage: partial,
                }),
                rel_s: mid.rel_s,
                gpu_util_mean_pct: avg(g_means),
                gpu_util_min_pct: g_mins.into_iter().reduce(f64::min).map(round2),
                gpu_util_max_pct: g_maxs.into_iter().reduce(f64::max).map(round2),
                vram_used_mib: if partial { None } else { avg(vrams) },
                gpu_power_total_w: if partial { None } else { avg(powers) },
                cpu_util_mean_pct: avg(cpus),
            });
        }
    }
    bucketed
}

/// Merges the coverage windows in which nobody observed anything into spans.
pub(crate) fn merge_outage_windows(coverage_windows: &[CoverageWindow]) -> Vec<RelativeSpan> {
    let mut spans: Vec<RelativeSpan> = Vec::new();
    for window in coverage_windows {
        if window.observed_fraction > 0.0 || window.end_rel_s <= window.start_rel_s {
            continue;
        }
        match spans.last_mut() {
            Some(last) if (last.end_rel_s - window.start_rel_s).abs() < 1e-6 => {
                last.end_rel_s = last.end_rel_s.max(window.end_rel_s);
            }
            _ => spans.push(RelativeSpan {
                start_rel_s: window.start_rel_s,
                end_rel_s: window.end_rel_s,
            }),
        }
    }
    spans
}

/// The gaps of the CPU chart.
///
/// With coverage events of the CPU collector (`cpu_coverage_windows`), its
/// outage and partial windows, merged. Without any, the chart is hatched only
/// where CPU samples are in fact missing: between two ticks with a CPU value
/// more than two tick spacings apart, from one spacing after the earlier one
/// (a sample speaks for one interval). A gap of the GPU collector alone never
/// reaches the CPU chart.
fn build_cpu_telemetry_gaps(
    cpu_coverage_windows: &[CoverageWindow],
    coverage_events: &[CoverageEvent],
    ticks: &[AlignedTick],
    tick_spacing_seconds: u64,
) -> ChartTelemetryGaps {
    if !cpu_coverage_windows.is_empty() {
        return ChartTelemetryGaps {
            outages: merge_outage_windows(cpu_coverage_windows),
            partial: build_partial_telemetry_spans(cpu_coverage_windows, coverage_events),
        };
    }
    let spacing = tick_spacing_seconds.max(1) as f64;
    let mut outages = Vec::new();
    let mut previous: Option<f64> = None;
    for tick in ticks.iter().filter(|tick| tick.cpu_util_mean_pct.is_some()) {
        if let Some(earlier) = previous
            && tick.rel_s - earlier > 2.0 * spacing
        {
            outages.push(RelativeSpan {
                start_rel_s: earlier + spacing,
                end_rel_s: tick.rel_s,
            });
        }
        previous = Some(tick.rel_s);
    }
    ChartTelemetryGaps {
        outages,
        partial: Vec::new(),
    }
}

/// States every path under the directory a report read its run from (the
/// thrown-away export of a live report, or an archive) relative to the
/// [`ARCHIVE_ROOT_PLACEHOLDER`], so the report names neither a temporary
/// directory nor the place an archive sits, and does not differ between two
/// renderings of the same run. `export_roots` are the absolute spellings of
/// that directory.
fn relabel_archive_root_paths(snapshot: &mut StatsSnapshot, export_roots: &[&Path]) {
    let label = Path::new(ARCHIVE_ROOT_PLACEHOLDER);
    let relabel = |path: &mut PathBuf| {
        if let Some(rest) = export_roots
            .iter()
            .find_map(|root| path.strip_prefix(root).ok())
        {
            *path = if rest.as_os_str().is_empty() {
                label.to_path_buf()
            } else {
                label.join(rest)
            };
        }
    };
    let relabel_text = |text: &mut String| {
        for root in export_roots {
            let root = root.to_string_lossy();
            if !root.is_empty() && text.contains(root.as_ref()) {
                *text = text.replace(root.as_ref(), ARCHIVE_ROOT_PLACEHOLDER);
            }
        }
    };
    if let Some(record) = snapshot.record.as_mut() {
        relabel(&mut record.compose_file);
        record.overlay_files.iter_mut().for_each(&relabel);
        relabel(&mut record.submit_dir);
        relabel(&mut record.script_path);
        relabel(&mut record.cache_dir);
        record.runtime_root.iter_mut().for_each(&relabel);
        relabel(&mut record.batch_log);
        record.service_logs.values_mut().for_each(&relabel);
        record
            .artifact_export_dir
            .iter_mut()
            .for_each(&relabel_text);
        record.resume_dir.iter_mut().for_each(&relabel);
        record.cached_artifacts.iter_mut().for_each(&relabel);
        record.archived_script_path.iter_mut().for_each(&relabel);
    }
    snapshot.metrics_dir.iter_mut().for_each(&relabel);
    snapshot.resume_dir.iter_mut().for_each(&relabel);
    snapshot.notes.iter_mut().for_each(&relabel_text);
    if let Some(reason) = snapshot.reason.as_mut() {
        relabel_text(reason);
    }
}

/// Phase bands of the timeline ribbon: one band per declared phase interval
/// (already paired and ordered by `insight::run_telemetry`), or the canonical
/// built-in phases laid out back to back when the run declared none.
fn build_phase_bands(
    snapshot: &StatsSnapshot,
    phase_intervals: &[PhaseInterval],
    t0_unix: u64,
    t_end_unix: u64,
) -> Vec<ReportPhaseBand> {
    let Some(phases) = snapshot.phases.as_ref() else {
        return Vec::new();
    };
    if phases.source == PhaseSourceKind::Declared {
        let row_map: BTreeMap<(&str, &str), &crate::job::PhaseTelemetryRow> = phases
            .phases
            .iter()
            .map(|r| ((r.track.as_str(), r.name.as_str()), r))
            .collect();
        let mut interval_counts: BTreeMap<(&str, &str), usize> = BTreeMap::new();
        for interval in phase_intervals {
            *interval_counts
                .entry((interval.track.as_str(), interval.name.as_str()))
                .or_insert(0) += 1;
        }
        return phase_intervals
            .iter()
            .map(|interval| {
                let key = (interval.track.as_str(), interval.name.as_str());
                let row = row_map.get(&key).copied();
                let repeated = row.is_some_and(|r| r.iteration_count > 1)
                    || interval_counts.get(&key).copied().unwrap_or(0) > 1;
                let (start_rel_s, end_rel_s) = interval.rel_window(t0_unix);
                let duration_seconds = interval.end_unix.saturating_sub(interval.start_unix) as f64;
                // A multi-iteration phase row aggregates energy across all
                // iterations; withhold per-band energy instead of stamping the
                // summed total onto each individual occurrence.
                let gpu_energy_wh = if repeated {
                    None
                } else {
                    row.and_then(|r| r.gpu_energy_wh)
                };
                let overrun = if repeated {
                    row.and_then(|r| r.warn_after_seconds)
                        .is_some_and(|warn| duration_seconds > warn as f64)
                } else {
                    row.is_some_and(|r| r.overrun)
                };
                ReportPhaseBand {
                    name: interval.name.clone(),
                    track: interval.track.clone(),
                    start_unix: interval.start_unix,
                    end_unix: interval.end_unix,
                    start_rel_s,
                    end_rel_s,
                    expect_idle_gpu: interval.expect_idle_gpu,
                    expect_idle_cpu: interval.expect_idle_cpu,
                    gpu_energy_wh,
                    duration_seconds,
                    overrun,
                }
            })
            .collect();
    }

    // Canonical built-in phases laid out sequentially from `t0_unix`.
    let mut bands = Vec::new();
    let mut cursor = t0_unix;
    for row in &phases.phases {
        if row.duration_seconds <= 0.0 || row.name == "queue" {
            continue;
        }
        let dur_u = row.duration_seconds.round().max(1.0) as u64;
        let end = (cursor + dur_u).min(t_end_unix.max(cursor));
        bands.push(ReportPhaseBand {
            name: row.name.clone(),
            track: row.track.clone(),
            start_unix: cursor,
            end_unix: end,
            start_rel_s: cursor.saturating_sub(t0_unix) as f64,
            end_rel_s: end.saturating_sub(t0_unix) as f64,
            expect_idle_gpu: false,
            expect_idle_cpu: false,
            gpu_energy_wh: row.gpu_energy_wh,
            duration_seconds: row.duration_seconds,
            overrun: row.overrun,
        });
        cursor = end;
    }
    bands
}

/// What joins the run's time and its analysis window in
/// [`SingleRunReportModel::run_time_label`] (`… · window +00:50–+02:40 (1m 50s)`).
pub(crate) const WINDOW_LABEL_SEPARATOR: &str = " · window ";

/// One lane per service of the runtime state. Times are seconds after
/// `t0_unix` and keep their sign: under an analysis window a service that
/// started or became ready before the window has a negative offset, so its
/// readiness is stated as before the window instead of at its start. A
/// service with no recorded start, readiness, end or exit code never
/// started ([`ServiceLaneStatus::NotStarted`]) and gets an empty lane.
fn build_service_lanes(
    runtime_state: Option<&ServiceRuntimeStateFile>,
    t0_unix: u64,
    t_end_unix: u64,
) -> Vec<ReportServiceLane> {
    let Some(st) = runtime_state else {
        return Vec::new();
    };
    let rel = |unix: u64| unix as f64 - t0_unix as f64;
    let mut lanes = Vec::new();
    for svc in &st.services {
        let never_started = svc.started_at.is_none()
            && svc.ready_at.is_none()
            && svc.finished_at.is_none()
            && svc.last_exit_code.is_none()
            && svc.healthy != Some(true);
        let start = svc.started_at.unwrap_or(t0_unix);
        let end = svc.finished_at.unwrap_or(t_end_unix).max(start);
        let intentional_stop = matches!(
            svc.stop_reason,
            Some(StopReason::CompletedTrigger | StopReason::GracefulStop | StopReason::Cleanup)
        );
        let status = if never_started {
            ServiceLaneStatus::NotStarted
        } else if svc.completed_successfully == Some(true) {
            ServiceLaneStatus::Exited
        } else if intentional_stop {
            ServiceLaneStatus::Stopped
        } else if svc.last_exit_code.is_some_and(|c| c != 0) {
            ServiceLaneStatus::Failed
        } else if svc.healthy == Some(true) {
            ServiceLaneStatus::Ready
        } else if svc.finished_at.is_some() {
            ServiceLaneStatus::Stopped
        } else {
            ServiceLaneStatus::Running
        };
        let (start_rel_s, end_rel_s) = if never_started {
            let end = rel(t_end_unix);
            (end, end)
        } else {
            (rel(start), rel(end))
        };
        lanes.push(ReportServiceLane {
            service: svc.service_name.clone(),
            status,
            start_rel_s,
            ready_rel_s: svc.ready_at.map(rel),
            end_rel_s,
            exit_code: svc.last_exit_code,
            restart_count: svc.restart_count.unwrap_or(0),
            readiness_probe: svc.readiness_configured,
        });
    }
    lanes
}

/// Log excerpts around the byte offsets the run's lifecycle events name.
///
/// The service name of an event is text from `events.jsonl`, which for an
/// archive replay somebody else wrote. A name is followed only when it can
/// name nothing but a file directly inside the log directory
/// ([`is_plain_log_name`]) and, where the record or the runtime state lists
/// the services of the run, is one of them; the file it names is read only
/// through [`confined_file`], inside the log directory.
fn build_log_excerpts(
    record: &SubmissionRecord,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    canonical_root: &Path,
    live: bool,
    events: &[JobEvent],
) -> Vec<ReportLogExcerpt> {
    let log_dir_raw = log_dir_for_record(record);
    let Some(log_dir) = (if live {
        fs::canonicalize(&log_dir_raw)
            .ok()
            .filter(|dir| dir.is_dir())
    } else {
        confined_dir(&log_dir_raw, canonical_root)
    }) else {
        return Vec::new();
    };
    let mut known_services: BTreeSet<&str> =
        record.service_logs.keys().map(String::as_str).collect();
    known_services.extend(
        runtime_state
            .iter()
            .flat_map(|state| state.services.iter())
            .map(|service| service.service_name.as_str()),
    );
    let mut seen = BTreeSet::new();
    let mut excerpts = Vec::new();
    for ev in events {
        let (Some(svc), Some(offset)) = (ev.service.as_deref(), ev.log_offset) else {
            continue;
        };
        if !is_plain_log_name(svc) || !(known_services.is_empty() || known_services.contains(svc)) {
            continue;
        }
        if !seen.insert((svc.to_string(), offset)) || excerpts.len() >= 24 {
            continue;
        }
        let Some(log_path) = confined_file(&log_dir.join(format!("{svc}.log")), &log_dir) else {
            continue;
        };
        let Some(window) = LogWindow::read_around(&log_path, offset) else {
            continue;
        };
        let lines = window.whole_lines_around(offset);
        if !lines.is_empty() {
            excerpts.push(ReportLogExcerpt {
                service: svc.to_string(),
                log_offset: offset,
                lines,
            });
        }
    }
    excerpts
}

/// True when `name` can name nothing but an entry directly inside a
/// directory: not empty, no path separator, no `..`, and not the directory
/// itself.
fn is_plain_log_name(name: &str) -> bool {
    !name.is_empty() && name != "." && !name.contains(['/', '\\', '\0']) && !name.contains("..")
}

/// The canonical form of the directory `dir`, when it lies inside
/// `canonical_root`: the directory a report may open files of the run in.
fn confined_dir(dir: &Path, canonical_root: &Path) -> Option<PathBuf> {
    let canonical = fs::canonicalize(dir).ok()?;
    (canonical.starts_with(canonical_root) && canonical.is_dir()).then_some(canonical)
}

/// The one way a report opens a file whose content it shows (a log, the
/// annotations) or digests: the canonical path of `path`, and only when that
/// is a regular file directly inside `canonical_dir` (see [`confined_dir`]).
///
/// Such a path is built from what the archive says (the record, the events),
/// and an archive replayed here may be somebody else's. Neither a name that
/// climbs out of the directory nor a symlink planted in it may lead to a file
/// elsewhere: its text would land in a report people publish.
fn confined_file(path: &Path, canonical_dir: &Path) -> Option<PathBuf> {
    let canonical = fs::canonicalize(path).ok()?;
    (canonical.parent() == Some(canonical_dir) && canonical.is_file()).then_some(canonical)
}

/// The stretch of a log an excerpt is cut from: at most
/// [`LOG_EXCERPT_RADIUS_BYTES`] plus [`LOG_EXCERPT_LINE_SEARCH_BYTES`] on each
/// side of a byte offset, so a log is never read whole for six lines.
struct LogWindow {
    bytes: Vec<u8>,
    /// Position of `bytes[0]` in the log.
    start_in_log: u64,
    /// Length of the whole log.
    log_len: u64,
}

impl LogWindow {
    /// Reads the stretch of the log at `path` around byte `offset`.
    fn read_around(path: &Path, offset: u64) -> Option<Self> {
        let mut file = fs::File::open(path).ok()?;
        let log_len = file.metadata().ok()?.len();
        let reach = (LOG_EXCERPT_RADIUS_BYTES + LOG_EXCERPT_LINE_SEARCH_BYTES) as u64;
        let pos = offset.min(log_len);
        let start_in_log = pos.saturating_sub(reach);
        let end_in_log = pos.saturating_add(reach).min(log_len);
        file.seek(SeekFrom::Start(start_in_log)).ok()?;
        let mut bytes = Vec::with_capacity((end_in_log - start_in_log) as usize);
        file.take(end_in_log - start_in_log)
            .read_to_end(&mut bytes)
            .ok()?;
        Some(Self {
            bytes,
            start_in_log,
            log_len,
        })
    }

    /// A whole log held in memory.
    #[cfg(test)]
    fn whole(bytes: &[u8]) -> Self {
        Self {
            bytes: bytes.to_vec(),
            start_in_log: 0,
            log_len: bytes.len() as u64,
        }
    }

    /// Up to six lines around byte `offset` of the log, each a whole line:
    /// the window of [`LOG_EXCERPT_RADIUS_BYTES`] on each side grows to the
    /// nearest line boundaries. Where no boundary lies within
    /// [`LOG_EXCERPT_LINE_SEARCH_BYTES`], the line is cut and says so with an
    /// ellipsis. Terminal escape sequences are removed.
    fn whole_lines_around(&self, offset: u64) -> Vec<String> {
        let bytes = self.bytes.as_slice();
        let starts_the_log = self.start_in_log == 0;
        let ends_the_log = self.start_in_log + bytes.len() as u64 >= self.log_len;
        let pos =
            (offset.min(self.log_len).saturating_sub(self.start_in_log) as usize).min(bytes.len());
        let window_start = pos.saturating_sub(LOG_EXCERPT_RADIUS_BYTES);
        let window_end = (pos + LOG_EXCERPT_RADIUS_BYTES).min(bytes.len());

        // Grow backwards to the start of the line the window begins in.
        let search_from = window_start.saturating_sub(LOG_EXCERPT_LINE_SEARCH_BYTES);
        let (start, cut_at_start) = match bytes[search_from..window_start]
            .iter()
            .rposition(|&byte| byte == b'\n')
        {
            Some(newline) => (search_from + newline + 1, false),
            None if search_from == 0 && starts_the_log => (0, false),
            None => (window_start, true),
        };
        // Grow forwards to the end of the line the window ends in.
        let search_to = (window_end + LOG_EXCERPT_LINE_SEARCH_BYTES).min(bytes.len());
        let (end, cut_at_end) = if window_end > 0 && bytes[window_end - 1] == b'\n' {
            (window_end, false)
        } else {
            match bytes[window_end..search_to]
                .iter()
                .position(|&byte| byte == b'\n')
            {
                Some(newline) => (window_end + newline, false),
                None if search_to == bytes.len() && ends_the_log => (bytes.len(), false),
                None => (window_end, true),
            }
        };
        if end <= start {
            return Vec::new();
        }
        excerpt_lines(bytes, start, end, pos, cut_at_start, cut_at_end)
    }
}

/// The lines of `bytes[start..end]` nearest to `pos`, at most six, without
/// terminal escape sequences and marked where a line was cut.
fn excerpt_lines(
    bytes: &[u8],
    start: usize,
    end: usize,
    pos: usize,
    cut_at_start: bool,
    cut_at_end: bool,
) -> Vec<String> {
    let text = String::from_utf8_lossy(&bytes[start..end]);
    let mut lines: Vec<String> = text
        .lines()
        .map(|line| shorten_log_line(&strip_ansi_sequences(line)))
        .collect();
    if cut_at_start && let Some(first) = lines.first_mut() {
        first.insert(0, '…');
    }
    if cut_at_end && let Some(last) = lines.last_mut() {
        last.push('…');
    }
    // Keep the lines nearest to the offset: the last of those before it and
    // the first of those after.
    let before = String::from_utf8_lossy(&bytes[start..pos.max(start)])
        .lines()
        .count();
    let first_kept = before.saturating_sub(3).min(lines.len().saturating_sub(6));
    lines.into_iter().skip(first_kept).take(6).collect()
}

/// Cuts an over-long log line and marks the cut with an ellipsis.
fn shorten_log_line(line: &str) -> String {
    if line.chars().count() <= LOG_EXCERPT_MAX_LINE_CHARS {
        return line.to_string();
    }
    let mut shortened: String = line.chars().take(LOG_EXCERPT_MAX_LINE_CHARS - 1).collect();
    shortened.push('…');
    shortened
}

/// Lists the first warning and error lines of every log exported with the
/// bundle, with their line numbers. Logs are opened only through
/// [`confined_file`]: a service log inside the log directory, the boundary
/// [`build_log_excerpts`] keeps too, and the batch log inside the directory
/// the record names for it. So the text is whatever the export left in the
/// bundle; a report whose bundle holds no logs lists nothing.
fn build_log_findings(
    record: &SubmissionRecord,
    canonical_root: &Path,
    live: bool,
) -> Vec<ReportLogFindings> {
    let log_dir_raw = log_dir_for_record(record);
    let log_dir = if live {
        fs::canonicalize(&log_dir_raw)
            .ok()
            .filter(|dir| dir.is_dir())
    } else {
        confined_dir(&log_dir_raw, canonical_root)
    };
    let batch_dir = record.batch_log.parent().and_then(|dir| {
        if live {
            fs::canonicalize(dir).ok().filter(|d| d.is_dir())
        } else {
            confined_dir(dir, canonical_root)
        }
    });
    let mut logs: Vec<(&str, &Path, Option<&PathBuf>)> = record
        .service_logs
        .iter()
        .map(|(service, path)| (service.as_str(), path.as_path(), log_dir.as_ref()))
        .collect();
    logs.push(("batch", record.batch_log.as_path(), batch_dir.as_ref()));
    logs.into_iter()
        .filter_map(|(label, path, dir)| {
            let canonical = confined_file(path, dir?)?;
            let findings = scan_log_findings(label, &canonical)?;
            (!findings.lines.is_empty()).then_some(findings)
        })
        .collect()
}

/// Scans the last [`LOG_FINDING_SCAN_TAIL_BYTES`] of one log for warning and
/// error lines. When the file fits within the tail window, lines keep exact
/// 1-based line numbers; larger files seek directly to the tail in O(1) I/O
/// and record `line_number = 0`.
fn scan_log_findings(label: &str, path: &Path) -> Option<ReportLogFindings> {
    let mut file = fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let start = len.saturating_sub(LOG_FINDING_SCAN_TAIL_BYTES);

    let starts_on_line_boundary = if start > 0 {
        file.seek(SeekFrom::Start(start - 1)).ok()?;
        let mut prev = [0_u8; 1];
        file.read_exact(&mut prev).ok()?;
        prev[0] == b'\n'
    } else {
        true
    };
    let mut bytes = Vec::with_capacity((len - start) as usize);
    file.take(LOG_FINDING_SCAN_TAIL_BYTES)
        .read_to_end(&mut bytes)
        .ok()?;

    let text = String::from_utf8_lossy(&bytes);
    let mut errors: Vec<(usize, ReportLogFindingLine)> = Vec::new();
    let mut warnings: Vec<(usize, ReportLogFindingLine)> = Vec::new();
    let (mut error_lines, mut warning_lines) = (0_usize, 0_usize);
    for (index, line) in text.lines().enumerate() {
        // Drop the leading line only when the tail started mid-line; a line
        // beginning cleanly after `\n` is complete and must not be discarded.
        if start > 0 && index == 0 && !starts_on_line_boundary {
            continue;
        }
        let plain = strip_ansi_sequences(line);
        let (severity, kept, count) = match log_severity(&plain) {
            Some(severity @ LogSeverity::Error) => (severity, &mut errors, &mut error_lines),
            Some(severity @ LogSeverity::Warn) => (severity, &mut warnings, &mut warning_lines),
            None => continue,
        };
        *count += 1;
        if kept.len() < LOG_FINDING_LINES_PER_LOG {
            kept.push((
                index,
                ReportLogFindingLine {
                    line_number: if start == 0 { index as u64 + 1 } else { 0 },
                    severity,
                    text: shorten_log_line(plain.trim_end()),
                },
            ));
        }
    }
    let mut indexed = errors;
    let room = LOG_FINDING_LINES_PER_LOG.saturating_sub(indexed.len());
    indexed.extend(warnings.into_iter().take(room));
    indexed.sort_by_key(|(idx, _)| *idx);
    let lines = indexed.into_iter().map(|(_, line)| line).collect();
    Some(ReportLogFindings {
        label: label.to_string(),
        lines,
        error_lines,
        warning_lines,
    })
}

/// Names the run: the declared job name, else a specific compose file stem,
/// else `Job <id>`.
fn report_display_name(graph: &ServiceGraph, record: &SubmissionRecord) -> String {
    if let Some(name) = graph
        .job_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        return name.to_string();
    }
    let stem = record
        .compose_file
        .file_stem()
        .and_then(|stem| stem.to_str())
        .map(str::trim)
        .unwrap_or_default();
    if !stem.is_empty() && !GENERIC_COMPOSE_STEMS.contains(&stem.to_ascii_lowercase().as_str()) {
        return stem.to_string();
    }
    format!("Job {}", record.job_id)
}

fn report_wall_seconds(snapshot: &StatsSnapshot, t0_unix: u64, t_end_unix: u64) -> Option<f64> {
    snapshot
        .phases
        .as_ref()
        .and_then(|phases| phases.conservation.wall_seconds_total)
        .or_else(|| snapshot.summary.as_ref().and_then(|s| s.wall_seconds))
        .filter(|seconds| *seconds > 0)
        .map(|seconds| seconds as f64)
        .or_else(|| (t_end_unix > t0_unix).then(|| (t_end_unix - t0_unix) as f64))
}

/// One heatmap row per device series, in the order of `series`. The mean,
/// the p95 and the below-median lagging test come from `active_means`, the
/// per-device statistics the uneven-GPU-utilization finding is built on, so
/// the heatmap and the finding never state different means for one GPU. A row
/// is labelled with the display name of its device, the name the finding
/// uses.
fn build_device_heatmap(
    series: &[DeviceSeries],
    active_means: &[DeviceActiveMean],
    coverage_windows: &[CoverageWindow],
    t0_unix: u64,
    t_end_unix: u64,
    interval_seconds: u64,
    diagnostics: &[PatternFinding],
) -> Vec<DeviceHeatmapRow> {
    if series.is_empty() {
        return Vec::new();
    }
    let span = t_end_unix.saturating_sub(t0_unix).max(1) as f64;
    let interval = interval_seconds.max(1) as f64;
    let bucket_count = ((span / interval).ceil() as usize).clamp(1, HEATMAP_MAX_BUCKETS);
    let outages: Vec<(f64, f64)> = coverage_windows
        .iter()
        .filter(|w| w.observed_fraction <= 0.0)
        .map(|w| (w.start_rel_s, w.end_rel_s))
        .collect();
    let flagged: BTreeSet<&str> = diagnostics
        .iter()
        .filter(|finding| finding.id == "gpu_imbalance")
        .flat_map(|finding| finding.evidence.iter())
        .filter(|(label, _)| label == "lagging")
        .map(|(_, value)| value.as_str())
        .collect();
    let active_by_device: BTreeMap<(&str, &str), &DeviceActiveMean> = active_means
        .iter()
        .map(|active| ((active.node.as_str(), active.device.as_str()), active))
        .collect();
    let observed_means: Vec<f64> = active_means.iter().map(|active| active.mean_pct).collect();
    let median_mean = if observed_means.len() >= 2 {
        percentile_linear(&observed_means, 50.0)
    } else {
        None
    };
    let grid = HeatmapGrid {
        t0_unix,
        span,
        bucket_count,
        interval,
    };
    series
        .iter()
        .map(|device| {
            let active = active_by_device.get(&(device.node.as_str(), device.device.as_str()));
            let mean_pct = active.map(|active| active.mean_pct);
            let below_median = matches!(
                (median_mean, mean_pct),
                (Some(median), Some(mean)) if median - mean >= IMBALANCE_LAG_PP
            );
            DeviceHeatmapRow {
                label: heatmap_device_label(&device.node, &device.name),
                buckets: grid.bucket(&device.samples, &outages),
                mean_pct: mean_pct.map(round2),
                p95_pct: active.map(|active| round2(active.p95_pct)),
                lagging: below_median
                    || flagged.contains(device_on_node(&device.node, &device.name).as_str()),
                mig_board: false,
                mig_slices: None,
            }
        })
        .collect()
}

/// Marks the heatmap rows of the MIG-enabled boards and states their slices.
/// `rows` are the rows [`build_device_heatmap`] gave for `series`, in the same
/// order.
fn mark_mig_boards(
    rows: &mut [DeviceHeatmapRow],
    series: &[DeviceSeries],
    mig_boards: &[MigBoard],
) {
    for (row, device) in rows.iter_mut().zip(series) {
        let Some(board) = mig_boards
            .iter()
            .find(|board| board.node == device.node && board.device == device.device)
        else {
            continue;
        };
        row.mig_board = true;
        row.mig_slices = format_mig_slices(&board.slices_by_profile);
    }
}

/// The slices of a MIG-enabled board by profile, such as `2 × 3g.40gb` or
/// `1 × 3g.40gb + 2 × 1g.10gb`; `None` when no profile was recorded.
fn format_mig_slices(slices_by_profile: &[(String, usize)]) -> Option<String> {
    if slices_by_profile.is_empty() {
        return None;
    }
    Some(
        slices_by_profile
            .iter()
            .map(|(profile, count)| format!("{count} × {profile}"))
            .collect::<Vec<_>>()
            .join(" + "),
    )
}

/// Equal-width time buckets over `[0, span]` seconds after `t0_unix`.
struct HeatmapGrid {
    t0_unix: u64,
    span: f64,
    bucket_count: usize,
    interval: f64,
}

impl HeatmapGrid {
    /// Time-weighted mean utilization per bucket. A sample holds until the
    /// next sample when that follows within two intervals without an outage in
    /// between; otherwise it holds for one interval.
    fn bucket(&self, samples: &[(u64, f64)], outages: &[(f64, f64)]) -> Vec<Option<f64>> {
        let n = self.bucket_count;
        let width = self.span / n as f64;
        let mut weighted = vec![0.0_f64; n];
        let mut weights = vec![0.0_f64; n];
        let mut point_sums = vec![0.0_f64; n];
        let mut point_counts = vec![0_usize; n];
        for (i, &(ts, value)) in samples.iter().enumerate() {
            let start = ts.saturating_sub(self.t0_unix) as f64;
            if start > self.span {
                continue;
            }
            let hold_end = samples
                .get(i + 1)
                .map(|&(next_ts, _)| next_ts.saturating_sub(self.t0_unix) as f64)
                .filter(|next| {
                    next - start <= 2.0 * self.interval
                        && !outages.iter().any(|(a, b)| *a < *next && *b > start)
                })
                .unwrap_or(start + self.interval);
            let end = hold_end.min(self.span);
            if end <= start {
                let idx = ((start / width) as usize).min(n - 1);
                point_sums[idx] += value;
                point_counts[idx] += 1;
                continue;
            }
            let first = ((start / width) as usize).min(n - 1);
            let last = ((end / width).ceil() as usize).clamp(first + 1, n);
            for b in first..last {
                let lo = (b as f64 * width).max(start);
                let hi = ((b + 1) as f64 * width).min(end);
                if hi > lo {
                    weighted[b] += value * (hi - lo);
                    weights[b] += hi - lo;
                }
            }
        }
        (0..n)
            .map(|b| {
                if weights[b] > 0.0 {
                    Some(round2(weighted[b] / weights[b]))
                } else if point_counts[b] > 0 {
                    Some(round2(point_sums[b] / point_counts[b] as f64))
                } else {
                    None
                }
            })
            .collect()
    }
}

/// `node-01 · GPU 2`, and `GPU 2` alone for a job without a node name.
/// `name` is the display name of the device ([`DeviceSeries::name`]); the
/// long raw identifier of a device without a recorded index is shortened.
fn heatmap_device_label(node: &str, name: &str) -> String {
    let name = if name.chars().count() > 16 {
        format!("{}…", name.chars().take(12).collect::<String>())
    } else {
        name.to_string()
    };
    if node.is_empty() {
        name
    } else {
        format!("{node} · {name}")
    }
}

/// Inventory of produced files with commands that work where the report is
/// read: `--archive-root` commands for archives, plain commands for live runs
/// (whose ephemeral export directory no longer exists).
fn build_report_files_inventory(
    record: &SubmissionRecord,
    dataset: &ReportDataset<'_>,
    shell_service: Option<&str>,
    window: Option<(u64, u64)>,
) -> JobFilesInventory {
    let canonical_root = dataset.canonical_root.as_path();
    let source = dataset.source;
    let live = source.is_live();
    let archive_label = source.archive_label();
    let job = quote_if_needed_for_display(&record.job_id);
    let root = quote_if_needed_for_display(archive_label);
    let format = |subcommand: &str, extra: &[String]| -> String {
        let mut parts = vec!["hpc-compose".to_string(), subcommand.to_string()];
        if !live {
            parts.push("--archive-root".to_string());
            parts.push(root.clone());
        }
        parts.push("--job-id".to_string());
        parts.push(job.clone());
        parts.extend(extra.iter().cloned());
        parts.join(" ")
    };
    let mut inventory = build_job_files_inventory_with_digests(
        record,
        (!live).then_some(canonical_root),
        (!live).then_some(archive_label),
        &format,
        Some(&dataset.digests),
    );
    if live {
        // Live reports never list artifacts or bundle manifests (`Artifacts
        // are not listed in a live report`).
        inventory
            .entries
            .retain(|entry| entry.kind != "artifact" && entry.kind != "bundle");
        inventory.omitted_artifact_files = 0;
        inventory.truncated = false;
        // Keep a batch log inside `submit_dir` at its project-relative path;
        // a batch log kept outside `submit_dir` uses the staged spelling so no
        // absolute host path can appear in the report.
        let batch_file_name = record
            .batch_log
            .file_name()
            .and_then(|name| name.to_str())
            .map(str::to_string);
        let batch_in_project = record
            .batch_log
            .strip_prefix(&record.submit_dir)
            .ok()
            .map(|rel| rel.to_string_lossy().replace('\\', "/"));
        for entry in &mut inventory.entries {
            if entry.kind == "log"
                && entry.label == "batch"
                && batch_in_project.is_none()
                && let Some(file_name) = batch_file_name.as_deref()
            {
                entry.relative_path = format!(
                    "{}/{}/{}/{file_name}",
                    tracked_paths::METADATA_DIR_NAME,
                    record.job_id,
                    tracked_paths::LOGS_DIR_NAME
                );
            }
            // Plain shell commands such as `tail` name host paths; keep only
            // `hpc-compose` subcommands in live reports.
            if entry
                .cli_command
                .as_deref()
                .is_some_and(|command| !command.starts_with("hpc-compose "))
            {
                entry.cli_command = None;
            }
        }
    }
    inventory.quick_commands =
        report_quick_commands_in_window(&record.job_id, source, shell_service, window);
    // An archive without logs cannot show any: offer no command that reads
    // them, the files section says the logs were left out.
    if !live && !inventory.entries.iter().any(|entry| entry.kind == "log") {
        inventory
            .quick_commands
            .retain(|(label, _)| label != QUICK_COMMAND_VIEW_LOGS);
    }
    inventory
}

/// Label of the quick command that prints the run's logs.
const QUICK_COMMAND_VIEW_LOGS: &str = "View logs";

/// Copyable commands for the report's quick-access bar. Archive reports only
/// list subcommands that accept `--archive-root`.
#[cfg(test)]
fn report_quick_commands(
    job_id: &str,
    source: ReportSource<'_>,
    shell_service: Option<&str>,
) -> Vec<(String, String)> {
    report_quick_commands_in_window(job_id, source, shell_service, None)
}

fn report_quick_commands_in_window(
    job_id: &str,
    source: ReportSource<'_>,
    shell_service: Option<&str>,
    window: Option<(u64, u64)>,
) -> Vec<(String, String)> {
    let job = quote_if_needed_for_display(job_id);
    let window_flag = window
        .map(|(from, to)| format!(" --window {from}..{to}"))
        .unwrap_or_default();
    let mut commands: Vec<(&str, String)> = Vec::new();
    if source.is_live() {
        commands.push((
            QUICK_COMMAND_VIEW_LOGS,
            format!("hpc-compose logs --job-id {job} --lines 200"),
        ));
        commands.push((
            "Inspect artifacts",
            format!("hpc-compose artifacts --job-id {job}"),
        ));
        commands.push(("Pull results", format!("hpc-compose pull --job-id {job}")));
        if let Some(service) = shell_service {
            commands.push((
                "Interactive shell",
                format!(
                    "hpc-compose shell --service {} --job-id {job}",
                    quote_if_needed_for_display(service)
                ),
            ));
        }
        commands.push((
            "Stats",
            format!("hpc-compose stats --job-id {job} --summary --by-phase{window_flag}"),
        ));
        commands.push(("Debug", format!("hpc-compose debug --job-id {job}")));
    } else {
        let root = quote_if_needed_for_display(source.archive_label());
        let scoped = |subcommand: &str, extra: &str| {
            format!("hpc-compose {subcommand} --archive-root {root} --job-id {job}{extra}")
        };
        commands.push((QUICK_COMMAND_VIEW_LOGS, scoped("logs", " --lines 200")));
        commands.push(("Verify archive", scoped("status", " --verify")));
        commands.push((
            "Stats",
            scoped("stats", &format!(" --summary --by-phase{window_flag}")),
        ));
        commands.push(("Lifecycle events", scoped("events", "")));
        commands.push(("Debug", scoped("debug", "")));
    }
    commands
        .into_iter()
        .map(|(label, command)| (label.to_string(), command))
        .collect()
}

/// Where an analysis window sits in the whole run.
struct WindowView {
    /// First recorded fact of the whole run: `+00:00` of its time axis.
    run_start_unix: u64,
    start_unix: u64,
    end_unix: u64,
    /// Length of the whole run, which decides the clock format.
    run_span_s: f64,
}

impl WindowView {
    /// `+00:50–+02:40 (1m 50s)`: the window in the run's own time, with its
    /// length.
    fn label(&self) -> String {
        let from = self.start_unix.saturating_sub(self.run_start_unix) as f64;
        let to = self.end_unix.saturating_sub(self.run_start_unix) as f64;
        format!(
            "{}–{} ({})",
            format_run_offset(from, self.run_span_s),
            format_run_offset(to, self.run_span_s),
            format_duration_short((to - from).max(0.0))
        )
    }
}

/// What the verdict sentence states besides the telemetry: the wall time of
/// the whole job, the analysis window the numbers come from, and the
/// services that failed or never started.
struct VerdictScope<'a> {
    /// Wall time of the whole job, never of a window.
    wall_seconds: Option<f64>,
    window: Option<&'a WindowView>,
    lanes: &'a [ReportServiceLane],
    /// Whether telemetry metrics were enabled for this run.
    metrics_enabled: bool,
    /// Optional sampling-adequacy assessment (to flag coarse sampling).
    sampling_adequacy: Option<&'a SamplingAdequacy>,
}

/// `inference failed (exit 137)`, `benchmark never started`: the services
/// that did not run to their end, failures first, at most three named. An
/// exit code is stated as recorded; it does not establish a cause.
fn service_outcome_clause(lanes: &[ReportServiceLane], job_ended: bool) -> Option<String> {
    const NAMED: usize = 3;
    let mut parts: Vec<String> = lanes
        .iter()
        .filter(|lane| lane.status == ServiceLaneStatus::Failed)
        .map(|lane| match lane.exit_code {
            Some(code) => format!("{} failed (exit {code})", lane.service),
            None => format!("{} failed", lane.service),
        })
        .collect();
    let not_started = if job_ended {
        "never started"
    } else {
        "not started yet"
    };
    parts.extend(
        lanes
            .iter()
            .filter(|lane| lane.status == ServiceLaneStatus::NotStarted)
            .map(|lane| format!("{} {not_started}", lane.service)),
    );
    if parts.is_empty() {
        return None;
    }
    let more = parts.len().saturating_sub(NAMED);
    parts.truncate(NAMED);
    let mut clause = parts.join(", ");
    if more > 0 {
        clause.push_str(&format!(" and {more} more"));
    }
    Some(clause)
}

fn build_verdict_sentence(
    snapshot: &StatsSnapshot,
    scope: VerdictScope<'_>,
    sampling: &SamplingSummary,
    diagnostics: &[PatternFinding],
    energy_evidence: AllocationEvidence,
) -> String {
    let wall_seconds = scope.wall_seconds;
    let scheduler = &snapshot.scheduler;
    let state = scheduler.state.trim().to_ascii_uppercase();
    let (verb, preposition) = if state.starts_with("TIMEOUT") {
        ("Timed out", "after")
    } else if state.starts_with("CANCELLED") {
        ("Cancelled", "after")
    } else if scheduler.failed {
        ("Failed", "after")
    } else if state.starts_with("COMPLETED") || state.starts_with("COMPLETING") {
        ("Completed", "in")
    } else if !scheduler.terminal
        && ["RUNNING", "PENDING", "CONFIGURING"]
            .iter()
            .any(|s| state.starts_with(s))
    {
        ("Running", "for")
    } else {
        // No scheduler or supervisor state says how the job ended.
        ("Job state unknown; observed", "for")
    };
    let mut sentence = match wall_seconds {
        Some(seconds) => format!("{verb} {preposition} {}", format_duration_short(seconds)),
        None => verb.to_string(),
    };
    // A service that failed or never started comes before any telemetry
    // statement: a clean telemetry check says nothing about it.
    if let Some(clause) = service_outcome_clause(scope.lanes, scheduler.terminal) {
        sentence.push_str("; ");
        sentence.push_str(&clause);
    }
    let in_window = scope
        .window
        .map(|view| format!("in the window {}, ", view.label()))
        .unwrap_or_default();

    let summary = snapshot.summary.as_ref();
    let gpu = summary.and_then(|s| s.gpu_util_pct.as_ref());
    let energy = summary.and_then(|s| s.gpu_energy_wh);
    // The energy is stated as the tile states it: a total, a lower bound, or
    // (when the allocation was never observed as a whole) the amount the
    // observed GPUs used, which is no total.
    let observed_only = energy_evidence == AllocationEvidence::PartialNodeScope;
    let gpus = if observed_only {
        "observed GPUs"
    } else {
        "GPUs"
    };
    let energy_text = energy.map(|wh| {
        let bound = if energy_evidence == AllocationEvidence::LowerBound {
            "≥"
        } else {
            ""
        };
        format!("{bound}{}", format_energy_wh(wh))
    });
    // Nothing sampled means nothing to assess: no "no anomalies" claim.
    let sampled = sampling.sample_count > 0;
    match (gpu.and_then(|g| g.mean), energy_text) {
        (Some(mean), energy_text) => {
            // The run summary's mean and p95 are time-weighted; the charts'
            // percentiles are of the samples, so the label says which.
            sentence.push_str(&format!("; {in_window}{gpus} averaged {mean:.0}%"));
            if let Some(p95) = gpu.and_then(|g| g.p95) {
                sentence.push_str(&format!(" (time-weighted p95 {p95:.0}%)"));
            }
            if let Some(energy_text) = energy_text {
                sentence.push_str(&format!(" and used {energy_text}"));
            }
        }
        (None, Some(energy_text)) => {
            sentence.push_str(&format!("; {in_window}{gpus} used {energy_text}"));
        }
        (None, None) if !sampled => {
            if scope.metrics_enabled {
                sentence.push_str(&format!("; {in_window}no telemetry was recorded to assess"));
            } else {
                sentence.push_str(&format!("; {in_window}metrics were off for this run"));
            }
        }
        (None, None) => {
            sentence.push_str(&format!("; {in_window}no GPU telemetry was recorded"));
            if let Some(cpu) = summary
                .and_then(|s| s.cpu_util_pct.as_ref())
                .and_then(|c| c.mean)
            {
                sentence.push_str(&format!(" (CPU averaged {cpu:.0}%)"));
            }
        }
    }

    if !sampled && diagnostics.is_empty() {
        sentence.push('.');
        return sentence;
    }
    let coarse_note = scope
        .sampling_adequacy
        .filter(|sa| sa.tier == SamplingAdequacyTier::Coarse)
        .map(|sa| {
            format!(
                "; coarse sampling (every {}s, {} samples) — short bursts may be missed",
                sa.interval_seconds, sa.sample_count
            )
        });
    if let Some(finding) = diagnostics.first() {
        let evidence: Vec<String> = finding
            .evidence
            .iter()
            .take(2)
            .map(|(label, value)| format!("{label} {value}"))
            .collect();
        sentence.push_str(&format!("; top issue: {}", finding.title));
        if !evidence.is_empty() {
            sentence.push_str(&format!(" ({})", evidence.join(", ")));
        }
    } else if let Some(uptime) = sampling.telemetry_uptime_pct {
        let unobserved_s = summary.map_or(0.0, |s| s.uncovered_seconds);
        let display_uptime = format_uptime_pct_floor(uptime, unobserved_s);
        if energy_evidence == AllocationEvidence::PartialNodeScope {
            if unobserved_s >= 0.5 {
                sentence.push_str(&format!(
                    "; telemetry uptime was {display_uptime:.1}% of node-time (partial node coverage, {} unobserved)",
                    format_duration_short(unobserved_s)
                ));
            } else {
                sentence.push_str(&format!(
                    "; telemetry uptime was {display_uptime:.1}% of node-time (partial node coverage)"
                ));
            }
        } else if energy_evidence == AllocationEvidence::Complete {
            if display_uptime < 100.0 || unobserved_s >= 0.5 {
                let tail_note = if unobserved_s >= 0.5 {
                    format!(
                        " (last {} after sampler stopped)",
                        format_duration_short(unobserved_s)
                    )
                } else {
                    String::new()
                };
                sentence.push_str(&format!(
                    "; measured {display_uptime:.1}% of the run{tail_note}"
                ));
                if let Some(coarse) = coarse_note {
                    sentence.push_str(&coarse);
                }
            } else if let Some(coarse) = coarse_note {
                sentence.push_str(&coarse);
            } else {
                sentence.push_str("; no telemetry anomalies detected");
            }
        } else if display_uptime < 100.0 || unobserved_s > 0.0 {
            let gap_note = if sampling.largest_gap_s > 0.0 {
                format!(
                    "largest gap {}",
                    format_duration_short(sampling.largest_gap_s)
                )
            } else if unobserved_s >= 0.5 {
                format!("{} not measured", format_duration_short(unobserved_s))
            } else {
                "telemetry had gaps".to_string()
            };
            sentence.push_str(&format!(
                "; measured {display_uptime:.1}% of the run ({gap_note}; totals are lower bounds)"
            ));
        } else if let Some(coarse) = coarse_note {
            sentence.push_str(&coarse);
        } else {
            sentence.push_str("; no telemetry anomalies detected");
        }
    } else if let Some(coarse) = coarse_note {
        sentence.push_str(&coarse);
    } else {
        // Samples without coverage records: nothing says how much of the
        // run they cover.
        sentence.push_str("; no telemetry anomalies in the recorded samples");
    }
    sentence.push('.');
    sentence
}

/// A duration in the tool's one duration format, rounded to the second:
/// `45s`, `1m 05s`, `2h 14m`, `2d 03h`, with a zero minor unit dropped
/// (`38m`, `2h`), as the CLI, `watch` and the menu bar write it; `—` for a
/// value that is not a duration.
pub(crate) fn format_duration_short(seconds: f64) -> String {
    if !seconds.is_finite() || seconds < 0.0 {
        return "—".to_string();
    }
    crate::time_util::format_duration_human(seconds.round() as u64)
}

/// Top-level export files excluded when hashing a flat archive root so the
/// dataset digest stays invariant to export-time artifacts.
const FLAT_ARCHIVE_EXCLUDED_ROOT_FILES: &[&str] = &[
    "report.html",
    "SHA256SUMS",
    "bundle-receipt.json",
    "provenance-statement.json",
    "ro-crate-metadata.json",
    "redaction-report.json",
];

/// Computes a deterministic SHA-256 over the tracked metadata and bounded logs
/// of one live job (`PERF-01`), skipping sibling jobs, `artifacts/`, symlinks,
/// and logs exceeding [`MAX_LIVE_LOG_DIGEST_BYTES`].
fn compute_live_job_digests(
    record: &SubmissionRecord,
    canonical_submit_dir: &Path,
) -> (String, BTreeMap<PathBuf, String>) {
    let mut files: Vec<(String, PathBuf)> = Vec::new();
    let mut add_file = |rel: String, path: PathBuf, max_bytes: Option<u64>| {
        let Ok(meta) = fs::symlink_metadata(&path) else {
            return;
        };
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return;
        }
        if max_bytes.is_some_and(|limit| meta.len() > limit) {
            return;
        }
        let canonical = fs::canonicalize(&path).unwrap_or(path);
        files.push((rel, canonical));
    };

    let meta_root = canonical_submit_dir.join(tracked_paths::METADATA_DIR_NAME);
    add_file(
        format!("jobs/{}.json", record.job_id),
        meta_root
            .join(tracked_paths::JOBS_DIR_NAME)
            .join(format!("{}.json", record.job_id)),
        None,
    );
    if let Some(archived_script) = record.archived_script_path.as_ref() {
        add_file(
            format!("jobs/{}.sbatch", record.job_id),
            archived_script.clone(),
            None,
        );
    }

    let job_dir = runtime_job_root_for_record(record);
    for name in [
        tracked_paths::HOST_FACTS_FILE_NAME,
        tracked_paths::STATE_FILE_NAME,
        tracked_paths::EVENTS_FILE_NAME,
        tracked_paths::APP_METRICS_FILE_NAME,
    ] {
        add_file(
            format!("{}/{name}", record.job_id),
            job_dir.join(name),
            None,
        );
    }

    let metrics_dir = metrics_dir_for_record(record);
    if let Ok(entries) = fs::read_dir(&metrics_dir) {
        let mut names: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
        names.sort();
        for path in names {
            if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                add_file(
                    format!(
                        "{}/{}/{name}",
                        record.job_id,
                        tracked_paths::METRICS_DIR_NAME
                    ),
                    path,
                    None,
                );
            }
        }
    }

    for (svc, log_path) in &record.service_logs {
        add_file(
            format!(
                "{}/{}/{svc}.log",
                record.job_id,
                tracked_paths::LOGS_DIR_NAME
            ),
            log_path.clone(),
            Some(MAX_LIVE_LOG_DIGEST_BYTES),
        );
    }
    if let Some(batch_name) = record.batch_log.file_name().and_then(|n| n.to_str()) {
        add_file(
            format!(
                "{}/{}/{batch_name}",
                record.job_id,
                tracked_paths::LOGS_DIR_NAME
            ),
            record.batch_log.clone(),
            Some(MAX_LIVE_LOG_DIGEST_BYTES),
        );
    }

    files.sort_by(|a, b| a.0.cmp(&b.0));
    files.dedup_by(|a, b| a.0 == b.0);
    let mut hasher = Sha256::new();
    let mut digests = BTreeMap::new();
    for (rel, path) in files {
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        if let Ok(digest) = sha256_file(&path) {
            hasher.update(digest.as_bytes());
            digests.insert(path, digest);
        }
        hasher.update(b"\n");
    }
    (hex::encode(hasher.finalize()), digests)
}

/// Computes a deterministic SHA-256 over all files under `.hpc-compose/` in
/// `archive_root` (or directly under `archive_root` for flat archives where
/// `.hpc-compose/` is absent), ignoring export-generated metadata and
/// rejecting symlinks (including a symlinked `.hpc-compose` root).
fn compute_dataset_digests(archive_root: &Path) -> (String, BTreeMap<PathBuf, String>) {
    #[cfg(test)]
    DATASET_TRAVERSALS.set(DATASET_TRAVERSALS.get() + 1);
    let meta_root = archive_root.join(tracked_paths::METADATA_DIR_NAME);
    let mut files: Vec<(String, PathBuf)> = Vec::new();
    match fs::symlink_metadata(&meta_root) {
        Ok(meta) if meta.file_type().is_symlink() => {
            // Never traverse or fall back when `.hpc-compose` is a symlink.
        }
        Ok(meta) if meta.file_type().is_dir() => {
            collect_files_sorted(&meta_root, &meta_root, false, &mut files);
        }
        _ => {
            if fs::symlink_metadata(archive_root)
                .is_ok_and(|meta| !meta.file_type().is_symlink() && meta.file_type().is_dir())
            {
                collect_files_sorted(archive_root, archive_root, true, &mut files);
            }
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    let mut hasher = Sha256::new();
    let mut digests = BTreeMap::new();
    for (rel, path) in files {
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        if let Ok(digest) = sha256_file(&path) {
            hasher.update(digest.as_bytes());
            digests.insert(path, digest);
        }
        hasher.update(b"\n");
    }
    (hex::encode(hasher.finalize()), digests)
}

#[cfg(test)]
fn compute_dataset_sha256(archive_root: &Path) -> String {
    compute_dataset_digests(archive_root).0
}

fn collect_files_sorted(
    base: &Path,
    dir: &Path,
    skip_export_root_files: bool,
    out: &mut Vec<(String, PathBuf)>,
) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();
    for path in paths {
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.file_type().is_dir() {
            collect_files_sorted(base, &path, skip_export_root_files, out);
        } else if meta.file_type().is_file()
            && let Ok(rel) = path.strip_prefix(base)
        {
            if skip_export_root_files
                && dir == base
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| FLAT_ARCHIVE_EXCLUDED_ROOT_FILES.contains(&name))
            {
                continue;
            }
            out.push((rel.to_string_lossy().replace('\\', "/"), path));
        }
    }
}

#[cfg(test)]
#[path = "series_tests.rs"]
mod tests;
